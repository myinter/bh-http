#pragma once

#include "bh_net/Runtime.hpp"
#include <trantor/net/EventLoop.h>
#include <BHCppHPToolKit/HPContainer/PooledList.hpp>
#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace bh_net {

// Move-only callable with generous inline storage (no heap allocation for typical captures)
// and BlockMemPool::global() fallback for oversized callables.
template <typename Sig, std::size_t InlineBytes = 64>
class PooledFunction;

template <typename R, typename... Args, std::size_t InlineBytes>
class PooledFunction<R(Args...), InlineBytes> {
    struct VTable {
        R (*invoke)(void*, Args...);
        void (*move)(void* dst, void* src) noexcept;
        void (*destroy)(void*) noexcept;
    };

    struct HeapBox {
        void* obj = nullptr;
        void (*destroy)(void*) noexcept = nullptr;
    };

    static constexpr std::size_t kAlign = alignof(std::max_align_t);

public:
    PooledFunction() noexcept = default;
    PooledFunction(std::nullptr_t) noexcept {}

    template <typename Fn,
              typename Decay = std::decay_t<Fn>,
              std::enable_if_t<!std::is_same_v<Decay, PooledFunction> &&
                                   std::is_invocable_r_v<R, Decay&, Args...>,
                               int> = 0>
    PooledFunction(Fn&& fn) {
        if constexpr (sizeof(Decay) <= InlineBytes && alignof(Decay) <= kAlign &&
                      std::is_nothrow_move_constructible_v<Decay>) {
            new (&storage_) Decay(std::forward<Fn>(fn));
            static const VTable kVTable{
                [](void* p, Args... args) -> R {
                    return static_cast<R>((*static_cast<Decay*>(p))(std::forward<Args>(args)...));
                },
                [](void* dst, void* src) noexcept {
                    auto* s = static_cast<Decay*>(src);
                    new (dst) Decay(std::move(*s));
                    s->~Decay();
                },
                [](void* p) noexcept { static_cast<Decay*>(p)->~Decay(); },
            };
            vtable_ = &kVTable;
            onHeap_ = false;
        } else {
            auto ptr = make_segmented_unique<Decay>(std::forward<Fn>(fn));
            auto* raw = ptr.release();
            new (&storage_) HeapBox{
                raw,
                [](void* p) noexcept {
                    SegmentedUniquePtr<Decay>(static_cast<Decay*>(p));
                }};
            static const VTable kVTable{
                [](void* p, Args... args) -> R {
                    auto* box = static_cast<HeapBox*>(p);
                    return static_cast<R>((*static_cast<Decay*>(box->obj))(std::forward<Args>(args)...));
                },
                [](void* dst, void* src) noexcept {
                    auto* s = static_cast<HeapBox*>(src);
                    new (dst) HeapBox{s->obj, s->destroy};
                    s->obj = nullptr;
                    s->destroy = nullptr;
                },
                [](void* p) noexcept {
                    auto* box = static_cast<HeapBox*>(p);
                    if (box->obj && box->destroy) box->destroy(box->obj);
                    box->obj = nullptr;
                    box->destroy = nullptr;
                },
            };
            vtable_ = &kVTable;
            onHeap_ = true;
        }
    }

    PooledFunction(PooledFunction&& other) noexcept
        : vtable_(other.vtable_), onHeap_(other.onHeap_) {
        if (vtable_) {
            vtable_->move(&storage_, &other.storage_);
            other.vtable_ = nullptr;
            other.onHeap_ = false;
        }
    }

    PooledFunction& operator=(PooledFunction&& other) noexcept {
        if (this != &other) {
            reset();
            if (other.vtable_) {
                vtable_ = other.vtable_;
                onHeap_ = other.onHeap_;
                vtable_->move(&storage_, &other.storage_);
                other.vtable_ = nullptr;
                other.onHeap_ = false;
            }
        }
        return *this;
    }

    PooledFunction(const PooledFunction&) = delete;
    PooledFunction& operator=(const PooledFunction&) = delete;

    ~PooledFunction() { reset(); }

    void reset() noexcept {
        if (vtable_) {
            vtable_->destroy(&storage_);
            vtable_ = nullptr;
            onHeap_ = false;
        }
    }

    explicit operator bool() const noexcept { return vtable_ != nullptr; }

    R operator()(Args... args) {
        return vtable_->invoke(&storage_, std::forward<Args>(args)...);
    }

private:
    alignas(kAlign) std::byte storage_[InlineBytes > sizeof(HeapBox) ? InlineBytes : sizeof(HeapBox)]{};
    const VTable* vtable_ = nullptr;
    bool onHeap_ = false;
};

enum class ClientError : std::uint8_t {
    Ok = 0,
    ConnectFailed,
    Timeout,
    ConnectionClosed,
    ProtocolError,
    InvalidArgument,
    Overloaded,
    Cancelled
};

template <typename T>
struct ClientResult {
    ClientError error = ClientError::Ok;
    T value{};

    explicit operator bool() const noexcept { return error == ClientError::Ok; }
    static ClientResult ok(T val) { return ClientResult{ClientError::Ok, std::move(val)}; }
    static ClientResult fail(ClientError err) { return ClientResult{err, T{}}; }
};

template <>
struct ClientResult<void> {
    ClientError error = ClientError::Ok;

    explicit operator bool() const noexcept { return error == ClientError::Ok; }
    static ClientResult ok() noexcept { return ClientResult{ClientError::Ok}; }
    static ClientResult fail(ClientError err) noexcept { return ClientResult{err}; }
};

// Shared single-shot completion state bridging a trantor I/O thread and a suspended C++20 coroutine.
// 跨线程单次完成态：桥接 trantor I/O 线程与挂起的 C++20 协程；若协程来自 CoroutinePool，自动回池恢复。
template <typename T>
class ClientOpState : public std::enable_shared_from_this<ClientOpState<T>> {
public:
    using Result = ClientResult<T>;

    // Install on the owning loop. A fast response may win before the
    // registration task, or concurrently with runAtSteady.
    template<class Fn>
    void armDeadline(trantor::EventLoop* loop, double seconds, Fn cb) {
        const auto when = std::chrono::steady_clock::now() +
            std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                std::chrono::duration<double>(seconds));
        loop->runInLoop([self = this->shared_from_this(), loop, when, cb = std::move(cb)]() mutable {
            if (self->isCompleted()) return;
            const auto id = loop->runAtSteady(when, std::move(cb));
            {
                std::lock_guard lock(self->mu_);
                if (!self->completed_) {
                    self->deadlineLoop_ = loop;
                    self->deadline_ = id;
                    return;
                }
            }
            loop->invalidateTimer(id);
        });
    }

    bool tryComplete(Result res) {
        std::coroutine_handle<> toResume;
        EventLoop* originLoop = nullptr;
        detail::CoroutineContext resumeContext{};
        bool hasResumeContext = false;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (completed_) return false;
            completed_ = true;
            result_ = std::move(res);
            toResume = std::exchange(waiter_, {});
            originLoop = originLoop_;
            if (!originLoop && hasResumeContext_) {
                resumeContext = resumeContext_;
                hasResumeContext = true;
            }
        }
        // Once completed_ is published armDeadline cannot change these.
        if (deadline_) deadlineLoop_->invalidateTimer(deadline_);
        if (toResume) {
            if (originLoop) {
                originLoop->resume(Task::Handle::from_address(toResume.address()));
            } else if (hasResumeContext && resumeContext.resume) {
                resumeContext.resume(resumeContext.owner,
                                     Task::Handle::from_address(toResume.address()));
            } else {
                toResume.resume();
            }
        }
        return true;
    }

    bool isCompleted() const {
        std::lock_guard<std::mutex> lock(mu_);
        return completed_;
    }

    // Returns true if suspended (not yet completed); false if already completed synchronously.
    bool suspend(std::coroutine_handle<> h, EventLoop* originLoop) {
        std::lock_guard<std::mutex> lock(mu_);
        if (completed_) return false;
        waiter_ = h;
        originLoop_ = originLoop;
        if (!originLoop_) {
            if (auto* ctx = detail::currentCoroutineContext;
                ctx && ctx->resume) {
                resumeContext_ = *ctx;
                hasResumeContext_ = true;
            }
        }
        return true;
    }

    Result takeResult() {
        std::lock_guard<std::mutex> lock(mu_);
        return std::move(result_);
    }

private:
    mutable std::mutex mu_;
    trantor::EventLoop* deadlineLoop_ = nullptr;
    trantor::TimerId deadline_ = 0;
    bool completed_ = false;
    Result result_{};
    std::coroutine_handle<> waiter_{};
    EventLoop* originLoop_ = nullptr;
    detail::CoroutineContext resumeContext_{};
    bool hasResumeContext_ = false;
};

// C++20 coroutine awaitable returned by async TcpClient / UdpClient / HttpClient operations.
// 异步客户端操作的 C++20 协程可等待对象：自动捕获当前 CoroutinePool::EventLoop，I/O 完成后回池唤醒。
template <typename T>
class ClientAwaitable {
public:
    using StatePtr = std::shared_ptr<ClientOpState<T>>;

    explicit ClientAwaitable(StatePtr state, PooledFunction<void(StatePtr), 64> starter = nullptr)
        : state_(std::move(state)), starter_(std::move(starter)) {}

    bool await_ready() const noexcept {
        return !starter_ && state_ && state_->isCompleted();
    }

    bool await_suspend(std::coroutine_handle<> h) {
        if (starter_) {
            auto fn = std::move(starter_);
            fn(state_);
        }
        EventLoop* origin = EventLoop::current();
        return state_->suspend(h, origin);
    }

    ClientResult<T> await_resume() { return state_->takeResult(); }

private:
    StatePtr state_;
    PooledFunction<void(StatePtr), 64> starter_;
};

// Lightweight thread pool for offloading blocking I/O (SQLite, disk files, PBKDF2)
// so coroutine EventLoop worker threads yield immediately via co_await.
class BlockingPool {
    inline static thread_local const BlockingPool* current_ = nullptr;
    using Job = PooledFunction<void(), 64>;
    struct QueuedJob { Job job; std::size_t bytes = 0; };
    struct Queue {
        SmartLock lock;
        std::atomic<std::uint64_t> epoch{0};
        PooledList<QueuedJob> jobs{BlockMemPool::global()};
        std::size_t bytes = 0;
        bool stopping = false;

        void run() noexcept {
            for (;;) {
                Job job;
                {
                    SmartLock::Guard guard(lock);
                    if (jobs.empty()) {
                        if (stopping) return;
                        const auto observed = epoch.load(std::memory_order_relaxed);
                        guard.unlock();
                        epoch.wait(observed, std::memory_order_relaxed);
                        continue;
                    }
                    bytes -= jobs.front().bytes;
                    job = std::move(jobs.front().job);
                    jobs.pop_front();
                }
                if (job) {
                    try { job(); } catch (...) {}
                }
            }
        }
    };

public:
    explicit BlockingPool(unsigned threads = 4, bool pinToCpu = false,
                          ThreadAffinitySelector selector = nullptr,
                          unsigned workerCoresPerIo = 0,
                          std::size_t maxQueuedJobs = 1024,
                          std::size_t maxQueuedBytes = 16 * 1024 * 1024)
        : pinned_(pinToCpu), maxQueuedJobs_(maxQueuedJobs), maxQueuedBytes_(maxQueuedBytes) {
        const unsigned count = std::max(1u, threads);
        const auto& topo = availableCpus();
        workers_.reserve(count);
        try {
            for (unsigned i = 0; i < count; ++i) {
                const std::string label = "BlockingIo#" + std::to_string(i);
                ThreadAffinityInfo info{ThreadRole::BlockingIo, i, count,
                    static_cast<unsigned>(topo.size()), currentCpuId(), label};
                const int target = selector ? selector(info, topo) :
                    (pinToCpu ? defaultThreadAffinity(info, topo, workerCoresPerIo) : -1);
                if ((target >= 0) != pinned_)
                    throw std::invalid_argument("Invalid BlockingIo affinity");
                const auto cluster = pinned_ ? allowedCpu(target).clusterId : 0;
                if (queues_.size() <= cluster) queues_.resize(cluster + 1);
                if (!queues_[cluster]) queues_[cluster] = make_segmented_unique<Queue>();
                std::promise<void> ready;
                auto started = ready.get_future();
                workers_.emplace_back([this, q = queues_[cluster].get(), target,
                                       signal = std::move(ready)]() mutable {
                    try {
                        if (target >= 0) pinCurrentThread(target);
                    } catch (...) {
                        signal.set_exception(std::current_exception());
                        return;
                    }
                    signal.set_value();
                    current_ = this;
                    q->run();
                    current_ = nullptr;
                });
                started.get();
            }
        } catch (...) {
            stop();
            throw;
        }
    }

    std::size_t threadCount() const noexcept { return workers_.size(); }
    bool onWorkerThread() const noexcept { return current_ == this; }
    ~BlockingPool() { stop(); }
    BlockingPool(const BlockingPool&) = delete;
    BlockingPool& operator=(const BlockingPool&) = delete;

    template <typename Fn>
    bool enqueue(Fn&& fn, std::size_t bytes = sizeof(std::decay_t<Fn>)) {
        unsigned cluster = 0;
        if (pinned_) {
            const int cpu = currentCpuId();
            const auto* c = cpu < 0 ? nullptr : multi_platforms::getCPUCoreInfo(static_cast<unsigned>(cpu));
            if (!c) return false;
            cluster = c->clusterId;
        }
        if (cluster >= queues_.size() || !queues_[cluster]) return false;
        auto& q = *queues_[cluster];
        {
            SmartLock::Guard guard(q.lock);
            if (q.stopping || q.jobs.size() >= maxQueuedJobs_ || bytes > maxQueuedBytes_ - q.bytes) return false;
            q.jobs.push_back(QueuedJob{Job(std::forward<Fn>(fn)), bytes});
            q.bytes += bytes;
            q.epoch.fetch_add(1, std::memory_order_relaxed);
        }
        q.epoch.notify_one();
        return true;
    }

    void stop() noexcept {
        for (auto& q : queues_) {
            if (!q) continue;
            SmartLock::Guard guard(q->lock);
            q->stopping = true;
            q->epoch.fetch_add(1, std::memory_order_relaxed);
            guard.unlock();
            q->epoch.notify_all();
        }
        // A worker may request shutdown, but a different thread must join it.
        if (onWorkerThread()) return;
        std::lock_guard<std::mutex> joinGuard(joinMutex_);
        for (auto& worker : workers_)
            if (worker.joinable()) worker.join();
    }

private:
    bool pinned_;
    std::size_t maxQueuedJobs_, maxQueuedBytes_;
    std::mutex joinMutex_;
    PooledVector<SegmentedUniquePtr<Queue>> queues_{BlockMemPool::global()};
    PooledVector<std::thread> workers_{BlockMemPool::global()};
};

// Direct awaitable for offload(): eliminates starter std::function allocation.
template <typename Pool, typename Fn>
class OffloadAwaitable {
public:
    using R = std::invoke_result_t<std::decay_t<Fn>>;
    using StatePtr = std::shared_ptr<ClientOpState<R>>;

    OffloadAwaitable(Pool& pool, Fn&& fn, StatePtr state)
        : pool_(&pool), task_(std::forward<Fn>(fn)), state_(std::move(state)) {}

    bool await_ready() const noexcept { return false; }

    bool await_suspend(std::coroutine_handle<> h) {
        auto st = state_;
        const bool accepted = pool_->enqueue([st, task = std::move(task_)]() mutable {
            try {
                if constexpr (std::is_void_v<R>) {
                    task();
                    st->tryComplete(ClientResult<void>::ok());
                } else {
                    st->tryComplete(ClientResult<R>::ok(task()));
                }
            } catch (...) {
                st->tryComplete(ClientResult<R>::fail(ClientError::ProtocolError));
            }
        });
        if (!accepted) {
            st->tryComplete(ClientResult<R>::fail(ClientError::Overloaded));
        }
        EventLoop* origin = EventLoop::current();
        return state_->suspend(h, origin);
    }

    ClientResult<R> await_resume() { return state_->takeResult(); }

private:
    Pool* pool_;
    std::decay_t<Fn> task_;
    StatePtr state_;
};

// Offload a blocking callable onto a BlockingPool (or any pool with enqueue()),
// suspending the calling coroutine so its EventLoop thread immediately runs other coroutines.
template <typename Pool, typename Fn>
auto offload(Pool& pool, Fn&& fn) {
    using R = std::invoke_result_t<std::decay_t<Fn>>;
    auto state = make_segmented_shared<ClientOpState<R>>();
    return OffloadAwaitable<Pool, Fn>(pool, std::forward<Fn>(fn), std::move(state));
}

}  // namespace bh_net
