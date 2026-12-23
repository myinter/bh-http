#pragma once

#include "bh_net/Runtime.hpp"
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

    bool tryComplete(Result res) {
        std::coroutine_handle<> toResume;
        EventLoop* originLoop = nullptr;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (completed_) return false;
            completed_ = true;
            result_ = std::move(res);
            toResume = std::exchange(waiter_, {});
            originLoop = originLoop_;
        }
        if (toResume) {
            if (originLoop) {
                originLoop->resume(Task::Handle::from_address(toResume.address()));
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
        return true;
    }

    Result takeResult() {
        std::lock_guard<std::mutex> lock(mu_);
        return std::move(result_);
    }

private:
    mutable std::mutex mu_;
    bool completed_ = false;
    Result result_{};
    std::coroutine_handle<> waiter_{};
    EventLoop* originLoop_ = nullptr;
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
public:
    explicit BlockingPool(unsigned threads = 4,
                          bool pinToCpu = false,
                          ThreadAffinitySelector selector = nullptr,
                          unsigned workerCoresPerIo = 0) {
        const unsigned count = threads > 0 ? threads : 1u;
        const auto& topo = multi_platforms::getCPUCoreInfos();
        const unsigned totalCpus = std::max(1u, static_cast<unsigned>(topo.size()));
        workers_.reserve(count);
        for (unsigned i = 0; i < count; ++i) {
            int targetCpu = -1;
            if (selector || pinToCpu) {
                const std::string label = "BlockingIo#" + std::to_string(i);
                ThreadAffinityInfo info{ThreadRole::BlockingIo, i, count, totalCpus,
                                        currentCpuId(), label};
                targetCpu = selector
                    ? selector(info, topo)
                    : defaultThreadAffinity(info, topo, workerCoresPerIo);
            }
            workers_.emplace_back([this, targetCpu] {
                if (targetCpu >= 0) {
                    multi_platforms::bindCurrentThreadToCPU(static_cast<unsigned>(targetCpu));
                }
                run();
            });
        }
    }

    std::size_t threadCount() const noexcept { return workers_.size(); }

    ~BlockingPool() { stop(); }
    BlockingPool(const BlockingPool&) = delete;
    BlockingPool& operator=(const BlockingPool&) = delete;

    template <typename Fn>
    bool enqueue(Fn&& fn) {
        {
            SmartLock::Guard guard(lock_);
            if (stopping_) return false;
            queue_.push_back(std::forward<Fn>(fn));
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
        }
        wakeEpoch_.notify_one();
        return true;
    }

    void stop() noexcept {
        {
            SmartLock::Guard guard(lock_);
            if (stopping_) return;
            stopping_ = true;
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
        }
        wakeEpoch_.notify_all();
        for (auto& w : workers_) {
            if (w.joinable()) w.join();
        }
    }

private:
    using Job = PooledFunction<void(), 64>;

    void run() noexcept {
        for (;;) {
            Job job;
            {
                SmartLock::Guard guard(lock_);
                if (queue_.empty()) {
                    if (stopping_) return;
                    const auto observed = wakeEpoch_.load(std::memory_order_relaxed);
                    guard.unlock();
                    wakeEpoch_.wait(observed, std::memory_order_relaxed);
                    continue;
                }
                job = std::move(queue_.front());
                queue_.pop_front();
            }
            if (job) {
                try {
                    job();
                } catch (...) {
                }
            }
        }
    }

    SmartLock lock_;
    std::atomic<std::uint64_t> wakeEpoch_{0};
    PooledList<Job> queue_{BlockMemPool::global()};
    bool stopping_ = false;
    std::vector<std::thread> workers_;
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
