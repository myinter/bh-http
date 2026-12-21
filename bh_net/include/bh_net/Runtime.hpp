#pragma once

#ifndef BH_DISABLE_GLOBAL_QUEUES
#define BH_DISABLE_GLOBAL_QUEUES
#endif
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <BHCppHPToolKit/Memory/SegmentedObjectPool.hpp>
#include <BHCppHPToolKit/MultiPlatforms/PlatformThread.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <algorithm>
#include <atomic>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <iostream>
#include <memory>
#include <span>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#if defined(__linux__)
#include <sched.h>
#elif defined(_WIN32)
#include <windows.h>
#endif

namespace bh_net {

// Thread role passed to ThreadAffinitySelector so developers can pin specific subsystems to specific CPU cores.
// 线程职责枚举：供 ThreadAffinitySelector 回调识别不同子系统线程，便于自定义绑核策略。
enum class ThreadRole : std::uint8_t {
    MainAccept = 0,  // Main event loop (accept / timers / HTTP/3 QUIC) | 主事件循环（Accept / 定时器 / HTTP/3）
    HttpIo,          // HTTP/1.1, HTTP/2 & WebSocket I/O loop          | HTTP/1.1、HTTP/2 与 WebSocket I/O 线程
    Worker,          // General fallback CoroutinePool worker          | 通用兜底业务协程工作线程
    HttpWorker,      // Dedicated HTTP/1.1+2+3 business worker         | HTTP 专用业务协程工作线程
    WebSocketWorker, // Dedicated WebSocket business worker            | WebSocket 专用业务协程工作线程
    TcpWorker,       // Dedicated Raw TCP business worker              | Raw TCP 专用业务协程工作线程
    UdpWorker,       // Dedicated Raw UDP business worker              | Raw UDP 专用业务协程工作线程
    TcpIo,           // Raw TCP listener I/O loop                      | Raw TCP 独立监听 I/O 线程
    UdpIo            // Raw UDP listener I/O loop                      | Raw UDP 独立监听 I/O 线程
};

inline const char* threadRoleName(ThreadRole role) noexcept {
    switch (role) {
        case ThreadRole::MainAccept: return "MainAccept";
        case ThreadRole::HttpIo: return "HttpIo";
        case ThreadRole::Worker: return "Worker";
        case ThreadRole::HttpWorker: return "HttpWorker";
        case ThreadRole::WebSocketWorker: return "WebSocketWorker";
        case ThreadRole::TcpWorker: return "TcpWorker";
        case ThreadRole::UdpWorker: return "UdpWorker";
        case ThreadRole::TcpIo: return "TcpIo";
        case ThreadRole::UdpIo: return "UdpIo";
    }
    return "Worker";
}

// Reuse CPUCoreType & CPUCoreInfo directly from BHCppHPToolKit (PlatformThread.hpp).
// 直接复用 BHCppHPToolKit 的 CPUCoreType 与 CPUCoreInfo（不再重复定义）。
using CPUCoreType = multi_platforms::CPUCoreType;
using CPUCoreInfo = multi_platforms::CPUCoreInfo;

struct ThreadAffinityInfo {
    ThreadRole role = ThreadRole::Worker;
    unsigned roleIndex = 0;       // 0-based index within the same role | 同角色内序号（从 0 开始）
    unsigned roleTotal = 1;       // Total threads of this role         | 同角色总线程数
    unsigned totalCpuCount = 1;   // Logical CPU count on this host     | 当前主机逻辑核心总数
    int currentCpu = -1;          // Current OS CPU ID (-1 if unknown)  | 当前所在核心 ID（平台不支持时为 -1）
    std::string_view name;        // Human-readable tag, e.g. Worker#0  | 可读标签，如 "HttpIo#0"、"Worker#2"
};

// Return >= 0 to pin this thread to that logical CPU core; return < 0 to let the OS schedule it freely.
// 返回 >= 0 表示将当前线程绑定到对应逻辑核心；返回 < 0 表示不绑核，交由操作系统自由调度。
using ThreadAffinitySelector =
    std::function<int(const ThreadAffinityInfo& thread, std::span<const CPUCoreInfo> cpus)>;

// Built-in default topology-aware CPU affinity policy used when pinThreadsToCpu=true and no custom selector is set.
// 内置默认绑核策略（当 pinThreadsToCpu=true 且未指定自定义 threadAffinitySelector 时启用）：
// - 优先将 I/O 与各协议 Worker 均匀分布到非超线程的 Big/Medium 物理核；
// - MainAccept 优先放置到 Little 小核（无小核时均匀分布）。
inline int defaultThreadAffinity(const ThreadAffinityInfo& info,
                                 std::span<const CPUCoreInfo> cpus) noexcept {
    if (cpus.empty()) return -1;
    std::vector<unsigned> primaryCores;
    std::vector<unsigned> littleCores;
    primaryCores.reserve(cpus.size());
    for (const auto& c : cpus) {
        if (c.type == CPUCoreType::HyperThread) continue;
        if (c.type == CPUCoreType::Little) {
            littleCores.push_back(c.index);
        } else {
            primaryCores.push_back(c.index);
        }
    }
    if (info.role == ThreadRole::MainAccept && !littleCores.empty()) {
        return static_cast<int>(littleCores[0]);
    }
    const auto& pool = !primaryCores.empty() ? primaryCores : littleCores;
    if (pool.empty()) {
        return static_cast<int>(cpus[info.roleIndex % cpus.size()].index);
    }
    const unsigned roleOffset = static_cast<unsigned>(info.role);
    return static_cast<int>(pool[(roleOffset + info.roleIndex) % pool.size()]);
}

inline int currentCpuId() noexcept {
#if defined(__linux__)
    return ::sched_getcpu();
#elif defined(_WIN32)
    return static_cast<int>(::GetCurrentProcessorNumber());
#else
    return -1;
#endif
}

class EventLoop;

// Coroutine task owned and resumed exclusively on its assigned EventLoop thread.
class Task {
public:
    struct promise_type {
        std::exception_ptr error;

        static void* operator new(std::size_t size) {
            return ::operator new(size);
        }

        static void operator delete(void* ptr, std::size_t) noexcept {
            ::operator delete(ptr);
        }

        Task get_return_object() noexcept {
            return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { error = std::current_exception(); }
    };

    using Handle = std::coroutine_handle<promise_type>;

    explicit Task(Handle handle) : handle_(handle) {}
    Task(Task&& other) noexcept : handle_(std::exchange(other.handle_, {})) {}
    Task& operator=(Task&&) = delete;
    Task(const Task&) = delete;

    ~Task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    bool valid() const noexcept { return static_cast<bool>(handle_); }
    Handle release() noexcept { return std::exchange(handle_, {}); }

private:
    Handle handle_;
};

// Single-threaded bounded coroutine event loop with optional CPU affinity pinning.
class EventLoop {
public:
    EventLoop(unsigned cpu, std::size_t maxPending = 4096, bool pinToCpu = true,
              ThreadAffinitySelector selector = nullptr,
              unsigned roleIndex = 0, unsigned roleTotal = 1, unsigned totalCpus = 1,
              ThreadRole role = ThreadRole::Worker)
        : maxPending_(maxPending),
          queue_(BlockMemPool::global(), maxPending),
          worker_([this, cpu, pinToCpu, selector = std::move(selector), roleIndex, roleTotal, totalCpus, role] {
              const auto& topo = multi_platforms::getCPUCoreInfos();
              if (selector) {
                  const std::string label = std::string(threadRoleName(role)) + "#" + std::to_string(roleIndex);
                  ThreadAffinityInfo info{role, roleIndex, roleTotal, totalCpus,
                                          currentCpuId(), label};
                  const int targetCpu = selector(info, topo);
                  if (targetCpu >= 0) {
                      multi_platforms::bindCurrentThreadToCPU(static_cast<unsigned>(targetCpu));
                  }
              } else if (pinToCpu) {
                  const std::string label = std::string(threadRoleName(role)) + "#" + std::to_string(roleIndex);
                  ThreadAffinityInfo info{role, roleIndex, roleTotal, totalCpus,
                                          currentCpuId(), label};
                  const int targetCpu = defaultThreadAffinity(info, topo);
                  if (targetCpu >= 0) {
                      multi_platforms::bindCurrentThreadToCPU(static_cast<unsigned>(targetCpu));
                  } else {
                      multi_platforms::bindCurrentThreadToCPU(cpu);
                  }
              }
              run();
          }) {}

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;
    ~EventLoop() { stop(); }

    // Fast lock-free pre-check to reject overload before allocating a coroutine frame.
    bool hasCapacity() const noexcept {
        return acceptingAtomic_.load(std::memory_order_relaxed) &&
               pendingAtomic_.load(std::memory_order_relaxed) < maxPending_;
    }

    bool dispatch(Task task) { return tryDispatch(task); }

    bool tryDispatch(Task& task) {
        SmartLock::Guard lock(queueLock_);
        if (!task.valid() || !accepting_ || queue_.empty() || pending_ >= queue_.size()) {
            return false;
        }
        const bool needWake = waiting_;
        enqueue(task.release());
        ++pending_;
        pendingAtomic_.store(pending_, std::memory_order_relaxed);
        if (needWake) {
            waiting_ = false;
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
            lock.unlock();
            wakeEpoch_.notify_one();
        }
        return true;
    }

    // Reserve capacity before invoking factory() to avoid allocating coroutine frames on overload.
    template <typename TaskFactory>
    bool tryDispatchLazy(TaskFactory&& factory) {
        if (!hasCapacity()) {
            return false;
        }
        Task task = factory();
        return tryDispatch(task);
    }

    struct Yield {
        EventLoop& loop;
        bool await_ready() const noexcept { return false; }
        void await_suspend(Task::Handle handle) {
            if (!loop.onThread()) {
                throw std::logic_error("Task cannot yield to another EventLoop");
            }
            loop.requeue(handle);
        }
        void await_resume() const noexcept {}
    };

    Yield yield() noexcept { return Yield{*this}; }
    bool onThread() const noexcept { return current_ == this; }
    static EventLoop* current() noexcept { return current_; }

    // Resume a suspended Task belonging to this EventLoop from any I/O thread.
    // 从任意 I/O 线程唤醒归属于本 EventLoop 的已挂起协程（不重复增加 pending_ 计数）。
    void resume(Task::Handle h) {
        if (!h) return;
        SmartLock::Guard lock(queueLock_);
        const bool needWake = waiting_;
        if (!queue_.empty() && queued_ < queue_.size()) {
            enqueue(h);
        } else {
            // Never silently drop a pending coroutine handle (prevents frame leak and stop() hang).
            overflow_.push_back(h);
        }
        if (needWake) {
            waiting_ = false;
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
            lock.unlock();
            wakeEpoch_.notify_one();
        }
    }

    void stop() noexcept {
        {
            SmartLock::Guard lock(queueLock_);
            accepting_ = false;
            acceptingAtomic_.store(false, std::memory_order_relaxed);
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
        }
        wakeEpoch_.notify_one();
        if (worker_.joinable() && !onThread()) {
            worker_.join();
        }
    }

private:
    void requeue(Task::Handle h) {
        SmartLock::Guard lock(queueLock_);
        if (!queue_.empty() && queued_ < queue_.size()) {
            enqueue(h);
        } else {
            overflow_.push_back(h);
        }
    }

    void enqueue(Task::Handle handle) noexcept {
        queue_[(head_ + queued_) % queue_.size()] = handle;
        ++queued_;
    }

    void run() noexcept {
        current_ = this;
        constexpr std::size_t kBatchMax = 32;
        Task::Handle batch[kBatchMax];
        std::size_t completed = 0;
        for (;;) {
            std::size_t count = 0;
            {
                SmartLock::Guard lock(queueLock_);
                waiting_ = false;
                if (completed > 0) {
                    pending_ -= completed;
                    pendingAtomic_.store(pending_, std::memory_order_relaxed);
                    completed = 0;
                }
                if (queued_ == 0 && overflow_.empty()) {
                    if (!accepting_ && pending_ == 0) {
                        return;
                    }
                    waiting_ = true;
                    const auto observed = wakeEpoch_.load(std::memory_order_relaxed);
                    lock.unlock();
                    wakeEpoch_.wait(observed, std::memory_order_relaxed);
                    continue;
                }
                const std::size_t qsize = queue_.size();
                const std::size_t take = std::min(queued_, kBatchMax);
                for (std::size_t i = 0; i < take; ++i) {
                    batch[i] = std::exchange(queue_[head_], Task::Handle{});
                    if (++head_ == qsize) head_ = 0;
                }
                queued_ -= take;
                count = take;
                while (count < kBatchMax && !overflow_.empty()) {
                    batch[count++] = overflow_.back();
                    overflow_.pop_back();
                }
            }

            for (std::size_t i = 0; i < count; ++i) {
                Task::Handle h = batch[i];
                h.resume();
                if (h.done()) {
                    if (h.promise().error) {
                        try {
                            std::rethrow_exception(h.promise().error);
                        } catch (const std::exception& e) {
                            std::cerr << "bh_net::Task: " << e.what() << '\n';
                        } catch (...) {
                            std::cerr << "bh_net::Task: unknown exception\n";
                        }
                    }
                    h.destroy();
                    ++completed;
                }
            }
        }
    }

    const std::size_t maxPending_;
    alignas(64) std::atomic<std::size_t> pendingAtomic_{0};
    std::atomic<bool> acceptingAtomic_{true};
    alignas(64) SmartLock queueLock_;
    std::atomic<std::uint64_t> wakeEpoch_{0};
    PooledVector<Task::Handle> queue_;
    std::vector<Task::Handle> overflow_;
    std::size_t head_ = 0;
    std::size_t queued_ = 0;
    bool accepting_ = true;
    bool waiting_ = false;
    std::size_t pending_ = 0;
    inline static thread_local EventLoop* current_ = nullptr;
    std::thread worker_;
};

template <typename Fn>
inline Task makeTask(Fn job) {
    job();
    co_return;
}

// Round-robin bounded coroutine worker pool with overload pre-check and CPU pinning.
class CoroutinePool {
public:
    CoroutinePool(unsigned workerCount, std::size_t maxPending = 4,
                  bool pinToCpu = true, unsigned firstCpu = 0,
                  ThreadAffinitySelector selector = nullptr,
                  ThreadRole role = ThreadRole::Worker) {
        const unsigned count = std::max(1u, workerCount);
        const unsigned cpus = availableCpuCount();
        loops_.reserve(count);
        for (unsigned index = 0; index < count; ++index) {
            const unsigned cpu = (firstCpu + index) % cpus;
            loops_.push_back(std::make_unique<EventLoop>(
                cpu, maxPending, pinToCpu, selector, index, count, cpus, role));
        }
    }

    // Dispatch to a deterministic worker shard (e.g. conn->id()) to preserve per-connection FIFO order.
    // 按固定分片键（如连接 ID）派发到同一 Worker 线程，保证单连接消息严格 FIFO 保序。
    bool dispatchTo(std::uint64_t shardKey, Task task) {
        if (loops_.empty()) return false;
        return loops_[static_cast<std::size_t>(shardKey % loops_.size())]->tryDispatch(task);
    }

    static unsigned availableCpuCount() noexcept {
        return std::max(1u, multi_platforms::getCPUCount());
    }

    static bool configureHugePages(std::string_view mode) {
        if (mode.empty() || mode == "off") return true;
        if (mode == "2M") return BlockMemPool::enableHugePages(BlockMemPool::HugePageSize::MiB2);
        if (mode == "1G") return BlockMemPool::enableHugePages(BlockMemPool::HugePageSize::GiB1);
        throw std::invalid_argument("Huge pages mode must be off, 2M or 1G");
    }

    bool hasCapacity() const noexcept {
        for (const auto& loop : loops_) {
            if (loop->hasCapacity()) return true;
        }
        return false;
    }

    // Rejects overload before invoking factory() — zero coroutine frame allocation on 503.
    template <typename TaskFactory>
    bool dispatchLazy(TaskFactory&& factory) {
        const auto start = next_.fetch_add(1, std::memory_order_relaxed);
        const auto count = loops_.size();
        std::size_t candidate = count;
        for (std::size_t index = 0; index < count; ++index) {
            const auto slot = (start + index) % count;
            if (loops_[slot]->hasCapacity()) {
                candidate = slot;
                break;
            }
        }
        if (candidate == count) {
            return false;
        }
        Task task = factory();
        for (std::size_t index = 0; index < count; ++index) {
            if (loops_[(candidate + index) % count]->tryDispatch(task)) {
                return true;
            }
        }
        return false;
    }

    template <typename Fn,
              std::enable_if_t<!std::is_same_v<std::decay_t<Fn>, Task> &&
                                   !std::is_same_v<std::decay_t<Fn>, std::function<void()>>,
                               int> = 0>
    bool dispatch(Fn&& job) {
        return dispatchLazy([job = std::forward<Fn>(job)]() mutable {
            return makeTask(std::move(job));
        });
    }

    bool dispatch(std::function<void()> job) {
        return dispatchLazy([job = std::move(job)]() mutable {
            return makeTask(std::move(job));
        });
    }

    bool dispatch(Task task) {
        const auto start = next_.fetch_add(1, std::memory_order_relaxed);
        const auto count = loops_.size();
        for (std::size_t index = 0; index < count; ++index) {
            if (loops_[(start + index) % count]->tryDispatch(task)) {
                return true;
            }
        }
        return false;
    }

    void stop() noexcept {
        for (auto& loop : loops_) {
            loop->stop();
        }
    }

    bool onWorkerThread() const noexcept {
        for (const auto& loop : loops_) if (loop->onThread()) return true;
        return false;
    }

    std::size_t workerCount() const noexcept { return loops_.size(); }

private:
    std::vector<std::unique_ptr<EventLoop>> loops_;
    std::atomic<std::size_t> next_{0};
};

}  // namespace bh_net
