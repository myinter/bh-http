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
#include <stdexcept>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace bh_net {

class EventLoop;

// Coroutine task owned and resumed exclusively on its assigned EventLoop thread.
class Task {
public:
    struct promise_type {
        std::exception_ptr error;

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
    EventLoop(unsigned cpu, std::size_t maxPending = 4096, bool pinToCpu = true)
        : maxPending_(maxPending),
          queue_(BlockMemPool::global(), maxPending),
          worker_([this, cpu, pinToCpu] {
              if (pinToCpu) {
                  multi_platforms::bindCurrentThreadToCPU(cpu);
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
        if (!task.valid() || !accepting_ || pending_ >= queue_.size()) {
            return false;
        }
        auto* item = taskItems_.allocate();
        item->handle = task.release();
        const bool wasEmpty = queued_ == 0;
        enqueue(item);
        ++pending_;
        pendingAtomic_.store(pending_, std::memory_order_relaxed);
        if (wasEmpty) {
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

    void stop() noexcept {
        {
            SmartLock::Guard lock(queueLock_);
            accepting_ = false;
            acceptingAtomic_.store(false, std::memory_order_relaxed);
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
        }
        wakeEpoch_.notify_one();
        if (worker_.joinable()) {
            worker_.join();
        }
    }

private:
    struct TaskItem : PooledObject<TaskItem> {
        Task::Handle handle{};
    };

    void requeue(Task::Handle h) {
        SmartLock::Guard lock(queueLock_);
        auto* item = taskItems_.allocate();
        item->handle = h;
        enqueue(item);
    }

    void enqueue(TaskItem* item) noexcept {
        queue_[(head_ + queued_) % queue_.size()] = item;
        ++queued_;
    }

    void run() noexcept {
        current_ = this;
        for (;;) {
            Task::Handle h;
            {
                SmartLock::Guard lock(queueLock_);
                if (queued_ == 0) {
                    if (!accepting_ && pending_ == 0) {
                        return;
                    }
                    const auto observed = wakeEpoch_.load(std::memory_order_relaxed);
                    lock.unlock();
                    wakeEpoch_.wait(observed, std::memory_order_relaxed);
                    continue;
                }
                auto* item = std::exchange(queue_[head_], nullptr);
                h = item->handle;
                taskItems_.deallocate(item);
                head_ = (head_ + 1) % queue_.size();
                --queued_;
            }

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
                SmartLock::Guard lock(queueLock_);
                --pending_;
                pendingAtomic_.store(pending_, std::memory_order_relaxed);
            }
        }
    }

    const std::size_t maxPending_;
    SmartLock queueLock_;
    std::atomic<std::uint64_t> wakeEpoch_{0};
    std::atomic<std::size_t> pendingAtomic_{0};
    std::atomic<bool> acceptingAtomic_{true};
    SegmentedObjectPool<TaskItem> taskItems_;
    PooledVector<TaskItem*> queue_;
    std::size_t head_ = 0;
    std::size_t queued_ = 0;
    bool accepting_ = true;
    std::size_t pending_ = 0;
    inline static thread_local EventLoop* current_ = nullptr;
    std::thread worker_;
};

inline Task makeTask(std::function<void()> job) {
    job();
    co_return;
}

// Round-robin bounded coroutine worker pool with overload pre-check and CPU pinning.
class CoroutinePool {
public:
    CoroutinePool(unsigned workerCount, std::size_t maxPending,
                  bool pinToCpu = true, unsigned firstCpu = 0) {
        const unsigned count = std::max(1u, workerCount);
        const unsigned cpus = availableCpuCount();
        loops_.reserve(count);
        for (unsigned index = 0; index < count; ++index) {
            const unsigned cpu = (firstCpu + index) % cpus;
            loops_.push_back(std::make_unique<EventLoop>(cpu, maxPending, pinToCpu));
        }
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
