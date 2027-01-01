// Copyright 2010, Shuo Chen.  All rights reserved.
// http://code.google.com/p/muduo/
//
// Use of this source code is governed by a BSD-style license
// that can be found in the License file.

// Author: Shuo Chen (chenshuo at chenshuo dot com)

// Taken from Muduo and modified
// Copyright 2016, Tao An.  All rights reserved.
// https://github.com/an-tao/trantor
//
// Use of this source code is governed by a BSD-style license
// that can be found in the License file.

// Author: Tao An

#pragma once
#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include <trantor/net/IoDiagnostics.h>
#include <trantor/net/callbacks.h>
#include <trantor/utils/NonCopyable.h>
#include <trantor/utils/Date.h>
#include <trantor/utils/LockFreeQueue.h>
#include <trantor/utils/PooledFunc.h>
#include <trantor/exports.h>
#include <thread>
#include <memory>
#include <vector>
#include <queue>
#include <deque>
#include <functional>
#include <chrono>
#include <limits>
#include <atomic>
#include <array>
#include <optional>
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/HPContainer/PooledDeque.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

namespace trantor
{
class Poller;
class TimerQueue;
class Channel;
class EventLoop;
#if !defined(_WIN32)
extern thread_local EventLoop *t_loopInThisThread;
#endif
using ChannelList = std::vector<Channel *>;
struct ReadyEvent
{
    Channel *channel;
    int revents;
};
using PooledChannelList = PooledVector<ReadyEvent>;
using Func = PooledFunc;
using TimerId = uint64_t;
enum
{
    InvalidTimerId = 0
};

/**
 * @brief As the name implies, this class represents an event loop that runs in
 * a particular thread. The event loop can handle network I/O events and timers
 * in asynchronous mode.
 * @note An event loop object always belongs to a separate thread, and there is
 * one event loop object at most in a thread. We can call an event loop object
 * the event loop of the thread it belongs to, or call that thread the thread of
 * the event loop.
 */
class TRANTOR_EXPORT EventLoop : NonCopyable
{
  public:
    struct SchedulingOptions
    {
        size_t readyBatchLimit = 256;
        std::chrono::microseconds eventBudget{1000};
        std::chrono::microseconds taskBudget{1000};
        // Opt in after measuring the workload on the target host.
        bool adaptiveIoBudgets = false;
#ifdef BH_TRANTOR_ADAPTIVE_READY
        bool adaptiveReadyBatch = false; // Linux epoll only
#endif
    };
    EventLoop();
    ~EventLoop();

    // Configure on the owner thread before loop() starts. A callback is never
    // interrupted; time limits are checked between callbacks.
    bool setSchedulingOptions(const SchedulingOptions &options);
    // May be changed on the owner loop after startup.
#ifdef BH_TRANTOR_ADAPTIVE_READY
    void setAdaptiveReadyBatch(bool enabled);
#endif
    void setAdaptiveIoBudgets(bool enabled)
    {
        assertInLoopThread();
        scheduling_.adaptiveIoBudgets = enabled;
    }

    // Owner thread only. Bulk work can use more of an otherwise quiet loop.
    size_t ioByteBudget(bool bulk) const noexcept
    {
        if (!scheduling_.adaptiveIoBudgets) return 64 * 1024;
        if (ioTaskPressure_ || ioReadyCount_ >= 64) return 16 * 1024;
        if (ioReadyCount_ >= 16) return 32 * 1024;
        return bulk && ioReadyCount_ <= 8 ? 256 * 1024 : 64 * 1024;
    }

    /**
     * @brief Run the event loop. This method will be blocked until the event
     * loop exits.
     *
     */
    void loop();

    /**
     * @brief Let the event loop quit.
     *
     */
    void quit();

    // Read on the owner thread. Wakeup counts include producer threads.
    io_diagnostics::Counters ioDiagnostics() const noexcept;
    void resetIoDiagnostics() noexcept;

    /**
     * @brief Assertion that the current thread is the thread to which the event
     * loop belongs. If the assertion fails, the program aborts.
     */
    void assertInLoopThread()
    {
        if (!isInLoopThread())
        {
            abortNotInLoopThread();
        }
    };
#ifdef __linux__
    /**
     * @brief Make the timer queue works after calling the fork() function.
     *
     */
    void resetTimerQueue();
#endif
    /**
     * @brief Make the event loop works after calling the fork() function.
     *
     */
    void resetAfterFork();

    /** Return the current monotonic time. This remains accurate during long callbacks. */
    // 缓存每个 poll 周期的时钟，供 I/O 活动时间戳与调度预算共用，避免每个回调读取时钟。
    std::chrono::steady_clock::time_point steadyNow() const noexcept
    {
        return loopNow_;
    }

    /**
     * @brief Return true if the current thread is the thread to which the event
     * loop belongs.
     *
     * @return true
     * @return false
     */
    bool isInLoopThread() const noexcept
    {
#if !defined(_WIN32)
        return t_loopInThisThread == this;
#else
        return threadId_ == std::this_thread::get_id();
#endif
    };

    /**
     * @brief Get the event loop of the current thread. Return nullptr if there
     * is no event loop in the current thread.
     *
     * @return EventLoop*
     */
    static EventLoop *getEventLoopOfCurrentThread();

    /**
     * @brief Run the function f in the thread of the event loop.
     *
     * @param f
     * @note If the current thread is the thread of the event loop, the function
     * f is executed directly before the method exiting.
     */
    template <typename Functor>
    inline void runInLoop(Functor &&f)
    {
        if (isInLoopThread())
        {
            f();
        }
        else
        {
            queueInLoop(std::forward<Functor>(f));
        }
    }

    /**
     * @brief Run the function f in the thread of the event loop.
     *
     * @param f
     * @note The difference between this method and the runInLoop() method is
     * that the function f is executed after the method exiting no matter if the
     * current thread is the thread of the event loop.
     */
    void queueInLoop(const Func &f);
    void queueInLoop(Func &&f);

    // Thread safe. Destruction is queued on this loop and may run only
    // after the current callback returns.
    void queueConnectionDestruction(const TcpConnectionPtr &connection);

    /**
     * @brief Run a function at a time point.
     *
     * @param time The time to run the function.
     * @param cb The function to run.
     * @return TimerId The ID of the timer.
     */
    TimerId runAt(const Date &time, const Func &cb);
    TimerId runAt(const Date &time, Func &&cb);

    /**
     * @brief Run a function after a period of time.
     *
     * @param delay Represent the period of time in seconds.
     * @param cb The function to run.
     * @return TimerId The ID of the timer.
     */
    TimerId runAfter(double delay, const Func &cb);
    TimerId runAfter(double delay, Func &&cb);

    /**
     * @brief Run a function at a steady-clock time point (used by coroutine timers).
     */
    TimerId runAtSteady(const std::chrono::steady_clock::time_point &when,
                        const Func &cb);
    TimerId runAtSteady(const std::chrono::steady_clock::time_point &when,
                        Func &&cb);

    /**
     * @brief Run a function after a period of time.
     * @note Users could use chrono literals to represent a time duration
     * For example:
     * @code
       runAfter(5s, task);
       runAfter(10min, task);
       @endcode
     */
    TimerId runAfter(const std::chrono::duration<double> &delay, const Func &cb)
    {
        return runAfter(delay.count(), cb);
    }
    TimerId runAfter(const std::chrono::duration<double> &delay, Func &&cb)
    {
        return runAfter(delay.count(), std::move(cb));
    }

    /**
     * @brief Repeatedly run a function every period of time.
     *
     * @param interval The duration in seconds.
     * @param cb The function to run.
     * @return TimerId The ID of the timer.
     */
    TimerId runEvery(double interval, const Func &cb);
    TimerId runEvery(double interval, Func &&cb);

    /**
     * @brief Repeatedly run a function every period of time.
     * Users could use chrono literals to represent a time duration
     * For example:
     * @code
       runEvery(5s, task);
       runEvery(10min, task);
       runEvery(0.1h, task);
       @endcode
     */
    TimerId runEvery(const std::chrono::duration<double> &interval,
                     const Func &cb)
    {
        return runEvery(interval.count(), cb);
    }
    TimerId runEvery(const std::chrono::duration<double> &interval, Func &&cb)
    {
        return runEvery(interval.count(), std::move(cb));
    }

    /**
     * @brief Invalidate the timer identified by the given ID.
     *
     * @param id The ID of the timer.
     */
    void invalidateTimer(TimerId id);

    /**
     * @brief Move the EventLoop to the current thread, this method must be
     * called before the loop is running.
     *
     */
    void moveToCurrentThread();

    /**
     * @brief Update channel status. This method is usually used internally.
     *
     * @param chl
     */
    void updateChannel(Channel *chl);

    /**
     * @brief Remove a channel from the event loop. This method is usually used
     * internally.
     *
     * @param chl
     */
    void removeChannel(Channel *chl);

    /**
     * @brief Return the index of the event loop.
     *
     * @return size_t
     */
    size_t index()
    {
        return index_;
    }

    /**
     * @brief Set the index of the event loop.
     *
     * @param index
     */
    void setIndex(size_t index)
    {
        index_ = index;
    }

    /**
     * @brief Return true if the event loop is running.
     *
     * @return true
     * @return false
     */
    bool isRunning()
    {
        return looping_.load(std::memory_order_acquire) &&
               (!quit_.load(std::memory_order_acquire));
    }

    /**
     * @brief Check if the event loop is calling a function.
     *
     * @return true
     * @return false
     */
    bool isCallingFunctions()
    {
        return callingFuncs_;
    }

    /**
     * @brief Run functions when the event loop quits
     *
     * @param cb the function to run
     * @note the function runs on the thread that quits the EventLoop
     */
    void runOnQuit(Func &&cb);
    void runOnQuit(const Func &cb);

    // Lazy, owner-thread initialization. A failed probe is cached per loop.
    class IoUringContext *tryIoUring();
  private:
    bool dispatchChannel(Channel *channel, int revents, bool checkRemoved = true);
    void abortNotInLoopThread();
    void wakeup();
    void wakeupRead();
    std::atomic<bool> looping_;
    std::thread::id threadId_;
    std::atomic<bool> quit_;
    std::shared_ptr<Poller> poller_;
#ifdef BH_TRANTOR_IO_URING
    std::unique_ptr<class IoUringContext> uring_;
#endif
    bool uringProbed_{false};

    PooledChannelList activeChannels_{BlockMemPool::global()};
    Channel *currentActiveChannel_;
    SchedulingOptions scheduling_;
    std::chrono::steady_clock::time_point loopNow_{std::chrono::steady_clock::now()};
    size_t ioReadyCount_ = 0;
    bool ioTaskPressure_ = false;
    // Channel addresses are compared only, including after destruction.
    std::array<Channel *, 8> removedInline_{};
    size_t removedCount_ = 0;
    std::optional<PooledHashMap<Channel *, bool>> removedOverflow_;
    void rememberRemoved(Channel *channel);
    bool wasRemoved(Channel *channel) const;
    void clearRemoved() noexcept;
    std::chrono::steady_clock::time_point dispatchStart_;
    size_t dispatchedSinceYield_ = 0;

    bool eventHandling_;
    struct QueuedTask
    {
        Func function;
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
        std::chrono::steady_clock::time_point enqueued;
#endif
    };
    alignas(64) MpscRingQueue<QueuedTask> funcs_;
    alignas(64) std::array<QueuedTask, 64> remoteTasks_;
    size_t remoteIndex_ = 0, remoteCount_ = 0;
    bool hasRemoteTasks()
    {
        return remoteIndex_ < remoteCount_ || !funcs_.empty();
    }
    bool takeRemoteTask(QueuedTask &task);
    SmartLock destructionMutex_;
    PooledVector<TcpConnectionPtr> pendingDestructions_{BlockMemPool::global()};
    size_t destructionIndex_ = 0;
    bool destructionScheduled_ = false;
    void drainConnectionDestructions();
    // Owner-loop destruction is still deferred until after dispatch, but
    // does not contend with producers posting from other threads.
    PooledVector<TcpConnectionPtr> localDestructions_{BlockMemPool::global()};
    size_t localDestructionIndex_ = 0;
    bool localDestructionScheduled_ = false;
    void drainLocalDestructions();
    // Only the owner thread accesses this queue. Tasks posted while consuming
    // a batch are left for the next loop turn.
    PooledDeque<QueuedTask> localFuncs_;
    std::atomic<std::uint64_t> diagnosticTaskDepth_{0};
    SegmentedUniquePtr<TimerQueue> timerQueue_;
    MpscQueue<Func> funcsOnQuit_;
    bool callingFuncs_{false};
    // 记录是否已经向唤醒 fd 写入过一次通知。
    // 多个生产者在事件循环尚未读取该通知时共享同一次唤醒，避免每次 queueInLoop 都触发一次 write 系统调用。
    // 跨线程热原子字段独立占缓存行，避免与 loop 线程独占状态及彼此发生伪共享。
    alignas(64) std::atomic<bool> wakeupPending_{false};
    // I/O 线程正在（或即将）阻塞在 poll；生产者据此决定是否需要写唤醒 fd。
    alignas(64) std::atomic<bool> polling_{false};
    alignas(64) std::atomic<std::uint64_t> diagnosticWakeups_{0};
    std::atomic<std::uint64_t> diagnosticWakeWrites_{0};
#ifdef __linux__
    int wakeupFd_;
    SegmentedUniquePtr<Channel> wakeupChannelPtr_;
#elif defined _WIN32
#else
    int wakeupFd_[2];
    SegmentedUniquePtr<Channel> wakeupChannelPtr_;
#endif

    bool doRunInLoopFuncs(bool drainAll = false);
#ifdef _WIN32
    size_t index_{size_t(-1)};
#else
    size_t index_{std::numeric_limits<size_t>::max()};
#endif
    EventLoop **threadLocalLoopPtr_;
};

}  // namespace trantor
