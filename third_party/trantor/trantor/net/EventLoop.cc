#ifdef BH_TRANTOR_IO_URING
#include <trantor/net/inner/uring/IoUringContext.h>
#endif
#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include <BHCppHPToolKit/Memory/PoolLocalCache.hpp>
#include <trantor/net/inner/TlsDiagnostics.h>
#include <trantor/net/inner/IoDiagnostics.h>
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

#include <trantor/net/EventLoop.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/utils/Logger.h>

#include "Poller.h"
#include "TimerQueue.h"
#include "Channel.h"

#include <thread>
#include <assert.h>
#ifdef _WIN32
#include <windows.h>
#include <io.h>
#include <synchapi.h>
#ifndef _SSIZE_T_DEFINED
using ssize_t = long long;
#endif
#else
#include <poll.h>
#endif
#include <iostream>
#ifdef __linux__
#include <sys/eventfd.h>
#if defined(BH_TRANTOR_DIRECT_EPOLL) || defined(BH_TRANTOR_IO_URING)
#include "inner/poller/EpollPoller.h"
#if BH_TRANTOR_PREFETCH_DISTANCE > 0
#include "inner/TcpConnectionImpl.h"
#endif
#endif
#endif
#include <functional>
#ifndef _WIN32
#include <unistd.h>
#endif
#include <algorithm>
#include <signal.h>
#include <fcntl.h>
#include <exception>
#include <cerrno>

namespace trantor
{
#ifdef __linux__
int createEventfd()
{
    int evtfd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (evtfd < 0)
    {
        std::cout << "Failed in eventfd" << std::endl;
        abort();
    }

    return evtfd;
}
#endif
// 通知通道持续失败时，限制已入队任务等待下一次轮询的时间。
constexpr int64_t kPollTimeNs = 1000LL * 1000 * 1000;
thread_local EventLoop *t_loopInThisThread = nullptr;

EventLoop::EventLoop()
    : looping_(false),
      threadId_(std::this_thread::get_id()),
      quit_(false),
      poller_(Poller::newPoller(this)),
      currentActiveChannel_(nullptr),
      eventHandling_(false),
      timerQueue_(make_segmented_unique<TimerQueue>(this)),
#ifdef __linux__
      wakeupFd_(createEventfd()),
      wakeupChannelPtr_(make_segmented_unique<Channel>(this, wakeupFd_)),
#endif
      threadLocalLoopPtr_(&t_loopInThisThread)
{
    if (t_loopInThisThread)
    {
        LOG_FATAL << "There is already an EventLoop in this thread";
        exit(-1);
    }
    t_loopInThisThread = this;
#ifdef BH_TRANTOR_USE_TIMERFD
    // Channel registration requires the loop's thread-local owner to be set.
    try
    {
        timerQueue_->reset();
    }
    catch (...)
    {
        t_loopInThisThread = nullptr;
        throw;
    }
#endif
    activeChannels_.reserve(256);
#if defined(__linux__) && defined(BH_TRANTOR_BENCH_READY_LIMIT)
    scheduling_.readyBatchLimit = BH_TRANTOR_BENCH_READY_LIMIT;
    poller_->setReadyBatchLimit(scheduling_.readyBatchLimit);
#endif
#ifdef __linux__
    wakeupChannelPtr_->setRawCallbacks(
        this, [](void *owner) { static_cast<EventLoop *>(owner)->wakeupRead(); },
        nullptr, nullptr, nullptr);
    wakeupChannelPtr_->enableReading();
#elif !defined _WIN32
#ifdef __APPLE__
    poller_->setWakeupFlag(wakeupPending_);
#endif
    auto r = pipe(wakeupFd_);
    (void)r;
    assert(!r);
    fcntl(wakeupFd_[0], F_SETFL, O_NONBLOCK | O_CLOEXEC);
    fcntl(wakeupFd_[1], F_SETFL, O_NONBLOCK | O_CLOEXEC);
    wakeupChannelPtr_ = make_segmented_unique<Channel>(this, wakeupFd_[0]);
    wakeupChannelPtr_->setRawCallbacks(
        this, [](void *owner) { static_cast<EventLoop *>(owner)->wakeupRead(); },
        nullptr, nullptr, nullptr);
    wakeupChannelPtr_->enableReading();
#else
    poller_->setEventCallback([this](uint64_t event) {
        assert(event == 1);
        // Windows 没有单独的唤醒 fd，通知在 poll 阶段消费，消费后立即允许下一次写入。
        wakeupPending_.exchange(false, std::memory_order_seq_cst);
    });
#endif
}
#ifdef __linux__
void EventLoop::resetTimerQueue()
{
    assertInLoopThread();
    assert(!looping_.load(std::memory_order_acquire));
    timerQueue_->reset();
}
#endif
void EventLoop::resetAfterFork()
{
    poller_->resetAfterFork();
}
EventLoop::~EventLoop()
{
#ifdef _WIN32
    DWORD delay = 1; /* 1 msec */
#else
    struct timespec delay = {0, 1000000}; /* 1 msec */
#endif

    quit();

    // Spin waiting for the loop to exit because
    // this may take some time to complete. We
    // assume the loop thread will *always* exit.
    // If this cannot be guaranteed then one option
    // might be to abort waiting and
    // assert(!looping_) after some delay;
    while (looping_.load(std::memory_order_acquire))
    {
#ifdef _WIN32
        Sleep(delay);
#else
        nanosleep(&delay, nullptr);
#endif
    }

#ifdef BH_TRANTOR_USE_TIMERFD
    timerQueue_.reset();
#endif
#ifdef __linux__
    close(wakeupFd_);
#elif defined _WIN32
#else
    close(wakeupFd_[0]);
    close(wakeupFd_[1]);
#endif
    if (t_loopInThisThread == this)
    {
        t_loopInThisThread = nullptr;
    }
}
EventLoop *EventLoop::getEventLoopOfCurrentThread()
{
    return t_loopInThisThread;
}
void EventLoop::updateChannel(Channel *channel)
{
    assert(channel->ownerLoop() == this);
    assertInLoopThread();
    poller_->updateChannel(channel);
}
void EventLoop::removeChannel(Channel *channel)
{
    assert(channel->ownerLoop() == this);
    assertInLoopThread();
    // A queued task may destroy a channel between two ready callbacks.
    // Remember its address without dereferencing it until this batch ends.
    if (eventHandling_)
        rememberRemoved(channel);
    poller_->removeChannel(channel);
}

bool EventLoop::wasRemoved(Channel *channel) const
{
    if (removedCount_ > removedInline_.size())
        return removedOverflow_->find(channel) != removedOverflow_->end();
    return std::find(removedInline_.begin(), removedInline_.begin() + removedCount_,
                     channel) != removedInline_.begin() + removedCount_;
}

void EventLoop::rememberRemoved(Channel *channel)
{
    if (wasRemoved(channel)) return;
    if (removedCount_ < removedInline_.size())
    {
        removedInline_[removedCount_++] = channel;
        return;
    }
    if (removedCount_ == removedInline_.size())
    {
        if (!removedOverflow_) removedOverflow_.emplace(BlockMemPool::global());
        for (auto *entry : removedInline_) removedOverflow_->try_emplace(entry, true);
        ++removedCount_;
    }
    removedOverflow_->try_emplace(channel, true);
}

void EventLoop::clearRemoved() noexcept
{
    if (removedCount_ > removedInline_.size()) removedOverflow_->clear();
    removedCount_ = 0;
}

#ifdef BH_TRANTOR_ADAPTIVE_READY
void EventLoop::setAdaptiveReadyBatch(bool enabled)
{
    assertInLoopThread();
    scheduling_.adaptiveReadyBatch = enabled;
    poller_->setAdaptiveReadyBatch(enabled);
}

#endif
bool EventLoop::setSchedulingOptions(const SchedulingOptions &options)
{
    if (!isInLoopThread() || looping_.load(std::memory_order_acquire) ||
        options.readyBatchLimit == 0 || options.readyBatchLimit > 1024 ||
        options.eventBudget.count() <= 0 || options.taskBudget.count() <= 0)
        return false;
    scheduling_ = options;
    poller_->setReadyBatchLimit(options.readyBatchLimit);
#ifdef BH_TRANTOR_ADAPTIVE_READY
    poller_->setAdaptiveReadyBatch(options.adaptiveReadyBatch);
#endif
    return true;
}
void EventLoop::quit()
{
    quit_.store(true, std::memory_order_release);

    if (!isInLoopThread())
    {
        wakeup();
    }
}

io_diagnostics::Counters EventLoop::ioDiagnostics() const noexcept
{
    auto counters = io_diagnostics::snapshot();
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
    counters.wakeups = diagnosticWakeups_.load(std::memory_order_relaxed);
    counters.wakeWrites = diagnosticWakeWrites_.load(std::memory_order_relaxed);
#endif
    return counters;
}

void EventLoop::resetIoDiagnostics() noexcept
{
    io_diagnostics::reset();
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
    diagnosticWakeups_.store(0, std::memory_order_relaxed);
    diagnosticWakeWrites_.store(0, std::memory_order_relaxed);
#endif
}

// The event loop needs a scope exit, so here's the simplest most limited
// C++14 scope exit available (from
// https://stackoverflow.com/a/42506763/3173540)
//
// TODO: If this is needed anywhere else, introduce a proper on_exit from, for
// example, the GSL library
namespace
{
template <typename F>
struct ScopeExit
{
    ScopeExit(F &&f) : f_(std::forward<F>(f))
    {
    }
    ~ScopeExit()
    {
        f_();
    }
    F f_;
};

template <typename F>
ScopeExit<F> makeScopeExit(F &&f)
{
    return ScopeExit<F>(std::forward<F>(f));
};
}  // namespace

void EventLoop::loop()
{
    assert(!looping_);
    assertInLoopThread();
    looping_.store(true, std::memory_order_release);
    quit_.store(false, std::memory_order_release);

    std::exception_ptr loopException;
    try
    {  // Scope where the loop flag is set

        auto loopFlagCleaner = makeScopeExit(
            [this]() { looping_.store(false, std::memory_order_release); });
        bool pendingFunctions = false;
        while (!quit_.load(std::memory_order_acquire))
        {
            activeChannels_.clear();
#ifdef BH_TRANTOR_USE_TIMERFD
            // The timer channel wakes epoll; retain the bounded wakeup fallback.
            int64_t pollTimeoutNs = pendingFunctions ? 0 : kPollTimeNs;
#else
            int64_t pollTimeoutNs = pendingFunctions
                                        ? 0
                                        : std::min<int64_t>(timerQueue_->getTimeoutNs(), kPollTimeNs);
#endif
#if (defined(__linux__) && defined(BH_TRANTOR_DIRECT_EPOLL) && !defined(__sparc__) && !defined(__sparc)) || defined(BH_TRANTOR_IO_URING)
            auto *directEpoll = static_cast<EpollPoller *>(poller_.get());
#endif
#if defined(__linux__) && defined(BH_TRANTOR_DIRECT_EPOLL) && !defined(__sparc__) && !defined(__sparc)
            auto pollEpoll = [this, directEpoll](int64_t timeout) {
                directEpoll->EpollPoller::pollNs(timeout, &activeChannels_);
            };
            bool probed = false;
            // A busy loop usually has more ready fds. Probe before publishing
            // polling_; only the empty path needs the sleep/wakeup handshake.
            if (!pendingFunctions && pollTimeoutNs > 0 && directEpoll->readyCount() >= 32
#ifdef BH_TRANTOR_IO_URING
                && !uring_
#endif
            )
            {
                pollEpoll(0);
                probed = true;
                if (directEpoll->readyCount() > 0)
                    pollTimeoutNs = 0;
            }
#endif
#ifdef BH_TRANTOR_IO_URING
            if (uring_ && (uring_->hasPending() ||
                          directEpoll->mayHaveMore()))
                pollTimeoutNs = 0;
#endif
            // 事件循环忙时不写唤醒 fd：阻塞前发布 polling_ 并消费 pending，
            // 生产者入队后看到 polling_ 才写 fd，避免高并发下每次回包一次 eventfd 往返。
            bool blockingPoll = false;
            if (!pendingFunctions && pollTimeoutNs > 0)
            {
                if (quit_.load(std::memory_order_acquire) ||
                    !localFuncs_.empty() || hasRemoteTasks())
                {
                    pollTimeoutNs = 0;
                }
                else
                {
                    polling_.store(true, std::memory_order_seq_cst);
                    if (wakeupPending_.exchange(false, std::memory_order_seq_cst) ||
                        quit_.load(std::memory_order_acquire) ||
                        !localFuncs_.empty() || hasRemoteTasks())
                    {
                        polling_.store(false, std::memory_order_relaxed);
                        pollTimeoutNs = 0;
                    }
                    else
                    {
                        blockingPoll = true;
                    }
                }
            }
#ifdef BH_TRANTOR_IO_URING
            if (uring_)
            {
                if (uring_->wait(pollTimeoutNs) ||
                    directEpoll->mayHaveMore())
                    poller_->pollNs(0, &activeChannels_);
                else
                    directEpoll->clearReady();
            }
            else
#endif
#if defined(__linux__) && defined(BH_TRANTOR_DIRECT_EPOLL) && !defined(__sparc__) && !defined(__sparc)
            {
                if (!probed || pollTimeoutNs != 0)
                    pollEpoll(pollTimeoutNs);
            }
#else
                poller_->pollNs(pollTimeoutNs, &activeChannels_);
#endif
            if (blockingPoll)
                polling_.store(false, std::memory_order_relaxed);
            loopNow_ = std::chrono::steady_clock::now();
#if defined(__linux__) && defined(BH_TRANTOR_DIRECT_EPOLL) && !defined(__sparc__) && !defined(__sparc)
            const size_t epollReadyCount = static_cast<size_t>(directEpoll->readyCount());
            size_t readyCount = epollReadyCount;
#else
            size_t readyCount = activeChannels_.size();
#endif
#ifdef BH_TRANTOR_IO_URING
            if (uring_) readyCount += uring_->readyCount();
#endif
            if (scheduling_.adaptiveIoBudgets)
            {
                ioReadyCount_ = readyCount;
                ioTaskPressure_ = !localFuncs_.empty() || hasRemoteTasks();
            }
            { // Timers and queued tasks can remove channels from this poll.
                eventHandling_ = true;
                if (readyCount >= 32)
                    dispatchStart_ = loopNow_;
                dispatchedSinceYield_ = 0;
                auto dispatchCleanup = makeScopeExit([this] {
                    currentActiveChannel_ = nullptr;
                    eventHandling_ = false;
                    clearRemoved();
                });
#ifndef BH_TRANTOR_USE_TIMERFD
                timerQueue_->processTimers(loopNow_);
#endif
                BH_TLS_TRACE(auto dispatchStart = tls_diag::Clock::now();)
#if defined(__linux__) && defined(BH_TRANTOR_DIRECT_EPOLL) && !defined(__sparc__) && !defined(__sparc)
                const auto *events = directEpoll->readyEvents();
                for (size_t i = 0; i < epollReadyCount; ++i)
                {
#if BH_TRANTOR_PREFETCH_DISTANCE > 0
                    constexpr size_t distance = BH_TRANTOR_PREFETCH_DISTANCE;
                    if (i + distance < epollReadyCount)
                    {
                        auto *next = static_cast<Channel *>(events[i + distance].data.ptr);
                        // The address may have been removed by an earlier callback.
                        if (!removedCount_ || !wasRemoved(next))
                        {
                            __builtin_prefetch(next, 0, 1);
                            if (const void *owner = next->tcpRawOwner())
                                TcpConnectionImpl::prefetchHot(owner);
                        }
                    }
#endif
                    auto *channel = static_cast<Channel *>(events[i].data.ptr);
                    if (!dispatchChannel(channel, static_cast<int>(events[i].events))) break;
                }
#else
                for (const auto &ready : activeChannels_)
                {
                    // Do not read revents from a removed channel.
                    if (removedCount_ && wasRemoved(ready.channel)) continue;
                    const int revents = ready.revents < 0 ? ready.channel->revents() : ready.revents;
                    if (!dispatchChannel(ready.channel, revents, false)) break;
                }
#endif
#ifdef BH_TRANTOR_IO_URING
                if (uring_) uring_->dispatch();
#endif
                BH_TLS_TRACE(tls_diag::dispatch.record(dispatchStart);)
            }
            // std::cout << "looping" << endl;
            pendingFunctions = doRunInLoopFuncs();
        }
        // Finish work already accepted before processing quit callbacks.
        doRunInLoopFuncs(true);
        // loopFlagCleaner clears the loop flag here
    }
    catch (std::exception &e)
    {
        LOG_WARN << "Exception thrown from event loop, rethrowing after "
                    "running functions on quit: "
                 << e.what();
        loopException = std::current_exception();
    }

    // Run the quit functions even if exceptions were thrown
    // TODO: if more exceptions are thrown in the quit functions, some are left
    // un-run. Can this be made exception safe?
    Func f;
    while (funcsOnQuit_.dequeue(f))
    {
        f();
    }
#ifdef BH_TRANTOR_IO_URING
    if (uring_) uring_->shutdown();
#endif
    // Throw the exception from the end
    if (loopException)
    {
        LOG_WARN << "Rethrowing exception from event loop";
        std::rethrow_exception(loopException);
    }
}
IoUringContext *EventLoop::tryIoUring()
{
#ifdef BH_TRANTOR_IO_URING
    assertInLoopThread();
    if (!uringProbed_)
    {
        uringProbed_ = true;
        uring_ = IoUringContext::create(static_cast<EpollPoller *>(poller_.get())->descriptor());
    }
    return uring_.get();
#else
    return nullptr;
#endif
}

bool EventLoop::dispatchChannel(Channel *channel, int revents, bool checkRemoved)
{
    if (quit_.load(std::memory_order_relaxed)) return false;
    if (checkRemoved && removedCount_ && wasRemoved(channel))
        return true;
    currentActiveChannel_ = channel;
    channel->handleEvent(revents);
    currentActiveChannel_ = nullptr;
    // Sample the clock and queue only every 32 callbacks on the hot path.
    if (++dispatchedSinceYield_ < 32) return true;
    const auto now = std::chrono::steady_clock::now();
    if (!localFuncs_.empty() || hasRemoteTasks() || now - dispatchStart_ >= scheduling_.eventBudget)
    {
        // Keep consuming this poll result. Returning to poll here can
        // repeatedly favor the same ready descriptors and starve the tail.
        // Removals remain tracked for the whole batch, including tasks run
        // between slices.
        doRunInLoopFuncs();
        const auto afterYield = std::chrono::steady_clock::now();
#ifndef BH_TRANTOR_USE_TIMERFD
        timerQueue_->processTimers(afterYield);
#endif
        dispatchStart_ = afterYield;
    }
    dispatchedSinceYield_ = 0;
    return true;
}
void EventLoop::abortNotInLoopThread()
{
    LOG_FATAL << "It is forbidden to run loop on threads other than event-loop "
                 "thread";
    exit(1);
}
void EventLoop::queueInLoop(const Func &cb)
{
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
    QueuedTask task{cb, std::chrono::steady_clock::now()};
    diagnosticTaskDepth_.fetch_add(1, std::memory_order_relaxed);
#else
    QueuedTask task{cb};
#endif
    const bool inLoop = isInLoopThread();
    if (inLoop) localFuncs_.push_back(std::move(task));
    else funcs_.enqueue(std::move(task));
    if (!inLoop)
        wakeup();
}
void EventLoop::queueInLoop(Func &&cb)
{
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
    QueuedTask task{std::move(cb), std::chrono::steady_clock::now()};
    diagnosticTaskDepth_.fetch_add(1, std::memory_order_relaxed);
#else
    QueuedTask task{std::move(cb)};
#endif
    const bool inLoop = isInLoopThread();
    if (inLoop) localFuncs_.push_back(std::move(task));
    else funcs_.enqueue(std::move(task));
    if (!inLoop)
        wakeup();
}

void EventLoop::queueConnectionDestruction(const TcpConnectionPtr &connection)
{
    if (isInLoopThread())
    {
        localDestructions_.push_back(connection);
        if (!localDestructionScheduled_)
        {
            try
            {
                queueInLoop([this] { drainLocalDestructions(); });
                localDestructionScheduled_ = true;
            }
            catch (...)
            {
                localDestructions_.pop_back();
                throw;
            }
        }
        return;
    }
    SmartLock::Guard lock(destructionMutex_);
    pendingDestructions_.push_back(connection);
    if (!destructionScheduled_)
    {
        try
        {
            queueInLoop([this] { drainConnectionDestructions(); });
            destructionScheduled_ = true;
        }
        catch (...)
        {
            pendingDestructions_.pop_back();
            throw;
        }
    }
}

void EventLoop::drainLocalDestructions()
{
    bh_pool::RemoteFreeBatch returns;
    std::array<TcpConnectionPtr, 64> batch;
    size_t count = 0;
    while (count < batch.size() && localDestructionIndex_ < localDestructions_.size())
        batch[count++] = std::move(localDestructions_[localDestructionIndex_++]);
    if (localDestructionIndex_ == localDestructions_.size())
    {
        localDestructions_.clear();
        localDestructionIndex_ = 0;
        localDestructionScheduled_ = false;
    }
    else
        queueInLoop([this] { drainLocalDestructions(); });
    for (size_t i = 0; i < count; ++i) batch[i]->connectDestroyed();
}

void EventLoop::drainConnectionDestructions()
{
    bh_pool::RemoteFreeBatch returns;
    std::array<TcpConnectionPtr, 64> batch;
    size_t count = 0;
    {
        SmartLock::Guard lock(destructionMutex_);
        while (count < batch.size() && destructionIndex_ < pendingDestructions_.size())
            batch[count++] = std::move(pendingDestructions_[destructionIndex_++]);
        if (destructionIndex_ == pendingDestructions_.size())
        {
            pendingDestructions_.clear();
            destructionIndex_ = 0;
            destructionScheduled_ = false;
        }
        else
        {
            // Keep each task bounded so other I/O and tasks can make progress.
            queueInLoop([this] { drainConnectionDestructions(); });
        }
    }
    for (size_t i = 0; i < count; ++i) batch[i]->connectDestroyed();
}

TimerId EventLoop::runAt(const Date &time, const Func &cb)
{
    auto microSeconds =
        time.microSecondsSinceEpoch() - Date::now().microSecondsSinceEpoch();
    std::chrono::steady_clock::time_point tp =
        std::chrono::steady_clock::now() +
        std::chrono::microseconds(microSeconds);
    return timerQueue_->addTimer(cb, tp, std::chrono::microseconds(0));
}
TimerId EventLoop::runAt(const Date &time, Func &&cb)
{
    auto microSeconds =
        time.microSecondsSinceEpoch() - Date::now().microSecondsSinceEpoch();
    std::chrono::steady_clock::time_point tp =
        std::chrono::steady_clock::now() +
        std::chrono::microseconds(microSeconds);
    return timerQueue_->addTimer(std::move(cb),
                                 tp,
                                 std::chrono::microseconds(0));
}
TimerId EventLoop::runAfter(double delay, const Func &cb)
{
    const auto duration = std::chrono::microseconds(
        static_cast<std::chrono::microseconds::rep>(delay * 1000000));
    return runAtSteady(std::chrono::steady_clock::now() + duration, cb);
}
TimerId EventLoop::runAfter(double delay, Func &&cb)
{
    const auto duration = std::chrono::microseconds(
        static_cast<std::chrono::microseconds::rep>(delay * 1000000));
    return runAtSteady(std::chrono::steady_clock::now() + duration, std::move(cb));
}
TimerId EventLoop::runAtSteady(const std::chrono::steady_clock::time_point &when,
                               const Func &cb)
{
    return timerQueue_->addTimer(cb, when, std::chrono::microseconds(0));
}
TimerId EventLoop::runAtSteady(const std::chrono::steady_clock::time_point &when,
                               Func &&cb)
{
    return timerQueue_->addTimer(std::move(cb), when,
                                 std::chrono::microseconds(0));
}
TimerId EventLoop::runEvery(double interval, const Func &cb)
{
    std::chrono::microseconds dur(
        static_cast<std::chrono::microseconds::rep>(interval * 1000000));
    auto tp = std::chrono::steady_clock::now() + dur;
    return timerQueue_->addTimer(cb, tp, dur);
}
TimerId EventLoop::runEvery(double interval, Func &&cb)
{
    std::chrono::microseconds dur(
        static_cast<std::chrono::microseconds::rep>(interval * 1000000));
    auto tp = std::chrono::steady_clock::now() + dur;
    return timerQueue_->addTimer(std::move(cb), tp, dur);
}
void EventLoop::invalidateTimer(TimerId id)
{
    if (isRunning() && timerQueue_)
        timerQueue_->invalidateTimer(id);
}
bool EventLoop::takeRemoteTask(QueuedTask &task)
{
    if (remoteIndex_ == remoteCount_)
    {
        remoteCount_ = funcs_.dequeueBatch(remoteTasks_.data(), remoteTasks_.size());
        remoteIndex_ = 0;
    }
    if (remoteIndex_ == remoteCount_) return false;
    task = std::move(remoteTasks_[remoteIndex_++]);
    return true;
}

bool EventLoop::doRunInLoopFuncs(bool drainAll)
{
    if (localFuncs_.empty() && !hasRemoteTasks()) return false;
    // Bound a busy producer's impact on I/O and timers. A nonblocking poll
    // follows a full batch even if the queue becomes empty at the boundary.
    static constexpr size_t kMaxTasksPerTurn = 1024;
    size_t processed = 0;
    // 单任务批次常见于跨线程回包：只有确认还有后续任务时才采样预算时钟。
    bool budgetStarted = false;
    std::chrono::steady_clock::time_point budgetStart{};
    callingFuncs_ = true;
    {
        // Assure the flag is cleared even if func throws
        auto callingFlagCleaner =
            makeScopeExit([this]() { callingFuncs_ = false; });
        // A callback may enqueue more local work. Only consume the local
        // snapshot taken at entry; continuations run after another poll.
        size_t localRemaining = localFuncs_.size();
        bool preferLocal = true;
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
        std::uint64_t batch = 0;
#endif
        while (true)
        {
            QueuedTask task;
            bool haveTask = false;
            if (localRemaining && preferLocal) {
                task = std::move(localFuncs_.front());
                localFuncs_.pop_front();
                --localRemaining;
                haveTask = true;
                preferLocal = false;
            } else if (takeRemoteTask(task)) {
                haveTask = true;
                preferLocal = true;
            } else if (localRemaining) {
                task = std::move(localFuncs_.front());
                localFuncs_.pop_front();
                --localRemaining;
                haveTask = true;
                preferLocal = false;
            }
            if (!haveTask) {
                if (drainAll && !localFuncs_.empty()) {
                    localRemaining = localFuncs_.size();
                    continue;
                }
                break;
            }
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
            const auto depth = diagnosticTaskDepth_.fetch_sub(1, std::memory_order_relaxed);
            TRANTOR_IO_MAX(maxTaskDepth, depth);
            const auto wait = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - task.enqueued).count();
            TRANTOR_IO_MAX(maxTaskWaitUs, static_cast<std::uint64_t>(wait));
#endif
            task.function();
            ++processed;
            TRANTOR_IO_ADD(tasks, 1);
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
            ++batch;
#endif
            if (!drainAll)
            {
                if (processed == kMaxTasksPerTurn)
                {
                    TRANTOR_IO_MAX(maxTaskBatch, batch);
                    return true;
                }
                if (localRemaining > 0 || remoteIndex_ < remoteCount_ || hasRemoteTasks())
                {
                    if (!budgetStarted)
                    {
                        budgetStart = std::chrono::steady_clock::now();
                        budgetStarted = true;
                    }
                    else if (processed % 16 == 0 &&
                             std::chrono::steady_clock::now() - budgetStart >= scheduling_.taskBudget)
                    {
                        TRANTOR_IO_MAX(maxTaskBatch, batch);
                        return true;
                    }
                }
            }
        }
        TRANTOR_IO_MAX(maxTaskBatch, batch);
    }
    return !localFuncs_.empty() || remoteIndex_ < remoteCount_;
}
void EventLoop::wakeup()
{
    // 已经把事件循环从 poll 中唤醒、但通知尚未被消费时，后续生产者直接复用这次唤醒。
    // 必须先把任务放入 MpscQueue，再登记唤醒标记，保证消费者清空标记后总能看到任务。
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
    diagnosticWakeups_.fetch_add(1, std::memory_order_relaxed);
#endif
    if (wakeupPending_.exchange(true, std::memory_order_seq_cst))
    {
        return;
    }
    // 事件循环正在分发事件/执行任务（未阻塞 poll）时无需系统调用：
    // pending 已置位，循环下一次阻塞前会消费它并用 0 超时 poll 处理任务。
    if (!polling_.load(std::memory_order_seq_cst))
    {
        return;
    }
#ifdef __APPLE__
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
    diagnosticWakeWrites_.fetch_add(1, std::memory_order_relaxed);
#endif
    if (poller_->postWakeup())
        return;
#endif
    // 重试期间保留通知所有权，覆盖已经合并到本次通知的其它生产者。
    for (int attempt = 0; attempt < 3; ++attempt)
    {
#ifdef _WIN32
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
        diagnosticWakeWrites_.fetch_add(1, std::memory_order_relaxed);
#endif
        if (poller_->postEvent(1))
            return;
#else
#ifdef __linux__
        const int fd = wakeupFd_;
#else
        const int fd = wakeupFd_[1];
#endif
        const uint64_t tmp = 1;
        ssize_t ret;
        do
        {
            ret = write(fd, &tmp, sizeof(tmp));
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
            diagnosticWakeWrites_.fetch_add(1, std::memory_order_relaxed);
#endif
        } while (ret < 0 && errno == EINTR);
        if (ret == sizeof(tmp) ||
            (ret < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)))
            return;
#endif
    }
#ifdef _WIN32
    const auto error = GetLastError();
#else
    const auto error = errno;
#endif
    wakeupPending_.store(false, std::memory_order_release);
    LOG_ERROR << "EventLoop wakeup failed after 3 attempts, error=" << error;
}
void EventLoop::wakeupRead()
{
    ssize_t ret = 0;
#ifdef __linux__
    uint64_t tmp;
    ret = read(wakeupFd_, &tmp, sizeof(tmp));
#elif defined _WIN32
#else
    uint64_t tmp;
    ret = read(wakeupFd_[0], &tmp, sizeof(tmp));
#endif
    // 先清除标记再交给调用方处理队列：
    // 清除前入队的任务会在本轮 doRunInLoopFuncs 中排空；
    // 清除后入队的任务会看到 false 并重新写入唤醒 fd，因此不会丢失唤醒。
    wakeupPending_.exchange(false, std::memory_order_seq_cst);
    if (ret < 0)
        LOG_SYSERR << "wakeup read error";
}

void EventLoop::moveToCurrentThread()
{
    if (isRunning())
    {
        LOG_FATAL << "EventLoop cannot be moved when running";
        exit(-1);
    }
    if (isInLoopThread())
    {
        LOG_WARN << "This EventLoop is already in the current thread";
        return;
    }
    if (t_loopInThisThread)
    {
        LOG_FATAL << "There is already an EventLoop in this thread, you cannot "
                     "move another in";
        exit(-1);
    }
    *threadLocalLoopPtr_ = nullptr;
    t_loopInThisThread = this;
    threadLocalLoopPtr_ = &t_loopInThisThread;
    threadId_ = std::this_thread::get_id();
}

void EventLoop::runOnQuit(Func &&cb)
{
    funcsOnQuit_.enqueue(std::move(cb));
}

void EventLoop::runOnQuit(const Func &cb)
{
    funcsOnQuit_.enqueue(cb);
}

}  // namespace trantor
