#include <trantor/net/inner/TlsDiagnostics.h>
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
constexpr int kPollTimeMs = 1000;
thread_local EventLoop *t_loopInThisThread = nullptr;

EventLoop::EventLoop()
    : looping_(false),
      threadId_(std::this_thread::get_id()),
      quit_(false),
      poller_(Poller::newPoller(this)),
      currentActiveChannel_(nullptr),
      eventHandling_(false),
      timerQueue_(new TimerQueue(this)),
#ifdef __linux__
      wakeupFd_(createEventfd()),
      wakeupChannelPtr_(new Channel(this, wakeupFd_)),
#endif
      threadLocalLoopPtr_(&t_loopInThisThread)
{
    if (t_loopInThisThread)
    {
        LOG_FATAL << "There is already an EventLoop in this thread";
        exit(-1);
    }
    t_loopInThisThread = this;
    activeChannels_.reserve(256);
#ifdef __linux__
    wakeupChannelPtr_->setReadCallback(std::bind(&EventLoop::wakeupRead, this));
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
    wakeupChannelPtr_ =
        std::unique_ptr<Channel>(new Channel(this, wakeupFd_[0]));
    wakeupChannelPtr_->setReadCallback(std::bind(&EventLoop::wakeupRead, this));
    wakeupChannelPtr_->enableReading();
#else
    poller_->setEventCallback([this](uint64_t event) {
        assert(event == 1);
        // Windows 没有单独的唤醒 fd，通知在 poll 阶段消费，消费后立即允许下一次写入。
        wakeupPending_.exchange(false, std::memory_order_acq_rel);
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
    poller_->removeChannel(channel);
}
void EventLoop::quit()
{
    quit_.store(true, std::memory_order_release);

    if (!isInLoopThread())
    {
        wakeup();
    }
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
        while (!quit_.load(std::memory_order_acquire))
        {
            activeChannels_.clear();
#ifdef __linux__
            poller_->poll(kPollTimeMs, &activeChannels_);
#else
            poller_->poll(static_cast<int>(std::min<int64_t>(timerQueue_->getTimeout(), kPollTimeMs)),
                          &activeChannels_);
            timerQueue_->processTimers();
#endif
            // TODO sort channel by priority
            // std::cout<<"after ->poll()"<<std::endl;
            BH_TLS_TRACE(auto dispatchStart = tls_diag::Clock::now();)
            eventHandling_ = true;
            for (auto it = activeChannels_.begin(); it != activeChannels_.end();
                 ++it)
            {
                currentActiveChannel_ = *it;
                currentActiveChannel_->handleEvent();
            }
            currentActiveChannel_ = nullptr;
            BH_TLS_TRACE(tls_diag::dispatch.record(dispatchStart);)
            eventHandling_ = false;
            // std::cout << "looping" << endl;
            doRunInLoopFuncs();
        }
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
    t_loopInThisThread = nullptr;
    // Throw the exception from the end
    if (loopException)
    {
        LOG_WARN << "Rethrowing exception from event loop";
        std::rethrow_exception(loopException);
    }
}
void EventLoop::abortNotInLoopThread()
{
    LOG_FATAL << "It is forbidden to run loop on threads other than event-loop "
                 "thread";
    exit(1);
}
void EventLoop::queueInLoop(const Func &cb)
{
    funcs_.enqueue(cb);
    if (!isInLoopThread() || !looping_.load(std::memory_order_acquire))
    {
        wakeup();
    }
}
void EventLoop::queueInLoop(Func &&cb)
{
    funcs_.enqueue(std::move(cb));
    if (!isInLoopThread() || !looping_.load(std::memory_order_acquire))
    {
        wakeup();
    }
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
    return runAt(Date::date().after(delay), cb);
}
TimerId EventLoop::runAfter(double delay, Func &&cb)
{
    return runAt(Date::date().after(delay), std::move(cb));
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
void EventLoop::doRunInLoopFuncs()
{
    callingFuncs_ = true;
    {
        // Assure the flag is cleared even if func throws
        auto callingFlagCleaner =
            makeScopeExit([this]() { callingFuncs_ = false; });
        // the destructor for the Func may itself insert a new entry into the
        // queue
        // TODO: The following is exception-unsafe. If one  of the funcs throws,
        // the remaining ones will not get run. The simplest fix is to catch any
        // exceptions and rethrow them later, but somehow that seems fishy...
        while (!funcs_.empty())
        {
            Func func;
            while (funcs_.dequeue(func))
            {
                func();
            }
        }
    }
}
void EventLoop::wakeup()
{
    // 已经把事件循环从 poll 中唤醒、但通知尚未被消费时，后续生产者直接复用这次唤醒。
    // 必须先把任务放入 MpscQueue，再登记唤醒标记，保证消费者清空标记后总能看到任务。
    if (wakeupPending_.exchange(true, std::memory_order_acq_rel))
    {
        return;
    }
#ifdef __APPLE__
    if (poller_->postWakeup())
        return;
#endif
    // 重试期间保留通知所有权，覆盖已经合并到本次通知的其它生产者。
    for (int attempt = 0; attempt < 3; ++attempt)
    {
#ifdef _WIN32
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
    wakeupPending_.exchange(false, std::memory_order_acq_rel);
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
