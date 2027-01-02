/**
 *
 *  @file TimerQueue.cc
 *  @author An Tao
 *
 *  Public header file in trantor lib.
 *
 *  Copyright 2018, An Tao.  All rights reserved.
 *  Use of this source code is governed by a BSD-style license
 *  that can be found in the License file.
 *
 *
 */

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/net/EventLoop.h>

#include "TimerQueue.h"
#include <algorithm>
#include "Channel.h"
#include <string.h>
#include <iostream>
#ifdef BH_TRANTOR_USE_TIMERFD
#include <sys/timerfd.h>
#include <cerrno>
#include <system_error>
#endif
#ifndef _WIN32
#include <unistd.h>
#endif

using namespace trantor;

static int64_t howMuchTimeFromNowNs(const TimePoint &when)
{
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        when - std::chrono::steady_clock::now())
                        .count();
    return ns > 0 ? ns : 0;
}

void TimerQueue::processTimers()
{
    if (timers_.empty())
        return;
    processTimers(std::chrono::steady_clock::now());
}

void TimerQueue::processTimers(const TimePoint &now)
{
    loop_->assertInLoopThread();
    if (timers_.empty())
        return;
    if (timers_.front()->when() > now)
        return;

    expiredScratch_.clear();
    getExpired(now, expiredScratch_);

    callingExpiredTimers_ = true;
    // safe to callback outside critical section
    for (Timer *timerPtr : expiredScratch_)
    {
        if (byId_.find(timerPtr->id()) != byId_.end())
        {
            timerPtr->run();
        }
    }
    callingExpiredTimers_ = false;

    reset(expiredScratch_, now);
    expiredScratch_.clear();
}
///////////////////////////////////////
TimerQueue::TimerQueue(EventLoop *loop)
    : loop_(loop),
      timers_(),
      callingExpiredTimers_(false)
{
}
#ifdef BH_TRANTOR_USE_TIMERFD
void TimerQueue::createTimerfdChannel()
{
    timerfd_ = ::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    if (timerfd_ < 0)
        throw std::system_error(errno, std::generic_category(), "timerfd_create");
    try
    {
        timerfdChannel_ = std::make_unique<Channel>(loop_, timerfd_);
        timerfdChannel_->setRawCallbacks(
            this, [](void *owner) { static_cast<TimerQueue *>(owner)->handleRead(); },
            nullptr, nullptr, nullptr);
        timerfdChannel_->enableReading();
    }
    catch (...)
    {
        ::close(timerfd_);
        timerfd_ = -1;
        throw;
    }
}

void TimerQueue::closeTimerfdChannel()
{
    if (timerfd_ < 0) return;
    // A stopped loop may be destroyed by its owner from another thread.
    // Its poller is being destroyed too; closing removes the epoll interest.
    // Never enqueue a callback that captures the dying queue or channel.
    if (loop_->isInLoopThread())
    {
        timerfdChannel_->disableAll();
        timerfdChannel_->remove();
    }
    else
    {
        assert(!loop_->isRunning());
    }
    ::close(timerfd_);
    timerfd_ = -1;
    timerfdChannel_.reset();
}

void TimerQueue::armTimerfd()
{
    itimerspec value{};
    if (!timers_.empty())
    {
        // Preserve the original 100us minimum relative timeout.
        const auto us = std::max<int64_t>(100,
            std::chrono::duration_cast<std::chrono::microseconds>(
                timers_.front()->when() - std::chrono::steady_clock::now()).count());
        value.it_value.tv_sec = static_cast<time_t>(us / 1000000);
        value.it_value.tv_nsec = static_cast<long>((us % 1000000) * 1000);
    }
    int ret;
    do { ret = ::timerfd_settime(timerfd_, 0, &value, nullptr); }
    while (ret < 0 && errno == EINTR);
    // A failed arm would silently strand all timers.
    if (ret < 0) std::terminate();
}

void TimerQueue::handleRead()
{
    uint64_t count;
    ssize_t n;
    do { n = ::read(timerfd_, &count, sizeof(count)); }
    while (n < 0 && errno == EINTR);
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
    if (n != sizeof(count)) std::terminate();
    processTimers(std::chrono::steady_clock::now());
    armTimerfd();
}
#endif
#ifdef __linux__
void TimerQueue::reset()
{
#ifdef BH_TRANTOR_USE_TIMERFD
    loop_->assertInLoopThread();
    closeTimerfdChannel();
    createTimerfdChannel();
    if (!timers_.empty()) armTimerfd();
#endif
}
#endif
void TimerQueue::recycleTimer(Timer *timer) noexcept
{
    destroy_segmented_raw(timer);
}

TimerQueue::~TimerQueue()
{
#ifdef BH_TRANTOR_USE_TIMERFD
    closeTimerfdChannel();
#endif
    // Timer 由 TimerQueue 独占，销毁队列时归还剩余对象。正常路径下所有
    // 活跃 Timer 都在 timers_ 堆中，expiredScratch_ 在回调结束后已清空。
    for (Timer *timer : timers_)
        recycleTimer(timer);
    timers_.clear();
    for (Timer *timer : expiredScratch_)
        recycleTimer(timer);
    expiredScratch_.clear();
    byId_.clear();
}

TimerId TimerQueue::addTimer(const PooledFunc &cb,
                             const TimePoint &when,
                             const TimeInterval &interval)
{
    Timer *timerPtr = make_segmented_raw<Timer>(cb, when, interval);

    loop_->runInLoop([this, timerPtr]() { addTimerInLoop(timerPtr); });
    return timerPtr->id();
}
TimerId TimerQueue::addTimer(PooledFunc &&cb,
                             const TimePoint &when,
                             const TimeInterval &interval)
{
    Timer *timerPtr = make_segmented_raw<Timer>(std::move(cb), when, interval);

    loop_->runInLoop([this, timerPtr]() { addTimerInLoop(timerPtr); });
    return timerPtr->id();
}
void TimerQueue::addTimerInLoop(Timer *timer)
{
    loop_->assertInLoopThread();
    byId_.try_emplace(timer->id(), timer);
    try {
        const bool earliest = insert(timer);
#ifdef BH_TRANTOR_USE_TIMERFD
        if (earliest && !callingExpiredTimers_) armTimerfd();
#else
        (void)earliest;
#endif
    }
    catch (...) {
        byId_.erase(timer->id());
        recycleTimer(timer);
        throw;
    }
}

void TimerQueue::invalidateTimer(TimerId id)
{
    loop_->runInLoop([this, id]() {
        auto it = byId_.find(id);
        if (it == byId_.end()) return;
        const auto index = it->second->heapIndex_;
        byId_.erase(it);
        // Destroy captured objects only after restoring both indexes.
        // An already armed timerfd may wake early, reset() rearms it.
        if (index != Timer::detached)
        {
            if (Timer *removed = removeAt(index))
                recycleTimer(removed);
#ifdef BH_TRANTOR_USE_TIMERFD
            if (index == 0 && !callingExpiredTimers_) armTimerfd();
#endif
        }
        // index == detached 表示该 Timer 正在 expiredScratch_ 中等待回调/
        // reset()，由 reset() 在确认 byId_ 不存在后统一回收。
    });
}

void TimerQueue::place(std::size_t index, Timer *value)
{
    value->heapIndex_ = index;
    timers_[index] = value;
}

void TimerQueue::siftUp(std::size_t index, Timer *value)
{
    while (index) {
        const auto parent = (index - 1) / 2;
        if (!(*value < *timers_[parent])) break;
        place(index, timers_[parent]);
        index = parent;
    }
    place(index, value);
}

Timer *TimerQueue::removeAt(std::size_t index)
{
    Timer *removed = timers_[index];
    removed->heapIndex_ = Timer::detached;
    Timer *last = timers_.back();
    timers_.pop_back();
    if (index == timers_.size()) return removed;
    if (index && *last < *timers_[(index - 1) / 2]) {
        siftUp(index, last);
        return removed;
    }
    while (index < timers_.size() / 2) {
        auto child = 2 * index + 1;
        if (child + 1 < timers_.size() && *timers_[child + 1] < *timers_[child]) ++child;
        if (!(*timers_[child] < *last)) break;
        place(index, timers_[child]);
        index = child;
    }
    place(index, last);
    return removed;
}

bool TimerQueue::insert(Timer *timerPtr)
{
    loop_->assertInLoopThread();
    timers_.emplace_back(nullptr);
    siftUp(timers_.size() - 1, timerPtr);
    return timerPtr->heapIndex_ == 0;
}
int64_t TimerQueue::getTimeout() const
{
    const int64_t ns = getTimeoutNs();
    if (ns <= 0)
        return 0;
    return (ns + 999999) / 1000000;
}

int64_t TimerQueue::getTimeoutNs() const
{
    loop_->assertInLoopThread();
    if (timers_.empty())
    {
        return 10000LL * 1000000;
    }
    return howMuchTimeFromNowNs(timers_.front()->when());
}

void TimerQueue::getExpired(const TimePoint &now,
                            PooledVector<Timer*> &expired)
{
    while (!timers_.empty())
    {
        if (timers_.front()->when() <= now)
        {
            expired.push_back(timers_.front());
            removeAt(0);
        }
        else
            break;
    }
}
void TimerQueue::reset(const PooledVector<Timer*> &expired,
                       const TimePoint &now)
{
    loop_->assertInLoopThread();
    for (Timer *timerPtr : expired)
    {
        auto iter = byId_.find(timerPtr->id());
        if (iter != byId_.end())
        {
            if (timerPtr->isRepeat())
            {
                timerPtr->restart(now);
                insert(timerPtr);
                continue;
            }
            byId_.erase(iter);
        }
        // 一次性到期、或在回调内被取消的 Timer 在此统一归还对象池。
        recycleTimer(timerPtr);
    }
}
