/**
 *
 *  TimerQueue.h
 *  An Tao
 *
 *  Public header file in trantor lib.
 *
 *  Copyright 2018, An Tao.  All rights reserved.
 *  Use of this source code is governed by a BSD-style license
 *  that can be found in the License file.
 *
 *
 */

#pragma once

#include <trantor/utils/NonCopyable.h>
#include <trantor/net/callbacks.h>
#include "Timer.h"
#include <vector>
#include <memory>
#include <atomic>
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
// Opt in with -DBH_TRANTOR_TIMERFD=1 for Linux epoll A/B builds.
// io_uring retains its existing timeout path.
#if defined(__linux__) && defined(BH_TRANTOR_TIMERFD) && BH_TRANTOR_TIMERFD && !defined(BH_TRANTOR_IO_URING)
#define BH_TRANTOR_USE_TIMERFD 1
#endif
namespace trantor
{
// class Timer;
class EventLoop;
class Channel;
class TimerQueue : NonCopyable
{
  public:
    explicit TimerQueue(EventLoop *loop);
    ~TimerQueue();
    TimerId addTimer(const PooledFunc &cb,
                     const TimePoint &when,
                     const TimeInterval &interval);
    TimerId addTimer(PooledFunc &&cb,
                     const TimePoint &when,
                     const TimeInterval &interval);
    void addTimerInLoop(Timer *timer);
    void invalidateTimer(TimerId id);
#ifdef __linux__
    void reset();
#endif
    int64_t getTimeout() const;
    int64_t getTimeoutNs() const;
    void processTimers();
    void processTimers(const TimePoint &now);
  protected:
    EventLoop *loop_;
    // Timer 对象由 TimerQueue 独占；使用对象池裸指针 create/recycle，避免每定时器
    // 一份 shared_ptr 控制块和原子引用计数。
    PooledVector<Timer*> timers_{BlockMemPool::global()};
    void place(std::size_t index, Timer *value);
    void siftUp(std::size_t index, Timer *value);
    Timer *removeAt(std::size_t index);
    static void recycleTimer(Timer *timer) noexcept;

    bool callingExpiredTimers_;
    bool insert(Timer *timerPtr);
    void getExpired(const TimePoint &now, PooledVector<Timer*> &expired);
    void reset(const PooledVector<Timer*> &expired, const TimePoint &now);

  private:
#ifdef BH_TRANTOR_USE_TIMERFD
    void handleRead();
    void armTimerfd();
    void createTimerfdChannel();
    void closeTimerfdChannel();
    int timerfd_{-1};
    std::unique_ptr<Channel> timerfdChannel_;
#endif
    PooledHashMap<uint64_t, Timer*> byId_{BlockMemPool::global()};
    PooledVector<Timer*> expiredScratch_{BlockMemPool::global()};
};
}  // namespace trantor
