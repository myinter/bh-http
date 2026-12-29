/**
 *
 *  Timer.h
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
#include <trantor/utils/PooledFunc.h>
#include <functional>
#include <atomic>
#include <iostream>
#include <chrono>

namespace trantor
{
using TimerId = uint64_t;
using TimePoint = std::chrono::steady_clock::time_point;
using TimeInterval = std::chrono::microseconds;
class Timer : public NonCopyable
{
  public:
    Timer(const PooledFunc &cb,
          const TimePoint &when,
          const TimeInterval &interval);
    Timer(PooledFunc &&cb,
          const TimePoint &when,
          const TimeInterval &interval);
    ~Timer()
    {
        //   std::cout<<"Timer unconstract!"<<std::endl;
    }
    void run() const;
    void restart(const TimePoint &now);
    bool operator<(const Timer &t) const;
    bool operator>(const Timer &t) const;
    const TimePoint &when() const
    {
        return when_;
    }
    bool isRepeat()
    {
        return repeat_;
    }
    TimerId id()
    {
        return id_;
    }

  private:
    friend class TimerQueue;
    // Only the loop accesses this index. Expired callbacks are held by
    // expiredScratch_ and may cancel themselves or another expired timer.
    static constexpr std::size_t detached = static_cast<std::size_t>(-1);
    std::size_t heapIndex_ = detached;
    // Keep EventLoop::Func inline or pooled all the way into the timer.
    PooledFunc callback_;
    TimePoint when_;
    const TimeInterval interval_;
    const bool repeat_;
    const TimerId id_;
    static std::atomic<TimerId> timersCreated_;
};

}  // namespace trantor
