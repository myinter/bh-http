#pragma once
#include <algorithm>
#include <chrono>
#include <cstddef>

namespace trantor
{
// Owner-loop only. Live TCP channels bound the working set, but only
// sustained readiness can shrink maxevents. No timers or additional waits.
class ReadyBatchController
{
  public:
    using Clock = std::chrono::steady_clock;

    void enable(bool value)
    {
        enabled_ = value;
        reset();
        opens_ = 0;
        lastBurst_ = Clock::now();
        holdUntil_ = lastBurst_;
    }

    template <typename Now = decltype(&Clock::now)>
    void opened(Now now = Clock::now)
    {
        ++live_;
        if (enabled_ && ++opens_ == 4)
            burst(now());
    }

    void closed()
    {
        if (--live_ == 31)
            reset();
    }

    std::size_t limit(std::size_t ceiling) const
    {
        // One uncapped observation per window avoids censoring demand.
        return small_ && polls_ != 31 ? std::min<std::size_t>(16, ceiling)
                                      : ceiling;
    }

    template <typename Now>
    void observe(int ready, Now now)
    {
        if (!enabled_ || live_ < 32 || ready < 0)
            return;
        if (ready >= 12)
            ++busy_;
        if (++polls_ != 32)
            return;
        if (busy_ < 8 || now() < holdUntil_)
            small_ = false;
        else if (busy_ >= 24)
            small_ = true;
        polls_ = busy_ = 0;
    }

  private:
    void reset()
    {
        small_ = false;
        polls_ = busy_ = 0;
    }

    void burst(Clock::time_point now)
    {
        using namespace std::chrono;
        if (now - lastBurst_ <= milliseconds(8))
        {
            reset();
            holdUntil_ = now + milliseconds(50);
        }
        opens_ = 0;
        lastBurst_ = now;
    }

    Clock::time_point lastBurst_{}, holdUntil_{};
    std::size_t live_ = 0;
    unsigned opens_ = 0, polls_ = 0, busy_ = 0;
    bool enabled_ = false, small_ = false;
};
}  // namespace trantor
