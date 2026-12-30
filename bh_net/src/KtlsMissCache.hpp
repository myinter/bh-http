#pragma once
#include <chrono>

namespace bh_net::detail {
// I/O-thread local. Reusing a stale negative decision after hotplug or a
// namespace change can only defer offload, never enable it on a new NIC.
class KtlsMissCache {
    using Clock = std::chrono::steady_clock;
    using Time = Clock::time_point;
    struct Miss { unsigned index{}; Time until{}; };
    Miss misses_[16]{};
    Time noDeviceUntil_{}, nextScan_{};

public:
    template<class Route, class Inspect, class NoneEligible>
    bool decide(Time now, Route route, Inspect inspect, NoneEligible noneEligible) {
        if (now < noDeviceUntil_) return false;
        const unsigned index = route();
        if (!index) return false;
        auto &entry = misses_[index % 16];
        if (entry.index == index && now < entry.until) return false;
        const auto caps = inspect(index);
        if (caps.eligibleForKtls()) return true;
        if (!caps.known) return false;
        const auto expires = now + std::chrono::seconds(2);
        entry = {index, expires};
        if (now >= nextScan_) {
            nextScan_ = expires;
            if (noneEligible(index)) noDeviceUntil_ = expires;
        }
        return false;
    }
};
}
