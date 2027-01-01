#pragma once

#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace bh_obs {

// Log2 microsecond latency bucket upper bounds:
// 8us, 16us, 32us, 64us, 128us, 256us, 512us, 1ms, 2ms, 4ms, 8ms, 16ms, 32ms, 64ms, 128ms, +Inf.
inline constexpr std::size_t kLatencyBucketCount = 16;
inline constexpr std::array<std::uint64_t, kLatencyBucketCount - 1> kLatencyBucketBoundsUs{
    8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072
};

inline std::size_t latencyBucketIndex(std::uint64_t durationNs) noexcept {
    const std::uint64_t us = durationNs / 1000u;
    if (us <= 8u) return 0;
    // ceil/floor log2 mapping: us in (8, 16] -> 1, (16, 32] -> 2, ..., >131072 -> 15.
    const unsigned bw = static_cast<unsigned>(std::bit_width(us - 1u));
    const std::size_t idx = bw > 3u ? static_cast<std::size_t>(bw - 3u) : 0u;
    return idx < kLatencyBucketCount ? idx : (kLatencyBucketCount - 1u);
}

// Per-thread cache-line-aligned metric counters.
// Producers only do relaxed stores (plain ldr/str on ARM64/x86_64, zero lock/bus contention).
// 每线程独立缓存行指标槽位：业务线程仅执行 relaxed 累加（无锁、无原子 RMW 缓存行弹跳），
// 由后台 obs-worker 线程定期惰性聚合。
struct alignas(64) TlsMetricsSlot {
    std::atomic<std::uint64_t> requestsTotal{0};
    std::atomic<std::uint64_t> statusCounts[5]{};  // 1xx..5xx
    std::atomic<std::uint64_t> rejected503{0};
    std::atomic<std::uint64_t> bytesIn{0};
    std::atomic<std::uint64_t> bytesOut{0};
    std::atomic<std::uint64_t> connOpens{0};
    std::atomic<std::uint64_t> connCloses{0};
    std::atomic<std::uint64_t> latencySumNs{0};
    std::atomic<std::uint64_t> latencyBuckets[kLatencyBucketCount]{};
    std::atomic<bool> retired{false};

    void recordRequest(int statusCode, std::uint64_t durationNs,
                       std::uint64_t reqBytes, std::uint64_t respBytes) noexcept {
        addRelaxed(requestsTotal, 1);
        const int cls = statusCode / 100;
        if (cls >= 1 && cls <= 5) {
            addRelaxed(statusCounts[cls - 1], 1);
        }
        if (statusCode == 503) {
            addRelaxed(rejected503, 1);
        }
        if (reqBytes > 0) addRelaxed(bytesIn, reqBytes);
        if (respBytes > 0) addRelaxed(bytesOut, respBytes);
        addRelaxed(latencySumNs, durationNs);
        addRelaxed(latencyBuckets[latencyBucketIndex(durationNs)], 1);
    }

    void recordConnOpen() noexcept { addRelaxed(connOpens, 1); }
    void recordConnClose() noexcept { addRelaxed(connCloses, 1); }
    void recordRejected503() noexcept { addRelaxed(rejected503, 1); }

private:
    static void addRelaxed(std::atomic<std::uint64_t>& counter, std::uint64_t delta) noexcept {
        counter.store(counter.load(std::memory_order_relaxed) + delta, std::memory_order_relaxed);
    }
};

struct MetricsSnapshot {
    std::uint64_t requestsTotal = 0;
    std::uint64_t statusCounts[5]{};
    std::uint64_t rejected503 = 0;
    std::uint64_t bytesIn = 0;
    std::uint64_t bytesOut = 0;
    std::uint64_t connOpens = 0;
    std::uint64_t connCloses = 0;
    std::uint64_t latencySumNs = 0;
    std::uint64_t latencyBuckets[kLatencyBucketCount]{};
    std::uint64_t logsWritten = 0;
    std::uint64_t logsDropped = 0;
    std::uint64_t poolReservedBytes = 0;
    std::uint64_t poolLiveObjects = 0;
    std::uint64_t poolReclaimedSegments = 0;

    std::uint64_t activeConnections() const noexcept {
        return connOpens >= connCloses ? (connOpens - connCloses) : 0;
    }
};

// Registry owning per-thread metrics slots across thread exit.
class MetricsRegistry {
public:
    MetricsRegistry() = default;
    MetricsRegistry(const MetricsRegistry&) = delete;
    MetricsRegistry& operator=(const MetricsRegistry&) = delete;

    // Hot-path accessor: returns this thread's slot (mutex touched only once per thread lifetime).
    TlsMetricsSlot& currentThreadSlot() {
        struct LocalHandle {
            std::shared_ptr<TlsMetricsSlot> slot;
            ~LocalHandle() {
                if (slot) slot->retired.store(true, std::memory_order_release);
            }
        };
        thread_local std::vector<std::pair<std::uint64_t, LocalHandle>> bindings;
        for (auto& [ownerId, handle] : bindings) {
            if (ownerId == id_) return *handle.slot;
        }
        auto slot = make_segmented_shared<TlsMetricsSlot>();
        {
            SmartLock::Guard lock(mu_);
            slots_.push_back(slot);
        }
        TlsMetricsSlot& ref = *slot;
        bindings.emplace_back(id_, LocalHandle{std::move(slot)});
        return ref;
    }

    MetricsSnapshot snapshot() const {
        MetricsSnapshot out;
        SmartLock::Guard lock(mu_);
        for (const auto& s : slots_) {
            out.requestsTotal += s->requestsTotal.load(std::memory_order_relaxed);
            for (std::size_t i = 0; i < 5; ++i) {
                out.statusCounts[i] += s->statusCounts[i].load(std::memory_order_relaxed);
            }
            out.rejected503 += s->rejected503.load(std::memory_order_relaxed);
            out.bytesIn += s->bytesIn.load(std::memory_order_relaxed);
            out.bytesOut += s->bytesOut.load(std::memory_order_relaxed);
            out.connOpens += s->connOpens.load(std::memory_order_relaxed);
            out.connCloses += s->connCloses.load(std::memory_order_relaxed);
            out.latencySumNs += s->latencySumNs.load(std::memory_order_relaxed);
            for (std::size_t i = 0; i < kLatencyBucketCount; ++i) {
                out.latencyBuckets[i] += s->latencyBuckets[i].load(std::memory_order_relaxed);
            }
        }
        return out;
    }

    static std::string formatPrometheus(const MetricsSnapshot& snap);

private:
    static std::uint64_t nextId() noexcept {
        static std::atomic<std::uint64_t> counter{1};
        return counter.fetch_add(1, std::memory_order_relaxed);
    }
    const std::uint64_t id_ = nextId();
    mutable SmartLock mu_{true, 100};
    std::vector<std::shared_ptr<TlsMetricsSlot>> slots_;
};

}  // namespace bh_obs
