#pragma once
#include <atomic>
#include <cstdint>

// Optional benchmark instrumentation. Counts are process-wide and include
// transport traffic from all connections in the measurement interval.
namespace trantor::traffic_diagnostics {
#ifdef BH_HTTP_WS_DIAGNOSTICS
struct Counters {
    std::atomic<std::uint64_t> tlsReads{}, plaintextCallbacks{}, encryptCalls{}, tlsRecords{};
    std::atomic<std::uint64_t> writeCalls{}, writevCalls{}, tlsBioReads{}, tlsBioWrites{};
    std::atomic<std::uint64_t> wsFrames{}, decodedBytes{};
    std::atomic<std::uint64_t> copiedBytes{}, poolRequests{}, batchFlushes{}, pendingChecks{};
};
inline Counters counters;
#define BH_TRAFFIC_ADD(field, value) (::trantor::traffic_diagnostics::counters.field.fetch_add((value), std::memory_order_relaxed))
#else
#define BH_TRAFFIC_ADD(field, value) ((void)0)
#endif
}
