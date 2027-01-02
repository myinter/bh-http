#pragma once

#include <trantor/exports.h>
#include <array>
#include <cstdint>

namespace trantor::io_diagnostics
{
// Counters belong to the calling I/O thread. Take snapshots on that thread.
// A disabled build returns zero counters and never updates them.
struct Counters
{
    std::uint64_t polls{}, ready{}, maxReady{};
    // Consecutive returned Channel addresses, sampled before dispatch.
    std::uint64_t readyPairs{}, readyNear1K{}, readySamePage{};
    std::uint64_t plainReceives{}, directWriteAttempts{}, directWriteComplete{};
    std::uint64_t epollAdd{}, epollMod{}, epollDel{}, epollErrors{};
    std::uint64_t reads{}, readBytes{}, readFull{}, readShort{}, readAgain{}, readEof{}, readErrors{};
    std::uint64_t writes{}, writeBytes{}, writePartial{}, writeAgain{}, writeErrors{}, writevCalls{};
    std::uint64_t allocations{}, allocatedBytes{}, growths{}, compactions{}, copiedBytes{};
    // Capacity buckets are floor(log2(bytes)), capped at 31.
    std::array<std::uint64_t, 32> capacities{};
    std::uint64_t wakeups{}, wakeWrites{}, tasks{}, maxTaskBatch{};
    std::uint64_t maxTaskDepth{}, maxTaskWaitUs{};
    std::uint64_t uringReceiveBuffers{}, uringBorrowed{}, uringBorrowedNotReturned{};
    std::uint64_t uringSendPeak{}, uringSendSlabPeak{};
    std::uint64_t uringGuardDrives{}, uringGuardSkipped{};
};

TRANTOR_EXPORT bool enabled() noexcept;
TRANTOR_EXPORT Counters snapshot() noexcept;
TRANTOR_EXPORT void reset() noexcept;
}  // namespace trantor::io_diagnostics
