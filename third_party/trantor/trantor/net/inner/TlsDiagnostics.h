#pragma once

// Opt-in only. Even a stale diagnostic flag must not instrument NDEBUG builds.
#if defined(BH_TLS_DIAGNOSTICS) && !defined(NDEBUG)
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <ostream>

namespace trantor::tls_diag {
using Clock = std::chrono::steady_clock;
struct Histogram {
    std::array<std::atomic<std::uint64_t>, 4097> bins{};
    void record(Clock::time_point start) {
        auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now()-start).count();
        bins[us < 4096 ? us : 4096].fetch_add(1, std::memory_order_relaxed);
    }
    void dump(std::ostream& out) {
        std::array<std::uint64_t,4097> counts{};
        std::uint64_t n = 0;
        for (std::size_t i=0; i<bins.size(); ++i) n += counts[i] = bins[i].exchange(0);
        out << n;
        for (unsigned q : {500,990,999}) {
            std::uint64_t sum = 0;
            for (std::size_t i=0; i<counts.size(); ++i) {
                if ((sum += counts[i])*1000 >= n*q) { out << ',' << i; break; }
            }
        }
    }
};
struct Span {
    Histogram& histogram;
    Clock::time_point start = Clock::now();
    ~Span() { histogram.record(start); }
};
inline Histogram service, dispatch, timers;
inline std::atomic<std::uint64_t> reads{}, writes{}, growth{}, prepend{}, copies{}, releases{}, deferred{};
inline std::atomic<std::uint64_t> ownedPrependAttempts{}, ownedPrependHits{}, prependAttempts{}, copyBytes{}, gatherCopies{}, gatherBytes{}, blockedBytes{}, queuedBytes{}, ciphertextQueuedBytes{}, records{}, recordBytes{};
inline void dump(std::ostream& out) {
    out << "reads=" << reads.exchange(0) << " writes=" << writes.exchange(0)
        << " growth=" << growth.exchange(0) << " prepend=" << prepend.exchange(0)
        << " prepend_attempts=" << prependAttempts.exchange(0)
        << " owned_prepend_attempts=" << ownedPrependAttempts.exchange(0)
        << " owned_prepend_hits=" << ownedPrependHits.exchange(0)
        << " copies=" << copies.exchange(0) << " copy_bytes=" << copyBytes.exchange(0)
        << " gather_copies=" << gatherCopies.exchange(0) << " gather_bytes=" << gatherBytes.exchange(0)
        << " blocked_attempt_bytes=" << blockedBytes.exchange(0)
        << " queued_plaintext_bytes=" << queuedBytes.exchange(0)
        << " queued_ciphertext_bytes=" << ciphertextQueuedBytes.exchange(0)
        << " records=" << records.exchange(0) << " record_bytes=" << recordBytes.exchange(0)
        << " releases=" << releases.exchange(0)
        << " deferred=" << deferred.exchange(0) << " service=";
    service.dump(out);
    out << " dispatch=";
    dispatch.dump(out);
    out << " timers=";
    timers.dump(out);
    out << std::endl;
}
}
#define BH_TLS_TRACE(...) __VA_ARGS__
#else
#define BH_TLS_TRACE(...)
#endif
