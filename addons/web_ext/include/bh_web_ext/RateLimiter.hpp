#pragma once

#include "bh_http/Router.hpp"

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

namespace bh_web_ext {

struct RateLimitConfig {
    double perIpRps = 100.0;               // steady refill rate per IP (0 = disable per-IP)
    double perIpBurst = 200.0;             // max burst tokens per IP
    double globalRps = 0.0;                // steady global refill rate (0 = disable global)
    double globalBurst = 0.0;              // max global burst tokens
    std::size_t maxTrackedIps = 65536;     // bounded memory cap across all shards
    std::uint32_t idleEvictSeconds = 300;  // evict stale IP buckets older than this
    bool useForwardedIp = false;           // prefer x-real-ip / x-forwarded-for if already sanitized
};

struct RateLimitDecision {
    bool allowed = true;
    std::uint32_t retryAfterSeconds = 1;
};

// 64-shard Token Bucket rate limiter (alignas(64) shards minimize cross-core contention).
// 64 分片令牌桶限流器：支持单 IP + 全局双层限流、有界内存淘汰与 429 Retry-After 中间件。
class RateLimiter {
public:
    explicit RateLimiter(RateLimitConfig cfg = {});

    RateLimiter(const RateLimiter&) = delete;
    RateLimiter& operator=(const RateLimiter&) = delete;

    RateLimitDecision allow(std::string_view key,
                            std::chrono::steady_clock::time_point now =
                                std::chrono::steady_clock::now());

    // Convenience middleware returning 429 Too Many Requests with Retry-After when throttled.
    bh_http::Middleware middleware();

    std::size_t trackedIps() const noexcept;
    std::uint64_t rejectedCount() const noexcept;

    static std::string_view extractClientIp(const bh_http::Request& req, bool useForwarded);

private:
    struct Bucket {
        double tokens = 0.0;
        std::chrono::steady_clock::time_point lastRefill{};
        std::chrono::steady_clock::time_point lastSeen{};
    };

    struct alignas(64) Shard {
        mutable SmartLock mu{true, 20};
        PooledHashMap<PooledString, Bucket, std::hash<std::string_view>> buckets{
            BlockMemPool::global()};
        std::uint64_t rejected = 0;
        std::uint64_t opsSincePrune = 0;
    };

    static constexpr std::size_t kShards = 64;

    bool tryConsumeGlobal(std::chrono::steady_clock::time_point now,
                          std::uint32_t& retryAfter);
    void pruneShardLocked(Shard& shard, std::chrono::steady_clock::time_point now);

    RateLimitConfig config_;
    std::array<Shard, kShards> shards_{};
    SmartLock globalMu_;
    Bucket globalBucket_{};
};

}  // namespace bh_web_ext
