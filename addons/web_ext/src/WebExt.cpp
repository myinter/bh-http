#include "bh_web_ext/Compression.hpp"
#include "bh_web_ext/Multipart.hpp"
#include "bh_web_ext/RateLimiter.hpp"
#include "bh_web_ext/SecurityMiddleware.hpp"
#include "bh_web_ext/StaticFiles.hpp"
#include <BHCppHPToolKit/HPContainer/PooledArray.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <memory>

#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#else
#include <ws2tcpip.h>
#endif

#if defined(BH_WEB_EXT_GZIP_LIBDEFLATE)
#include <libdeflate.h>
#elif defined(BH_WEB_EXT_GZIP_ISAL)
#include <igzip_lib.h>
#elif defined(BH_WEB_EXT_HAS_ZLIB)
#include <zlib.h>
#endif

namespace bh_web_ext {

namespace {

char asciiLower(char c) noexcept {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
}

bool iequals(std::string_view a, std::string_view b) noexcept {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (asciiLower(a[i]) != asciiLower(b[i])) return false;
    }
    return true;
}

bool istartsWith(std::string_view s, std::string_view prefix) noexcept {
    return s.size() >= prefix.size() && iequals(s.substr(0, prefix.size()), prefix);
}

std::string_view trim(std::string_view s) noexcept {
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t' || s.front() == '\r' || s.front() == '\n')) {
        s.remove_prefix(1);
    }
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t' || s.back() == '\r' || s.back() == '\n')) {
        s.remove_suffix(1);
    }
    return s;
}

std::string_view firstForwardedIp(std::string_view xff) noexcept {
    const auto comma = xff.find(',');
    return trim(comma == std::string_view::npos ? xff : xff.substr(0, comma));
}

bool hasHeader(const bh_http::Response& res, std::string_view lowerName) noexcept {
    for (const auto& [k, _] : res.extraHeaders()) {
        if (iequals(k.view(), lowerName)) return true;
    }
    return false;
}

bool originMatchesPattern(std::string_view origin, std::string_view pattern) noexcept {
    if (origin == pattern) return true;
    // Support "https://*.example.com" or "*.example.com".
    const auto starPos = pattern.find("*.");
    if (starPos != std::string_view::npos) {
        const std::string_view prefix = pattern.substr(0, starPos);
        const std::string_view suffix = pattern.substr(starPos + 1);  // ".example.com"
        if (!prefix.empty() && !origin.starts_with(prefix)) return false;
        if (origin.size() <= prefix.size() + suffix.size()) return false;
        return origin.ends_with(suffix);
    }
    return false;
}

bool matchBitPrefix(const unsigned char* a, const unsigned char* b, int bits) noexcept {
    const int fullBytes = bits / 8;
    const int remBits = bits % 8;
    if (fullBytes > 0 && std::memcmp(a, b, static_cast<std::size_t>(fullBytes)) != 0) {
        return false;
    }
    if (remBits > 0) {
        const unsigned char mask = static_cast<unsigned char>(0xFFu << (8 - remBits));
        if ((a[fullBytes] & mask) != (b[fullBytes] & mask)) {
            return false;
        }
    }
    return true;
}

std::string formatEtag(std::uintmax_t size, std::int64_t mtimeSec) {
    char buf[64];
    std::snprintf(buf, sizeof(buf), "\"%llx-%llx\"",
                  static_cast<unsigned long long>(size),
                  static_cast<unsigned long long>(mtimeSec));
    return std::string(buf);
}

bool ifNoneMatchHits(std::string_view header, std::string_view etag) noexcept {
    if (header.empty()) return false;
    std::size_t pos = 0;
    while (pos <= header.size()) {
        const auto comma = header.find(',', pos);
        const auto token = trim(comma == std::string_view::npos ? header.substr(pos)
                                                                : header.substr(pos, comma - pos));
        if (token == "*" || token == etag) return true;
        if (token.starts_with("W/") && token.substr(2) == etag) return true;
        if (comma == std::string_view::npos) break;
        pos = comma + 1;
    }
    return false;
}

bool parseByteRange(std::string_view header, std::uintmax_t fileSize,
                    std::uintmax_t& outStart, std::uintmax_t& outEnd) noexcept {
    if (!header.starts_with("bytes=") || fileSize == 0) return false;
    const auto spec = trim(header.substr(6));
    if (spec.find(',') != std::string_view::npos) return false;  // single range only
    const auto dash = spec.find('-');
    if (dash == std::string_view::npos) return false;
    const auto left = trim(spec.substr(0, dash));
    const auto right = trim(spec.substr(dash + 1));

    if (left.empty() && right.empty()) return false;
    if (left.empty()) {
        // Suffix range: bytes=-N
        std::uintmax_t suffix = 0;
        const auto r = std::from_chars(right.data(), right.data() + right.size(), suffix);
        if (r.ec != std::errc{} || r.ptr != right.data() + right.size() || suffix == 0) return false;
        outStart = suffix >= fileSize ? 0 : (fileSize - suffix);
        outEnd = fileSize - 1;
        return true;
    }
    std::uintmax_t start = 0;
    const auto rl = std::from_chars(left.data(), left.data() + left.size(), start);
    if (rl.ec != std::errc{} || rl.ptr != left.data() + left.size() || start >= fileSize) {
        return false;
    }
    std::uintmax_t end = fileSize - 1;
    if (!right.empty()) {
        const auto rr = std::from_chars(right.data(), right.data() + right.size(), end);
        if (rr.ec != std::errc{} || rr.ptr != right.data() + right.size()) return false;
        if (end >= fileSize) end = fileSize - 1;
    }
    if (end < start) return false;
    outStart = start;
    outEnd = end;
    return true;
}

std::string_view parseHeaderParam(std::string_view header, std::string_view paramName) noexcept {
    std::size_t pos = 0;
    while (pos < header.size()) {
        const auto semi = header.find(';', pos);
        const auto part = trim(semi == std::string_view::npos ? header.substr(pos)
                                                              : header.substr(pos, semi - pos));
        const auto eq = part.find('=');
        if (eq != std::string_view::npos) {
            const auto key = trim(part.substr(0, eq));
            if (iequals(key, paramName)) {
                auto val = trim(part.substr(eq + 1));
                if (val.size() >= 2 && val.front() == '"' && val.back() == '"') {
                    val.remove_prefix(1);
                    val.remove_suffix(1);
                }
                return val;
            }
        }
        if (semi == std::string_view::npos) break;
        pos = semi + 1;
    }
    return {};
}

}  // namespace

// ---------- RateLimiter ----------

RateLimiter::RateLimiter(RateLimitConfig cfg) : config_(cfg) {
    if (config_.globalRps > 0.0 && config_.globalBurst <= 0.0) {
        config_.globalBurst = config_.globalRps;
    }
    if (config_.perIpRps > 0.0 && config_.perIpBurst <= 0.0) {
        config_.perIpBurst = config_.perIpRps;
    }
    globalBucket_.tokens = config_.globalBurst;
    globalBucket_.lastRefill = std::chrono::steady_clock::now();
    globalBucket_.lastSeen = globalBucket_.lastRefill;
}

std::string_view RateLimiter::extractClientIp(const bh_http::Request& req, bool useForwarded) {
    if (useForwarded) {
        if (auto real = trim(req.header("x-real-ip")); !real.empty()) return real;
        if (auto xff = req.header("x-forwarded-for"); !xff.empty()) {
            if (auto ip = firstForwardedIp(xff); !ip.empty()) return ip;
        }
    }
    return req.remoteIp();
}

bool RateLimiter::tryConsumeGlobal(std::chrono::steady_clock::time_point now,
                                   std::uint32_t& retryAfter) {
    if (config_.globalRps <= 0.0) return true;
    SmartLock::Guard lock(globalMu_);
    const double elapsed =
        std::max(0.0, std::chrono::duration<double>(now - globalBucket_.lastRefill).count());
    globalBucket_.lastRefill = now;
    globalBucket_.tokens =
        std::min(config_.globalBurst, globalBucket_.tokens + elapsed * config_.globalRps);
    if (globalBucket_.tokens >= 1.0) {
        globalBucket_.tokens -= 1.0;
        return true;
    }
    const double waitSec = (1.0 - globalBucket_.tokens) / config_.globalRps;
    retryAfter = static_cast<std::uint32_t>(std::max(1.0, std::ceil(waitSec)));
    return false;
}

void RateLimiter::pruneShardLocked(Shard& shard, std::chrono::steady_clock::time_point now) {
    const auto maxAge = std::chrono::seconds(config_.idleEvictSeconds);
    for (auto it = shard.buckets.begin(); it != shard.buckets.end();) {
        if (now - it->second.lastSeen >= maxAge) {
            it = shard.buckets.erase(it);
        } else {
            ++it;
        }
    }
    const std::size_t perShardCap =
        std::max<std::size_t>(1, config_.maxTrackedIps / kShards);
    while (shard.buckets.size() > perShardCap) {
        shard.buckets.erase(shard.buckets.begin());
    }
}

RateLimitDecision RateLimiter::allow(std::string_view key,
                                     std::chrono::steady_clock::time_point now) {
    RateLimitDecision decision;
    if (config_.perIpRps <= 0.0) {
        if (!tryConsumeGlobal(now, decision.retryAfterSeconds)) {
            decision.allowed = false;
            auto& shard = shards_[std::hash<std::string_view>{}(key) & (kShards - 1)];
            SmartLock::Guard lock(shard.mu);
            ++shard.rejected;
        }
        return decision;
    }

    const std::string_view effectiveKey = key.empty() ? std::string_view("unknown") : key;
    const PooledString lookupKey(effectiveKey, BlockMemPool::threadLocal());
    auto& shard = shards_[std::hash<std::string_view>{}(effectiveKey) & (kShards - 1)];
    {
        SmartLock::Guard lock(shard.mu);
        if (++shard.opsSincePrune >= 512) {
            shard.opsSincePrune = 0;
            pruneShardLocked(shard, now);
        }

        auto it = shard.buckets.find(lookupKey);
        if (it == shard.buckets.end()) {
            const std::size_t perShardCap =
                std::max<std::size_t>(1, config_.maxTrackedIps / kShards);
            if (shard.buckets.size() >= perShardCap) {
                pruneShardLocked(shard, now);
            }
            Bucket b;
            b.tokens = config_.perIpBurst;
            b.lastRefill = now;
            b.lastSeen = now;
            it = shard.buckets.try_emplace(PooledString(effectiveKey, BlockMemPool::global()), b).first;
        }

        auto& b = it->second;
        const double elapsed =
            std::max(0.0, std::chrono::duration<double>(now - b.lastRefill).count());
        b.lastRefill = now;
        b.lastSeen = now;
        b.tokens = std::min(config_.perIpBurst, b.tokens + elapsed * config_.perIpRps);
        if (b.tokens < 1.0) {
            const double waitSec = (1.0 - b.tokens) / config_.perIpRps;
            decision.allowed = false;
            decision.retryAfterSeconds =
                static_cast<std::uint32_t>(std::max(1.0, std::ceil(waitSec)));
            ++shard.rejected;
            return decision;
        }
        b.tokens -= 1.0;
    }

    // Consume global quota only after per-IP passed; refund per-IP token if global rejects.
    if (!tryConsumeGlobal(now, decision.retryAfterSeconds)) {
        decision.allowed = false;
        SmartLock::Guard lock(shard.mu);
        if (auto it = shard.buckets.find(lookupKey); it != shard.buckets.end()) {
            it->second.tokens = std::min(config_.perIpBurst, it->second.tokens + 1.0);
        }
        ++shard.rejected;
    }
    return decision;
}

bh_http::Middleware RateLimiter::middleware() {
    return [this](bh_http::Request& req, bh_http::Next next) -> bh_http::Response {
        const auto decision = allow(extractClientIp(req, config_.useForwardedIp));
        if (!decision.allowed) {
            bh_http::Response res =
                bh_http::Response::text(bh_http::Status::TooManyRequests, "Too Many Requests");
            res.addHeader("Retry-After", std::to_string(decision.retryAfterSeconds));
            return res;
        }
        return next(req);
    };
}

std::size_t RateLimiter::trackedIps() const noexcept {
    std::size_t total = 0;
    for (const auto& shard : shards_) {
        SmartLock::Guard lock(shard.mu);
        total += shard.buckets.size();
    }
    return total;
}

std::uint64_t RateLimiter::rejectedCount() const noexcept {
    std::uint64_t total = 0;
    for (const auto& shard : shards_) {
        SmartLock::Guard lock(shard.mu);
        total += shard.rejected;
    }
    return total;
}

// ---------- Security / CORS / Proxy ----------

bh_http::Middleware makeCorsMiddleware(CorsConfig cfg) {
    return [cfg = std::move(cfg)](bh_http::Request& req, bh_http::Next next) -> bh_http::Response {
        const std::string_view origin = req.header("origin");
        std::string_view matchedOrigin;
        bool allowed = false;
        if (!origin.empty()) {
            if (cfg.allowAnyOrigin) {
                matchedOrigin = "*";
                allowed = true;
            } else {
                for (const auto& pattern : cfg.allowedOrigins) {
                    if (originMatchesPattern(origin, pattern)) {
                        matchedOrigin = origin;
                        allowed = true;
                        break;
                    }
                }
            }
        }

        if (req.method() == bh_http::Method::Options && !origin.empty()) {
            bh_http::Response preflight(bh_http::Status::NoContent);
            if (allowed) {
                preflight.addHeader("Access-Control-Allow-Origin", matchedOrigin);
                if (!cfg.allowAnyOrigin) {
                    preflight.addHeader("Vary", "Origin");
                    if (cfg.allowCredentials) {
                        preflight.addHeader("Access-Control-Allow-Credentials", "true");
                    }
                }
                if (!cfg.allowedMethods.empty()) {
                    preflight.addHeader("Access-Control-Allow-Methods", cfg.allowedMethods);
                }
                if (!cfg.allowedHeaders.empty()) {
                    preflight.addHeader("Access-Control-Allow-Headers", cfg.allowedHeaders);
                }
                if (cfg.maxAgeSeconds > 0) {
                    preflight.addHeader("Access-Control-Max-Age", std::to_string(cfg.maxAgeSeconds));
                }
            }
            return preflight;
        }

        bh_http::Response res = next(req);
        if (allowed && !hasHeader(res, "access-control-allow-origin")) {
            res.addHeader("Access-Control-Allow-Origin", matchedOrigin);
            if (!cfg.allowAnyOrigin) {
                res.addHeader("Vary", "Origin");
                if (cfg.allowCredentials) {
                    res.addHeader("Access-Control-Allow-Credentials", "true");
                }
            }
            if (!cfg.exposedHeaders.empty()) {
                res.addHeader("Access-Control-Expose-Headers", cfg.exposedHeaders);
            }
        }
        return res;
    };
}

bh_http::Middleware makeSecurityHeadersMiddleware(SecurityHeadersConfig cfg) {
    return [cfg = std::move(cfg)](bh_http::Request& req, bh_http::Next next) -> bh_http::Response {
        bh_http::Response res = next(req);
        if (cfg.noSniff && !hasHeader(res, "x-content-type-options")) {
            res.addHeader("X-Content-Type-Options", "nosniff");
        }
        if (!cfg.frameOptions.empty() && !hasHeader(res, "x-frame-options")) {
            res.addHeader("X-Frame-Options", cfg.frameOptions);
        }
        if (!cfg.referrerPolicy.empty() && !hasHeader(res, "referrer-policy")) {
            res.addHeader("Referrer-Policy", cfg.referrerPolicy);
        }
        if (!cfg.hsts.empty() && !hasHeader(res, "strict-transport-security")) {
            res.addHeader("Strict-Transport-Security", cfg.hsts);
        }
        if (!cfg.contentSecurityPolicy.empty() && !hasHeader(res, "content-security-policy")) {
            res.addHeader("Content-Security-Policy", cfg.contentSecurityPolicy);
        }
        return res;
    };
}

bool ipMatchesCidr(std::string_view ip, std::string_view cidr) noexcept {
    if (ip.empty() || cidr.empty()) return false;
    const auto slash = cidr.find('/');
    const std::string_view netStr = slash == std::string_view::npos ? cidr : cidr.substr(0, slash);
    std::string ipBuf(ip);
    std::string netBuf(netStr);

    in_addr ip4{}, net4{};
    if (::inet_pton(AF_INET, ipBuf.c_str(), &ip4) == 1 &&
        ::inet_pton(AF_INET, netBuf.c_str(), &net4) == 1) {
        int bits = 32;
        if (slash != std::string_view::npos) {
            const auto pStr = cidr.substr(slash + 1);
            const auto r = std::from_chars(pStr.data(), pStr.data() + pStr.size(), bits);
            if (r.ec != std::errc{} || r.ptr != pStr.data() + pStr.size() || bits < 0 || bits > 32) {
                return false;
            }
        }
        return matchBitPrefix(reinterpret_cast<const unsigned char*>(&ip4),
                              reinterpret_cast<const unsigned char*>(&net4), bits);
    }

    in6_addr ip6{}, net6{};
    if (::inet_pton(AF_INET6, ipBuf.c_str(), &ip6) == 1 &&
        ::inet_pton(AF_INET6, netBuf.c_str(), &net6) == 1) {
        int bits = 128;
        if (slash != std::string_view::npos) {
            const auto pStr = cidr.substr(slash + 1);
            const auto r = std::from_chars(pStr.data(), pStr.data() + pStr.size(), bits);
            if (r.ec != std::errc{} || r.ptr != pStr.data() + pStr.size() || bits < 0 || bits > 128) {
                return false;
            }
        }
        return matchBitPrefix(reinterpret_cast<const unsigned char*>(&ip6),
                              reinterpret_cast<const unsigned char*>(&net6), bits);
    }
    return false;
}

bool isTrustedProxy(std::string_view peerIp,
                    const std::vector<std::string>& trustedCidrs) noexcept {
    if (peerIp.empty() || trustedCidrs.empty()) return false;
    for (const auto& cidr : trustedCidrs) {
        if (ipMatchesCidr(peerIp, cidr)) return true;
    }
    return false;
}

std::string resolveRealClientIp(std::string_view peerIp,
                                std::string_view xForwardedFor,
                                std::string_view xRealIp,
                                const std::vector<std::string>& trustedCidrs) {
    if (!isTrustedProxy(peerIp, trustedCidrs)) {
        return std::string(peerIp);
    }
    if (!xForwardedFor.empty()) {
        // Walk right-to-left skipping trusted proxies to prevent client spoofing.
        std::size_t end = xForwardedFor.size();
        while (end > 0) {
            const auto comma = xForwardedFor.rfind(',', end - 1);
            const std::size_t start = comma == std::string_view::npos ? 0 : comma + 1;
            const std::string_view candidate = trim(xForwardedFor.substr(start, end - start));
            if (!candidate.empty() && !isTrustedProxy(candidate, trustedCidrs)) {
                return std::string(candidate);
            }
            if (comma == std::string_view::npos) break;
            end = comma;
        }
    }
    if (auto real = trim(xRealIp); !real.empty()) {
        return std::string(real);
    }
    return std::string(peerIp);
}

bh_http::Middleware makeTrustedProxyMiddleware(ProxyTrustConfig cfg) {
    return [cfg = std::move(cfg)](bh_http::Request& req, bh_http::Next next) -> bh_http::Response {
        if (!req.remoteIp().empty() && isTrustedProxy(req.remoteIp(), cfg.trustedCidrs)) {
            const std::string resolved = resolveRealClientIp(
                req.remoteIp(), req.header("x-forwarded-for"),
                req.header("x-real-ip"), cfg.trustedCidrs);
            req.setRemoteIp(resolved);
        }
        return next(req);
    };
}

ProxyProtocolResult parseProxyProtocolV2(std::string_view bytes) {
    static constexpr unsigned char kSig[12] = {
        0x0D, 0x0A, 0x0D, 0x0A, 0x00, 0x0D, 0x0A, 0x51, 0x55, 0x49, 0x54, 0x0A
    };
    ProxyProtocolResult res;
    if (bytes.size() < 16) return res;
    if (std::memcmp(bytes.data(), kSig, sizeof(kSig)) != 0) return res;

    const auto verCmd = static_cast<unsigned char>(bytes[12]);
    const auto famProto = static_cast<unsigned char>(bytes[13]);
    const std::uint16_t addrLen =
        (static_cast<std::uint16_t>(static_cast<unsigned char>(bytes[14])) << 8) |
        static_cast<std::uint16_t>(static_cast<unsigned char>(bytes[15]));
    if ((verCmd >> 4) != 0x2) return res;
    if (bytes.size() < static_cast<std::size_t>(16) + addrLen) return res;

    const unsigned cmd = verCmd & 0x0Fu;
    if (cmd == 0x0) {  // LOCAL
        res.valid = true;
        res.isLocal = true;
        res.consumedBytes = static_cast<std::size_t>(16) + addrLen;
        return res;
    }
    if (cmd != 0x1) return res;  // only PROXY allowed

    const unsigned family = famProto >> 4;
    const unsigned char* body = reinterpret_cast<const unsigned char*>(bytes.data() + 16);
    if (family == 0x1 && addrLen >= 12) {  // AF_INET
        char ipBuf[INET_ADDRSTRLEN]{};
        if (!::inet_ntop(AF_INET, body, ipBuf, sizeof(ipBuf))) return res;
        res.srcIp = ipBuf;
        res.srcPort = static_cast<std::uint16_t>((body[8] << 8) | body[9]);
        res.valid = true;
        res.consumedBytes = static_cast<std::size_t>(16) + addrLen;
        return res;
    }
    if (family == 0x2 && addrLen >= 36) {  // AF_INET6
        char ipBuf[INET6_ADDRSTRLEN]{};
        if (!::inet_ntop(AF_INET6, body, ipBuf, sizeof(ipBuf))) return res;
        res.srcIp = ipBuf;
        res.srcPort = static_cast<std::uint16_t>((body[32] << 8) | body[33]);
        res.valid = true;
        res.consumedBytes = static_cast<std::size_t>(16) + addrLen;
        return res;
    }
    return res;
}

// ---------- Compression ----------

bool hasGzipSupport() noexcept {
#ifdef BH_WEB_EXT_HAS_GZIP
    return true;
#else
    return false;
#endif
}

std::string_view gzipBackendName() noexcept {
#if defined(BH_WEB_EXT_GZIP_LIBDEFLATE)
    return "libdeflate";
#elif defined(BH_WEB_EXT_GZIP_ISAL)
    return "isa-l";
#elif defined(BH_WEB_EXT_HAS_ZLIB)
    return "zlib";
#else
    return "none";
#endif
}

bool acceptsGzip(std::string_view acceptEncoding) noexcept {
    std::size_t pos = 0;
    while (pos <= acceptEncoding.size()) {
        const auto comma = acceptEncoding.find(',', pos);
        const auto entry = trim(comma == std::string_view::npos
                                    ? acceptEncoding.substr(pos)
                                    : acceptEncoding.substr(pos, comma - pos));
        const auto semi = entry.find(';');
        const auto enc = trim(semi == std::string_view::npos ? entry : entry.substr(0, semi));
        if (iequals(enc, "gzip")) {
            if (semi != std::string_view::npos) {
                const auto params = entry.substr(semi + 1);
                if (auto qStr = parseHeaderParam(params, "q"); !qStr.empty()) {
                    bool allZero = true;
                    for (char c : qStr) {
                        if (c != '0' && c != '.') {
                            allZero = false;
                            break;
                        }
                    }
                    if (allZero) return false;
                }
            }
            return true;
        }
        if (comma == std::string_view::npos) break;
        pos = comma + 1;
    }
    return false;
}

bool isCompressibleContentType(std::string_view contentType) noexcept {
    const auto semi = contentType.find(';');
    const auto mime = trim(semi == std::string_view::npos ? contentType : contentType.substr(0, semi));
    if (istartsWith(mime, "text/")) return !iequals(mime, "text/event-stream");
    return iequals(mime, "application/json") ||
           iequals(mime, "application/problem+json") ||
           iequals(mime, "application/xml") ||
           iequals(mime, "application/javascript") ||
           iequals(mime, "application/x-javascript") ||
           iequals(mime, "application/wasm") ||
           iequals(mime, "image/svg+xml");
}

// gzip 压缩后端 / gzip compression backend
//
// 编译期只启用一个后端（优先级 libdeflate > ISA-L > zlib）：
//   - 线程局部复用压缩状态，避免每次请求重新分配 compressor / z_stream；
//   - gzipCompressBound() 给出输出上界，gzipCompressRaw() 一次写入调用方
//     提供的连续缓冲区，gzipCompressInto() 因此直接写进 PooledString，
//     不经过临时 std::string 与二次拷贝。
#if defined(BH_WEB_EXT_GZIP_LIBDEFLATE)
namespace {
// libdeflate compressor 在同一线程内可反复使用（每次调用内部自动重置），
// 按线程缓存一个实例；仅在压缩级别变化时重建。
struct LibdeflateThreadCompressor {
    libdeflate_compressor* compressor = nullptr;
    int level = 0;

    ~LibdeflateThreadCompressor() {
        if (compressor) libdeflate_free_compressor(compressor);
    }

    libdeflate_compressor* prepare(int effectiveLevel) {
        if (compressor && level == effectiveLevel) return compressor;
        if (compressor) libdeflate_free_compressor(compressor);
        compressor = libdeflate_alloc_compressor(effectiveLevel);
        level = compressor ? effectiveLevel : 0;
        return compressor;
    }
};

std::size_t gzipCompressBound(std::size_t inputSize, int level) {
    thread_local LibdeflateThreadCompressor state;
    libdeflate_compressor* c = state.prepare(level);
    if (!c) return 0;
    return libdeflate_gzip_compress_bound(c, inputSize);
}

std::size_t gzipCompressRaw(std::string_view input, int level, char* out, std::size_t outCap) {
    thread_local LibdeflateThreadCompressor state;
    libdeflate_compressor* c = state.prepare(level);
    if (!c) return 0;
    return libdeflate_gzip_compress(c, input.data(), input.size(), out, outCap);
}
}  // namespace
#elif defined(BH_WEB_EXT_GZIP_ISAL)
namespace {
// ISA-L 压缩级别范围 0..3（0 最快、3 压缩率最高）；将 zlib 1..9 映射过去，
// 默认 level=5 落在 1（快速档）。
int isalLevelFor(int level) noexcept {
    if (level <= 3) return 0;
    if (level <= 6) return 1;
    if (level <= 8) return 2;
    return 3;
}

// ISA-L 2/3 级需要外部 level_buf，大小由库内宏给出；按线程复用并按需扩容。
struct IsalThreadLevelBuf {
    PooledArray<std::uint8_t> buffer;
    std::size_t capacity = 0;

    std::uint8_t* ensure(std::size_t need) {
        if (need > capacity) {
            buffer = PooledArray<std::uint8_t>(BlockMemPool::threadLocal(), need);
            capacity = need;
        }
        return buffer.data();
    }
};

std::size_t isalLevelBufSize(int isalLevel) noexcept {
    switch (isalLevel) {
    case 1: return ISAL_DEF_LVL1_DEFAULT;
    case 2: return ISAL_DEF_LVL2_DEFAULT;
    case 3: return ISAL_DEF_LVL3_DEFAULT;
    default: return 0;
    }
}

std::size_t gzipCompressBound(std::size_t inputSize, int /*level*/) {
    if (inputSize > std::numeric_limits<std::uint32_t>::max()) return 0;
    // 最坏情况为 stored block：每 65535 字节增加 5 字节块头，外加 gzip 头 10B
    // 与尾部 8B；再留 16B 余量，确保 isal_deflate_stateless 的 stored_len
    // 检查必然通过。
    const std::size_t blocks = inputSize == 0 ? 1 : (inputSize + 65534u) / 65535u;
    const std::size_t bound = inputSize + blocks * 5u + 18u + 16u;
    if (bound > std::numeric_limits<std::uint32_t>::max()) return 0;
    return bound;
}

std::size_t gzipCompressRaw(std::string_view input, int level, char* out, std::size_t outCap) {
    if (input.size() > std::numeric_limits<std::uint32_t>::max() ||
        outCap > std::numeric_limits<std::uint32_t>::max()) {
        return 0;
    }
    const int isalLevel = isalLevelFor(level);
    thread_local IsalThreadLevelBuf levelBuf;
    const std::size_t needed = isalLevelBufSize(isalLevel);

    isal_zstream stream;
    isal_deflate_stateless_init(&stream);
    stream.next_in = reinterpret_cast<std::uint8_t*>(const_cast<char*>(input.data()));
    stream.avail_in = static_cast<std::uint32_t>(input.size());
    stream.next_out = reinterpret_cast<std::uint8_t*>(out);
    stream.avail_out = static_cast<std::uint32_t>(outCap);
    stream.level = static_cast<std::uint32_t>(isalLevel);
    stream.gzip_flag = IGZIP_GZIP;
    stream.flush = NO_FLUSH;
    stream.end_of_stream = 1;
    if (needed > 0) {
        std::uint8_t* buf = levelBuf.ensure(needed);
        if (!buf) return 0;
        stream.level_buf = buf;
        stream.level_buf_size = static_cast<std::uint32_t>(needed);
    }
    if (isal_deflate_stateless(&stream) != COMP_OK) return 0;
    return stream.total_out;
}
}  // namespace
#elif defined(BH_WEB_EXT_HAS_ZLIB)
namespace {
// Per-thread zlib stream: deflateInit2/deflateEnd happens once per thread
// (unless the level changes); each request only calls deflateReset.
struct GzipThreadStream {
    z_stream zs{};
    bool initialized = false;
    int level = 0;

    ~GzipThreadStream() {
        if (initialized) deflateEnd(&zs);
    }

    bool ensure(int effectiveLevel) {
        if (initialized && level == effectiveLevel) return true;
        if (initialized) {
            deflateEnd(&zs);
            initialized = false;
        }
        zs = z_stream{};
        if (deflateInit2(&zs, effectiveLevel, Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK) {
            return false;
        }
        initialized = true;
        level = effectiveLevel;
        return true;
    }

    bool prepare(int effectiveLevel) {
        return ensure(effectiveLevel) && deflateReset(&zs) == Z_OK;
    }
};

std::size_t gzipCompressBound(std::size_t inputSize, int level) {
    if (inputSize > std::numeric_limits<uInt>::max()) return 0;
    thread_local GzipThreadStream state;
    // deflateBound 只查询压缩器配置，不需要 deflateReset；随后的 raw 压缩会重置状态。
    if (!state.ensure(level)) return 0;
    const uLong bound = deflateBound(&state.zs, static_cast<uLong>(inputSize));
    if (bound > std::numeric_limits<uInt>::max()) return 0;
    return static_cast<std::size_t>(bound);
}

std::size_t gzipCompressRaw(std::string_view input, int level, char* out, std::size_t outCap) {
    if (input.size() > std::numeric_limits<uInt>::max() ||
        outCap > std::numeric_limits<uInt>::max()) {
        return 0;
    }
    thread_local GzipThreadStream state;
    if (!state.prepare(level)) return 0;
    state.zs.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(input.data()));
    state.zs.avail_in = static_cast<uInt>(input.size());
    state.zs.next_out = reinterpret_cast<Bytef*>(out);
    state.zs.avail_out = static_cast<uInt>(outCap);
    const int rc = deflate(&state.zs, Z_FINISH);
    if (rc != Z_STREAM_END) return 0;
    return static_cast<std::size_t>(state.zs.total_out);
}
}  // namespace
#endif

std::string gzipCompress(std::string_view input, int level) {
#ifdef BH_WEB_EXT_HAS_GZIP
    if (input.empty()) return {};
    const int effectiveLevel = std::clamp(level, 1, 9);
    const std::size_t bound = gzipCompressBound(input.size(), effectiveLevel);
    if (bound == 0) return {};
    std::string out;
    out.resize(bound);
    const std::size_t written = gzipCompressRaw(input, effectiveLevel, out.data(), bound);
    if (written == 0) return {};
    out.resize(written);
    return out;
#else
    (void)input;
    (void)level;
    return {};
#endif
}

namespace {
bool gzipCompressIntoAt(std::string_view input, PooledString& out, int level,
                        std::size_t headerReserveBytes) {
    out.clear();
#ifdef BH_WEB_EXT_HAS_GZIP
    if (input.empty()) return false;
    const int effectiveLevel = std::clamp(level, 1, 9);
    const std::size_t bound = gzipCompressBound(input.size(), effectiveLevel);
    if (bound == 0 || headerReserveBytes > std::numeric_limits<std::size_t>::max() - bound)
        return false;
    out.resizeForOverwrite(headerReserveBytes + bound);
    const std::size_t written =
        gzipCompressRaw(input, effectiveLevel, out.data() + headerReserveBytes, bound);
    if (written == 0) {
        out.clear();
        return false;
    }
    out.resize(headerReserveBytes + written);
    return true;
#else
    (void)input;
    (void)level;
    (void)headerReserveBytes;
    return false;
#endif
}
}  // namespace

bool gzipCompressInto(std::string_view input, PooledString& out, int level) {
    return gzipCompressIntoAt(input, out, level, 0);
}

bool gzipCompressInto(std::string_view input, PooledString& out, int level,
                      std::size_t headerReserveBytes) {
    return gzipCompressIntoAt(input, out, level, headerReserveBytes);
}

bh_http::Middleware makeCompressionMiddleware(CompressionConfig cfg) {
    return [cfg](bh_http::Request& req, bh_http::Next next) -> bh_http::Response {
        bh_http::Response res = next(req);
        if (!hasGzipSupport()) return res;
        if (req.method() == bh_http::Method::Head ||
            res.status() == bh_http::Status::NoContent ||
            res.status() == bh_http::Status::NotModified ||
            res.fileSize() > 0) {
            return res;
        }
        if (res.body().size() < cfg.minBytes) return res;
        if (hasHeader(res, "content-encoding")) return res;
        if (!acceptsGzip(req.header("accept-encoding"))) return res;
        if (!isCompressibleContentType(res.contentType())) return res;

        // Keep the compressed buffer reusable per worker thread; a successful
        // response moves the PooledString into Response without an extra copy.
        // Reserve generic response-header space so the compressed body keeps
        // the same contiguous prefix send fast path as uncompressed JSON.
        constexpr auto reserve = bh_http::Response::kHeaderReserveBytes;
        thread_local PooledString compressed(BlockMemPool::global());
        const auto originalSize = res.body().size();
        if (!gzipCompressInto(res.body(), compressed, cfg.level, reserve) ||
            compressed.size() <= reserve ||
            compressed.size() - reserve >= originalSize) {
            return res;
        }
        res.setPooledBodyReservingHeader(std::move(compressed));
        res.addHeader("Content-Encoding", "gzip");
        res.addHeader("Vary", "Accept-Encoding");
        return res;
    };
}

// ---------- StaticFiles ----------

std::string_view mimeTypeForPath(std::string_view path) noexcept {
    const auto dot = path.rfind('.');
    if (dot == std::string_view::npos) return "application/octet-stream";
    const auto ext = path.substr(dot);
    if (iequals(ext, ".html") || iequals(ext, ".htm")) return "text/html; charset=utf-8";
    if (iequals(ext, ".css")) return "text/css; charset=utf-8";
    if (iequals(ext, ".js") || iequals(ext, ".mjs")) return "application/javascript; charset=utf-8";
    if (iequals(ext, ".json")) return "application/json; charset=utf-8";
    if (iequals(ext, ".svg")) return "image/svg+xml";
    if (iequals(ext, ".png")) return "image/png";
    if (iequals(ext, ".jpg") || iequals(ext, ".jpeg")) return "image/jpeg";
    if (iequals(ext, ".webp")) return "image/webp";
    if (iequals(ext, ".gif")) return "image/gif";
    if (iequals(ext, ".ico")) return "image/x-icon";
    if (iequals(ext, ".woff2")) return "font/woff2";
    if (iequals(ext, ".wasm")) return "application/wasm";
    if (iequals(ext, ".txt")) return "text/plain; charset=utf-8";
    if (iequals(ext, ".xml")) return "application/xml";
    if (iequals(ext, ".pdf")) return "application/pdf";
    if (iequals(ext, ".mp4")) return "video/mp4";
    if (iequals(ext, ".webm")) return "video/webm";
    return "application/octet-stream";
}

bh_http::Handler makeStaticFilesHandler(StaticFilesConfig cfg) {
    namespace fs = std::filesystem;
    std::error_code ec;
    const fs::path canonicalRoot = fs::weakly_canonical(fs::path(cfg.rootDir), ec);
    const std::string rootStr = canonicalRoot.string();

    return [cfg = std::move(cfg), canonicalRoot, rootStr](const bh_http::Request& req) -> bh_http::Response {
        std::string_view reqPath = req.path();
        if (!cfg.urlPrefix.empty() && reqPath.starts_with(cfg.urlPrefix)) {
            reqPath.remove_prefix(cfg.urlPrefix.size());
        }
        while (!reqPath.empty() && reqPath.front() == '/') reqPath.remove_prefix(1);
        if (reqPath.empty()) reqPath = cfg.indexFile;

        if (reqPath.find('\0') != std::string_view::npos ||
            reqPath.find('\\') != std::string_view::npos) {
            return bh_http::Response::text(bh_http::Status::Forbidden, "Forbidden");
        }
        // Check each path segment against ".." and optional dotfiles.
        std::size_t pos = 0;
        while (pos <= reqPath.size()) {
            const auto slash = reqPath.find('/', pos);
            const auto seg = slash == std::string_view::npos
                                 ? reqPath.substr(pos)
                                 : reqPath.substr(pos, slash - pos);
            if (seg == "..") {
                return bh_http::Response::text(bh_http::Status::Forbidden, "Forbidden");
            }
            if (cfg.blockDotfiles && !seg.empty() && seg.front() == '.') {
                return bh_http::Response::text(bh_http::Status::Forbidden, "Forbidden");
            }
            if (slash == std::string_view::npos) break;
            pos = slash + 1;
        }

        std::error_code fileEc;
        fs::path target = fs::weakly_canonical(canonicalRoot / fs::path(std::string(reqPath)), fileEc);
        if (fileEc) return bh_http::Response::text(bh_http::Status::NotFound, "Not Found");

        const std::string targetStr = target.string();
        const bool insideRoot =
            targetStr == rootStr ||
            (targetStr.size() > rootStr.size() &&
             targetStr.starts_with(rootStr) &&
             (rootStr.back() == '/' || targetStr[rootStr.size()] == '/'));
        if (!insideRoot) {
            return bh_http::Response::text(bh_http::Status::Forbidden, "Forbidden");
        }

        if (fs::is_directory(target, fileEc)) {
            target /= cfg.indexFile;
        }
        if (!fs::is_regular_file(target, fileEc)) {
            return bh_http::Response::text(bh_http::Status::NotFound, "Not Found");
        }

        const std::string_view mime = mimeTypeForPath(target.string());
        bool serveGzip = false;
        const std::string_view rangeHeader = req.header("range");
        if (cfg.enablePrecompressedGzip && rangeHeader.empty() &&
            acceptsGzip(req.header("accept-encoding"))) {
            fs::path gzPath = target;
            gzPath += ".gz";
            std::error_code gzEc;
            if (fs::is_regular_file(gzPath, gzEc)) {
                target = std::move(gzPath);
                serveGzip = true;
            }
        }

        const auto fileSize = fs::file_size(target, fileEc);
        if (fileEc) return bh_http::Response::text(bh_http::Status::NotFound, "Not Found");
        const auto mtime = fs::last_write_time(target, fileEc);
        const auto mtimeSec = static_cast<std::int64_t>(
            std::chrono::duration_cast<std::chrono::seconds>(mtime.time_since_epoch()).count());
        const std::string etag = formatEtag(fileSize, mtimeSec);

        if (cfg.enableEtag && ifNoneMatchHits(req.header("if-none-match"), etag)) {
            bh_http::Response res(bh_http::Status::NotModified);
            res.addHeader("ETag", etag);
            if (!cfg.cacheControl.empty()) res.setCacheControl(cfg.cacheControl);
            return res;
        }

        std::uintmax_t start = 0;
        std::uintmax_t length = fileSize;
        bh_http::Status status = bh_http::Status::Ok;
        std::string contentRange;
        if (cfg.enableRange && !rangeHeader.empty() && !serveGzip) {
            std::uintmax_t end = 0;
            if (!parseByteRange(rangeHeader, fileSize, start, end)) {
                bh_http::Response res(static_cast<bh_http::Status>(416));
                res.addHeader("Content-Range", "bytes */" + std::to_string(fileSize));
                res.setBody("Range Not Satisfiable");
                return res;
            }
            length = end - start + 1;
            status = bh_http::Status::PartialContent;
            contentRange = "bytes " + std::to_string(start) + "-" + std::to_string(end) + "/" +
                           std::to_string(fileSize);
        }

        bh_http::Response res(status);
        res.setContentType(mime);
        if (!cfg.cacheControl.empty()) res.setCacheControl(cfg.cacheControl);
        if (cfg.enableEtag) res.addHeader("ETag", etag);
        if (cfg.enableRange && !serveGzip) res.addHeader("Accept-Ranges", "bytes");
        if (serveGzip) {
            res.addHeader("Content-Encoding", "gzip");
            res.addHeader("Vary", "Accept-Encoding");
        }
        if (!contentRange.empty()) res.addHeader("Content-Range", contentRange);
        res.sendFile(target.string(), static_cast<std::size_t>(length), static_cast<std::size_t>(start));
        return res;
    };
}

// ---------- Multipart ----------

std::string_view extractMultipartBoundary(std::string_view contentTypeHeader) noexcept {
    if (!istartsWith(trim(contentTypeHeader), "multipart/form-data")) return {};
    return parseHeaderParam(contentTypeHeader, "boundary");
}

MultipartResult parseMultipartFormData(std::string_view contentTypeHeader,
                                       std::string_view body,
                                       MultipartLimits limits) {
    MultipartResult out;
    const std::string_view boundary = extractMultipartBoundary(contentTypeHeader);
    if (boundary.empty()) {
        out.error = "missing multipart boundary";
        return out;
    }

    const std::string delim = "--" + std::string(boundary);
    std::size_t pos = body.find(delim);
    if (pos == std::string_view::npos) {
        out.error = "start boundary not found";
        return out;
    }

    while (pos != std::string_view::npos) {
        pos += delim.size();
        if (pos + 2 <= body.size() && body[pos] == '-' && body[pos + 1] == '-') {
            out.ok = true;
            return out;
        }
        if (pos + 2 <= body.size() && body[pos] == '\r' && body[pos + 1] == '\n') {
            pos += 2;
        } else if (pos < body.size() && body[pos] == '\n') {
            pos += 1;
        } else {
            out.error = "malformed boundary separator";
            return out;
        }

        const std::size_t headerEnd = body.find("\r\n\r\n", pos);
        if (headerEnd == std::string_view::npos) {
            out.error = "unterminated part headers";
            return out;
        }
        const std::string_view headersBlock = body.substr(pos, headerEnd - pos);
        const std::size_t dataStart = headerEnd + 4;
        const std::string nextDelim = "\r\n" + delim;
        const std::size_t nextPos = body.find(nextDelim, dataStart);
        if (nextPos == std::string_view::npos) {
            out.error = "unterminated part body";
            return out;
        }

        if (out.parts.size() >= limits.maxParts) {
            out.error = "too many multipart parts";
            return out;
        }
        const std::string_view partData = body.substr(dataStart, nextPos - dataStart);
        if (partData.size() > limits.maxPartBytes) {
            out.error = "multipart part exceeds size limit";
            return out;
        }

        MultipartPart part;
        part.data = partData;
        std::size_t hPos = 0;
        while (hPos <= headersBlock.size()) {
            const auto crlf = headersBlock.find("\r\n", hPos);
            const auto line = crlf == std::string_view::npos
                                  ? headersBlock.substr(hPos)
                                  : headersBlock.substr(hPos, crlf - hPos);
            const auto colon = line.find(':');
            if (colon != std::string_view::npos) {
                const auto hName = trim(line.substr(0, colon));
                const auto hVal = trim(line.substr(colon + 1));
                if (iequals(hName, "content-disposition")) {
                    part.name = parseHeaderParam(hVal, "name");
                    part.filename = parseHeaderParam(hVal, "filename");
                } else if (iequals(hName, "content-type")) {
                    part.contentType = hVal;
                }
            }
            if (crlf == std::string_view::npos) break;
            hPos = crlf + 2;
        }

        out.parts.push_back(part);
        pos = nextPos + 2;  // advance to "--boundary"
    }

    out.ok = true;
    return out;
}

}  // namespace bh_web_ext
