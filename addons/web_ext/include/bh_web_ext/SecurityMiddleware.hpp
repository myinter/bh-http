#pragma once

#include "bh_http/Router.hpp"

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace bh_web_ext {

struct CorsConfig {
    std::vector<std::string> allowedOrigins;  // exact origin or "*.example.com" suffix
    bool allowAnyOrigin = false;              // emits "*" (disables credentials automatically)
    bool allowCredentials = true;
    std::string allowedMethods = "GET, POST, PUT, PATCH, DELETE, OPTIONS";
    std::string allowedHeaders = "Content-Type, Authorization, Accept, X-Request-Id, Traceparent";
    std::string exposedHeaders;
    std::uint32_t maxAgeSeconds = 7200;
};

struct SecurityHeadersConfig {
    bool noSniff = true;                              // X-Content-Type-Options: nosniff
    std::string frameOptions = "DENY";                // X-Frame-Options (empty to omit)
    std::string referrerPolicy = "strict-origin-when-cross-origin";
    std::string hsts;                                 // e.g. "max-age=31536000; includeSubDomains"
    std::string contentSecurityPolicy;                // optional CSP header
};

struct ProxyTrustConfig {
    // IPv4/IPv6 CIDR strings, e.g. "127.0.0.1/32", "10.0.0.0/8", "192.168.0.0/16".
    std::vector<std::string> trustedCidrs;
};

struct ProxyProtocolResult {
    bool valid = false;
    bool isLocal = false;   // LOCAL command (keep socket peer address)
    std::size_t consumedBytes = 0;
    std::string srcIp;
    std::uint16_t srcPort = 0;
};

// Multi-origin CORS middleware with automatic OPTIONS preflight (204) handling.
bh_http::Middleware makeCorsMiddleware(CorsConfig cfg = {});

// Standard HTTP security response headers middleware.
bh_http::Middleware makeSecurityHeadersMiddleware(SecurityHeadersConfig cfg = {});

// Trusted reverse-proxy real-IP resolver middleware.
// Only trusts X-Forwarded-For / X-Real-IP when req.remoteIp() matches trustedCidrs.
bh_http::Middleware makeTrustedProxyMiddleware(ProxyTrustConfig cfg);

// Check whether an IPv4 or IPv6 literal matches a CIDR range (e.g. "10.0.0.0/8").
bool ipMatchesCidr(std::string_view ip, std::string_view cidr) noexcept;

// Check whether an IP matches any CIDR in a list.
bool isTrustedProxy(std::string_view peerIp, const std::vector<std::string>& trustedCidrs) noexcept;

// Resolve real client IP from peerIp + X-Forwarded-For / X-Real-IP using trusted proxy allowlist.
std::string resolveRealClientIp(std::string_view peerIp,
                                std::string_view xForwardedFor,
                                std::string_view xRealIp,
                                const std::vector<std::string>& trustedCidrs);

// Parse HAProxy PROXY Protocol v2 binary header (IPv4/IPv6 TCP/UDP).
// Returns valid=false if incomplete or malformed; check consumedBytes when valid=true.
ProxyProtocolResult parseProxyProtocolV2(std::string_view bytes);

}  // namespace bh_web_ext
