#pragma once

#include "AsyncLogger.hpp"
#include "Metrics.hpp"

#include "bh_http/Router.hpp"
#include "bh_http/Server.hpp"

#include <cstdint>
#include <string>
#include <string_view>

namespace bh_obs {

struct TraceContext {
    std::uint64_t traceId = 0;
    std::uint64_t spanId = 0;
    bool valid = false;
};

struct ObservabilityConfig {
    AsyncLogger::Config log;
    std::uint64_t slowRequestThresholdUs = 50000;  // log requests slower than 50ms
    bool logServerErrors = true;                   // automatically log 5xx responses
    bool includePoolStats = true;                  // export BlockMemPool::global() stats in /metrics
};

// High-level facade bundling lock-free TLS Metrics, SPSC AsyncLogger,
// W3C traceparent parsing, Prometheus /metrics endpoint, and health endpoints.
// 零侵入挂载于 bh-http：通过 Middleware 与 Inline 路由接入，不启用时核心库零额外开销。
class Observability {
public:
    explicit Observability(ObservabilityConfig cfg = {});
    ~Observability();

    Observability(const Observability&) = delete;
    Observability& operator=(const Observability&) = delete;

    void start();
    void stop() noexcept;

    // Non-blocking middleware: records TLS metrics, latency bucket, and logs slow/5xx requests.
    bh_http::Middleware middleware();

    // Mount Prometheus text endpoint (/metrics) and health probes (/livez, /readyz) as Inline routes.
    void mountMetrics(bh_http::Server& server, std::string_view path = "/metrics");
    void mountHealth(bh_http::Server& server,
                     std::string_view livePath = "/livez",
                     std::string_view readyPath = "/readyz");

    bool log(LogLevel level, std::string_view msg,
             std::uint64_t traceId = 0, std::uint64_t spanId = 0) noexcept {
        return logger_.log(level, msg, traceId, spanId);
    }

    void recordConnOpen() noexcept { metrics_.currentThreadSlot().recordConnOpen(); }
    void recordConnClose() noexcept { metrics_.currentThreadSlot().recordConnClose(); }
    void recordRejected503() noexcept { metrics_.currentThreadSlot().recordRejected503(); }

    void setReady(bool ready) noexcept { ready_.store(ready, std::memory_order_release); }
    bool isReady() const noexcept { return ready_.load(std::memory_order_acquire); }

    MetricsSnapshot snapshot() const;
    std::string renderPrometheus() const;

    MetricsRegistry& metrics() noexcept { return metrics_; }
    AsyncLogger& logger() noexcept { return logger_; }

    // Zero-allocation W3C traceparent parser ("00-<32hex>-<16hex>-<2hex>").
    static TraceContext parseTraceparent(std::string_view header) noexcept;

private:
    ObservabilityConfig config_;
    MetricsRegistry metrics_;
    AsyncLogger logger_;
    std::atomic<bool> ready_{true};
};

}  // namespace bh_obs
