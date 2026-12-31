#include "bh_obs/Observability.hpp"

#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include <chrono>
#include <cstdio>
#include <fstream>
#include <functional>
#include <iostream>

namespace bh_obs {

namespace {

int hexDigit(char c) noexcept {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

bool parseHexU64(std::string_view sv, std::uint64_t& out) noexcept {
    std::uint64_t val = 0;
    for (char c : sv) {
        const int d = hexDigit(c);
        if (d < 0) return false;
        val = (val << 4) | static_cast<std::uint64_t>(d);
    }
    out = val;
    return true;
}

void appendJsonEscaped(std::string& out, std::string_view sv) {
    for (char c : sv) {
        switch (c) {
            case '"': out.append("\\\""); break;
            case '\\': out.append("\\\\"); break;
            case '\b': out.append("\\b"); break;
            case '\f': out.append("\\f"); break;
            case '\n': out.append("\\n"); break;
            case '\r': out.append("\\r"); break;
            case '\t': out.append("\\t"); break;
            default:
                if (static_cast<unsigned char>(c) < 0x20u) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x",
                                  static_cast<unsigned>(static_cast<unsigned char>(c)));
                    out.append(buf);
                } else {
                    out.push_back(c);
                }
                break;
        }
    }
}

void appendLine(std::string& out, std::string_view line) {
    out.append(line);
    out.push_back('\n');
}

}  // namespace

// ---------- MetricsRegistry ----------

std::string MetricsRegistry::formatPrometheus(const MetricsSnapshot& snap) {
    std::string out;
    out.reserve(1536);
    char buf[160];

    appendLine(out, "# TYPE bh_http_requests_total counter");
    std::snprintf(buf, sizeof(buf), "bh_http_requests_total %llu",
                  static_cast<unsigned long long>(snap.requestsTotal));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_http_requests_status_total counter");
    static constexpr const char* kClasses[5] = {"1xx", "2xx", "3xx", "4xx", "5xx"};
    for (std::size_t i = 0; i < 5; ++i) {
        std::snprintf(buf, sizeof(buf), "bh_http_requests_status_total{class=\"%s\"} %llu",
                      kClasses[i], static_cast<unsigned long long>(snap.statusCounts[i]));
        appendLine(out, buf);
    }

    appendLine(out, "# TYPE bh_http_rejected_503_total counter");
    std::snprintf(buf, sizeof(buf), "bh_http_rejected_503_total %llu",
                  static_cast<unsigned long long>(snap.rejected503));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_http_request_bytes_total counter");
    std::snprintf(buf, sizeof(buf), "bh_http_request_bytes_total %llu",
                  static_cast<unsigned long long>(snap.bytesIn));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_http_response_bytes_total counter");
    std::snprintf(buf, sizeof(buf), "bh_http_response_bytes_total %llu",
                  static_cast<unsigned long long>(snap.bytesOut));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_http_connections_active gauge");
    std::snprintf(buf, sizeof(buf), "bh_http_connections_active %llu",
                  static_cast<unsigned long long>(snap.activeConnections()));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_http_request_duration_seconds histogram");
    std::uint64_t cumulative = 0;
    for (std::size_t i = 0; i < kLatencyBucketCount; ++i) {
        cumulative += snap.latencyBuckets[i];
        if (i < kLatencyBucketBoundsUs.size()) {
            const double sec = static_cast<double>(kLatencyBucketBoundsUs[i]) / 1e6;
            std::snprintf(buf, sizeof(buf),
                          "bh_http_request_duration_seconds_bucket{le=\"%.6f\"} %llu",
                          sec, static_cast<unsigned long long>(cumulative));
        } else {
            std::snprintf(buf, sizeof(buf),
                          "bh_http_request_duration_seconds_bucket{le=\"+Inf\"} %llu",
                          static_cast<unsigned long long>(cumulative));
        }
        appendLine(out, buf);
    }
    std::snprintf(buf, sizeof(buf), "bh_http_request_duration_seconds_sum %.9f",
                  static_cast<double>(snap.latencySumNs) / 1e9);
    appendLine(out, buf);
    std::snprintf(buf, sizeof(buf), "bh_http_request_duration_seconds_count %llu",
                  static_cast<unsigned long long>(snap.requestsTotal));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_obs_logs_written_total counter");
    std::snprintf(buf, sizeof(buf), "bh_obs_logs_written_total %llu",
                  static_cast<unsigned long long>(snap.logsWritten));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_obs_logs_dropped_total counter");
    std::snprintf(buf, sizeof(buf), "bh_obs_logs_dropped_total %llu",
                  static_cast<unsigned long long>(snap.logsDropped));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_pool_reserved_bytes gauge");
    std::snprintf(buf, sizeof(buf), "bh_pool_reserved_bytes %llu",
                  static_cast<unsigned long long>(snap.poolReservedBytes));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_pool_live_objects gauge");
    std::snprintf(buf, sizeof(buf), "bh_pool_live_objects %llu",
                  static_cast<unsigned long long>(snap.poolLiveObjects));
    appendLine(out, buf);

    appendLine(out, "# TYPE bh_pool_reclaimed_segments_total counter");
    std::snprintf(buf, sizeof(buf), "bh_pool_reclaimed_segments_total %llu",
                  static_cast<unsigned long long>(snap.poolReclaimedSegments));
    appendLine(out, buf);

    return out;
}

// ---------- AsyncLogger ----------

AsyncLogger::AsyncLogger(Config cfg)
    : config_(std::move(cfg)),
      instanceId_([]() noexcept {
          static std::atomic<std::uint64_t> nextId{1};
          return nextId.fetch_add(1, std::memory_order_relaxed);
      }()),
      minLevel_(static_cast<std::uint8_t>(config_.minLevel)) {}

AsyncLogger::~AsyncLogger() {
    stop();
}

std::uint32_t AsyncLogger::currentThreadHash() noexcept {
    const auto h = std::hash<std::thread::id>{}(std::this_thread::get_id());
    return static_cast<std::uint32_t>(h ^ (h >> 32));
}

AsyncLogger::ThreadRing* AsyncLogger::tryGetThreadRing() noexcept {
    struct LocalRingHandle {
        std::shared_ptr<ThreadRing> ring;
        ~LocalRingHandle() {
            if (ring) ring->retired.store(true, std::memory_order_release);
        }
    };
    try {
        thread_local std::vector<std::pair<std::uint64_t, LocalRingHandle>> bindings;
        for (auto& [ownerId, handle] : bindings) {
            if (ownerId == instanceId_) return handle.ring.get();
        }
        auto ring = make_segmented_shared<ThreadRing>(config_.ringCapacity);
        {
            SmartLock::Guard lock(ringsMu_);
            rings_.push_back(ring);
        }
        ThreadRing* raw = ring.get();
        bindings.emplace_back(instanceId_, LocalRingHandle{std::move(ring)});
        return raw;
    } catch (...) {
        return nullptr;
    }
}

void AsyncLogger::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
        return;
    }
    worker_ = std::thread([this] { workerLoop(); });
}

void AsyncLogger::stop() noexcept {
    if (!running_.exchange(false, std::memory_order_acq_rel)) {
        return;
    }
    if (worker_.joinable()) {
        worker_.join();
    }
    // Final drain loop to flush every record pushed before stop().
    try {
        std::string batch;
        batch.reserve(8192);
        for (int pass = 0; pass < 64; ++pass) {
            const auto before = written_.load(std::memory_order_relaxed);
            drainAll(batch);
            if (written_.load(std::memory_order_relaxed) == before) break;
        }
    } catch (...) {
    }
}

void AsyncLogger::flushNow() {
    std::string batch;
    batch.reserve(8192);
    drainAll(batch);
}

void AsyncLogger::appendJsonRecord(std::string& out, const LogRecord& rec) {
    char header[128];
    const int n = std::snprintf(
        header, sizeof(header),
        "{\"ts\":%llu,\"lvl\":\"%s\",\"tid\":%u,\"trace\":\"%016llx\",\"span\":\"%016llx\",\"msg\":\"",
        static_cast<unsigned long long>(rec.timestampNs),
        logLevelName(static_cast<LogLevel>(rec.level)),
        static_cast<unsigned>(rec.threadHash),
        static_cast<unsigned long long>(rec.traceId),
        static_cast<unsigned long long>(rec.spanId));
    if (n > 0) out.append(header, static_cast<std::size_t>(n));
    appendJsonEscaped(out, std::string_view(rec.msg, rec.msgLen));
    if (rec.truncated) {
        out.append("\",\"trunc\":true}\n");
    } else {
        out.append("\"}\n");
    }
}

void AsyncLogger::drainAll(std::string& batch) {
    std::vector<std::shared_ptr<ThreadRing>> active;
    {
        SmartLock::Guard lock(ringsMu_);
        active = rings_;
    }

    batch.clear();
    std::uint64_t count = 0;
    std::vector<std::shared_ptr<ThreadRing>> finished;
    for (const auto& entry : active) {
        const std::size_t drained = entry->ring.drain(
            [&](const LogRecord& rec) {
                appendJsonRecord(batch, rec);
                ++count;
            },
            1024);
        if (drained == 0 && entry->retired.load(std::memory_order_acquire)) {
            finished.push_back(entry);
        }
    }

    if (!finished.empty()) {
        SmartLock::Guard lock(ringsMu_);
        for (const auto& done : finished) {
            std::erase(rings_, done);
        }
    }

    if (batch.empty()) return;

    {
        SmartLock::Guard lock(sinkMu_);
        if (config_.sink) {
            config_.sink(batch);
        }
        if (config_.writeStdout) {
            std::fwrite(batch.data(), 1, batch.size(), stdout);
            std::fflush(stdout);
        }
        if (!config_.filePath.empty()) {
            std::ofstream file(config_.filePath, std::ios::app | std::ios::binary);
            if (file) {
                file.write(batch.data(), static_cast<std::streamsize>(batch.size()));
            }
        }
    }
    written_.fetch_add(count, std::memory_order_relaxed);
}

void AsyncLogger::workerLoop() {
    std::string batch;
    batch.reserve(16384);
    const auto sleepDur = std::chrono::milliseconds(
        config_.flushIntervalMs == 0 ? 10 : config_.flushIntervalMs);
    while (running_.load(std::memory_order_acquire)) {
        drainAll(batch);
        std::this_thread::sleep_for(sleepDur);
    }
    for (int pass = 0; pass < 64; ++pass) {
        const auto before = written_.load(std::memory_order_relaxed);
        drainAll(batch);
        if (written_.load(std::memory_order_relaxed) == before) break;
    }
}

// ---------- Observability ----------

Observability::Observability(ObservabilityConfig cfg)
    : config_(std::move(cfg)), logger_(config_.log) {}

Observability::~Observability() {
    stop();
}

void Observability::start() {
    logger_.start();
}

void Observability::stop() noexcept {
    logger_.stop();
}

TraceContext Observability::parseTraceparent(std::string_view header) noexcept {
    // Format: "00-<32 hex trace-id>-<16 hex parent-id>-<2 hex flags>"
    if (header.size() < 55 || header[2] != '-' || header[35] != '-' || header[52] != '-') {
        return {};
    }
    if (header[0] != '0' || header[1] != '0') {
        return {};
    }
    TraceContext ctx;
    std::uint64_t traceHi = 0;
    if (!parseHexU64(header.substr(3, 16), traceHi)) return {};
    if (!parseHexU64(header.substr(19, 16), ctx.traceId)) return {};
    if (!parseHexU64(header.substr(36, 16), ctx.spanId)) return {};
    if (traceHi == 0 && ctx.traceId == 0 && ctx.spanId == 0) return {};
    ctx.valid = true;
    return ctx;
}

bh_http::Middleware Observability::middleware() {
    return [this](bh_http::Request& req, bh_http::Next next) -> bh_http::Response {
        const auto t0 = std::chrono::steady_clock::now();
        bh_http::Response res = next(req);
        const auto t1 = std::chrono::steady_clock::now();
        const auto durNs = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
        const int code = static_cast<int>(res.status());
        metrics_.currentThreadSlot().recordRequest(
            code, durNs, req.body().size(), res.body().size());

        const bool is5xx = (code >= 500);
        const bool isSlow = config_.slowRequestThresholdUs > 0 &&
                            (durNs / 1000u) >= config_.slowRequestThresholdUs;
        if ((config_.logServerErrors && is5xx) || isSlow) {
            const auto trace = parseTraceparent(req.header("traceparent"));
            char line[LogRecord::kMaxMsgBytes];
            const auto path = req.path();
            const int len = std::snprintf(
                line, sizeof(line), "%d %.*s (%lluus)",
                code,
                static_cast<int>(std::min<std::size_t>(path.size(), 56)),
                path.data(),
                static_cast<unsigned long long>(durNs / 1000u));
            if (len > 0) {
                logger_.log(is5xx ? LogLevel::Error : LogLevel::Warn,
                            std::string_view(line, static_cast<std::size_t>(len)),
                            trace.traceId, trace.spanId);
            }
        }
        return res;
    };
}

MetricsSnapshot Observability::snapshot() const {
    MetricsSnapshot snap = metrics_.snapshot();
    snap.logsWritten = logger_.writtenCount();
    snap.logsDropped = logger_.droppedCount();
    if (config_.includePoolStats) {
        const auto pool = BlockMemPool::global().stats();
        snap.poolReservedBytes = pool.reservedBytes;
        snap.poolLiveObjects = pool.liveObjects;
        snap.poolReclaimedSegments = pool.reclaimedSegments;
    }
    return snap;
}

std::string Observability::renderPrometheus() const {
    return MetricsRegistry::formatPrometheus(snapshot());
}

void Observability::mountMetrics(bh_http::Server& server, std::string_view path) {
    server.get(path, [this](const bh_http::Request&) {
        return bh_http::Response::text(
            bh_http::Status::Ok, renderPrometheus(), "text/plain; version=0.0.4; charset=utf-8");
    }, bh_http::Dispatch::Inline);
}

void Observability::mountHealth(bh_http::Server& server,
                                std::string_view livePath,
                                std::string_view readyPath) {
    server.get(livePath, [](const bh_http::Request&) {
        return bh_http::Response::text(bh_http::Status::Ok, "ok");
    }, bh_http::Dispatch::Inline);
    server.get(readyPath, [this](const bh_http::Request&) {
        return isReady()
                   ? bh_http::Response::text(bh_http::Status::Ok, "ready")
                   : bh_http::Response::text(bh_http::Status::ServiceUnavailable, "not ready");
    }, bh_http::Dispatch::Inline);
}

}  // namespace bh_obs
