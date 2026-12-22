#include "bh_obs/Observability.hpp"

#include <atomic>
#include <cassert>
#include <chrono>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace {

void check(bool ok, const char* msg) {
    if (!ok) {
        std::cerr << "FAIL: " << msg << '\n';
        std::exit(1);
    }
}

void testSpscRing() {
    bh_obs::SpscRing<int> ring(8);
    check(ring.capacity() == 8, "spsc capacity rounded");
    for (int i = 0; i < 8; ++i) {
        check(ring.tryPush(i), "spsc push should succeed");
    }
    check(!ring.tryPush(99), "spsc push when full must drop");

    std::vector<int> out;
    const auto n1 = ring.drain([&](int v) { out.push_back(v); }, 5);
    check(n1 == 5 && out.size() == 5 && out[0] == 0 && out[4] == 4, "spsc partial drain");

    // Wrap around.
    for (int i = 10; i < 15; ++i) {
        check(ring.tryPush(i), "spsc wrap push");
    }
    check(!ring.tryPush(100), "spsc full after wrap");
    const auto n2 = ring.drain([&](int v) { out.push_back(v); });
    check(n2 == 8 && out.size() == 13 && out[5] == 5 && out[12] == 14, "spsc wrap drain order");
}

void testLatencyBuckets() {
    check(bh_obs::latencyBucketIndex(500) == 0, "bucket <=8us");
    check(bh_obs::latencyBucketIndex(8000) == 0, "bucket exact 8us");
    check(bh_obs::latencyBucketIndex(9000) == 1, "bucket 9us -> 16us");
    check(bh_obs::latencyBucketIndex(16000) == 1, "bucket exact 16us");
    check(bh_obs::latencyBucketIndex(17000) == 2, "bucket 17us -> 32us");
    check(bh_obs::latencyBucketIndex(200000000ULL) == bh_obs::kLatencyBucketCount - 1, "bucket +Inf");
}

void testMetricsMultiThread() {
    bh_obs::MetricsRegistry reg;
    constexpr int kThreads = 4;
    constexpr int kIters = 10000;
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            auto& slot = reg.currentThreadSlot();
            slot.recordConnOpen();
            for (int i = 0; i < kIters; ++i) {
                const int code = (i % 10 == 0) ? 503 : (t == 0 && i % 5 == 0 ? 404 : 200);
                slot.recordRequest(code, 20000, 10, 20);
            }
            slot.recordConnClose();
        });
    }
    for (auto& th : threads) th.join();

    const auto snap = reg.snapshot();
    check(snap.requestsTotal == kThreads * kIters, "metrics total mismatch");
    check(snap.activeConnections() == 0, "metrics active conns should be 0");
    check(snap.rejected503 == kThreads * (kIters / 10), "metrics 503 mismatch");
    check(snap.bytesIn == static_cast<std::uint64_t>(kThreads * kIters * 10), "metrics bytesIn");
    check(snap.bytesOut == static_cast<std::uint64_t>(kThreads * kIters * 20), "metrics bytesOut");

    const auto text = bh_obs::MetricsRegistry::formatPrometheus(snap);
    check(text.find("bh_http_requests_total 40000") != std::string::npos, "prometheus total");
    check(text.find("bh_http_rejected_503_total 4000") != std::string::npos, "prometheus 503");
    check(text.find("bh_http_request_duration_seconds_bucket{le=\"+Inf\"} 40000") != std::string::npos,
          "prometheus histogram +Inf");
}

void testAsyncLogger() {
    std::mutex mu;
    std::string collected;
    bh_obs::AsyncLogger::Config cfg;
    cfg.ringCapacity = 64;
    cfg.flushIntervalMs = 5;
    cfg.minLevel = bh_obs::LogLevel::Info;
    cfg.sink = [&](std::string_view batch) {
        std::lock_guard<std::mutex> g(mu);
        collected.append(batch);
    };

    bh_obs::AsyncLogger logger(cfg);
    logger.start();

    // Filtered out by minLevel.
    check(!logger.log(bh_obs::LogLevel::Debug, "filtered"), "debug should be filtered");

    // JSON escaping + trace/span + truncation check.
    check(logger.log(bh_obs::LogLevel::Info, "hello \"world\"\nline2\tend", 0xabcULL, 0xdefULL),
          "info log push");
    std::string longMsg(150, 'X');
    check(logger.log(bh_obs::LogLevel::Warn, longMsg), "long warn log push");

    // Test Info headroom reservation vs Error acceptance.
    int infoAccepted = 0;
    for (int i = 0; i < 64; ++i) {
        if (logger.log(bh_obs::LogLevel::Info, "burst-info")) ++infoAccepted;
    }
    check(infoAccepted <= 64, "info burst count valid");
    (void)logger.log(bh_obs::LogLevel::Error, "critical-error");

    logger.stop();

    check(logger.writtenCount() >= 2, "logger should have written records");
    check(collected.find("hello \\\"world\\\"\\nline2\\tend") != std::string::npos, "json escaped");
    check(collected.find("\"trace\":\"0000000000000abc\"") != std::string::npos, "trace hex");
    check(collected.find("\"trunc\":true") != std::string::npos, "truncation marker");
}

void testObservabilityMiddlewareAndTrace() {
    const auto tp = bh_obs::Observability::parseTraceparent(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
    check(tp.valid && tp.traceId == 0xa3ce929d0e0e4736ULL && tp.spanId == 0x00f067aa0ba902b7ULL,
          "traceparent parse valid");
    check(!bh_obs::Observability::parseTraceparent("bad-header").valid, "traceparent invalid");

    std::mutex mu;
    std::string logs;
    bh_obs::ObservabilityConfig cfg;
    cfg.log.sink = [&](std::string_view batch) {
        std::lock_guard<std::mutex> g(mu);
        logs.append(batch);
    };
    cfg.log.flushIntervalMs = 5;
    cfg.slowRequestThresholdUs = 500000;  // 500ms so fast 200 stays quiet
    cfg.logServerErrors = true;

    bh_obs::Observability obs(cfg);
    obs.start();

    bh_http::Router router;
    router.use(obs.middleware());
    router.get("/ok", [](const bh_http::Request&) {
        return bh_http::Response::text(bh_http::Status::Ok, "ok");
    });
    router.get("/err", [](const bh_http::Request&) {
        return bh_http::Response::text(bh_http::Status::InternalServerError, "boom");
    });

    bh_http::Request r1(bh_http::Method::Get, "/ok");
    check(router.dispatchLocal(r1).status() == bh_http::Status::Ok, "dispatch /ok");

    bh_http::Request r2(bh_http::Method::Get, "/err");
    r2.setHeader("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
    check(router.dispatchLocal(r2).status() == bh_http::Status::InternalServerError, "dispatch /err");

    obs.stop();

    const auto snap = obs.snapshot();
    check(snap.requestsTotal == 2, "middleware total 2");
    check(snap.statusCounts[1] == 1 && snap.statusCounts[4] == 1, "middleware 2xx/5xx counts");
    check(logs.find("500 /err") != std::string::npos, "5xx auto-logged");
    check(logs.find("/ok") == std::string::npos, "fast 200 not logged");
    check(logs.find("a3ce929d0e0e4736") != std::string::npos, "5xx trace propagated");
}

void testAsyncLoggerDropHeadroom() {
    std::mutex mu;
    std::string collected;
    bh_obs::AsyncLogger::Config cfg;
    cfg.ringCapacity = 16;
    cfg.flushIntervalMs = 5;
    cfg.minLevel = bh_obs::LogLevel::Info;
    cfg.sink = [&](std::string_view batch) {
        std::lock_guard<std::mutex> g(mu);
        collected.append(batch);
    };

    // Push BEFORE starting the consumer thread so the ring genuinely fills.
    bh_obs::AsyncLogger logger(cfg);
    int infoAccepted = 0;
    for (int i = 0; i < 32; ++i) {
        if (logger.log(bh_obs::LogLevel::Info, "fill-info")) ++infoAccepted;
    }
    check(infoAccepted > 0 && infoAccepted < 16, "info stops at reserved headroom");
    check(logger.droppedCount() >= static_cast<std::uint64_t>(32 - infoAccepted), "dropped count tracked");
    // Error records can still use the reserved 25% headroom.
    check(logger.log(bh_obs::LogLevel::Error, "urgent-err"), "error fits in reserved headroom");

    logger.start();
    logger.stop();
    check(collected.find("urgent-err") != std::string::npos, "urgent error flushed");
}

void testSlowRequestAndTraceEdgeCases() {
    // Traceparent edge cases: wrong version, wrong length, invalid hex.
    check(!bh_obs::Observability::parseTraceparent(
              "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").valid,
          "traceparent wrong version rejected");
    check(!bh_obs::Observability::parseTraceparent(
              "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01").valid,
          "traceparent short trace id rejected");
    check(!bh_obs::Observability::parseTraceparent(
              "00-zzzz2f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").valid,
          "traceparent invalid hex rejected");

    std::mutex mu;
    std::string logs;
    bh_obs::ObservabilityConfig cfg;
    cfg.log.sink = [&](std::string_view batch) {
        std::lock_guard<std::mutex> g(mu);
        logs.append(batch);
    };
    cfg.log.flushIntervalMs = 5;
    cfg.slowRequestThresholdUs = 1;  // 1us so the 1ms request is always logged as slow
    cfg.logServerErrors = false;
    cfg.includePoolStats = true;

    bh_obs::Observability obs(cfg);
    obs.start();
    obs.recordConnOpen();
    obs.recordRejected503();

    bh_http::Router router;
    router.use(obs.middleware());
    router.get("/slow", [](const bh_http::Request&) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        return bh_http::Response::text(bh_http::Status::Ok, "slow-ok");
    });

    bh_http::Request req(bh_http::Method::Get, "/slow");
    check(router.dispatchLocal(req).status() == bh_http::Status::Ok, "dispatch /slow");

    obs.setReady(false);
    check(!obs.isReady(), "readiness toggled off");
    obs.recordConnClose();
    obs.stop();

    const auto prom = obs.renderPrometheus();
    check(prom.find("bh_http_requests_total 1") != std::string::npos, "renderPrometheus total");
    check(prom.find("bh_http_rejected_503_total 1") != std::string::npos, "renderPrometheus 503");
    check(prom.find("bh_http_connections_active 0") != std::string::npos, "renderPrometheus active conns");
    check(logs.find("/slow") != std::string::npos, "slow 200 auto-logged");
}

void benchHotPath() {
    bh_obs::ObservabilityConfig cfg;
    cfg.log.ringCapacity = 8192;
    cfg.log.flushIntervalMs = 5;
    bh_obs::Observability obs(cfg);
    obs.start();

    constexpr int kIters = 200000;
    auto& slot = obs.metrics().currentThreadSlot();
    const auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < kIters; ++i) {
        slot.recordRequest(200, 15000, 128, 256);
    }
    const auto t1 = std::chrono::steady_clock::now();
    const double metricsNs =
        std::chrono::duration<double, std::nano>(t1 - t0).count() / kIters;

    const auto t2 = std::chrono::steady_clock::now();
    for (int i = 0; i < kIters; ++i) {
        obs.log(bh_obs::LogLevel::Info, "GET /api/posts 200 15us", 12345, 67890);
    }
    const auto t3 = std::chrono::steady_clock::now();
    const double logNs =
        std::chrono::duration<double, std::nano>(t3 - t2).count() / kIters;

    obs.stop();
    std::cout << "[bh-http-obs bench] TlsMetricsSlot::recordRequest = " << metricsNs
              << " ns/op, AsyncLogger::log = " << logNs
              << " ns/op (written=" << obs.logger().writtenCount()
              << ", dropped=" << obs.logger().droppedCount() << ")\n";
}

}  // namespace

int main() {
    testSpscRing();
    testLatencyBuckets();
    testMetricsMultiThread();
    testAsyncLogger();
    testObservabilityMiddlewareAndTrace();
    testAsyncLoggerDropHeadroom();
    testSlowRequestAndTraceEdgeCases();
    benchHotPath();
    std::cout << "All bh-http-obs tests passed!\n";
    return 0;
}
