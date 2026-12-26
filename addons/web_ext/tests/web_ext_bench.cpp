#include "bh_web_ext/Compression.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

std::string makeJsonPayload(std::size_t targetBytes) {
    static constexpr const char* kWords[] = {
        "http", "server", "coroutine", "compression", "libdeflate", "pipeline", "cache",
        "request", "response", "header", "parser", "router", "worker", "socket", "buffer",
        "timeout", "latency", "throughput", "baseline", "benchmark", "snapshot", "profile",
        "async", "stream", "chunk", "gzip", "deflate", "session", "cookie", "origin",
        "blog", "article", "comment", "category", "summary", "title", "update", "search",
        "storage", "index", "shard", "memory", "pool", "allocator", "thread", "timer",
        "json", "schema", "payload", "client", "proxy", "gateway", "metrics", "trace",
        "queue", "batch", "flush", "window", "frame", "packet", "socket", "signal",
    };
    constexpr std::size_t kWordCount = sizeof(kWords) / sizeof(kWords[0]);
    std::uint32_t rng = 0x12345678u;
    auto nextWord = [&]() -> const char* {
        rng ^= rng << 13;
        rng ^= rng >> 17;
        rng ^= rng << 5;
        return kWords[rng % kWordCount];
    };
    std::string out;
    out.reserve(targetBytes + 512);
    out += "{\"items\":[";
    int i = 0;
    while (out.size() < targetBytes) {
        if (i > 0) out += ',';
        out += "{\"id\":";
        out += std::to_string(i);
        out += ",\"slug\":\"";
        for (int w = 0; w < 4; ++w) {
            if (w) out += '-';
            out += nextWord();
        }
        out += "\",\"title\":\"";
        for (int w = 0; w < 8; ++w) {
            if (w) out += ' ';
            out += nextWord();
        }
        out += "\",\"summary\":\"";
        for (int w = 0; w < 24; ++w) {
            if (w) out += ' ';
            out += nextWord();
        }
        out += "\",\"tags\":[\"";
        out += nextWord();
        out += "\",\"";
        out += nextWord();
        out += "\"],\"views\":";
        out += std::to_string(1000 + (i * 37) % 9000);
        out += "}";
        ++i;
    }
    out += "]}";
    return out;
}

struct CaseResult {
    std::size_t inputBytes = 0;
    std::size_t outputBytes = 0;
    double avgUs = 0.0;
    double bestUs = 0.0;
};

CaseResult runCase(std::size_t payloadBytes, int level, int rounds, int iters, bool& ok) {
    const std::string payload = makeJsonPayload(payloadBytes);
    PooledString warm;
    ok = bh_web_ext::gzipCompressInto(payload, warm, level);

    CaseResult result;
    result.inputBytes = payload.size();
    std::vector<double> samples;
    samples.reserve(static_cast<std::size_t>(rounds));
    for (int r = 0; r < rounds && ok; ++r) {
        const auto t0 = Clock::now();
        std::size_t lastSize = 0;
        for (int i = 0; i < iters; ++i) {
            // 与中间件路径一致：每次压缩后把 PooledString 交给 Response 并析构，
            // 模拟真实的池回收与线程局部状态复用。
            PooledString out;
            if (!bh_web_ext::gzipCompressInto(payload, out, level)) {
                ok = false;
                break;
            }
            lastSize = out.size();
        }
        const auto t1 = Clock::now();
        if (!ok) break;
        result.outputBytes = lastSize;
        samples.push_back(std::chrono::duration<double, std::micro>(t1 - t0).count() / iters);
    }
    if (!ok || samples.empty()) return result;
    double sum = 0.0;
    double best = samples.front();
    for (double s : samples) {
        sum += s;
        if (s < best) best = s;
    }
    result.avgUs = sum / static_cast<double>(samples.size());
    result.bestUs = best;
    return result;
}

}  // namespace

int main(int argc, char** argv) {
    int rounds = 3;
    for (int i = 1; i < argc; ++i) {
        if (std::string_view(argv[i]) == "--rounds" && i + 1 < argc) {
            rounds = std::max(1, std::atoi(argv[++i]));
        }
    }
    if (!bh_web_ext::hasGzipSupport()) {
        std::cout << "web_ext gzipCompressInto: backend=none (skipped)\n";
        return 0;
    }
    const int level = 5;
    std::cout << "web_ext gzipCompressInto (level=" << level
              << ", backend=" << bh_web_ext::gzipBackendName() << ")\n";
    const std::pair<std::size_t, int> cases[] = {
        {16 * 1024, 1000},
        {64 * 1024, 300},
    };
    for (const auto& [targetBytes, iters] : cases) {
        bool ok = true;
        const CaseResult r = runCase(targetBytes, level, rounds, iters, ok);
        if (!ok) {
            std::cerr << "FAIL: gzipCompressInto failed for payload " << targetBytes << '\n';
            return 1;
        }
        const double ratio =
            static_cast<double>(r.outputBytes) / static_cast<double>(r.inputBytes);
        std::cout << std::fixed << std::setprecision(1)
                  << "  payload=" << r.inputBytes << "B output=" << r.outputBytes
                  << "B ratio=" << std::setprecision(4) << ratio
                  << " avg=" << std::setprecision(2) << r.avgUs << "us best=" << r.bestUs
                  << "us (rounds=" << rounds << " iters=" << iters << ")\n";
    }
    return 0;
}
