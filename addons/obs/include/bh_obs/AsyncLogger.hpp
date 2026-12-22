#pragma once

#include "SpscRing.hpp"

#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace bh_obs {

enum class LogLevel : std::uint8_t {
    Debug = 0,
    Info = 1,
    Warn = 2,
    Error = 3
};

inline const char* logLevelName(LogLevel lvl) noexcept {
    switch (lvl) {
        case LogLevel::Debug: return "DEBUG";
        case LogLevel::Info: return "INFO";
        case LogLevel::Warn: return "WARN";
        case LogLevel::Error: return "ERROR";
    }
    return "INFO";
}

// Fixed 128-byte binary log entry pushed into per-thread SPSC rings.
// Zero heap allocation and zero JSON formatting on producer hot paths.
// 固定 128 字节二进制日志记录：热路径零堆分配、零 JSON 格式化，全部推迟至后台线程处理。
struct LogRecord {
    static constexpr std::size_t kMaxMsgBytes = 92;

    std::uint64_t timestampNs = 0;
    std::uint64_t traceId = 0;
    std::uint64_t spanId = 0;
    std::uint32_t threadHash = 0;
    std::uint16_t msgLen = 0;
    std::uint8_t level = static_cast<std::uint8_t>(LogLevel::Info);
    std::uint8_t truncated = 0;
    char msg[kMaxMsgBytes]{};
};
static_assert(sizeof(LogRecord) == 128, "LogRecord must stay 128 bytes");

using LogSink = std::function<void(std::string_view batch)>;

struct AsyncLoggerConfig {
    std::size_t ringCapacity = 2048;        // records per thread (2048 * 128B = 256 KiB)
    std::uint32_t flushIntervalMs = 10;     // background drain interval
    LogLevel minLevel = LogLevel::Info;
    std::string filePath;                   // optional file output (append mode)
    LogSink sink;                           // optional custom output sink
    bool writeStdout = false;
};

// Lock-free per-thread SPSC log collector drained by a single dedicated background thread.
// 每线程独立 SPSC 无锁缓冲 + 单后台线程批量落盘，业务线程永不阻塞、永不加锁。
class AsyncLogger {
public:
    using Config = AsyncLoggerConfig;

    explicit AsyncLogger(Config cfg = {});
    ~AsyncLogger();

    AsyncLogger(const AsyncLogger&) = delete;
    AsyncLogger& operator=(const AsyncLogger&) = delete;

    void start();
    void stop() noexcept;

    // Non-blocking hot-path log submission.
    // Returns false if filtered by level or dropped due to backpressure.
    bool log(LogLevel level, std::string_view message,
             std::uint64_t traceId = 0, std::uint64_t spanId = 0) noexcept {
        if (static_cast<std::uint8_t>(level) < minLevel_.load(std::memory_order_relaxed)) {
            return false;
        }
        auto* ring = tryGetThreadRing();
        if (!ring) {
            dropped_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        LogRecord rec;
        rec.timestampNs = nowUnixNs();
        rec.traceId = traceId;
        rec.spanId = spanId;
        rec.threadHash = currentThreadHash();
        rec.level = static_cast<std::uint8_t>(level);
        if (message.size() > LogRecord::kMaxMsgBytes) {
            rec.msgLen = static_cast<std::uint16_t>(LogRecord::kMaxMsgBytes);
            rec.truncated = 1;
        } else {
            rec.msgLen = static_cast<std::uint16_t>(message.size());
        }
        if (rec.msgLen > 0) {
            std::memcpy(rec.msg, message.data(), rec.msgLen);
        }

        // Reserve top 25% of ring headroom for Warn/Error under log storms.
        const std::size_t maxOcc =
            (level == LogLevel::Debug || level == LogLevel::Info)
                ? (ring->ring.capacity() * 3u / 4u)
                : ring->ring.capacity();
        if (!ring->ring.tryPush(rec, maxOcc)) {
            dropped_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }
        return true;
    }

    // Force drain on current thread (used in tests or graceful shutdown).
    void flushNow();

    std::uint64_t writtenCount() const noexcept { return written_.load(std::memory_order_relaxed); }
    std::uint64_t droppedCount() const noexcept { return dropped_.load(std::memory_order_relaxed); }

    static void appendJsonRecord(std::string& out, const LogRecord& rec);

private:
    struct ThreadRing {
        explicit ThreadRing(std::size_t cap) : ring(cap) {}
        SpscRing<LogRecord> ring;
        std::atomic<bool> retired{false};
    };

    ThreadRing* tryGetThreadRing() noexcept;
    void workerLoop();
    void drainAll(std::string& batch);

    static std::uint64_t nowUnixNs() noexcept {
        return static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count());
    }
    static std::uint32_t currentThreadHash() noexcept;

    Config config_;
    std::uint64_t instanceId_ = 0;
    std::atomic<std::uint8_t> minLevel_{static_cast<std::uint8_t>(LogLevel::Info)};
    std::atomic<bool> running_{false};
    std::atomic<std::uint64_t> written_{0};
    std::atomic<std::uint64_t> dropped_{0};
    SmartLock ringsMu_;
    std::vector<std::shared_ptr<ThreadRing>> rings_;
    SmartLock sinkMu_;
    std::thread worker_;
};

}  // namespace bh_obs
