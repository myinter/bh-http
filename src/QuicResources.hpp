#pragma once
#include "bh_http/Server.hpp"
#include "ProtocolMemory.hpp"
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <cstring>

namespace bh_http::detail {

// Admission and IP accounting run on the listener loop. Workers can reserve
// response bytes, release the last stream reference, or sample counters.
struct QuicResources {
    explicit QuicResources(const ServerConfig& cfg) : limit(cfg.maxQuicMemoryBytes) {}

    const size_t limit;
    std::atomic<size_t> active{}, pending{}, bytes{};
    std::atomic<size_t> protocolPoolBytes{}, protocolPoolPeakBytes{};
    std::atomic<uint64_t> accepted{}, completed{}, timedOut{}, randomFailures{};
    std::atomic<uint64_t> connectionRejects{}, pendingRejects{}, ipRejects{}, memoryRejects{}, streamRejects{};
    PooledHashMap<PooledString, size_t, PooledStringHash, PooledStringEqual> byIp{BlockMemPool::global()};

    QuicStats snapshot() const noexcept {
        return {active.load(), pending.load(), bytes.load(), accepted.load(), completed.load(),
                timedOut.load(), randomFailures.load(), connectionRejects.load(), pendingRejects.load(),
                ipRejects.load(), memoryRejects.load(), streamRejects.load(),
                protocolPoolBytes.load(), protocolPoolPeakBytes.load()};
    }

    bool addIp(std::string_view ip, size_t cap) {
        if (!cap) return true;
        auto it = byIp.find(ip);
        if (it != byIp.end()) {
            if (it->second >= cap) {
                ++ipRejects;
                return false;
            }
            ++it->second;
            return true;
        }
        byIp.try_emplace(PooledString(ip, BlockMemPool::global()), size_t{1});
        return true;
    }
    void dropIp(std::string_view ip) {
        auto it = byIp.find(ip);
        if (it != byIp.end() && !--it->second) byIp.erase(it);
    }
    bool admit(const ServerConfig& cfg, std::string_view ip) {
        if (active >= cfg.maxQuicConnections) {
            ++connectionRejects;
            return false;
        }
        if (pending >= cfg.maxPendingQuicHandshakes) {
            ++pendingRejects;
            return false;
        }
        if (!addIp(ip, cfg.maxQuicConnectionsPerIp)) return false;
        ++active;
        ++pending;
        ++accepted;
        return true;
    }
    bool migrate(const ServerConfig& cfg, PooledString& from, std::string_view to) {
        if (from.view() == to) return true;
        PooledString next(to, BlockMemPool::global());
        if (!addIp(next.view(), cfg.maxQuicConnectionsPerIp)) return false;
        dropIp(from.view());
        from = std::move(next);
        return true;
    }
    void established() {
        --pending;
        ++completed;
    }
    void retire(std::string_view ip, bool handshaking) {
        if (handshaking) --pending;
        --active;
        dropIp(ip);
    }

    bool reserve(size_t n, bool countReject = true) noexcept {
        auto used = bytes.load(std::memory_order_relaxed);
        do {
            if (n > limit - used) {
                if (countReject) ++memoryRejects;
                return false;
            }
        } while (!bytes.compare_exchange_weak(used, used + n, std::memory_order_relaxed));
        return true;
    }
    void release(size_t n) noexcept { bytes.fetch_sub(n, std::memory_order_relaxed); }

    void addPoolBytes(size_t n) noexcept {
        const auto now = protocolPoolBytes.fetch_add(n, std::memory_order_relaxed) + n;
        auto peak = protocolPoolPeakBytes.load(std::memory_order_relaxed);
        while (now > peak && !protocolPoolPeakBytes.compare_exchange_weak(peak, now, std::memory_order_relaxed)) {}
    }

    // Both protocol libraries accept the same allocator ABI. Charge the
    // prefix too and preserve max_align_t alignment for their allocations.
    struct alignas(std::max_align_t) Prefix { size_t size; };
    static void* allocate(size_t n, void* ctx) noexcept {
        auto& r = *static_cast<QuicResources*>(ctx);
        if (n > SIZE_MAX - sizeof(Prefix) || !r.reserve(n + sizeof(Prefix))) return nullptr;
        auto* p = static_cast<Prefix*>(protocolAllocate(n + sizeof(Prefix), nullptr));
        if (!p) {
            r.release(n + sizeof(Prefix));
            return nullptr;
        }
        p->size = n;
        r.addPoolBytes(protocolCapacity(p));
        return p + 1;
    }
    static void freeBlock(void* ptr, void* ctx) noexcept {
        if (!ptr) return;
        auto* p = static_cast<Prefix*>(ptr) - 1;
        const auto n = p->size;
        auto& r = *static_cast<QuicResources*>(ctx);
        r.protocolPoolBytes.fetch_sub(protocolCapacity(p), std::memory_order_relaxed);
        protocolFree(p, nullptr);
        r.release(n + sizeof(Prefix));
    }
    static void* zeroed(size_t count, size_t n, void* ctx) noexcept {
        if (n && count > SIZE_MAX / n) return nullptr;
        auto* p = allocate(count * n, ctx);
        if (p) std::memset(p, 0, count * n);
        return p;
    }
    static void* resize(void* ptr, size_t n, void* ctx) noexcept {
        if (!ptr) return allocate(n, ctx);
        if (!n) {
            freeBlock(ptr, ctx);
            return nullptr;
        }
        auto& r = *static_cast<QuicResources*>(ctx);
        auto* p = static_cast<Prefix*>(ptr) - 1;
        const auto old = p->size;
        const auto oldCapacity = protocolCapacity(p);
        if (n > SIZE_MAX - sizeof(Prefix) || (n > old && !r.reserve(n - old))) return nullptr;
        auto* next = static_cast<Prefix*>(protocolResize(p, n + sizeof(Prefix), nullptr));
        if (!next) {
            if (n > old) r.release(n - old);
            return nullptr;
        }
        if (n < old) r.release(old - n);
        const auto newCapacity = protocolCapacity(next);
        if (newCapacity > oldCapacity) r.addPoolBytes(newCapacity - oldCapacity);
        else if (newCapacity < oldCapacity)
            r.protocolPoolBytes.fetch_sub(oldCapacity - newCapacity, std::memory_order_relaxed);
        next->size = n;
        return next + 1;
    }
};
} // namespace bh_http::detail
