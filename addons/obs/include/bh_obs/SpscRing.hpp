#pragma once

#include <BHCppHPToolKit/HPContainer/PooledArray.hpp>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <type_traits>

namespace bh_obs {

// Wait-free bounded Single-Producer Single-Consumer ring buffer.
// Producer and consumer indices sit on separate cache lines with local cached shadows
// so steady-state push/pop avoid cross-core cache-line bouncing.
// 无锁有界单生产者单消费者（SPSC）环形缓冲区：读写下标 64B 独立缓存行对齐并各带本地影子缓存，
// 避免稳态下的跨核伪共享弹跳。
template <typename T>
class SpscRing {
    static_assert(std::is_trivially_copyable_v<T>, "SpscRing<T> requires trivially copyable T");

public:
    explicit SpscRing(std::size_t requestedCapacity = 2048)
        : capacity_(normalizeCapacity(requestedCapacity)),
          mask_(capacity_ - 1),
          slots_(BlockMemPool::global(), capacity_) {}

    SpscRing(const SpscRing&) = delete;
    SpscRing& operator=(const SpscRing&) = delete;

    std::size_t capacity() const noexcept { return capacity_; }

    // Approximate occupancy (producer-safe; may lag consumer slightly).
    std::size_t approxSizeProducer() const noexcept {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);
        const std::size_t head = head_.load(std::memory_order_acquire);
        return tail - head;
    }

    // Producer-only non-blocking push. Drops immediately when full (or above highWaterRatio).
    bool tryPush(const T& item, std::size_t maxOccupancy = 0) noexcept {
        const std::size_t tail = tail_.load(std::memory_order_relaxed);
        const std::size_t limit = maxOccupancy > 0 && maxOccupancy < capacity_ ? maxOccupancy : capacity_;
        if (tail - headCache_ >= limit) {
            headCache_ = head_.load(std::memory_order_acquire);
            if (tail - headCache_ >= limit) {
                return false;
            }
        }
        slots_[tail & mask_] = item;
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    // Consumer-only batch drain. Publishes head_ once per batch.
    template <typename Fn>
    std::size_t drain(Fn&& fn, std::size_t maxItems = 0) {
        std::size_t head = head_.load(std::memory_order_relaxed);
        std::size_t tail = tailCache_;
        if (head == tail || maxItems == 0 || (tail - head) < maxItems) {
            tail = tail_.load(std::memory_order_acquire);
            tailCache_ = tail;
            if (head == tail) return 0;
        }
        std::size_t available = tail - head;
        if (maxItems > 0 && available > maxItems) available = maxItems;
        for (std::size_t i = 0; i < available; ++i) {
            fn(slots_[(head + i) & mask_]);
        }
        head_.store(head + available, std::memory_order_release);
        return available;
    }

private:
    static std::size_t normalizeCapacity(std::size_t n) noexcept {
        if (n < 2) return 2;
        std::size_t p = 1;
        while (p < n && p <= (std::size_t{1} << 30)) p <<= 1;
        return p;
    }

    const std::size_t capacity_;
    const std::size_t mask_;
    PooledArray<T> slots_;

    alignas(64) std::atomic<std::size_t> tail_{0};
    std::size_t headCache_ = 0;

    alignas(64) std::atomic<std::size_t> head_{0};
    std::size_t tailCache_ = 0;
};

}  // namespace bh_obs
