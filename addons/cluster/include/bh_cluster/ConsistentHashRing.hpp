#pragma once

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace bh_cluster {

// Deterministic cross-platform 64-bit hash (FNV-1a + SplitMix64 finalizer).
// 跨平台确定性 64 位哈希（禁用 std::hash，避免不同编译器/平台路由分叉）。
inline std::uint64_t stableHash64(std::string_view data) noexcept {
    std::uint64_t h = 14695981039346656037ULL;
    for (unsigned char c : data) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    // SplitMix64 avalanche finalizer
    h = (h ^ (h >> 30)) * 0xbf58476d1ce4e5b9ULL;
    h = (h ^ (h >> 27)) * 0x94d049bb133111ebULL;
    return h ^ (h >> 31);
}

// Copy-On-Write Consistent Hash Ring:
// - Reads (locate / locateN) are completely lock-free.
// - Mutations (addNode / removeNode) rebuild an immutable sorted vector snapshot.
class ConsistentHashRing {
public:
    explicit ConsistentHashRing(std::uint32_t defaultVnodes = 160)
        : defaultVnodes_(std::max<std::uint32_t>(1, defaultVnodes)) {}

    void addNode(std::string_view nodeId, std::uint32_t weight = 1) {
        if (nodeId.empty() || weight == 0) return;
        SmartLock::Guard lock(writeMu_);
        const PooledString lookup(nodeId, BlockMemPool::threadLocal());
        if (auto it = nodes_.find(lookup); it != nodes_.end()) {
            it->second = weight;
        } else {
            nodes_.try_emplace(PooledString(nodeId, BlockMemPool::global()), weight);
        }
        rebuildLocked();
    }

    void removeNode(std::string_view nodeId) {
        SmartLock::Guard lock(writeMu_);
        const PooledString lookup(nodeId, BlockMemPool::threadLocal());
        if (nodes_.erase(lookup) > 0) {
            rebuildLocked();
        }
    }

    void clear() {
        SmartLock::Guard lock(writeMu_);
        nodes_.clear();
        rebuildLocked();
    }

    std::size_t nodeCount() const noexcept {
        SmartLock::Guard lock(writeMu_);
        return nodes_.size();
    }

    std::optional<std::string> locate(std::string_view key) const {
        auto snap = std::atomic_load_explicit(&snapshot_, std::memory_order_acquire);
        if (!snap || snap->empty()) return std::nullopt;
        const std::uint64_t h = stableHash64(key);
        auto it = std::lower_bound(
            snap->begin(), snap->end(), h,
            [](const VNode& v, std::uint64_t target) { return v.hash < target; });
        if (it == snap->end()) it = snap->begin();
        return it->nodeId;
    }

    std::vector<std::string> locateN(std::string_view key, std::size_t count) const {
        std::vector<std::string> result;
        if (count == 0) return result;
        auto snap = std::atomic_load_explicit(&snapshot_, std::memory_order_acquire);
        if (!snap || snap->empty()) return result;

        const std::uint64_t h = stableHash64(key);
        auto start = std::lower_bound(
            snap->begin(), snap->end(), h,
            [](const VNode& v, std::uint64_t target) { return v.hash < target; });
        if (start == snap->end()) start = snap->begin();

        const std::size_t startIdx = static_cast<std::size_t>(start - snap->begin());
        const std::size_t n = snap->size();
        result.reserve(count);
        for (std::size_t i = 0; i < n && result.size() < count; ++i) {
            const auto& candidate = (*snap)[(startIdx + i) % n].nodeId;
            if (std::find(result.begin(), result.end(), candidate) == result.end()) {
                result.push_back(candidate);
            }
        }
        return result;
    }

private:
    struct VNode {
        std::uint64_t hash = 0;
        std::string nodeId;
    };

    void rebuildLocked() {
        auto next = std::make_shared<std::vector<VNode>>();
        std::size_t total = 0;
        for (const auto& [_, w] : nodes_) total += static_cast<std::size_t>(defaultVnodes_) * w;
        next->reserve(total);
        for (const auto& [id, w] : nodes_) {
            const std::uint32_t vnodes = defaultVnodes_ * w;
            const std::string_view idView = id.view();
            for (std::uint32_t i = 0; i < vnodes; ++i) {
                std::string label;
                label.reserve(idView.size() + 16);
                label.append(idView).push_back('#');
                label.append(std::to_string(i));
                next->push_back(VNode{stableHash64(label), std::string(idView)});
            }
        }
        std::sort(next->begin(), next->end(),
                  [](const VNode& a, const VNode& b) { return a.hash < b.hash; });
        std::atomic_store_explicit(&snapshot_, std::shared_ptr<const std::vector<VNode>>(std::move(next)),
                                   std::memory_order_release);
    }

    const std::uint32_t defaultVnodes_;
    mutable SmartLock writeMu_;
    PooledHashMap<PooledString, std::uint32_t, std::hash<std::string_view>> nodes_{
        BlockMemPool::global()};
    std::shared_ptr<const std::vector<VNode>> snapshot_;
};

}  // namespace bh_cluster
