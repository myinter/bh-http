#pragma once

#include "ClusterFrame.hpp"

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace bh_cluster {

struct NodeInfo {
    std::string nodeId;
    NodeRole role = NodeRole::Both;
    std::string host;
    std::uint16_t port = 0;
    std::uint64_t lastSeenMs = 0;
    bool healthy = true;
};

// Thread-safe node directory tracking node roles, endpoints, and heartbeat health.
class NodeRegistry {
public:
    using HealthCallback = std::function<void(const NodeInfo& node, bool becameHealthy)>;

    void upsertNode(NodeInfo info);
    void removeNode(std::string_view nodeId);
    std::optional<NodeInfo> findNode(std::string_view nodeId) const;
    void markHeartbeat(std::string_view nodeId, std::uint64_t nowMs = currentEpochMs());
    std::vector<NodeInfo> nodesByRole(NodeRole role, bool healthyOnly = true) const;
    std::vector<NodeInfo> allNodes(bool healthyOnly = false) const;

    // Mark nodes unseen for >= timeoutMs as unhealthy; returns count transitioned.
    std::size_t sweepStale(std::uint64_t timeoutMs, std::uint64_t nowMs = currentEpochMs());

    void onHealthChange(HealthCallback cb);

    static std::uint64_t currentEpochMs() noexcept;

private:
    static bool roleMatches(NodeRole actual, NodeRole wanted) noexcept {
        return actual == NodeRole::Both || wanted == NodeRole::Both || actual == wanted;
    }

    mutable RWSmartLock lock_{true, 20};
    PooledHashMap<PooledString, NodeInfo, std::hash<std::string_view>> nodes_{
        BlockMemPool::global()};
    HealthCallback onHealthChange_;
};

}  // namespace bh_cluster
