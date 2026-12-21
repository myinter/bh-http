#pragma once

#include "ClusterRpc.hpp"
#include "RouteStore.hpp"

#include "bh_net/ConnectionHub.hpp"

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace bh_cluster {

struct SessionRouterConfig {
    std::uint64_t cacheTtlMs = 5000;  // L1 uid -> UserLocation cache TTL
};

// Distributed IM/session routing facade tying together:
//   - Local bh_net::ConnectionHub
//   - ClusterRpc (cross-gateway push, room broadcast, duplicate-login kick)
//   - Pluggable IRouteStore + 64-shard L1 TTL cache
class SessionRouter {
public:
    SessionRouter(ClusterRpc& rpc,
                  IRouteStore& store,
                  bh_net::ConnectionHub& localHub,
                  SessionRouterConfig cfg = {});

    // Register built-in system RPC handlers (MSG_USER_PUSH, MSG_ROOM_BROADCAST, MSG_KICK_USER).
    void installHandlers();

    // Bind a user connected to THIS gateway. Automatically sends MSG_KICK_USER
    // if an older session on another connection/gateway is displaced.
    BindResult bindLocalUser(std::uint64_t userId,
                             const bh_net::ChannelPtr& channel,
                             std::uint64_t sessionVersion);

    // Unbind local user (connId-checked in IRouteStore to prevent stale-disconnect races).
    bool unbindLocalUser(std::uint64_t userId, std::uint64_t connId);

    // Deliver to user: local fast path -> L1 cache -> IRouteStore -> remote MSG_USER_PUSH.
    bool sendToUser(std::uint64_t userId,
                    std::shared_ptr<const PooledString> payload,
                    bool binary = true,
                    std::uint64_t traceId = 0);

    // Fan-out room broadcast: local hub directly + single RPC per remote gateway.
    std::size_t broadcastRoom(std::string_view roomId,
                              const std::vector<std::string>& remoteGatewayIds,
                              std::shared_ptr<const PooledString> payload,
                              bool binary = true,
                              std::uint64_t excludeConnId = 0,
                              std::uint64_t traceId = 0);

    void invalidateCache(std::uint64_t userId);

private:
    struct CacheEntry {
        UserLocation loc;
        std::uint64_t expireAtMs = 0;
    };

    static constexpr std::size_t kCacheShards = 64;
    struct alignas(64) CacheShard {
        SmartLock mu;
        PooledHashMap<std::uint64_t, CacheEntry> entries{BlockMemPool::global()};
    };

    std::optional<UserLocation> lookupUser(std::uint64_t userId, bool bypassCache);
    void putCache(std::uint64_t userId, const UserLocation& loc);

    ClusterRpc& rpc_;
    IRouteStore& store_;
    bh_net::ConnectionHub& localHub_;
    SessionRouterConfig config_;
    std::array<CacheShard, kCacheShards> cache_{};
};

}  // namespace bh_cluster
