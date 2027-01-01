#pragma once

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>

namespace bh_cluster {

struct UserLocation {
    std::string gatewayId;
    std::uint64_t connId = 0;
    std::uint64_t sessionVersion = 0;
    std::uint64_t updatedAtMs = 0;
};

struct BindResult {
    bool ok = false;
    std::optional<UserLocation> displaced;  // previous location if kicked/replaced
};

// Pluggable distributed user-route store interface ("shared online user directory").
// 可插拔的分布式用户路由存储抽象（多网关共享的“在线用户通讯录”）：
//
// Why this interface exists / 为什么需要此接口：
//   - Single-process tests / demos use `InMemoryRouteStore` (no Redis required).
//   - Multi-machine production clusters swap in Redis (Lua CAS), etcd (Txn CAS), or SQL
//     so every Gateway shares the same `userId -> (gatewayId, connId, sessionVersion)` mapping.
//   - 单机/测试可直接使用内置的 `InMemoryRouteStore`（零外部依赖）；
//     多机部署时只需替换为 Redis（Lua CAS）、etcd（Txn CAS）或数据库实现，上层代码无需改动。
//
// Recommended Redis schema / 推荐 Redis 数据结构：
//   Key:   `route:<userId>` (Hash) with TTL (e.g. EXPIRE 120s, refreshed on client heartbeat).
//   Field: `gw` (gatewayId), `conn` (connId), `ver` (sessionVersion), `ts` (updatedAtMs).
//   Note:  `bindUser` and `unbindUser` MUST execute atomically (via Redis Lua script / EVALSHA)
//          to prevent stale disconnects from erasing a newly logged-in session or older login
//          attempts from overwriting a newer sessionVersion.
//   注意：Redis 中 `bindUser` 与 `unbindUser` 必须通过 Lua 脚本（EVALSHA）原子执行，
//         否则并发切网/重复登录时会出现“旧连接误删新会话”或“旧版本覆盖新版本”竞态。
//         完整 RedisRouteStore C++ 参考实现与 Lua 脚本见 addons/cluster/README.md 第 4.3 节。
class IRouteStore {
public:
    virtual ~IRouteStore() = default;

    // Atomically bind `userId -> loc` iff `loc.sessionVersion >= currently stored version`.
    // When an existing session on a different (gatewayId, connId) is replaced, `BindResult::displaced`
    // returns the previous location so SessionRouter can send `MSG_KICK_USER`.
    // 原子绑定用户位置（仅当 loc.sessionVersion >= 已存版本时覆盖）。
    // 若替换了另一条连接上的旧会话，通过 BindResult::displaced 返回旧位置以触发互踢。
    virtual BindResult bindUser(std::uint64_t userId, const UserLocation& loc) = 0;

    // Atomically delete `userId` iff the stored `connId` equals the argument.
    // Prevents delayed disconnects from an old Gateway from removing a newer session.
    // 原子解绑用户（仅当已存 connId 与参数一致时才删除），防止旧连接延迟断开误删新会话。
    virtual bool unbindUser(std::uint64_t userId, std::uint64_t connId) = 0;

    // Look up the current online location of `userId` (std::nullopt if offline / expired).
    // 查询用户当前在线位置（离线或过期返回 std::nullopt）。
    virtual std::optional<UserLocation> findUser(std::uint64_t userId) = 0;
};

// 64-shard in-memory IRouteStore for unit tests and single-process multi-node demos.
// 内置 64 分片内存版 IRouteStore，用于单元测试和单进程多端口演示（无需启动 Redis 实例）。
class InMemoryRouteStore final : public IRouteStore {
public:
    BindResult bindUser(std::uint64_t userId, const UserLocation& loc) override;
    bool unbindUser(std::uint64_t userId, std::uint64_t connId) override;
    std::optional<UserLocation> findUser(std::uint64_t userId) override;

private:
    static constexpr std::size_t kShards = 64;
    struct alignas(64) Shard {
        SmartLock mu{true, 20};
        PooledHashMap<std::uint64_t, UserLocation> users{BlockMemPool::global()};
    };
    std::array<Shard, kShards> shards_{};
};

}  // namespace bh_cluster
