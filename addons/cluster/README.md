# `bh-net-cluster` 分布式网关与 RPC 组件使用指南

`bh-net-cluster` 是 `bh-http` / `bh_net` 的可选集群扩展组件（默认 `BH_NET_ENABLE_CLUSTER=OFF`），**零侵入核心层、Phase 1 零额外外部依赖**。它直接复用 `bh_net::TcpEndpoint`、`bh_net::LengthFieldCodec`、`bh_net::ClientOpState/ClientAwaitable` 与 `bh_net::ConnectionHub`，用于构建可水平扩展的 **Gateway ↔ Logic** 多节点 IM / 游戏 / 微服务集群。

完整架构图与协议规范见 [DESIGN.md](DESIGN.md)。

---

## 1. 启用、编译与测试

### 1.1 CMake 启用

```bash
cmake -S backend -B build/release-cluster \
  -DCMAKE_BUILD_TYPE=Release \
  -DBH_NET_ENABLE_CLUSTER=ON
cmake --build build/release-cluster --target cluster-test -j 4
```

在你的应用 `CMakeLists.txt` 中链接（已 `PUBLIC` 传递依赖 `bh::http`）：

```cmake
target_link_libraries(my-node PRIVATE bh::net-cluster)
```

### 1.2 运行单元测试

```bash
./build/release-cluster/framework/bh_http/addons/cluster/cluster-test
```

> 说明：`cluster-test` 会启动本机回环多端口 `Gateway-1` / `Gateway-2` / `Logic-1` 节点，若运行环境限制回环 socket 需在允许本地网络的环境执行。

---

## 2. 组件总览

| 头文件 | 核心类 | 职责 |
| --- | --- | --- |
| `bh_cluster/ClusterFrame.hpp` | `RpcHeader` / `RpcMessage` / `encodeClusterFrame` / `decodeClusterFrame` | 24B 大端固定头二进制帧编解码 + 内建系统载荷（`NODE_HELLO`/`USER_PUSH`/`ROOM_BROADCAST`/`KICK_USER`） |
| `bh_cluster/ConsistentHashRing.hpp` | `ConsistentHashRing` / `stableHash64` | **COW 无锁读**一致性哈希环，固定 **FNV-1a + SplitMix64**（跨平台一致），默认 160 虚拟节点 |
| `bh_cluster/NodeRegistry.hpp` | `NodeRegistry` / `NodeInfo` | `RWSmartLock` 保护的节点角色、地址、心跳与失联回调管理 |
| `bh_cluster/RouteStore.hpp` | `IRouteStore` / `InMemoryRouteStore` | 分布式会话路由抽象（`sessionVersion` CAS 绑定、`connId` 校验解绑）；内置 64 分片内存实现 |
| `bh_cluster/ClusterRpc.hpp` | `ClusterRpc` | 协程原生多路复用长连接 RPC（`co_await call` / `notify` / 单次编码 `broadcastNodes` / 超时 / 断线 fail-fast） |
| `bh_cluster/SessionRouter.hpp` | `SessionRouter` | 绑定 `ClusterRpc` + `IRouteStore` + `ConnectionHub`：L1 TTL 缓存、跨网关推送、房间广播与重复登录互踢 |

---

## 3. 快速上手：`Gateway ↔ Logic` 完整示例

### 3.1 Logic 节点（注册业务 RPC 处理器）

```cpp
#include "bh_cluster/ClusterRpc.hpp"
#include "bh_cluster/NodeRegistry.hpp"
#include <trantor/net/EventLoopThread.h>

constexpr std::uint16_t kMsgChatSend = 0x0101;  // 业务 msgType 从 0x0100 起

trantor::EventLoopThread ioThread;
ioThread.run();

bh_cluster::NodeRegistry registry;
bh_cluster::ClusterRpcConfig cfg;
cfg.nodeId = "logic-1";
cfg.role = bh_cluster::NodeRole::Logic;
cfg.listenHost = "127.0.0.1";
cfg.listenPort = 9101;

bh_cluster::ClusterRpc logicRpc(ioThread.getLoop(), cfg, registry);
logicRpc.onRequest(kMsgChatSend, [](const std::string& fromNode,
                                    const bh_cluster::RpcHeader& hdr,
                                    std::string_view payload,
                                    bh_cluster::ClusterRpc::ReplyFn reply) {
    // 可直接回包，也可把 reply 投递到 Worker 线程查库完成后异步回包
    reply(true, "ack from logic-1 to " + fromNode + ": " + std::string(payload));
});
logicRpc.start();
```

### 3.2 Gateway 节点（挂载 `SessionRouter` + 协程调用 Logic）

```cpp
#include "bh_cluster/ConsistentHashRing.hpp"
#include "bh_cluster/RouteStore.hpp"
#include "bh_cluster/SessionRouter.hpp"
#include "bh_net/Runtime.hpp"

// 1. 节点目录与一致性哈希环（可通过种子配置或服务发现填充）
registry.upsertNode({"logic-1", bh_cluster::NodeRole::Logic, "127.0.0.1", 9101, 0, true});
registry.upsertNode({"gw-2", bh_cluster::NodeRole::Gateway, "127.0.0.1", 9002, 0, true});

bh_cluster::ConsistentHashRing logicRing(160);
logicRing.addNode("logic-1");

// 节点失联自动摘出哈希环
registry.onHealthChange([&](const bh_cluster::NodeInfo& node, bool healthy) {
    if (node.role == bh_cluster::NodeRole::Logic || node.role == bh_cluster::NodeRole::Both) {
        if (healthy) logicRing.addNode(node.nodeId);
        else logicRing.removeNode(node.nodeId);
    }
});

// 2. 启动本网关 RPC 与 SessionRouter
bh_net::ConnectionHub localHub;
bh_cluster::InMemoryRouteStore routeStore;  // 生产环境替换为 Redis / etcd 实现

bh_cluster::ClusterRpcConfig gwCfg;
gwCfg.nodeId = "gw-1";
gwCfg.role = bh_cluster::NodeRole::Gateway;
gwCfg.listenHost = "127.0.0.1";
gwCfg.listenPort = 9001;

bh_cluster::ClusterRpc gwRpc(ioThread.getLoop(), gwCfg, registry);
bh_cluster::SessionRouter sessionRouter(gwRpc, routeStore, localHub);
sessionRouter.installHandlers();  // 自动注册 USER_PUSH / ROOM_BROADCAST / KICK_USER
gwRpc.start();

// 3. 客户端登录绑定（若在其他网关已有旧连接，自动发 KICK_USER 互踢）
// auto bindRes = sessionRouter.bindLocalUser(userId, channel, sessionVersion);

// 4. 在 CoroutinePool 协程内异步调用 Logic（不阻塞线程）
bh_net::CoroutinePool pool(4, 1024, false);
pool.dispatch([&]() -> bh_net::Task {
    auto target = logicRing.locate("room:lobby");
    if (!target) co_return;
    auto res = co_await gwRpc.call(*target, kMsgChatSend, "hi", /*traceId=*/0x1234,
                                   std::chrono::milliseconds(1500));
    if (res) {
        auto payload = bh_net::ConnectionHub::makeSharedPayload(res.value.payload.view());
        // 本地快路径 + 远端网关单次 RPC 扇出
        sessionRouter.broadcastRoom("lobby", {"gw-2"}, payload, /*binary=*/true);
    }
}());

// 5. 单用户跨网关推送（本地命中直接走 localHub，否则查 L1 缓存 / IRouteStore）
auto dm = bh_net::ConnectionHub::makeSharedPayload("direct message");
sessionRouter.sendToUser(1001, dm, /*binary=*/true, /*traceId=*/0x1234);

// 6. 断线解绑（校验 connId，避免旧连接延迟断开误删新登录路由）
// sessionRouter.unbindLocalUser(userId, connId);
```

---

## 4. 关键用法与接口细节

### 4.1 协议号与 `traceId` 透传
- `0x0001 ~ 0x00FF` 为框架保留系统 `msgType`，业务消息请从 **`0x0100`** 开始定义。
- `call` / `notify` / `broadcastNodes` / `sendToUser` / `broadcastRoom` 均支持传入 `uint64_t traceId`，可直接透传 `bh-http-obs` 的 W3C `traceId` 串联跨节点日志。

### 4.2 三种 RPC 语义
- `co_await rpc.call(nodeId, msgType, payload, traceId, timeout)`：多路复用 Request/Response，超时返回 `ClientError::Timeout`，断连返回 `ClientError::ConnectionClosed`，超上限返回 `ClientError::Overloaded`。
- `rpc.notify(nodeId, msgType, payload, traceId)`：单向通知，不登记 `PendingCall`。
- `rpc.broadcastNodes(nodeIds, msgType, payload, traceId)`：只编码一次，多网关之间**零拷贝共享**同一份 `PooledString` 发送。

### 4.3 生产环境接入 Redis `IRouteStore`（完整参考实现）

`bh-net-cluster` 默认不强绑定任何 Redis 客户端库（保持 Phase 1 零额外依赖）。在多机生产环境中，只需继承 `bh_cluster::IRouteStore` 实现 3 个方法，然后把 `InMemoryRouteStore` 替换成 `RedisRouteStore` 即可（**`SessionRouter` / `ClusterRpc` / 业务代码一行不用改**）。

#### ① 推荐 Redis 数据结构
- **Key**：`route:<userId>`（Hash）
- **Fields**：`gw`（`gatewayId`）、`conn`（`connId`）、`ver`（`sessionVersion`）、`ts`（`updatedAtMs`）
- **TTL**：每次 `bindUser`（以及客户端心跳续期）建议设置 `EXPIRE 120` 秒，防止某台网关突然断电/崩溃后留下永久“幽灵在线”记录。

#### ② 两个必须原子的 Lua 脚本（CAS）
为什么要使用 Lua 脚本？把「**读 → 判断 → 写/删**」包进 Redis 单线程原子执行，彻底消除并发下的两个竞态 Bug：
1. `unbindUser` 误删刚在另一台网关重连上线的新会话；
2. `bindUser` 旧版本并发覆盖新版本或漏返回旧位置导致未互踢。

```lua
-- bindUser: KEYS[1]=route:<uid>, ARGV={gw, connId, ver, ts, ttlSec}
local curVer = redis.call('HGET', KEYS[1], 'ver')
if curVer and tonumber(ARGV[3]) < tonumber(curVer) then
  return {0}  -- 拒绝旧版本登录
end
local old = redis.call('HMGET', KEYS[1], 'gw', 'conn', 'ver', 'ts')
redis.call('HSET', KEYS[1], 'gw', ARGV[1], 'conn', ARGV[2], 'ver', ARGV[3], 'ts', ARGV[4])
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[5]))
return {1, old[1] or '', old[2] or '', old[3] or '', old[4] or ''}
```

```lua
-- unbindUser: KEYS[1]=route:<uid>, ARGV={connId}
if redis.call('HGET', KEYS[1], 'conn') == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
```

#### ③ C++ `RedisRouteStore` 参考实现（以 `hiredis` / `redis-plus-plus` 为例）

```cpp
#include "bh_cluster/RouteStore.hpp"
#include <sw/redis++/redis++.h>  // 或替换为你项目使用的 hiredis / 内部 Redis 连接池

class RedisRouteStore final : public bh_cluster::IRouteStore {
public:
    explicit RedisRouteStore(sw::redis::Redis& redis, int ttlSeconds = 120)
        : redis_(redis), ttlSeconds_(ttlSeconds) {
        // 启动时预加载 Lua 脚本，后续全部走 EVALSHA 省带宽
        bindSha_ = redis_.script_load(kBindLua);
        unbindSha_ = redis_.script_load(kUnbindLua);
    }

    bh_cluster::BindResult bindUser(std::uint64_t userId,
                                    const bh_cluster::UserLocation& loc) override {
        bh_cluster::BindResult res;
        const std::string key = "route:" + std::to_string(userId);
        const std::vector<std::string> keys{key};
        const std::vector<std::string> args{
            loc.gatewayId,
            std::to_string(loc.connId),
            std::to_string(loc.sessionVersion),
            std::to_string(loc.updatedAtMs),
            std::to_string(ttlSeconds_)
        };

        auto reply = evalShaWithReload(bindSha_, kBindLua, keys, args);
        if (reply.empty()) return res;
        res.ok = (reply[0] == "1");
        if (res.ok && reply.size() >= 5 && !reply[1].empty()) {
            const auto oldConn = std::stoull(reply[2]);
            if (reply[1] != loc.gatewayId || oldConn != loc.connId) {
                bh_cluster::UserLocation old;
                old.gatewayId = reply[1];
                old.connId = oldConn;
                old.sessionVersion = std::stoull(reply[3]);
                old.updatedAtMs = std::stoull(reply[4]);
                res.displaced = std::move(old);
            }
        }
        return res;
    }

    bool unbindUser(std::uint64_t userId, std::uint64_t connId) override {
        const std::string key = "route:" + std::to_string(userId);
        const std::vector<std::string> keys{key};
        const std::vector<std::string> args{std::to_string(connId)};
        const auto reply = evalShaWithReload(unbindSha_, kUnbindLua, keys, args);
        return !reply.empty() && reply[0] == "1";
    }

    std::optional<bh_cluster::UserLocation> findUser(std::uint64_t userId) override {
        const std::string key = "route:" + std::to_string(userId);
        std::vector<std::optional<std::string>> vals;
        redis_.hmget(key, {"gw", "conn", "ver", "ts"}, std::back_inserter(vals));
        if (vals.size() < 4 || !vals[0] || !vals[1]) return std::nullopt;
        bh_cluster::UserLocation loc;
        loc.gatewayId = *vals[0];
        loc.connId = std::stoull(*vals[1]);
        loc.sessionVersion = vals[2] ? std::stoull(*vals[2]) : 0;
        loc.updatedAtMs = vals[3] ? std::stoull(*vals[3]) : 0;
        return loc;
    }

    // 供客户端心跳定期续期，防止活跃连接 TTL 过期
    void refreshTtl(std::uint64_t userId) {
        redis_.expire("route:" + std::to_string(userId), ttlSeconds_);
    }

private:
    static constexpr const char* kBindLua = R"lua(
        local curVer = redis.call('HGET', KEYS[1], 'ver')
        if curVer and tonumber(ARGV[3]) < tonumber(curVer) then return {0} end
        local old = redis.call('HMGET', KEYS[1], 'gw', 'conn', 'ver', 'ts')
        redis.call('HSET', KEYS[1], 'gw', ARGV[1], 'conn', ARGV[2], 'ver', ARGV[3], 'ts', ARGV[4])
        redis.call('EXPIRE', KEYS[1], tonumber(ARGV[5]))
        return {1, old[1] or '', old[2] or '', old[3] or '', old[4] or ''}
    )lua";

    static constexpr const char* kUnbindLua = R"lua(
        if redis.call('HGET', KEYS[1], 'conn') == ARGV[1] then
            return redis.call('DEL', KEYS[1])
        end
        return 0
    )lua";

    // 若 Redis 重启导致 NOSCRIPT，自动重新 SCRIPT LOAD 并重试一次
    std::vector<std::string> evalShaWithReload(std::string& sha,
                                               const char* script,
                                               const std::vector<std::string>& keys,
                                               const std::vector<std::string>& args) {
        try {
            std::vector<std::string> out;
            redis_.eval(sha, keys.begin(), keys.end(), args.begin(), args.end(),
                        std::back_inserter(out));
            return out;
        } catch (const sw::redis::ReplyError& e) {
            if (std::string_view(e.what()).find("NOSCRIPT") == std::string_view::npos) throw;
            sha = redis_.script_load(script);
            std::vector<std::string> out;
            redis_.eval(sha, keys.begin(), keys.end(), args.begin(), args.end(),
                        std::back_inserter(out));
            return out;
        }
    }

    sw::redis::Redis& redis_;
    int ttlSeconds_;
    std::string bindSha_;
    std::string unbindSha_;
};
```

> **提示**：上述代码为接入示例骨架（`bh-net-cluster` 本身不依赖 `redis-plus-plus`）。调用时只需把 `InMemoryRouteStore store;` 替换为：
> ```cpp
> sw::redis::Redis redis("tcp://127.0.0.1:6379");
> RedisRouteStore routeStore(redis, /*ttlSeconds=*/120);
> bh_cluster::SessionRouter sessionRouter(gwRpc, routeStore, localHub);
> ```
> 若使用 `CoroutinePool` 高并发调用，建议把同步 Redis 调用放到 `bh_net::BlockingPool`（`co_await bh_net::offload(...)`）中执行，避免阻塞 I/O 线程。

### 4.4 心跳与故障摘除
`ClusterRpc` 在收到对端任意帧或 `NODE_HELLO` 时会自动调用 `registry.markHeartbeat(nodeId)`；可在主 `EventLoop` 上挂载周期定时器调用 `registry.sweepStale(15000)` 标记超时失联节点。
