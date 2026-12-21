# `bh-net-cluster` 详细架构设计

`bh-net-cluster` 是 `bh-http` / `bh_net` 的可选分布式集群扩展组件（`CMake option: BH_NET_ENABLE_CLUSTER=OFF`，目标 `bh-net-cluster` / 别名 `bh::net-cluster`）。它**零侵入复用**现有的 `bh_net::TcpEndpoint`、`bh_net::TcpClient`、`bh_net::LengthFieldCodec`、`bh_net::ClientOpState<T>` / `ClientAwaitable<T>` 与 `bh_net::ConnectionHub`，将单机高并发服务平滑扩展为可水平伸缩的 **Gateway ↔ Logic** 集群底座。

---

## 1. 目录结构与依赖边界

```text
backend/framework/bh_http/addons/cluster/
  ├── CMakeLists.txt
  ├── DESIGN.md
  ├── include/bh_cluster/
  │     ├── ClusterFrame.hpp        # 24B 固定头编解码（复用 LengthFieldCodec）
  │     ├── ConsistentHashRing.hpp  # 虚拟节点一致性哈希环（COW 读无锁）
  │     ├── NodeRegistry.hpp        # 节点元数据、角色与心跳健康管理
  │     ├── RouteStore.hpp          # IRouteStore 抽象 + InMemoryRouteStore
  │     ├── SessionRouter.hpp       # 分布式 uid/room 路由 + L1 缓存 + 互踢
  │     └── ClusterRpc.hpp          # 协程原生多路复用长连接 RPC (Server + ClientPool)
  ├── src/
  │     ├── ClusterFrame.cpp
  │     ├── NodeRegistry.cpp
  │     ├── SessionRouter.cpp
  │     └── ClusterRpc.cpp
  └── tests/
        └── cluster_test.cpp        # 本机多端口 Gateway ↔ Logic 闭环验证
```

- **Phase 1 零额外外部依赖**：仅依赖 `bh-http`（含 `bh_net`、`trantor`、`BHCppHPToolKit`）。
- **Phase 3 可选适配**：Redis / etcd 版 `IRouteStore` 作为独立可选子目标挂载，不污染核心集群库。

---

## 2. 总体拓扑与数据流

```mermaid
sequenceDiagram
    participant C as Client (WS/TCP)
    participant G1 as Gateway-1 (ConnectionHub)
    participant R as RouteStore (InMemory/Redis)
    participant L as Logic-1 (ConsistentHash)
    participant G2 as Gateway-2 (ConnectionHub)

    C->>G1: 登录 uid=1001 (connId=11)
    G1->>R: bindUser(1001, G1, connId=11, ver=N+1)
    R-->>G1: 返回旧位置 (G2, connId=7, ver=N)
    G1->>G2: RPC Notify KICK_USER(uid=1001, connId=7)
    G2->>G2: hub.findChannel(7)->close()

    C->>G1: 发送房间消息 room="lobby"
    G1->>L: hash("lobby") -> RPC Notify/Call(msgType, traceId, payload)
    L->>L: 业务校验 / 状态更新 / 持久化
    L->>G1: RPC broadcastGateways(room="lobby", sharedPayload)
    L->>G2: RPC broadcastGateways(room="lobby", sharedPayload)
    G1->>G1: ConnectionHub::broadcastRoom("lobby", sharedPayload)
    G2->>G2: ConnectionHub::broadcastRoom("lobby", sharedPayload)
```

---

## 3. 内部二进制帧协议（`ClusterFrame`）

外层直接复用 `bh_net::LengthFieldCodec`（4 字节大端长度前缀，默认 `maxFrameBytes = 4 MiB`），内层采用定长 **24 字节大端头**，支持零拷贝 `std::string_view` 解析：

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  version (1)  |   flags (1)   |          msgType (2)          |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        seqId (8 bytes)                        |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                       traceId (8 bytes)                       |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        reserved (4)                           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     payload (0..N bytes)                      |
```

- `version`：固定 `1`（用于平滑协议演进）。
- `flags`（位掩码）：
  - `0x01`：`FLAG_REQUEST`（需要 `RESPONSE` 回包）
  - `0x02`：`FLAG_RESPONSE`（匹配请求 `seqId`）
  - `0x04`：`FLAG_ONE_WAY`（单向通知，不分配 `PendingCall`）
  - `0x08`：`FLAG_ERROR`（payload 为错误码/原因文本）
- **保留内建 `msgType`（`0x0001 ~ 0x00FF`）**，业务消息从 `0x0100` 起：
  - `0x0001` `MSG_PING` / `0x0002` `MSG_PONG`
  - `0x0003` `MSG_NODE_HELLO`（建连后上报 `nodeId` 与 `NodeRole`）
  - `0x0010` `MSG_USER_PUSH`（`[uid:8][binary:1][body...]`）
  - `0x0011` `MSG_ROOM_BROADCAST`（`[roomLen:2][roomId][binary:1][excludeConnId:8][body...]`）
  - `0x0012` `MSG_KICK_USER`（`[uid:8][connId:8][reasonLen:2][reason]`）
- `traceId`：直接透传 `bh-http-obs` 的 W3C `traceId`（8 字节低 64 位），实现跨节点日志串联。

> **池化规则**：编码输出使用 `PooledString(BlockMemPool::global())`（跨 I/O 线程发送），单次广播可封装进 `std::shared_ptr<const PooledString>` 并在多个网关客户端间**零拷贝共享发送**。

---

## 4. 协程原生多路复用 RPC（`ClusterRpc`）

### 4.1 关键接口

```cpp
enum class NodeRole : std::uint8_t { Gateway = 1, Logic = 2, Both = 3 };

struct RpcHeader {
    std::uint16_t msgType = 0;
    std::uint8_t flags = 0;
    std::uint64_t seqId = 0;
    std::uint64_t traceId = 0;
};

struct RpcMessage {
    RpcHeader header;
    PooledString payload{BlockMemPool::global()};
};

struct ClusterRpcConfig {
    std::string nodeId;
    NodeRole role = NodeRole::Both;
    std::string listenHost = "127.0.0.1";
    std::uint16_t listenPort = 0;
    std::size_t ioThreads = 2;
    std::size_t maxFrameBytes = 4 * 1024 * 1024;
    std::size_t maxPendingCallsPerNode = 16384;
    std::chrono::milliseconds defaultTimeout{3000};
    std::chrono::milliseconds heartbeatInterval{5000};
    std::chrono::milliseconds connectTimeout{3000};
};

class ClusterRpc {
public:
    using RequestHandler = std::function<void(const std::string& fromNode,
                                              const RpcHeader& hdr,
                                              std::string_view payload,
                                              std::function<void(bool ok, std::string_view reply)> reply)>;
    using NotifyHandler = std::function<void(const std::string& fromNode,
                                             const RpcHeader& hdr,
                                             std::string_view payload)>;

    ClusterRpc(trantor::EventLoop* loop, ClusterRpcConfig cfg, NodeRegistry& registry);

    void onRequest(std::uint16_t msgType, RequestHandler handler);
    void onNotify(std::uint16_t msgType, NotifyHandler handler);

    void start();
    void stop();
    std::uint16_t boundPort() const noexcept;

    // 协程挂起等待回包（复用 bh_net::ClientOpState<RpcMessage> / ClientAwaitable<RpcMessage>）
    bh_net::ClientAwaitable<RpcMessage> call(const std::string& targetNodeId,
                                             std::uint16_t msgType,
                                             std::string_view payload,
                                             std::uint64_t traceId = 0,
                                             std::chrono::milliseconds timeout = {});

    // 单向推送（零 PendingCall，无等待）
    bool notify(const std::string& targetNodeId,
                std::uint16_t msgType,
                std::string_view payload,
                std::uint64_t traceId = 0);

    // 单次编码共享缓冲广播到多个目标节点
    std::size_t broadcastNodes(const std::vector<std::string>& targetNodeIds,
                               std::uint16_t msgType,
                               std::string_view payload,
                               std::uint64_t traceId = 0);
};
```

### 4.2 并发与生命周期细节

1. **连接池 (`PeerSession`)**：每个 `targetNodeId` 维护一个 `std::shared_ptr<PeerSession>`（内含 `bh_net::TcpClient` + `pendingCalls` map + `SmartLock`）。
   - **建连合并**：多个协程并发 `call("logic-1", ...)` 时，若连接未就绪，共享同一个连接状态（或待发队列，上限 `maxPendingCallsPerNode`），连接完成后统一冲刷，避免重复建连风暴。
   - **多路复用关联**：`seqId` 由全局 `std::atomic<std::uint64_t>` 递增生成；发出 `FLAG_REQUEST` 前登记 `pendingCalls[seqId] = make_segmented_shared<ClientOpState<RpcMessage>>()`，收到 `FLAG_RESPONSE` 后取出并调用 `state->tryComplete(...)`，自动把协程投递回原 `bh_net::EventLoop`。
2. **超时与断线 fail-fast**：
   - 每次 `call` 在 `loop_` 上挂 `runAfter(timeout)` 定时器，到期仍未完成则从 `pendingCalls` 移除并 `tryComplete(ClientError::Timeout)`。
   - 对端断连时，立即排空该 `PeerSession` 的所有 `pendingCalls` 并完成为 `ClientError::ConnectionClosed`，避免协程泄漏或挂死。
3. **过载保护**：
   - 超过 `maxPendingCallsPerNode` 时立刻返回 `ClientError::QueueFull`（对应上层降级/503），保护内存不被慢节点打爆。
4. **回包线程安全**：
   - `RequestHandler` 提供的 `reply` 闭包捕获 `std::weak_ptr<IMessageChannel>`（或 `TcpConnection`）与 `seqId`/`traceId`，允许业务在任意 Worker 线程异步处理完（例如查 DB 后）安全回包。

---

## 5. 一致性哈希环（`ConsistentHashRing`）

- **结构**：采用 **写时复制（COW）不可变快照** `std::shared_ptr<const std::vector<VNode>>`（按 `uint64_t hash` 升序排列），读取路由**完全无锁**，只做一次 `std::lower_bound` 二分查找（$O(\log(N \cdot V))$，20 个节点 × 160 虚拟节点 = 3,200 项，单次查找约几十纳秒）。
- **哈希函数**：使用确定性 64 位 **FNV-1a + SplitMix64 终混**（跨平台、跨编译器结果完全一致，避免 `std::hash` 实现差异导致不同机器路由不一致！）。
- **虚拟节点**：默认 `virtualNodes = 160`，key 格式 `nodeId + "#" + vnodeIndex`。
- **接口**：
  - `addNode(std::string_view nodeId, std::uint32_t weight = 1)`
  - `removeNode(std::string_view nodeId)`
  - `locate(std::string_view key) const -> std::optional<std::string>`
  - `locateN(std::string_view key, std::size_t n) const -> std::vector<std::string>`（用于副本/备份节点选择）。

---

## 6. 节点注册与健康管理（`NodeRegistry`）

```cpp
struct NodeInfo {
    std::string nodeId;
    NodeRole role = NodeRole::Both;
    std::string host;
    std::uint16_t port = 0;
    std::uint64_t lastSeenMs = 0;
    bool healthy = true;
};
```

- 使用 `RWSmartLock` 保护节点表；支持静态种子节点注册 `upsertNode()`、`removeNode()`、`markHeartbeat(nodeId)`、`nodesByRole(role, healthyOnly)`。
- 周期性健康扫描：超过 `heartbeatTimeoutMs`（默认 `15000ms`）未收到 `MSG_PONG` 的节点标记为 `healthy = false` 并触发变更回调（自动从 `ConsistentHashRing` 摘除）。

---

## 7. 分布式会话路由与互踢（`IRouteStore` + `SessionRouter`）

### 7.1 `IRouteStore` 抽象

```cpp
struct UserLocation {
    std::string gatewayId;
    std::uint64_t connId = 0;
    std::uint64_t sessionVersion = 0;
    std::uint64_t updatedAtMs = 0;
};

struct BindResult {
    bool ok = false;
    std::optional<UserLocation> displaced;  // 若触发互踢，返回被顶掉的旧位置
};

class IRouteStore {
public:
    virtual ~IRouteStore() = default;
    // 仅当 loc.sessionVersion >= 当前存储版本时覆盖，返回旧位置用于互踢
    virtual BindResult bindUser(std::uint64_t userId, const UserLocation& loc) = 0;
    // 仅当当前存储的 connId == 参数 connId 时删除（防止旧连接断线误删新登录路由）
    virtual bool unbindUser(std::uint64_t userId, std::uint64_t connId) = 0;
    virtual std::optional<UserLocation> findUser(std::uint64_t userId) = 0;
};
```

- **`InMemoryRouteStore`**：64 分片 `alignas(64)` + `std::mutex` 实现，供单测和单机多实例验证。
- **Redis 适配要点（Phase 3）**：`bindUser` 与 `unbindUser` 必须用 **Lua 脚本保证原子 CAS**（避免竞态下旧连接 `unbindUser` 误删新连接路由）。

### 7.2 `SessionRouter` L1 缓存与推送逻辑

- 本地 L1 缓存（64 分片 `uid -> (UserLocation, expireAtMs)`，默认 TTL `5s`）。
- **`sendToUser(uid, payload, binary)`**：
  1. 若命中本地 `ConnectionHub`（用户就在本网关），直接零网络开销本地投递。
  2. 否则查 L1 缓存 → 未命中查 `IRouteStore`。
  3. 走 `ClusterRpc::notify(loc.gatewayId, MSG_USER_PUSH, ...)` 推送；若目标网关返回不可达/不存在，立即失效 L1 缓存并重查一次 `IRouteStore`。
- **`broadcastRoom(roomId, gatewayIds, payload, binary, excludeConnId)`**：
  - 构造单份 `MSG_ROOM_BROADCAST` 帧，调用 `ClusterRpc::broadcastNodes(...)` 发往相关网关（每个网关只收 **1 次** 报文），各网关解包后调用本地 `ConnectionHub::broadcastRoom()` 完成扇出。

---

## 8. 异常边界与防护清单

| 场景 | 处理策略 |
| --- | --- |
| 重复登录 / 并发登录 | `bindUser` 按 `sessionVersion` 原子 CAS，旧位置由新网关异步发 `MSG_KICK_USER` |
| 旧连接延迟断线回调 | `unbindUser(uid, connId)` 校验 `connId` 匹配才删除，绝不误删新会话 |
| 某 `Logic` 节点宕机 | 心跳超时标记不健康 → 摘出哈希环；在途 `pendingCalls` 断连立即 fail-fast |
| `Peer` 发送积压 / 慢节点 | 超过 `maxPendingCallsPerNode` 立即拒收，避免网关内存雪崩 |
| 广播大房间 | 单次编码 + 共享 `PooledString` 跨网关投递，每网关一次 RPC + 本地 `sendShared` |
| 分片键跨平台一致性 | 一致性哈希固定使用 FNV-1a + SplitMix64（禁用 `std::hash`） |

---

## 9. 落地计划

- **Phase 1（MVP 闭环，零外部依赖）**：实现 `ClusterFrame`、`ConsistentHashRing`、`NodeRegistry`、`InMemoryRouteStore`、`ClusterRpc`、`SessionRouter` 及 `cluster_test.cpp`（单进程启动 2 个 `Gateway` + 1 个 `Logic` 端口，验证 `co_await call`、超时、断线 fail-fast、重复登录互踢、跨网关 `sendToUser` 和 `broadcastRoom`）。
- **Phase 2（健壮性增强）**：自动重连退避、`MSG_PING`/`MSG_PONG` 定时探活、会话级 `MsgSeq`（高水位 + 去重窗口 + ACK）。
- **Phase 3（生产适配）**：可选 Redis `IRouteStore`（Lua CAS）与 `bh-http-obs` 指标/日志对接。
