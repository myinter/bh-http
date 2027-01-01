#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include "bh_cluster/ClusterFrame.hpp"
#include "bh_cluster/ClusterRpc.hpp"
#include "bh_cluster/ConsistentHashRing.hpp"
#include "bh_cluster/NodeRegistry.hpp"
#include "bh_cluster/RouteStore.hpp"
#include "bh_cluster/SessionRouter.hpp"
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include "bh_net/Runtime.hpp"
#include <trantor/net/EventLoopThread.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace {

// Minimal assertion helper: print failure reason and exit immediately.
// 极简断言辅助函数：条件不满足时打印失败原因并立即退出。
void check(bool ok, const char* msg) {
    if (!ok) {
        std::cerr << "FAIL: " << msg << '\n';
        std::exit(1);
    }
}

// Poll predicate until it becomes true or timeout expires (for async I/O assertions).
// 轮询等待异步条件成立（用于跨线程/跨回环网络消息断言），超时返回最后一次结果。
bool waitUntil(const std::function<bool()>& pred,
               std::chrono::milliseconds timeout = std::chrono::milliseconds(3000)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return pred();
}

// In-memory mock channel simulating a client WebSocket/TCP connection attached to a Gateway's ConnectionHub.
// 内存模拟连接通道：模拟挂载在 Gateway 本地 ConnectionHub 上的客户端 WebSocket/TCP 长连接，
// 记录收到的推送消息以及是否被远端互踢关闭（close()）。
class MockChannel final : public bh_net::IMessageChannel {
public:
    explicit MockChannel(std::uint64_t id) : id_(id) {}

    std::uint64_t id() const noexcept override { return id_; }
    bool isOpen() const noexcept override { return open_.load(std::memory_order_acquire); }
    std::string peerAddress() const override { return "127.0.0.1:0"; }

    // Forward shared-pointer send to sendShared() (same zero-copy fan-out contract as real channels).
    // 转发至 sendShared()，与真实通道保持一致的共享缓冲零拷贝扇出语义。
    void send(std::shared_ptr<const PooledString> payload, bool) override {
        sendShared(payload, true);
    }

    void sendShared(const std::shared_ptr<const PooledString>& payload, bool) override {
        if (!payload) return;
        SmartLock::Guard lock(mu_);
        received.emplace_back(payload->view());
    }

    void send(std::string_view payload, bool) override {
        SmartLock::Guard lock(mu_);
        received.emplace_back(payload);
    }

    // Mark connection closed (triggered when a duplicate-login KICK_USER arrives).
    // 标记连接已关闭（当收到跨网关重复登录互踢消息 KICK_USER 时会触发）。
    void close() override { open_.store(false, std::memory_order_release); }
    void setHighWaterMark(std::size_t, HighWaterCallback) override {}

    // Check whether this mock client has received an exact message payload.
    // 检查该模拟客户端是否已经收到了指定内容的推送消息。
    bool hasMessage(std::string_view msg) const {
        SmartLock::Guard lock(mu_);
        for (const auto& r : received) {
            if (r == msg) return true;
        }
        return false;
    }

private:
    std::uint64_t id_;
    std::atomic<bool> open_{true};
    mutable SmartLock mu_;
    std::vector<std::string> received;
};

// -----------------------------------------------------------------------------
// 1. Binary wire frame & built-in payload codec unit tests (no network required)
// 1. 内部 24B 二进制帧头与内建系统载荷编解码单元测试（无需启动网络）
// -----------------------------------------------------------------------------
void testFrameCodecs() {
    // Generic RPC frame header (flags, msgType, seqId, traceId) + payload roundtrip.
    // 通用 RPC 帧头（标志位、协议号、请求序列号、分布式链路 traceId）与载荷往返校验。
    bh_cluster::RpcHeader hdr;
    hdr.flags = bh_cluster::kFlagRequest;
    hdr.msgType = 0x0101;
    hdr.seqId = 0x1122334455667788ULL;
    hdr.traceId = 0xaabbccddeeff0011ULL;
    auto wire = bh_cluster::encodeClusterFrame(hdr, "hello-cluster");
    const auto dec = bh_cluster::decodeClusterFrame(wire.view());
    check(dec.valid && dec.header.msgType == 0x0101 &&
          dec.header.seqId == 0x1122334455667788ULL &&
          dec.header.traceId == 0xaabbccddeeff0011ULL &&
          dec.payload == "hello-cluster",
          "frame roundtrip");
    // Truncated frame shorter than 24 bytes must be rejected safely.
    // 短于 24 字节的非法帧必须被安全拒绝。
    check(!bh_cluster::decodeClusterFrame("short").valid, "short frame rejected");

    // NODE_HELLO payload: identifies peer nodeId and role right after TCP handshake.
    // NODE_HELLO 载荷：节点建连后第一时间上报自己的 nodeId 与角色（Gateway/Logic/Both）。
    auto hello = bh_cluster::encodeNodeHello("gw-1", bh_cluster::NodeRole::Gateway);
    std::string id;
    bh_cluster::NodeRole role = bh_cluster::NodeRole::Both;
    check(bh_cluster::decodeNodeHello(hello.view(), id, role) &&
          id == "gw-1" && role == bh_cluster::NodeRole::Gateway,
          "hello codec");

    // USER_PUSH payload: cross-gateway direct message to a single userId.
    // USER_PUSH 载荷：跨网关单用户私聊/通知推送。
    auto push = bh_cluster::encodeUserPush(1001, true, "dm-payload");
    std::uint64_t uid = 0;
    bool binary = false;
    std::string_view body;
    check(bh_cluster::decodeUserPush(push.view(), uid, binary, body) &&
          uid == 1001 && binary && body == "dm-payload",
          "user push codec");

    // ROOM_BROADCAST payload: single-encoded broadcast fan-out with optional excluded connId.
    // ROOM_BROADCAST 载荷：房间广播（单次编码发往各网关，支持按 excludeConnId 排除发送者自己）。
    auto room = bh_cluster::encodeRoomBroadcast("lobby", false, 77, "room-msg");
    std::string_view roomId;
    std::uint64_t ex = 0;
    check(bh_cluster::decodeRoomBroadcast(room.view(), roomId, binary, ex, body) &&
          roomId == "lobby" && !binary && ex == 77 && body == "room-msg",
          "room broadcast codec");

    // KICK_USER payload: instructs old Gateway to disconnect a superseded session.
    // KICK_USER 载荷：通知旧网关断开被新登录顶掉的旧连接。
    auto kick = bh_cluster::encodeKickUser(1001, 55, "dup");
    std::uint64_t connId = 0;
    std::string_view reason;
    check(bh_cluster::decodeKickUser(kick.view(), uid, connId, reason) &&
          uid == 1001 && connId == 55 && reason == "dup",
          "kick codec");

    // Truncated/malformed payloads must be rejected safely without OOB reads.
    // 截断或损坏的系统载荷必须被安全拒绝，不得越界读取。
    check(!bh_cluster::decodeNodeHello("x", id, role), "truncated hello rejected");
    check(!bh_cluster::decodeUserPush("short", uid, binary, body), "truncated user push rejected");
    check(!bh_cluster::decodeRoomBroadcast("short", roomId, binary, ex, body), "truncated room broadcast rejected");
    check(!bh_cluster::decodeKickUser("short", uid, connId, reason), "truncated kick rejected");
}

// -----------------------------------------------------------------------------
// 2. ConsistentHashRing (COW lock-free reads) & NodeRegistry health sweep tests
// 2. 一致性哈希环（COW 无锁读）与节点注册中心心跳/失联摘除测试
// -----------------------------------------------------------------------------
void testConsistentHashAndRegistry() {
    bh_cluster::ConsistentHashRing ring(160);  // 160 virtual nodes per node | 每节点 160 个虚拟节点
    check(!ring.locate("room-1").has_value(), "empty ring");

    ring.addNode("logic-1");
    ring.addNode("logic-2");
    ring.addNode("logic-3");

    // Same key must always map deterministically to the same Logic node.
    // 相同的业务 Key 必须确定性地路由到同一个 Logic 节点。
    const auto first = ring.locate("room-42");
    check(first.has_value() && ring.locate("room-42") == first, "hash ring deterministic");

    // locateN must return distinct physical nodes and cap at total node count.
    // locateN 返回的多个目标节点必须互不重复，且当请求数量超过节点总数时自动截断。
    const auto pair = ring.locateN("room-42", 2);
    check(pair.size() == 2 && pair[0] != pair[1], "hash ring locateN unique");
    check(ring.locateN("room-42", 10).size() == 3, "hash ring locateN capped");

    // Removing the mapped node cleanly redirects the key to another healthy node.
    // 移除故障节点后，原 Key 会自动漂移到其他存活节点。
    ring.removeNode(*first);
    check(ring.locate("room-42") != first, "hash ring removes node");
    ring.removeNode("logic-1");
    ring.removeNode("logic-2");
    ring.removeNode("logic-3");
    check(!ring.locate("room-42").has_value(), "hash ring empty after removing all");

    // NodeRegistry tracks node roles, heartbeat timestamps, and fires health transitions.
    // NodeRegistry 维护节点角色与心跳时间戳，并在健康状态翻转时触发回调。
    bh_cluster::NodeRegistry reg;
    int transitions = 0;
    reg.onHealthChange([&](const bh_cluster::NodeInfo&, bool) { ++transitions; });
    reg.upsertNode({"logic-1", bh_cluster::NodeRole::Logic, "127.0.0.1", 9001, 100, true});
    reg.upsertNode({"gw-1", bh_cluster::NodeRole::Gateway, "127.0.0.1", 9002, 5000, true});
    check(reg.nodesByRole(bh_cluster::NodeRole::Logic).size() == 1, "registry role filter");

    // logic-1 has lastSeenMs=100, nowMs=2000, timeoutMs=1000 -> marked unhealthy.
    // logic-1 最后心跳在 100ms，当前 2000ms，超时阈值 1000ms -> 被判定为不健康。
    check(reg.sweepStale(1000, 2000) == 1, "registry sweeps stale");
    check(reg.nodesByRole(bh_cluster::NodeRole::Logic, true).empty(), "stale marked unhealthy");

    // Subsequent heartbeat restores node to healthy state.
    // 收到新的心跳后节点自动恢复为健康状态。
    reg.markHeartbeat("logic-1", 2100);
    check(reg.nodesByRole(bh_cluster::NodeRole::Logic, true).size() == 1, "heartbeat recovers");
    // Expected transitions: logic-1 up, gw-1 up, logic-1 down, logic-1 recovered.
    // 共 4 次状态变化：logic-1 上线、gw-1 上线、logic-1 失联、logic-1 恢复。
    check(transitions == 4, "health callback transitions");
}

// -----------------------------------------------------------------------------
// 3. IRouteStore CAS semantics test (using built-in InMemoryRouteStore; no Redis needed)
// 3. IRouteStore 原子 CAS 语义测试（使用内置 64 分片 InMemoryRouteStore，无需真实 Redis）
// -----------------------------------------------------------------------------
void testRouteStore() {
    // In production multi-machine deployments, swap this for a Redis (Lua CAS) or etcd implementation.
    // 在多机生产环境中，只需把这里替换为 Redis（Lua CAS）或 etcd 实现即可，上层业务代码无需修改。
    bh_cluster::InMemoryRouteStore store;

    // Initial login: uid=1001 on gw-1, connId=11, sessionVersion=1.
    // 首次登录：uid=1001 连在 gw-1，连接 ID=11，会话版本=1。
    const auto b1 = store.bindUser(1001, {"gw-1", 11, 1, 10});
    check(b1.ok && !b1.displaced.has_value(), "first bind ok");

    // Stale login attempt with older version (0 < 1) must be rejected.
    // 版本号更旧的并发/延迟登录请求（0 < 1）必须被拒绝，不能覆盖新会话。
    const auto stale = store.bindUser(1001, {"gw-2", 22, 0, 11});
    check(!stale.ok, "stale version rejected");

    // Newer login on gw-2 (version=2) replaces gw-1 and returns old location for kicking.
    // 更高版本的登录（gw-2, connId=22, ver=2）覆盖旧记录，并返回旧位置用于跨网关互踢。
    const auto b2 = store.bindUser(1001, {"gw-2", 22, 2, 12});
    check(b2.ok && b2.displaced && b2.displaced->gatewayId == "gw-1" && b2.displaced->connId == 11,
          "duplicate login returns displaced");

    // Delayed disconnect from old connId=11 must NOT delete the new session connId=22.
    // 旧连接（connId=11）的延迟断线回调绝不能误删新连接（connId=22）的路由记录。
    check(!store.unbindUser(1001, 11), "stale unbind ignored");
    check(store.findUser(1001)->connId == 22, "new session intact");

    // Disconnect with matching connId=22 removes the route entry cleanly.
    // 只有 connId 匹配（22）时才能正常解绑并删除路由记录。
    check(store.unbindUser(1001, 22), "matching unbind succeeds");
    check(!store.findUser(1001).has_value(), "user removed");

    // Concurrent CAS stress: multiple threads race with increasing versions across shards.
    // 并发 CAS 压力测试：多线程在 64 分片上竞争递增版本与旧连接解绑，验证线程安全与最终一致性。
    constexpr int kThreads = 4;
    constexpr int kOpsPerThread = 200;
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 1; i <= kOpsPerThread; ++i) {
                const std::uint64_t uid = 2000 + static_cast<std::uint64_t>(i % 16);
                const std::uint64_t ver = static_cast<std::uint64_t>(i * kThreads + t);
                (void)store.bindUser(uid, {"gw-" + std::to_string(t), ver, ver, ver});
                // Stale unbind with an impossible connId must never remove live routes.
                (void)store.unbindUser(uid, 999999);
            }
        });
    }
    for (auto& th : threads) th.join();
    for (std::uint64_t uid = 2000; uid < 2016; ++uid) {
        const auto found = store.findUser(uid);
        check(found.has_value() && found->sessionVersion > 0, "concurrent route entry intact");
    }
}

// -----------------------------------------------------------------------------
// 4. Full in-process multi-node loopback cluster test: Gateway-1 + Gateway-2 + Logic-1
// 4. 本机多端口端到端集群闭环测试：在同一进程内启动 gw-1、gw-2 与 logic-1 三个真实 TCP 节点
// -----------------------------------------------------------------------------
void testMultiNodeClusterEndToEnd() {
    // Shared trantor I/O loop driving the loopback TCP servers/clients for this test.
    // 测试共用的 trantor 事件循环线程，驱动三个节点之间的真实本地回环 TCP 通信。
    trantor::EventLoopThread ioThread;
    ioThread.run();
    auto* loop = ioThread.getLoop();

    // Shared NodeRegistry and InMemoryRouteStore simulate a central registry + Redis instance
    // so the test runs completely standalone without requiring an external Redis process.
    // 这里让 gw-1、gw-2、logic-1 共享同一个内存版 NodeRegistry 与 InMemoryRouteStore，
    // 用来模拟多机部署下的「中心服务发现 + 共享 Redis」，从而无需启动外部 Redis 实例也能完整测通。
    bh_cluster::NodeRegistry registry;
    bh_cluster::InMemoryRouteStore routeStore;

    // Each Gateway owns its own independent local ConnectionHub (64-shard session table).
    // 每台网关各自拥有独立的本地 ConnectionHub（模拟不同机器上的独立内存连接表）。
    bh_net::ConnectionHub hubGw1;
    bh_net::ConnectionHub hubGw2;

    // Port=0 asks the OS to assign a free ephemeral port on 127.0.0.1.
    // listenPort=0 表示由操作系统在 127.0.0.1 上自动分配空闲端口，避免端口冲突。
    bh_cluster::ClusterRpc rpcGw1(loop, {"gw-1", bh_cluster::NodeRole::Gateway, "127.0.0.1", 0, 1}, registry);
    bh_cluster::ClusterRpc rpcGw2(loop, {"gw-2", bh_cluster::NodeRole::Gateway, "127.0.0.1", 0, 1}, registry);
    bh_cluster::ClusterRpc rpcLogic(loop, {"logic-1", bh_cluster::NodeRole::Logic, "127.0.0.1", 0, 1}, registry);

    // Attach SessionRouter to both gateways and register built-in USER_PUSH / ROOM_BROADCAST / KICK_USER handlers.
    // 为两台网关挂载 SessionRouter，并一键注册内建的私聊推送、房间广播和互踢 RPC 处理器。
    bh_cluster::SessionRouter routerGw1(rpcGw1, routeStore, hubGw1);
    bh_cluster::SessionRouter routerGw2(rpcGw2, routeStore, hubGw2);
    routerGw1.installHandlers();
    routerGw2.installHandlers();

    // Custom business RPC msgTypes (must be >= 0x0100; 0x0001..0x00FF are reserved for built-ins).
    // 自定义业务协议号（约定从 0x0100 开始，0x0001~0x00FF 为框架保留系统协议）。
    constexpr std::uint16_t kMsgEcho = 0x0101;
    constexpr std::uint16_t kMsgHang = 0x0102;

    // Logic-1 echoes back "<fromNode>:<payload>" and automatically preserves traceId.
    // logic-1 收到请求后返回「来源节点:载荷」，框架自动原样回传 traceId 与 seqId。
    rpcLogic.onRequest(kMsgEcho, [](const std::string& from,
                                    const bh_cluster::RpcHeader&,
                                    std::string_view payload,
                                    bh_cluster::ClusterRpc::ReplyFn reply) {
        reply(true, from + ":" + std::string(payload));
    });
    rpcLogic.onRequest(kMsgHang, [](const std::string&,
                                    const bh_cluster::RpcHeader&,
                                    std::string_view,
                                    bh_cluster::ClusterRpc::ReplyFn) {
        // Intentionally never reply to verify coroutine RPC timeout fail-fast.
        // 故意不回包，用于验证协程 RPC 的超时快速失败机制（不会挂死协程）。
    });

    // Start TCP listeners and auto-register all three nodes into NodeRegistry.
    // 启动三台节点的 TCP 监听，并自动将各自地址注册进 NodeRegistry。
    rpcGw1.start();
    rpcGw2.start();
    rpcLogic.start();

    // --- Part A: Coroutine multiplexed RPC call + traceId propagation + timeout ---
    // --- 测试 A：协程多路复用 RPC 调用、traceId 透传与超时保护 ---
    bh_net::CoroutinePool pool(2, 64, false);
    std::atomic<bool> callOk{false};
    std::atomic<bool> timeoutOk{false};
    std::atomic<bool> unknownNodeOk{false};
    std::atomic<bool> done{false};
    auto coro = [&]() -> bh_net::Task {
        auto r1 = co_await rpcGw1.call("logic-1", kMsgEcho, "ping", 0xabcULL,
                                       std::chrono::milliseconds(1500));
        callOk.store(r1 && r1.value.payload.view() == "gw-1:ping" && r1.value.header.traceId == 0xabcULL,
                     std::memory_order_release);

        auto r2 = co_await rpcGw1.call("logic-1", kMsgHang, "wait", 0,
                                       std::chrono::milliseconds(120));
        timeoutOk.store(!r2 && r2.error == bh_net::ClientError::Timeout, std::memory_order_release);

        auto r3 = co_await rpcGw1.call("no-such-node", kMsgEcho, "ping", 0,
                                       std::chrono::milliseconds(300));
        unknownNodeOk.store(!r3, std::memory_order_release);
        done.store(true, std::memory_order_release);
    };
    check(pool.dispatch(coro()), "dispatch rpc coroutine");
    check(waitUntil([&] { return done.load(std::memory_order_acquire); }, std::chrono::milliseconds(4000)),
          "rpc coroutine completed");
    check(callOk.load(), "rpc echo call ok");
    check(timeoutOk.load(), "rpc timeout fail-fast ok");
    check(unknownNodeOk.load(), "rpc unknown node fails cleanly");

    // --- Part B: Cross-gateway IM push, room broadcast, and duplicate-login kick ---
    // --- 测试 B：跨网关 IM 私聊推送、单次编码房间广播与重复登录自动互踢 ---
    auto ch1 = make_segmented_shared<MockChannel>(101);  // user 1001's initial connection on gw-1 | 用户 1001 在 gw-1 的旧连接
    auto ch2 = make_segmented_shared<MockChannel>(202);  // another member in room "lobby" on gw-2 | 房间 lobby 在 gw-2 上的其他成员
    auto ch3 = make_segmented_shared<MockChannel>(303);  // user 1001's new connection on gw-2     | 用户 1001 在 gw-2 的新连接
    hubGw1.registerChannel(ch1);
    hubGw2.registerChannel(ch2);
    hubGw2.registerChannel(ch3);
    hubGw1.joinRoom("lobby", ch1);
    hubGw2.joinRoom("lobby", ch2);

    // 1. Bind user 1001 on gw-1 (writes routeStore: 1001 -> gw-1, conn=101, ver=1).
    // 1. 用户 1001 在 gw-1 登录绑定（写入共享路由表：1001 -> gw-1, conn=101, ver=1）。
    check(routerGw1.bindLocalUser(1001, ch1, 1).ok, "bind 1001 on gw-1");

    // 2. Push DM from gw-2 to user 1001: misses hubGw2 -> looks up routeStore -> RPC USER_PUSH -> gw-1 -> ch1.
    // 2. 从 gw-2 向 1001 发私聊：本地 hubGw2 未命中 -> 查 routeStore 得知在 gw-1 -> 发 RPC 转发 -> ch1 收到。
    auto dm = bh_net::ConnectionHub::makeSharedPayload("hello-1001");
    check(routerGw2.sendToUser(1001, dm, true, 0x99ULL), "cross-gw sendToUser dispatched");
    check(waitUntil([&] { return ch1->hasMessage("hello-1001"); }), "ch1 received cross-gw DM");

    // 3. Broadcast "lobby" from gw-1: local fan-out to ch1 + single RPC ROOM_BROADCAST to gw-2 -> ch2.
    // 3. 从 gw-1 广播房间 lobby：本机直接扇出给 ch1，同时仅发 1 次 RPC 给 gw-2 由其本地扇出给 ch2。
    auto bm = bh_net::ConnectionHub::makeSharedPayload("room-hello");
    routerGw1.broadcastRoom("lobby", {"gw-2"}, bm, true, 0, 0x88ULL);
    check(ch1->hasMessage("room-hello"), "gw-1 local room delivery");
    check(waitUntil([&] { return ch2->hasMessage("room-hello"); }), "gw-2 remote room delivery");

    // 4. Duplicate login: user 1001 reconnects on gw-2 (ver=2) -> routeStore returns old (gw-1, 101)
    //    -> gw-2 automatically sends KICK_USER RPC to gw-1 -> ch1->close() is invoked.
    // 4. 重复登录互踢：1001 在 gw-2 重连（ver=2）-> 路由表返回旧位置 (gw-1, 101)
    //    -> gw-2 自动向 gw-1 发送 KICK_USER RPC -> 触发 ch1->close()。
    const auto kicked = routerGw2.bindLocalUser(1001, ch3, 2);
    check(kicked.ok && kicked.displaced.has_value(), "duplicate login displaced ch1");
    check(waitUntil([&] { return !ch1->isOpen(); }), "ch1 kicked across gateways");

    // 5. Local fast path: pushing from gw-2 to 1001 now hits hubGw2 directly (zero RPC / zero routeStore query).
    // 5. 本地快路径：此时 1001 已在 gw-2 本地，从 gw-2 推送直接命中 hubGw2（零 RPC、零路由表查询）。
    auto localMsg = bh_net::ConnectionHub::makeSharedPayload("hello-new");
    check(routerGw2.sendToUser(1001, localMsg, true), "local sendToUser");
    check(ch3->hasMessage("hello-new"), "ch3 received local push");

    // 6. Room broadcast excludeConnId skips the sender while delivering to other members.
    // 6. 房间广播支持 excludeConnId，跳过发送者自己，但仍投递给同房间其他成员。
    auto exMsg = bh_net::ConnectionHub::makeSharedPayload("room-excluded");
    routerGw1.broadcastRoom("lobby", {"gw-2"}, exMsg, true, /*excludeConnId=*/ch1->id());
    check(!ch1->hasMessage("room-excluded"), "excludeConnId skips local sender");
    check(waitUntil([&] { return ch2->hasMessage("room-excluded"); }), "excludeConnId still delivers remote");

    // 7. Offline user push returns false and stale unbind does not drop active route.
    // 7. 向离线用户推送返回 false；旧连接解绑不影响新连接。
    auto offlineMsg = bh_net::ConnectionHub::makeSharedPayload("nobody");
    check(!routerGw1.sendToUser(99999, offlineMsg, true), "offline user send returns false");
    check(!routerGw1.unbindLocalUser(1001, ch1->id()), "stale local unbind rejected");
    check(routeStore.findUser(1001)->connId == ch3->id(), "active route preserved after stale unbind");

    // Clean shutdown of worker pool and all cluster RPC endpoints.
    // 优雅关闭协程工作池与全部集群 RPC 节点。
    pool.stop();
    rpcLogic.stop();
    rpcGw2.stop();
    rpcGw1.stop();
}

}  // namespace

int main() {
    testFrameCodecs();
    testConsistentHashAndRegistry();
    testRouteStore();
    testMultiNodeClusterEndToEnd();
    std::cout << "All bh-net-cluster tests passed!\n";
    return 0;
}
