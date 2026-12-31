#include "bh_cluster/ClusterFrame.hpp"
#include "bh_cluster/ClusterRpc.hpp"
#include "bh_cluster/NodeRegistry.hpp"
#include "bh_cluster/RouteStore.hpp"
#include "bh_cluster/SessionRouter.hpp"

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/net/InetAddress.h>
#include <trantor/net/TcpClient.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/utils/MsgBuffer.h>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <deque>
#include <functional>

namespace bh_cluster {

namespace {

void appendU16BE(PooledString& out, std::uint16_t v) {
    const char buf[2] = {
        static_cast<char>((v >> 8) & 0xffu),
        static_cast<char>(v & 0xffu),
    };
    out.append(std::string_view(buf, 2));
}

void appendU32BE(PooledString& out, std::uint32_t v) {
    const char buf[4] = {
        static_cast<char>((v >> 24) & 0xffu),
        static_cast<char>((v >> 16) & 0xffu),
        static_cast<char>((v >> 8) & 0xffu),
        static_cast<char>(v & 0xffu),
    };
    out.append(std::string_view(buf, 4));
}

void appendU64BE(PooledString& out, std::uint64_t v) {
    char buf[8];
    for (int i = 0; i < 8; ++i) {
        buf[i] = static_cast<char>((v >> ((7 - i) * 8)) & 0xffu);
    }
    out.append(std::string_view(buf, 8));
}

std::uint16_t readU16BE(const char* p) noexcept {
    return static_cast<std::uint16_t>(
        (static_cast<std::uint16_t>(static_cast<unsigned char>(p[0])) << 8) |
        static_cast<std::uint16_t>(static_cast<unsigned char>(p[1])));
}

std::uint64_t readU64BE(const char* p) noexcept {
    std::uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v = (v << 8) | static_cast<std::uint64_t>(static_cast<unsigned char>(p[i]));
    }
    return v;
}

}  // namespace

// ---------- ClusterFrame ----------

PooledString encodeClusterFrame(const RpcHeader& header, std::string_view payload) {
    PooledString out(BlockMemPool::global());
    out.reserve(kClusterHeaderBytes + payload.size());
    const char meta[2] = {static_cast<char>(header.version), static_cast<char>(header.flags)};
    out.append(std::string_view(meta, 2));
    appendU16BE(out, header.msgType);
    appendU64BE(out, header.seqId);
    appendU64BE(out, header.traceId);
    appendU32BE(out, 0);  // reserved
    if (!payload.empty()) out.append(payload);
    return out;
}

DecodedFrame decodeClusterFrame(std::string_view frame) noexcept {
    DecodedFrame out;
    if (frame.size() < kClusterHeaderBytes) return out;
    const auto version = static_cast<std::uint8_t>(frame[0]);
    if (version != kClusterProtocolVersion) return out;
    out.header.version = version;
    out.header.flags = static_cast<std::uint8_t>(frame[1]);
    out.header.msgType = readU16BE(frame.data() + 2);
    out.header.seqId = readU64BE(frame.data() + 4);
    out.header.traceId = readU64BE(frame.data() + 12);
    out.payload = frame.substr(kClusterHeaderBytes);
    out.valid = true;
    return out;
}

PooledString encodeNodeHello(std::string_view nodeId, NodeRole role) {
    PooledString out(BlockMemPool::global());
    out.reserve(3 + nodeId.size());
    appendU16BE(out, static_cast<std::uint16_t>(nodeId.size()));
    const char r = static_cast<char>(role);
    out.append(std::string_view(&r, 1));
    out.append(nodeId);
    return out;
}

bool decodeNodeHello(std::string_view payload, std::string& nodeId, NodeRole& role) {
    if (payload.size() < 3) return false;
    const auto len = readU16BE(payload.data());
    if (payload.size() != static_cast<std::size_t>(3) + len) return false;
    role = static_cast<NodeRole>(static_cast<std::uint8_t>(payload[2]));
    nodeId.assign(payload.data() + 3, len);
    return true;
}

PooledString encodeUserPush(std::uint64_t userId, bool binary, std::string_view body) {
    PooledString out(BlockMemPool::global());
    out.reserve(9 + body.size());
    appendU64BE(out, userId);
    const char b = binary ? 1 : 0;
    out.append(std::string_view(&b, 1));
    out.append(body);
    return out;
}

bool decodeUserPush(std::string_view payload,
                    std::uint64_t& userId,
                    bool& binary,
                    std::string_view& body) noexcept {
    if (payload.size() < 9) return false;
    userId = readU64BE(payload.data());
    binary = payload[8] != 0;
    body = payload.substr(9);
    return true;
}

PooledString encodeRoomBroadcast(std::string_view roomId,
                                 bool binary,
                                 std::uint64_t excludeConnId,
                                 std::string_view body) {
    PooledString out(BlockMemPool::global());
    out.reserve(11 + roomId.size() + body.size());
    appendU16BE(out, static_cast<std::uint16_t>(roomId.size()));
    const char b = binary ? 1 : 0;
    out.append(std::string_view(&b, 1));
    appendU64BE(out, excludeConnId);
    out.append(roomId);
    out.append(body);
    return out;
}

bool decodeRoomBroadcast(std::string_view payload,
                         std::string_view& roomId,
                         bool& binary,
                         std::uint64_t& excludeConnId,
                         std::string_view& body) noexcept {
    if (payload.size() < 11) return false;
    const auto roomLen = readU16BE(payload.data());
    if (payload.size() < static_cast<std::size_t>(11) + roomLen) return false;
    binary = payload[2] != 0;
    excludeConnId = readU64BE(payload.data() + 3);
    roomId = payload.substr(11, roomLen);
    body = payload.substr(11 + roomLen);
    return true;
}

PooledString encodeKickUser(std::uint64_t userId, std::uint64_t connId, std::string_view reason) {
    PooledString out(BlockMemPool::global());
    out.reserve(18 + reason.size());
    appendU64BE(out, userId);
    appendU64BE(out, connId);
    appendU16BE(out, static_cast<std::uint16_t>(reason.size()));
    out.append(reason);
    return out;
}

bool decodeKickUser(std::string_view payload,
                    std::uint64_t& userId,
                    std::uint64_t& connId,
                    std::string_view& reason) noexcept {
    if (payload.size() < 18) return false;
    userId = readU64BE(payload.data());
    connId = readU64BE(payload.data() + 8);
    const auto reasonLen = readU16BE(payload.data() + 16);
    if (payload.size() < static_cast<std::size_t>(18) + reasonLen) return false;
    reason = payload.substr(18, reasonLen);
    return true;
}

// ---------- NodeRegistry ----------

std::uint64_t NodeRegistry::currentEpochMs() noexcept {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

void NodeRegistry::upsertNode(NodeInfo info) {
    if (info.lastSeenMs == 0) info.lastSeenMs = currentEpochMs();
    HealthCallback cb;
    bool changed = false;
    {
        lock_.writeLock();
        const PooledString lookup(info.nodeId, BlockMemPool::threadLocal());
        auto it = nodes_.find(lookup);
        if (it == nodes_.end()) {
            nodes_.try_emplace(PooledString(info.nodeId, BlockMemPool::global()), info);
            changed = true;
        } else {
            const bool wasHealthy = it->second.healthy;
            it->second = info;
            changed = (wasHealthy != info.healthy);
        }
        cb = onHealthChange_;
        lock_.writeUnlock();
    }
    if (changed && cb) cb(info, info.healthy);
}

void NodeRegistry::removeNode(std::string_view nodeId) {
    lock_.writeLock();
    const PooledString lookup(nodeId, BlockMemPool::threadLocal());
    nodes_.erase(lookup);
    lock_.writeUnlock();
}

std::optional<NodeInfo> NodeRegistry::findNode(std::string_view nodeId) const {
    lock_.readLock();
    const PooledString lookup(nodeId, BlockMemPool::threadLocal());
    auto it = nodes_.find(lookup);
    std::optional<NodeInfo> out = (it == nodes_.end()) ? std::nullopt : std::optional<NodeInfo>(it->second);
    lock_.readUnlock();
    return out;
}

void NodeRegistry::markHeartbeat(std::string_view nodeId, std::uint64_t nowMs) {
    HealthCallback cb;
    NodeInfo snapshot;
    bool becameHealthy = false;
    {
        lock_.writeLock();
        const PooledString lookup(nodeId, BlockMemPool::threadLocal());
        auto it = nodes_.find(lookup);
        if (it != nodes_.end()) {
            it->second.lastSeenMs = nowMs;
            if (!it->second.healthy) {
                it->second.healthy = true;
                becameHealthy = true;
                snapshot = it->second;
                cb = onHealthChange_;
            }
        }
        lock_.writeUnlock();
    }
    if (becameHealthy && cb) cb(snapshot, true);
}

std::vector<NodeInfo> NodeRegistry::nodesByRole(NodeRole role, bool healthyOnly) const {
    std::vector<NodeInfo> out;
    lock_.readLock();
    for (const auto& [_, info] : nodes_) {
        if (roleMatches(info.role, role) && (!healthyOnly || info.healthy)) {
            out.push_back(info);
        }
    }
    lock_.readUnlock();
    return out;
}

std::vector<NodeInfo> NodeRegistry::allNodes(bool healthyOnly) const {
    std::vector<NodeInfo> out;
    lock_.readLock();
    out.reserve(nodes_.size());
    for (const auto& [_, info] : nodes_) {
        if (!healthyOnly || info.healthy) out.push_back(info);
    }
    lock_.readUnlock();
    return out;
}

std::size_t NodeRegistry::sweepStale(std::uint64_t timeoutMs, std::uint64_t nowMs) {
    std::vector<NodeInfo> transitions;
    HealthCallback cb;
    {
        lock_.writeLock();
        for (auto& [_, info] : nodes_) {
            if (info.healthy && nowMs >= info.lastSeenMs && (nowMs - info.lastSeenMs) >= timeoutMs) {
                info.healthy = false;
                transitions.push_back(info);
            }
        }
        if (!transitions.empty()) cb = onHealthChange_;
        lock_.writeUnlock();
    }
    if (cb) {
        for (const auto& node : transitions) cb(node, false);
    }
    return transitions.size();
}

void NodeRegistry::onHealthChange(HealthCallback cb) {
    lock_.writeLock();
    onHealthChange_ = std::move(cb);
    lock_.writeUnlock();
}

// ---------- InMemoryRouteStore ----------

BindResult InMemoryRouteStore::bindUser(std::uint64_t userId, const UserLocation& loc) {
    BindResult res;
    auto& shard = shards_[userId & (kShards - 1)];
    SmartLock::Guard lock(shard.mu);
    auto it = shard.users.find(userId);
    if (it == shard.users.end()) {
        shard.users.try_emplace(userId, loc);
        res.ok = true;
        return res;
    }
    if (loc.sessionVersion < it->second.sessionVersion) {
        res.ok = false;
        return res;
    }
    if (it->second.gatewayId != loc.gatewayId || it->second.connId != loc.connId) {
        res.displaced = it->second;
    }
    it->second = loc;
    res.ok = true;
    return res;
}

bool InMemoryRouteStore::unbindUser(std::uint64_t userId, std::uint64_t connId) {
    auto& shard = shards_[userId & (kShards - 1)];
    SmartLock::Guard lock(shard.mu);
    auto it = shard.users.find(userId);
    if (it == shard.users.end() || it->second.connId != connId) {
        return false;
    }
    shard.users.erase(it);
    return true;
}

std::optional<UserLocation> InMemoryRouteStore::findUser(std::uint64_t userId) {
    auto& shard = shards_[userId & (kShards - 1)];
    SmartLock::Guard lock(shard.mu);
    auto it = shard.users.find(userId);
    if (it == shard.users.end()) return std::nullopt;
    return it->second;
}

// ---------- ClusterRpc ----------

struct ClusterRpc::PeerSession : std::enable_shared_from_this<PeerSession> {
    std::string targetNodeId;
    std::shared_ptr<trantor::TcpClient> client;
    trantor::TcpConnectionPtr conn;
    std::atomic<bool> connected{false};
    std::atomic<bool> connecting{false};
    std::atomic<bool> closed{false};
    SmartLock mu;
    std::deque<std::shared_ptr<const PooledString>> queued;
    PooledHashMap<std::uint64_t, PendingState> pending{BlockMemPool::global()};
};

ClusterRpc::ClusterRpc(trantor::EventLoop* loop, ClusterRpcConfig cfg, NodeRegistry& registry)
    : loop_(loop),
      config_(std::move(cfg)),
      registry_(registry),
      codec_(make_segmented_shared<bh_net::LengthFieldCodec>(config_.maxFrameBytes)) {}

ClusterRpc::~ClusterRpc() {
    stop();
}

void ClusterRpc::onRequest(std::uint16_t msgType, RequestHandler handler) {
    handlerLock_.writeLock();
    reqHandlers_[msgType] = std::move(handler);
    handlerLock_.writeUnlock();
}

void ClusterRpc::onNotify(std::uint16_t msgType, NotifyHandler handler) {
    handlerLock_.writeLock();
    notifyHandlers_[msgType] = std::move(handler);
    handlerLock_.writeUnlock();
}

void ClusterRpc::start() {
    stopping_.store(false, std::memory_order_release);
    bh_net::TcpHandlers handlers;
    handlers.onPacket = [this](const bh_net::ChannelPtr& ch, std::string_view frame) {
        handleServerPacket(ch, frame);
    };
    handlers.onClose = [this](const bh_net::ChannelPtr& ch) {
        if (!ch) return;
        SmartLock::Guard lock(connPeerMu_);
        connToNodeId_.erase(ch->id());
    };
    trantor::InetAddress addr(config_.listenHost, config_.listenPort);
    server_ = make_segmented_unique<bh_net::TcpEndpoint>(
        loop_, addr, "bh_cluster_" + config_.nodeId, codec_, std::move(handlers), config_.ioThreads);
    server_->start();

    NodeInfo self;
    self.nodeId = config_.nodeId;
    self.role = config_.role;
    self.host = config_.listenHost;
    self.port = server_->boundPort();
    self.healthy = true;
    registry_.upsertNode(std::move(self));
}

void ClusterRpc::stop() {
    if (stopping_.exchange(true, std::memory_order_acq_rel)) return;
    std::vector<std::shared_ptr<PeerSession>> allPeers;
    {
        SmartLock::Guard lock(peersMu_);
        allPeers.reserve(peers_.size());
        for (auto& [_, p] : peers_) allPeers.push_back(p);
        peers_.clear();
    }
    for (auto& peer : allPeers) {
        peer->closed.store(true, std::memory_order_release);
        failAllPending(peer, bh_net::ClientError::ConnectionClosed);
        auto c = peer->client;
        if (c) {
            loop_->runInLoop([c] { c->disconnect(); });
        }
    }
    if (server_) {
        server_->stop();
        server_.reset();
    }
}

std::uint16_t ClusterRpc::boundPort() const noexcept {
    return server_ ? server_->boundPort() : 0;
}

std::shared_ptr<ClusterRpc::PeerSession> ClusterRpc::getOrCreatePeer(const std::string& targetNodeId) {
    if (stopping_.load(std::memory_order_acquire)) return nullptr;
    SmartLock::Guard lock(peersMu_);
    const PooledString lookup(targetNodeId, BlockMemPool::threadLocal());
    if (auto it = peers_.find(lookup); it != peers_.end()) {
        if (!it->second->closed.load(std::memory_order_acquire)) return it->second;
        peers_.erase(it);
    }
    auto peer = make_segmented_shared<PeerSession>();
    peer->targetNodeId = targetNodeId;
    peers_.try_emplace(PooledString(targetNodeId, BlockMemPool::global()), peer);
    return peer;
}

void ClusterRpc::ensurePeerConnected(const std::shared_ptr<PeerSession>& peer) {
    if (!peer || peer->connected.load(std::memory_order_acquire) ||
        peer->closed.load(std::memory_order_acquire)) {
        return;
    }
    bool expected = false;
    if (!peer->connecting.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
        return;
    }

    const auto nodeOpt = registry_.findNode(peer->targetNodeId);
    if (!nodeOpt || nodeOpt->port == 0) {
        peer->connecting.store(false, std::memory_order_release);
        failAllPending(peer, bh_net::ClientError::ConnectFailed);
        return;
    }
    const std::string host = nodeOpt->host;
    const std::uint16_t port = nodeOpt->port;

    loop_->runInLoop([this, peer, host, port] {
        if (peer->closed.load(std::memory_order_acquire) || stopping_.load(std::memory_order_acquire)) {
            peer->connecting.store(false, std::memory_order_release);
            return;
        }
        trantor::InetAddress addr(host, port);
        peer->client = make_segmented_shared<trantor::TcpClient>(loop_, addr, "bh_cluster_peer_" + peer->targetNodeId);
        std::weak_ptr<PeerSession> weakPeer = peer;

        peer->client->setConnectionCallback([this, weakPeer](const trantor::TcpConnectionPtr& c) {
            auto p = weakPeer.lock();
            if (!p) return;
            if (c->connected()) {
                p->conn = c;
                p->connected.store(true, std::memory_order_release);
                p->connecting.store(false, std::memory_order_release);
                // Send NODE_HELLO so server side identifies our nodeId.
                RpcHeader helloHdr;
                helloHdr.flags = kFlagOneWay;
                helloHdr.msgType = kMsgNodeHello;
                auto helloBody = encodeNodeHello(config_.nodeId, config_.role);
                auto helloWire = codec_->encode(encodeClusterFrame(helloHdr, helloBody.view()).view());
                c->send(helloWire.data(), helloWire.size());

                std::deque<std::shared_ptr<const PooledString>> toFlush;
                {
                    SmartLock::Guard lock(p->mu);
                    toFlush.swap(p->queued);
                }
                for (const auto& wire : toFlush) {
                    c->send(wire->data(), wire->size());
                }
            } else {
                p->connected.store(false, std::memory_order_release);
                p->connecting.store(false, std::memory_order_release);
                p->conn.reset();
                failAllPending(p, bh_net::ClientError::ConnectionClosed);
            }
        });
        peer->client->setConnectionErrorCallback([this, weakPeer]() {
            auto p = weakPeer.lock();
            if (!p) return;
            p->connected.store(false, std::memory_order_release);
            p->connecting.store(false, std::memory_order_release);
            failAllPending(p, bh_net::ClientError::ConnectFailed);
        });
        peer->client->setMessageCallback([this, weakPeer](const trantor::TcpConnectionPtr&, trantor::MsgBuffer* buf) {
            auto p = weakPeer.lock();
            if (!p || !buf) return;
            const bool ok = codec_->decode(*buf, [&](std::string_view frame) {
                handlePeerFrame(p, frame);
            });
            if (!ok) {
                failAllPending(p, bh_net::ClientError::ProtocolError);
                if (p->conn) p->conn->forceClose();
            }
        });
        peer->client->connect();
    });
}

void ClusterRpc::sendRawToPeer(const std::shared_ptr<PeerSession>& peer,
                               std::shared_ptr<const PooledString> encoded) {
    if (!peer || !encoded || peer->closed.load(std::memory_order_acquire)) return;
    if (peer->connected.load(std::memory_order_acquire)) {
        loop_->runInLoop([peer, encoded = std::move(encoded)] {
            if (peer->conn && peer->conn->connected()) {
                peer->conn->send(encoded->data(), encoded->size());
            }
        });
        return;
    }
    {
        SmartLock::Guard lock(peer->mu);
        if (peer->queued.size() < config_.maxPendingCallsPerNode) {
            peer->queued.push_back(std::move(encoded));
        }
    }
    ensurePeerConnected(peer);
}

void ClusterRpc::failAllPending(const std::shared_ptr<PeerSession>& peer, bh_net::ClientError err) {
    std::vector<PendingState> waiters;
    std::deque<std::shared_ptr<const PooledString>> dropped;
    {
        SmartLock::Guard lock(peer->mu);
        waiters.reserve(peer->pending.size());
        for (auto& [_, state] : peer->pending) {
            waiters.push_back(std::move(state));
        }
        peer->pending.clear();
        dropped.swap(peer->queued);
    }
    for (auto& state : waiters) {
        state->tryComplete(bh_net::ClientResult<RpcMessage>::fail(err));
    }
}

void ClusterRpc::handlePeerFrame(const std::shared_ptr<PeerSession>& peer, std::string_view frame) {
    const auto decoded = decodeClusterFrame(frame);
    if (!decoded.valid) return;
    registry_.markHeartbeat(peer->targetNodeId);

    if ((decoded.header.flags & kFlagResponse) != 0) {
        PendingState waiter;
        {
            SmartLock::Guard lock(peer->mu);
            if (auto it = peer->pending.find(decoded.header.seqId); it != peer->pending.end()) {
                waiter = std::move(it->second);
                peer->pending.erase(it);
            }
        }
        if (waiter) {
            RpcMessage msg;
            msg.header = decoded.header;
            msg.payload = PooledString(decoded.payload, BlockMemPool::global());
            const auto err = (decoded.header.flags & kFlagError) != 0
                                 ? bh_net::ClientError::ProtocolError
                                 : bh_net::ClientError::Ok;
            waiter->tryComplete(bh_net::ClientResult<RpcMessage>{err, std::move(msg)});
        }
    }
}

void ClusterRpc::handleServerPacket(const bh_net::ChannelPtr& ch, std::string_view frame) {
    const auto decoded = decodeClusterFrame(frame);
    if (!decoded.valid) return;

    if (decoded.header.msgType == kMsgNodeHello) {
        std::string remoteId;
        NodeRole remoteRole = NodeRole::Both;
        if (decodeNodeHello(decoded.payload, remoteId, remoteRole)) {
            {
                SmartLock::Guard lock(connPeerMu_);
                connToNodeId_[ch->id()] = remoteId;
            }
            registry_.markHeartbeat(remoteId);
        }
        return;
    }

    if (decoded.header.msgType == kMsgPing) {
        RpcHeader pong;
        pong.flags = kFlagResponse;
        pong.msgType = kMsgPong;
        pong.seqId = decoded.header.seqId;
        pong.traceId = decoded.header.traceId;
        auto wire = encodeClusterFrame(pong, decoded.payload);
        ch->send(wire.view(), true);
        return;
    }

    std::string fromNode;
    {
        SmartLock::Guard lock(connPeerMu_);
        if (auto it = connToNodeId_.find(ch->id()); it != connToNodeId_.end()) {
            fromNode = it->second;
        }
    }
    if (!fromNode.empty()) registry_.markHeartbeat(fromNode);

    if ((decoded.header.flags & kFlagRequest) != 0) {
        RequestHandler handler;
        {
            handlerLock_.readLock();
            if (auto it = reqHandlers_.find(decoded.header.msgType); it != reqHandlers_.end()) {
                handler = it->second;
            }
            handlerLock_.readUnlock();
        }
        std::weak_ptr<bh_net::IMessageChannel> weakCh = ch;
        const auto seqId = decoded.header.seqId;
        const auto msgType = decoded.header.msgType;
        const auto traceId = decoded.header.traceId;
        ReplyFn reply = [weakCh, seqId, msgType, traceId](bool ok, std::string_view body) {
            auto target = weakCh.lock();
            if (!target || !target->isOpen()) return;
            RpcHeader rh;
            rh.flags = ok ? kFlagResponse : static_cast<std::uint8_t>(kFlagResponse | kFlagError);
            rh.msgType = msgType;
            rh.seqId = seqId;
            rh.traceId = traceId;
            auto encoded = encodeClusterFrame(rh, body);
            target->send(encoded.view(), true);
        };
        if (handler) {
            handler(fromNode, decoded.header, decoded.payload, std::move(reply));
        } else {
            reply(false, "unknown msgType");
        }
        return;
    }

    NotifyHandler notifyHandler;
    {
        handlerLock_.readLock();
        if (auto it = notifyHandlers_.find(decoded.header.msgType); it != notifyHandlers_.end()) {
            notifyHandler = it->second;
        }
        handlerLock_.readUnlock();
    }
    if (notifyHandler) {
        notifyHandler(fromNode, decoded.header, decoded.payload);
    }
}

bh_net::ClientAwaitable<RpcMessage> ClusterRpc::call(const std::string& targetNodeId,
                                                     std::uint16_t msgType,
                                                     std::string_view payload,
                                                     std::uint64_t traceId,
                                                     std::chrono::milliseconds timeout) {
    auto state = make_segmented_shared<bh_net::ClientOpState<RpcMessage>>();
    if (stopping_.load(std::memory_order_acquire)) {
        state->tryComplete(bh_net::ClientResult<RpcMessage>::fail(bh_net::ClientError::ConnectionClosed));
        return bh_net::ClientAwaitable<RpcMessage>(std::move(state));
    }
    auto peer = getOrCreatePeer(targetNodeId);
    if (!peer || !registry_.findNode(targetNodeId)) {
        state->tryComplete(bh_net::ClientResult<RpcMessage>::fail(bh_net::ClientError::ConnectFailed));
        return bh_net::ClientAwaitable<RpcMessage>(std::move(state));
    }

    const std::uint64_t seqId = nextSeqId_.fetch_add(1, std::memory_order_relaxed);
    {
        SmartLock::Guard lock(peer->mu);
        if (peer->pending.size() >= config_.maxPendingCallsPerNode) {
            state->tryComplete(bh_net::ClientResult<RpcMessage>::fail(bh_net::ClientError::Overloaded));
            return bh_net::ClientAwaitable<RpcMessage>(std::move(state));
        }
        peer->pending.try_emplace(seqId, state);
    }

    const auto effectiveTimeout = timeout.count() > 0 ? timeout : config_.defaultTimeout;
    const double sec = std::max(0.001, std::chrono::duration<double>(effectiveTimeout).count());
    std::weak_ptr<PeerSession> weakPeer = peer;
    loop_->runAfter(sec, [weakPeer, seqId, state] {
        if (auto p = weakPeer.lock()) {
            SmartLock::Guard lock(p->mu);
            p->pending.erase(seqId);
        }
        state->tryComplete(bh_net::ClientResult<RpcMessage>::fail(bh_net::ClientError::Timeout));
    });

    RpcHeader hdr;
    hdr.flags = kFlagRequest;
    hdr.msgType = msgType;
    hdr.seqId = seqId;
    hdr.traceId = traceId;
    auto inner = encodeClusterFrame(hdr, payload);
    auto wire = make_segmented_shared<PooledString>(codec_->encode(inner.view()));
    sendRawToPeer(peer, std::move(wire));
    return bh_net::ClientAwaitable<RpcMessage>(std::move(state));
}

bool ClusterRpc::notify(const std::string& targetNodeId,
                        std::uint16_t msgType,
                        std::string_view payload,
                        std::uint64_t traceId) {
    if (stopping_.load(std::memory_order_acquire)) return false;
    auto peer = getOrCreatePeer(targetNodeId);
    if (!peer || !registry_.findNode(targetNodeId)) return false;

    RpcHeader hdr;
    hdr.flags = kFlagOneWay;
    hdr.msgType = msgType;
    hdr.seqId = nextSeqId_.fetch_add(1, std::memory_order_relaxed);
    hdr.traceId = traceId;
    auto inner = encodeClusterFrame(hdr, payload);
    auto wire = make_segmented_shared<PooledString>(codec_->encode(inner.view()));
    sendRawToPeer(peer, std::move(wire));
    return true;
}

std::size_t ClusterRpc::broadcastNodes(const std::vector<std::string>& targetNodeIds,
                                       std::uint16_t msgType,
                                       std::string_view payload,
                                       std::uint64_t traceId) {
    if (stopping_.load(std::memory_order_acquire) || targetNodeIds.empty()) return 0;
    RpcHeader hdr;
    hdr.flags = kFlagOneWay;
    hdr.msgType = msgType;
    hdr.seqId = nextSeqId_.fetch_add(1, std::memory_order_relaxed);
    hdr.traceId = traceId;
    auto inner = encodeClusterFrame(hdr, payload);
    auto sharedWire = make_segmented_shared<PooledString>(codec_->encode(inner.view()));

    std::size_t sent = 0;
    for (const auto& id : targetNodeIds) {
        if (id == config_.nodeId) continue;
        auto peer = getOrCreatePeer(id);
        if (!peer || !registry_.findNode(id)) continue;
        sendRawToPeer(peer, sharedWire);
        ++sent;
    }
    return sent;
}

// ---------- SessionRouter ----------

SessionRouter::SessionRouter(ClusterRpc& rpc,
                             IRouteStore& store,
                             bh_net::ConnectionHub& localHub,
                             SessionRouterConfig cfg)
    : rpc_(rpc), store_(store), localHub_(localHub), config_(cfg) {}

void SessionRouter::installHandlers() {
    rpc_.onNotify(kMsgUserPush, [this](const std::string&, const RpcHeader&, std::string_view payload) {
        std::uint64_t uid = 0;
        bool binary = true;
        std::string_view body;
        if (!decodeUserPush(payload, uid, binary, body)) return;
        auto shared = bh_net::ConnectionHub::makeSharedPayload(body);
        localHub_.sendToUser(uid, std::move(shared), binary);
    });

    rpc_.onNotify(kMsgRoomBroadcast, [this](const std::string&, const RpcHeader&, std::string_view payload) {
        std::string_view roomId;
        bool binary = true;
        std::uint64_t excludeConnId = 0;
        std::string_view body;
        if (!decodeRoomBroadcast(payload, roomId, binary, excludeConnId, body)) return;
        auto shared = bh_net::ConnectionHub::makeSharedPayload(body);
        localHub_.broadcastRoom(roomId, std::move(shared), binary, excludeConnId);
    });

    rpc_.onNotify(kMsgKickUser, [this](const std::string&, const RpcHeader&, std::string_view payload) {
        std::uint64_t uid = 0;
        std::uint64_t connId = 0;
        std::string_view reason;
        if (!decodeKickUser(payload, uid, connId, reason)) return;
        if (auto ch = localHub_.findChannel(connId)) {
            ch->close();
        }
        localHub_.unbindUser(uid, connId);
        invalidateCache(uid);
    });
}

BindResult SessionRouter::bindLocalUser(std::uint64_t userId,
                                        const bh_net::ChannelPtr& channel,
                                        std::uint64_t sessionVersion) {
    BindResult result;
    if (!channel) return result;
    UserLocation loc;
    loc.gatewayId = rpc_.nodeId();
    loc.connId = channel->id();
    loc.sessionVersion = sessionVersion;
    loc.updatedAtMs = NodeRegistry::currentEpochMs();
    result = store_.bindUser(userId, loc);
    if (!result.ok) return result;

    localHub_.bindUser(userId, channel);
    putCache(userId, loc);

    if (result.displaced.has_value()) {
        const auto& old = *result.displaced;
        if (old.gatewayId == rpc_.nodeId()) {
            if (auto oldCh = localHub_.findChannel(old.connId)) oldCh->close();
            localHub_.unbindUser(userId, old.connId);
        } else {
            auto kickPayload = encodeKickUser(userId, old.connId, "logged in elsewhere");
            rpc_.notify(old.gatewayId, kMsgKickUser, kickPayload.view());
        }
    }
    return result;
}

bool SessionRouter::unbindLocalUser(std::uint64_t userId, std::uint64_t connId) {
    localHub_.unbindUser(userId, connId);
    invalidateCache(userId);
    return store_.unbindUser(userId, connId);
}

void SessionRouter::invalidateCache(std::uint64_t userId) {
    auto& shard = cache_[userId & (kCacheShards - 1)];
    SmartLock::Guard lock(shard.mu);
    shard.entries.erase(userId);
}

void SessionRouter::putCache(std::uint64_t userId, const UserLocation& loc) {
    auto& shard = cache_[userId & (kCacheShards - 1)];
    SmartLock::Guard lock(shard.mu);
    shard.entries[userId] = CacheEntry{loc, NodeRegistry::currentEpochMs() + config_.cacheTtlMs};
}

std::optional<UserLocation> SessionRouter::lookupUser(std::uint64_t userId, bool bypassCache) {
    const auto nowMs = NodeRegistry::currentEpochMs();
    if (!bypassCache) {
        auto& shard = cache_[userId & (kCacheShards - 1)];
        SmartLock::Guard lock(shard.mu);
        if (auto it = shard.entries.find(userId); it != shard.entries.end() && nowMs < it->second.expireAtMs) {
            return it->second.loc;
        }
    }
    auto loc = store_.findUser(userId);
    if (loc) putCache(userId, *loc);
    return loc;
}

bool SessionRouter::sendToUser(std::uint64_t userId,
                               std::shared_ptr<const PooledString> payload,
                               bool binary,
                               std::uint64_t traceId) {
    if (!payload) return false;
    // Fast path: user is connected to THIS gateway.
    if (localHub_.sendToUser(userId, payload, binary) > 0) {
        return true;
    }
    for (int attempt = 0; attempt < 2; ++attempt) {
        const auto loc = lookupUser(userId, attempt > 0);
        if (!loc || loc->gatewayId == rpc_.nodeId()) return false;
        auto body = encodeUserPush(userId, binary, payload->view());
        if (rpc_.notify(loc->gatewayId, kMsgUserPush, body.view(), traceId)) {
            return true;
        }
        invalidateCache(userId);
    }
    return false;
}

std::size_t SessionRouter::broadcastRoom(std::string_view roomId,
                                         const std::vector<std::string>& remoteGatewayIds,
                                         std::shared_ptr<const PooledString> payload,
                                         bool binary,
                                         std::uint64_t excludeConnId,
                                         std::uint64_t traceId) {
    if (!payload || roomId.empty()) return 0;
    std::size_t count = localHub_.broadcastRoom(roomId, payload, binary, excludeConnId);
    if (!remoteGatewayIds.empty()) {
        auto body = encodeRoomBroadcast(roomId, binary, excludeConnId, payload->view());
        count += rpc_.broadcastNodes(remoteGatewayIds, kMsgRoomBroadcast, body.view(), traceId);
    }
    return count;
}

}  // namespace bh_cluster
