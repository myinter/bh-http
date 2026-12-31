#pragma once

#include "ClusterFrame.hpp"
#include "NodeRegistry.hpp"

#include "bh_net/ClientTypes.hpp"
#include "bh_net/TcpEndpoint.hpp"

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>
#include <trantor/net/EventLoop.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace bh_cluster {

struct ClusterRpcConfig {
    std::string nodeId;
    NodeRole role = NodeRole::Both;
    std::string listenHost = "127.0.0.1";
    std::uint16_t listenPort = 0;
    std::size_t ioThreads = 2;
    std::size_t maxFrameBytes = 4 * 1024 * 1024;
    std::size_t maxPendingCallsPerNode = 16384;
    std::chrono::milliseconds defaultTimeout{3000};
    std::chrono::milliseconds connectTimeout{3000};
};

// Coroutine-native multiplexed long-connection RPC built directly on
// bh_net::TcpEndpoint + bh_net::TcpClient + bh_net::LengthFieldCodec + ClientAwaitable.
class ClusterRpc {
public:
    using ReplyFn = std::function<void(bool ok, std::string_view reply)>;
    using RequestHandler = std::function<void(const std::string& fromNode,
                                              const RpcHeader& hdr,
                                              std::string_view payload,
                                              ReplyFn reply)>;
    using NotifyHandler = std::function<void(const std::string& fromNode,
                                             const RpcHeader& hdr,
                                             std::string_view payload)>;

    ClusterRpc(trantor::EventLoop* loop, ClusterRpcConfig cfg, NodeRegistry& registry);
    ~ClusterRpc();

    ClusterRpc(const ClusterRpc&) = delete;
    ClusterRpc& operator=(const ClusterRpc&) = delete;

    void onRequest(std::uint16_t msgType, RequestHandler handler);
    void onNotify(std::uint16_t msgType, NotifyHandler handler);

    void start();
    void stop();
    std::uint16_t boundPort() const noexcept;
    const std::string& nodeId() const noexcept { return config_.nodeId; }
    NodeRole role() const noexcept { return config_.role; }

    // Async multiplexed RPC call (suspends coroutine until reply, timeout, or disconnect).
    bh_net::ClientAwaitable<RpcMessage> call(const std::string& targetNodeId,
                                             std::uint16_t msgType,
                                             std::string_view payload,
                                             std::uint64_t traceId = 0,
                                             std::chrono::milliseconds timeout = {});

    // One-way fire-and-forget notification (zero PendingCall tracking).
    bool notify(const std::string& targetNodeId,
                std::uint16_t msgType,
                std::string_view payload,
                std::uint64_t traceId = 0);

    // Single-encode shared-buffer fan-out notification to multiple nodes.
    std::size_t broadcastNodes(const std::vector<std::string>& targetNodeIds,
                               std::uint16_t msgType,
                               std::string_view payload,
                               std::uint64_t traceId = 0);

private:
    struct PeerSession;
    using PendingState = std::shared_ptr<bh_net::ClientOpState<RpcMessage>>;

    std::shared_ptr<PeerSession> getOrCreatePeer(const std::string& targetNodeId);
    void ensurePeerConnected(const std::shared_ptr<PeerSession>& peer);
    void handleServerPacket(const bh_net::ChannelPtr& ch, std::string_view frame);
    void handlePeerFrame(const std::shared_ptr<PeerSession>& peer, std::string_view frame);
    void failAllPending(const std::shared_ptr<PeerSession>& peer, bh_net::ClientError err);
    void sendRawToPeer(const std::shared_ptr<PeerSession>& peer,
                       std::shared_ptr<const PooledString> encoded);

    trantor::EventLoop* loop_;
    ClusterRpcConfig config_;
    NodeRegistry& registry_;
    std::shared_ptr<bh_net::ICodec> codec_;
    SegmentedUniquePtr<bh_net::TcpEndpoint> server_;

    std::atomic<std::uint64_t> nextSeqId_{1};
    std::atomic<bool> stopping_{false};

    mutable RWSmartLock handlerLock_;
    PooledHashMap<std::uint16_t, RequestHandler> reqHandlers_{BlockMemPool::global()};
    PooledHashMap<std::uint16_t, NotifyHandler> notifyHandlers_{BlockMemPool::global()};

    mutable SmartLock connPeerMu_;
    PooledHashMap<std::uint64_t, std::string> connToNodeId_{BlockMemPool::global()};

    mutable SmartLock peersMu_;
    PooledHashMap<PooledString, std::shared_ptr<PeerSession>, std::hash<std::string_view>> peers_{
        BlockMemPool::global()};
};

}  // namespace bh_cluster
