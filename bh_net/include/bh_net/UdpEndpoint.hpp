#pragma once
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#ifdef BH_HTTP_ENABLE_JSON
#include "bh_net/Json.hpp"
#endif

#include <trantor/net/EventLoop.h>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <netinet/in.h>
#include <sys/socket.h>
#endif

namespace bh_net {

struct UdpPeer {
    sockaddr_storage storage{};
    socklen_t length = 0;

    static UdpPeer fromIpPort(std::string_view ip, std::uint16_t port);
    std::string ip() const;
    PooledString ip(BlockMemPool& pool) const;
    std::string toIpPort() const;
    std::uint16_t port() const noexcept;
    std::uint64_t shardKey(std::uint16_t localPort) const noexcept;
};

class UdpEndpoint;

struct UdpHandlers {
    std::function<void(UdpEndpoint&, const UdpPeer&, std::string_view)> onDatagram;
#ifdef BH_HTTP_ENABLE_JSON
    std::function<void(UdpEndpoint&, const UdpPeer&, json::Document)> onJson;
#endif
};

// Non-blocking UDP socket hosted directly on a trantor::EventLoop (cross-platform POSIX/Win32).
// Serves both traditional UDP protocols (IM heartbeat/voice/game) and future QUIC/HTTP3 transport.
class UdpEndpoint {
public:
    UdpEndpoint(trantor::EventLoop* loop,
                std::string host,
                std::uint16_t port,
                UdpHandlers handlers,
                std::size_t maxDatagramBytes = 65507);
    ~UdpEndpoint();

    UdpEndpoint(const UdpEndpoint&) = delete;
    UdpEndpoint& operator=(const UdpEndpoint&) = delete;

    void start();
    void stopReading();
    void stop();

    bool sendTo(const UdpPeer& peer, std::string_view payload) noexcept;
#ifdef BH_HTTP_ENABLE_JSON
    template<class Value>
    bool sendJson(const UdpPeer& peer, const Value* value) {
        json::Encoded bytes(value);
        return bytes && sendTo(peer, bytes.view());
    }
#endif
    std::uint16_t boundPort() const noexcept;

private:
    struct Impl;
    SegmentedUniquePtr<Impl> impl_;
};

}  // namespace bh_net
