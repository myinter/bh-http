#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include "bh_net/UdpEndpoint.hpp"

#include <trantor/net/Channel.h>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include <cstring>
#include <array>
#include <future>
#include <stdexcept>
#include <vector>

#ifdef _WIN32
#else
#include <arpa/inet.h>
#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#endif

namespace bh_net {

namespace {

#ifdef _WIN32
using SocketFd = SOCKET;
constexpr SocketFd kInvalidFd = INVALID_SOCKET;
void closeSocket(SocketFd fd) { ::closesocket(fd); }
bool setNonBlocking(SocketFd fd) {
    u_long mode = 1;
    return ::ioctlsocket(fd, FIONBIO, &mode) == 0;
}
#else
using SocketFd = int;
constexpr SocketFd kInvalidFd = -1;
void closeSocket(SocketFd fd) { ::close(fd); }
bool setNonBlocking(SocketFd fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) return false;
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}
#endif

}  // namespace

UdpPeer UdpPeer::fromIpPort(std::string_view ip, std::uint16_t port) {
    UdpPeer result{};
    PooledString text(ip.empty() ? "0.0.0.0" : ip, BlockMemPool::threadLocal());
    if (ip.find(':') != ip.npos) {
        auto& addr = reinterpret_cast<sockaddr_in6&>(result.storage);
        addr.sin6_family = AF_INET6;
        addr.sin6_port = htons(port);
        result.length = sizeof(addr);
        if (::inet_pton(AF_INET6, text.c_str(), &addr.sin6_addr) != 1)
            throw std::invalid_argument(("Invalid IPv6 bind address: " + text).c_str());
    } else {
        auto& addr = reinterpret_cast<sockaddr_in&>(result.storage);
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        result.length = sizeof(addr);
        if (::inet_pton(AF_INET, text.c_str(), &addr.sin_addr) != 1)
            throw std::invalid_argument(("Invalid IPv4 bind address: " + text).c_str());
    }
#ifdef __APPLE__
    result.storage.ss_len = static_cast<uint8_t>(result.length);
#endif
    return result;
}

// Do not hash sockaddr padding or IPv6 traffic class / flow label.
std::uint64_t UdpPeer::shardKey(std::uint16_t localPort) const noexcept {
    std::uint64_t key = localPort;
    auto mix = [&](const auto& value) {
        const auto* bytes = reinterpret_cast<const unsigned char*>(&value);
        for (std::size_t i = 0; i < sizeof(value); ++i)
            key = (key ^ bytes[i]) * 1099511628211ULL;
    };
    mix(storage.ss_family);
    mix(port());
    if (storage.ss_family == AF_INET6) {
        const auto& addr = reinterpret_cast<const sockaddr_in6&>(storage);
        mix(addr.sin6_addr);
        mix(addr.sin6_scope_id);
    } else {
        mix(reinterpret_cast<const sockaddr_in&>(storage).sin_addr);
    }
    return key ^ (key >> 32);
}

std::string UdpPeer::ip() const {
    char buf[INET6_ADDRSTRLEN]{};
    if (storage.ss_family == AF_INET)
        ::inet_ntop(AF_INET, &reinterpret_cast<const sockaddr_in&>(storage).sin_addr, buf, sizeof(buf));
    else if (storage.ss_family == AF_INET6)
        ::inet_ntop(AF_INET6, &reinterpret_cast<const sockaddr_in6&>(storage).sin6_addr, buf, sizeof(buf));
    return buf;
}

PooledString UdpPeer::ip(BlockMemPool& pool) const {
    std::array<char, INET6_ADDRSTRLEN> buf{};
    if (storage.ss_family == AF_INET)
        ::inet_ntop(AF_INET, &reinterpret_cast<const sockaddr_in&>(storage).sin_addr, buf.data(), buf.size());
    else if (storage.ss_family == AF_INET6)
        ::inet_ntop(AF_INET6, &reinterpret_cast<const sockaddr_in6&>(storage).sin6_addr, buf.data(), buf.size());
    return PooledString(buf.data(), pool);
}

std::string UdpPeer::toIpPort() const {
    auto host = ip();
    if (host.empty()) return {};
    if (storage.ss_family == AF_INET6) host = "[" + host + "]";
    return host + ":" + std::to_string(port());
}

std::uint16_t UdpPeer::port() const noexcept {
    if (storage.ss_family == AF_INET) {
        return ntohs(reinterpret_cast<const sockaddr_in*>(&storage)->sin_port);
    }
    if (storage.ss_family == AF_INET6) {
        return ntohs(reinterpret_cast<const sockaddr_in6*>(&storage)->sin6_port);
    }
    return 0;
}

struct UdpEndpoint::Impl {
    trantor::EventLoop* loop = nullptr;
    std::string host;
    std::uint16_t requestedPort = 0;
    std::uint16_t boundPort = 0;
    UdpHandlers handlers;
    PooledVector<char> recvBuf{BlockMemPool::global()};
    SocketFd fd = kInvalidFd;
    std::shared_ptr<trantor::Channel> channel;
    bool started = false;

    void handleRead(UdpEndpoint& owner) {
        constexpr std::size_t kMaxDatagramsPerTurn = 64;
        for (std::size_t count = 0; count < kMaxDatagramsPerTurn; ++count) {
            UdpPeer peer;
            peer.length = sizeof(peer.storage);
            const auto received = ::recvfrom(
                fd,
                recvBuf.data(),
                static_cast<int>(recvBuf.size()),
                0,
                reinterpret_cast<sockaddr*>(&peer.storage),
                &peer.length);
            if (received < 0) {
#ifdef _WIN32
                const int err = ::WSAGetLastError();
                if (err == WSAEWOULDBLOCK) break;
#else
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
#endif
                break;
            }
#ifdef BH_HTTP_ENABLE_JSON
            if (handlers.onJson) {
                // The extra byte detects truncation, including a valid JSON prefix.
                const auto length = static_cast<std::size_t>(received);
                if (length < recvBuf.size())
                    handlers.onJson(owner, peer, json::parse({recvBuf.data(), length}));
                continue;
            }
#endif
            if (handlers.onDatagram) {
                handlers.onDatagram(
                    owner, peer, std::string_view(recvBuf.data(), static_cast<std::size_t>(received)));
            }
        }
    }
};

UdpEndpoint::UdpEndpoint(trantor::EventLoop* loop,
                         std::string host,
                         std::uint16_t port,
                         UdpHandlers handlers,
                         std::size_t maxDatagramBytes)
    : impl_(make_segmented_unique<Impl>()) {
    impl_->loop = loop;
    impl_->host = std::move(host);
    impl_->requestedPort = port;
    impl_->handlers = std::move(handlers);
    if (!maxDatagramBytes) maxDatagramBytes = 65507;
#ifdef BH_HTTP_ENABLE_JSON
    if (impl_->handlers.onJson) {
        if (maxDatagramBytes > 65535) throw std::invalid_argument("Invalid UDP message limit");
        ++maxDatagramBytes;
    }
#endif
    impl_->recvBuf.resize(maxDatagramBytes);
}

UdpEndpoint::~UdpEndpoint() { stop(); }

void UdpEndpoint::start() {
    if (!impl_ || impl_->started || !impl_->loop) return;

    auto addr = UdpPeer::fromIpPort(impl_->host, impl_->requestedPort);
    SocketFd sock = ::socket(addr.storage.ss_family, SOCK_DGRAM, 0);
    if (sock == kInvalidFd) {
        throw std::runtime_error("Failed to create UDP socket");
    }

    int opt = 1;
    ::setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&opt), sizeof(opt));
#ifdef SO_REUSEPORT
    ::setsockopt(sock, SOL_SOCKET, SO_REUSEPORT, reinterpret_cast<const char*>(&opt), sizeof(opt));
#endif
    if (!setNonBlocking(sock) ||
        ::bind(sock, reinterpret_cast<const sockaddr*>(&addr.storage), addr.length) != 0) {
        closeSocket(sock);
        throw std::runtime_error("Failed to bind UDP socket");
    }

    UdpPeer actual{};
    actual.length = sizeof(actual.storage);
    if (::getsockname(sock, reinterpret_cast<sockaddr*>(&actual.storage), &actual.length) == 0)
        impl_->boundPort = actual.port();

    impl_->fd = sock;
    impl_->started = true;
    impl_->channel = make_segmented_shared<trantor::Channel>(impl_->loop, static_cast<int>(sock));
    impl_->channel->setReadCallback([this] { impl_->handleRead(*this); });
    impl_->loop->runInLoop([ch = impl_->channel.get()] { ch->enableReading(); });
}

void UdpEndpoint::stopReading() {
    if (!impl_ || !impl_->started) return;
    impl_->started = false;
    if (impl_->channel && impl_->loop) {
        auto ch = std::move(impl_->channel);
        if (impl_->loop->isInLoopThread()) {
            ch->disableAll();
            ch->remove();
            impl_->loop->queueInLoop([ch] {});
        } else {
            std::promise<void> done;
            impl_->loop->runInLoop([ch, &done] {
                ch->disableAll();
                ch->remove();
                done.set_value();
            });
            done.get_future().wait();
        }
    }
}

void UdpEndpoint::stop() {
    if (!impl_) return;
    stopReading();
    if (impl_->fd != kInvalidFd) {
        closeSocket(impl_->fd);
        impl_->fd = kInvalidFd;
    }
}

bool UdpEndpoint::sendTo(const UdpPeer& peer, std::string_view payload) noexcept {
    if (!impl_ || impl_->fd == kInvalidFd || peer.length == 0) return false;
    const auto sent = ::sendto(
        impl_->fd,
        payload.data(),
        static_cast<int>(payload.size()),
        0,
        reinterpret_cast<const sockaddr*>(&peer.storage),
        peer.length);
    return sent == static_cast<decltype(sent)>(payload.size());
}

std::uint16_t UdpEndpoint::boundPort() const noexcept {
    return impl_ ? impl_->boundPort : 0;
}

}  // namespace bh_net
