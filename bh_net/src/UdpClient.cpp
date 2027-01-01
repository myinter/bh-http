#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/HPContainer/PooledDeque.hpp>
#include "bh_net/UdpClient.hpp"

#include <trantor/net/Channel.h>

#include <atomic>
#include <deque>
#include <vector>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace bh_net {

namespace {
#ifdef _WIN32
using SocketFd = SOCKET;
constexpr SocketFd kInvalidFd = INVALID_SOCKET;
void closeFd(SocketFd fd) { ::closesocket(fd); }
void setNonBlocking(SocketFd fd) {
    u_long mode = 1;
    ::ioctlsocket(fd, FIONBIO, &mode);
}
#else
using SocketFd = int;
constexpr SocketFd kInvalidFd = -1;
void closeFd(SocketFd fd) { ::close(fd); }
void setNonBlocking(SocketFd fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}
#endif
}  // namespace

struct UdpClient::Impl : std::enable_shared_from_this<Impl> {
    trantor::EventLoop* loop = nullptr;
    UdpPeer peer;
    std::size_t maxDatagramBytes = 65507;
    SocketFd fd = kInvalidFd;
    SegmentedUniquePtr<trantor::Channel> channel;
    PooledVector<char> recvBuf{BlockMemPool::global()};
    std::atomic<bool> closed{false};

    SmartLock mu;
    PooledDeque<std::shared_ptr<ClientOpState<PooledString>>> waiters;

    Impl(trantor::EventLoop* l, std::string_view host, std::uint16_t port, std::size_t maxBytes)
        : loop(l), peer(UdpPeer::fromIpPort(host, port)), maxDatagramBytes(maxBytes), recvBuf(BlockMemPool::global(), maxBytes) {}

    bool ensureSocketOnLoop() {
        if (fd != kInvalidFd) return true;
        if (closed.load(std::memory_order_relaxed)) return false;
        const int family = peer.storage.ss_family == AF_INET6 ? AF_INET6 : AF_INET;
        fd = ::socket(family, SOCK_DGRAM, 0);
        if (fd == kInvalidFd) return false;
        setNonBlocking(fd);

        channel = make_segmented_unique<trantor::Channel>(loop, static_cast<int>(fd));
        std::weak_ptr<Impl> weak = shared_from_this();
        channel->setReadCallback([weak]() {
            auto self = weak.lock();
            if (!self) return;
            for (;;) {
                sockaddr_storage src{};
                socklen_t srcLen = sizeof(src);
                const auto n = ::recvfrom(self->fd, self->recvBuf.data(),
#ifdef _WIN32
                                          static_cast<int>(self->recvBuf.size()),
#else
                                          self->recvBuf.size(),
#endif
                                          0, reinterpret_cast<sockaddr*>(&src), &srcLen);
                if (n <= 0) break;
                PooledString data(std::string_view(self->recvBuf.data(), static_cast<std::size_t>(n)),
                                  BlockMemPool::global());
                std::shared_ptr<ClientOpState<PooledString>> waiter;
                {
                    SmartLock::Guard lock(self->mu);
                    while (!self->waiters.empty()) {
                        auto candidate = std::move(self->waiters.front());
                        self->waiters.pop_front();
                        if (!candidate->isCompleted()) {
                            waiter = std::move(candidate);
                            break;
                        }
                    }
                }
                if (waiter) {
                    waiter->tryComplete(ClientResult<PooledString>::ok(std::move(data)));
                }
            }
        });
        channel->enableReading();
        return true;
    }

    bool sendOnLoop(std::string_view datagram) {
        if (!ensureSocketOnLoop()) return false;
        const auto sent = ::sendto(fd, datagram.data(),
#ifdef _WIN32
                                   static_cast<int>(datagram.size()),
#else
                                   datagram.size(),
#endif
                                   0, reinterpret_cast<const sockaddr*>(&peer.storage), peer.length);
        return sent == static_cast<decltype(sent)>(datagram.size());
    }
};

UdpClient::UdpClient(trantor::EventLoop* loop, std::string host, std::uint16_t port, std::size_t maxDatagramBytes)
    : impl_(make_segmented_shared<Impl>(loop, host, port, maxDatagramBytes)) {}

UdpClient::~UdpClient() { close(); }

bool UdpClient::send(std::string_view datagram) {
    if (impl_->closed.load(std::memory_order_relaxed)) return false;
    PooledString copy(datagram, BlockMemPool::global());
    auto self = impl_;
    self->loop->runInLoop([self, data = std::move(copy)]() { (void)self->sendOnLoop(data.view()); });
    return true;
}

ClientAwaitable<PooledString> UdpClient::request(std::string_view datagram,
                                                 std::chrono::milliseconds timeout) {
    auto state = make_segmented_shared<ClientOpState<PooledString>>();
    auto self = impl_;
    PooledString copy(datagram, BlockMemPool::global());
    return ClientAwaitable<PooledString>(
        state, [self, data = std::move(copy), timeout](std::shared_ptr<ClientOpState<PooledString>> st) {
            self->loop->runInLoop([self, data, timeout, st]() {
                if (self->closed.load(std::memory_order_relaxed)) {
                    st->tryComplete(ClientResult<PooledString>::fail(ClientError::Cancelled));
                    return;
                }
                {
                    SmartLock::Guard lock(self->mu);
                    self->waiters.push_back(st);
                }
                if (!self->sendOnLoop(data.view())) {
                    {
                        SmartLock::Guard lock(self->mu);
                        self->waiters.eraseValue(st);
                    }
                    st->tryComplete(ClientResult<PooledString>::fail(ClientError::ConnectFailed));
                    return;
                }
                if (timeout.count() > 0) {
                    const double sec = std::chrono::duration<double>(timeout).count();
                    st->armDeadline(self->loop, sec, [st, weak = self->weak_from_this()]() {
                        if (auto owner = weak.lock()) {
                            SmartLock::Guard lock(owner->mu);
                            if (!owner->waiters.eraseValue(st)) return;
                        }
                        st->tryComplete(ClientResult<PooledString>::fail(ClientError::Timeout));
                    });
                }
            });
        });
}

void UdpClient::close() {
    if (impl_->closed.exchange(true, std::memory_order_acq_rel)) return;
    PooledDeque<std::shared_ptr<ClientOpState<PooledString>>> pending;
    {
        SmartLock::Guard lock(impl_->mu);
        pending.swap(impl_->waiters);
    }
    for (auto& w : pending) w->tryComplete(ClientResult<PooledString>::fail(ClientError::ConnectionClosed));

    auto self = impl_;
    if (self->loop) {
        self->loop->runInLoop([self]() {
            if (self->channel) {
                self->channel->disableAll();
                self->channel->remove();
                self->channel.reset();
            }
            if (self->fd != kInvalidFd) {
                closeFd(self->fd);
                self->fd = kInvalidFd;
            }
        });
    }
}

}  // namespace bh_net
