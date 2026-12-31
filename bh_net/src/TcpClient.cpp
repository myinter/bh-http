#include <BHCppHPToolKit/HPContainer/PooledDeque.hpp>
#include "bh_net/TcpClient.hpp"

#include <trantor/net/TcpClient.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/utils/MsgBuffer.h>

#include <algorithm>
#include <atomic>
#include <deque>
#include <mutex>
#include <limits>

namespace bh_net {

struct TcpClient::Impl : std::enable_shared_from_this<Impl> {
    trantor::EventLoop* loop = nullptr;
    TcpClientConfig config;
    const bool defaultCodec;
    std::shared_ptr<ICodec> codec;
    std::shared_ptr<trantor::TcpClient> client;
    trantor::TcpConnectionPtr conn;
    std::atomic<bool> connected{false};
    std::atomic<bool> closed{false};

    std::mutex mu;
    std::function<void(PooledString&&)> onMessageCb;
    PooledDeque<std::shared_ptr<ClientOpState<void>>> connectWaiters;
    struct Pending {
        std::shared_ptr<ClientOpState<PooledString>> state;
        std::size_t bytes;
    };
    PooledDeque<Pending> requestWaiters;
    std::size_t pendingCount = 0, pendingBytes = 0;

    Impl(trantor::EventLoop* l, TcpClientConfig cfg, std::shared_ptr<ICodec> c)
        : loop(l),
          config(std::move(cfg)),
          defaultCodec(!c),
          codec(c ? std::move(c) : make_segmented_shared<LengthFieldCodec>(config.maxMessageBytes)) {}

    bool validSize(std::size_t n) const noexcept {
        if (n > config.maxMessageBytes || n >= BlockMemPool::maxBlockBytes) return false;
        const auto& c = *codec;
        if (typeid(c) == typeid(LengthFieldCodec))
            return n <= UINT32_MAX && n <= BlockMemPool::maxBlockBytes - 4;
        if (typeid(c) == typeid(DelimiterCodec))
            return static_cast<const DelimiterCodec&>(c).delimiterSize() <= BlockMemPool::maxBlockBytes - n;
        return true;
    }

    void sendPayload(const std::shared_ptr<const PooledString>& payload) {
        if (!defaultCodec) {
            bh_net::sendEncoded(*conn, *codec, payload->view());
            return;
        }
        const auto n = static_cast<std::uint32_t>(payload->size());
        const char bytes[] = {static_cast<char>(n >> 24), static_cast<char>(n >> 16),
                              static_cast<char>(n >> 8), static_cast<char>(n)};
        auto header = make_segmented_shared<trantor::MsgBuffer>(4);
        header->append(bytes, sizeof(bytes));
        conn->sendBuffers(std::move(header), payload, payload->view());
    }

    void ensureClientOnLoop() {
        if (client || closed.load(std::memory_order_relaxed)) return;
        trantor::InetAddress addr(config.host, config.port);
        client = make_segmented_shared<trantor::TcpClient>(loop, addr, "bh_net_tcp_client");
        if (config.useTls) {
            auto tls = trantor::TLSPolicy::defaultClientPolicy();
            tls->setHostname(config.host);
            tls->setValidate(config.verifyTls);
            client->enableSSL(std::move(tls));
        }
        std::weak_ptr<Impl> weak = shared_from_this();
        client->setConnectionCallback([weak](const trantor::TcpConnectionPtr& c) {
            auto self = weak.lock();
            if (!self) return;
            if (c->connected()) {
                self->conn = c;
                PooledDeque<std::shared_ptr<ClientOpState<void>>> waiters;
                {
                    std::lock_guard<std::mutex> lock(self->mu);
                    if (self->closed.load(std::memory_order_acquire)) return;
                    self->connected.store(true, std::memory_order_release);
                    waiters.swap(self->connectWaiters);
                }
                for (auto& w : waiters) {
                    w->tryComplete(ClientResult<void>::ok());
                }
            } else {
                self->connected.store(false, std::memory_order_release);
                self->conn.reset();
                self->failAllWaiters(ClientError::ConnectionClosed);
            }
        });
        client->setConnectionErrorCallback([weak]() {
            auto self = weak.lock();
            if (!self) return;
            self->connected.store(false, std::memory_order_release);
            self->failAllWaiters(ClientError::ConnectFailed);
        });
        client->setMessageCallback([weak](const trantor::TcpConnectionPtr&, trantor::MsgBuffer* buf) {
            auto self = weak.lock();
            if (!self || !buf) return;
            const bool ok = self->codec->decode(*buf, [&](std::string_view frame) {
                PooledString pooled(frame, BlockMemPool::global());
                std::shared_ptr<ClientOpState<PooledString>> waiter;
                std::function<void(PooledString&&)> pushCb;
                {
                    std::lock_guard<std::mutex> lock(self->mu);
                    if (!self->requestWaiters.empty()) {
                        auto pending = std::move(self->requestWaiters.front());
                        self->requestWaiters.pop_front();
                        --self->pendingCount;
                        self->pendingBytes -= pending.bytes;
                        waiter = std::move(pending.state);
                    }
                    if (!waiter) pushCb = self->onMessageCb;
                }
                if (waiter) {
                    waiter->tryComplete(ClientResult<PooledString>::ok(std::move(pooled)));
                } else if (pushCb) {
                    pushCb(std::move(pooled));
                }
            });
            if (!ok) {
                self->failAllWaiters(ClientError::ProtocolError);
                if (self->conn) self->conn->forceClose();
            }
        });
        client->connect();
    }

    void failAllWaiters(ClientError err) {
        PooledDeque<std::shared_ptr<ClientOpState<void>>> cWaiters;
        PooledDeque<Pending> rWaiters;
        {
            std::lock_guard<std::mutex> lock(mu);
            cWaiters.swap(connectWaiters);
            rWaiters.swap(requestWaiters);
            for (const auto& w : rWaiters) {
                --pendingCount;
                pendingBytes -= w.bytes;
            }
        }
        for (auto& w : cWaiters) w->tryComplete(ClientResult<void>::fail(err));
        for (auto& w : rWaiters) w.state->tryComplete(ClientResult<PooledString>::fail(err));
    }
};

TcpClient::TcpClient(trantor::EventLoop* loop, TcpClientConfig config, std::shared_ptr<ICodec> codec)
    : impl_(make_segmented_shared<Impl>(loop, std::move(config), std::move(codec))) {}

TcpClient::~TcpClient() { close(); }

ClientAwaitable<void> TcpClient::connect() {
    auto state = make_segmented_shared<ClientOpState<void>>();
    if (impl_->connected.load(std::memory_order_acquire)) {
        state->tryComplete(ClientResult<void>::ok());
        return ClientAwaitable<void>(std::move(state));
    }
    auto self = impl_;
    return ClientAwaitable<void>(state, [self](std::shared_ptr<ClientOpState<void>> st) {
        self->loop->runInLoop([self, st]() {
            if (self->closed.load(std::memory_order_relaxed)) {
                st->tryComplete(ClientResult<void>::fail(ClientError::Cancelled));
                return;
            }
            if (self->connected.load(std::memory_order_acquire)) {
                st->tryComplete(ClientResult<void>::ok());
                return;
            }
            {
                std::lock_guard<std::mutex> lock(self->mu);
                if (!self->closed.load(std::memory_order_acquire))
                    self->connectWaiters.push_back(st);
            }
            if (self->closed.load(std::memory_order_acquire)) {
                st->tryComplete(ClientResult<void>::fail(ClientError::Cancelled));
                return;
            }
            self->ensureClientOnLoop();
            if (self->config.connectTimeout.count() > 0) {
                const double sec = std::chrono::duration<double>(self->config.connectTimeout).count();
                st->armDeadline(self->loop, sec, [weak = self->weak_from_this(), op = std::weak_ptr(st)] {
                    auto owner = weak.lock();
                    auto state = op.lock();
                    if (!owner || !state) return;
                    {
                        std::lock_guard<std::mutex> lock(owner->mu);
                        if (!owner->connectWaiters.eraseValue(state)) return;
                    }
                    state->tryComplete(ClientResult<void>::fail(ClientError::Timeout));
                });
            }
        });
    });
}

ClientAwaitable<PooledString> TcpClient::request(std::string_view payload,
                                                 std::chrono::milliseconds timeout) {
    if (!impl_->validSize(payload.size())) return request(std::shared_ptr<const PooledString>{}, timeout);
    return request(PooledString(payload, BlockMemPool::global()), timeout);
}

ClientAwaitable<PooledString> TcpClient::request(PooledString&& payload,
                                                 std::chrono::milliseconds timeout) {
    if (!impl_->validSize(payload.size())) return request(std::shared_ptr<const PooledString>{}, timeout);
    if (&payload.memoryPool() != &BlockMemPool::global())
        return request(payload.view(), timeout);
    return request(make_segmented_shared<PooledString>(std::move(payload)), timeout);
}

ClientAwaitable<PooledString> TcpClient::request(std::shared_ptr<const PooledString> payload,
                                                 std::chrono::milliseconds timeout) {
    auto state = make_segmented_shared<ClientOpState<PooledString>>();
    if (!payload || !impl_->validSize(payload->size())) {
        state->tryComplete(ClientResult<PooledString>::fail(ClientError::InvalidArgument));
        return ClientAwaitable<PooledString>(std::move(state));
    }
    if (&payload->memoryPool() != &BlockMemPool::global())
        payload = make_segmented_shared<PooledString>(payload->view(), BlockMemPool::global());
    auto self = impl_;
    return ClientAwaitable<PooledString>(
        state, [self, payload = std::move(payload), timeout](std::shared_ptr<ClientOpState<PooledString>> st) {
            const auto bytes = payload->size();
            if (bytes > self->config.maxMessageBytes ||
                (self->defaultCodec && bytes > std::numeric_limits<std::uint32_t>::max())) {
                st->tryComplete(ClientResult<PooledString>::fail(ClientError::InvalidArgument));
                return;
            }
            bool accepted = false;
            {
                std::lock_guard<std::mutex> lock(self->mu);
                if (self->pendingCount < self->config.maxPendingRequests &&
                    bytes <= self->config.maxPendingRequestBytes - self->pendingBytes) {
                    ++self->pendingCount;
                    self->pendingBytes += bytes;
                    accepted = true;
                }
            }
            if (!accepted) {
                st->tryComplete(ClientResult<PooledString>::fail(ClientError::Overloaded));
                return;
            }
            auto submit = [self, payload, timeout, st, bytes]() {
                bool connected = false;
                {
                    std::lock_guard<std::mutex> lock(self->mu);
                    connected = self->connected.load(std::memory_order_acquire) && self->conn &&
                                !self->closed.load(std::memory_order_acquire);
                    if (connected) {
                        try { self->requestWaiters.push_back({st, bytes}); }
                        catch (...) { connected = false; }
                    }
                    if (!connected) {
                        --self->pendingCount;
                        self->pendingBytes -= bytes;
                    }
                }
                if (!connected) {
                    st->tryComplete(ClientResult<PooledString>::fail(ClientError::ConnectionClosed));
                    return;
                }
                try { self->sendPayload(payload); }
                catch (...) {
                    // An encoder or partial send may leave FIFO alignment unknown.
                    self->connected.store(false, std::memory_order_release);
                    self->failAllWaiters(ClientError::ProtocolError);
                    if (self->conn) self->conn->forceClose();
                    return;
                }
                if (timeout.count() > 0) {
                    const double sec = std::chrono::duration<double>(timeout).count();
                    // A long deadline must not keep a closed client or its callbacks alive.
                    st->armDeadline(self->loop, sec, [weak = self->weak_from_this(), op = std::weak_ptr(st)] {
                        auto self = weak.lock();
                        auto st = op.lock();
                        if (!self || !st || st->isCompleted()) return;
                        // Without request IDs a missing response makes every later
                        // response ambiguous. Tear down before resuming callers.
                        self->connected.store(false, std::memory_order_release);
                        auto connection = self->conn;
                        st->tryComplete(ClientResult<PooledString>::fail(ClientError::Timeout));
                        self->failAllWaiters(ClientError::ConnectionClosed);
                        if (connection) connection->forceClose();
                    });
                }
            };
            if (self->loop->isInLoopThread()) return submit();
            try { self->loop->queueInLoop(std::move(submit)); }
            catch (...) {
                {
                    std::lock_guard<std::mutex> lock(self->mu);
                    --self->pendingCount;
                    self->pendingBytes -= bytes;
                }
                st->tryComplete(ClientResult<PooledString>::fail(ClientError::Overloaded));
            }
        });
}

bool TcpClient::send(std::string_view payload) {
    if (!impl_->validSize(payload.size()) || !impl_->connected.load(std::memory_order_acquire)) return false;
    return send(make_segmented_shared<PooledString>(payload, BlockMemPool::global()));
}

bool TcpClient::send(std::shared_ptr<const PooledString> payload) {
    if (!payload || !impl_->validSize(payload->size()) ||
        !impl_->connected.load(std::memory_order_acquire)) return false;
    if (&payload->memoryPool() != &BlockMemPool::global())
        payload = make_segmented_shared<PooledString>(payload->view(), BlockMemPool::global());
    auto self = impl_;
    self->loop->runInLoop([self, payload = std::move(payload)]() {
        if (self->closed.load(std::memory_order_acquire) || !self->conn || !self->conn->connected()) return;
        try { self->sendPayload(payload); }
        catch (...) {
            self->connected.store(false, std::memory_order_release);
            self->failAllWaiters(ClientError::ProtocolError);
            if (self->conn) self->conn->forceClose();
        }
    });
    return true;
}

void TcpClient::onMessage(std::function<void(PooledString&&)> cb) {
    std::lock_guard<std::mutex> lock(impl_->mu);
    impl_->onMessageCb = std::move(cb);
}

bool TcpClient::isConnected() const noexcept {
    return impl_->connected.load(std::memory_order_acquire);
}

void TcpClient::close() {
    {
        std::lock_guard<std::mutex> lock(impl_->mu);
        if (impl_->closed.exchange(true, std::memory_order_acq_rel)) return;
        impl_->connected.store(false, std::memory_order_release);
    }
    impl_->failAllWaiters(ClientError::ConnectionClosed);
    auto self = impl_;
    if (self->loop) {
        self->loop->runInLoop([self]() {
            if (self->client) {
                self->client->disconnect();
                self->client.reset();
            }
            self->conn.reset();
        });
    }
}

}  // namespace bh_net
