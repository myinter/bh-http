#include "bh_net/TcpClient.hpp"

#include <trantor/net/TcpClient.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/utils/MsgBuffer.h>

#include <atomic>
#include <deque>
#include <mutex>

namespace bh_net {

struct TcpClient::Impl : std::enable_shared_from_this<Impl> {
    trantor::EventLoop* loop = nullptr;
    TcpClientConfig config;
    std::shared_ptr<ICodec> codec;
    std::shared_ptr<trantor::TcpClient> client;
    trantor::TcpConnectionPtr conn;
    std::atomic<bool> connected{false};
    std::atomic<bool> closed{false};

    std::mutex mu;
    std::function<void(PooledString&&)> onMessageCb;
    std::deque<std::shared_ptr<ClientOpState<void>>> connectWaiters;
    std::deque<std::shared_ptr<ClientOpState<PooledString>>> requestWaiters;

    Impl(trantor::EventLoop* l, TcpClientConfig cfg, std::shared_ptr<ICodec> c)
        : loop(l),
          config(std::move(cfg)),
          codec(c ? std::move(c) : make_segmented_shared<LengthFieldCodec>(config.maxMessageBytes)) {}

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
                self->connected.store(true, std::memory_order_release);
                std::deque<std::shared_ptr<ClientOpState<void>>> waiters;
                {
                    std::lock_guard<std::mutex> lock(self->mu);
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
                    while (!self->requestWaiters.empty()) {
                        auto candidate = std::move(self->requestWaiters.front());
                        self->requestWaiters.pop_front();
                        if (!candidate->isCompleted()) {
                            waiter = std::move(candidate);
                            break;
                        }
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
        std::deque<std::shared_ptr<ClientOpState<void>>> cWaiters;
        std::deque<std::shared_ptr<ClientOpState<PooledString>>> rWaiters;
        {
            std::lock_guard<std::mutex> lock(mu);
            cWaiters.swap(connectWaiters);
            rWaiters.swap(requestWaiters);
        }
        for (auto& w : cWaiters) w->tryComplete(ClientResult<void>::fail(err));
        for (auto& w : rWaiters) w->tryComplete(ClientResult<PooledString>::fail(err));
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
                self->connectWaiters.push_back(st);
            }
            self->ensureClientOnLoop();
            if (self->config.connectTimeout.count() > 0) {
                const double sec = std::chrono::duration<double>(self->config.connectTimeout).count();
                self->loop->runAfter(sec, [st]() {
                    st->tryComplete(ClientResult<void>::fail(ClientError::Timeout));
                });
            }
        });
    });
}

ClientAwaitable<PooledString> TcpClient::request(std::string_view payload,
                                                 std::chrono::milliseconds timeout) {
    auto state = make_segmented_shared<ClientOpState<PooledString>>();
    auto self = impl_;
    PooledString copy(payload, BlockMemPool::global());
    return ClientAwaitable<PooledString>(
        state, [self, data = std::move(copy), timeout](std::shared_ptr<ClientOpState<PooledString>> st) {
            self->loop->runInLoop([self, data, timeout, st]() {
                if (!self->connected.load(std::memory_order_acquire) || !self->conn) {
                    st->tryComplete(ClientResult<PooledString>::fail(ClientError::ConnectionClosed));
                    return;
                }
                {
                    std::lock_guard<std::mutex> lock(self->mu);
                    self->requestWaiters.push_back(st);
                }
                const auto encoded = self->codec->encode(data.view());
                self->conn->send(encoded.data(), encoded.size());
                if (timeout.count() > 0) {
                    const double sec = std::chrono::duration<double>(timeout).count();
                    self->loop->runAfter(sec, [st]() {
                        st->tryComplete(ClientResult<PooledString>::fail(ClientError::Timeout));
                    });
                }
            });
        });
}

bool TcpClient::send(std::string_view payload) {
    if (!impl_->connected.load(std::memory_order_acquire)) return false;
    PooledString copy(payload, BlockMemPool::global());
    auto self = impl_;
    self->loop->runInLoop([self, data = std::move(copy)]() {
        if (!self->conn || !self->conn->connected()) return;
        const auto encoded = self->codec->encode(data.view());
        self->conn->send(encoded.data(), encoded.size());
    });
    return true;
}

bool TcpClient::send(std::shared_ptr<const PooledString> payload) {
    if (!payload || !impl_->connected.load(std::memory_order_acquire)) return false;
    auto self = impl_;
    self->loop->runInLoop([self, payload = std::move(payload)]() {
        if (!self->conn || !self->conn->connected()) return;
        const auto encoded = self->codec->encode(payload->view());
        self->conn->send(encoded.data(), encoded.size());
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
    if (impl_->closed.exchange(true, std::memory_order_acq_rel)) return;
    impl_->connected.store(false, std::memory_order_release);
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
