#include <BHCppHPToolKit/HPContainer/PooledDeque.hpp>
#include "bh_http/WebSocketClient.hpp"
#include "SimdScan.hpp"
#include "Scratch.hpp"
#include "bh_http/WebSocketUtf8.hpp"
#include <BHCppHPToolKit/HPContainer/PooledBuffer.hpp>

#include <openssl/rand.h>
#include <trantor/net/TcpClient.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/utils/MsgBuffer.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <limits>
#include <charconv>
#include <cstring>
#include <deque>
#include <mutex>
#include <string>

namespace bh_http {

namespace {

struct ParsedWsUrl {
    bool wss = false;
    PooledString host{BlockMemPool::global()};
    std::uint16_t port = 80;
    PooledString target{"/", BlockMemPool::global()};
};

bool parseWsUrl(std::string_view url, ParsedWsUrl& out) {
    if (url.starts_with("ws://")) {
        out.wss = false;
        out.port = 80;
        url.remove_prefix(5);
    } else if (url.starts_with("wss://")) {
        out.wss = true;
        out.port = 443;
        url.remove_prefix(6);
    } else {
        return false;
    }
    const std::size_t slash = url.find('/');
    const std::string_view authority = (slash == std::string_view::npos) ? url : url.substr(0, slash);
    out.target = (slash == std::string_view::npos) ? std::string_view("/") : url.substr(slash);
    if (authority.empty()) return false;

    const std::size_t colon = authority.rfind(':');
    if (colon != std::string_view::npos && authority.find(']') == std::string_view::npos) {
        out.host = authority.substr(0, colon);
        const auto portStr = authority.substr(colon + 1);
        std::uint16_t port = 0;
        const auto res = std::from_chars(portStr.data(), portStr.data() + portStr.size(), port);
        if (res.ec != std::errc{} || res.ptr != portStr.data() + portStr.size() || port == 0) {
            return false;
        }
        out.port = port;
    } else {
        out.host = authority;
    }
    return !out.host.empty();
}

void writeMaskedFrame(trantor::TcpConnectionPtr& conn, std::uint8_t opcode, std::string_view payload) {
    if (!conn || !conn->connected()) return;
    unsigned char mask[4] = {0x12, 0x34, 0x56, 0x78};
    (void)RAND_bytes(mask, sizeof(mask));

    unsigned char header[14];
    std::size_t headerLen = 0;
    header[headerLen++] = static_cast<unsigned char>(0x80u | (opcode & 0x0Fu));
    const std::size_t len = payload.size();
    if (len <= 125) {
        header[headerLen++] = static_cast<unsigned char>(0x80u | len);
    } else if (len <= 65535) {
        header[headerLen++] = static_cast<unsigned char>(0x80u | 126u);
        header[headerLen++] = static_cast<unsigned char>((len >> 8) & 0xFFu);
        header[headerLen++] = static_cast<unsigned char>(len & 0xFFu);
    } else {
        header[headerLen++] = static_cast<unsigned char>(0x80u | 127u);
        for (int shift = 56; shift >= 0; shift -= 8) {
            header[headerLen++] = static_cast<unsigned char>((static_cast<std::uint64_t>(len) >> shift) & 0xFFu);
        }
    }
    std::memcpy(header + headerLen, mask, 4);
    headerLen += 4;

    if (len > std::numeric_limits<std::size_t>::max() - headerLen) return;
    const auto frameSize = headerLen + len;
    if (frameSize <= 256) {
        std::array<std::byte, 256> small;
        std::memcpy(small.data(), header, headerLen);
        if (len > 0) {
            simd::xorMask4(reinterpret_cast<char*>(small.data() + headerLen),
                           reinterpret_cast<const unsigned char*>(payload.data()), len, mask);
        }
        conn->send(small.data(), frameSize);
        return;
    }
    // 同线程多次发送复用已扩容的编码缓冲区；RAII 租约支持 send 回调重入。
    auto lease = ThreadScratch<detail::WebSocketClientScratch>::acquire();
    auto& frame = lease->frame;
    frame.resizeForOverwrite(frameSize);
    auto* bytes = frame.data();
    std::memcpy(bytes, header, headerLen);
    if (len > 0) {
        simd::xorMask4(reinterpret_cast<char*>(bytes + headerLen),
                       reinterpret_cast<const unsigned char*>(payload.data()), len, mask);
    }
    conn->send(bytes, frameSize);
}

}  // namespace

struct WebSocketClient::Impl : std::enable_shared_from_this<Impl> {
    trantor::EventLoop* loop = nullptr;
    WebSocketClientConfig config;
    std::shared_ptr<trantor::TcpClient> client;
    trantor::TcpConnectionPtr conn;
    // Zero while disconnected. Queued writes must stay with the original session.
    std::atomic<uint64_t> openGeneration{0};
    std::atomic<bool> closed{false};
    // I/O loop only. Reject late callbacks from superseded connection attempts.
    uint64_t generation = 0;
    bool handshakeDone = false;

    detail::WebSocketUtf8 text;
    bool invalidText = false;
    bool fragmented = false;
    bool fragmentedBinary = false;
    PooledBuffer fragmentBuf{BlockMemPool::global()};

    std::mutex mu;
    std::shared_ptr<bh_net::ClientOpState<void>> connectState;
    struct Receive {
        uint64_t id;
        std::shared_ptr<bh_net::ClientOpState<WebSocketMessage>> state;
    };
    uint64_t nextReceive = 0;
    PooledDeque<Receive> recvWaiters;
    // Retain the decoded global-pool buffer. A trailing NUL would move
    // power-of-two payloads into the next allocation class while queued.
    struct BufferedMessage {
        PooledBuffer payload;
        bool binary;
    };
    PooledDeque<BufferedMessage> pendingMessages;
    std::size_t pendingBytes = 0;
    bool overloaded = false;

    WebSocketMessage popMessageLocked() {
        const auto& front = pendingMessages.front();
        WebSocketMessage msg{PooledString(front.payload.view(), BlockMemPool::global()), front.binary};
        pendingMessages.pop_front();
        pendingBytes -= msg.payload.size();
        return msg;
    }
    std::function<void(WebSocketMessage&&)> onMessageCb;
    bool closeNotified = false;  // guarded by mu, once per connection attempt
    std::function<void()> onCloseCb;

    Impl(trantor::EventLoop* l, WebSocketClientConfig cfg) : loop(l), config(cfg) {}

    bool sendCopy(std::string_view payload, std::uint8_t opcode) {
        const auto session = openGeneration.load(std::memory_order_acquire);
        if (!session) return false;
        PooledString copy(payload, BlockMemPool::global());
        loop->runInLoop([self = shared_from_this(), session, data = std::move(copy), opcode]() {
            if (self->openGeneration.load(std::memory_order_acquire) == session)
                writeMaskedFrame(self->conn, opcode, data.view());
        });
        return true;
    }

    bool deliverMessage(PooledBuffer&& payload, bool binary) {
        // Existing consumers own a PooledString; materialize it only at this boundary.
        bool overflow = false;
        std::shared_ptr<bh_net::ClientOpState<WebSocketMessage>> waiter;
        std::function<void(WebSocketMessage&&)> cb;
        {
            std::lock_guard<std::mutex> lock(mu);
            if (closed.load(std::memory_order_acquire) || overloaded) return false;
            if (!recvWaiters.empty()) {
                waiter = std::move(recvWaiters.front().state);
                recvWaiters.pop_front();
            }
            if (!waiter) {
                if (onMessageCb) {
                    cb = onMessageCb;
                } else {
                    if (pendingMessages.size() < config.maxPendingMessages &&
                        payload.size() <= config.maxPendingMessageBytes - pendingBytes) {
                        const auto bytes = payload.size();
                        pendingMessages.push_back({std::move(payload), binary});
                        pendingBytes += bytes;
                        return true;
                    }
                    overloaded = overflow = true;
                    openGeneration.store(0, std::memory_order_release);
                }
            }
        }
        if (overflow) {
            if (conn) conn->forceClose();
            return false;
        }
        WebSocketMessage msg{PooledString(payload.view(), BlockMemPool::global()), binary};
        if (waiter) {
            waiter->tryComplete(bh_net::ClientResult<WebSocketMessage>::ok(std::move(msg)));
        } else if (cb) {
            cb(std::move(msg));
        }
        return true;
    }

    void failAll(bh_net::ClientError err) {
        std::shared_ptr<bh_net::ClientOpState<void>> cState;
        PooledDeque<Receive> rWaiters;
        std::function<void()> closeCb;
        {
            std::lock_guard<std::mutex> lock(mu);
            cState = std::exchange(connectState, nullptr);
            rWaiters.swap(recvWaiters);
            if (closed.load(std::memory_order_acquire)) {
                pendingMessages.clear();
                pendingBytes = 0;
            }
            if (!std::exchange(closeNotified, true)) closeCb = onCloseCb;
        }
        if (cState) cState->tryComplete(bh_net::ClientResult<void>::fail(err));
        for (auto& w : rWaiters) w.state->tryComplete(bh_net::ClientResult<WebSocketMessage>::fail(err));
        if (closeCb) closeCb();
    }

    // Delivery, timeout and shutdown claim a waiter under the same lock.
    // Completion may resume user code immediately, so do it after unlocking.
    void expireReceive(uint64_t id, bh_net::ClientError error) {
        std::shared_ptr<bh_net::ClientOpState<WebSocketMessage>> state;
        {
            std::lock_guard<std::mutex> lock(mu);
            auto it = std::find_if(recvWaiters.begin(), recvWaiters.end(),
                                   [id](const Receive& w) { return w.id == id; });
            if (it == recvWaiters.end()) return;
            state = std::move(it->state);
            recvWaiters.erase(it);
        }
        state->tryComplete(bh_net::ClientResult<WebSocketMessage>::fail(error));
    }

    void processFrames(trantor::MsgBuffer& buf) {
        if (invalidText) {
            buf.retrieveAll();
            return;
        }
        for (;;) {
            if (buf.readableBytes() < 2) return;
            const auto* data = reinterpret_cast<const unsigned char*>(buf.peek());
            const bool fin = (data[0] & 0x80u) != 0;
            const std::uint8_t opcode = data[0] & 0x0Fu;
            const bool masked = (data[1] & 0x80u) != 0;
            std::uint64_t payloadLen = data[1] & 0x7Fu;
            const auto lengthCode = payloadLen;
            if ((data[0] & 0x70u) || masked ||
                (opcode != 0 && opcode != 1 && opcode != 2 && opcode != 8 && opcode != 9 && opcode != 10) ||
                (opcode == 0 && !fragmented) || ((opcode == 1 || opcode == 2) && fragmented)) {
                if (conn) conn->forceClose();
                return;
            }
            std::size_t offset = 2;

            if (payloadLen == 126) {
                if (buf.readableBytes() < offset + 2) return;
                payloadLen = (static_cast<std::uint64_t>(data[offset]) << 8) | data[offset + 1];
                offset += 2;
            } else if (payloadLen == 127) {
                if (buf.readableBytes() < offset + 8) return;
                if (data[offset] & 0x80u) { if (conn) conn->forceClose(); return; }
                payloadLen = 0;
                for (int i = 0; i < 8; ++i) {
                    payloadLen = (payloadLen << 8) | data[offset + i];
                }
                offset += 8;
            }
            if ((lengthCode == 126 && payloadLen < 126) ||
                (lengthCode == 127 && payloadLen < 65536) || (opcode == 8 && payloadLen == 1) ||
                payloadLen > config.maxMessageBytes ||
                (opcode == 0 && fragmented && payloadLen > config.maxMessageBytes - fragmentBuf.size()) ||
                (opcode >= 8 && (!fin || payloadLen > 125))) {
                if (conn) conn->forceClose();
                return;
            }
            unsigned char maskKey[4] = {0, 0, 0, 0};
            if (masked) {
                if (buf.readableBytes() < offset + 4) return;
                std::memcpy(maskKey, data + offset, 4);
                offset += 4;
            }
            if (payloadLen > buf.readableBytes() - offset) return;

            PooledBuffer payload(BlockMemPool::global());
            payload.resizeForOverwrite(static_cast<std::size_t>(payloadLen));
            if (payloadLen > 0) {
                if (masked) {
                    simd::xorMask4(reinterpret_cast<char*>(payload.data()), data + offset, static_cast<std::size_t>(payloadLen), maskKey);
                } else {
                    std::memcpy(payload.data(), data + offset, static_cast<std::size_t>(payloadLen));
                }
            }
            buf.retrieve(offset + static_cast<std::size_t>(payloadLen));

            if (opcode == 0x8) {  // Close
                if (conn) conn->shutdown();
                return;
            }
            if (opcode == 0x9) {  // Ping -> Pong
                writeMaskedFrame(conn, 0xA, payload.view());
                continue;
            }
            if (opcode == 0xA) {  // Pong
                continue;
            }
            if (fragmented && (opcode == 1 || opcode == 2)) {
                if (conn) conn->forceClose();
                return;
            }
            if ((opcode == 1 || (opcode == 0 && fragmented && !fragmentedBinary)) &&
                !text.consume(payload.view(), fin)) {
                invalidText = true;
                if (conn) {
                    writeMaskedFrame(conn, 0x8, "\x03\xef");
                    conn->shutdown();
                }
                return;
            }
            if (opcode == 0x1 || opcode == 0x2) {
                if (fin) {
                    if (!deliverMessage(std::move(payload), opcode == 0x2)) return;
                } else {
                    fragmented = true;
                    fragmentedBinary = (opcode == 0x2);
                    fragmentBuf = std::move(payload);
                }
            } else if (opcode == 0x0 && fragmented) {
                fragmentBuf.append(payload.view());
                if (fin) {
                    fragmented = false;
                    PooledBuffer complete = std::move(fragmentBuf);
                    fragmentBuf.clear();
                    if (!deliverMessage(std::move(complete), fragmentedBinary)) return;
                }
            }
        }
    }
};

WebSocketClient::WebSocketClient(trantor::EventLoop* loop, WebSocketClientConfig config)
    : impl_(make_segmented_shared<Impl>(loop, config)) {}

WebSocketClient::~WebSocketClient() { close(); }

bh_net::ClientAwaitable<void> WebSocketClient::connect(std::string_view url,
                                                       std::chrono::milliseconds timeout) {
    auto state = make_segmented_shared<bh_net::ClientOpState<void>>();
    ParsedWsUrl parsed;
    if (!parseWsUrl(url, parsed)) {
        state->tryComplete(bh_net::ClientResult<void>::fail(bh_net::ClientError::InvalidArgument));
        return bh_net::ClientAwaitable<void>(std::move(state));
    }
    auto self = impl_;
    const auto effectiveTimeout = timeout.count() > 0 ? timeout : self->config.connectTimeout;
    return bh_net::ClientAwaitable<void>(
        state, [self, parsed = std::move(parsed), effectiveTimeout](
                   std::shared_ptr<bh_net::ClientOpState<void>> st) mutable {
            self->loop->runInLoop([self, parsed = std::move(parsed), effectiveTimeout, st]() {
                auto error = bh_net::ClientError::Ok;
                {
                    std::lock_guard<std::mutex> lock(self->mu);
                    if (self->closed.load(std::memory_order_acquire))
                        error = bh_net::ClientError::Cancelled;
                    else if (self->connectState || self->openGeneration.load(std::memory_order_acquire))
                        error = bh_net::ClientError::Overloaded;
                    else {
                        self->pendingMessages.clear();  // Never deliver an earlier session's frames.
                        self->pendingBytes = 0;
                        self->overloaded = false;
                        self->closeNotified = false;
                        self->connectState = st;
                    }
                }
                if (error != bh_net::ClientError::Ok) {
                    st->tryComplete(bh_net::ClientResult<void>::fail(error));
                    return;
                }
                const auto attempt = ++self->generation;
                const std::string host(parsed.host.view());  // Trantor 接口要求 std::string
                trantor::InetAddress addr(host, parsed.port);
                self->client = make_segmented_shared<trantor::TcpClient>(self->loop, addr, "bh_ws_client");
                if (parsed.wss) {
                    auto tls = trantor::TLSPolicy::defaultClientPolicy();
                    tls->setHostname(host);
                    tls->setValidate(self->config.verifyTls);
                    self->client->enableSSL(std::move(tls));
                }
                std::weak_ptr<Impl> weak = self;
                self->client->setConnectionCallback([weak, parsed, attempt](const trantor::TcpConnectionPtr& c) {
                    auto s = weak.lock();
                    if (!s || s->generation != attempt || s->closed.load()) return;
                    if (c->connected()) {
                        s->handshakeDone = s->fragmented = s->invalidText = false;
                        s->text = {};
                        s->fragmentBuf.clear();
                        s->conn = c;
                        PooledString req{BlockMemPool::threadLocal()};
                        req.append("GET ");
                        req.append(parsed.target.view());
                        req.append(" HTTP/1.1\r\nHost: ");
                        req.append(parsed.host.view());
                        req.push_back(':');
                        req.appendNumber(parsed.port);
                        req.append("\r\nUpgrade: websocket\r\n"
                                   "Connection: Upgrade\r\n"
                                   "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                                   "Sec-WebSocket-Version: 13\r\n\r\n");
                        c->send(req.data(), req.size());
                    } else {
                        s->openGeneration.store(0, std::memory_order_release);
                        s->conn.reset();
                        s->failAll(bh_net::ClientError::ConnectionClosed);
                    }
                });
                self->client->setConnectionErrorCallback([weak, attempt]() {
                    if (auto s = weak.lock(); s && s->generation == attempt && !s->closed.load()) {
                        s->openGeneration.store(0, std::memory_order_release);
                        s->failAll(bh_net::ClientError::ConnectFailed);
                    }
                });
                self->client->setMessageCallback([weak, attempt](const trantor::TcpConnectionPtr& c, trantor::MsgBuffer* buf) {
                    auto s = weak.lock();
                    if (!s || !buf || s->generation != attempt || s->closed.load()) return;
                    if (!s->handshakeDone) {
                        const std::string_view view(buf->peek(), buf->readableBytes());
                        const std::size_t end = view.find("\r\n\r\n");
                        if (end == std::string_view::npos) return;
                        const bool ok101 = view.substr(0, end).find(" 101 ") != std::string_view::npos;
                        buf->retrieve(end + 4);
                        if (!ok101) {
                            c->forceClose();
                            s->failAll(bh_net::ClientError::ProtocolError);
                            return;
                        }
                        s->handshakeDone = true;
                        std::shared_ptr<bh_net::ClientOpState<void>> cState;
                        {
                            std::lock_guard<std::mutex> lock(s->mu);
                            if (s->closed.load() || !s->connectState) return;
                            s->openGeneration.store(attempt, std::memory_order_release);
                            cState = std::exchange(s->connectState, nullptr);
                        }
                        if (cState) cState->tryComplete(bh_net::ClientResult<void>::ok());
                    }
                    if (buf->readableBytes() > 0) {
                        s->processFrames(*buf);
                    }
                });
                self->client->connect();
                if (effectiveTimeout.count() > 0) {
                    const double sec = std::chrono::duration<double>(effectiveTimeout).count();
                    st->armDeadline(self->loop, sec, [weak, attempt]() {
                        auto s = weak.lock();
                        if (!s || s->generation != attempt) return;
                        std::shared_ptr<bh_net::ClientOpState<void>> pending;
                        {
                            std::lock_guard<std::mutex> lock(s->mu);
                            pending = std::exchange(s->connectState, nullptr);
                        }
                        if (!pending) return;
                        ++s->generation;
                        s->client.reset();
                        s->conn.reset();
                        pending->tryComplete(bh_net::ClientResult<void>::fail(bh_net::ClientError::Timeout));
                    });
                }
            });
        });
}

bool WebSocketClient::send(std::string_view payload, bool binary) {
    return impl_->sendCopy(payload, binary ? 0x2 : 0x1);
}

bool WebSocketClient::send(std::shared_ptr<const PooledString> payload, bool binary) {
    if (!payload) return false;
    if (&payload->memoryPool() != &BlockMemPool::global()) return send(payload->view(), binary);
    const auto session = impl_->openGeneration.load(std::memory_order_acquire);
    if (!session) return false;
    impl_->loop->runInLoop([self = impl_, session, payload = std::move(payload), binary]() {
        if (self->openGeneration.load(std::memory_order_acquire) == session)
            writeMaskedFrame(self->conn, binary ? 0x2 : 0x1, payload->view());
    });
    return true;
}

bool WebSocketClient::sendPing(std::string_view payload) {
    return payload.size() <= 125 && impl_->sendCopy(payload, 0x9);
}

bh_net::ClientAwaitable<WebSocketMessage> WebSocketClient::recv(std::chrono::milliseconds timeout) {
    auto state = make_segmented_shared<bh_net::ClientOpState<WebSocketMessage>>();
    {
        std::lock_guard<std::mutex> lock(impl_->mu);
        if (!impl_->pendingMessages.empty()) {
            auto msg = impl_->popMessageLocked();
            state->tryComplete(bh_net::ClientResult<WebSocketMessage>::ok(std::move(msg)));
            return bh_net::ClientAwaitable<WebSocketMessage>(std::move(state));
        }
    }
    auto self = impl_;
    return bh_net::ClientAwaitable<WebSocketMessage>(
        state, [self, timeout](std::shared_ptr<bh_net::ClientOpState<WebSocketMessage>> st) {
            uint64_t id;
            {
                std::lock_guard<std::mutex> lock(self->mu);
                if (!self->pendingMessages.empty()) {
                    auto msg = self->popMessageLocked();
                    st->tryComplete(bh_net::ClientResult<WebSocketMessage>::ok(std::move(msg)));
                    return;
                }
                if (!self->openGeneration.load(std::memory_order_acquire)) {
                    st->tryComplete(
                        bh_net::ClientResult<WebSocketMessage>::fail(self->overloaded ? bh_net::ClientError::Overloaded : bh_net::ClientError::ConnectionClosed));
                    return;
                }
                id = ++self->nextReceive;
                self->recvWaiters.push_back({id, st});
            }
            if (timeout.count() > 0) {
                const double sec = std::chrono::duration<double>(timeout).count();
                try {
                    st->armDeadline(self->loop, sec, [weak = self->weak_from_this(), id]() {
                        if (auto owner = weak.lock()) owner->expireReceive(id, bh_net::ClientError::Timeout);
                    });
                } catch (...) {
                    self->expireReceive(id, bh_net::ClientError::Overloaded);
                }
            }
        });
}

void WebSocketClient::onMessage(std::function<void(WebSocketMessage&&)> cb) {
    std::lock_guard<std::mutex> lock(impl_->mu);
    impl_->onMessageCb = std::move(cb);
}

void WebSocketClient::onClose(std::function<void()> cb) {
    std::lock_guard<std::mutex> lock(impl_->mu);
    impl_->onCloseCb = std::move(cb);
}

bool WebSocketClient::isOpen() const noexcept {
    return impl_->openGeneration.load(std::memory_order_acquire);
}

void WebSocketClient::close() {
    {
        std::lock_guard<std::mutex> lock(impl_->mu);
        if (impl_->closed.exchange(true, std::memory_order_acq_rel)) return;
        impl_->openGeneration.store(0, std::memory_order_release);
    }
    impl_->failAll(bh_net::ClientError::ConnectionClosed);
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

}  // namespace bh_http
