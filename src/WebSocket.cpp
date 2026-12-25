#include "bh_http/WebSocket.hpp"
#include "SimdScan.hpp"

#include <openssl/evp.h>
#include <openssl/sha.h>

#include <array>
#include <utility>
#include <cstring>
#include <trantor/net/EventLoop.h>

namespace bh_http {

namespace {

constexpr std::string_view kWsMagicGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

}  // namespace

WebSocketConnection::WebSocketConnection(std::uint64_t id,
                                         trantor::TcpConnectionPtr conn,
                                         WebSocketHandlers handlers,
                                         std::size_t maxMessageBytes)
    : id_(id),
      conn_(std::move(conn)),
      handlers_(std::move(handlers)),
      maxMessageBytes_(maxMessageBytes) {}

std::string WebSocketConnection::computeAcceptKey(std::string_view clientKey) {
    std::string combined;
    combined.reserve(clientKey.size() + kWsMagicGuid.size());
    combined.append(clientKey);
    combined.append(kWsMagicGuid);

    unsigned char digest[SHA_DIGEST_LENGTH];
    SHA1(reinterpret_cast<const unsigned char*>(combined.data()), combined.size(), digest);

    unsigned char encoded[64] = {};
    const int encodedLen = EVP_EncodeBlock(encoded, digest, SHA_DIGEST_LENGTH);
    return std::string(reinterpret_cast<const char*>(encoded), static_cast<std::size_t>(encodedLen));
}

std::string WebSocketConnection::buildHandshakeResponse(const Request& req) {
    const auto key = req.header("sec-websocket-key");
    const auto version = req.header("sec-websocket-version");
    if (key.empty() || (!version.empty() && version != "13")) {
        return {};
    }
    const auto accept = computeAcceptKey(key);
    std::string out;
    out.reserve(160);
    out += "HTTP/1.1 101 Switching Protocols\r\n";
    out += "Upgrade: websocket\r\n";
    out += "Connection: Upgrade\r\n";
    out += "Sec-WebSocket-Accept: ";
    out += accept;
    out += "\r\n\r\n";
    return out;
}

void WebSocketConnection::deliver(std::string_view payload, bool binary) {
#ifdef BH_HTTP_ENABLE_JSON
    if (!binary && handlers_.onJson)
        return handlers_.onJson(shared_from_this(), bh_net::json::parse(payload));
#endif
    if (handlers_.onMessage) handlers_.onMessage(shared_from_this(), payload, binary);
}

bool WebSocketConnection::onData(trantor::MsgBuffer& buffer) {
    while (buffer.readableBytes() >= 2) {
        const auto* data = reinterpret_cast<const unsigned char*>(buffer.peek());
        const bool fin = (data[0] & 0x80) != 0;
        const std::uint8_t rsv = data[0] & 0x70;
        const std::uint8_t opcode = data[0] & 0x0f;
        const bool masked = (data[1] & 0x80) != 0;
        std::uint64_t payloadLen = data[1] & 0x7f;

        // RFC 6455: RSV bits must be 0 when no extensions are negotiated, and client frames MUST be masked.
        if (rsv != 0 || !masked) {
            return false;
        }
        // RFC 6455 §5.5: Control frames MUST NOT be fragmented and MUST have payload <= 125 bytes.
        if ((opcode & 0x08) != 0 && (!fin || payloadLen > 125)) {
            return false;
        }

        std::size_t offset = 2;
        if (payloadLen == 126) {
            if (buffer.readableBytes() < offset + 2) return true;
            payloadLen = (static_cast<std::uint64_t>(data[offset]) << 8) | data[offset + 1];
            offset += 2;
        } else if (payloadLen == 127) {
            if (buffer.readableBytes() < offset + 8) return true;
            if ((data[offset] & 0x80) != 0) return false; // RFC 6455 §5.2: MSB must be 0
            payloadLen = 0;
            for (int i = 0; i < 8; ++i) {
                payloadLen = (payloadLen << 8) | data[offset + i];
            }
            offset += 8;
        }

        if (payloadLen > maxMessageBytes_) {
            return false;
        }
        const std::size_t totalLen = offset + 4 + static_cast<std::size_t>(payloadLen);
        if (buffer.readableBytes() < totalLen) {
            return true;
        }

        std::array<unsigned char, 4> maskKey{
            data[offset], data[offset + 1], data[offset + 2], data[offset + 3]};
        offset += 4;

        PooledString unmasked(BlockMemPool::threadLocal());
        unmasked.resize(static_cast<std::size_t>(payloadLen));
        simd::xorMask4(unmasked.data(), data + offset,
                       static_cast<std::size_t>(payloadLen), maskKey.data());
        buffer.retrieve(totalLen);

        if (opcode == 0x8) {
            // Close frame
            sendFrame(0x8, {});
            close();
            return true;
        }
        if (opcode == 0x9) {
            // Ping -> reply Pong with same payload
            sendFrame(0xA, unmasked.view());
            continue;
        }
        if (opcode == 0xA) {
            // Pong
            continue;
        }
        if (opcode == 0x1 || opcode == 0x2) {
            if (fragmented_) return false; // RFC 6455 §5.4: interleaved data frames are invalid.
            if (fin) {
                deliver(unmasked.view(), opcode == 0x2);
            } else {
                fragmented_ = true;
                fragmentedBinary_ = (opcode == 0x2);
                fragmentBuffer_.assign(std::string_view(unmasked.data(), unmasked.size()));
            }
            continue;
        }
        if (opcode == 0x0) {
            if (!fragmented_) return false;
            if (fragmentBuffer_.size() + unmasked.size() > maxMessageBytes_) return false;
            fragmentBuffer_.append(std::string_view(unmasked.data(), unmasked.size()));
            if (fin) {
                fragmented_ = false;
                auto complete = std::move(fragmentBuffer_);
                fragmentBuffer_.clear();
                deliver(complete, fragmentedBinary_);
            }
            continue;
        }
        return false;
    }
    return true;
}

void WebSocketConnection::onDisconnected() {
    if (auto close = std::exchange(handlers_.onClose, {})) {
        close(shared_from_this());
    }
}

void WebSocketConnection::sendFrame(std::uint8_t opcode, std::string_view payload) {
    if (!conn_ || !conn_->connected()) return;
    char header[10];
    std::size_t headerLen = 0;
    header[headerLen++] = static_cast<char>(0x80 | (opcode & 0x0f));
    const std::size_t len = payload.size();
    if (len <= 125) {
        header[headerLen++] = static_cast<char>(len);
    } else if (len <= 65535) {
        header[headerLen++] = static_cast<char>(126);
        header[headerLen++] = static_cast<char>((len >> 8) & 0xff);
        header[headerLen++] = static_cast<char>(len & 0xff);
    } else {
        header[headerLen++] = static_cast<char>(127);
        for (int shift = 56; shift >= 0; shift -= 8) {
            header[headerLen++] = static_cast<char>((static_cast<std::uint64_t>(len) >> shift) & 0xff);
        }
    }
    PooledString frame(BlockMemPool::threadLocal());
    frame.reserve(headerLen + len);
    frame.append(std::string_view(header, headerLen));
    frame.append(payload);
    conn_->send(frame.data(), frame.size());
}

void WebSocketConnection::send(std::shared_ptr<const PooledString> payload, bool binary) {
    sendShared(payload, binary);
}

void WebSocketConnection::sendShared(const std::shared_ptr<const PooledString>& payload, bool binary) {
    if (!payload || !conn_ || !conn_->connected()) return;
    const std::size_t len = payload->size();
    auto headerBuf = make_segmented_shared<trantor::MsgBuffer>(16);
    char header[10];
    std::size_t headerLen = 0;
    header[headerLen++] = static_cast<char>(0x80 | (binary ? 0x2 : 0x1));
    if (len <= 125) {
        header[headerLen++] = static_cast<char>(len);
    } else if (len <= 65535) {
        header[headerLen++] = static_cast<char>(126);
        header[headerLen++] = static_cast<char>((len >> 8) & 0xff);
        header[headerLen++] = static_cast<char>(len & 0xff);
    } else {
        header[headerLen++] = static_cast<char>(127);
        for (int shift = 56; shift >= 0; shift -= 8) {
            header[headerLen++] = static_cast<char>((static_cast<std::uint64_t>(len) >> shift) & 0xff);
        }
    }
    headerBuf->append(header, headerLen);
    const auto view = payload->view();
    conn_->sendBuffers(std::move(headerBuf), payload, view);
}

void WebSocketConnection::send(std::string_view payload, bool binary) {
    sendFrame(binary ? 0x2 : 0x1, payload);
}

void WebSocketConnection::sendPing(std::string_view payload) {
    sendFrame(0x9, payload);
}

void WebSocketConnection::close() {
    if (conn_) conn_->shutdown();
}

void WebSocketConnection::setHighWaterMark(std::size_t bytes, HighWaterCallback callback) {
    if (!conn_ || !conn_->connected()) return;
    // onOpen/onConnect can run on a Worker. Install the transport
    // callback on the same I/O loop that reads the water mark.
    conn_->getLoop()->runInLoop([conn = conn_, bytes, cb = std::move(callback)] {
        conn->setHighWaterMarkCallback(
            [cb](const trantor::TcpConnectionPtr&, std::size_t pending) {
                if (cb) cb(pending);
            }, bytes);
    });
}

}  // namespace bh_http
