#include "bh_http/WebSocket.hpp"
#include "SimdScan.hpp"

#include <openssl/evp.h>
#include <openssl/sha.h>

#include <array>
#include <utility>
#include <cstring>
#include <trantor/net/EventLoop.h>

namespace bh_http
{

    namespace
    {

        constexpr std::string_view kWsMagicGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

        constexpr std::size_t frameHeaderSize(std::size_t len) noexcept
        {
            return len <= 125 ? 2 : len <= 65535 ? 4 : 10;
        }

        void encodeHeader(char *header, std::uint8_t opcode, std::size_t len, std::size_t headerLen)
        {
            header[0] = static_cast<char>(0x80 | (opcode & 0x0f));
            if (len <= 125)
                header[1] = static_cast<char>(len);
            else
            {
                header[1] = static_cast<char>(headerLen == 4 ? 126 : 127);
                for (std::size_t i = 2; i < headerLen; ++i)
                    header[i] = static_cast<char>(static_cast<std::uint64_t>(len) >> (8 * (headerLen - i - 1)));
            }
        }

        // Coalesce small, synchronous writes only for
        // the socket currently being read on this thread. No extra timer.
        struct WriteBatch
        {
            static thread_local WriteBatch *active;
            WriteBatch *previous;
            trantor::TcpConnection *socket;
            // One TLS record at most, scoped to this read (no per-connection
            // allocation and no waiting for a subsequent read).
            char data[16 * 1024];
            std::size_t used = 0;
            explicit WriteBatch(trantor::TcpConnection *s) : previous(active), socket(s)
            {
                if (previous)
                    previous->flush();
                active = this;
            }

            void flush()
            {
                if (used)
                {
                    const auto n = std::exchange(used, 0);
                    active = nullptr;
                    socket->send(data, n);
                    active = this;
                }
            }

            ~WriteBatch()
            {
                flush();
                active = previous;
            }
        };

        thread_local WriteBatch *WriteBatch::active = nullptr;

    } // namespace

    WebSocketConnection::WebSocketConnection(std::uint64_t id,
                                             trantor::TcpConnectionPtr conn,
                                             WebSocketHandlers handlers,
                                             std::size_t maxMessageBytes,
                                             std::size_t maxPendingWriteBytes)
        : id_(id),
          conn_(std::move(conn)),
          handlers_(std::move(handlers)),
          maxMessageBytes_(maxMessageBytes),
          maxPendingWriteBytes_(maxPendingWriteBytes) {}

    std::string WebSocketConnection::computeAcceptKey(std::string_view clientKey)
    {
        const std::size_t combinedLen = clientKey.size() + kWsMagicGuid.size();
        std::array<char, 128> stackBuf{};
        std::string heapBuf;
        const char *combined = stackBuf.data();
        if (combinedLen <= stackBuf.size())
        {
            if (!clientKey.empty())
                std::memcpy(stackBuf.data(), clientKey.data(), clientKey.size());
            std::memcpy(stackBuf.data() + clientKey.size(), kWsMagicGuid.data(), kWsMagicGuid.size());
        }
        else
        {
            heapBuf.reserve(combinedLen);
            heapBuf.append(clientKey);
            heapBuf.append(kWsMagicGuid);
            combined = heapBuf.data();
        }

        unsigned char digest[SHA_DIGEST_LENGTH];
        SHA1(reinterpret_cast<const unsigned char *>(combined), combinedLen, digest);

        unsigned char encoded[64] = {};
        const int encodedLen = EVP_EncodeBlock(encoded, digest, SHA_DIGEST_LENGTH);
        return std::string(reinterpret_cast<const char *>(encoded), static_cast<std::size_t>(encodedLen));
    }

    std::string WebSocketConnection::buildHandshakeResponse(const Request &req)
    {
        const auto key = req.header("sec-websocket-key");
        const auto version = req.header("sec-websocket-version");
        if (key.empty() || (!version.empty() && version != "13"))
        {
            return {};
        }
        // Assemble the fixed 101 response into a bounded stack buffer with one final
        // string allocation; Accept is computed per connection from this request key.
        constexpr std::string_view prefix =
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            "Sec-WebSocket-Accept: ";
        std::array<char, 192> out{};
        const std::size_t acceptMax = 28; // base64 of 20-byte SHA-1
        if (prefix.size() + acceptMax + 4 > out.size())
            return {};
        const std::size_t combinedLen = key.size() + kWsMagicGuid.size();
        std::array<char, 128> combinedStack{};
        std::string combinedHeap;
        const char *combined = combinedStack.data();
        if (combinedLen <= combinedStack.size())
        {
            std::memcpy(combinedStack.data(), key.data(), key.size());
            std::memcpy(combinedStack.data() + key.size(), kWsMagicGuid.data(), kWsMagicGuid.size());
        }
        else
        {
            combinedHeap.reserve(combinedLen);
            combinedHeap.append(key);
            combinedHeap.append(kWsMagicGuid);
            combined = combinedHeap.data();
        }
        unsigned char digest[SHA_DIGEST_LENGTH];
        SHA1(reinterpret_cast<const unsigned char *>(combined), combinedLen, digest);
        unsigned char encoded[64] = {};
        const int encodedLen = EVP_EncodeBlock(encoded, digest, SHA_DIGEST_LENGTH);
        if (encodedLen <= 0 || static_cast<std::size_t>(encodedLen) > acceptMax ||
            prefix.size() + static_cast<std::size_t>(encodedLen) + 4 > out.size())
            return {};
        std::size_t used = 0;
        std::memcpy(out.data(), prefix.data(), prefix.size());
        used += prefix.size();
        std::memcpy(out.data() + used, encoded, static_cast<std::size_t>(encodedLen));
        used += static_cast<std::size_t>(encodedLen);
        std::memcpy(out.data() + used, "\r\n\r\n", 4);
        used += 4;
        return std::string(out.data(), used);
    }

    bool WebSocketConnection::onData(trantor::MsgBuffer &buffer)
    {
        // A single complete small message needs neither the general frame
        // loop nor a 16 KiB batch. Copy the decoded bytes to the stack before
        // consuming the buffer: retrieveAll may release oversized storage.
        const auto n = buffer.readableBytes();
        if (n >= 6 && n <= 131 && !fragmented_ && !WriteBatch::active)
        {
            const auto *data = reinterpret_cast<const unsigned char *>(buffer.peek());
            const auto len = n - 6;
            if ((data[0] == 0x81 || data[0] == 0x82) && data[1] == (0x80 | len) &&
                len <= maxMessageBytes_
#ifdef BH_HTTP_ENABLE_JSON
                && (data[0] == 0x82 || !handlers_.onJson)
#endif
            )
            {
                const bool binary = data[0] == 0x82;
                char decoded[125];
                simd::xorMask4(decoded, data + 6, len, data + 2);
                buffer.retrieveAll();
                if (handlers_.onMessage)
                {
                    bh_net::ChannelPtr channel = shared_from_this();
                    handlers_.onMessage(channel, std::string_view(decoded, len), binary);
                }
                return true;
            }
        }
        return drainFrames(buffer);
    }

    // ThinLTO otherwise folds the 16 KiB stack probe into every single-frame read.
#if defined(_MSC_VER)
    __declspec(noinline)
#elif defined(__GNUC__) || defined(__clang__)
    __attribute__((noinline))
#endif
    bool WebSocketConnection::drainFrames(trantor::MsgBuffer &buffer)
    {
        // Coalesce small synchronous replies produced while draining this read
        // buffer; the batch is scoped to one onData call and flushed before it
        // returns (never waiting for future messages).
        // Acquire one owning reference for this read, including the final flush.
        // A callback may retain its own copy or close the connection.
        bh_net::ChannelPtr channel;
        WriteBatch batch(conn_.get());
        // retrieveAll() may release an oversized block. Mark the last frame
        // consumed immediately, but keep its decoded view alive through dispatch.
        struct DeferredReset {
            trantor::MsgBuffer *drained = nullptr;
            ~DeferredReset() {
                if (drained && drained->readableBytes() == 0)
                    drained->retrieveAll();
            }
        } reset;
        auto deliver = [&](std::string_view payload, bool binary) {
            if (!channel)
                channel = shared_from_this();
#ifdef BH_HTTP_ENABLE_JSON
            if (!binary && handlers_.onJson)
                return handlers_.onJson(channel, bh_net::json::parse(payload));
#endif
            if (handlers_.onMessage)
                handlers_.onMessage(channel, payload, binary);
        };
        while (buffer.readableBytes() >= 2)
        {
            const auto *data = reinterpret_cast<const unsigned char *>(buffer.peek());
            const bool fin = (data[0] & 0x80) != 0;
            const std::uint8_t rsv = data[0] & 0x70;
            const std::uint8_t opcode = data[0] & 0x0f;
            const bool masked = (data[1] & 0x80) != 0;
            std::uint64_t payloadLen = data[1] & 0x7f;

            // RFC 6455: RSV bits must be 0 when no extensions are negotiated, and client frames MUST be masked.
            if (rsv != 0 || !masked)
            {
                return false;
            }
            // RFC 6455 §5.5: Control frames MUST NOT be fragmented and MUST have payload <= 125 bytes.
            if ((opcode & 0x08) != 0 && (!fin || payloadLen > 125))
            {
                return false;
            }

            std::size_t offset = 2;
            if (payloadLen == 126)
            {
                if (buffer.readableBytes() < offset + 2)
                    return true;
                payloadLen = (static_cast<std::uint64_t>(data[offset]) << 8) | data[offset + 1];
                offset += 2;
            }
            else if (payloadLen == 127)
            {
                if (buffer.readableBytes() < offset + 8)
                    return true;
                if ((data[offset] & 0x80) != 0)
                    return false; // RFC 6455 §5.2: MSB must be 0
                payloadLen = 0;
                for (int i = 0; i < 8; ++i)
                {
                    payloadLen = (payloadLen << 8) | data[offset + i];
                }
                offset += 8;
            }

            if (payloadLen > maxMessageBytes_)
            {
                return false;
            }
            const std::size_t totalLen = offset + 4 + static_cast<std::size_t>(payloadLen);
            if (buffer.readableBytes() < totalLen)
            {
                return true;
            }

            std::array<unsigned char, 4> maskKey{
                data[offset], data[offset + 1], data[offset + 2], data[offset + 3]};
            offset += 4;

            // Consume before dispatch. The view is borrowed only for the synchronous
            // call, and fragmented messages copy into their persistent buffer.
            auto *plain = buffer.beginWrite() - buffer.readableBytes() + offset;
            if (opcode != 0x8 && opcode != 0xA)
                simd::xorMask4(plain, data + offset, payloadLen, maskKey.data());
            const std::string_view decoded(plain, static_cast<std::size_t>(payloadLen));
            if (totalLen == buffer.readableBytes())
            {
                buffer.unwrite(totalLen);
                reset.drained = &buffer;
            }
            else
                buffer.retrieve(totalLen);

            if (fin && !fragmented_ && (opcode == 1 || opcode == 2))
            {
                deliver(decoded, opcode == 2);
                continue;
            }
            if (opcode == 0x8)
            {
                // Close frame
                sendFrame(0x8, {});
                close();
                return true;
            }
            if (opcode == 0x9)
            {
                // Ping -> reply Pong with same payload
                sendFrame(0xA, decoded);
                continue;
            }
            if (opcode == 0xA)
            {
                // Pong
                continue;
            }
            if (opcode == 0x1 || opcode == 0x2)
            {
                if (fragmented_)
                    return false; // RFC 6455 §5.4: interleaved data frames are invalid.
                fragmented_ = true;
                fragmentedBinary_ = (opcode == 0x2);
                fragmentBuffer_.assign(decoded);
                continue;
            }
            if (opcode == 0x0)
            {
                if (!fragmented_)
                    return false;
                if (decoded.size() > maxMessageBytes_ - fragmentBuffer_.size())
                    return false;
                fragmentBuffer_.append(decoded);
                if (fin)
                {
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

    void WebSocketConnection::onDisconnected()
    {
        if (auto close = std::exchange(handlers_.onClose, {}))
        {
            close(shared_from_this());
        }
    }

    void WebSocketConnection::sendFrame(std::uint8_t opcode, std::string_view payload)
    {
        if (!conn_ || !conn_->connected())
            return;
        const auto len = payload.size();
        const std::size_t headerLen = frameHeaderSize(len);
        auto *batch = WriteBatch::active;
        if (batch && batch->socket != conn_.get())
            batch = nullptr;
        // No batch for a single short message. The transport copies any
        // unsent tail (and takes its own copy when called from a Worker).
        if (!batch && len <= 125)
        {
            if (maxPendingWriteBytes_ && conn_->pendingWriteBytes() + 2 + len > maxPendingWriteBytes_)
            {
                conn_->forceClose();
                return;
            }
            char frame[127];
            frame[0] = static_cast<char>(0x80 | opcode);
            frame[1] = static_cast<char>(len);
            if (len)
                std::memcpy(frame + 2, payload.data(), len);
            conn_->send(frame, 2 + len);
            return;
        }
        if (batch && (opcode >= 8 || headerLen + len > sizeof(batch->data) - batch->used))
            batch->flush();

        if (maxPendingWriteBytes_)
        {
            auto pending = conn_->pendingWriteBytes();
            // A small write cap may be lower than the batch capacity. Give the
            // socket a chance to drain before counting the next frame.
            if (batch && batch->used && pending + batch->used + headerLen + len > maxPendingWriteBytes_)
            {
                batch->flush();
                pending = conn_->pendingWriteBytes();
            }
            if (pending + headerLen + len > maxPendingWriteBytes_)
            {
                conn_->forceClose();
                return;
            }
        }

        // Encode directly in the batch to avoid a second header copy per frame.
        char scratch[10];
        const bool buffered = batch && opcode < 8 && headerLen + len <= sizeof(batch->data);
        char *header = buffered ? batch->data + batch->used : scratch;
        encodeHeader(header, opcode, len, headerLen);
        if (buffered)
        {
            if (len)
                std::memcpy(header + headerLen, payload.data(), len);
            batch->used += headerLen + len;
            return;
        }

        PooledString frame(BlockMemPool::threadLocal());
        frame.reserve(headerLen + len);
        frame.append(std::string_view(header, headerLen));
        frame.append(payload);
        conn_->send(frame.data(), frame.size());
    }

    void WebSocketConnection::send(std::shared_ptr<const PooledString> payload, bool binary)
    {
        sendShared(payload, binary);
    }

    void WebSocketConnection::sendShared(const std::shared_ptr<const PooledString> &payload, bool binary)
    {
        // For small synchronous replies, preserve ordering inside the active
        // batch. Larger broadcasts retain their shared, zero-copy payload.
        if (payload && payload->size() <= 125 && conn_ && conn_->getLoop()->isInLoopThread())
            return sendFrame(binary ? 0x2 : 0x1, payload->view());
        if (!payload || !conn_ || !conn_->connected())
            return;
        const std::size_t len = payload->size();
        auto *activeBatch = WriteBatch::active;
        const bool sameBatch = activeBatch && activeBatch->socket == conn_.get();
        if (sameBatch)
            activeBatch->flush();
        const std::size_t prefix = frameHeaderSize(len);
        if (maxPendingWriteBytes_ && conn_->pendingWriteBytes() + prefix + len > maxPendingWriteBytes_)
        {
            conn_->forceClose();
            return;
        }
        auto headerBuf = make_segmented_shared<trantor::MsgBuffer>(16);
        char header[10];
        encodeHeader(header, binary ? 0x2 : 0x1, len, prefix);
        headerBuf->append(header, prefix);
        const auto view = payload->view();
        conn_->sendBuffers(std::move(headerBuf), payload, view);
    }

    void WebSocketConnection::send(std::string_view payload, bool binary)
    {
        sendFrame(binary ? 0x2 : 0x1, payload);
    }

    void WebSocketConnection::sendPing(std::string_view payload)
    {
        sendFrame(0x9, payload);
    }

    void WebSocketConnection::close()
    {
        if (auto *b = WriteBatch::active; b && b->socket == conn_.get())
            b->flush();
        if (conn_)
            conn_->shutdown();
    }

    void WebSocketConnection::setHighWaterMark(std::size_t bytes, HighWaterCallback callback)
    {
        if (!conn_ || !conn_->connected())
            return;
        // onOpen/onConnect can run on a Worker. Install the transport
        // callback on the same I/O loop that reads the water mark.
        conn_->getLoop()->runInLoop([conn = conn_, bytes, cb = std::move(callback)]
                                    { conn->setHighWaterMarkCallback(
                                          [cb](const trantor::TcpConnectionPtr &, std::size_t pending)
                                          {
                                              if (cb)
                                                  cb(pending);
                                          },
                                          bytes); });
    }

} // namespace bh_http
