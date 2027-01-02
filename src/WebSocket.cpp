#include "bh_http/WebSocket.hpp"
#include "SimdScan.hpp"
#include "WebSocketMask.hpp"
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>

#include <openssl/evp.h>
#include <openssl/sha.h>

#include <array>
#include <utility>
#include <cstring>
#include <limits>
#include <optional>
#include <trantor/net/EventLoop.h>
#include <trantor/net/TrafficDiagnostics.h>

namespace bh_http
{

    namespace
    {

        constexpr std::string_view kWsMagicGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

        constexpr std::size_t frameHeaderSize(std::size_t len) noexcept
        {
            return len <= 125 ? 2 : len <= 65535 ? 4 : 10;
        }

        // 解析后的帧头信息：headerLength 含 2 字节基础头、扩展长度与 4 字节掩码头。
        struct ParsedFrameHeader
        {
            std::uint64_t payloadLength = 0;
            std::uint8_t headerLength = 0;
            std::uint8_t opcode = 0;
            bool fin = false;
        };

        enum class FrameHeaderStatus : std::uint8_t
        {
            Ok,
            NeedMore,
            Invalid,
        };

        // 热路径快速判定：最常见的客户端帧——单个完整、已掩码、未分片的短数据帧
        // （FIN=1、RSV=0、opcode 1/2、长度 <=125）。任何其他形态（控制帧、扩展长度、
        // 分片、不完整帧、非法位）都返回 false，交给冷路径做完整协议校验。
        // 这里只做少量位测试，不重复冷路径里的通用协议分支，避免放大收帧循环体积。
        inline bool parseShortDataFrameHeader(const unsigned char *data,
                                              std::size_t readable,
                                              bool fragmented,
                                              std::size_t maxMessageBytes,
                                              ParsedFrameHeader &out) noexcept
        {
            if (fragmented || readable < 6)
                return false;
            const unsigned char first = data[0];
            if ((first & 0xf0) != 0x80)
                return false; // FIN=1 且 RSV=0
            const std::uint8_t opcode = first & 0x0f;
            if (opcode != 0x1 && opcode != 0x2)
                return false;
            const unsigned char second = data[1];
            if ((second & 0x80) == 0)
                return false; // 客户端帧必须带掩码
            const std::size_t len = second & 0x7f;
            if (len >= 126 || len > maxMessageBytes)
                return false; // 扩展长度/超限交给冷路径返回正确错误
            if (readable < len + 6)
                return false; // 不完整帧交给冷路径等待更多数据
            out.payloadLength = len;
            out.headerLength = 6;
            out.opcode = opcode;
            out.fin = true;
            return true;
        }

        // 冷路径：完整通用协议头解析，保留全部 RFC 6455 校验与错误语义。
        // 默认 noinline，把冷路径移出 drainFrames 热循环以缩小指令体；
        // 如需对比自动内联可定义 BH_WS_FRAME_HEADER_AUTOINLINE。
#if !defined(BH_WS_FRAME_HEADER_AUTOINLINE)
#if defined(_MSC_VER)
        __declspec(noinline)
#elif defined(__GNUC__) || defined(__clang__)
        __attribute__((noinline))
#endif
#endif
        FrameHeaderStatus parseExtendedFrameHeader(const unsigned char *data,
                                                   std::size_t readable,
                                                   bool fragmented,
                                                   std::size_t fragmentSize,
                                                   std::size_t maxMessageBytes,
                                                   ParsedFrameHeader &out) noexcept
        {
            if (readable < 2)
                return FrameHeaderStatus::NeedMore;
            const bool fin = (data[0] & 0x80) != 0;
            const std::uint8_t rsv = data[0] & 0x70;
            const std::uint8_t opcode = data[0] & 0x0f;
            const bool masked = (data[1] & 0x80) != 0;
            std::uint64_t payloadLen = data[1] & 0x7f;
            const std::uint64_t lengthCode = payloadLen;
            // Reject reserved opcodes and invalid fragment transitions before
            // waiting for or decoding the payload. Control frames may interleave.
            if ((opcode != 0 && opcode != 1 && opcode != 2 &&
                 opcode != 8 && opcode != 9 && opcode != 10) ||
                (opcode == 0 && !fragmented) ||
                ((opcode == 1 || opcode == 2) && fragmented))
                return FrameHeaderStatus::Invalid;

            // RFC 6455: RSV bits must be 0 when no extensions are negotiated, and client frames MUST be masked.
            if (rsv != 0 || !masked)
                return FrameHeaderStatus::Invalid;
            // RFC 6455 §5.5: Control frames MUST NOT be fragmented and MUST have payload <= 125 bytes.
            if ((opcode & 0x08) != 0 && (!fin || payloadLen > 125))
                return FrameHeaderStatus::Invalid;

            std::size_t offset = 2;
            if (payloadLen == 126)
            {
                if (readable < offset + 2)
                    return FrameHeaderStatus::NeedMore;
                payloadLen = (static_cast<std::uint64_t>(data[offset]) << 8) | data[offset + 1];
                offset += 2;
            }
            else if (payloadLen == 127)
            {
                if (readable < offset + 8)
                    return FrameHeaderStatus::NeedMore;
                if ((data[offset] & 0x80) != 0)
                    return FrameHeaderStatus::Invalid; // RFC 6455 §5.2: MSB must be 0
                payloadLen = 0;
                for (int i = 0; i < 8; ++i)
                {
                    payloadLen = (payloadLen << 8) | data[offset + i];
                }
                offset += 8;
            }

            if ((lengthCode == 126 && payloadLen < 126) ||
                (lengthCode == 127 && payloadLen < 65536) ||
                (opcode == 8 && payloadLen == 1) ||
                (opcode == 0 && payloadLen > maxMessageBytes - fragmentSize))
                return FrameHeaderStatus::Invalid;
            if (payloadLen > maxMessageBytes ||
                payloadLen > std::numeric_limits<std::size_t>::max() - offset - 4)
                return FrameHeaderStatus::Invalid;

            out.payloadLength = payloadLen;
            out.headerLength = static_cast<std::uint8_t>(offset + 4);
            out.opcode = opcode;
            out.fin = fin;
            return FrameHeaderStatus::Ok;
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

        bool equalsIgnoreCase(std::string_view a, std::string_view b) noexcept
        {
            if (a.size() != b.size())
                return false;
            for (std::size_t i = 0; i < a.size(); ++i)
            {
                char x = a[i];
                char y = b[i];
                if (x >= 'A' && x <= 'Z')
                    x = static_cast<char>(x - 'A' + 'a');
                if (y >= 'A' && y <= 'Z')
                    y = static_cast<char>(y - 'A' + 'a');
                if (x != y)
                    return false;
            }
            return true;
        }

        // Comma-separated header token match (e.g. Connection: keep-alive, Upgrade).
        bool containsTokenIgnoreCase(std::string_view value, std::string_view token) noexcept
        {
            std::size_t pos = 0;
            while (pos < value.size())
            {
                while (pos < value.size() && (value[pos] == ' ' || value[pos] == '\t' || value[pos] == ','))
                    ++pos;
                std::size_t end = pos;
                while (end < value.size() && value[end] != ',')
                    ++end;
                std::size_t trimmed = end;
                while (trimmed > pos && (value[trimmed - 1] == ' ' || value[trimmed - 1] == '\t'))
                    --trimmed;
                if (equalsIgnoreCase(value.substr(pos, trimmed - pos), token))
                    return true;
                pos = end + (end < value.size() ? 1 : 0);
            }
            return false;
        }

        // RFC 6455 §4.2.1: Sec-WebSocket-Key is base64 of exactly 16 random bytes
        // (24 characters ending in "==").
        bool isValidWebSocketKey(std::string_view key) noexcept
        {
            if (key.size() != 24 || key[22] != '=' || key[23] != '=')
                return false;
            for (std::size_t i = 0; i < 22; ++i)
            {
                const char c = key[i];
                if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                      (c >= '0' && c <= '9') || c == '+' || c == '/'))
                    return false;
            }
            return true;
        }

        bool isValidCloseCode(std::uint16_t code) noexcept
        {
            if (code >= 3000 && code <= 4999)
                return true;
            if (code < 1000 || code > 1014)
                return false;
            return code != 1004 && code != 1005 && code != 1006;
        }

#if defined(BH_HTTP_WS_ECHO_HEADROOM) && !defined(BH_HTTP_WS_DISABLE_ECHO_HEADROOM)
        // The two bytes immediately before a decoded short frame belong to
        // this stack frame. Borrow only while its synchronous callback runs.
        struct EchoView
        {
            static thread_local EchoView *active;
            EchoView *previous;
            trantor::TcpConnection *socket;
            char *frame;
            std::string_view payload;
            EchoView(trantor::TcpConnection *s, char *f, std::string_view p)
                : previous(active), socket(s), frame(f), payload(p) { active = this; }
            ~EchoView() { active = previous; }
        };
        thread_local EchoView *EchoView::active = nullptr;
#endif

        // Coalesce small, synchronous writes only for
        // the socket currently being read on this thread. No extra timer.
        struct WriteBatch
        {
            // One TLS record at most, scoped to this read (no per-connection
            // allocation and no waiting for a subsequent read). 线程本地共享
            // 16 KiB 暂存区，避免每次回调在栈上分配并触发栈探测。
            static constexpr std::size_t kCapacity = 16 * 1024;
            static thread_local WriteBatch *active;
            static thread_local char buffer[kCapacity];
            WriteBatch *previous;
            trantor::TcpConnection *socket;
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
                    BH_TRAFFIC_ADD(batchFlushes, 1);
                    active = nullptr;
                    socket->send(buffer, n);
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
        thread_local char WriteBatch::buffer[WriteBatch::kCapacity];

    } // namespace

    void WebSocketConnection::withWriteBatch(trantor::TcpConnection *socket,
                                              const std::function<void()> &read)
    {
        WriteBatch batch(socket);
        read();
    }

    void WebSocketConnection::withWriteBatchRaw(trantor::TcpConnection *socket,
                                                 void (*read)(void *), void *context)
    {
        WriteBatch batch(socket);
        read(context);
    }

    WebSocketConnection::WebSocketConnection(std::uint64_t id,
                                             trantor::TcpConnectionPtr conn,
                                             WebSocketHandlers handlers,
                                             std::size_t maxMessageBytes,
                                             std::size_t maxPendingWriteBytes)
        : WebSocketConnection(id,
                              std::move(conn),
                              make_segmented_shared<WebSocketHandlers>(std::move(handlers)),
                              maxMessageBytes,
                              maxPendingWriteBytes) {}

    WebSocketConnection::WebSocketConnection(std::uint64_t id,
                                             trantor::TcpConnectionPtr conn,
                                             std::shared_ptr<const WebSocketHandlers> handlers,
                                             std::size_t maxMessageBytes,
                                             std::size_t maxPendingWriteBytes)
        : id_(id),
          conn_(std::move(conn)),
          handlers_(std::move(handlers)),
          maxMessageBytes_(maxMessageBytes),
          maxPendingWriteBytes_(maxPendingWriteBytes) {}

    WebSocketConnection::~WebSocketConnection()
    {
        // The fragment object and its blocks use the global pool.
        releaseFragmentBuffer();
    }

    std::string WebSocketConnection::computeAcceptKey(std::string_view clientKey)
    {
        const std::size_t combinedLen = clientKey.size() + kWsMagicGuid.size();
        std::array<char, 128> stackBuf{};
        PooledString heapBuf{BlockMemPool::threadLocal()};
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
        std::array<char, 192> out;
        return std::string(buildHandshakeResponse(req, out));
    }

    std::string_view WebSocketConnection::buildHandshakeResponse(
        const Request &req, std::array<char, 192> &out)
    {
        const auto key = req.header("sec-websocket-key");
        const auto version = req.header("sec-websocket-version");
        // RFC 6455 §4.2.1: require version 13, a well-formed 16-byte base64 key,
        // and both Upgrade: websocket and Connection: Upgrade tokens.
        if (version != "13" || !isValidWebSocketKey(key) ||
            !containsTokenIgnoreCase(req.header("connection"), "upgrade") ||
            !containsTokenIgnoreCase(req.header("upgrade"), "websocket"))
        {
            return {};
        }
        constexpr std::string_view prefix =
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            "Sec-WebSocket-Accept: ";
        // Validated keys are exactly 24 bytes. Encode directly into the 101 reply.
        std::array<char, 24 + kWsMagicGuid.size()> combined;
        std::memcpy(combined.data(), key.data(), 24);
        std::memcpy(combined.data() + 24, kWsMagicGuid.data(), kWsMagicGuid.size());
        unsigned char digest[SHA_DIGEST_LENGTH];
        if (!SHA1(reinterpret_cast<const unsigned char *>(combined.data()), combined.size(), digest))
            return {};
        static_assert(prefix.size() + 28 + 4 <= 192);
        std::memcpy(out.data(), prefix.data(), prefix.size());
        if (EVP_EncodeBlock(reinterpret_cast<unsigned char *>(out.data() + prefix.size()),
                            digest, sizeof digest) != 28)
            return {};
        std::memcpy(out.data() + prefix.size() + 28, "\r\n\r\n", 4);
        return {out.data(), prefix.size() + 32};
    }

    bool WebSocketConnection::rejectText()
    {
        invalidText_ = true;
        sendFrame(0x8, "\x03\xef"); // 1007, invalid payload data
        close();
        return false;
    }

    bool WebSocketConnection::onData(trantor::MsgBuffer &buffer)
    {
        return onOwnedData(buffer, {});
    }

    bool WebSocketConnection::onOwnedData(trantor::MsgBuffer &buffer, const bh_net::ChannelPtr &owner) try
    {
        // A synchronous callback can close or reenter the connection. Never
        // allow another frame to overwrite a fragment view still in use.
        if (fragmentDelivering_) return false;
        if (invalidText_) {
            buffer.retrieveAll();
            return false;
        }
        // A single complete small message can skip the general frame loop.
        // Copy the decoded bytes to the stack before consuming the buffer:
        // retrieveAll may release oversized storage.
        const auto n = buffer.readableBytes();
        if (n >= 6 && n <= 131 && !fragmented_ &&
            (!WriteBatch::active || WriteBatch::active->socket == conn_.get()))
        {
            const auto *data = reinterpret_cast<const unsigned char *>(buffer.peek());
            // Standalone masked empty close: no payload to decode or batch.
            if (n == 6 && data[0] == 0x88 && data[1] == 0x80) {
                buffer.retrieveAll();
                sendFrame(0x8, {});
                close();
                return true;
            }
            const auto len = n - 6;
            if ((data[0] == 0x81 || data[0] == 0x82) && data[1] == (0x80 | len) &&
                len <= maxMessageBytes_
            )
            {
                const bool binary = data[0] == 0x82;
                BH_TRAFFIC_ADD(wsFrames, 1);
                BH_TRAFFIC_ADD(decodedBytes, len);
                char decoded[127];
                char *payload = decoded + 2;
                bool ascii = false;
                if (binary) simd::xorMask4(payload, data + 6, len, data + 2);
                else ascii = simd::xorMask4AndCheckAscii(payload, data + 6, len, data + 2);
                buffer.retrieveAll();
                if (!binary && !ascii && !text_.consume({payload, len}, true)) return rejectText();
#ifdef BH_HTTP_ENABLE_JSON
                if (!binary && handlers_ && handlers_->onJson) {
                    bh_net::ChannelPtr fallback;
                    if (!owner) fallback = self();
                    if (WriteBatch::active && WriteBatch::active->socket != conn_.get())
                        WriteBatch::active->flush();
                    handlers_->onJson(owner ? owner : fallback, bh_net::json::parse({payload, len}));
                    return true;
                }
#endif
                if (handlers_ && handlers_->onMessage)
                {
#if defined(BH_HTTP_WS_ECHO_HEADROOM) && !defined(BH_HTTP_WS_DISABLE_ECHO_HEADROOM)
                    EchoView echo(conn_.get(), decoded, {payload, len});
#endif
                    // The server holds the context throughout dispatch. Borrow its
                    // channel instead of upgrading a weak_ptr for every small frame.
                    if (owner)
                        handlers_->onMessage(owner, {payload, len}, binary);
                    else
                        handlers_->onMessage(self(), {payload, len}, binary);
                }
                return true;
            }
        }
        return drainFrames(buffer, owner);
    }
    catch (...) {
        buffer.retrieveAll();
        return false;
    }

    // ThinLTO otherwise folds the 16 KiB stack probe into every single-frame read.
#if defined(_MSC_VER)
    __declspec(noinline)
#elif defined(__GNUC__) || defined(__clang__)
    __attribute__((noinline))
#endif
    bool WebSocketConnection::drainFrames(trantor::MsgBuffer &buffer, const bh_net::ChannelPtr &owner)
    {
        // Coalesce small synchronous replies produced while draining this read
        // buffer; the batch is scoped to one onData call and flushed before it
        // returns (never waiting for future messages).
        // Acquire one owning reference for this read, including the final flush.
        // A callback may retain its own copy or close the connection.
        bh_net::ChannelPtr channel;
        std::optional<WriteBatch> batch;
        if (WriteBatch::active && WriteBatch::active->socket != conn_.get())
            WriteBatch::active->flush();
        auto ensureBatchForMoreFrames = [&] {
            if (!batch && buffer.readableBytes() > 0 &&
                (!WriteBatch::active || WriteBatch::active->socket != conn_.get()))
                batch.emplace(conn_.get());
        };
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
            ensureBatchForMoreFrames();
            if (!owner && !channel)
                channel = self();
            const auto &recipient = owner ? owner : channel;
#ifdef BH_HTTP_ENABLE_JSON
            if (!binary && handlers_ && handlers_->onJson)
                return handlers_->onJson(recipient, bh_net::json::parse(payload));
#endif
            if (handlers_ && handlers_->onMessage)
                handlers_->onMessage(recipient, payload, binary);
        };
        while (buffer.readableBytes() >= 2)
        {
            const auto *data = reinterpret_cast<const unsigned char *>(buffer.peek());
            const std::size_t readable = buffer.readableBytes();
            ParsedFrameHeader frame;
            std::size_t totalLen = 0;
            if (parseShortDataFrameHeader(data, readable, fragmented_, maxMessageBytes_, frame))
            {
                totalLen = static_cast<std::size_t>(frame.payloadLength) + frame.headerLength;
            }
            else
            {
                const auto status = parseExtendedFrameHeader(
                    data, readable, fragmented_, fragmentBuffer_ ? fragmentBuffer_->size() : 0, maxMessageBytes_, frame);
                if (status == FrameHeaderStatus::Invalid)
                    return false;
                if (status == FrameHeaderStatus::NeedMore)
                    return true;
                totalLen = static_cast<std::size_t>(frame.payloadLength) + frame.headerLength;
                if (readable < totalLen)
                {
                    // Reserve only after a substantial part of a bounded frame
                    // has arrived. A length declaration alone allocates nothing.
                    if (readable >= 1024 &&
                        totalLen <= 16 * 1024 - trantor::MsgBuffer::kBufferOffset)
                        buffer.reserveWritableBytes(totalLen - readable);
                    return true;
                }
            }
            const bool fin = frame.fin;
            const std::uint8_t opcode = frame.opcode;
            const std::size_t payloadLen = static_cast<std::size_t>(frame.payloadLength);
            const std::size_t payloadOffset = frame.headerLength;
            std::array<unsigned char, 4> maskKey{
                data[payloadOffset - 4], data[payloadOffset - 3],
                data[payloadOffset - 2], data[payloadOffset - 1]};

            // Consume before dispatch. The view is borrowed only for the synchronous
            // call, and fragmented messages copy into their persistent buffer.
            auto *plain = buffer.beginWrite() - readable + payloadOffset;
            // Close 帧需要解掩码后校验状态码与原因文本；Pong 负载不使用，可跳过解码。
            bool ascii = false;
            if (opcode == 1 && fin)
                ascii = simd::xorMask4AndCheckAscii(plain, data + payloadOffset, payloadLen, maskKey.data());
            else if (opcode != 0xA)
                simd::xorMask4(plain, data + payloadOffset, payloadLen, maskKey.data());
            BH_TRAFFIC_ADD(wsFrames, 1);
            if (opcode != 0xA) { BH_TRAFFIC_ADD(decodedBytes, payloadLen); }
            const std::string_view decoded(plain, payloadLen);
            if (totalLen == buffer.readableBytes())
            {
                buffer.unwrite(totalLen);
                reset.drained = &buffer;
            }
            else
                buffer.retrieve(totalLen);

            if ((opcode == 1 && !fragmented_) ||
                (opcode == 0 && fragmented_ && !fragmentedBinary_))
            {
                if (!ascii && !text_.consume(decoded, fin)) return rejectText();
            }
            if (fin && !fragmented_ && (opcode == 1 || opcode == 2))
            {
                deliver(decoded, opcode == 2);
                continue;
            }
            if (opcode == 0x8)
            {
                // RFC 6455 §5.5.1: close payload is either empty or a 2-byte status
                // code (valid code range) followed by a UTF-8 reason.
                if (decoded.size() == 1)
                    return false;
                if (decoded.size() >= 2)
                {
                    const auto code = static_cast<std::uint16_t>(
                        (static_cast<std::uint16_t>(static_cast<unsigned char>(decoded[0])) << 8) |
                        static_cast<unsigned char>(decoded[1]));
                    if (!isValidCloseCode(code) || !detail::WebSocketUtf8{}.consume(decoded.substr(2), true))
                        return false;
                }
                sendFrame(0x8, {});
                close();
                return true;
            }
            if (opcode == 0x9)
            {
                // Ping -> reply Pong with same payload
                sendFrame(0xA, decoded);
                if (auto *b = WriteBatch::active; b && b->socket == conn_.get()) b->flush();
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
                BH_TRAFFIC_ADD(copiedBytes, decoded.size());
                if (!fragmentBuffer_ || decoded.size() > fragmentBuffer_->capacity())
                    BH_TRAFFIC_ADD(poolRequests, 1);
                ensureFragmentBuffer().assign(decoded);
                continue;
            }
            if (opcode == 0x0)
            {
                if (!fragmented_)
                    return false;
                auto &fragBuf = ensureFragmentBuffer();
                if (decoded.size() > maxMessageBytes_ - fragBuf.size())
                    return false;
                BH_TRAFFIC_ADD(copiedBytes, decoded.size());
                if (decoded.size() > fragBuf.capacity() - fragBuf.size())
                    BH_TRAFFIC_ADD(poolRequests, 1);
                fragBuf.append(decoded);
                if (fin)
                {
                    fragmented_ = false;
                    const bool binary = fragmentedBinary_;
                    fragmentDelivering_ = true;
                    struct FragmentGuard {
                        WebSocketConnection& self;
                        ~FragmentGuard() {
                            self.fragmentDelivering_ = false;
                            self.recycleFragmentBuffer();
                        }
                    } guard{*this};
                    if (handlers_ && handlers_->onOwnedMessage
#ifdef BH_HTTP_ENABLE_JSON
                        && (binary || !handlers_->onJson)
#endif
                    ) {
                        ensureBatchForMoreFrames();
                        auto recipient = owner ? owner : self();
                        handlers_->onOwnedMessage(recipient, std::move(fragBuf), binary);
                    } else {
                        deliver(fragBuf.view(), binary);
                    }
                }
                continue;
            }
            return false;
        }
        return true;
    }

    void WebSocketConnection::onDisconnected()
    {
        // A close from inside onMessage must not invalidate its borrowed view.
        if (!fragmentDelivering_) releaseFragmentBuffer();
        if (!closed_)
        {
            closed_ = true;
            if (handlers_ && handlers_->onClose)
            {
                try { handlers_->onClose(self()); } catch (...) {}
            }
        }
    }

    static std::size_t pendingBytes(trantor::TcpConnection *conn) {
        BH_TRAFFIC_ADD(pendingChecks, 1);
        return conn->pendingWriteBytes();
    }

    bool WebSocketConnection::reservePost(std::size_t bytes)
    {
        auto used = posted_.load(std::memory_order_acquire);
        do {
            if (maxPendingWriteBytes_ && (bytes > maxPendingWriteBytes_ ||
                used > maxPendingWriteBytes_ - bytes ||
                pendingBytes(conn_.get()) > maxPendingWriteBytes_ - bytes - used)) {
                conn_->forceClose();
                return false;
            }
        } while (!posted_.compare_exchange_weak(used, used + bytes, std::memory_order_acq_rel));
        return true;
    }

    // Build the wire image once on the producer. Keep the reservation until
    // send() has consumed the bytes or charged the unsent tail to the transport.
    void WebSocketConnection::postFrame(std::uint8_t opcode, std::string_view payload)
    {
        const auto prefix = frameHeaderSize(payload.size());
        const auto bytes = prefix + payload.size();
        if (!reservePost(bytes)) return;
        try {
            PooledString frame(BlockMemPool::global());
            frame.resizeForOverwrite(bytes);
            encodeHeader(frame.data(), opcode, payload.size(), prefix);
            if (!payload.empty()) std::memcpy(frame.data() + prefix, payload.data(), payload.size());
            BH_TRAFFIC_ADD(copiedBytes, payload.size());
            BH_TRAFFIC_ADD(poolRequests, 1);
            conn_->getLoop()->queueInLoop([self = self(), frame = std::move(frame)] {
                const auto n = frame.size();
                try {
                    if (self->maxPendingWriteBytes_ &&
                        pendingBytes(self->conn_.get()) > self->maxPendingWriteBytes_ - n)
                        self->conn_->forceClose();
                    else
                        self->conn_->send(frame.data(), n);
                } catch (...) { self->conn_->forceClose(); }
                self->posted_.fetch_sub(n, std::memory_order_release);
            });
        } catch (...) {
            posted_.fetch_sub(bytes, std::memory_order_release);
            throw;
        }
    }

    void WebSocketConnection::sendFrame(std::uint8_t opcode, std::string_view payload)
    {
        // A retained channel may outlive its server and I/O loop.
        if (!conn_ || !conn_->connected()) return;
        const auto len = payload.size();
        const std::size_t headerLen = frameHeaderSize(len);
        auto *batch = WriteBatch::active;
        if (batch && batch->socket != conn_.get())
            batch = nullptr;
        if (batch && (opcode & 0x08)) {
            batch->flush();
            batch = nullptr;
        }
#ifdef BH_HTTP_LEGACY_SEND_CHECKS
        if (!batch && !conn_->getLoop()->isInLoopThread()) {
            postFrame(opcode, payload);
            return;
        }
        if (!batch && len <= 125) {
            if (maxPendingWriteBytes_ && pendingBytes(conn_.get()) + 2 + len > maxPendingWriteBytes_) {
                conn_->forceClose();
                return;
            }
#if defined(BH_HTTP_WS_ECHO_HEADROOM) && !defined(BH_HTTP_WS_DISABLE_ECHO_HEADROOM)
            if ((opcode == 1 || opcode == 2) && EchoView::active &&
                EchoView::active->socket == conn_.get() &&
                EchoView::active->payload.data() == payload.data() &&
                EchoView::active->payload.size() == len) {
                char *head = EchoView::active->frame;
                head[0] = static_cast<char>(0x80 | opcode);
                head[1] = static_cast<char>(len);
                conn_->send(head, 2 + len);
                return;
            }
#endif
            char frame[127];
            frame[0] = static_cast<char>(0x80 | opcode);
            frame[1] = static_cast<char>(len);
            if (len) std::memcpy(frame + 2, payload.data(), len);
            BH_TRAFFIC_ADD(copiedBytes, len);
            conn_->send(frame, 2 + len);
            return;
        }
#else
        if ((!batch || batch->socket != conn_.get()) && len <= 125)
        {
            // The checked send owns the thread and connection checks. An
            // off-loop frame must still use the posted ownership path.
            if (maxPendingWriteBytes_)
            {
                if (!conn_->getLoop()->isInLoopThread())
                {
                    if (conn_->connected()) postFrame(opcode, payload);
                    return;
                }
                if (pendingBytes(conn_.get()) + 2 + len > maxPendingWriteBytes_)
                {
                    conn_->forceClose();
                    return;
                }
            }
            char frame[127];
            frame[0] = static_cast<char>(0x80 | opcode);
            frame[1] = static_cast<char>(len);
#if defined(BH_HTTP_WS_ECHO_HEADROOM) && !defined(BH_HTTP_WS_DISABLE_ECHO_HEADROOM)
            if ((opcode == 1 || opcode == 2) && EchoView::active &&
                EchoView::active->socket == conn_.get() &&
                EchoView::active->payload.data() == payload.data() &&
                EchoView::active->payload.size() == len)
            {
                char *head = EchoView::active->frame;
                head[0] = frame[0];
                head[1] = frame[1];
                if (conn_->sendInLoopChecked(head, 2 + len) == trantor::SendResult::WrongThread)
                    postFrame(opcode, payload);
                return;
            }
#endif
            if (len) std::memcpy(frame + 2, payload.data(), len);
            BH_TRAFFIC_ADD(copiedBytes, len);
            if (conn_->sendInLoopChecked(frame, 2 + len) == trantor::SendResult::WrongThread)
            {
                if (conn_->connected()) postFrame(opcode, payload);
            }
            return;
        }
#endif
        if (!conn_->connected()) return;
        if (!batch && !conn_->getLoop()->isInLoopThread()) {
            postFrame(opcode, payload);
            return;
        }
        if (batch && headerLen + len > WriteBatch::kCapacity - batch->used)
            batch->flush();

        if (maxPendingWriteBytes_)
        {
            auto pending = pendingBytes(conn_.get());
            // A small write cap may be lower than the batch capacity. Give the
            // socket a chance to drain before counting the next frame.
            if (batch && batch->used && pending + batch->used + headerLen + len > maxPendingWriteBytes_)
            {
                batch->flush();
                pending = pendingBytes(conn_.get());
            }
            if (pending + headerLen + len > maxPendingWriteBytes_)
            {
                conn_->forceClose();
                return;
            }
        }

        // Encode directly in the batch to avoid a second header copy per frame.
        char scratch[10];
        const bool buffered = batch && headerLen + len <= WriteBatch::kCapacity;
        char *header = buffered ? WriteBatch::buffer + batch->used : scratch;
        encodeHeader(header, opcode, len, headerLen);
        if (buffered)
        {
            if (len)
                std::memcpy(header + headerLen, payload.data(), len);
            BH_TRAFFIC_ADD(copiedBytes, len);
            batch->used += headerLen + len;
            return;
        }

        if (!conn_->isSSLConnection()) {
            conn_->sendHeaderAndBody({header, headerLen}, {}, payload);
            return;
        }
        // TLS needs contiguous plaintext for a single record. send() consumes
        // or copies the bytes before returning on the I/O thread. Use a
        // separate slot from WriteBatch so an active batch is never overwritten.
        struct WsWriteScratch {
            char bytes[WriteBatch::kCapacity];
            bool inUse = false;
        };
        thread_local WsWriteScratch scratchSlot;
        if (headerLen + len <= WriteBatch::kCapacity && !scratchSlot.inUse) {
            scratchSlot.inUse = true;
            struct Guard {
                bool& inUse;
                ~Guard() { inUse = false; }
            } guard{scratchSlot.inUse};
            std::memcpy(scratchSlot.bytes, header, headerLen);
            if (len) std::memcpy(scratchSlot.bytes + headerLen, payload.data(), len);
            BH_TRAFFIC_ADD(copiedBytes, len);
            conn_->send(scratchSlot.bytes, headerLen + len);
            return;
        }
        PooledString frame(BlockMemPool::threadLocal());
        frame.reserve(headerLen + len);
        frame.append(std::string_view(header, headerLen));
        frame.append(payload);
        BH_TRAFFIC_ADD(copiedBytes, len);
        BH_TRAFFIC_ADD(poolRequests, 1);
        conn_->send(frame.data(), frame.size());
    }

    void WebSocketConnection::send(std::shared_ptr<const PooledString> payload, bool binary)
    {
        sendShared(payload, binary);
    }

    void WebSocketConnection::sendShared(const std::shared_ptr<const PooledString> &payload, bool binary)
    {
        if (!payload || !conn_ || !conn_->connected())
            return;
        // For small synchronous replies, preserve ordering inside the active
        // batch. Larger broadcasts retain their shared, zero-copy payload.
        if (conn_->getLoop()->isInLoopThread())
        {
            auto *activeBatch = WriteBatch::active;
            const bool sameBatch = activeBatch && activeBatch->socket == conn_.get();
            constexpr std::size_t kMaxBatchedSharedPayload = 1024;
            if (payload->size() <= 125 ||
                (sameBatch && payload->size() <= kMaxBatchedSharedPayload))
                return sendFrame(binary ? 0x2 : 0x1, payload->view());
        }
        // Non-global payloads must be consumed before the caller's pool expires.
        if (&payload->memoryPool() != &BlockMemPool::global())
            return sendFrame(binary ? 0x2 : 0x1, payload->view());
        const std::size_t len = payload->size();
        if (!conn_->getLoop()->isInLoopThread()) {
            const auto bytes = frameHeaderSize(len) + len;
            if (!reservePost(bytes)) return;
            try {
                conn_->getLoop()->queueInLoop([self = self(), bytes, payload, binary] {
                    try { self->sendShared(payload, binary); }
                    catch (...) { self->conn_->forceClose(); }
                    self->posted_.fetch_sub(bytes, std::memory_order_release);
                });
            } catch (...) {
                posted_.fetch_sub(bytes, std::memory_order_relaxed);
                throw;
            }
            return;
        }
        auto *activeBatch = WriteBatch::active;
        const bool sameBatch = activeBatch && activeBatch->socket == conn_.get();
        if (sameBatch)
            activeBatch->flush();
        const std::size_t prefix = frameHeaderSize(len);
        if (maxPendingWriteBytes_ && pendingBytes(conn_.get()) + prefix + len > maxPendingWriteBytes_)
        {
            conn_->forceClose();
            return;
        }
        char header[10];
        encodeHeader(header, binary ? 0x2 : 0x1, len, prefix);
        conn_->sendHeaderAndBody({header, prefix}, payload, payload->view());
    }

    void WebSocketConnection::send(std::string_view payload, bool binary)
    {
        sendFrame(binary ? 0x2 : 0x1, payload);
    }

    void WebSocketConnection::sendPing(std::string_view payload)
    {
        if (payload.size() <= 125) sendFrame(0x9, payload);
    }

    void WebSocketConnection::close()
    {
        if (!conn_ || !conn_->connected()) return;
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
                                                  { try { cb(pending); } catch (...) {} }
                                          },
                                          bytes); });
    }

} // namespace bh_http
