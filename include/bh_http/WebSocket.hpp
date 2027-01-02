#pragma once

#include "HttpTypes.hpp"
#include "WebSocketUtf8.hpp"
#include <array>
#include <atomic>
#include "bh_net/Channel.hpp"

#include <trantor/net/TcpConnection.h>
#include <trantor/utils/MsgBuffer.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace bh_http {

struct WebSocketHandlers {
    std::function<void(const bh_net::ChannelPtr&, const Request&)> onOpen;
    std::function<void(const bh_net::ChannelPtr&, std::string_view, bool isBinary)> onMessage;
    std::function<void(const bh_net::ChannelPtr&)> onClose;
#ifdef BH_HTTP_ENABLE_JSON
    bh_net::JsonHandler onJson;
#endif
    // Internal worker handoff for an upgraded HTTP request.
    std::function<void(const bh_net::ChannelPtr&, RequestPool::Handle)> onOpenOwned;
    // Internal worker handoff for assembled messages. The buffer uses the
    // global block pool and may be destroyed on the receiving thread.
    std::function<void(const bh_net::ChannelPtr&, PooledBuffer&&, bool)> onOwnedMessage;
};

// RFC 6455 WebSocket server connection implementing bh_net::IMessageChannel.
class WebSocketConnection final : public bh_net::IMessageChannel,
                                  public std::enable_shared_from_this<WebSocketConnection> {
public:
    WebSocketConnection(std::uint64_t id,
                        trantor::TcpConnectionPtr conn,
                        WebSocketHandlers handlers,
                        std::size_t maxMessageBytes = 4 * 1024 * 1024,
                        std::size_t maxPendingWriteBytes = 0);
    WebSocketConnection(std::uint64_t id,
                        trantor::TcpConnectionPtr conn,
                        std::shared_ptr<const WebSocketHandlers> handlers,
                        std::size_t maxMessageBytes = 4 * 1024 * 1024,
                        std::size_t maxPendingWriteBytes = 0);
    ~WebSocketConnection() override;

    // Computes RFC 6455 Sec-WebSocket-Accept header value from Sec-WebSocket-Key.
    static std::string computeAcceptKey(std::string_view clientKey);

    // Builds the HTTP 101 Switching Protocols handshake response; empty if invalid.
    static std::string buildHandshakeResponse(const Request& req);

    // Feeds raw bytes from trantor::MsgBuffer after upgrade. Returns false on protocol error.
    bool onData(trantor::MsgBuffer& buffer);
    void onDisconnected();
    bool invalidText() const noexcept { return invalidText_; }
    static std::string_view buildHandshakeResponse(const Request&, std::array<char, 192>&);

    std::uint64_t id() const noexcept override { return id_; }
    bool isOpen() const noexcept override { return conn_ && conn_->connected(); }
    std::string peerAddress() const override {
        return conn_ ? conn_->peerAddr().toIpPort() : std::string{};
    }

    void send(std::shared_ptr<const PooledString> payload, bool binary = true) override;
    void sendShared(const std::shared_ptr<const PooledString>& payload, bool binary = true) override;
    void send(std::string_view payload, bool binary = true) override;
    void sendPing(std::string_view payload = {});
    void close() override;
    void setHighWaterMark(std::size_t bytes, HighWaterCallback callback) override;

#ifdef BH_HTTP_ENABLE_JSON
    using bh_net::IMessageChannel::sendJson;
#endif

private:
    friend class Server;
    std::shared_ptr<WebSocketConnection> self() { return shared_from_this(); }
    static void withWriteBatch(trantor::TcpConnection *socket, const std::function<void()> &read);
    // 裸函数版本：供 TLS 读作用域等热路径复用，不构造 std::function。
    static void withWriteBatchRaw(trantor::TcpConnection *socket,
                                  void (*read)(void *), void *context);
    bool onOwnedData(trantor::MsgBuffer& buffer, const bh_net::ChannelPtr& owner);
    bool drainFrames(trantor::MsgBuffer& buffer, const bh_net::ChannelPtr& owner);
    std::atomic<std::size_t> posted_{0};
    void postFrame(std::uint8_t opcode, std::string_view payload);
    bool reservePost(std::size_t bytes);
    void sendFrame(std::uint8_t opcode, std::string_view payload);

    PooledBuffer& ensureFragmentBuffer() {
        if (!fragmentBuffer_)
            fragmentBuffer_ = make_segmented_raw<PooledBuffer>(BlockMemPool::global());
        return *fragmentBuffer_;
    }
    void releaseFragmentBuffer() noexcept {
        reset_segmented_raw(fragmentBuffer_);
    }

    void recycleFragmentBuffer() noexcept {
        if (!fragmentBuffer_) return;
        if (closed_ || fragmentBuffer_->capacity() > 16 * 1024)
            releaseFragmentBuffer();
        else
            fragmentBuffer_->clear();
    }

    std::uint64_t id_;
    trantor::TcpConnectionPtr conn_;
    std::shared_ptr<const WebSocketHandlers> handlers_;
    std::size_t maxMessageBytes_;
    std::size_t maxPendingWriteBytes_ = 0;
    bool rejectText();
    detail::WebSocketUtf8 text_;
    bool invalidText_ = false;
    bool fragmented_ = false;
    bool fragmentedBinary_ = false;
    bool closed_ = false;
    bool fragmentDelivering_ = false;
    PooledBuffer *fragmentBuffer_ = nullptr;
};

}  // namespace bh_http
