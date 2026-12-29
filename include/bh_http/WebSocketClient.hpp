#pragma once

#include "bh_net/ClientTypes.hpp"

#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <trantor/net/EventLoop.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string_view>

namespace bh_http {

struct WebSocketMessage {
    PooledString payload{BlockMemPool::global()};
    bool binary = false;
};

struct WebSocketClientConfig {
    std::chrono::milliseconds connectTimeout{3000};
    std::size_t maxMessageBytes = 4 * 1024 * 1024;
    bool verifyTls = true;
    // Unconsumed payloads only. Zero disables buffering, not the limit.
    // Overflow closes the session. Drain queued messages before Overloaded.
    std::size_t maxPendingMessages = 1024;
    std::size_t maxPendingMessageBytes = 8 * 1024 * 1024;
};

// Coroutine-native RFC 6455 WebSocket client (ws:// and wss://) with SIMD frame masking.
// 协程原生 RFC 6455 WebSocket 客户端（支持 ws:// 与 wss://，客户端发包掩码走 SIMD xorMask4 加速）。
class WebSocketClient {
public:
    explicit WebSocketClient(trantor::EventLoop* loop, WebSocketClientConfig config = {});
    ~WebSocketClient();

    WebSocketClient(const WebSocketClient&) = delete;
    WebSocketClient& operator=(const WebSocketClient&) = delete;

    bh_net::ClientAwaitable<void> connect(std::string_view url,
                                          std::chrono::milliseconds timeout = {});

    bool send(std::string_view payload, bool binary = false);
    bool send(std::shared_ptr<const PooledString> payload, bool binary = false);
    bool sendPing(std::string_view payload = {});

    bh_net::ClientAwaitable<WebSocketMessage> recv(
        std::chrono::milliseconds timeout = std::chrono::seconds(10));

    void onMessage(std::function<void(WebSocketMessage&&)> cb);
    void onClose(std::function<void()> cb);
    bool isOpen() const noexcept;
    void close();

private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};

}  // namespace bh_http
