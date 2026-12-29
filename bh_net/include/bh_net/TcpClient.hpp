#pragma once

#include "bh_net/ClientTypes.hpp"
#include "bh_net/TcpEndpoint.hpp"

#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <trantor/net/EventLoop.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace bh_net {

struct TcpClientConfig {
    std::string host = "127.0.0.1";
    std::uint16_t port = 0;
    bool useTls = false;
    std::chrono::milliseconds connectTimeout{3000};
    std::size_t maxMessageBytes = 4 * 1024 * 1024;
    bool verifyTls = true;
    std::size_t maxPendingRequests = 1024;
    std::size_t maxPendingRequestBytes = 16 * 1024 * 1024;
};

// Coroutine-native async TCP client sharing a trantor::EventLoop and ICodec.
// 协程原生异步 TCP 客户端：复用 trantor::EventLoop 与 ICodec，等待 I/O 时挂起并在 CoroutinePool 中恢复。
class TcpClient {
public:
    TcpClient(trantor::EventLoop* loop,
              TcpClientConfig config,
              std::shared_ptr<ICodec> codec = nullptr);
    ~TcpClient();

    TcpClient(const TcpClient&) = delete;
    TcpClient& operator=(const TcpClient&) = delete;

    ClientAwaitable<void> connect();
    ClientAwaitable<PooledString> request(std::string_view payload,
                                          std::chrono::milliseconds timeout = std::chrono::seconds(3));

    ClientAwaitable<PooledString> request(PooledString&& payload,
                                          std::chrono::milliseconds timeout = std::chrono::seconds(3));
    ClientAwaitable<PooledString> request(std::shared_ptr<const PooledString> payload,
                                          std::chrono::milliseconds timeout = std::chrono::seconds(3));

    bool send(std::string_view payload);
    bool send(std::shared_ptr<const PooledString> payload);
    void onMessage(std::function<void(PooledString&&)> cb);
    bool isConnected() const noexcept;
    void close();

private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};

}  // namespace bh_net
