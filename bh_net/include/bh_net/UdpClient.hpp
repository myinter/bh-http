#pragma once

#include "bh_net/ClientTypes.hpp"
#include "bh_net/UdpEndpoint.hpp"

#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <trantor/net/EventLoop.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace bh_net {

// Coroutine-native async UDP client hosted on a trantor::EventLoop.
// 协程原生异步 UDP 客户端：基于非阻塞 UDP socket 与 trantor::EventLoop，支持 co_await 请求-响应与超时。
class UdpClient {
public:
    UdpClient(trantor::EventLoop* loop,
              std::string host,
              std::uint16_t port,
              std::size_t maxDatagramBytes = 65507);
    ~UdpClient();

    UdpClient(const UdpClient&) = delete;
    UdpClient& operator=(const UdpClient&) = delete;

    bool send(std::string_view datagram);
    ClientAwaitable<PooledString> request(std::string_view datagram,
                                          std::chrono::milliseconds timeout = std::chrono::seconds(1));
    void close();

private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};

}  // namespace bh_net
