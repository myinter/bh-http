#pragma once

#include "bh_http/HttpTypes.hpp"
#include "bh_net/ClientTypes.hpp"

#include <trantor/net/EventLoop.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

namespace bh_http::detail {

// Multiplexed HTTP/3 (QUIC) client session pool:
// reuses a single QUIC connection per host:port across concurrent bidirectional streams.
// 多路复用 HTTP/3（QUIC）客户端会话池：按 host:port 复用单条 QUIC 连接，并发请求各自开独立双向流。
class Http3ClientPool {
public:
    Http3ClientPool();
    ~Http3ClientPool();

    void execute(trantor::EventLoop* loop,
                 std::string host,
                 std::uint16_t port,
                 std::string method,
                 std::string target,
                 std::string contentType,
                 std::string authorization,
                 std::string accept,
                 Request::SharedBody body,
                 bool verifyTls,
                 std::size_t maxResponseBodyBytes,
                 std::chrono::milliseconds connectTimeout,
                 std::chrono::milliseconds timeout,
                 std::shared_ptr<bh_net::ClientOpState<Response>> state,
                 std::function<void()> onFallback = nullptr);

    void close();

private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};

}  // namespace bh_http::detail
