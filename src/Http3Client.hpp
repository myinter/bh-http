#pragma once

#include "bh_http/HttpTypes.hpp"
#include "bh_net/ClientTypes.hpp"

#include <trantor/net/EventLoop.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

namespace bh_http::detail {

// Execute a single HTTP/3 request over QUIC (ngtcp2 + nghttp3 + OpenSSL 3.5+ QUIC) on `loop`.
// 在指定 EventLoop 上执行单次原生 HTTP/3（QUIC）请求，完成后通过 ClientOpState 回池唤醒协程。
void executeHttp3Request(trantor::EventLoop* loop,
                         std::string host,
                         std::uint16_t port,
                         std::string method,
                         std::string target,
                         std::string contentType,
                         std::string authorization,
                         std::string accept,
                         PooledString body,
                         bool verifyTls,
                         std::size_t maxResponseBodyBytes,
                         std::chrono::milliseconds timeout,
                         std::shared_ptr<bh_net::ClientOpState<Response>> state);

}  // namespace bh_http::detail
