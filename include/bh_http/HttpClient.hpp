#pragma once

#include "bh_http/HttpTypes.hpp"
#include "bh_net/ClientTypes.hpp"

#include <trantor/net/EventLoop.h>
#include <trantor/net/EventLoopThreadPool.h>

#include <chrono>
#include <cstddef>
#include <memory>
#include <string_view>

namespace bh_http {

enum class HttpVersion : std::uint8_t {
    Auto = 0,
    Http1,
    Http2,
    Http3
};

struct HttpClientConfig {
    std::size_t maxConnectionsPerHost = 16;
    std::chrono::milliseconds connectTimeout{3000};
    std::chrono::milliseconds defaultTimeout{5000};
    std::size_t maxResponseBodyBytes = 8 * 1024 * 1024;
    bool verifyTls = true;
    HttpVersion version = HttpVersion::Auto;
    bool enableHttp2 = true;
    bool enableHttp3 = false;
};

// Coroutine-native async HTTP/1.1 client with per-host Keep-Alive connection pooling.
// 协程原生异步 HTTP/1.1 客户端：内置按主机分桶的 Keep-Alive 连接池，支持 TLS、Chunked 与 CoroutinePool 回池恢复。
class HttpClient {
public:
    explicit HttpClient(trantor::EventLoop* loop, HttpClientConfig config = {});
    explicit HttpClient(trantor::EventLoopThreadPool* ioPool, HttpClientConfig config = {});
    ~HttpClient();

    HttpClient(const HttpClient&) = delete;
    HttpClient& operator=(const HttpClient&) = delete;

    bh_net::ClientAwaitable<Response> send(std::string_view url,
                                           Request req,
                                           std::chrono::milliseconds timeout = {});

    bh_net::ClientAwaitable<Response> get(std::string_view url,
                                          std::chrono::milliseconds timeout = {});

    bh_net::ClientAwaitable<Response> post(std::string_view url,
                                           std::string_view body,
                                           std::string_view contentType = "application/json",
                                           std::chrono::milliseconds timeout = {});

    void close();

private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};

}  // namespace bh_http
