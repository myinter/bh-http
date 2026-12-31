#pragma once
#include "bh_http/HttpParser.hpp"
#include "bh_http/Server.hpp"
#include "Scratch.hpp"
#include <charconv>
#include <fstream>

namespace bh_http::detail {

inline PooledString altSvc(const ServerConfig& cfg) {
    PooledString value{BlockMemPool::global()};
    if (cfg.enableHttp3) {
        value.append("h3=\":");
        value.appendNumber(cfg.port);
        value.append("\"; ma=300");
    }
    return value;
}

// HTTP/2 and HTTP/3 share HTTP semantics with pooled containers. Codecs own the wire
// format, transport flow control, and stream lifecycle.
// HTTP/2 与 HTTP/3 共享基于池化容器的 HTTP 语义结构；编解码层各自负责帧格式、流控与流生命周期。


struct Exchange {
    PooledString method{BlockMemPool::global()};
    PooledString target{BlockMemPool::global()};
    PooledString authority{BlockMemPool::global()};
    PooledString scheme{BlockMemPool::global()};
    PooledString origin{BlockMemPool::global()};
    // Header callbacks and normalization run on the connection loop. Release
    // this staging storage before the request can be handed to a worker.
    using Headers = PooledVector<std::pair<PooledString, PooledString>>;
    Headers headers{BlockMemPool::threadLocal()};
    size_t headerBytes = 0, reserved = 0, received = 0;
    bool dispatched = false, oversized = false, overloaded = false;
    Request request;
    Response response;

    void addHeader(std::string_view key, std::string_view val) {
        if (key == ":method") method = val;
        else if (key == ":path") target = val;
        else if (key == ":authority") authority = val;
        else if (key == ":scheme") scheme = val;
        else headers.emplace_back(PooledString(key, BlockMemPool::threadLocal()),
                                  PooledString(val, BlockMemPool::threadLocal()));
    }

    void discardHeaders() noexcept {
        headers = Headers(BlockMemPool::global());
    }

    bool normalize(size_t maxBody, std::string_view ip, bool forceHeaderMap) {
        struct ReleaseHeaders {
            Exchange& exchange;
            ~ReleaseHeaders() { exchange.discardHeaders(); }
        } release{*this};
        if (scheme.view() != "https" || target.empty() || target.view().front() != '/') return false;
        request = makeRequest(method.view(), target.view());
        if (forceHeaderMap) request.forceHeaderMapMode();
        auto cookieLease = ThreadScratch<HttpParserScratch>::acquire();
        auto& cookies = cookieLease->cookieJoin;
        cookies.clear();
        for (const auto& [key, val] : headers) {
            const auto kv = key.view();
            const auto vv = val.view();
            if (kv == "host") {
                if (!authority.empty() && authority.view() != vv) return false;
                authority = vv;
            } else if (kv == "cookie") {
                if (!cookies.empty()) cookies.append("; ");
                cookies.append(vv);
            } else {
                if (kv == "origin") {
                    if (!origin.empty()) return false;
                    origin = vv;
                }
                if (kv == "content-length") {
                    size_t size = 0;
                    auto result = std::from_chars(vv.data(), vv.data() + vv.size(), size);
                    if (result.ec != std::errc{} || result.ptr != vv.data() + vv.size()) return false;
                    if (size > maxBody) oversized = true;
                }
                request.setHeader(kv, vv);
            }
        }
        if (authority.empty()) return false;
        request.setHeader("host", authority.view());
        if (!cookies.empty()) request.setHeader("cookie", cookies.view());
        request.setRemoteIp(ip);
        return true;
    }

    // Both submit APIs copy fields synchronously (no NO_COPY flags).
    template<class Add>
    void responseHeaders(std::string_view allowedOrigin, PooledVector<PooledString>& names,
                         char (&status)[32], char (&length)[32], Add add) const {
        const auto& r = response;
        names.reserve(r.extraHeaders().size());
        auto intStr = [](char (&buf)[32], auto v) -> std::string_view {
            auto res = std::to_chars(buf, buf + sizeof(buf), v);
            return {buf, static_cast<std::size_t>(res.ptr - buf)};
        };
        add(":status", intStr(status, static_cast<int>(r.status())));
        add("content-type", r.contentType());
        if (r.status() != Status::NoContent && r.status() != Status::NotModified)
            add("content-length", intStr(length, r.fileSize() ? r.fileSize() : r.body().size()));
        if (!r.cacheControl().empty()) add("cache-control", r.cacheControl());
        if (!r.setCookieHeader().empty()) add("set-cookie", r.setCookieHeader());
        if (!allowedOrigin.empty() && origin.view() == allowedOrigin) {
            add("access-control-allow-origin", allowedOrigin);
            add("access-control-allow-credentials", "true");
            add("vary", "Origin");
        }
        for (const auto& [key, val] : r.extraHeaders()) {
            auto kv = key.view();
            if (kv.find_first_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ") != std::string_view::npos) {
                names.emplace_back(kv, BlockMemPool::threadLocal());
                auto& k = names.back();
                for (std::size_t i = 0; i < k.size(); ++i) {
                    char& c = k.data()[i];
                    if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
                }
                kv = k.view();
            }
            if (kv.empty() || kv[0] == ':' || kv == "connection" || kv == "upgrade" ||
                kv == "keep-alive" || kv == "transfer-encoding" || kv == "proxy-connection" ||
                kv == "content-length" || kv == "te") continue;
            add(kv, val.view());
        }
    }


};
} // namespace bh_http::detail
