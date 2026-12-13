#pragma once
#include "bh_http/HttpParser.hpp"
#include "bh_http/Server.hpp"
#include <charconv>
#include <fstream>

namespace bh_http::detail {

inline std::string altSvc(const ServerConfig& cfg) {
    return cfg.enableHttp3 ? "h3=\":" + std::to_string(cfg.port) + "\"; ma=300" : "";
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
    PooledVector<std::pair<PooledString, PooledString>> headers{BlockMemPool::global()};
    size_t headerBytes = 0, reserved = 0, received = 0;
    bool dispatched = false, oversized = false, overloaded = false;
    Request request;
    Response response;

    void addHeader(std::string_view key, std::string_view val) {
        if (key == ":method") method = val;
        else if (key == ":path") target = val;
        else if (key == ":authority") authority = val;
        else if (key == ":scheme") scheme = val;
        else headers.emplace_back(PooledString(key, BlockMemPool::global()),
                                  PooledString(val, BlockMemPool::global()));
    }

    bool normalize(size_t maxBody, std::string_view ip, bool forceHeaderMap) {
        if (scheme.view() != "https" || target.empty() || target.view().front() != '/') return false;
        request = makeRequest(method.view(), target.view());
        if (forceHeaderMap) request.forceHeaderMapMode();
        PooledString cookies(BlockMemPool::threadLocal());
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
        headers.clear();
        return true;
    }

    auto responseHeaders(std::string_view allowedOrigin) const {
        const auto& r = response;
        PooledVector<std::pair<PooledString, PooledString>> fields(BlockMemPool::threadLocal());
        auto add = [&](std::string_view key, std::string_view value) {
            fields.emplace_back(PooledString(key, BlockMemPool::threadLocal()),
                                PooledString(value, BlockMemPool::threadLocal()));
        };
        char numBuf[32];
        auto intStr = [&](auto v) -> std::string_view {
            auto res = std::to_chars(numBuf, numBuf + sizeof(numBuf), v);
            return std::string_view(numBuf, static_cast<std::size_t>(res.ptr - numBuf));
        };
        add(":status", intStr(static_cast<int>(r.status())));
        add("content-type", r.contentType());
        if (r.status() != Status::NoContent && r.status() != Status::NotModified)
            add("content-length", intStr(r.body().size()));
        if (!r.cacheControl().empty()) add("cache-control", r.cacheControl());
        if (!r.setCookieHeader().empty()) add("set-cookie", r.setCookieHeader());
        if (!allowedOrigin.empty() && origin.view() == allowedOrigin) {
            add("access-control-allow-origin", allowedOrigin);
            add("access-control-allow-credentials", "true");
            add("vary", "Origin");
        }
        for (const auto& [key, val] : r.extraHeaders()) {
            PooledString k(key.view(), BlockMemPool::threadLocal());
            for (std::size_t i = 0; i < k.size(); ++i) {
                char& c = k.data()[i];
                if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
            }
            const auto kv = k.view();
            if (kv.empty() || kv[0] == ':' || kv == "connection" || kv == "upgrade" ||
                kv == "keep-alive" || kv == "transfer-encoding" || kv == "proxy-connection" ||
                kv == "content-length" || kv == "te") continue;
            fields.emplace_back(std::move(k), PooledString(val.view(), BlockMemPool::threadLocal()));
        }
        return fields;
    }

    void prepareResponse(Response&& value) {
        const auto bytes = value.fileSize();
        if (value.fileSize()) {
            PooledString filePath(value.filePath(), BlockMemPool::threadLocal());
            std::ifstream file(filePath.c_str(), std::ios::binary);
            PooledString content(BlockMemPool::global());
            content.resize(bytes);
            if (!file.seekg(value.fileOffset()) || !file.read(content.data(), static_cast<std::streamsize>(bytes)))
                value = Response::text(Status::InternalServerError, "Media read failed");
            else value.setPooledBody(std::move(content));
        }
        response = std::move(value);
    }
};
} // namespace bh_http::detail
