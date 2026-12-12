#pragma once
#include "bh_http/HttpParser.hpp"
#include "bh_http/Server.hpp"
#include <charconv>
#include <fstream>

namespace bh_http::detail {

inline std::string altSvc(const ServerConfig& cfg) {
    return cfg.enableHttp3 ? "h3=\":" + std::to_string(cfg.port) + "\"; ma=300" : "";
}

// HTTP/2 and HTTP/3 share HTTP semantics. Codecs own the wire format,
// transport flow control and stream lifecycle.
struct Exchange {
    std::string method, target, authority, scheme, origin;
    std::vector<std::pair<std::string, std::string>> headers;
    size_t headerBytes = 0, reserved = 0, received = 0;
    bool dispatched = false, oversized = false, overloaded = false;
    Request request;
    Response response;

    void addHeader(std::string key, std::string val) {
        if (key == ":method") method = std::move(val);
        else if (key == ":path") target = std::move(val);
        else if (key == ":authority") authority = std::move(val);
        else if (key == ":scheme") scheme = std::move(val);
        else headers.emplace_back(std::move(key), std::move(val));
    }

    bool normalize(size_t maxBody, std::string_view ip, bool forceHeaderMap) {
        if (scheme != "https" || target.empty() || target.front() != '/') return false;
        request = makeRequest(method, target);
        if (forceHeaderMap) request.forceHeaderMapMode();
        std::string cookies;
        for (const auto& [key, val] : headers) {
            if (key == "host") {
                if (!authority.empty() && authority != val) return false;
                authority = val;
            } else if (key == "cookie") {
                if (!cookies.empty()) cookies += "; ";
                cookies += val;
            } else {
                if (key == "origin") {
                    if (!origin.empty()) return false;
                    origin = val;
                }
                if (key == "content-length") {
                    size_t size = 0;
                    auto result = std::from_chars(val.data(), val.data() + val.size(), size);
                    if (result.ec != std::errc{} || result.ptr != val.data() + val.size()) return false;
                    if (size > maxBody) oversized = true;
                }
                request.setHeader(key, val);
            }
        }
        if (authority.empty()) return false;
        request.setHeader("host", authority);
        if (!cookies.empty()) request.setHeader("cookie", cookies);
        request.setRemoteIp(ip);
        headers.clear();
        return true;
    }

    auto responseHeaders(std::string_view allowedOrigin) const {
        const auto& r = response;
        std::vector<std::pair<std::string, std::string>> fields;
        auto add = [&](std::string key, std::string_view value) {
            fields.emplace_back(std::move(key), value);
        };
        add(":status", std::to_string(static_cast<int>(r.status())));
        add("content-type", r.contentType());
        if (r.status() != Status::NoContent && r.status() != Status::NotModified)
            add("content-length", std::to_string(r.body().size()));
        if (!r.cacheControl().empty()) add("cache-control", r.cacheControl());
        if (!r.setCookieHeader().empty()) add("set-cookie", r.setCookieHeader());
        if (!allowedOrigin.empty() && origin == allowedOrigin) {
            add("access-control-allow-origin", allowedOrigin);
            add("access-control-allow-credentials", "true");
            add("vary", "Origin");
        }
        for (const auto& [key, val] : r.extraHeaders()) {
            std::string k(key.view());
            for (auto& c : k) if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
            if (k.empty() || k[0] == ':' || k == "connection" || k == "upgrade" ||
                k == "keep-alive" || k == "transfer-encoding" || k == "proxy-connection" ||
                k == "content-length" || k == "te") continue;
            add(std::move(k), val.view());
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
