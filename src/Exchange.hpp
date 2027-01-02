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
    PooledString cookies{BlockMemPool::global()};
    bool ordinaryHeaders = false, initialized = false, invalid = false;
    unsigned pseudoHeaders = 0;
    bool hasContentLength = false;
    size_t parsedContentLength = 0;
    size_t headerBytes = 0, reserved = 0, received = 0;
    bool dispatched = false, oversized = false, overloaded = false;
    Request request;
    Response response;

    size_t retainedStorageBytes() const noexcept {
        size_t n = request.retainedStorageBytes() + response.retainedStorageBytes();
        for (const auto* s : {&method, &target, &authority, &scheme, &origin, &cookies})
            if (!s->isInline()) n += s->capacity() + 1;
        return n;
    }

    void resetForReuse() {
        auto clear = [](PooledString& value) {
            if (value.capacity() > 4096) value = PooledString(BlockMemPool::global());
            else value.clear();
        };
        clear(method); clear(target); clear(authority); clear(scheme); clear(origin); clear(cookies);
        ordinaryHeaders = initialized = invalid = false;
        pseudoHeaders = 0;
        hasContentLength = false;
        parsedContentLength = 0;
        headerBytes = reserved = received = 0;
        dispatched = oversized = overloaded = false;
        request.resetForReuse(Method::Get, {});
        response.resetForReuse();
    }

    bool initRequest(bool forceHeaderMap) {
        if (initialized) return true;
        if (method.empty() || scheme.view() != "https" || target.empty() || target.view().front() != '/') return false;
        initializeRequest(request, method.view(), target.view());
        if (forceHeaderMap) request.forceHeaderMapMode();
        initialized = true;
        return true;
    }

    void addHeader(std::string_view key, std::string_view val, size_t maxBody, bool forceHeaderMap = false) {
        if (invalid) return;
        if (key.starts_with(':')) {
            if (ordinaryHeaders) { invalid = true; return; }
            unsigned bit = key == ":method" ? 1 : key == ":path" ? 2 :
                           key == ":authority" ? 4 : key == ":scheme" ? 8 : 0;
            if (!bit || (pseudoHeaders & bit) || val.empty()) { invalid = true; return; }
            pseudoHeaders |= bit;
            if (bit == 1) method = val;
            else if (bit == 2) target = val;
            else if (bit == 4) authority = val;
            else scheme = val;
            return;
        }
        ordinaryHeaders = true;
        if (!initRequest(forceHeaderMap)) { invalid = true; return; }
        if (key == "host") {
            if (!authority.empty() && authority.view() != val) { invalid = true; return; }
            authority = val;
        } else if (key == "cookie") {
            if (!cookies.empty()) cookies.append("; ");
            cookies.append(val);
        } else {
            if (key == "origin") {
                if (!origin.empty()) { invalid = true; return; }
                origin = val;
            }
            if (key == "content-length") {
                size_t size = 0;
                auto result = std::from_chars(val.data(), val.data() + val.size(), size);
                if (result.ec != std::errc{} || result.ptr != val.data() + val.size() ||
                    (hasContentLength && parsedContentLength != size)) {
                    invalid = true;
                    return;
                }
                hasContentLength = true;
                parsedContentLength = size;
                if (size > maxBody) oversized = true;
            }
            request.setHeader(key, val);
        }
    }

    bool normalize(size_t, std::string_view ip, bool forceHeaderMap) {
        if (invalid || !initRequest(forceHeaderMap) || authority.empty()) return false;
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
