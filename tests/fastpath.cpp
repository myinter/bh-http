#include <vector>
#include "Exchange.hpp"
#include "bh_http/HttpParser.hpp"
#include "bh_http/WebSocket.hpp"
#include "SimdScan.hpp"
#include <cstdlib>
#include <iostream>
#include <string>

using namespace bh_http;
#define check(ok)                                                                                  \
    do {                                                                                           \
        if (!(ok)) {                                                                               \
            std::cerr << "fastpath check failed at " << __FILE__ << ":" << __LINE__ << ": " #ok   \
                      << '\n';                                                                     \
            std::abort();                                                                          \
        }                                                                                          \
    } while (false)

int main() {
    const unsigned char mask[] = {0, 255, 3, 91};
    for (size_t n = 0; n <= 260; ++n) {
        std::string data(n, 'a'), got(n, ' '), expected(n, ' ');
        for (size_t i = 0; i < n; ++i) data[i] = static_cast<char>(i);
        simd::toLowerAscii(got.data(), data.data(), n);
        simd::scalar::toLowerAscii(expected.data(), data.data(), n);
        check(got == expected);
        auto bytes = reinterpret_cast<const unsigned char*>(data.data());
        simd::xorMask4(got.data(), bytes, n, mask);
        simd::scalar::xorMask4(expected.data(), bytes, n, mask);
        check(got == expected);
        data.assign(n, '\r');
        for (size_t i = 0; i <= n; ++i) {
            if (i < n) data[i] = '\n';
            check(simd::findByte(data.data(), n, '\n') == simd::scalar::findByte(data.data(), n, '\n'));
            check(simd::findCRLF(data.data(), n) == simd::scalar::findCRLF(data.data(), n));
            if (i < n) data[i] = '\r';
        }
    }
    Request r;
    r.setHeader("source", "payload");
    r.setHeader(std::string(2048, 'x'), r.header("source"));
    check(r.header(std::string(2048, 'x')) == "payload");
    r.setHeader("source", "updated");
    for (std::size_t i = 0; i + 2 < Request::kFlatHeaderMaxCount; ++i)
        r.setHeader(std::to_string(i), "v");
    check(!r.isUsingHeaderMap());
    r.setHeader("copy", r.header("source"));
    check(r.isUsingHeaderMap() && r.header("copy") == "updated");
    Request large;
    large.setHeader("x", std::string(4095, 'a'));
    check(!large.isUsingHeaderMap());
    large.setHeader("x", "b");
    check(large.isUsingHeaderMap() && large.header("x") == "b");
    for (size_t len : {1u, 255u, 4096u}) {
        auto target = "/?plain&empty=&bad=%gg&" + std::string(len, 'x') + "=v&ab%2B=a+b";
        auto parsed = makeRequest("GET", target);
        check(parsed.queryCount() == 5);
        check(parsed.queryParam("plain", "-").empty() && parsed.queryParam("empty", "-").empty());
        check(parsed.queryParam("bad") == "%gg" && parsed.queryParam("ab+") == "a b");
    }
    {
        detail::Exchange exchange;
        auto& r = exchange.response;
        r.addHeader("Connection", "close");
        for (int i = 0; i < 300; ++i) r.addHeader("X-" + std::to_string(i), std::string(256, 'v'));
        r.addHeader("Set-Cookie", "a=b");
        r.addHeader("Set-Cookie", "c=d");
        PooledVector<PooledString> names(BlockMemPool::threadLocal());
        char status[32], length[32];
        std::vector<std::pair<std::string_view, std::string_view>> fields;
        exchange.responseHeaders("", names, status, length, [&](auto k, auto v) { fields.emplace_back(k,v); });
        size_t cookies = 0, extras = 0;
        for (auto [key, val] : fields) {
            check(key != "connection");
            if (key == "set-cookie") ++cookies;
            if (key.starts_with("x-")) {
                check(key == "x-" + std::to_string(extras++) && val == std::string(256, 'v'));
            }
        }
        check(cookies == 2 && extras == 300);
    }
    Request query;
    const std::string full(Request::kFlatQueryMaxBytes - 1, 'v');
    query.setQueryParam("q", full);
    check(query.queryParam("q") == full);
    query.setQueryParam("next", "ok");
    check(query.queryParam("q") == full && query.queryParam("next") == "ok");
    {
        Request many;
        const auto initial = many.retainedStorageBytes();
        for (int i = 0; i < 1000; ++i) {
            auto key = std::to_string(i);
            many.setHeader(key, "value");
            many.setQueryParam(key, "value");
        }
        const auto populated = many.retainedStorageBytes();
        check(many.isUsingHeaderMap() && populated > initial + 32000);
        many.resetForReuse();
        check(!many.isUsingHeaderMap() && many.queryCount() == 0);
        check(many.retainedStorageBytes() < 8192);
        many.setHeader("new", "header");
        many.setQueryParam("new", "query");
        check(many.header("new") == "header" && many.queryParam("new") == "query");
    }
    {
        // Isolate bucket accounting from the flat arenas and from the other map.
        Request headers;
        const auto cold = headers.retainedStorageBytes();
        headers.forceHeaderMapMode();
        for (int i = 0; i < 512; ++i) headers.setHeader(std::to_string(i), "v");
        check(headers.retainedStorageBytes() > cold + 512 * 2 * sizeof(PooledString));
        headers.resetForReuse();
        check(headers.retainedStorageBytes() == cold);

        Request queries;
        queries.setQueryParam("q", "v");
        queries.resetForReuse();
        const auto flat = queries.retainedStorageBytes();
        for (int i = 0; i < 9; ++i) queries.setQueryParam(std::to_string(i), "v");
        queries.resetForReuse();
        // A small promoted table may be kept, and its empty buckets must be charged.
        check(queries.retainedStorageBytes() > flat + 8 * sizeof(PooledString));
        for (int i = 0; i < 512; ++i) queries.setQueryParam(std::to_string(i), "v");
        check(queries.retainedStorageBytes() > flat + 512 * 2 * sizeof(PooledString));
        queries.resetForReuse();
        check(queries.retainedStorageBytes() == flat);
        queries.setQueryParam("new", "value");
        check(queries.queryParam("new") == "value" && queries.queryCount() == 1);
    }
    {
        using bh_http::detail::Exchange;
        auto start = [](Exchange& e) {
            e.addHeader(":method", "POST", 1024);
            e.addHeader(":scheme", "https", 1024);
            e.addHeader(":path", "/?q=1", 1024);
            e.addHeader(":authority", "localhost", 1024);
        };
        for (auto key : {":method", ":scheme", ":path", ":authority"}) {
            Exchange e;
            start(e);
            e.addHeader(key, "duplicate", 1024);
            check(!e.normalize(1024, "", false));
            e.resetForReuse();
            e.addHeader(key, "", 1024);
            check(e.invalid);
        }
        Exchange e;
        start(e);
        e.addHeader("content-length", "12", 1024, true);
        check(e.request.isUsingHeaderMap() && e.request.queryParam("q") == "1");
        e.addHeader("content-length", "012", 1024, true);
        check(e.normalize(1024, "", true));
        e.addHeader("content-length", "13", 1024, true);
        check(!e.normalize(1024, "", true));
        e.resetForReuse();
        start(e);
        e.addHeader("content-length", "invalid", 1024);
        check(!e.normalize(1024, "", false));
        e.resetForReuse();
        start(e);
        e.addHeader("content-length", "1025", 1024);
        check(e.oversized && e.normalize(1024, "", false));
    }
    for (bool force : {false, true}) {
        bh_http::detail::Exchange e;
        e.method = "GET";
        e.scheme = "https";
        e.authority = "localhost";
        e.target = "/";
        e.addHeader("x-long", std::string(300, 'v'), 1024, force);
        check(e.request.header("x-long") == std::string(300, 'v'));
        e.addHeader("cookie", "a=1", 1024, force);
        e.addHeader("cookie", "b=2", 1024, force);
        check(e.normalize(1024, "127.0.0.1", force));
        check(e.request.isUsingHeaderMap() == force && e.request.header("host") == "localhost");
        check(e.request.header("x-long") == std::string(300, 'v'));
        check(e.request.header("cookie") == "a=1; b=2");
        e.resetForReuse();
        check(e.request.header("x-long").empty() && e.request.header("cookie").empty());
        check(!e.initialized && !e.invalid && !e.ordinaryHeaders);
    }
    {
        bh_http::detail::Exchange e;
        e.addHeader("x-long", std::string(300, 'v'), 1024);
        check(!e.normalize(1024, "", false));
        e.resetForReuse();
        e.addHeader(":method", "GET", 1024);
        e.addHeader(":scheme", "https", 1024);
        e.addHeader(":path", "/", 1024);
        e.addHeader(":authority", "localhost", 1024);
        e.addHeader("accept", "text/plain", 1024);
        e.addHeader(":path", "/other", 1024);
        check(!e.normalize(1024, "", false));
    }
    {
        Cookie cookie;
        cookie.name = "session";
        cookie.value = std::string(100, 'x');
        cookie.maxAge = -42;
        cookie.secure = true;
        Response response;
        response.setCookie(cookie);
        check(response.setCookieHeader() == cookie.serialize());
        check(response.setCookieHeader().ends_with("; Max-Age=-42"));
    }
    check(bh_http::detail::requestAuthority("example.org", 65535).view() == "example.org:65535");
    // Compact layout guards and lazy sub-object copy/move/reuse checks.
    // Includes the weak owner used by embedded WebSocket connections.
    static_assert(sizeof(bh_http::WebSocketConnection) <= 104, "WebSocketConnection grew");
    static_assert(sizeof(bh_http::HttpParser) <= 56, "HttpParser grew");
    static_assert(sizeof(bh_http::PathParams) <= 8, "PathParams grew");
    static_assert(sizeof(bh_http::InlineString64) <= 64, "InlineString64 grew");
    static_assert(sizeof(bh_http::Response) <= 96, "Response grew");
    static_assert(sizeof(bh_http::Request) <= 272, "Request grew");
    {
        Request a(Method::Post, "/items/42?k=v&m=2");
        a.setHeader("x-test", "1");
        a.setQueryParam("k", "v");
        a.setQueryParam("m", "2");
        a.setRemoteIp("127.0.0.1");
        a.params().add("id", "42");
        a.appendBody(std::string(200, 'b'));
        Request copy(a);
        check(copy.body().size() == 200 && copy.queryParam("k") == "v" && copy.header("x-test") == "1");
        check(copy.remoteIp() == "127.0.0.1" && copy.params().get("id") == "42");
        Request moved(std::move(copy));
        check(moved.body().size() == 200 && moved.queryParam("m") == "2" && moved.params().get("id") == "42");
        moved.resetForReuse(Method::Get, "/");
        check(moved.queryCount() == 0 && moved.body().empty() && moved.header("x-test").empty());
        check(moved.remoteIp().empty() && moved.params().empty());
        check(moved.queryParams().empty());
    }
    {
        Response a(Status::Ok);
        a.setContentType("application/json; charset=utf-8");
        check(a.contentType() == "application/json; charset=utf-8");
        a.setContentType("application/x-custom-demo");
        check(a.contentType() == "application/x-custom-demo");
        a.setCacheControl("public, max-age=60");
        a.addHeader("X-Foo", "Bar");
        a.sendFile("/tmp/demo", 123, 7);
        Response copy(a);
        check(copy.filePath() == "/tmp/demo" && copy.fileSize() == 123 && copy.fileOffset() == 7);
        check(copy.cacheControl() == "public, max-age=60" && copy.extraHeaders().size() == 1);
        check(copy.contentType() == "application/x-custom-demo");
        Response moved(std::move(copy));
        moved.setBody("hi");
        check(moved.filePath().empty() && moved.body() == "hi");
        auto emptyRes = Response::text(Status::Ok, "ok");
        check(emptyRes.contentType() == "text/plain; charset=utf-8");
        check(emptyRes.extraHeaders().empty() && emptyRes.filePath().empty());
        for (std::string_view mime : {
                 "application/protobuf", "application/x-protobuf",
                 "text/css; charset=utf-8", "text/css",
                 "application/javascript; charset=utf-8", "application/javascript",
                 "text/javascript; charset=utf-8",
                 "image/png", "image/jpeg", "image/webp", "image/gif",
                 "image/svg+xml", "image/x-icon", "application/wasm"}) {
            Response m;
            m.setContentType(mime);
            check(m.contentType() == mime);
        }
    }
}
