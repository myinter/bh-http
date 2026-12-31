#include <vector>
#include "Exchange.hpp"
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
    for (bool force : {false, true}) {
        bh_http::detail::Exchange e;
        e.method = "GET";
        e.scheme = "https";
        e.authority = "localhost";
        e.target = "/";
        e.addHeader("x-long", std::string(300, 'v'));
        e.addHeader("cookie", "a=1");
        e.addHeader("cookie", "b=2");
        check(e.normalize(1024, "127.0.0.1", force));
        check(e.request.isUsingHeaderMap() == force && e.request.header("host") == "localhost");
        check(e.request.header("x-long") == std::string(300, 'v'));
        check(e.request.header("cookie") == "a=1; b=2");
        check(e.headers.empty() && e.headers.capacity() == 0);
    }
    {
        bh_http::detail::Exchange e;
        e.addHeader("x-long", std::string(300, 'v'));
        check(!e.normalize(1024, "", false));
        check(e.headers.empty() && e.headers.capacity() == 0);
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
}
