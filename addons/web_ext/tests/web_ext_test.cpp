#include "bh_web_ext/Compression.hpp"
#include "bh_web_ext/Multipart.hpp"
#include "bh_web_ext/RateLimiter.hpp"
#include "bh_web_ext/SecurityMiddleware.hpp"
#include "bh_web_ext/Sse.hpp"
#include "bh_web_ext/StaticFiles.hpp"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#ifdef BH_WEB_EXT_HAS_ZLIB
#include <zlib.h>
#endif

namespace {

void check(bool ok, const char* msg) {
    if (!ok) {
        std::cerr << "FAIL: " << msg << '\n';
        std::exit(1);
    }
}

std::string_view findExtraHeader(const bh_http::Response& res, std::string_view name) {
    for (const auto& [k, v] : res.extraHeaders()) {
        if (k.view() == name) return v.view();
    }
    return {};
}

#ifdef BH_WEB_EXT_HAS_ZLIB
std::string gzipDecompress(std::string_view gz) {
    z_stream zs{};
    if (inflateInit2(&zs, 15 + 16) != Z_OK) return {};
    zs.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(gz.data()));
    zs.avail_in = static_cast<uInt>(gz.size());
    std::string out;
    char buf[4096];
    int rc = Z_OK;
    while (rc == Z_OK) {
        zs.next_out = reinterpret_cast<Bytef*>(buf);
        zs.avail_out = sizeof(buf);
        rc = inflate(&zs, 0);
        const std::size_t got = sizeof(buf) - zs.avail_out;
        out.append(buf, got);
    }
    inflateEnd(&zs);
    return rc == Z_STREAM_END ? out : std::string{};
}
#endif

void testRateLimiter() {
    bh_web_ext::RateLimitConfig cfg;
    cfg.perIpRps = 2.0;
    cfg.perIpBurst = 2.0;
    cfg.globalRps = 3.0;
    cfg.globalBurst = 3.0;
    bh_web_ext::RateLimiter limiter(cfg);

    const auto t0 = std::chrono::steady_clock::now();
    check(limiter.allow("1.2.3.4", t0).allowed, "rl first allowed");
    check(limiter.allow("1.2.3.4", t0).allowed, "rl second allowed");
    const auto d3 = limiter.allow("1.2.3.4", t0);
    check(!d3.allowed && d3.retryAfterSeconds >= 1, "rl third per-ip blocked");

    // Different IP gets 1 global token, then global blocks.
    check(limiter.allow("5.6.7.8", t0).allowed, "rl other ip allowed by global");
    check(!limiter.allow("9.9.9.9", t0).allowed, "rl global cap enforced");

    // Advance 1 second -> tokens refill.
    const auto t1 = t0 + std::chrono::seconds(1);
    check(limiter.allow("1.2.3.4", t1).allowed, "rl refilled after 1s");

    // Middleware returns 429 + Retry-After.
    bh_web_ext::RateLimitConfig mcfg;
    mcfg.perIpRps = 1.0;
    mcfg.perIpBurst = 1.0;
    bh_web_ext::RateLimiter mwLimiter(mcfg);
    bh_http::Router router;
    router.use(mwLimiter.middleware());
    router.get("/ping", [](const bh_http::Request&) {
        return bh_http::Response::text(bh_http::Status::Ok, "pong");
    });
    bh_http::Request r1(bh_http::Method::Get, "/ping");
    r1.setRemoteIp("10.0.0.1");
    check(router.dispatchLocal(r1).status() == bh_http::Status::Ok, "rl mw 1st 200");
    bh_http::Request r2(bh_http::Method::Get, "/ping");
    r2.setRemoteIp("10.0.0.1");
    const auto res2 = router.dispatchLocal(r2);
    check(res2.status() == bh_http::Status::TooManyRequests, "rl mw 2nd 429");
    check(!findExtraHeader(res2, "Retry-After").empty(), "rl mw Retry-After header");
}

void testCorsAndSecurityAndProxy() {
    bh_web_ext::CorsConfig cors;
    cors.allowedOrigins = {"https://blog.example.com", "https://*.app.example.com"};
    cors.allowCredentials = true;

    bh_web_ext::SecurityHeadersConfig sec;
    sec.hsts = "max-age=31536000";

    bh_web_ext::ProxyTrustConfig proxy;
    proxy.trustedCidrs = {"10.0.0.0/8", "127.0.0.1/32"};

    bh_http::Router router;
    router.use(bh_web_ext::makeTrustedProxyMiddleware(proxy));
    router.use(bh_web_ext::makeSecurityHeadersMiddleware(sec));
    router.use(bh_web_ext::makeCorsMiddleware(cors));
    router.get("/ip", [](const bh_http::Request& req) {
        return bh_http::Response::text(bh_http::Status::Ok, req.remoteIp());
    });
    router.options("/ip", [](const bh_http::Request&) {
        return bh_http::Response(bh_http::Status::NoContent);
    });

    // Trusted proxy + right-to-left XFF anti-spoofing.
    bh_http::Request r1(bh_http::Method::Get, "/ip");
    r1.setRemoteIp("10.1.2.3");
    r1.setHeader("x-forwarded-for", "9.9.9.9, 203.0.113.5, 10.2.3.4");
    r1.setHeader("origin", "https://sub.app.example.com");
    const auto res1 = router.dispatchLocal(r1);
    check(res1.status() == bh_http::Status::Ok, "cors/proxy 200");
    check(res1.body() == "203.0.113.5", "xff right-to-left anti-spoofing");
    check(findExtraHeader(res1, "Access-Control-Allow-Origin") == "https://sub.app.example.com",
          "cors wildcard suffix matched");
    check(findExtraHeader(res1, "Access-Control-Allow-Credentials") == "true", "cors creds");
    check(findExtraHeader(res1, "X-Content-Type-Options") == "nosniff", "security nosniff");
    check(findExtraHeader(res1, "Strict-Transport-Security") == "max-age=31536000", "security hsts");

    // Untrusted peer cannot spoof XFF.
    bh_http::Request r2(bh_http::Method::Get, "/ip");
    r2.setRemoteIp("198.51.100.7");
    r2.setHeader("x-forwarded-for", "1.1.1.1");
    r2.setHeader("origin", "https://evil.com");
    const auto res2 = router.dispatchLocal(r2);
    check(res2.body() == "198.51.100.7", "untrusted proxy ignored xff");
    check(findExtraHeader(res2, "Access-Control-Allow-Origin").empty(), "evil origin denied");

    // OPTIONS preflight.
    bh_http::Request opt(bh_http::Method::Options, "/ip");
    opt.setHeader("origin", "https://blog.example.com");
    const auto resOpt = router.dispatchLocal(opt);
    check(resOpt.status() == bh_http::Status::NoContent, "preflight 204");
    check(findExtraHeader(resOpt, "Access-Control-Allow-Origin") == "https://blog.example.com",
          "preflight origin echoed");

    // PROXY Protocol v2 IPv4 TCP header test.
    std::string pp2 = {
        '\x0D', '\x0A', '\x0D', '\x0A', '\x00', '\x0D', '\x0A', '\x51',
        '\x55', '\x49', '\x54', '\x0A',
        '\x21', '\x11', '\x00', '\x0C',  // v2 PROXY, AF_INET STREAM, 12 bytes
        static_cast<char>(203), 0, 113, 42,  // src ip
        10, 0, 0, 1,                         // dst ip
        0x30, 0x39,                          // src port 12345
        0x00, 0x50                           // dst port 80
    };
    const auto pp = bh_web_ext::parseProxyProtocolV2(pp2);
    check(pp.valid && !pp.isLocal && pp.consumedBytes == 28 &&
          pp.srcIp == "203.0.113.42" && pp.srcPort == 12345,
          "proxy protocol v2 ipv4");
    check(!bh_web_ext::parseProxyProtocolV2("GET / HTTP/1.1\r\n\r\n").valid, "pp2 non-proxy rejected");

    // CIDR checks.
    check(bh_web_ext::ipMatchesCidr("10.5.6.7", "10.0.0.0/8"), "cidr v4 match");
    check(!bh_web_ext::ipMatchesCidr("11.5.6.7", "10.0.0.0/8"), "cidr v4 mismatch");
    check(bh_web_ext::ipMatchesCidr("2001:db8::1", "2001:db8::/32"), "cidr v6 match");
}

void testCompression() {
    check(bh_web_ext::acceptsGzip("br, gzip, deflate"), "accepts gzip");
    check(!bh_web_ext::acceptsGzip("gzip;q=0, br"), "rejects gzip q=0");
    check(bh_web_ext::isCompressibleContentType("application/json; charset=utf-8"), "json compressible");
    check(!bh_web_ext::isCompressibleContentType("image/png"), "png not compressible");
    check(!bh_web_ext::isCompressibleContentType("text/event-stream"), "sse not compressible");

    if (!bh_web_ext::hasGzipSupport()) {
        check(bh_web_ext::gzipBackendName() == "none", "gzip backend name is none");
        std::cout << "[web-ext] gzip backend disabled, skipping gzip roundtrip\n";
        return;
    }
    check(bh_web_ext::gzipBackendName() != "none", "gzip backend name reported");

    bh_http::Router router;
    bh_web_ext::CompressionConfig cfg;
    cfg.minBytes = 128;
    router.use(bh_web_ext::makeCompressionMiddleware(cfg));
    const std::string big(2048, 'A');
    router.get("/big", [&](const bh_http::Request&) {
        return bh_http::Response::text(bh_http::Status::Ok, big, "application/json; charset=utf-8");
    });

    bh_http::Request req(bh_http::Method::Get, "/big");
    req.setHeader("accept-encoding", "gzip");
    const auto res = router.dispatchLocal(req);
    check(findExtraHeader(res, "Content-Encoding") == "gzip", "gzip header set");
    check(res.body().size() < big.size(), "gzip actually shrank body");
#ifdef BH_WEB_EXT_HAS_ZLIB
    check(gzipDecompress(res.body()) == big, "gzip roundtrip intact");
#endif

    // 直接调用两个公开入口并覆盖多个压缩级别，确保各后端（libdeflate / ISA-L /
    // zlib）在级别切换、thread_local 状态重建时输出都是合法 gzip 流。
    check(bh_web_ext::gzipCompress("").empty(), "empty input produces empty gzip");
    PooledString pooled;
    check(!bh_web_ext::gzipCompressInto("", pooled, 5), "empty input into PooledString fails");
    for (int level : {1, 5, 9}) {
        const auto gz = bh_web_ext::gzipCompress(big, level);
        check(!gz.empty() && gz.size() < big.size(), "direct gzipCompress shrank body");
        check(bh_web_ext::gzipCompressInto(big, pooled, level), "gzipCompressInto succeeds");
        check(!pooled.empty() && pooled.size() < big.size(), "PooledString output shrank body");
#ifdef BH_WEB_EXT_HAS_ZLIB
        check(gzipDecompress(gz) == big, "direct gzipCompress roundtrip intact");
        check(gzipDecompress(std::string_view(pooled.data(), pooled.size())) == big,
              "gzipCompressInto roundtrip intact");
#endif
    }

    // Zero-copy JSON Response (setJsonBody / Response::json) feeds compression middleware.
    {
        bh_http::Router jsonRouter;
        jsonRouter.use(bh_web_ext::makeCompressionMiddleware(cfg));
        jsonRouter.get("/json", [](const bh_http::Request&) {
            std::unique_ptr<yyjson_mut_doc, decltype(&yyjson_mut_doc_free)> doc(
                yyjson_mut_doc_new(nullptr), &yyjson_mut_doc_free);
            auto* root = yyjson_mut_obj(doc.get());
            yyjson_mut_doc_set_root(doc.get(), root);
            const std::string payload(4096, 'Q');
            yyjson_mut_obj_add_strn(doc.get(), root, "data", payload.data(), payload.size());
            return bh_http::Response::json(bh_http::Status::Ok, root);
        });
        bh_http::Request jsonReq(bh_http::Method::Get, "/json");
        jsonReq.setHeader("accept-encoding", "gzip");
        const auto jsonRes = jsonRouter.dispatchLocal(jsonReq);
        check(findExtraHeader(jsonRes, "Content-Encoding") == "gzip",
              "json response compressed");
        check(jsonRes.body().size() < 8192, "json response compressed size");
#ifdef BH_WEB_EXT_HAS_ZLIB
        const auto decompressed = gzipDecompress(jsonRes.body());
        check(decompressed.find(std::string(4096, 'Q')) != std::string::npos,
              "json response compressed roundtrip");
#endif
        // Compressed JSON keeps the generic header-reserved contiguous buffer:
        // response headers can be prepended in place for the fast send path.
        auto prefixable = jsonRes;
        const std::string respHead(120, 'h');
        const auto wire = prefixable.prefixHeader(respHead);
        check(!wire.empty() && wire.starts_with(respHead) &&
                  wire.substr(respHead.size()) == jsonRes.body(),
              "compressed JSON lost response header reservation");
    }

    // Direct header-reserving gzip entry keeps the reserve before the stream.
    {
        PooledString reserved;
        const auto reserve = bh_http::Response::kHeaderReserveBytes;
        check(bh_web_ext::gzipCompressInto(big, reserved, 5, reserve),
              "header-reserving gzipCompressInto succeeds");
        check(reserved.size() > reserve, "header-reserving gzip output has body");
#ifdef BH_WEB_EXT_HAS_ZLIB
        check(gzipDecompress(std::string_view(reserved.data() + reserve,
                                              reserved.size() - reserve)) == big,
              "header-reserving gzip roundtrip intact");
#endif
        bh_http::Response res(bh_http::Status::Ok);
        res.setPooledBodyReservingHeader(std::move(reserved));
        const auto body = res.body();
        check(body.size() > 0 && body.size() < big.size(), "reserved body view valid");
        const std::string head = "HTTP/1.1 200 OK\r\n\r\n";
        const auto prefixed = res.prefixHeader(head);
        check(!prefixed.empty() && prefixed.starts_with(head) &&
                  prefixed.substr(head.size()) == body,
              "Response::prefixHeader prepended in place");
        check(res.prefixHeader(std::string(300, 'x')).empty(),
              "oversized header falls back for reserved body");
    }

    // 多线程并发压缩：每个线程独立持有并复用 thread_local compressor，线程退出时
    // 正常释放，输出互不干扰。
    std::atomic<bool> threadOk{true};
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&]() {
            std::string payload;
            payload.reserve(4096);
            for (int i = 0; i < 4096; ++i) {
                payload.push_back(static_cast<char>('a' + (i % 26)));
            }
            PooledString local;
            for (int i = 0; i < 100; ++i) {
                const int level = (i % 3 == 0) ? 1 : (i % 3 == 1 ? 5 : 9);
                if (!bh_web_ext::gzipCompressInto(payload, local, level) || local.empty()) {
                    threadOk.store(false);
                    return;
                }
#ifdef BH_WEB_EXT_HAS_ZLIB
                if (gzipDecompress(std::string_view(local.data(), local.size())) != payload) {
                    threadOk.store(false);
                    return;
                }
#endif
            }
        });
    }
    for (auto& th : threads) th.join();
    check(threadOk.load(), "concurrent thread_local gzip roundtrip intact");
}

void testStaticFiles() {
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() / "bh_web_ext_static_test";
    std::error_code ec;
    fs::remove_all(dir, ec);
    fs::create_directories(dir, ec);

    {
        std::ofstream f(dir / "hello.txt", std::ios::binary);
        f << "0123456789abcdef";
    }
    {
        std::ofstream f(dir / "app.js", std::ios::binary);
        f << "console.log('hi');";
    }
    {
        std::ofstream f(dir / "app.js.gz", std::ios::binary);
        f << "fakegz";
    }
    {
        std::ofstream f(dir / ".env", std::ios::binary);
        f << "SECRET=1";
    }

    bh_web_ext::StaticFilesConfig cfg;
    cfg.rootDir = dir.string();
    cfg.urlPrefix = "/static";
    auto handler = bh_web_ext::makeStaticFilesHandler(cfg);

    // Normal GET + ETag + 304.
    bh_http::Request r1(bh_http::Method::Get, "/static/hello.txt");
    const auto res1 = handler(r1);
    check(res1.status() == bh_http::Status::Ok && res1.fileSize() == 16, "static ok");
    const auto etag = findExtraHeader(res1, "ETag");
    check(!etag.empty(), "static etag present");

    bh_http::Request r304(bh_http::Method::Get, "/static/hello.txt");
    r304.setHeader("if-none-match", etag);
    check(handler(r304).status() == bh_http::Status::NotModified, "static etag 304");

    // Byte Range 206.
    bh_http::Request rRange(bh_http::Method::Get, "/static/hello.txt");
    rRange.setHeader("range", "bytes=2-5");
    const auto resRange = handler(rRange);
    check(resRange.status() == bh_http::Status::PartialContent &&
          resRange.fileOffset() == 2 && resRange.fileSize() == 4 &&
          findExtraHeader(resRange, "Content-Range") == "bytes 2-5/16",
          "static range 206");

    // Traversal and dotfile blocked.
    bh_http::Request rTrav(bh_http::Method::Get, "/static/../etc/passwd");
    check(handler(rTrav).status() == bh_http::Status::Forbidden, "static traversal blocked");
    bh_http::Request rDot(bh_http::Method::Get, "/static/.env");
    check(handler(rDot).status() == bh_http::Status::Forbidden, "static dotfile blocked");

    // Precompressed .gz sidecar.
    bh_http::Request rGz(bh_http::Method::Get, "/static/app.js");
    rGz.setHeader("accept-encoding", "gzip");
    const auto resGz = handler(rGz);
    check(resGz.status() == bh_http::Status::Ok &&
          findExtraHeader(resGz, "Content-Encoding") == "gzip" &&
          resGz.fileSize() == 6,
          "static precompressed gz served");

    fs::remove_all(dir, ec);
}

void testMultipartAndSse() {
    const std::string ct = "multipart/form-data; boundary=\"----WebKitFormBoundaryABC\"";
    const std::string body =
        "------WebKitFormBoundaryABC\r\n"
        "Content-Disposition: form-data; name=\"title\"\r\n\r\n"
        "hello world\r\n"
        "------WebKitFormBoundaryABC\r\n"
        "Content-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\n"
        "Content-Type: text/plain\r\n\r\n"
        "file-bytes-123\r\n"
        "------WebKitFormBoundaryABC--\r\n";

    const auto parsed = bh_web_ext::parseMultipartFormData(ct, body);
    check(parsed.ok && parsed.parts.size() == 2, "multipart ok 2 parts");
    const auto* title = parsed.find("title");
    const auto* file = parsed.find("file");
    check(title && title->data == "hello world", "multipart field");
    check(file && file->filename == "a.txt" && file->contentType == "text/plain" &&
          file->data == "file-bytes-123",
          "multipart file");

    // SSE formatting.
    std::string sse;
    bh_web_ext::appendSseEvent(sse, bh_web_ext::SseEvent{
        .event = "update", .id = "42", .data = "line1\nline2", .retryMs = 3000
    });
    bh_web_ext::appendSseComment(sse, "ping");
    const auto sseRes = bh_web_ext::makeSseResponse(sse);
    check(sseRes.contentType() == "text/event-stream; charset=utf-8", "sse content-type");
    check(sseRes.body().find("event: update\nid: 42\nretry: 3000\ndata: line1\ndata: line2\n\n: ping\n\n") !=
          std::string_view::npos,
          "sse formatted");

    // Multipart missing boundary is rejected cleanly.
    const auto badMp = bh_web_ext::parseMultipartFormData("multipart/form-data", body);
    check(!badMp.ok && badMp.parts.empty(), "multipart missing boundary rejected");

    // Minimal SSE event omits optional event/id/retry lines.
    std::string minimalSse;
    bh_web_ext::appendSseEvent(minimalSse, bh_web_ext::SseEvent{.data = "only-data"});
    check(minimalSse == "data: only-data\n\n", "sse minimal format");
}

void testRateLimiterConcurrency() {
    bh_web_ext::RateLimitConfig cfg;
    cfg.perIpRps = 1.0;
    cfg.perIpBurst = 1000.0;
    cfg.globalRps = 1.0;  // non-zero enables global limiting; fixed `now` prevents refill
    cfg.globalBurst = 100.0;
    bh_web_ext::RateLimiter limiter(cfg);

    const auto now = std::chrono::steady_clock::now();
    std::atomic<int> allowed{0};
    constexpr int kThreads = 4;
    constexpr int kIters = 100;
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < kIters; ++i) {
                const std::string ip = "10.0." + std::to_string(t) + "." + std::to_string(i % 8);
                if (limiter.allow(ip, now).allowed) {
                    allowed.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    check(allowed.load() == 100, "rl concurrent globalBurst exact cap");
}

void testCompressionSkipPaths() {
    if (!bh_web_ext::hasGzipSupport()) {
        return;
    }
    bh_http::Router router;
    bh_web_ext::CompressionConfig cfg;
    cfg.minBytes = 128;
    router.use(bh_web_ext::makeCompressionMiddleware(cfg));
    router.get("/small", [](const bh_http::Request&) {
        return bh_http::Response::text(bh_http::Status::Ok, "tiny");
    });
    const std::string big(1024, 'B');
    router.get("/png", [&](const bh_http::Request&) {
        return bh_http::Response::text(bh_http::Status::Ok, big, "image/png");
    });
    router.get("/text", [&](const bh_http::Request&) {
        return bh_http::Response::text(bh_http::Status::Ok, big, "text/plain");
    });

    bh_http::Request rSmall(bh_http::Method::Get, "/small");
    rSmall.setHeader("accept-encoding", "gzip");
    check(findExtraHeader(router.dispatchLocal(rSmall), "Content-Encoding").empty(),
          "compression skips small body");

    bh_http::Request rPng(bh_http::Method::Get, "/png");
    rPng.setHeader("accept-encoding", "gzip");
    check(findExtraHeader(router.dispatchLocal(rPng), "Content-Encoding").empty(),
          "compression skips image/png");

    bh_http::Request rNoAe(bh_http::Method::Get, "/text");
    check(findExtraHeader(router.dispatchLocal(rNoAe), "Content-Encoding").empty(),
          "compression skips missing accept-encoding");
}

void testStaticFilesEdgeCases() {
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() / "bh_web_ext_static_edge_test";
    std::error_code ec;
    fs::remove_all(dir, ec);
    fs::create_directories(dir, ec);
    {
        std::ofstream f(dir / "data.txt", std::ios::binary);
        f << "0123456789abcdef";
    }

    bh_web_ext::StaticFilesConfig cfg;
    cfg.rootDir = dir.string();
    cfg.urlPrefix = "/static";
    auto handler = bh_web_ext::makeStaticFilesHandler(cfg);

    // Missing file -> 404.
    bh_http::Request rMiss(bh_http::Method::Get, "/static/missing.txt");
    check(handler(rMiss).status() == bh_http::Status::NotFound, "static missing 404");

    // Unsatisfiable Range -> 416.
    bh_http::Request rBadRange(bh_http::Method::Get, "/static/data.txt");
    rBadRange.setHeader("range", "bytes=999-1000");
    check(static_cast<int>(handler(rBadRange).status()) == 416,
          "static unsatisfiable range 416");

    // Open-ended Range -> 206.
    bh_http::Request rOpenRange(bh_http::Method::Get, "/static/data.txt");
    rOpenRange.setHeader("range", "bytes=10-");
    const auto resOpen = handler(rOpenRange);
    check(resOpen.status() == bh_http::Status::PartialContent &&
          resOpen.fileOffset() == 10 && resOpen.fileSize() == 6 &&
          findExtraHeader(resOpen, "Content-Range") == "bytes 10-15/16",
          "static open-ended range 206");

    // Wrong prefix -> 404.
    bh_http::Request rPrefix(bh_http::Method::Get, "/other/data.txt");
    check(handler(rPrefix).status() == bh_http::Status::NotFound, "static wrong prefix 404");

    // Encoded traversal -> blocked (403 or 404, never 200).
    bh_http::Request rEnc(bh_http::Method::Get, "/static/%2e%2e/etc/passwd");
    const auto st = handler(rEnc).status();
    check(st == bh_http::Status::Forbidden || st == bh_http::Status::NotFound,
          "static encoded traversal blocked");

    fs::remove_all(dir, ec);
}

}  // namespace

int main() {
    testRateLimiter();
    testCorsAndSecurityAndProxy();
    testCompression();
    testStaticFiles();
    testMultipartAndSse();
    testRateLimiterConcurrency();
    testCompressionSkipPaths();
    testStaticFilesEdgeCases();
    std::cout << "All bh-http-web-ext tests passed!\n";
    return 0;
}
