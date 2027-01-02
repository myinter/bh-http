#include <fstream>
#include "bh_http/HttpParser.hpp"
#include "bh_http/Router.hpp"
#include "BodyReuse.hpp"
#include "IoReusableExchange.hpp"
#include "FileRead.hpp"
#ifndef _WIN32
#include <unistd.h>
#endif
#include <thread>

#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>

using namespace bh_http;

#define check(ok)                                                                                  \
    do {                                                                                           \
        if (!(ok)) {                                                                               \
            std::cerr << "body check failed at " << __FILE__ << ":" << __LINE__ << ": " #ok       \
                      << '\n';                                                                     \
            std::abort();                                                                          \
        }                                                                                          \
    } while (false)

namespace {

std::string makePayload(std::size_t size) {
    std::string out(size, '\0');
    for (std::size_t i = 0; i < size; ++i) {
        out[i] = static_cast<char>('a' + (i % 26));
    }
    return out;
}

void verifyBody(std::string_view body, std::size_t expectedSize) {
    check(body.size() == expectedSize);
    for (std::size_t i = 0; i < expectedSize; ++i) {
        check(body[i] == static_cast<char>('a' + (i % 26)));
    }
}

Request parseContentLength(std::size_t size, bool splitBody, bool closeConnection) {
    const std::string payload = makePayload(size);
    const std::string head =
        "POST /echo HTTP/1.1\r\nHost: example.com\r\nContent-Length: " +
        std::to_string(size) + "\r\nConnection: " +
        (closeConnection ? "close" : "keep-alive") + "\r\n\r\n";

    HttpParser parser;
    ParsedRequest item;
    trantor::MsgBuffer buffer;
    buffer.append(head.data(), head.size());
    ParseStatus status = parser.parseOne(buffer, item);
    check(status == ParseStatus::NeedMore);

    if (splitBody && size > 1) {
        const std::size_t first = size / 2;
        buffer.append(payload.data(), first);
        check(parser.parseOne(buffer, item) == ParseStatus::NeedMore);
        buffer.append(payload.data() + first, size - first);
    } else if (size > 0) {
        buffer.append(payload.data(), payload.size());
    }
    if (size == 0) {
        // Empty Content-Length requests complete at the header boundary.
        status = ParseStatus::Complete;
    } else {
        status = parser.parseOne(buffer, item);
    }
    check(status == ParseStatus::Complete);
    // The zero-copy branch moves the whole MsgBuffer storage into the Request;
    // the connection-side buffer must be empty and reusable afterwards.
    check(buffer.readableBytes() == 0);

    Request out = std::move(item.request);
    verifyBody(out.body(), size);
    check(out.body() == std::string_view(payload));

    // Reuse the moved-from MsgBuffer for the next request on the connection.
    const std::string next = "GET /next HTTP/1.1\r\nHost: example.com\r\n\r\n";
    buffer.append(next.data(), next.size());
    ParsedRequest nextItem;
    check(parser.parseOne(buffer, nextItem) == ParseStatus::Complete);
    check(nextItem.request.method() == Method::Get);
    check(nextItem.request.path() == "/next");

    return out;
}

void testZeroCopyBodyLifetimeAndReuse() {
    for (std::size_t size : {std::size_t{4095}, std::size_t{4096}, std::size_t{4097},
                             std::size_t{5000}, std::size_t{10000}, std::size_t{131072}}) {
        // Keep the parsed Request alive after parseOne's local MsgBuffer is gone.
        Request kept = parseContentLength(size, false, false);
        verifyBody(kept.body(), size);
        Request keptSplit = parseContentLength(size, true, true);
        verifyBody(keptSplit.body(), size);
    }
}

void testChunkedBodyUnaffected() {
    std::string wire =
        "POST /chunked HTTP/1.1\r\nHost: example.com\r\nTransfer-Encoding: chunked\r\n\r\n";
    const std::string payload = makePayload(10000);
    std::size_t offset = 0;
    while (offset < payload.size()) {
        const std::size_t chunk = std::min<std::size_t>(1024, payload.size() - offset);
        char sizeHex[32];
        const int n = std::snprintf(sizeHex, sizeof(sizeHex), "%zx\r\n", chunk);
        wire.append(sizeHex, static_cast<std::size_t>(n));
        wire.append(payload, offset, chunk);
        wire.append("\r\n");
        offset += chunk;
    }
    wire.append("0\r\n\r\n");

    HttpParser parser;
    ParsedRequest item;
    trantor::MsgBuffer buffer;
    buffer.append(wire.data(), wire.size());
    check(parser.parseOne(buffer, item) == ParseStatus::Complete);
    check(item.request.body() == std::string_view(payload));
    auto shared = item.request.shareBody();
    item.request.resetForReuse();
    check(shared.view == payload);
}

void testIncrementalChunkConsumption() {
    HttpParser parser;
    ParsedRequest item;
    trantor::MsgBuffer buffer;
    const std::string headers =
        "POST / HTTP/1.1\r\nHost: example.com\r\nTransfer-Encoding: chunked\r\n\r\n10\r\n";
    buffer.append(headers.data(), headers.size());
    buffer.append("abcd", 4);
    check(parser.parseOne(buffer, item) == ParseStatus::NeedMore);
    check(buffer.readableBytes() == 0);
    buffer.append("efghijklmnop\r", 13);
    check(parser.parseOne(buffer, item) == ParseStatus::NeedMore);
    check(buffer.readableBytes() == 1);
    buffer.append("\n0\r\n\r\n", 6);
    check(parser.parseOne(buffer, item) == ParseStatus::Complete);
    check(item.request.body() == "abcdefghijklmnop");
}

void testStreamingBodyConsumer() {
    for (bool chunked : {false, true}) {
        HttpParser parser(16);
        ParsedRequest item;
        trantor::MsgBuffer buffer;
        std::string received;
        bool blocked = true;
        parser.setBodyConsumer([&](const Request& req, std::string_view part) {
            check(req.path() == "/stream");
            if (blocked) return false;
            received.append(part);
            return true;
        });
        const std::string prefix = chunked
            ? "POST /stream HTTP/1.1\r\nHost: example.com\r\nTransfer-Encoding: chunked\r\n\r\n6\r\nabc"
            : "POST /stream HTTP/1.1\r\nHost: example.com\r\nContent-Length: 6\r\n\r\nabc";
        buffer.append(prefix.data(), prefix.size());
        check(parser.parseOne(buffer, item) == ParseStatus::BodyBlocked);
        check(buffer.readableBytes() == 3);
        blocked = false;
        check(parser.parseOne(buffer, item) == ParseStatus::NeedMore);
        check(buffer.readableBytes() == 0 && received == "abc");
        const std::string suffix = chunked ? "def\r\n0\r\n\r\n" : "def";
        buffer.append(suffix.data(), suffix.size());
        check(parser.parseOne(buffer, item) == ParseStatus::Complete);
        check(received == "abcdef" && item.request.body().empty());
    }
    HttpParser parser(4);
    ParsedRequest item;
    trantor::MsgBuffer buffer;
    parser.setBodyConsumer([](const Request&, std::string_view) { return true; });
    const std::string wire = "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\n";
    buffer.append(wire.data(), wire.size());
    check(parser.parseOne(buffer, item) == ParseStatus::PayloadTooLarge);
}

void testBinaryBodyCompatibility() {
    Request req;
    std::string bytes = makePayload(65536);
    bytes[123] = '\0';
    req.appendBody(std::string_view(bytes).substr(0, 100));
    req.appendBody(std::string_view(bytes).substr(100));
    check(req.body() == bytes);
    auto snapshot = req.shareBody();
    check(snapshot.view == bytes && snapshot.owner);
    Request copy = req;
    req.appendBody(req.body().substr(5, 37));
    check(req.body().size() == bytes.size() + 37);
    check(req.body().substr(bytes.size()) == std::string_view(bytes).substr(5, 37));
    check(snapshot.view == bytes && copy.body() == bytes);
    auto& text = copy.mutableBody();
    check(text.view() == bytes);
    text.append("extra");
    check(snapshot.view == bytes && copy.body().size() == bytes.size() + 5);
    req.resetForReuse();
    check(req.body().empty() && snapshot.view == bytes);
}

void testBorrowedBodyDetach() {
    Request req;
    std::string ownerBytes = makePayload(5000);
    req.borrowBody(ownerBytes);
    verifyBody(req.body(), ownerBytes.size());
    PooledString& materialized = req.mutableBody();
    check(materialized.view() == std::string_view(ownerBytes));
    ownerBytes.assign(ownerBytes.size(), 'X');
    verifyBody(req.body(), materialized.size()); // detached copy remains intact
}


void testPrivateEchoPrefix() {
    const auto payload = makePayload(10240);
    const auto wire = "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 10240\r\n\r\n" + payload;
    const std::string header(192, 'H');
    HttpParser parser;
    trantor::MsgBuffer input(16384 - trantor::MsgBuffer::kBufferOffset);
    for (bool reserve : {false, true}) {
        if (reserve) input.reserveEmptyPrefix(256);
        input.append(wire);
        Response echo;
        {
            detail::BodyReuse scope(input);
            ParsedRequest item;
            check(parser.parseOne(input, item) == ParseStatus::Complete);
            echo.setOwnedBody(item.request.shareBody());
            auto& owner = echo.bodyOwner();
            auto body = echo.body();
            auto alias = std::shared_ptr<const void>(owner.get(), [](auto*){});
            check(detail::BodyReuse::prepend(alias, body, header).empty());
            check(detail::BodyReuse::prepend(owner, body.substr(1), header).empty());
            check(detail::BodyReuse::prepend(owner, body, std::string(512, 'x')).empty());
            const auto joined = detail::BodyReuse::prepend(owner, body, header);
            check(joined.empty() == !reserve);
            if (reserve) {
                check(joined == header + payload);
                check(joined.data() + header.size() == body.data());
            }
            check(item.request.body() == payload);
        }
        check(detail::BodyReuse::prepend(echo.bodyOwner(), echo.body(), header).empty());
        check(echo.body() == payload);
        input = trantor::MsgBuffer(16384 - trantor::MsgBuffer::kBufferOffset);
    }
}

void testPlaintextReuse() {
    const auto payload = makePayload(10240);
    const auto wire = "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: 10240\r\n\r\n" + payload;
    trantor::MsgBuffer input(2040);
    HttpParser parser;
    const char* block = nullptr;
    for (int i = 0; i < 100; ++i) {
        input.append(wire);
        if (!i) block = input.peek();
        check(input.peek() == block);
        {
            detail::BodyReuse scope(input);
            ParsedRequest item;
            check(parser.parseOne(input, item) == ParseStatus::Complete);
            check(input.writableBytes() == 0);
            Response echo;
            echo.setOwnedBody(item.request.shareBody());
            check(echo.body() == payload);
            check(echo.body().data() == block + wire.size() - payload.size());
        }
        check(input.readableBytes() == 0 && input.writableBytes() >= wire.size());
        check(input.peek() == block);
    }

    // A response can hold the last reference after the I/O callback returns.
    Response pending;
    {
        input.append(wire);
        detail::BodyReuse scope(input);
        ParsedRequest item;
        check(parser.parseOne(input, item) == ParseStatus::Complete);
        pending.setOwnedBody(item.request.shareBody());
    }
    check(input.writableBytes() == 0);
    input.append(std::string(wire.size(), 'z'));
    check(pending.body() == payload);
    check(input.peek() != block);
    input.retrieveAll();

    // A worker releasing the last reference while the scope is still active
    // must not mutate the I/O loop's receive buffer.
    input.append(wire);
    detail::BodyReuse scope(input);
    ParsedRequest item;
    check(parser.parseOne(input, item) == ParseStatus::Complete);
    std::thread worker([req = std::move(item.request)]() mutable {
        verifyBody(req.body(), 10240);
        req.resetForReuse();
    });
    worker.join();
    check(input.writableBytes() == 0);
}

void testPipelinedZeroCopyBody() {
    const std::string payload = makePayload(5000);
    const std::string next = "GET /next HTTP/1.1\r\nHost: example.com\r\n\r\n";
    std::string wire =
        "POST /pipelined HTTP/1.1\r\nHost: example.com\r\nContent-Length: 5000\r\n\r\n";
    wire += payload;
    wire += next;

    HttpParser parser;
    trantor::MsgBuffer buffer;
    buffer.append(wire.data(), wire.size());
    detail::BodyReuse scope(buffer);
    ParsedRequest first;
    check(parser.parseOne(buffer, first) == ParseStatus::Complete);
    check(first.request.body() == std::string_view(payload));
    // The trailing next request is preserved in the (fresh) connection buffer.
    check(buffer.readableBytes() == next.size());
    ParsedRequest second;
    check(parser.parseOne(buffer, second) == ParseStatus::Complete);
    check(second.request.method() == Method::Get && second.request.path() == "/next");
    verifyBody(first.request.body(), payload.size());
    Response echo;
    echo.setOwnedBody(first.request.shareBody());
    check(echo.body().data() == first.request.body().data());
    first.request.mutableBody().clear();
    first.request.resetForReuse();
    check(echo.body() == payload);
}

void testOwnedRequestLifetime() {
    HttpParser parser;
    trantor::MsgBuffer buffer;
    const std::string head = "POST /a?q=hello%20world HTTP/1.1\r\nHost: example\r\nContent-Length: 4\r\n\r\n";
    buffer.append(head.data(), head.size());
    OwnedParsedRequest first;
    check(parser.parseOneOwned(buffer, first) == ParseStatus::NeedMore);
    buffer.append("bodyGET /next HTTP/1.1\r\nHost: example\r\n\r\n");
    check(parser.parseOneOwned(buffer, first) == ParseStatus::Complete);
    auto *address = first.request.get();
    OwnedParsedRequest second;
    check(parser.parseOneOwned(buffer, second) == ParseStatus::Complete);
    check(second.request.get() != address && second.request->path() == "/next");
    std::thread worker([slot = std::move(first.request), address]() mutable {
        check(slot.get() == address);
        check(slot->path() == "/a" && slot->queryParam("q") == "hello world");
        check(slot->header("host") == "example" && slot->body() == "body");
        slot.reset();
        auto reused = RequestPool::acquireHandle(Method::Get, "/fresh");
        check(reused.get() == address && reused->path() == "/fresh");
        check(reused->body().empty() && reused->queryCount() == 0 && reused->header("host").empty());
    });
    worker.join();
    parser.reset();
    check(second.request->path() == "/next");

    Request source(Method::Get, "/abc");
    source.params().add("name", source.path().substr(1));
    Request copied = source;
    Request moved = std::move(source);
    source.resetForReuse();
    check(copied.params().get("name") == "abc");
    check(moved.params().get("name") == "abc");
}

void testLateRequestReturn() {
    // The handle is initialized before the pool's TLS cache. Its destructor
    // therefore runs after that cache has retired on thread exit.
    std::thread worker([] {
        thread_local RequestPool::Handle late;
        late = RequestPool::acquireHandle(Method::Get, "/late");
    });
    worker.join();
    auto next = RequestPool::acquireHandle(Method::Get, "/next");
    check(next->path() == "/next");
}

void testReusableParser() {
    HttpParser parser;
    Request reusable(Method::Get, {});
    RequestPool::Handle owned;
    ParsedMeta meta;
    trantor::MsgBuffer buffer;
#ifdef BH_HTTP_REQUEST_POOL_STATS
    RequestPool::resetStatistics();
#endif
    buffer.append("GET /one?q=hello%20world HTTP/1.1\r\nHost: example\r\n\r\n"
                  "GET /two HTTP/1.1\r\nHost: next\r\n\r\n");
    check(parser.parseOneReusable(buffer, reusable, meta, owned) == ParseStatus::Complete);
    check(!meta.ownsHandle && !owned && reusable.path() == "/one");
    check(reusable.queryParam("q") == "hello world" && reusable.header("host") == "example");
    reusable.resetForReuse(Method::Get, {});
    check(parser.parseOneReusable(buffer, reusable, meta, owned) == ParseStatus::Complete);
    check(!meta.ownsHandle && reusable.path() == "/two" && reusable.queryCount() == 0);
    reusable.resetForReuse(Method::Get, {});
#ifdef BH_HTTP_REQUEST_POOL_STATS
    check(RequestPool::statistics().acquisitions == 0 && RequestPool::statistics().reusableHits == 2);
#endif
    buffer.append("POST /p?q=x HTTP/1.1\r\nHost: example\r\nContent-Length: 4\r\n\r\nbo");
    check(parser.parseOneReusable(buffer, reusable, meta, owned) == ParseStatus::NeedMore);
    reusable.resetForReuse(Method::Get, {});
    buffer.append("dyGET /last HTTP/1.1\r\nHost: next\r\n\r\n");
    check(parser.parseOneReusable(buffer, reusable, meta, owned) == ParseStatus::Complete);
    check(meta.ownsHandle && owned && owned->body() == "body" && owned->queryParam("q") == "x");
    owned->params().add("p", owned->path().substr(1));
    auto moved = RequestPool::promote(*owned);
    check(moved->params().get("p") == "p" && moved->header("host") == "example");
    owned.reset();
    check(parser.parseOneReusable(buffer, reusable, meta, owned) == ParseStatus::Complete);
    check(!meta.ownsHandle && reusable.path() == "/last" && reusable.queryCount() == 0);
    reusable.resetForReuse(Method::Get, {});
    buffer.append("GET /bad HTTP/1.1\r\nBroken\r\n");
    check(parser.parseOneReusable(buffer, reusable, meta, owned) == ParseStatus::BadRequest);
    parser.reset();
    reusable.resetForReuse(Method::Get, {});
    check(reusable.header("host").empty() && reusable.body().empty());
}

void testReusableBodyBlocked() {
    HttpParser parser;
    Request slot(Method::Get, {});
    RequestPool::Handle owned;
    ParsedMeta meta;
    bool blocked = true;
    std::string received;
    parser.setBodyConsumer([&](const Request& request, std::string_view bytes) {
        check(request.path() == "/stream");
        if (blocked) return false;
        received.append(bytes);
        return true;
    });
    trantor::MsgBuffer buffer;
    buffer.append("POST /stream HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc");
    check(parser.parseOneReusable(buffer, slot, meta, owned) == ParseStatus::BodyBlocked);
    slot.resetForReuse(Method::Get, {});
    blocked = false;
    check(parser.parseOneReusable(buffer, slot, meta, owned) == ParseStatus::Complete);
    check(meta.ownsHandle && owned && owned->path() == "/stream" && received == "abc");
}

void testExchangeReentrancy() {
    auto& slot = detail::ioExchange();
    {
        detail::ExchangeBorrow disabled(slot, false);
        check(!disabled.borrowed && !slot.inUse);
    }
    Router router;
    check(!router.hasInlineRoutes());
    router.get("/worker", [](const Request&) { return Response{}; }, Dispatch::Worker);
    check(!router.hasInlineRoutes());
    router.get("/inline", [](const Request&, Response&) {}, Dispatch::Inline);
    check(router.hasInlineRoutes());
    try {
        detail::ExchangeBorrow outer(slot);
        check(outer.borrowed);
        slot.request.setHeader("x-secret", "request");
        outer.responseUsed = true;
        slot.response.addHeader("X-Secret", "response");
        {
            detail::ExchangeBorrow nested(slot);
            check(!nested.borrowed);
            auto owned = RequestPool::acquireHandle(Method::Get, "/nested");
            check(owned->path() == "/nested");
        }
        check(slot.inUse && slot.request.header("x-secret") == "request");
        check(slot.response.extraHeaders().size() == 1);
        throw std::runtime_error("leave guard");
    } catch (const std::runtime_error&) {}
    check(!slot.inUse && slot.request.header("x-secret").empty());
    check(slot.response.extraHeaders().empty());
}

void testResponseReuse() {
    Response res(Status::Created);
    res.setContentType("application/custom");
    res.setCacheControl("private");
    res.setRawCookie("session=secret");
    res.addHeader("X-Private", "secret");
    res.sendFile("/tmp/file", 42, 3);
    res.resetForReuse();
    check(res.status() == Status::Ok && res.contentType() == "application/octet-stream");
    check(res.cacheControl() == "no-store" && res.setCookieHeader().empty());
    check(res.extraHeaders().empty() && res.filePath().empty() && res.fileSize() == 0);
    check(res.body().empty() && !res.bodyOwner() && !res.sharedBody());
    const std::string large(1000, 'a');
    res.setBody(large);
    res.resetForReuse();
    res.setBody(large);
    check(res.body() == large);
    auto owner = std::make_shared<const std::string>("owned");
    res.setOwnedBody(owner, *owner);
    const auto ownerSlotBytes = res.retainedStorageBytes();
    res.resetForReuse(Status::NoContent);
    check(res.status() == Status::NoContent && res.body().empty() && owner.use_count() == 1);
    check(res.retainedStorageBytes() == ownerSlotBytes);
    res.setOwnedBody(owner, *owner);
    check(res.body() == "owned" && res.retainedStorageBytes() == ownerSlotBytes);
    res.resetForReuse();
    check(owner.use_count() == 1);
    auto shared = std::make_shared<const PooledString>("shared", BlockMemPool::global());
    res.setSharedBody(shared);
    check(res.body() == "shared" && res.retainedStorageBytes() == ownerSlotBytes);
    res.resetForReuse();
    check(shared.use_count() == 1 && !res.sharedBody());
    res.setBody(std::string(20000, 'z'));
    res.resetForReuse();
    check(res.body().empty());

    Router router;
    router.use([](Request&, Next next) {
        // The legacy middleware chain must also invoke write handlers.
        Request dummy;
        auto result = next(dummy);
        result.addHeader("X-Middleware", "yes");
        return result;
    });
    router.get("/inline", InlineHandler{[](const Request&, Response& out) { out.setBody("inline"); }});
    Request request(Method::Get, "/inline");
    auto response = router.dispatchLocal(request);
    check(response.body() == "inline" && response.extraHeaders().size() == 1);
}

#ifdef BH_HTTP_REQUEST_POOL_STATS
void testRequestPoolStatistics() {
    RequestPool::trimStatisticsCaches();
    RequestPool::resetStatistics();
    std::vector<RequestPool::Handle> slots;
    for (int i = 0; i < 320; ++i) slots.push_back(RequestPool::acquireHandle(Method::Get, "/"));
    std::thread worker([slot = std::move(slots.back())]() mutable { slot.reset(); });
    slots.pop_back();
    worker.join();
    slots.clear();
    const auto stats = RequestPool::statistics();
    check(stats.created == 320 && stats.crossThreadReturns == 1);
    check(stats.globalEmpty >= 320 && stats.overflowDestroyed > 0);
    RequestPool::trimStatisticsCaches();
}
#endif

#ifndef _WIN32
void testFileChunkReads() {
    char name[] = "/tmp/bh-file-read-XXXXXX";
    const int fd = mkstemp(name);
    check(fd >= 0);
    const std::string input = makePayload(10000);
    check(::write(fd, input.data(), input.size()) == static_cast<ssize_t>(input.size()));
    check(::fsync(fd) == 0);
    check(::close(fd) == 0);
    PooledString path(std::string_view(name), BlockMemPool::global());
    PooledBuffer output(BlockMemPool::global());
    for (bool noCache : {false, true}) {
#ifndef __APPLE__
        if (noCache) continue;
#endif
        detail::ResponseFile file;
        check(file.read(path.view(), 123, 4567, noCache, output, 4567));
        check(output.view() == std::string_view(input).substr(123, 4567));
        check(!file.read(path.view(), 9990, 100, noCache, output, 100));
        check(output.empty());
    }
    check(detail::ResponseFile::handles() == 0);
    {
        std::ofstream(name, std::ios::binary) << "AAAA";
        detail::ResponseFile original;
        check(original.read(path.view(), 0, 2, false, output, 4));
        std::string result(output.view());
        char replacement[] = "/tmp/bh-new-XXXXXX";
        auto tmp = mkstemp(replacement);
        check(tmp >= 0 && ::write(tmp, "BBBB", 4) == 4 && ::close(tmp) == 0);
        check(::rename(replacement, name) == 0);
        check(original.read(path.view(), 2, 2, false, output, 2));
        check(result + std::string(output.view()) == "AAAA");
        detail::ResponseFile next;
        check(next.read(path.view(), 0, 2, false, output, 4) && output.view() == "BB");
        check(::truncate(name, 2) == 0);
        check(!next.read(path.view(), 2, 2, false, output, 2) && output.empty());
    }
    check(::unlink(name) == 0);
    check(!detail::ResponseFile{}.read(path.view(), 0, 1, false, output, 1));
    check(detail::ResponseFile::handles() == 0);
    check(output.empty());
}
#endif

void testSharedBodyFallback() {
    auto req = parseContentLength(8192, true, false);
    req.borrowBody(req.body().substr(20));
    auto part = req.shareBody();
    check(part.view.data() == req.body().data());
    std::string local("external");
    req.borrowBody(local);
    auto saved = req.shareBody();
    check(saved.view.data() != local.data());
    local.clear();
    req.resetForReuse();
    check(saved.view == "external" && part.view == makePayload(8192).substr(20));
    req.mutableBody() = "short";
    auto shortBody = req.shareBody();
    req.mutableBody().clear();
    check(shortBody.view == "short");
}

}  // namespace

int main() {
    testZeroCopyBodyLifetimeAndReuse();
    testChunkedBodyUnaffected();
    testIncrementalChunkConsumption();
    testStreamingBodyConsumer();
    testBinaryBodyCompatibility();
    testPrivateEchoPrefix();
    testPlaintextReuse();
    testPipelinedZeroCopyBody();
    testOwnedRequestLifetime();
    testReusableParser();
    testResponseReuse();
    testExchangeReentrancy();
    testReusableBodyBlocked();
    testLateRequestReturn();
#ifdef BH_HTTP_REQUEST_POOL_STATS
    testRequestPoolStatistics();
#endif
    testBorrowedBodyDetach();
    testSharedBodyFallback();
#ifndef _WIN32
    testFileChunkReads();
#endif
    std::cout << "http body parser tests passed\n";
    return 0;
}
