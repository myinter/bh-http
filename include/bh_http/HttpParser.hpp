#pragma once

#include "HttpTypes.hpp"

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/utils/MsgBuffer.h>

#include <cstddef>
#include <functional>
#include <memory>
#include <utility>
#include <vector>

namespace bh_http {

Request makeRequest(std::string_view method, std::string_view target);

struct ParsedRequest {
    Request request;
    bool keepAlive = true;
    bool isWebSocketUpgrade = false;
};

// The server transfers the slot without moving the Request. The by-value
// ParsedRequest API remains available to existing parser consumers.
struct OwnedParsedRequest {
    RequestPool::Handle request;
    bool keepAlive = true;
    bool isWebSocketUpgrade = false;
};

enum class ParseStatus : std::uint8_t {
    NeedMore,
    // Body consumer declined the current bytes. Retry with the same buffer
    // after the consumer is writable again.
    BodyBlocked,
    Complete,
    BadRequest,
    PayloadTooLarge
};

// Incremental HTTP/1.1 request parser supporting Keep-Alive, Pipelining, Content-Length, and Chunked.
class HttpParser {
public:
    explicit HttpParser(std::size_t maxBodyBytes = 2 * 1024 * 1024,
                        std::size_t maxHeaderBytes = 64 * 1024)
        : maxBodyBytes_(maxBodyBytes), maxHeaderBytes_(maxHeaderBytes) {}
    HttpParser(const HttpParser &) = delete;
    HttpParser &operator=(const HttpParser &) = delete;
    HttpParser(HttpParser &&) = delete;
    HttpParser &operator=(HttpParser &&) = delete;
    ~HttpParser()
    {
        current_.reset();
        reset_segmented_raw_local(bodyConsumer_);
    }

    // Parses as many complete requests as are currently buffered in `buffer`.
    ParseStatus parse(trantor::MsgBuffer& buffer, std::vector<ParsedRequest>& out, std::size_t maxRequests = SIZE_MAX);

    // Parses at most one complete request into `out` without allocating a vector.
    ParseStatus parseOne(trantor::MsgBuffer& buffer, ParsedRequest& out);
    ParseStatus parseOneOwned(trantor::MsgBuffer& buffer, OwnedParsedRequest& out);

    void reset();
    void setForceHeaderMap(bool force) noexcept { forceHeaderMap_ = force; }

    // Optional HTTP/1 parser-level body streaming. Called on the parsing
    // thread after headers are validated; the view is valid only for this call.
    // Returning false consumes no bytes. The caller must provide backpressure
    // and retry parseOne when writable. Set only between requests. When set,
    // the completed Request has an empty body; Complete signals end of body.
    using BodyConsumer = std::function<bool(const Request&, std::string_view)>;
    void setBodyConsumer(BodyConsumer consumer) {
        if (!consumer) {
            reset_segmented_raw_local(bodyConsumer_);
            return;
        }
        if (!bodyConsumer_) bodyConsumer_ = make_segmented_raw_local<BodyConsumer>(std::move(consumer));
        else *bodyConsumer_ = std::move(consumer);
    }

private:
    void resetState() noexcept;
    const char* findLine(trantor::MsgBuffer& buffer) noexcept;
    ParseStatus finish(OwnedParsedRequest& out);

    enum class State {
        ExpectRequestLine,
        ExpectHeaders,
        ExpectBody,
        ExpectChunkSize,
        ExpectChunkData,
        ExpectChunkCrlf,
        ExpectTrailer
    };

    State state_ = State::ExpectRequestLine;
    std::size_t maxBodyBytes_;
    std::size_t maxHeaderBytes_;
    std::size_t headerBytes_ = 0;
    std::size_t lineScan_ = 0;
    std::size_t contentLength_ = 0;
    std::size_t chunkRemaining_ = 0;
    std::size_t bodyConsumed_ = 0;
    // 很少使用的流式 body 回调延迟分配，普通连接不承担 32B std::function 存储。
    BodyConsumer *bodyConsumer_ = nullptr;
    bool hasContentLength_ = false;
    bool hasTransferEncoding_ = false;
    bool chunked_ = false;
    bool http11_ = true;
    bool connectionClose_ = false;
    bool connectionKeepAlive_ = false;
    bool upgradeWebSocket_ = false;
    bool forceHeaderMap_ = false;
    // 仅在解析中请求时持有 Request，空闲长连接不再常驻 824B 请求对象；
    // 由解析器独占，析构/完成时直接归还对象池。
    RequestPool::Handle current_;
};

}  // namespace bh_http
