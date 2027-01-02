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
// Initialize a caller-owned request using the same target and query parsing as HTTP/1.
void initializeRequest(Request&, std::string_view method, std::string_view target);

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

// A complete result either borrows the caller's slot or transfers a handle.
struct ParsedMeta {
    bool keepAlive = true;
    bool isWebSocketUpgrade = false;
    bool ownsHandle = false;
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
        : maxBodyBytes_(maxBodyBytes),
          maxHeaderBytes_(static_cast<std::uint32_t>(
              maxHeaderBytes > UINT32_MAX ? UINT32_MAX : maxHeaderBytes)) {}
    HttpParser(const HttpParser &) = delete;
    HttpParser &operator=(const HttpParser &) = delete;
    HttpParser(HttpParser &&) = delete;
    HttpParser &operator=(HttpParser &&) = delete;
    ~HttpParser()
    {
        current_.reset();
        reset_segmented_raw_local(streamState_);
    }

    // Parses as many complete requests as are currently buffered in `buffer`.
    ParseStatus parse(trantor::MsgBuffer& buffer, std::vector<ParsedRequest>& out, std::size_t maxRequests = SIZE_MAX);

    // Parses at most one complete request into `out` without allocating a vector.
    ParseStatus parseOne(trantor::MsgBuffer& buffer, ParsedRequest& out);
    ParseStatus parseOneOwned(trantor::MsgBuffer& buffer, OwnedParsedRequest& out);
    // The caller resets reusable after each complete result or error.
    // Partial requests are promoted before returning; no borrowed pointer survives.
    ParseStatus parseOneReusable(trantor::MsgBuffer& buffer, Request& reusable,
                                 ParsedMeta& meta, RequestPool::Handle& ownedOut);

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
            if (streamState_) streamState_->consumer.reset();
            return;
        }
        auto &state = ensureStreamState();
        if (!state.consumer)
            state.consumer.reset(make_segmented_raw_local<BodyConsumer>(std::move(consumer)));
        else
            *state.consumer = std::move(consumer);
    }

private:
    struct StreamBodyState {
        std::size_t chunkRemaining = 0;
        std::size_t bodyConsumed = 0;
        std::unique_ptr<BodyConsumer, void (*)(BodyConsumer *) noexcept> consumer{
            nullptr, [](BodyConsumer *p) noexcept { destroy_segmented_raw_local(p); }};
    };
    StreamBodyState &ensureStreamState() {
        if (!streamState_) streamState_ = make_segmented_raw_local<StreamBodyState>();
        return *streamState_;
    }
    BodyConsumer *bodyConsumer() const noexcept {
        return streamState_ ? streamState_->consumer.get() : nullptr;
    }
    void resetState() noexcept;
    const char* findLine(trantor::MsgBuffer& buffer) noexcept;
    ParseStatus finish(OwnedParsedRequest& out);
    ParseStatus parseOneImpl(trantor::MsgBuffer& buffer, OwnedParsedRequest& out,
                             Request* reusable);

    enum class State : std::uint8_t {
        ExpectRequestLine,
        ExpectHeaders,
        ExpectBody,
        ExpectChunkSize,
        ExpectChunkData,
        ExpectChunkCrlf,
        ExpectTrailer
    };

    std::size_t maxBodyBytes_;
    std::size_t headerBytes_ = 0;
    std::size_t lineScan_ = 0;
    std::size_t contentLength_ = 0;
    StreamBodyState *streamState_ = nullptr;
    std::uint32_t maxHeaderBytes_;
    State state_ = State::ExpectRequestLine;
    bool hasContentLength_ : 1 = false;
    bool hasTransferEncoding_ : 1 = false;
    bool chunked_ : 1 = false;
    bool http11_ : 1 = true;
    bool connectionClose_ : 1 = false;
    bool connectionKeepAlive_ : 1 = false;
    bool upgradeWebSocket_ : 1 = false;
    bool forceHeaderMap_ : 1 = false;
    // 仅在解析中请求时持有 Request，空闲长连接不再常驻请求对象；
    // 由解析器独占，析构/完成时直接归还对象池。
    RequestPool::Handle current_;
};

}  // namespace bh_http
