#pragma once

#include "HttpTypes.hpp"

#include <trantor/utils/MsgBuffer.h>

#include <cstddef>
#include <functional>
#include <utility>
#include <vector>

namespace bh_http {

Request makeRequest(std::string_view method, std::string_view target);

struct ParsedRequest {
    Request request;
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

    // Parses as many complete requests as are currently buffered in `buffer`.
    ParseStatus parse(trantor::MsgBuffer& buffer, std::vector<ParsedRequest>& out, std::size_t maxRequests = SIZE_MAX);

    // Parses at most one complete request into `out` without allocating a vector.
    ParseStatus parseOne(trantor::MsgBuffer& buffer, ParsedRequest& out);

    void reset();
    void setForceHeaderMap(bool force) noexcept { forceHeaderMap_ = force; }

    // Optional HTTP/1 parser-level body streaming. Called on the parsing
    // thread after headers are validated; the view is valid only for this call.
    // Returning false consumes no bytes. The caller must provide backpressure
    // and retry parseOne when writable. Set only between requests. When set,
    // the completed Request has an empty body; Complete signals end of body.
    using BodyConsumer = std::function<bool(const Request&, std::string_view)>;
    void setBodyConsumer(BodyConsumer consumer) { bodyConsumer_ = std::move(consumer); }

private:
    void resetState() noexcept;
    const char* findLine(trantor::MsgBuffer& buffer) noexcept;
    ParseStatus finish(ParsedRequest& out);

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
    BodyConsumer bodyConsumer_;
    bool hasContentLength_ = false;
    bool hasTransferEncoding_ = false;
    bool chunked_ = false;
    bool http11_ = true;
    bool connectionClose_ = false;
    bool connectionKeepAlive_ = false;
    bool upgradeWebSocket_ = false;
    bool forceHeaderMap_ = false;
    Request current_;
};

}  // namespace bh_http
