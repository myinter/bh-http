#pragma once

#include "HttpTypes.hpp"
#include <functional>
#include <memory>

namespace bh_http {

enum class HttpProtocol { Http1, Http2, Http3 };
enum class StreamResult { Accepted, Blocked, Closed, Unsupported };

// IDs are connection-local (a sequence number for H1, wire ID for H2/H3).
// sendResponse transfers ownership once and may run on a worker. Accepted
// means queued, not delivered. Cancellation never rolls back application work.
class IHttpStream {
public:
    virtual ~IHttpStream() = default;
    virtual HttpProtocol protocol() const noexcept = 0;
    virtual std::uint64_t streamId() const noexcept = 0;
    virtual bool cancelled() const noexcept = 0;
    virtual StreamResult sendResponse(Response&& response) = 0;

    // Connection-loop operation. Reset affects only this stream on H2/H3.
    // H1 cannot skip a response, so reset closes its connection.
    virtual void reset() = 0;

    // Thread-safe single slot. Before cancellation, replace the pending handler
    // (empty clears it). After cancellation, invoke it on the registering thread.
    // A pending handler runs on the cancelling thread, outside the stream lock.
    virtual void onCancel(std::function<void()> callback) = 0;

    // Optional incremental output. Blocked consumes nothing. The caller
    // retains the chunk until Accepted, then the transport owns its lifetime.
    virtual std::size_t writableBytes() const noexcept = 0;
    virtual StreamResult onWritable(std::function<void()>) { return StreamResult::Unsupported; }
    virtual StreamResult startStream(Status, std::string_view) { return StreamResult::Unsupported; }
    virtual StreamResult writeChunk(std::shared_ptr<const PooledString>) {
        return StreamResult::Unsupported;
    }
    virtual StreamResult endStream() { return StreamResult::Unsupported; }
};

using HttpStreamPtr = std::shared_ptr<IHttpStream>;

}  // namespace bh_http
