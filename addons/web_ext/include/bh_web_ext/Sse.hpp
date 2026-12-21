#pragma once

#include "bh_http/HttpTypes.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace bh_web_ext {

// WHATWG Server-Sent Events (SSE) record builder.
// Note: formats compliant `text/event-stream` payloads for buffered SSE responses
// or future incremental core `writeChunk()/onDrain()` stream adapters.
struct SseEvent {
    std::string_view event;            // optional `event:` line
    std::string_view id;               // optional `id:` line
    std::string_view data;             // payload (multi-line auto-split into `data:` lines)
    std::optional<std::uint32_t> retryMs;  // optional `retry:` reconnect hint
};

inline void appendSseEvent(std::string& out, const SseEvent& ev) {
    if (!ev.event.empty()) {
        out.append("event: ").append(ev.event).push_back('\n');
    }
    if (!ev.id.empty()) {
        out.append("id: ").append(ev.id).push_back('\n');
    }
    if (ev.retryMs.has_value()) {
        out.append("retry: ").append(std::to_string(*ev.retryMs)).push_back('\n');
    }
    std::size_t pos = 0;
    do {
        const std::size_t nl = ev.data.find('\n', pos);
        std::string_view line =
            (nl == std::string_view::npos) ? ev.data.substr(pos) : ev.data.substr(pos, nl - pos);
        if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
        out.append("data: ").append(line).push_back('\n');
        if (nl == std::string_view::npos) break;
        pos = nl + 1;
    } while (pos <= ev.data.size());
    out.push_back('\n');
}

inline void appendSseComment(std::string& out, std::string_view comment = "ping") {
    out.append(": ").append(comment).append("\n\n");
}

inline bh_http::Response makeSseResponse(std::string_view encodedStream) {
    bh_http::Response res(bh_http::Status::Ok);
    res.setContentType("text/event-stream; charset=utf-8");
    res.setCacheControl("no-cache");
    res.addHeader("X-Accel-Buffering", "no");
    res.setBody(encodedStream);
    return res;
}

}  // namespace bh_web_ext
