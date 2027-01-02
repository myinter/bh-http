#pragma once

#include "CancellableStream.hpp"

namespace bh_http::detail {

// Only multiplexed protocol streams support connection-local recycling.
class ReusableStream : public CancellableStream {
public:
    virtual HttpStreamPtr retain() = 0;
    virtual StreamResult sendPreparedResponse() = 0;

    // Application code may keep a weak pointer after its last strong
    // reference is gone. Such streams must never be recycled.
    void markEscaped() noexcept { escaped_ = true; }
    bool escaped() const noexcept { return escaped_; }
    void resetForReuse() {
        resetCancellation();
        escaped_ = false;
    }
private:
    bool escaped_ = false; // Connection loop only.
};

} // namespace bh_http::detail
