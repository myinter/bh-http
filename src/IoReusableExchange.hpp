#pragma once

#include "bh_http/HttpTypes.hpp"

namespace bh_http::detail {

// A nested receive must not overwrite an outer handler's request or response.
struct IoReusableExchange {
    Request request{Method::Get, {}};
    Response response;
    bool inUse = false;
};

inline IoReusableExchange& ioExchange() {
    thread_local IoReusableExchange slot;
    return slot;
}

struct ExchangeBorrow {
    IoReusableExchange* slot;
    bool borrowed;
    bool responseUsed = false;
    explicit ExchangeBorrow(IoReusableExchange& s, bool enabled = true) noexcept
        : slot(&s), borrowed(enabled && !s.inUse) {
        if (borrowed) slot->inUse = true;
    }
    explicit ExchangeBorrow(bool enabled) noexcept
        : slot(enabled ? &ioExchange() : nullptr), borrowed(slot && !slot->inUse) {
        if (borrowed) slot->inUse = true;
    }
    ~ExchangeBorrow() {
        if (borrowed) {
            if (responseUsed) slot->response.resetForReuse();
            slot->request.resetForReuse(Method::Get, {});
            slot->inUse = false;
        }
    }
    ExchangeBorrow(const ExchangeBorrow&) = delete;
    ExchangeBorrow& operator=(const ExchangeBorrow&) = delete;
};

} // namespace bh_http::detail
