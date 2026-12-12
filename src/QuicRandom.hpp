#pragma once
#include "QuicResources.hpp"
#include <openssl/rand.h>
#include <ngtcp2/ngtcp2.h>
#include <nghttp3/nghttp3.h>

namespace bh_http::detail {

inline bool randomBytes(uint8_t* dest, size_t len) noexcept {
    return RAND_bytes_ex(nullptr, dest, len, 0) == 1;
}

struct QuicRandom {
    QuicResources& resources;
    decltype(&randomBytes) generate = randomBytes;
    bool failed = false;

    bool fill(uint8_t* dest, size_t len) noexcept {
        if (!failed && generate(dest, len)) return true;
        if (!failed) ++resources.randomFailures;
        failed = true;
        // The C callbacks cannot report failure. Initialize the output and
        // discard the entire operation before using a result or sending it.
        if (len) std::memset(dest, 0, len);
        return false;
    }

    bool connectionId(ngtcp2_cid& cid, size_t len, ngtcp2_stateless_reset_token* token) noexcept {
        if (len > sizeof(cid.data) || !fill(cid.data, len) ||
            (token && !fill(token->data, sizeof(token->data)))) return false;
        cid.datalen = len;
        return true;
    }

    static void transport(uint8_t* dest, size_t len, const ngtcp2_rand_ctx* ctx) noexcept {
        static_cast<QuicRandom*>(ctx->native_handle)->fill(dest, len);
    }

    // nghttp3 seeds its stream map synchronously during construction. Its
    // callback has no user_data, so bind it only for the constructor call.
    inline static thread_local QuicRandom* current = nullptr;
    int createHttp(nghttp3_conn** http, nghttp3_callbacks& cb, nghttp3_settings& opts,
                   nghttp3_mem* mem, void* session) noexcept {
        auto* previous = current;
        current = this;
        cb.rand = [](uint8_t* dest, size_t len) { current->fill(dest, len); };
        const int rc = nghttp3_conn_server_new(http, &cb, &opts, mem, session);
        current = previous;
        return failed ? NGHTTP3_ERR_CALLBACK_FAILURE : rc;
    }
};
} // namespace bh_http::detail
