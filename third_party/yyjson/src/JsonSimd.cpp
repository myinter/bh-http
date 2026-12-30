#include "JsonSimd.hpp"
#include "yyjson.h"

namespace {
bh_http::json_simd::Kernel scanner() noexcept {
    // Eager at Server::start, thread-safe on first use for clients and
    // callers of the standalone yyjson C API before any server exists.
    static const auto kernel = bh_http::json_simd::select(bh_http::simd::init());
    return kernel;
}
}

extern "C" const char *bh_yyjson_simd_backend(void) {
    (void)scanner();
    return bh_http::simd::backendName();
}

extern "C" std::size_t bh_yyjson_scan_string(unsigned char *dst, const unsigned char *src,
                                            std::size_t len, int flags) {
    return scanner()(dst, src, len, flags);
}
