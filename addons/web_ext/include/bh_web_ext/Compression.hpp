#pragma once

#include "bh_http/Router.hpp"
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>

#include <cstddef>
#include <string>
#include <string_view>

namespace bh_web_ext {

struct CompressionConfig {
    std::size_t minBytes = 1024;  // skip tiny payloads where gzip header outweighs savings
    int level = 5;                // compression level 1..9 (default 5 balances ratio & CPU)
};

// Returns true if any gzip compression backend was compiled into bh-http-web-ext.
// Backend priority at configure time: libdeflate -> ISA-L -> zlib.
bool hasGzipSupport() noexcept;

// Returns the compiled-in gzip backend name: "libdeflate", "isa-l", "zlib" or "none".
std::string_view gzipBackendName() noexcept;

// Check whether an Accept-Encoding header accepts gzip (handles q=0 rejection).
bool acceptsGzip(std::string_view acceptEncoding) noexcept;

// Return true if Content-Type is worth compressing (text, json, xml, js, svg, wasm, etc.).
bool isCompressibleContentType(std::string_view contentType) noexcept;

// Compress input bytes using RFC 1952 gzip format. Returns empty string on failure
// or when no gzip backend was compiled in.
std::string gzipCompress(std::string_view input, int level = 5);

// Compress directly into a PooledString (reusable per-thread backend state, no
// intermediate std::string copy). Returns false on failure or when no gzip
// backend was compiled in. On success `out` can be moved into Response zero-copy.
bool gzipCompressInto(std::string_view input, PooledString& out, int level = 5);

// Same as above, but leaves `headerReserveBytes` untouched bytes before the gzip
// stream so the output can be adopted by Response::setPooledBodyReservingHeader()
// and sent with response headers prepended in place.
bool gzipCompressInto(std::string_view input, PooledString& out, int level,
                      std::size_t headerReserveBytes);

// Middleware: transparently gzip-compresses eligible responses when client sends Accept-Encoding: gzip.
// Note: run on Dispatch::Worker for heavy payloads to avoid blocking I/O threads.
bh_http::Middleware makeCompressionMiddleware(CompressionConfig cfg = {});

}  // namespace bh_web_ext
