#pragma once

#include "bh_http/Router.hpp"

#include <cstddef>
#include <string>
#include <string_view>

namespace bh_web_ext {

struct StaticFilesConfig {
    std::string rootDir;
    std::string urlPrefix = "/static";
    std::string indexFile = "index.html";
    std::string cacheControl = "public, max-age=3600";
    bool enableEtag = true;
    bool enableRange = true;
    bool enablePrecompressedGzip = true;  // serve "<file>.gz" directly when client accepts gzip
    bool blockDotfiles = true;            // deny paths containing segments starting with '.'
};

// Infer standard MIME type from file extension (case-insensitive).
std::string_view mimeTypeForPath(std::string_view path) noexcept;

// Build a handler serving files safely from cfg.rootDir (path traversal defense,
// ETag / 304, Byte Range / 206, zero-copy sendFile, optional precompressed .gz).
bh_http::Handler makeStaticFilesHandler(StaticFilesConfig cfg);

}  // namespace bh_web_ext
