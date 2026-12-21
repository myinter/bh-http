#pragma once

#include "bh_http/HttpTypes.hpp"

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace bh_web_ext {

struct MultipartPart {
    std::string_view name;
    std::string_view filename;     // non-empty for file uploads
    std::string_view contentType;  // optional part Content-Type
    std::string_view data;         // zero-copy view into request body
};

struct MultipartLimits {
    std::size_t maxParts = 64;
    std::size_t maxPartBytes = 8 * 1024 * 1024;
};

struct MultipartResult {
    bool ok = false;
    std::string error;
    std::vector<MultipartPart> parts;

    const MultipartPart* find(std::string_view fieldName) const noexcept {
        for (const auto& p : parts) {
            if (p.name == fieldName) return &p;
        }
        return nullptr;
    }
};

// Extract boundary token from a Content-Type header ("multipart/form-data; boundary=...").
std::string_view extractMultipartBoundary(std::string_view contentTypeHeader) noexcept;

// Zero-copy parser for multipart/form-data bodies (returned views reference `body`).
MultipartResult parseMultipartFormData(std::string_view contentTypeHeader,
                                       std::string_view body,
                                       MultipartLimits limits = {});

inline MultipartResult parseMultipartFormData(const bh_http::Request& req,
                                              MultipartLimits limits = {}) {
    return parseMultipartFormData(req.header("content-type"), req.body(), limits);
}

}  // namespace bh_web_ext
