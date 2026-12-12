#pragma once

#ifdef BH_HTTP_ENABLE_JSON
#include "bh_net/Json.hpp"
#endif

#ifndef BH_DISABLE_GLOBAL_QUEUES
#define BH_DISABLE_GLOBAL_QUEUES
#endif
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>

#ifdef BH_HTTP_ENABLE_JSON
#include <json/json.h>
#endif

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>

namespace bh_http {

enum class Method : std::uint8_t {
    Get,
    Post,
    Put,
    Delete,
    Patch,
    Head,
    Options,
    Other
};

enum class Status : std::uint16_t {
    Ok = 200,
    Created = 201,
    NoContent = 204,
    PartialContent = 206,
    NotModified = 304,
    BadRequest = 400,
    Unauthorized = 401,
    Forbidden = 403,
    NotFound = 404,
    MethodNotAllowed = 405,
    Conflict = 409,
    PayloadTooLarge = 413,
    TooEarly = 425,
    TooManyRequests = 429,
    InternalServerError = 500,
    ServiceUnavailable = 503
};

enum class Dispatch : std::uint8_t {
    Worker,  // Dispatched to the framework's bounded CoroutinePool (default for business APIs).
    Inline   // Executed directly on the I/O thread (for ultra-fast static/health/preflight routes).
};

// Stack-allocated path parameter list (zero heap allocation per request).
class PathParams {
public:
    static constexpr std::size_t kMaxParams = 8;

    void clear() noexcept { count_ = 0; }

    bool add(std::string_view name, std::string_view value) noexcept {
        if (count_ >= kMaxParams) return false;
        entries_[count_++] = {name, value};
        return true;
    }

    std::string_view get(std::string_view name) const noexcept {
        for (std::size_t i = 0; i < count_; ++i) {
            if (entries_[i].first == name) return entries_[i].second;
        }
        return {};
    }

    std::string_view at(std::size_t index) const noexcept {
        return index < count_ ? entries_[index].second : std::string_view{};
    }

    std::size_t size() const noexcept { return count_; }
    bool empty() const noexcept { return count_ == 0; }

private:
    std::array<std::pair<std::string_view, std::string_view>, kMaxParams> entries_{};
    std::size_t count_ = 0;
};

struct Cookie {
    std::string name;
    std::string value;
    std::string path = "/";
    std::string sameSite = "Strict";
    std::optional<int> maxAge;
    bool httpOnly = true;
    bool secure = false;

    std::string serialize() const {
        std::string out;
        out.reserve(name.size() + value.size() + 64);
        out.append(name).push_back('=');
        out.append(value);
        if (!path.empty()) {
            out.append("; Path=").append(path);
        }
        if (httpOnly) out.append("; HttpOnly");
        if (secure) out.append("; Secure");
        if (!sameSite.empty()) {
            out.append("; SameSite=").append(sameSite);
        }
        if (maxAge.has_value()) {
            out.append("; Max-Age=").append(std::to_string(*maxAge));
        }
        return out;
    }
};

class Request {
public:
    static constexpr std::size_t kFlatHeaderMaxCount = 32;
    static constexpr std::size_t kFlatHeaderMaxBytes = 4096;

    Request(Method method = Method::Get, std::string_view target = "/")
        : method_(method), target_(target, BlockMemPool::global()) {}

    Method method() const noexcept { return method_; }
    void setMethod(Method m) noexcept { method_ = m; }

    std::string_view target() const noexcept { return target_.view(); }
    std::string_view path() const noexcept {
        const auto view = target_.view();
        const auto q = view.find('?');
        return q == std::string_view::npos ? view : view.substr(0, q);
    }

    std::string_view body() const noexcept { return borrowedBody_.value_or(body_.view()); }
    void borrowBody(std::string_view bytes) noexcept { borrowedBody_ = bytes; }
    PooledString& mutableBody() {
        if (borrowedBody_) {
            body_ = *borrowedBody_;
            borrowedBody_.reset();
        }
        return body_;
    }

    void setHeader(std::string_view lowerName, std::string_view value) {
        if (usingHeaderMap_) {
            headers_[PooledString(lowerName, BlockMemPool::global())] =
                PooledString(value, BlockMemPool::global());
            return;
        }
        const auto arena = headerArena_.view();
        const char* base = arena.data();
        // A caller may pass header() back into setHeader(). Copy before growth or promotion.
        const auto aliases = [&](std::string_view s) {
            const std::less<const char*> before;
            return !s.empty() && !before(s.data(), base) && before(s.data(), base + arena.size());
        };
        if (!arena.empty() && (aliases(lowerName) || aliases(value))) {
            const PooledString nameCopy(lowerName, BlockMemPool::global());
            const PooledString valueCopy(value, BlockMemPool::global());
            return setHeader(nameCopy.view(), valueCopy.view());
        }
        for (std::size_t i = 0; i < flatHeaderCount_; ++i) {
            auto& s = flatHeaders_[i];
            if (s.nameLen == lowerName.size() &&
                (s.nameLen == 0 || std::memcmp(base + s.nameOff, lowerName.data(), s.nameLen) == 0)) {
                if (headerArena_.size() + value.size() > kFlatHeaderMaxBytes) {
                    promoteHeadersToMap();
                    headers_[PooledString(lowerName, BlockMemPool::global())] =
                        PooledString(value, BlockMemPool::global());
                    return;
                }
                const auto valOff = static_cast<std::uint32_t>(headerArena_.size());
                headerArena_.append(value);
                s.valOff = valOff;
                s.valLen = static_cast<std::uint32_t>(value.size());
                return;
            }
        }
        if (flatHeaderCount_ >= kFlatHeaderMaxCount ||
            headerArena_.size() + lowerName.size() + value.size() > kFlatHeaderMaxBytes) {
            promoteHeadersToMap();
            headers_[PooledString(lowerName, BlockMemPool::global())] =
                PooledString(value, BlockMemPool::global());
            return;
        }
        if (flatHeaderCount_ == 0 && headerArena_.capacity() < 512) {
            headerArena_.reserve(512);
        }
        const auto nameOff = static_cast<std::uint32_t>(headerArena_.size());
        headerArena_.append(lowerName);
        const auto valOff = static_cast<std::uint32_t>(headerArena_.size());
        headerArena_.append(value);
        flatHeaders_[flatHeaderCount_++] = HeaderSlice{
            nameOff,
            static_cast<std::uint32_t>(lowerName.size()),
            valOff,
            static_cast<std::uint32_t>(value.size()),
        };
    }

    std::string_view header(std::string_view lowerName) const {
        if (!usingHeaderMap_) {
            const char* base = headerArena_.data();
            for (std::size_t i = 0; i < flatHeaderCount_; ++i) {
                const auto& s = flatHeaders_[i];
                if (s.nameLen == lowerName.size() &&
                    (s.nameLen == 0 || std::memcmp(base + s.nameOff, lowerName.data(), s.nameLen) == 0)) {
                    return std::string_view(base + s.valOff, s.valLen);
                }
            }
            return {};
        }
        PooledString key(lowerName, BlockMemPool::threadLocal());
        const auto it = headers_.find(key);
        return it == headers_.end() ? std::string_view{} : it->second.view();
    }

    void forceHeaderMapMode() { promoteHeadersToMap(); }
    bool isUsingHeaderMap() const noexcept { return usingHeaderMap_; }

    void setQueryParam(std::string_view name, std::string_view value) {
        query_[PooledString(name, BlockMemPool::global())] =
            PooledString(value, BlockMemPool::global());
    }

    std::string_view queryParam(std::string_view name, std::string_view fallback = {}) const {
        PooledString key(name, BlockMemPool::threadLocal());
        const auto it = query_.find(key);
        return it == query_.end() ? fallback : it->second.view();
    }

    const PooledHashMap<PooledString, PooledString, std::hash<std::string_view>>&
    queryParams() const noexcept {
        return query_;
    }

    PathParams& params() noexcept { return params_; }
    const PathParams& params() const noexcept { return params_; }

    std::string_view remoteIp() const noexcept { return remoteIp_.view(); }
    void setRemoteIp(std::string_view ip) { remoteIp_ = ip; }

#ifdef BH_HTTP_ENABLE_JSON
    bh_net::json::Document parseJson() const { return bh_net::json::parse(body()); }
    bool parseJson(Json::Value& out, std::string* errorOut = nullptr) const {
        const auto raw = body();
        if (raw.empty()) {
            if (errorOut) *errorOut = "Empty JSON body";
            return false;
        }
        Json::CharReaderBuilder builder;
        builder["collectComments"] = false;
        std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
        return reader->parse(raw.data(), raw.data() + raw.size(), &out, errorOut);
    }
#endif

private:
    struct HeaderSlice {
        std::uint32_t nameOff = 0;
        std::uint32_t nameLen = 0;
        std::uint32_t valOff = 0;
        std::uint32_t valLen = 0;
    };

    void promoteHeadersToMap() {
        if (usingHeaderMap_) return;
        const char* base = headerArena_.data();
        for (std::size_t i = 0; i < flatHeaderCount_; ++i) {
            const auto& s = flatHeaders_[i];
            headers_[PooledString(std::string_view(base + s.nameOff, s.nameLen),
                                  BlockMemPool::global())] =
                PooledString(std::string_view(base + s.valOff, s.valLen),
                             BlockMemPool::global());
        }
        flatHeaderCount_ = 0;
        headerArena_.clear();
        usingHeaderMap_ = true;
    }

    Method method_;
    PooledString target_{BlockMemPool::global()};
    PooledString body_{BlockMemPool::global()};
    std::optional<std::string_view> borrowedBody_;
    PooledString remoteIp_{BlockMemPool::global()};
    PooledString headerArena_{BlockMemPool::global()};
    std::array<HeaderSlice, kFlatHeaderMaxCount> flatHeaders_{};
    std::size_t flatHeaderCount_ = 0;
    bool usingHeaderMap_ = false;
    PooledHashMap<PooledString, PooledString, std::hash<std::string_view>> headers_{
        BlockMemPool::global()};
    PooledHashMap<PooledString, PooledString, std::hash<std::string_view>> query_{
        BlockMemPool::global()};
    PathParams params_;
};

class Response {
public:
    explicit Response(Status status = Status::Ok) : status_(status) {}

    Status status() const noexcept { return status_; }
    void setStatus(Status s) noexcept { status_ = s; }

    void setContentType(std::string_view type) { contentType_ = type; }
    std::string_view contentType() const noexcept { return contentType_.view(); }

    void setCacheControl(std::string_view cacheControl) { cacheControl_ = cacheControl; }
    std::string_view cacheControl() const noexcept { return cacheControl_.view(); }

    void setCookie(const Cookie& cookie) { setCookie_ = cookie.serialize(); }
    void setRawCookie(std::string_view raw) { setCookie_ = raw; }
    std::string_view setCookieHeader() const noexcept { return setCookie_.view(); }

    void addHeader(std::string_view name, std::string_view value) {
        extraHeaders_.emplace_back(PooledString(name, BlockMemPool::global()),
                                   PooledString(value, BlockMemPool::global()));
    }
    const PooledVector<std::pair<PooledString, PooledString>>& extraHeaders() const noexcept {
        return extraHeaders_;
    }

    void setBody(std::string_view text) {
        sharedBody_.reset();
        body_ = text;
    }
    void setPooledBody(PooledString&& body) {
        sharedBody_.reset();
        body_ = std::move(body);
    }
    void setSharedBody(std::shared_ptr<const PooledString> body) {
        body_.clear();
        sharedBody_ = std::move(body);
    }
    void sendFile(std::string_view path, std::size_t size, std::size_t offset = 0) {
        filePath_ = path;
        fileOffset_ = offset;
        fileSize_ = size;
    }

    std::string_view body() const noexcept {
        return sharedBody_ ? sharedBody_->view() : body_.view();
    }
    PooledString& mutableBody() noexcept { return body_; }
    const std::shared_ptr<const PooledString>& sharedBody() const noexcept { return sharedBody_; }
    std::string_view filePath() const noexcept { return filePath_.view(); }
    std::size_t fileOffset() const noexcept { return fileOffset_; }
    std::size_t fileSize() const noexcept { return fileSize_; }

    static Response text(Status status, std::string_view text,
                         std::string_view contentType = "text/plain; charset=utf-8") {
        Response res(status);
        res.setContentType(contentType);
        res.setBody(text);
        return res;
    }

#ifdef BH_HTTP_ENABLE_JSON
    template<class Value>
    static Response json(Status status, const Value* value) {
        bh_net::json::Encoded bytes(value);
        if (!bytes) return Response::text(Status::InternalServerError, "JSON encoding failed");
        return Response::text(status, bytes.view(), "application/json; charset=utf-8");
    }
    static Response json(Status status, const Json::Value& value) {
        Json::StreamWriterBuilder builder;
        builder["indentation"] = "";
        const std::string encoded = Json::writeString(builder, value);
        Response res(status);
        res.setContentType("application/json; charset=utf-8");
        res.setBody(encoded);
        return res;
    }
#endif

private:
    Status status_;
    PooledString body_{BlockMemPool::global()};
    std::shared_ptr<const PooledString> sharedBody_;
    PooledString filePath_{BlockMemPool::global()};
    std::size_t fileOffset_ = 0;
    std::size_t fileSize_ = 0;
    PooledString contentType_{"application/octet-stream", BlockMemPool::global()};
    PooledString cacheControl_{"no-store", BlockMemPool::global()};
    PooledString setCookie_{BlockMemPool::global()};
    PooledVector<std::pair<PooledString, PooledString>> extraHeaders_{BlockMemPool::global()};
};

}  // namespace bh_http
