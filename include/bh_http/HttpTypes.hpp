#pragma once

#ifdef BH_HTTP_ENABLE_JSON
#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include "bh_net/Json.hpp"
#endif

#ifndef BH_DISABLE_GLOBAL_QUEUES
#define BH_DISABLE_GLOBAL_QUEUES
#endif
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/HPContainer/PooledBuffer.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>

#include <array>
#include <atomic>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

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

// Lazily pooled path parameter list: zero inline storage (8B on Request) so
// static routes carry no 264B array overhead; entries are reused with RequestPool.
class PathParams {
public:
    static constexpr std::size_t kMaxParams = 8;

    PathParams() = default;
    ~PathParams() { reset_segmented_raw(storage_); }
    PathParams(const PathParams& other) { *this = other; }
    PathParams& operator=(const PathParams& other) {
        if (this == &other) return *this;
        if (!other.storage_ || other.storage_->count == 0) {
            if (storage_) storage_->count = 0;
            return *this;
        }
        ensureStorage() = *other.storage_;
        return *this;
    }
    PathParams(PathParams&& other) noexcept
        : storage_(std::exchange(other.storage_, nullptr)) {}
    PathParams& operator=(PathParams&& other) noexcept {
        if (this == &other) return *this;
        reset_segmented_raw(storage_);
        storage_ = std::exchange(other.storage_, nullptr);
        return *this;
    }

    void clear() noexcept {
        if (storage_) storage_->count = 0;
    }
    void truncate(std::size_t n) noexcept {
        if (storage_ && n < storage_->count) storage_->count = n;
    }

    bool add(std::string_view name, std::string_view value) {
        auto& st = ensureStorage();
        if (st.count >= kMaxParams) return false;
        st.entries[st.count++] = {name, value};
        return true;
    }

    std::string_view get(std::string_view name) const noexcept {
        if (!storage_) return {};
        for (std::size_t i = 0; i < storage_->count; ++i) {
            if (storage_->entries[i].first == name) return storage_->entries[i].second;
        }
        return {};
    }

    std::string_view at(std::size_t index) const noexcept {
        return (storage_ && index < storage_->count) ? storage_->entries[index].second
                                                     : std::string_view{};
    }

    std::size_t size() const noexcept { return storage_ ? storage_->count : 0; }
    bool empty() const noexcept { return !storage_ || storage_->count == 0; }
    std::size_t retainedStorageBytes() const noexcept { return storage_ ? sizeof(Storage) : 0; }

    void rebind(std::string_view before, std::string_view after) noexcept {
        if (!storage_ || storage_->count == 0) return;
        const auto begin = reinterpret_cast<std::uintptr_t>(before.data());
        const auto rebase = [&](std::string_view value) {
            const auto address = reinterpret_cast<std::uintptr_t>(value.data());
            if (address >= begin && address - begin <= before.size() &&
                value.size() <= before.size() - (address - begin))
                return after.substr(address - begin, value.size());
            return value;
        };
        for (std::size_t i = 0; i < storage_->count; ++i) {
            storage_->entries[i].first = rebase(storage_->entries[i].first);
            storage_->entries[i].second = rebase(storage_->entries[i].second);
        }
    }

private:
    struct Storage {
        std::array<std::pair<std::string_view, std::string_view>, kMaxParams> entries{};
        std::size_t count = 0;
    };
    Storage& ensureStorage() {
        if (!storage_) storage_ = make_segmented_raw<Storage>();
        return *storage_;
    }
    Storage* storage_ = nullptr;
};

struct Cookie {
    std::string name;
    std::string value;
    std::string path = "/";
    std::string sameSite = "Strict";
    std::optional<int> maxAge;
    bool httpOnly = true;
    bool secure = false;

    template<class String>
    void serializeInto(String& out) const {
        out.clear();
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
            char number[32];
            const auto result = std::to_chars(number, number + sizeof(number), *maxAge);
            out.append("; Max-Age=").append(std::string_view(number, result.ptr - number));
        }
    }

    std::string serialize() const {
        std::string out;
        serializeInto(out);
        return out;
    }
};

class Request {
    friend class RequestPool;
    friend class HttpParser;
public:
    // Way B flat-arena thresholds: keep small/typical headers in a single contiguous
    // buffer for L1 cache locality; automatically promote to PooledHashMap if exceeded.
    // 方式 B 扁平 Arena 门槛：常规小请求将所有 Header 连续存入单块内存以吃满 L1 Cache；
    // 超出条目数或总字节数门槛时自动升级回退到 PooledHashMap。
    static constexpr std::size_t kFlatHeaderMaxCount = 16;
    static constexpr std::size_t kFlatHeaderMaxBytes = 4096;
    static constexpr std::size_t kFlatQueryMaxCount = 8;
    static constexpr std::size_t kFlatQueryMaxBytes = 1024;

    Request(Method method = Method::Get, std::string_view target = "/")
        : method_(method), target_(target, BlockMemPool::global()) {}

    ~Request() {
        reset_segmented_raw(extraBody_);
        reset_segmented_raw(queryState_);
        reset_segmented_raw(headersMap_);
        reset_segmented_raw(remoteIp_);
    }
    Request(const Request& other) : Request() { *this = other; }
    Request& operator=(const Request& other) {
        if (this == &other) return *this;
        method_ = other.method_;
        target_ = other.target_;
        body_ = other.body_;
        if (other.extraBody_) {
            ensureExtraBody() = *other.extraBody_;
        } else {
            reset_segmented_raw(extraBody_);
        }
        if (other.remoteIp_) {
            if (!remoteIp_) remoteIp_ = make_segmented_raw<PooledString>(*other.remoteIp_);
            else *remoteIp_ = *other.remoteIp_;
        } else {
            reset_segmented_raw(remoteIp_);
        }
        headerArena_ = other.headerArena_;
        flatHeaders_ = other.flatHeaders_;
        flatHeaderCount_ = other.flatHeaderCount_;
        usingHeaderMap_ = other.usingHeaderMap_;
        if (other.headersMap_) {
            ensureHeadersMap() = *other.headersMap_;
        } else {
            reset_segmented_raw(headersMap_);
        }
        if (other.queryState_) {
            ensureQueryState() = *other.queryState_;
        } else {
            reset_segmented_raw(queryState_);
        }
        params_ = other.params_;
        params_.rebind(other.target_.view(), target_.view());
        return *this;
    }
    Request(Request&& other) noexcept
        : method_(other.method_),
          flatHeaderCount_(std::exchange(other.flatHeaderCount_, 0)),
          usingHeaderMap_(std::exchange(other.usingHeaderMap_, false)),
          target_(std::move(other.target_)),
          body_(std::move(other.body_)),
          extraBody_(std::exchange(other.extraBody_, nullptr)),
          remoteIp_(std::exchange(other.remoteIp_, nullptr)),
          headerArena_(std::move(other.headerArena_)),
          flatHeaders_(other.flatHeaders_),
          headersMap_(std::exchange(other.headersMap_, nullptr)),
          queryState_(std::exchange(other.queryState_, nullptr)),
          params_(std::move(other.params_)) {
        if (target_.isInline())
            params_.rebind(std::string_view(other.target_.data(), target_.size()), target_.view());
        other.params_.clear();
    }
    Request& operator=(Request&& other) noexcept {
        if (this == &other) return *this;
        const auto oldTarget = other.target_.view();
        method_ = other.method_;
        target_ = std::move(other.target_);
        body_ = std::move(other.body_);
        reset_segmented_raw(extraBody_);
        extraBody_ = std::exchange(other.extraBody_, nullptr);
        reset_segmented_raw(remoteIp_);
        remoteIp_ = std::exchange(other.remoteIp_, nullptr);
        headerArena_ = std::move(other.headerArena_);
        flatHeaders_ = other.flatHeaders_;
        flatHeaderCount_ = std::exchange(other.flatHeaderCount_, 0);
        usingHeaderMap_ = std::exchange(other.usingHeaderMap_, false);
        reset_segmented_raw(headersMap_);
        headersMap_ = std::exchange(other.headersMap_, nullptr);
        reset_segmented_raw(queryState_);
        queryState_ = std::exchange(other.queryState_, nullptr);
        params_ = std::move(other.params_);
        params_.rebind(oldTarget, target_.view());
        other.params_.clear();
        return *this;
    }

    Method method() const noexcept { return method_; }
    void setMethod(Method m) noexcept { method_ = m; }

    std::string_view target() const noexcept { return target_.view(); }
    std::string_view path() const noexcept {
        const auto view = target_.view();
        const auto q = view.find('?');
        return q == std::string_view::npos ? view : view.substr(0, q);
    }

    std::string_view body() const noexcept {
        if (extraBody_) {
            if (extraBody_->borrowedBody) return *extraBody_->borrowedBody;
            if (extraBody_->binaryBody) return extraBody_->binaryBody->view();
        }
        return body_.view();
    }
    struct SharedBody {
        std::shared_ptr<const void> owner;
        std::string_view view;
    };
    SharedBody shareBody() const {
        if (extraBody_) {
            if (extraBody_->borrowedBody && extraBody_->borrowedBodyOwner)
                return {extraBody_->borrowedBodyOwner, *extraBody_->borrowedBody};
            if (!extraBody_->borrowedBody && extraBody_->binaryBody && !extraBody_->binaryBody->empty())
                return {extraBody_->binaryBody, extraBody_->binaryBody->view()};
        }
        if (body().empty()) return {};
        auto owned = make_segmented_shared<PooledString>(body(), BlockMemPool::global());
        return {owned, owned->view()};
    }
    void borrowBody(std::string_view bytes) {
        auto &extra = ensureExtraBody();
        if (extra.borrowedBodyOwner && extra.borrowedBody) {
            std::less<const char*> less;
            const auto prev = *extra.borrowedBody;
            if (bytes.empty() || less(bytes.data(), prev.data()) ||
                less(prev.data() + prev.size(), bytes.data() + bytes.size()))
                extra.borrowedBodyOwner.reset();
        }
        extra.borrowedBody = bytes;
    }
    void borrowBody(std::string_view bytes, std::shared_ptr<const void> owner) {
        auto &extra = ensureExtraBody();
        extra.borrowedBody = bytes;
        extra.borrowedBodyOwner = std::move(owner);
    }
    PooledString& mutableBody() {
        if (extraBody_) {
            if (extraBody_->borrowedBody) {
                body_ = *extraBody_->borrowedBody;
            } else if (extraBody_->binaryBody) {
                body_ = extraBody_->binaryBody->view();
            }
            reset_segmented_raw(extraBody_);
        }
        return body_;
    }
    void appendBody(std::string_view bytes) {
        if (bytes.empty()) return;
        const bool hasBorrowed = extraBody_ && extraBody_->borrowedBody.has_value();
        const bool hasBinary = extraBody_ && extraBody_->binaryBody && !extraBody_->binaryBody->empty();
        if (!hasBorrowed && !hasBinary &&
            body_.size() <= 128 && bytes.size() <= 128 - body_.size()) {
            if (extraBody_) extraBody_->binaryBody.reset();
            body_.append(bytes);
            return;
        }
        auto &extra = ensureExtraBody();
        if (extra.borrowedBody || !extra.binaryBody) {
            auto next = make_segmented_shared<PooledBuffer>(BlockMemPool::global());
            next->append(body());
            next->append(bytes);
            body_.clear();
            extra.borrowedBody.reset();
            extra.borrowedBodyOwner.reset();
            extra.binaryBody = std::move(next);
        } else {
            if (extra.binaryBody.use_count() != 1)
                extra.binaryBody = make_segmented_shared<PooledBuffer>(*extra.binaryBody);
            extra.binaryBody->append(bytes);
        }
    }

    void setHeader(std::string_view lowerName, std::string_view value) {
        if (usingHeaderMap_) {
            ensureHeadersMap()[PooledString(lowerName, BlockMemPool::global())] =
                PooledString(value, BlockMemPool::global());
            return;
        }
        const auto arena = headerArena_.view();
        const char* base = arena.data();
        // A caller may pass header() back into setHeader(). Copy into thread-local pool
        // before arena growth or map promotion to prevent dangling views.
        // 调用方可能把 header() 返回的视图再传回 setHeader()；扩容或升级前先拷贝到线程局部池，防止悬垂引用。
        const auto aliases = [&](std::string_view s) {
            const std::less<const char*> before;
            return !s.empty() && !before(s.data(), base) && before(s.data(), base + arena.size());
        };
        if (!arena.empty() && (aliases(lowerName) || aliases(value))) {
            const PooledString nameCopy(lowerName, BlockMemPool::threadLocal());
            const PooledString valueCopy(value, BlockMemPool::threadLocal());
            return setHeader(nameCopy.view(), valueCopy.view());
        }
        for (std::size_t i = 0; i < flatHeaderCount_; ++i) {
            auto& s = flatHeaders_[i];
            if (s.nameLen == lowerName.size() &&
                (s.nameLen == 0 || std::memcmp(base + s.nameOff, lowerName.data(), s.nameLen) == 0)) {
                if (headerArena_.size() + value.size() > kFlatHeaderMaxBytes) {
                    promoteHeadersToMap();
                    ensureHeadersMap()[PooledString(lowerName, BlockMemPool::global())] =
                        PooledString(value, BlockMemPool::global());
                    return;
                }
                const auto valOff = static_cast<std::uint16_t>(headerArena_.size());
                headerArena_.append(value);
                s.valOff = valOff;
                s.valLen = static_cast<std::uint16_t>(value.size());
                return;
            }
        }
        if (flatHeaderCount_ >= kFlatHeaderMaxCount ||
            headerArena_.size() + lowerName.size() + value.size() > kFlatHeaderMaxBytes) {
            promoteHeadersToMap();
            ensureHeadersMap()[PooledString(lowerName, BlockMemPool::global())] =
                PooledString(value, BlockMemPool::global());
            return;
        }
        if (flatHeaderCount_ == 0 && headerArena_.capacity() < 512) {
            headerArena_.reserve(512);
        }
        const auto nameOff = static_cast<std::uint16_t>(headerArena_.size());
        const auto valOff = static_cast<std::uint16_t>(nameOff + lowerName.size());
        headerArena_.appendPair(lowerName, value);
        flatHeaders_[flatHeaderCount_++] = HeaderSlice{
            nameOff,
            static_cast<std::uint16_t>(lowerName.size()),
            valOff,
            static_cast<std::uint16_t>(value.size()),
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
        if (!headersMap_) return {};
        PooledString key(lowerName, BlockMemPool::threadLocal());
        const auto it = headersMap_->find(key);
        return it == headersMap_->end() ? std::string_view{} : it->second.view();
    }

    void forceHeaderMapMode() { promoteHeadersToMap(); }
    bool isUsingHeaderMap() const noexcept { return usingHeaderMap_; }

    // Reset request state for keep-alive reuse: retain warm headerArena_ capacity (<= 4 KiB)
    // while shrinking oversized body/target buffers to prevent high-water memory bloat.
    // 重置请求状态以便保活复用：保留常规 headerArena_（≤ 4 KiB）容量，同时对超大 body/target 回缩防内存膨胀。
    void resetForReuse(Method m = Method::Get, std::string_view target = "/") {
        method_ = m;
        if (extraBody_) {
            extraBody_->borrowedBody.reset();
            extraBody_->borrowedBodyOwner.reset();
            if (extraBody_->binaryBody) {
                if (extraBody_->binaryBody.use_count() != 1 || extraBody_->binaryBody->capacity() > 8192)
                    extraBody_->binaryBody.reset();
                else
                    extraBody_->binaryBody->clear();
            }
            if (!extraBody_->binaryBody)
                reset_segmented_raw(extraBody_);
        }
        if (remoteIp_) remoteIp_->clear();
        flatHeaderCount_ = 0;
        if (!params_.empty()) params_.clear();
        if (queryState_) {
            // Retain the lazily allocated QueryState and its small arena across
            // keep-alive reuse; freeing it here forced a segmented-pool
            // allocation on every parsed request with query parameters.
            auto &q = *queryState_;
            q.usingMap = false;
            // clear() keeps the open-addressing bucket array. Bound the capacity
            // even if entries were removed before the request was reset.
            if (q.map.bucket_count() > 32) q.map = HeaderMap(BlockMemPool::global());
            else if (!q.map.empty()) q.map.clear();
            if (q.arena.capacity() > kFlatQueryMaxBytes) {
                q.arena = PooledString(BlockMemPool::global());
            } else {
                q.arena.clear();
            }
            q.count = 0;
        }

        if (headerArena_.capacity() > kFlatHeaderMaxBytes) {
            headerArena_ = PooledString(BlockMemPool::global());
        } else if (!headerArena_.empty()) {
            headerArena_.clear();
        }
        if (body_.capacity() > 8192) {
            body_ = PooledString(BlockMemPool::global());
        } else if (!body_.empty()) {
            body_.clear();
        }
        if (target_.capacity() > 512) {
            target_ = PooledString(BlockMemPool::global());
        } else if (!target_.empty()) {
            target_.clear();
        }
        if (!target.empty()) target_ = target;

        // Retain a small promoted header map across keep-alive reuse (bounded
        // bucket count): forceHeaderMapMode() rebuilds it on every request, so
        // freeing it here would re-allocate the map for every parsed request.
        if (headersMap_) {
            if (headersMap_->bucket_count() > 32) reset_segmented_raw(headersMap_);
            else if (!headersMap_->empty()) headersMap_->clear();
        }
        usingHeaderMap_ = false;
    }

    // Capacity retained after resetForReuse(), excluding allocator overhead.
    std::size_t retainedStorageBytes() const noexcept {
        auto stringBytes = [](const PooledString& s) -> std::size_t {
            return s.isInline() ? 0 : s.capacity() + 1;
        };
        auto mapBytes = [](const HeaderMap& map) -> std::size_t {
            // PooledHashMap stores each bucket as hash, state and inline value,
            // padded to the value alignment. Count empty buckets as well.
            constexpr auto alignment = alignof(HeaderMap::value_type);
            constexpr auto prefix = sizeof(std::uint32_t) + sizeof(std::uint8_t);
            constexpr auto valueOffset = (prefix + alignment - 1) / alignment * alignment;
            return map.bucket_count() * (valueOffset + sizeof(HeaderMap::value_type));
        };
        std::size_t n = stringBytes(target_) + stringBytes(body_) + stringBytes(headerArena_) +
                        params_.retainedStorageBytes();
        if (remoteIp_) n += sizeof(PooledString) + stringBytes(*remoteIp_);
        if (headersMap_) n += sizeof(HeaderMap) + mapBytes(*headersMap_);
        if (queryState_) n += sizeof(QueryState) + stringBytes(queryState_->arena) + mapBytes(queryState_->map);
        if (extraBody_) {
            n += sizeof(ExtraBody);
            if (extraBody_->binaryBody) n += sizeof(PooledBuffer) + extraBody_->binaryBody->capacity();
        }
        return n;
    }

    void setQueryParam(std::string_view name, std::string_view value) {
        auto &q = ensureQueryState();
        if (q.usingMap) {
            q.map[PooledString(name, BlockMemPool::global())] =
                PooledString(value, BlockMemPool::global());
            return;
        }
        const auto arena = q.arena.view();
        const char* base = arena.data();
        const auto aliases = [&](std::string_view s) {
            const std::less<const char*> before;
            return !s.empty() && !before(s.data(), base) && before(s.data(), base + arena.size());
        };
        if (!arena.empty() && (aliases(name) || aliases(value))) {
            const PooledString nameCopy(name, BlockMemPool::threadLocal());
            const PooledString valueCopy(value, BlockMemPool::threadLocal());
            return setQueryParam(nameCopy.view(), valueCopy.view());
        }
        for (std::size_t i = 0; i < q.count; ++i) {
            auto& s = q.flat[i];
            if (s.nameLen == name.size() &&
                (s.nameLen == 0 || std::memcmp(base + s.nameOff, name.data(), s.nameLen) == 0)) {
                if (q.arena.size() + value.size() > kFlatQueryMaxBytes) {
                    promoteQueriesToMap();
                    q.map[PooledString(name, BlockMemPool::global())] =
                        PooledString(value, BlockMemPool::global());
                    return;
                }
                const auto valOff = static_cast<std::uint16_t>(q.arena.size());
                q.arena.append(value);
                if (!q.map.empty()) q.map.clear();
                s.valOff = valOff;
                s.valLen = static_cast<std::uint16_t>(value.size());
                return;
            }
        }
        if (q.count >= kFlatQueryMaxCount ||
            q.arena.size() + name.size() + value.size() > kFlatQueryMaxBytes) {
            promoteQueriesToMap();
            q.map[PooledString(name, BlockMemPool::global())] =
                PooledString(value, BlockMemPool::global());
            return;
        }
        if (q.count == 0 && q.arena.capacity() < 128) {
            q.arena.reserve(128);
        }
        const auto nameOff = static_cast<std::uint16_t>(q.arena.size());
        const auto valOff = static_cast<std::uint16_t>(nameOff + name.size());
        q.arena.appendPair(name, value);
        q.flat[q.count++] = HeaderSlice{
            nameOff,
            static_cast<std::uint16_t>(name.size()),
            valOff,
            static_cast<std::uint16_t>(value.size()),
        };
    }

    std::string_view queryParam(std::string_view name, std::string_view fallback = {}) const {
        if (!queryState_) return fallback;
        const auto &q = *queryState_;
        if (!q.usingMap) {
            const char* base = q.arena.data();
            for (std::size_t i = 0; i < q.count; ++i) {
                const auto& s = q.flat[i];
                if (s.nameLen == name.size() &&
                    (s.nameLen == 0 || std::memcmp(base + s.nameOff, name.data(), s.nameLen) == 0)) {
                    return std::string_view(base + s.valOff, s.valLen);
                }
            }
            return fallback;
        }
        PooledString key(name, BlockMemPool::threadLocal());
        const auto it = q.map.find(key);
        return it == q.map.end() ? fallback : it->second.view();
    }

    std::size_t queryCount() const noexcept {
        if (!queryState_) return 0;
        return queryState_->usingMap ? queryState_->map.size() : queryState_->count;
    }

    template <typename Fn>
    void forEachQueryParam(Fn&& fn) const {
        if (!queryState_) return;
        const auto &q = *queryState_;
        if (!q.usingMap) {
            const char* base = q.arena.data();
            for (std::size_t i = 0; i < q.count; ++i) {
                const auto& s = q.flat[i];
                fn(std::string_view(base + s.nameOff, s.nameLen),
                   std::string_view(base + s.valOff, s.valLen));
            }
            return;
        }
        for (const auto& [k, v] : q.map) {
            fn(k.view(), v.view());
        }
    }

    const PooledHashMap<PooledString, PooledString, std::hash<std::string_view>>&
    queryParams() const {
        static const HeaderMap kEmpty{BlockMemPool::global()};
        if (!queryState_) return kEmpty;
        const auto &q = *queryState_;
        if (q.usingMap || !q.count) return q.map;
        static SmartLock materialization;
        SmartLock::Guard guard(materialization);
        if (q.map.size() != q.count) {
            q.map.clear();
            forEachQueryParam([&q](auto key, auto value) {
                q.map[PooledString(key, BlockMemPool::global())] =
                    PooledString(value, BlockMemPool::global());
            });
        }
        return q.map;
    }

    PathParams& params() noexcept { return params_; }
    const PathParams& params() const noexcept { return params_; }

    std::string_view remoteIp() const noexcept { return remoteIp_ ? remoteIp_->view() : std::string_view{}; }
    void setRemoteIp(std::string_view ip) {
        if (ip.empty()) {
            if (remoteIp_) remoteIp_->clear();
            return;
        }
        if (!remoteIp_) remoteIp_ = make_segmented_raw<PooledString>(ip, BlockMemPool::global());
        else *remoteIp_ = ip;
    }

#ifdef BH_HTTP_ENABLE_JSON
    bh_net::json::Document parseJson() const {
        // The returned document may outlive the handler or cross threads.
        return bh_net::json::parse(body(), BlockMemPool::global());
    }
#endif

private:
    // Both arenas promote to maps before any offset or length exceeds 16 bits.
    static_assert(kFlatHeaderMaxBytes <= UINT16_MAX && kFlatQueryMaxBytes <= UINT16_MAX);
    struct HeaderSlice {
        std::uint16_t nameOff = 0;
        std::uint16_t nameLen = 0;
        std::uint16_t valOff = 0;
        std::uint16_t valLen = 0;
    };

    using HeaderMap = PooledHashMap<PooledString, PooledString, std::hash<std::string_view>>;
    struct ExtraBody {
        std::shared_ptr<PooledBuffer> binaryBody;
        std::optional<std::string_view> borrowedBody;
        std::shared_ptr<const void> borrowedBodyOwner;
    };
    struct QueryState {
        PooledString arena{BlockMemPool::global()};
        std::array<HeaderSlice, kFlatQueryMaxCount> flat{};
        std::uint8_t count = 0;
        bool usingMap = false;
        mutable HeaderMap map{BlockMemPool::global()};
    };
    ExtraBody &ensureExtraBody() {
        if (!extraBody_) extraBody_ = make_segmented_raw<ExtraBody>();
        return *extraBody_;
    }
    HeaderMap &ensureHeadersMap() {
        if (!headersMap_) headersMap_ = make_segmented_raw<HeaderMap>(BlockMemPool::global());
        return *headersMap_;
    }
    QueryState &ensureQueryState() {
        if (!queryState_) queryState_ = make_segmented_raw<QueryState>();
        return *queryState_;
    }

    void promoteHeadersToMap() {
        if (usingHeaderMap_) return;
        auto &map = ensureHeadersMap();
        const char* base = headerArena_.data();
        for (std::size_t i = 0; i < flatHeaderCount_; ++i) {
            const auto& s = flatHeaders_[i];
            map[PooledString(std::string_view(base + s.nameOff, s.nameLen),
                             BlockMemPool::global())] =
                PooledString(std::string_view(base + s.valOff, s.valLen),
                             BlockMemPool::global());
        }
        flatHeaderCount_ = 0;
        headerArena_.clear();
        usingHeaderMap_ = true;
    }

    void promoteQueriesToMap() {
        auto &q = ensureQueryState();
        if (q.usingMap) return;
        const char* base = q.arena.data();
        for (std::size_t i = 0; i < q.count; ++i) {
            const auto& s = q.flat[i];
            q.map[PooledString(std::string_view(base + s.nameOff, s.nameLen),
                               BlockMemPool::global())] =
                PooledString(std::string_view(base + s.valOff, s.valLen),
                             BlockMemPool::global());
        }
        q.count = 0;
        q.arena.clear();
        q.usingMap = true;
    }

    Method method_;
    static_assert(kFlatHeaderMaxCount <= UINT8_MAX && kFlatQueryMaxCount <= UINT8_MAX);
    std::uint8_t flatHeaderCount_ = 0;
    bool usingHeaderMap_ = false;
    PooledString target_{BlockMemPool::global()};
    PooledString body_{BlockMemPool::global()};
    ExtraBody *extraBody_ = nullptr;
    PooledString *remoteIp_ = nullptr;
    PooledString headerArena_{BlockMemPool::global()};
    std::array<HeaderSlice, kFlatHeaderMaxCount> flatHeaders_{};
    HeaderMap *headersMap_ = nullptr;
    QueryState *queryState_ = nullptr;
    PathParams params_;
#ifdef BH_HTTP_REQUEST_POOL_STATS
    // Diagnostic ownership marker. Copying or moving a Request never transfers
    // the slot's marker.
    std::uint64_t poolOrigin_ = 0;
#endif
};

// Two-tier keep-alive reuse pool for bh_http::Request:
// - L1: thread-local lock-free stack (up to kTlsMax) for zero-lock Inline & I/O fast paths.
// - L2: bounded global stack (up to kGlobalMax) to balance I/O-acquire / Worker-release.
// 两级保活复用池：
// - L1：线程局部无锁栈（上限 kTlsMax），保证 Inline 与单线程 I/O 零锁借还。
// - L2：全局有界空闲栈（上限 kGlobalMax），批量补货/回刷以平衡 I/O 线程借出与 Worker 线程归还。
class RequestPool {
public:
    static constexpr std::size_t kTlsMax = 16;
    static constexpr std::size_t kBatchSize = 8;
    static constexpr std::size_t kGlobalMax = 256;

#ifdef BH_HTTP_REQUEST_POOL_STATS
    struct Statistics {
        std::uint64_t acquisitions, tlsHits, globalFetches, globalEmpty, created,
            overflowDestroyed, crossThreadReturns, contendedFetches, reusableHits, promoted;
    };
    struct Retained {
        std::size_t localSlots, globalSlots, localBytes, globalBytes;
    };
    // Reset only while no requests are using the pool.
    static void resetStatistics() noexcept {
        auto& s = stats();
        s.acquisitions = 0; s.tlsHits = 0; s.globalFetches = 0; s.globalEmpty = 0;
        s.created = 0; s.overflowDestroyed = 0; s.crossThreadReturns = 0; s.contendedFetches = 0;
        s.reusableHits = 0; s.promoted = 0;
    }
    static Statistics statistics() noexcept {
        auto& s = stats();
        return {s.acquisitions.load(), s.tlsHits.load(), s.globalFetches.load(),
                s.globalEmpty.load(), s.created.load(), s.overflowDestroyed.load(),
                s.crossThreadReturns.load(), s.contendedFetches.load(),
                s.reusableHits.load(), s.promoted.load()};
    }
    // Local values describe the calling thread. Byte counts include the
    // Request and retained string/body capacity, excluding map/allocator overhead.
    static Retained retained() {
        Retained result{};
        if (!cacheRetired_) {
            auto& local = handleCache();
            result.localSlots = local.count;
            for (std::size_t i = 0; i < local.count; ++i) result.localBytes += slotBytes(*local.items[i]);
        }
        auto& global = globalHandles();
        SmartLock::Guard lock(global.mu);
        result.globalSlots = global.count;
        for (std::size_t i = 0; i < global.count; ++i) result.globalBytes += slotBytes(*global.items[i]);
        return result;
    }
    // Benchmark setup only. Call after joining all pool users.
    static void trimStatisticsCaches() {
        if (!cacheRetired_) {
            auto& local = handleCache();
            while (local.count) destroy_segmented_raw(local.items[--local.count]);
        }
        auto& global = globalHandles();
        SmartLock::Guard lock(global.mu);
        while (global.count) destroy_segmented_raw(global.items[--global.count]);
        global.available.store(0, std::memory_order_relaxed);
    }
#endif

    // Stable, exclusive ownership for the server's HTTP/1 path. Slots come
    // from the global object pool so a Worker may return them on another thread.
    struct HandleDeleter {
        void operator()(Request* request) const noexcept { releaseHandle(request); }
    };
    using Handle = std::unique_ptr<Request, HandleDeleter>;

    static void recordReusableHit() noexcept {
#ifdef BH_HTTP_REQUEST_POOL_STATS
        stats().reusableHits.fetch_add(1, std::memory_order_relaxed);
#endif
    }
    // Transfer a borrowed request into a stable slot before it escapes.
    static Handle promote(Request& reusable) {
        auto slot = acquireHandle(Method::Get, {});
        // The acquired slot is already reset. Swapping leaves its empty,
        // warm storage in the reusable request for the next parse.
        std::swap(*slot, reusable);
#ifdef BH_HTTP_REQUEST_POOL_STATS
        stats().promoted.fetch_add(1, std::memory_order_relaxed);
#endif
        return slot;
    }

    static Handle acquireHandle(Method method, std::string_view target) {
        Request* slot = takeSlot();
        if (!slot) {
            slot = make_segmented_raw<Request>(method, std::string_view{});
#ifdef BH_HTTP_REQUEST_POOL_STATS
            stats().created.fetch_add(1, std::memory_order_relaxed);
#endif
        }
        Handle result(slot);
#ifdef BH_HTTP_REQUEST_POOL_STATS
        slot->poolOrigin_ = threadId();
#endif
        result->setMethod(method);
        if (!target.empty()) result->target_ = target;
        return result;
    }

    static Request acquire(Method method = Method::Get, std::string_view target = "/") {
        auto slot = acquireHandle(method, target);
        Request result(std::move(*slot));
#ifdef BH_HTTP_REQUEST_POOL_STATS
        result.poolOrigin_ = threadId();
#endif
        return result;
    }

    static void release(Request&& req) noexcept {
#ifdef BH_HTTP_REQUEST_POOL_STATS
        if (req.poolOrigin_ && req.poolOrigin_ != threadId()) stats().crossThreadReturns.fetch_add(1, std::memory_order_relaxed);
#endif
        // Returning a value may need a new slot when all caches are empty.
        // Allocation failure must not escape a request recycler's destructor.
        try {
            auto slot = acquireHandle(Method::Get, {});
            *slot = std::move(req);
        } catch (...) {
            // The caller still owns req and will destroy it normally.
        }
    }

private:
#ifdef BH_HTTP_REQUEST_POOL_STATS
    struct Counters {
        std::atomic<std::uint64_t> acquisitions{0}, tlsHits{0}, globalFetches{0}, globalEmpty{0},
            created{0}, overflowDestroyed{0}, crossThreadReturns{0}, contendedFetches{0},
            reusableHits{0}, promoted{0};
    };
    static Counters& stats() noexcept { static Counters counters; return counters; }
    static std::uint64_t threadId() noexcept {
        static std::atomic<std::uint64_t> next{1};
        thread_local const auto id = next.fetch_add(1, std::memory_order_relaxed);
        return id;
    }
    static std::size_t slotBytes(const Request& r) noexcept {
        return sizeof(Request) + r.retainedStorageBytes();
    }
#endif
    // A different thread_local destructor may release a handle after this
    // thread's cache has been destroyed. Such returns go directly to global.
    inline static thread_local bool cacheRetired_ = false;
    struct HandleCache {
        std::array<Request*, kTlsMax> items{};
        std::size_t count = 0;
        ~HandleCache() {
            cacheRetired_ = true;
            while (count) destroy_segmented_raw(items[--count]);
        }
    };
    struct GlobalHandles {
        SmartLock mu{true, 40};
        std::array<Request*, kGlobalMax> items{};
        std::size_t count = 0;
        std::atomic<std::size_t> available{0};
    };
    static HandleCache& handleCache() {
        thread_local HandleCache cache;
        return cache;
    }
    static GlobalHandles& globalHandles() {
        // Intentionally lives until process exit. Its destructor is never
        // called, so late TLS and coroutine destructors can still return slots.
        static auto* pool = new GlobalHandles;
        return *pool;
    }
    static Request* takeSlot() {
#ifdef BH_HTTP_REQUEST_POOL_STATS
        stats().acquisitions.fetch_add(1, std::memory_order_relaxed);
#endif
        HandleCache* local = cacheRetired_ ? nullptr : &handleCache();
        if (local && local->count) {
#ifdef BH_HTTP_REQUEST_POOL_STATS
            stats().tlsHits.fetch_add(1, std::memory_order_relaxed);
#endif
            return local->items[--local->count];
        }
        auto& global = globalHandles();
        // A concurrent return may arrive just after this check. Creating a
        // slot in that case is safe and avoids locking an empty pool.
        if (!global.available.load(std::memory_order_relaxed)) {
#ifdef BH_HTTP_REQUEST_POOL_STATS
            stats().globalEmpty.fetch_add(1, std::memory_order_relaxed);
#endif
            return nullptr;
        }
#ifdef BH_HTTP_REQUEST_POOL_STATS
        stats().globalFetches.fetch_add(1, std::memory_order_relaxed);
        SmartLock::UniqueLock lock(global.mu, false);
        if (!lock.try_lock()) { stats().contendedFetches.fetch_add(1, std::memory_order_relaxed); lock.lock(); }
#else
        SmartLock::Guard lock(global.mu);
#endif
        if (!global.count) {
#ifdef BH_HTTP_REQUEST_POOL_STATS
            stats().globalEmpty.fetch_add(1, std::memory_order_relaxed);
#endif
            return nullptr;
        }
        Request* result = global.items[--global.count];
        if (local)
            while (local->count < kBatchSize && global.count)
                local->items[local->count++] = global.items[--global.count];
        global.available.store(global.count, std::memory_order_relaxed);
        return result;
    }
    static void releaseHandle(Request* request) noexcept {
        if (!request) return;
#ifdef BH_HTTP_REQUEST_POOL_STATS
        if (request->poolOrigin_ && request->poolOrigin_ != threadId()) stats().crossThreadReturns.fetch_add(1, std::memory_order_relaxed);
#endif
        request->resetForReuse(Method::Get, {});
        HandleCache* local = cacheRetired_ ? nullptr : &handleCache();
        if (local && local->count < kTlsMax) {
            local->items[local->count++] = request;
            return;
        }
        auto& global = globalHandles();
        {
            SmartLock::Guard lock(global.mu);
            if (global.count < kGlobalMax) {
                global.items[global.count++] = request;
                for (std::size_t i = 0; local && local->count && i < kBatchSize && global.count < kGlobalMax; ++i)
                    global.items[global.count++] = local->items[--local->count];
                global.available.store(global.count, std::memory_order_relaxed);
                return;
            }
        }
#ifdef BH_HTTP_REQUEST_POOL_STATS
        stats().overflowDestroyed.fetch_add(1, std::memory_order_relaxed);
#endif
        destroy_segmented_raw(request);
    }
};

// Small inline string used by Response: values <= 61 bytes stay in the
// 64-byte object itself (zero padding, no global BlockMemPool allocation);
// longer values fall back to a PooledString.
class InlineString64 {
public:
    static constexpr std::size_t kCapacity = 61;

    InlineString64() noexcept {
        storage_.inlineBuf.buf[0] = '\0';
        storage_.inlineBuf.len = 0;
        storage_.inlineBuf.usingHeap = false;
    }

    InlineString64(const InlineString64& other) { assign(other.view()); }

    InlineString64(InlineString64&& other) noexcept {
        moveFrom(std::move(other));
    }

    InlineString64& operator=(const InlineString64& other) {
        if (this != &other) assign(other.view());
        return *this;
    }

    InlineString64& operator=(InlineString64&& other) noexcept {
        if (this != &other) {
            clear();
            moveFrom(std::move(other));
        }
        return *this;
    }

    ~InlineString64() { releaseHeap(); }

    void assign(std::string_view text) {
        if (text.size() <= kCapacity) {
            releaseHeap();
            const auto n = static_cast<std::uint8_t>(text.size());
            storage_.inlineBuf.len = n;
            if (n) std::memcpy(storage_.inlineBuf.buf, text.data(), n);
            storage_.inlineBuf.buf[n] = '\0';
        } else {
            if (storage_.inlineBuf.usingHeap) {
                storage_.heap = text;
            } else {
                new (&storage_.heap) PooledString(text, BlockMemPool::global());
                storage_.inlineBuf.usingHeap = true;
            }
            storage_.inlineBuf.len = 0;
        }
    }

    void clear() noexcept {
        if (storage_.inlineBuf.usingHeap) {
            storage_.heap.~PooledString();
            storage_.inlineBuf.usingHeap = false;
        }
        storage_.inlineBuf.len = 0;
        storage_.inlineBuf.buf[0] = '\0';
    }

    // Keep a bounded heap buffer warm across synchronous responses.
    void resetForReuse(std::size_t limit = 8192) noexcept {
        if (storage_.inlineBuf.usingHeap && storage_.heap.capacity() <= limit)
            storage_.heap.clear();
        else
            clear();
    }
    std::size_t capacity() const noexcept {
        return storage_.inlineBuf.usingHeap ? storage_.heap.capacity() : kCapacity;
    }

    std::string_view view() const noexcept {
        return storage_.inlineBuf.usingHeap
                   ? storage_.heap.view()
                   : std::string_view(storage_.inlineBuf.buf,
                                      static_cast<std::size_t>(storage_.inlineBuf.len));
    }

    void takePooled(PooledString&& value) {
        if (value.size() <= kCapacity) {
            assign(value.view());
            return;
        }
        clear();
        new (&storage_.heap) PooledString(std::move(value));
        storage_.inlineBuf.usingHeap = true;
    }

    PooledString& materialize() {
        if (!storage_.inlineBuf.usingHeap) {
            PooledString temp(view(), BlockMemPool::global());
            new (&storage_.heap) PooledString(std::move(temp));
            storage_.inlineBuf.usingHeap = true;
            storage_.inlineBuf.len = 0;
        }
        return storage_.heap;
    }

private:
    void releaseHeap() noexcept {
        if (storage_.inlineBuf.usingHeap) {
            storage_.heap.~PooledString();
            storage_.inlineBuf.usingHeap = false;
        }
    }

    void moveFrom(InlineString64&& other) noexcept {
        if (other.storage_.inlineBuf.usingHeap) {
            new (&storage_.heap) PooledString(std::move(other.storage_.heap));
            storage_.inlineBuf.usingHeap = true;
            storage_.inlineBuf.len = 0;
            other.storage_.inlineBuf.usingHeap = false;
            other.storage_.inlineBuf.len = 0;
            other.storage_.inlineBuf.buf[0] = '\0';
        } else {
            const auto n = other.storage_.inlineBuf.len;
            storage_.inlineBuf.len = n;
            std::memcpy(storage_.inlineBuf.buf, other.storage_.inlineBuf.buf,
                        static_cast<std::size_t>(n) + 1);
            storage_.inlineBuf.usingHeap = false;
            other.storage_.inlineBuf.len = 0;
            other.storage_.inlineBuf.buf[0] = '\0';
        }
    }

    struct InlineBuf {
        char buf[kCapacity + 1];
        std::uint8_t len;
        bool usingHeap;
    };
    static_assert(sizeof(InlineBuf) == 64, "InlineBuf must be 64 bytes");
    static_assert(sizeof(PooledString) <= offsetof(InlineBuf, len),
                  "PooledString must not overlap inline metadata");
    union Storage {
        Storage() noexcept {}
        ~Storage() noexcept {}
        InlineBuf inlineBuf;
        PooledString heap;
    } storage_;
};

class Response {
public:
    static constexpr std::size_t kHeaderReserveBytes = 256;
    enum class ContentTypeKind : std::uint8_t {
        OctetStream = 0,
        TextUtf8,
        Text,
        JsonUtf8,
        Json,
        HtmlUtf8,
        Protobuf,
        XProtobuf,
        CssUtf8,
        Css,
        JsUtf8,
        Js,
        TextJsUtf8,
        Png,
        Jpeg,
        Webp,
        Gif,
        Svg,
        Icon,
        Wasm,
        Custom
    };
    explicit Response(Status status = Status::Ok) : status_(status) {}
    ~Response() {
        reset_segmented_raw(ownerState_);
        reset_segmented_raw(fileState_);
        reset_segmented_raw(metaState_);
    }
    Response(const Response& other) : status_(other.status_) { *this = other; }
    Response& operator=(const Response& other) {
        if (this == &other) return *this;
        status_ = other.status_;
        contentTypeKind_ = other.contentTypeKind_;
        defaultCacheControl_ = other.defaultCacheControl_;
        headerSpace_ = other.headerSpace_;
        body_ = other.body_;
        if (other.ownerState_) ensureOwnerState() = *other.ownerState_;
        else reset_segmented_raw(ownerState_);
        if (other.fileState_) ensureFileState() = *other.fileState_;
        else reset_segmented_raw(fileState_);
        if (other.metaState_) ensureMetaState() = *other.metaState_;
        else reset_segmented_raw(metaState_);
        return *this;
    }
    Response(Response&& other) noexcept
        : status_(other.status_),
          contentTypeKind_(other.contentTypeKind_),
          defaultCacheControl_(other.defaultCacheControl_),
          headerSpace_(std::exchange(other.headerSpace_, false)),
          body_(std::move(other.body_)),
          ownerState_(std::exchange(other.ownerState_, nullptr)),
          fileState_(std::exchange(other.fileState_, nullptr)),
          metaState_(std::exchange(other.metaState_, nullptr)) {}
    Response& operator=(Response&& other) noexcept {
        if (this == &other) return *this;
        status_ = other.status_;
        contentTypeKind_ = other.contentTypeKind_;
        defaultCacheControl_ = other.defaultCacheControl_;
        headerSpace_ = std::exchange(other.headerSpace_, false);
        body_ = std::move(other.body_);
        reset_segmented_raw(ownerState_);
        ownerState_ = std::exchange(other.ownerState_, nullptr);
        reset_segmented_raw(fileState_);
        fileState_ = std::exchange(other.fileState_, nullptr);
        reset_segmented_raw(metaState_);
        metaState_ = std::exchange(other.metaState_, nullptr);
        return *this;
    }

    // Reset all externally visible state, retaining bounded storage for the
    // next synchronous response on this I/O thread.
    void resetForReuse(Status status = Status::Ok) noexcept {
        status_ = status;
        contentTypeKind_ = ContentTypeKind::OctetStream;
        defaultCacheControl_ = true;
        headerSpace_ = false;
        body_.resetForReuse();
        reset_segmented_raw(fileState_);
        // Keep the small owner slot; clearOwners releases the referenced body.
        clearOwners();
        if (metaState_) {
            trimString(metaState_->contentType);
            trimString(metaState_->cacheControl);
            trimString(metaState_->setCookie);
            auto &headers = metaState_->extraHeaders;
            headers.clear();
            if (headers.capacity() > 8)
                headers = PooledVector<std::pair<PooledString, PooledString>>(BlockMemPool::global());
        }
    }
    std::size_t retainedStorageBytes() const noexcept {
        std::size_t n = body_.capacity() > InlineString64::kCapacity ? body_.capacity() + 1 : 0;
        auto stringBytes = [](const PooledString& s) -> std::size_t {
            return s.isInline() ? 0 : s.capacity() + 1;
        };
        if (ownerState_) n += sizeof(BodyOwnerState);
        if (fileState_) n += sizeof(FileState) + stringBytes(fileState_->path);
        if (metaState_) {
            n += sizeof(MetaState) + stringBytes(metaState_->contentType) +
                 stringBytes(metaState_->cacheControl) + stringBytes(metaState_->setCookie) +
                 metaState_->extraHeaders.capacity() * sizeof(std::pair<PooledString, PooledString>);
        }
        return n;
    }
#ifdef BH_HTTP_RESPONSE_REUSE_STATS
    struct ReuseStatistics { std::uint64_t metaCreated, bodyGrowth; };
    static void resetReuseStatistics() noexcept { metaCreated_ = 0; bodyGrowth_ = 0; }
    static ReuseStatistics reuseStatistics() noexcept { return {metaCreated_.load(), bodyGrowth_.load()}; }
#endif

    Status status() const noexcept { return status_; }
    void setStatus(Status s) noexcept { status_ = s; }

    void setContentType(ContentTypeKind kind) noexcept {
        contentTypeKind_ = kind;
    }
    void setContentType(std::string_view type) {
        switch (type.size()) {
            case 8:
                if (type == "text/css") { contentTypeKind_ = ContentTypeKind::Css; return; }
                break;
            case 9:
                if (type == "image/png") { contentTypeKind_ = ContentTypeKind::Png; return; }
                if (type == "image/gif") { contentTypeKind_ = ContentTypeKind::Gif; return; }
                break;
            case 10:
                if (type == "text/plain") { contentTypeKind_ = ContentTypeKind::Text; return; }
                if (type == "image/jpeg") { contentTypeKind_ = ContentTypeKind::Jpeg; return; }
                if (type == "image/webp") { contentTypeKind_ = ContentTypeKind::Webp; return; }
                break;
            case 12:
                if (type == "image/x-icon") { contentTypeKind_ = ContentTypeKind::Icon; return; }
                break;
            case 13:
                if (type == "image/svg+xml") { contentTypeKind_ = ContentTypeKind::Svg; return; }
                break;
            case 16:
                if (type == "application/json") { contentTypeKind_ = ContentTypeKind::Json; return; }
                if (type == "application/wasm") { contentTypeKind_ = ContentTypeKind::Wasm; return; }
                break;
            case 20:
                if (type == "application/protobuf") { contentTypeKind_ = ContentTypeKind::Protobuf; return; }
                break;
            case 22:
                if (type == "application/javascript") { contentTypeKind_ = ContentTypeKind::Js; return; }
                if (type == "application/x-protobuf") { contentTypeKind_ = ContentTypeKind::XProtobuf; return; }
                break;
            case 23:
                if (type == "text/css; charset=utf-8") { contentTypeKind_ = ContentTypeKind::CssUtf8; return; }
                break;
            case 24:
                if (type == "text/html; charset=utf-8") { contentTypeKind_ = ContentTypeKind::HtmlUtf8; return; }
                if (type == "application/octet-stream") { contentTypeKind_ = ContentTypeKind::OctetStream; return; }
                break;
            case 25:
                if (type == "text/plain; charset=utf-8") { contentTypeKind_ = ContentTypeKind::TextUtf8; return; }
                break;
            case 30:
                if (type == "text/javascript; charset=utf-8") { contentTypeKind_ = ContentTypeKind::TextJsUtf8; return; }
                break;
            case 31:
                if (type == "application/json; charset=utf-8") { contentTypeKind_ = ContentTypeKind::JsonUtf8; return; }
                break;
            case 37:
                if (type == "application/javascript; charset=utf-8") { contentTypeKind_ = ContentTypeKind::JsUtf8; return; }
                break;
            default:
                break;
        }
        contentTypeKind_ = ContentTypeKind::Custom;
        ensureMetaState().contentType = type;
    }
    ContentTypeKind contentTypeKind() const noexcept { return contentTypeKind_; }
    std::string_view contentType() const noexcept {
        switch (contentTypeKind_) {
            case ContentTypeKind::OctetStream: return "application/octet-stream";
            case ContentTypeKind::TextUtf8: return "text/plain; charset=utf-8";
            case ContentTypeKind::Text: return "text/plain";
            case ContentTypeKind::JsonUtf8: return "application/json; charset=utf-8";
            case ContentTypeKind::Json: return "application/json";
            case ContentTypeKind::HtmlUtf8: return "text/html; charset=utf-8";
            case ContentTypeKind::Protobuf: return "application/protobuf";
            case ContentTypeKind::XProtobuf: return "application/x-protobuf";
            case ContentTypeKind::CssUtf8: return "text/css; charset=utf-8";
            case ContentTypeKind::Css: return "text/css";
            case ContentTypeKind::JsUtf8: return "application/javascript; charset=utf-8";
            case ContentTypeKind::Js: return "application/javascript";
            case ContentTypeKind::TextJsUtf8: return "text/javascript; charset=utf-8";
            case ContentTypeKind::Png: return "image/png";
            case ContentTypeKind::Jpeg: return "image/jpeg";
            case ContentTypeKind::Webp: return "image/webp";
            case ContentTypeKind::Gif: return "image/gif";
            case ContentTypeKind::Svg: return "image/svg+xml";
            case ContentTypeKind::Icon: return "image/x-icon";
            case ContentTypeKind::Wasm: return "application/wasm";
            case ContentTypeKind::Custom:
                return metaState_ ? metaState_->contentType.view() : std::string_view{};
        }
        return "application/octet-stream";
    }

    void setCacheControl(std::string_view cacheControl) {
        defaultCacheControl_ = false;
        ensureMetaState().cacheControl = cacheControl;
    }
    std::string_view cacheControl() const noexcept {
        if (defaultCacheControl_) return std::string_view("no-store");
        return metaState_ ? metaState_->cacheControl.view() : std::string_view{};
    }

    void setCookie(const Cookie& cookie) {
        PooledString serialized(BlockMemPool::threadLocal());
        cookie.serializeInto(serialized);
        ensureMetaState().setCookie.assign(serialized.view());
    }
    void setRawCookie(std::string_view raw) { ensureMetaState().setCookie = raw; }
    std::string_view setCookieHeader() const noexcept {
        return metaState_ ? metaState_->setCookie.view() : std::string_view{};
    }

    bool permitsBody() const noexcept {
        return status_ != Status::NoContent && status_ != Status::NotModified;
    }
    std::size_t queuedBytes(bool includeBody = true) const noexcept {
        std::size_t bytes = (includeBody && permitsBody() ? body().size() : 0) +
                            (contentTypeKind_ == ContentTypeKind::OctetStream
                                 ? std::size_t{0}
                                 : contentType().size());
        if (metaState_) {
            bytes += metaState_->setCookie.size() + metaState_->cacheControl.size();
            for (const auto& [name, value] : metaState_->extraHeaders)
                bytes += name.size() + value.size() + 4;
        }
        return bytes;
    }

    void addHeader(std::string_view name, std::string_view value) {
        ensureMetaState().extraHeaders.emplace_back(
            PooledString(name, BlockMemPool::global()),
            PooledString(value, BlockMemPool::global()));
    }
    const PooledVector<std::pair<PooledString, PooledString>>& extraHeaders() const noexcept {
        static const PooledVector<std::pair<PooledString, PooledString>> kEmpty{BlockMemPool::global()};
        return metaState_ ? metaState_->extraHeaders : kEmpty;
    }

    void setBody(std::string_view text) {
        clearOwners();
#ifdef BH_HTTP_RESPONSE_REUSE_STATS
        if (text.size() > body_.capacity()) bodyGrowth_.fetch_add(1, std::memory_order_relaxed);
#endif
        body_.assign(text);
    }
    void setPooledBody(PooledString&& body) {
        clearOwners();
        body_.takePooled(std::move(body));
    }
    void setPooledBodyReservingHeader(PooledString&& storage) {
        clearOwners();
        const bool reserved = storage.size() >= kHeaderReserveBytes;
        body_.takePooled(std::move(storage));
        headerSpace_ = reserved;
    }
    void setSharedBody(std::shared_ptr<const PooledString> body) {
        clearOwners();
        body_.clear();
        if (body) ensureOwnerState().sharedBody = std::move(body);
    }
    void setOwnedBody(Request::SharedBody body) {
        setOwnedBody(std::move(body.owner), body.view);
    }
    void setOwnedBody(std::shared_ptr<const void> owner, std::string_view view) {
        clearOwners();
        body_.clear();
        if (owner) {
            auto &st = ensureOwnerState();
            st.bodyOwner = std::move(owner);
            st.bodyOwnerView = view;
        }
    }
#ifdef BH_HTTP_ENABLE_JSON
    void setJsonBody(bh_net::json::Encoded&& encoded) {
        static_assert(bh_net::json::Encoded::headerCapacity == kHeaderReserveBytes,
                      "JSON header reserve must match Response header reserve");
        if (!encoded) {
            clearOwners();
            body_.clear();
            return;
        }
        if (encoded.hasHeaderSpace())
            setPooledBodyReservingHeader(encoded.releaseStorage());
        else
            setPooledBody(encoded.releaseStorage());
    }
#endif
    std::string_view prefixHeader(std::string_view header) {
        if (!headerSpace_ || header.size() > kHeaderReserveBytes ||
            body_.view().size() < kHeaderReserveBytes)
            return {};
        auto& data = body_.materialize();
        auto* start = data.data() + kHeaderReserveBytes - header.size();
        if (!header.empty()) std::memcpy(start, header.data(), header.size());
        return {start, data.size() - kHeaderReserveBytes + header.size()};
    }
    std::string_view prefixJson(std::string_view header) { return prefixHeader(header); }
    PooledString takeStorage() {
        headerSpace_ = false;
        return std::move(body_.materialize());
    }
    PooledString takeJsonStorage() { return takeStorage(); }
    void sendFile(std::string_view path, std::size_t size, std::size_t offset = 0) {
        clearOwners();
        body_.clear();
        auto &f = ensureFileState();
        f.path = path;
        f.offset = offset;
        f.size = size;
    }

    std::string_view body() const noexcept {
        if (ownerState_) {
            if (ownerState_->bodyOwner) return ownerState_->bodyOwnerView;
            if (ownerState_->sharedBody) return ownerState_->sharedBody->view();
        }
        if (headerSpace_ && body_.view().size() >= kHeaderReserveBytes)
            return body_.view().substr(kHeaderReserveBytes);
        return body_.view();
    }
    PooledString& mutableBody() {
        reset_segmented_raw(fileState_);
        if (ownerState_) {
            if (ownerState_->bodyOwner) {
                body_.assign(ownerState_->bodyOwnerView);
            } else if (ownerState_->sharedBody) {
                body_.assign(ownerState_->sharedBody->view());
            }
            reset_segmented_raw(ownerState_);
        }
        if (headerSpace_) {
            const auto view = body();
            body_.materialize().assign(view);
            headerSpace_ = false;
        }
        return body_.materialize();
    }
    const std::shared_ptr<const PooledString>& sharedBody() const noexcept {
        static const std::shared_ptr<const PooledString> kNull{};
        return ownerState_ ? ownerState_->sharedBody : kNull;
    }
    const std::shared_ptr<const void>& bodyOwner() const noexcept {
        static const std::shared_ptr<const void> kNull{};
        return ownerState_ ? ownerState_->bodyOwner : kNull;
    }
    std::string_view filePath() const noexcept {
        return fileState_ ? fileState_->path.view() : std::string_view{};
    }
    std::size_t fileOffset() const noexcept {
        return fileState_ ? fileState_->offset : 0;
    }
    std::size_t fileSize() const noexcept {
        return fileState_ ? fileState_->size : 0;
    }

    static Response text(Status status, std::string_view text) {
        Response res(status);
        res.setContentType(ContentTypeKind::TextUtf8);
        res.setBody(text);
        return res;
    }
    static Response text(Status status, std::string_view text, ContentTypeKind contentType) {
        Response res(status);
        res.setContentType(contentType);
        res.setBody(text);
        return res;
    }
    static Response text(Status status, std::string_view text,
                         std::string_view contentType) {
        Response res(status);
        res.setContentType(contentType);
        res.setBody(text);
        return res;
    }

#ifdef BH_HTTP_ENABLE_JSON
    template<class Value>
    static Response json(Status status, const Value* value) {
        bh_net::json::Encoded bytes(value, YYJSON_WRITE_NOFLAG, BlockMemPool::global(),
                                    bh_net::json::Encoded::Layout::Http);
        if (!bytes) return Response::text(Status::InternalServerError, "JSON encoding failed");
        Response res(status);
        res.setContentType(ContentTypeKind::JsonUtf8);
        res.setJsonBody(std::move(bytes));
        return res;
    }
#endif

private:
    struct BodyOwnerState {
        std::shared_ptr<const PooledString> sharedBody;
        std::shared_ptr<const void> bodyOwner;
        std::string_view bodyOwnerView{};
    };
    struct FileState {
        PooledString path{BlockMemPool::global()};
        std::size_t offset = 0;
        std::size_t size = 0;
    };
    struct MetaState {
        PooledString contentType{BlockMemPool::global()};
        PooledString cacheControl{BlockMemPool::global()};
        PooledString setCookie{BlockMemPool::global()};
        PooledVector<std::pair<PooledString, PooledString>> extraHeaders{BlockMemPool::global()};
    };
    BodyOwnerState &ensureOwnerState() {
        if (!ownerState_) ownerState_ = make_segmented_raw<BodyOwnerState>();
        return *ownerState_;
    }
    FileState &ensureFileState() {
        if (!fileState_) fileState_ = make_segmented_raw<FileState>();
        return *fileState_;
    }
    MetaState &ensureMetaState() {
        if (!metaState_) {
            metaState_ = make_segmented_raw<MetaState>();
#ifdef BH_HTTP_RESPONSE_REUSE_STATS
            metaCreated_.fetch_add(1, std::memory_order_relaxed);
#endif
        }
        return *metaState_;
    }
    static void trimString(PooledString &value) noexcept {
        if (value.capacity() > 8192) value = PooledString(BlockMemPool::global());
        else value.clear();
    }
    void clearOwners() noexcept {
        if (fileState_) {
            trimString(fileState_->path);
            fileState_->offset = fileState_->size = 0;
        }
        if (ownerState_) {
            ownerState_->sharedBody.reset();
            ownerState_->bodyOwner.reset();
            ownerState_->bodyOwnerView = {};
        }
        headerSpace_ = false;
    }
#ifdef BH_HTTP_RESPONSE_REUSE_STATS
    inline static std::atomic<std::uint64_t> metaCreated_{0}, bodyGrowth_{0};
#endif

    Status status_;
    ContentTypeKind contentTypeKind_ = ContentTypeKind::OctetStream;
    bool defaultCacheControl_ = true;
    bool headerSpace_ = false;
    InlineString64 body_;
    BodyOwnerState *ownerState_ = nullptr;
    FileState *fileState_ = nullptr;
    MetaState *metaState_ = nullptr;
};

}  // namespace bh_http
