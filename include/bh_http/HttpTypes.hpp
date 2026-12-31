#pragma once

#ifdef BH_HTTP_ENABLE_JSON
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
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <memory>
#include <mutex>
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

// Stack-allocated path parameter list (zero heap allocation per request).
class PathParams {
public:
    static constexpr std::size_t kMaxParams = 8;

    void clear() noexcept { count_ = 0; }
    void truncate(std::size_t n) noexcept { if (n < count_) count_ = n; }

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

    Method method() const noexcept { return method_; }
    void setMethod(Method m) noexcept { method_ = m; }

    std::string_view target() const noexcept { return target_.view(); }
    std::string_view path() const noexcept {
        const auto view = target_.view();
        const auto q = view.find('?');
        return q == std::string_view::npos ? view : view.substr(0, q);
    }

    std::string_view body() const noexcept {
        if (borrowedBody_) return *borrowedBody_;
        return binaryBody_ ? binaryBody_->view() : body_.view();
    }
    struct SharedBody {
        std::shared_ptr<const void> owner;
        std::string_view view;
    };
    // Parser-owned and binary-buffer bytes can be shared without a copy.
    // Inline, text-materialized and externally borrowed bytes need a snapshot.
    SharedBody shareBody() const {
        if (borrowedBody_ && borrowedBodyOwner_)
            return {borrowedBodyOwner_, *borrowedBody_};
        if (!borrowedBody_ && binaryBody_ && !binaryBody_->empty())
            return {binaryBody_, binaryBody_->view()};
        if (body().empty()) return {};
        auto owned = make_segmented_shared<PooledString>(body(), BlockMemPool::global());
        return {owned, owned->view()};
    }
    void borrowBody(std::string_view bytes) noexcept {
        // Preserve lifetime when middleware narrows an owned view. Unrelated
        // borrows must not inherit the previous parser buffer's owner.
        if (borrowedBodyOwner_ && borrowedBody_) {
            std::less<const char*> less;
            const auto prev = *borrowedBody_;
            if (bytes.empty() || less(bytes.data(), prev.data()) ||
                less(prev.data() + prev.size(), bytes.data() + bytes.size()))
                borrowedBodyOwner_.reset();
        }
        borrowedBody_ = bytes;
    }
    // Borrow body bytes backed by an externally owned block (e.g. the detached
    // connection read buffer for large Content-Length requests): the owner keeps
    // the storage alive until the Request is reused or destroyed, avoiding a copy.
    void borrowBody(std::string_view bytes, std::shared_ptr<const void> owner) noexcept {
        borrowedBody_ = bytes;
        borrowedBodyOwner_ = std::move(owner);
    }
    // Compatibility entry point: materialize NUL-terminated text on demand.
    PooledString& mutableBody() {
        if (borrowedBody_) {
            body_ = *borrowedBody_;
            borrowedBody_.reset();
            borrowedBodyOwner_.reset();
            binaryBody_.reset();
        } else if (binaryBody_) {
            body_ = binaryBody_->view();
            binaryBody_.reset();
        }
        return body_;
    }
    // Incremental binary ingestion. Shared snapshots remain immutable.
    void appendBody(std::string_view bytes) {
        if (bytes.empty()) return;
        // Keep tiny requests on the existing inline/text fast path.
        if (!borrowedBody_ && (!binaryBody_ || binaryBody_->empty()) &&
            body_.size() <= 128 && bytes.size() <= 128 - body_.size()) {
            binaryBody_.reset();
            body_.append(bytes);
            return;
        }
        if (borrowedBody_ || !binaryBody_) {
            auto next = make_segmented_shared<PooledBuffer>(BlockMemPool::global());
            next->append(body());
            next->append(bytes);
            body_.clear();
            borrowedBody_.reset();
            borrowedBodyOwner_.reset();
            binaryBody_ = std::move(next);
        } else {
            if (binaryBody_.use_count() != 1) binaryBody_ = make_segmented_shared<PooledBuffer>(*binaryBody_);
            binaryBody_->append(bytes);
        }
    }

    void setHeader(std::string_view lowerName, std::string_view value) {
        if (usingHeaderMap_) {
            headers_[PooledString(lowerName, BlockMemPool::global())] =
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
                    headers_[PooledString(lowerName, BlockMemPool::global())] =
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
            headers_[PooledString(lowerName, BlockMemPool::global())] =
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
        PooledString key(lowerName, BlockMemPool::threadLocal());
        const auto it = headers_.find(key);
        return it == headers_.end() ? std::string_view{} : it->second.view();
    }

    void forceHeaderMapMode() { promoteHeadersToMap(); }
    bool isUsingHeaderMap() const noexcept { return usingHeaderMap_; }

    // Reset request state for keep-alive reuse: retain warm headerArena_ capacity (<= 4 KiB)
    // while shrinking oversized body/target buffers to prevent high-water memory bloat.
    // 重置请求状态以便保活复用：保留常规 headerArena_（≤ 4 KiB）容量，同时对超大 body/target 回缩防内存膨胀。
    void resetForReuse(Method m = Method::Get, std::string_view target = "/") {
        method_ = m;
        borrowedBody_.reset();
        borrowedBodyOwner_.reset();
        if (binaryBody_) {
            if (binaryBody_.use_count() != 1 || binaryBody_->capacity() > 8192) binaryBody_.reset();
            else binaryBody_->clear();
        }
        remoteIp_.clear();
        flatHeaderCount_ = 0;
        flatQueryCount_ = 0;
        params_.clear();
        if (usingQueryMap_ || !query_.empty()) {
            query_.clear();
            usingQueryMap_ = false;
        }
        if (queryArena_.capacity() > kFlatQueryMaxBytes) {
            queryArena_ = PooledString(BlockMemPool::global());
        } else {
            queryArena_.clear();
        }

        if (headerArena_.capacity() > kFlatHeaderMaxBytes) {
            headerArena_ = PooledString(BlockMemPool::global());
        } else {
            headerArena_.clear();
        }
        if (body_.capacity() > 8192) {
            body_ = PooledString(BlockMemPool::global());
        } else {
            body_.clear();
        }
        if (target_.capacity() > 512) {
            target_ = PooledString(BlockMemPool::global());
        } else {
            target_.clear();
        }
        if (!target.empty()) target_ = target;

        if (usingHeaderMap_) {
            headers_.clear();
            usingHeaderMap_ = false;
        }
    }

    void setQueryParam(std::string_view name, std::string_view value) {
        if (usingQueryMap_) {
            query_[PooledString(name, BlockMemPool::global())] =
                PooledString(value, BlockMemPool::global());
            return;
        }
        const auto arena = queryArena_.view();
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
        for (std::size_t i = 0; i < flatQueryCount_; ++i) {
            auto& s = flatQueries_[i];
            if (s.nameLen == name.size() &&
                (s.nameLen == 0 || std::memcmp(base + s.nameOff, name.data(), s.nameLen) == 0)) {
                if (queryArena_.size() + value.size() > kFlatQueryMaxBytes) {
                    promoteQueriesToMap();
                    query_[PooledString(name, BlockMemPool::global())] =
                        PooledString(value, BlockMemPool::global());
                    return;
                }
                const auto valOff = static_cast<std::uint16_t>(queryArena_.size());
                queryArena_.append(value);
                if (!query_.empty()) query_.clear();
                s.valOff = valOff;
                s.valLen = static_cast<std::uint16_t>(value.size());
                return;
            }
        }
        if (flatQueryCount_ >= kFlatQueryMaxCount ||
            queryArena_.size() + name.size() + value.size() > kFlatQueryMaxBytes) {
            promoteQueriesToMap();
            query_[PooledString(name, BlockMemPool::global())] =
                PooledString(value, BlockMemPool::global());
            return;
        }
        if (flatQueryCount_ == 0 && queryArena_.capacity() < 128) {
            queryArena_.reserve(128);
        }
        const auto nameOff = static_cast<std::uint16_t>(queryArena_.size());
        const auto valOff = static_cast<std::uint16_t>(nameOff + name.size());
        queryArena_.appendPair(name, value);
        flatQueries_[flatQueryCount_++] = HeaderSlice{
            nameOff,
            static_cast<std::uint16_t>(name.size()),
            valOff,
            static_cast<std::uint16_t>(value.size()),
        };
    }

    std::string_view queryParam(std::string_view name, std::string_view fallback = {}) const {
        if (!usingQueryMap_) {
            const char* base = queryArena_.data();
            for (std::size_t i = 0; i < flatQueryCount_; ++i) {
                const auto& s = flatQueries_[i];
                if (s.nameLen == name.size() &&
                    (s.nameLen == 0 || std::memcmp(base + s.nameOff, name.data(), s.nameLen) == 0)) {
                    return std::string_view(base + s.valOff, s.valLen);
                }
            }
            return fallback;
        }
        PooledString key(name, BlockMemPool::threadLocal());
        const auto it = query_.find(key);
        return it == query_.end() ? fallback : it->second.view();
    }

    std::size_t queryCount() const noexcept {
        return usingQueryMap_ ? query_.size() : flatQueryCount_;
    }

    template <typename Fn>
    void forEachQueryParam(Fn&& fn) const {
        if (!usingQueryMap_) {
            const char* base = queryArena_.data();
            for (std::size_t i = 0; i < flatQueryCount_; ++i) {
                const auto& s = flatQueries_[i];
                fn(std::string_view(base + s.nameOff, s.nameLen),
                   std::string_view(base + s.valOff, s.valLen));
            }
            return;
        }
        for (const auto& [k, v] : query_) {
            fn(k.view(), v.view());
        }
    }

    const PooledHashMap<PooledString, PooledString, std::hash<std::string_view>>&
    queryParams() const {
        // Materialize only for callers requesting the legacy map. Keep existing flat views valid.
        if (usingQueryMap_ || !flatQueryCount_) return query_;
        // Concurrent read-only users may request the legacy map at the same time.
        // No lock or map construction on queryParam()/forEachQueryParam().
        static std::mutex materialization;
        std::lock_guard<std::mutex> guard(materialization);
        if (query_.size() != flatQueryCount_) {
            query_.clear();
            forEachQueryParam([this](auto key, auto value) {
                query_[PooledString(key, BlockMemPool::global())] =
                    PooledString(value, BlockMemPool::global());
            });
        }
        return query_;
    }

    PathParams& params() noexcept { return params_; }
    const PathParams& params() const noexcept { return params_; }

    std::string_view remoteIp() const noexcept { return remoteIp_.view(); }
    void setRemoteIp(std::string_view ip) { remoteIp_ = ip; }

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

    void promoteQueriesToMap() {
        if (usingQueryMap_) return;
        const char* base = queryArena_.data();
        for (std::size_t i = 0; i < flatQueryCount_; ++i) {
            const auto& s = flatQueries_[i];
            query_[PooledString(std::string_view(base + s.nameOff, s.nameLen),
                                BlockMemPool::global())] =
                PooledString(std::string_view(base + s.valOff, s.valLen),
                             BlockMemPool::global());
        }
        flatQueryCount_ = 0;
        queryArena_.clear();
        usingQueryMap_ = true;
    }

    Method method_;
    static_assert(kFlatHeaderMaxCount <= UINT8_MAX && kFlatQueryMaxCount <= UINT8_MAX);
    std::uint8_t flatHeaderCount_ = 0, flatQueryCount_ = 0;
    bool usingHeaderMap_ = false, usingQueryMap_ = false;
    PooledString target_{BlockMemPool::global()};
    PooledString body_{BlockMemPool::global()};
    std::shared_ptr<PooledBuffer> binaryBody_;
    std::optional<std::string_view> borrowedBody_;
    std::shared_ptr<const void> borrowedBodyOwner_;
    PooledString remoteIp_{BlockMemPool::global()};
    PooledString headerArena_{BlockMemPool::global()};
    std::array<HeaderSlice, kFlatHeaderMaxCount> flatHeaders_{};
    PooledString queryArena_{BlockMemPool::global()};
    std::array<HeaderSlice, kFlatQueryMaxCount> flatQueries_{};
    PooledHashMap<PooledString, PooledString, std::hash<std::string_view>> headers_{
        BlockMemPool::global()};
    mutable PooledHashMap<PooledString, PooledString, std::hash<std::string_view>> query_{
        BlockMemPool::global()};
    PathParams params_;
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

    static Request acquire(Method method = Method::Get, std::string_view target = "/") {
        // Ensure global BlockMemPool is initialized before thread_local cache so destruction order is safe.
        (void)BlockMemPool::global();
        auto& tls = tlsCache();
        if (tls.empty()) {
            auto& g = globalPool();
            std::lock_guard<std::mutex> lock(g.mu);
            const std::size_t take = std::min(kBatchSize, g.items.size());
            for (std::size_t i = 0; i < take; ++i) {
                tls.push_back(std::move(g.items.back()));
                g.items.pop_back();
            }
        }
        if (!tls.empty()) {
            Request req = std::move(tls.back());
            tls.pop_back();
            // release() already discarded owners, fields and oversized buffers.
            req.setMethod(method);
            if (!target.empty()) req.target_ = target;
            return req;
        }
        return Request(method, target);
    }

    static void release(Request&& req) {
        (void)BlockMemPool::global();
        req.resetForReuse(Method::Get, {});
        auto& tls = tlsCache();
        if (tls.size() < kTlsMax) {
            tls.push_back(std::move(req));
            return;
        }
        auto& g = globalPool();
        std::lock_guard<std::mutex> lock(g.mu);
        if (g.items.size() < kGlobalMax) {
            g.items.push_back(std::move(req));
            const std::size_t flushCount = std::min(kBatchSize, tls.size());
            for (std::size_t i = 0; i < flushCount && g.items.size() < kGlobalMax; ++i) {
                g.items.push_back(std::move(tls.back()));
                tls.pop_back();
            }
        }
    }

private:
    struct GlobalPool {
        std::mutex mu;
        PooledVector<Request> items{BlockMemPool::global()};
    };

    static GlobalPool& globalPool() {
        static GlobalPool pool;
        return pool;
    }

    static PooledVector<Request>& tlsCache() {
        thread_local PooledVector<Request> cache{BlockMemPool::global()};
        return cache;
    }
};

// Small inline string used by Response: values <= 64 bytes stay in the
// Response object itself (no global BlockMemPool allocation per request);
// longer values fall back to a PooledString.
class InlineString64 {
public:
    static constexpr std::size_t kCapacity = 64;

    InlineString64() noexcept { storage_.buf[0] = '\0'; }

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
            len_ = static_cast<std::uint8_t>(text.size());
            if (!text.empty()) std::memcpy(storage_.buf, text.data(), len_);
            storage_.buf[len_] = '\0';
        } else {
            if (usingHeap_) {
                storage_.heap = text;
            } else {
                new (&storage_.heap) PooledString(text, BlockMemPool::global());
                usingHeap_ = true;
            }
            len_ = 0;
        }
    }

    void clear() noexcept {
        if (usingHeap_) {
            storage_.heap.~PooledString();
            usingHeap_ = false;
        }
        len_ = 0;
        storage_.buf[0] = '\0';
    }

    std::string_view view() const noexcept {
        return usingHeap_ ? storage_.heap.view()
                          : std::string_view(storage_.buf, static_cast<std::size_t>(len_));
    }

    void takePooled(PooledString&& value) {
        if (value.size() <= kCapacity) {
            assign(value.view());
            return;
        }
        clear();
        new (&storage_.heap) PooledString(std::move(value));
        usingHeap_ = true;
    }

    PooledString& materialize() {
        if (!usingHeap_) {
            PooledString temp(view(), BlockMemPool::global());
            new (&storage_.heap) PooledString(std::move(temp));
            usingHeap_ = true;
            len_ = 0;
        }
        return storage_.heap;
    }

private:
    void releaseHeap() noexcept {
        if (usingHeap_) {
            storage_.heap.~PooledString();
            usingHeap_ = false;
        }
    }

    void moveFrom(InlineString64&& other) noexcept {
        if (other.usingHeap_) {
            new (&storage_.heap) PooledString(std::move(other.storage_.heap));
            usingHeap_ = true;
            other.usingHeap_ = false;
            other.len_ = 0;
            other.storage_.buf[0] = '\0';
        } else {
            len_ = other.len_;
            std::memcpy(storage_.buf, other.storage_.buf, static_cast<std::size_t>(len_) + 1);
            usingHeap_ = false;
            other.len_ = 0;
            other.storage_.buf[0] = '\0';
        }
    }

    union Storage {
        Storage() noexcept {}
        ~Storage() noexcept {}
        char buf[kCapacity + 1];
        PooledString heap;
    } storage_;
    std::uint8_t len_ = 0;
    bool usingHeap_ = false;
};

class Response {
public:
    // 通用响应缓冲区头部预留字节数：JSON、gzip 压缩、Protobuf 等连续缓冲可在
    // 正文前预留此空间，发送时把 HTTP 响应头直接写入预留区并一次 send。
    static constexpr std::size_t kHeaderReserveBytes = 256;
    explicit Response(Status status = Status::Ok) : status_(status) {}

    Status status() const noexcept { return status_; }
    void setStatus(Status s) noexcept { status_ = s; }

    void setContentType(std::string_view type) {
        defaultContentType_ = false;
        contentType_.assign(type);
    }
    std::string_view contentType() const noexcept {
        return defaultContentType_ ? std::string_view("application/octet-stream") : contentType_.view();
    }

    void setCacheControl(std::string_view cacheControl) {
        defaultCacheControl_ = false;
        cacheControl_ = cacheControl;
    }
    std::string_view cacheControl() const noexcept {
        return defaultCacheControl_ ? std::string_view("no-store") : cacheControl_.view();
    }

    void setCookie(const Cookie& cookie) {
        PooledString serialized(BlockMemPool::threadLocal());
        cookie.serializeInto(serialized);
        setCookie_.assign(serialized.view());
    }
    void setRawCookie(std::string_view raw) { setCookie_ = raw; }
    std::string_view setCookieHeader() const noexcept { return setCookie_.view(); }

    bool permitsBody() const noexcept {
        return status_ != Status::NoContent && status_ != Status::NotModified;
    }
    std::size_t queuedBytes(bool includeBody = true) const noexcept {
        std::size_t bytes = (includeBody && permitsBody() ? body().size() : 0) +
                            setCookie_.size() + cacheControl_.size() + contentType_.view().size();
        for (const auto& [name, value] : extraHeaders_)
            bytes += name.size() + value.size() + 4;
        return bytes;
    }

    void addHeader(std::string_view name, std::string_view value) {
        extraHeaders_.emplace_back(PooledString(name, BlockMemPool::global()),
                                   PooledString(value, BlockMemPool::global()));
    }
    const PooledVector<std::pair<PooledString, PooledString>>& extraHeaders() const noexcept {
        return extraHeaders_;
    }

    void setBody(std::string_view text) {
        clearOwners();
        body_.assign(text);
    }
    void setPooledBody(PooledString&& body) {
        clearOwners();
        body_.takePooled(std::move(body));
    }
    // Adopt a pooled storage whose first kHeaderReserveBytes bytes are reserved
    // for response headers; the body starts at offset kHeaderReserveBytes.
    void setPooledBodyReservingHeader(PooledString&& storage) {
        clearOwners();
        const bool reserved = storage.size() >= kHeaderReserveBytes;
        body_.takePooled(std::move(storage));
        headerSpace_ = reserved;
    }
    void setSharedBody(std::shared_ptr<const PooledString> body) {
        clearOwners();
        body_.clear();
        sharedBody_ = std::move(body);
    }
    // Adopt an externally owned body buffer without copying. `view` must stay
    // valid while `owner` is alive.
    void setOwnedBody(Request::SharedBody body) {
        setOwnedBody(std::move(body.owner), body.view);
    }
    void setOwnedBody(std::shared_ptr<const void> owner, std::string_view view) {
        clearOwners();
        body_.clear();
        bodyOwner_ = std::move(owner);
        bodyOwnerView_ = view;
    }
#ifdef BH_HTTP_ENABLE_JSON
    // Move a serialized JSON buffer (already backed by a PooledString) into the
    // Response without copying.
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
    // Only the private, value-owned reserved buffer can be prefixed in place.
    // Returns a contiguous header+body view or empty when not applicable.
    std::string_view prefixHeader(std::string_view header) {
        if (!headerSpace_ || header.size() > kHeaderReserveBytes ||
            body_.view().size() < kHeaderReserveBytes)
            return {};
        auto& data = body_.materialize();
        auto* start = data.data() + kHeaderReserveBytes - header.size();
        if (!header.empty()) std::memcpy(start, header.data(), header.size());
        return {start, data.size() - kHeaderReserveBytes + header.size()};
    }
    // Backward-compatible alias for JSON callers.
    std::string_view prefixJson(std::string_view header) { return prefixHeader(header); }
    // Keep the reserved offset when transferring a large response to scatter/gather.
    PooledString takeStorage() {
        headerSpace_ = false;
        return std::move(body_.materialize());
    }
    PooledString takeJsonStorage() { return takeStorage(); }
    void sendFile(std::string_view path, std::size_t size, std::size_t offset = 0) {
        clearOwners();
        body_.clear();
        filePath_ = path;
        fileOffset_ = offset;
        fileSize_ = size;
    }

    std::string_view body() const noexcept {
        if (bodyOwner_) return bodyOwnerView_;
        if (headerSpace_ && body_.view().size() >= kHeaderReserveBytes)
            return body_.view().substr(kHeaderReserveBytes);
        return sharedBody_ ? sharedBody_->view() : body_.view();
    }
    PooledString& mutableBody() {
        filePath_.clear();
        fileOffset_ = fileSize_ = 0;
        if (bodyOwner_) {
            body_.assign(bodyOwnerView_);
            bodyOwner_.reset();
            bodyOwnerView_ = {};
        } else if (sharedBody_) {
            body_.assign(sharedBody_->view());
            sharedBody_.reset();
        }
        if (headerSpace_) {
            const auto view = body();
            body_.materialize().assign(view);
            headerSpace_ = false;
        }
        return body_.materialize();
    }
    const std::shared_ptr<const PooledString>& sharedBody() const noexcept { return sharedBody_; }
    const std::shared_ptr<const void>& bodyOwner() const noexcept { return bodyOwner_; }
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
        bh_net::json::Encoded bytes(value, YYJSON_WRITE_NOFLAG, BlockMemPool::global(),
                                    bh_net::json::Encoded::Layout::Http);
        if (!bytes) return Response::text(Status::InternalServerError, "JSON encoding failed");
        Response res(status);
        res.setContentType("application/json; charset=utf-8");
        res.setJsonBody(std::move(bytes));
        return res;
    }
#endif

private:
    void clearOwners() noexcept {
        filePath_.clear();
        fileOffset_ = fileSize_ = 0;
        headerSpace_ = false;
        bodyOwner_.reset();
        bodyOwnerView_ = {};
        sharedBody_.reset();
    }

    Status status_;
    InlineString64 body_;
    std::shared_ptr<const PooledString> sharedBody_;
    std::shared_ptr<const void> bodyOwner_;
    std::string_view bodyOwnerView_{};
    PooledString filePath_{BlockMemPool::global()};
    std::size_t fileOffset_ = 0;
    std::size_t fileSize_ = 0;
    InlineString64 contentType_;
    PooledString cacheControl_{BlockMemPool::global()};
    bool defaultContentType_ = true;
    bool defaultCacheControl_ = true;
    bool headerSpace_ = false;
    PooledString setCookie_{BlockMemPool::global()};
    PooledVector<std::pair<PooledString, PooledString>> extraHeaders_{BlockMemPool::global()};
};

}  // namespace bh_http
