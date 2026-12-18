#pragma once

#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <yyjson.h>

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <string_view>
#include <utility>

namespace bh_net::json {

namespace detail {

struct alignas(std::max_align_t) PoolHeader {
    BlockMemPool::ByteBlock block;
    std::size_t size = 0;
};

inline void* poolMalloc(void* ctx, std::size_t size) noexcept {
    if (!ctx || size == 0 || size > std::numeric_limits<std::size_t>::max() - sizeof(PoolHeader)) {
        return nullptr;
    }
    try {
        auto block = static_cast<BlockMemPool*>(ctx)->allocate(sizeof(PoolHeader) + size);
        auto* header = new (block.data()) PoolHeader{std::move(block), size};
        return header + 1;
    } catch (...) {
        return nullptr;
    }
}

inline void poolFree(void* /*ctx*/, void* ptr) noexcept {
    if (!ptr) return;
    auto* header = reinterpret_cast<PoolHeader*>(
        static_cast<unsigned char*>(ptr) - sizeof(PoolHeader));
    auto block = std::move(header->block);
    header->~PoolHeader();
}

inline void* poolRealloc(void* ctx, void* ptr, std::size_t oldSize, std::size_t size) noexcept {
    if (!ptr) return poolMalloc(ctx, size);
    if (size == 0) {
        poolFree(ctx, ptr);
        return nullptr;
    }
    if (size > std::numeric_limits<std::size_t>::max() - sizeof(PoolHeader)) {
        return nullptr;
    }
    auto* header = reinterpret_cast<PoolHeader*>(
        static_cast<unsigned char*>(ptr) - sizeof(PoolHeader));
    if (sizeof(PoolHeader) + size <= header->block.byte_capacity()) {
        header->size = size;
        return ptr;
    }
    void* next = poolMalloc(ctx, size);
    if (!next) return nullptr;
    const std::size_t copyBytes = std::min(oldSize ? oldSize : header->size, size);
    std::memcpy(next, ptr, copyBytes);
    poolFree(ctx, ptr);
    return next;
}

} // namespace detail

inline yyjson_alc allocator(BlockMemPool& pool = BlockMemPool::global()) noexcept {
    return yyjson_alc{detail::poolMalloc, detail::poolRealloc, detail::poolFree, &pool};
}

inline yyjson_alc threadLocalAllocator() noexcept {
    return allocator(BlockMemPool::threadLocal());
}

// Parsed documents own their strings. A null document signals invalid input;
// a valid JSON null has a non-null document and a YYJSON_TYPE_NULL root.
struct FreeDoc { void operator()(yyjson_doc* p) const noexcept { yyjson_doc_free(p); } };
struct FreeMutable { void operator()(yyjson_mut_doc* p) const noexcept { yyjson_mut_doc_free(p); } };
struct FreeBuffer { void operator()(char* p) const noexcept { detail::poolFree(nullptr, p); } };
using Document = std::unique_ptr<yyjson_doc, FreeDoc>;
using MutableDocument = std::unique_ptr<yyjson_mut_doc, FreeMutable>;

inline Document parse(std::string_view data, BlockMemPool& pool = BlockMemPool::global()) {
    if (data.empty()) return {};
    const auto alc = allocator(pool);
    return Document(yyjson_read_opts(
        const_cast<char*>(data.data()), data.size(), YYJSON_READ_NOFLAG, &alc, nullptr));
}

inline MutableDocument makeMutable(BlockMemPool& pool = BlockMemPool::global()) {
    const auto alc = allocator(pool);
    return MutableDocument(yyjson_mut_doc_new(&alc));
}

// The writer buffer lives until the synchronous consumer copies or frames it.
class Encoded {
    std::size_t size_ = 0;
    std::unique_ptr<char, FreeBuffer> data_;

    static char* writeVal(const yyjson_val* value, yyjson_write_flag flags,
                          BlockMemPool& pool, std::size_t* len) noexcept {
        const auto alc = allocator(pool);
        return yyjson_val_write_opts(value, flags, &alc, len, nullptr);
    }

    static char* writeMutVal(const yyjson_mut_val* value, yyjson_write_flag flags,
                             BlockMemPool& pool, std::size_t* len) noexcept {
        const auto alc = allocator(pool);
        return yyjson_mut_val_write_opts(value, flags, &alc, len, nullptr);
    }

    static char* writeMutDoc(const yyjson_mut_doc* doc, yyjson_write_flag flags,
                             BlockMemPool& pool, std::size_t* len) noexcept {
        const auto alc = allocator(pool);
        return yyjson_mut_write_opts(doc, flags, &alc, len, nullptr);
    }

public:
    explicit Encoded(const yyjson_val* value,
                     yyjson_write_flag flags = YYJSON_WRITE_NOFLAG,
                     BlockMemPool& pool = BlockMemPool::threadLocal())
        : data_(writeVal(value, flags, pool, &size_)) {}
    explicit Encoded(const yyjson_mut_val* value,
                     yyjson_write_flag flags = YYJSON_WRITE_NOFLAG,
                     BlockMemPool& pool = BlockMemPool::threadLocal())
        : data_(writeMutVal(value, flags, pool, &size_)) {}
    explicit Encoded(const yyjson_mut_doc* doc,
                     yyjson_write_flag flags = YYJSON_WRITE_NOFLAG,
                     BlockMemPool& pool = BlockMemPool::threadLocal())
        : data_(writeMutDoc(doc, flags, pool, &size_)) {}
    explicit operator bool() const noexcept { return data_ != nullptr; }
    std::string_view view() const noexcept { return data_ ? std::string_view(data_.get(), size_) : std::string_view{}; }
};

} // namespace bh_net::json
