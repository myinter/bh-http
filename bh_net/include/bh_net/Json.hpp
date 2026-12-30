#pragma once

#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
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

// Serialized JSON buffer backed directly by a PooledString. The writer uses a
// PooledString-aware yyjson allocator so no temporary heap/ByteBlock buffer or
// Response body copy is needed: an Encoded can be released/moved into
// Response::setPooledBody (or Response::setJsonBody) zero-copy.
// 序列化结果直接存放在 PooledString 中（yyjson 分配器直写），可零拷贝移入
// Response::setPooledBody / setJsonBody，避免中间的临时缓冲与一次拷贝。
class Encoded {
public:
    enum class Layout { Body, Http };
    static constexpr std::size_t headerCapacity = 256;
private:
    // One global-pool allocation can be returned by a completed inline
    // HTTPS send. Moving it out makes nested encodes independent.
    static PooledString& httpSpare() noexcept {
        static thread_local PooledString spare(BlockMemPool::global());
        return spare;
    }

    struct PooledWriter {
        PooledString* out;
        std::size_t offset;

        char* resize(std::size_t size) {
            if (size >= std::numeric_limits<std::size_t>::max() - offset) return nullptr;
            out->resizeForOverwrite(size + offset);
            return out->data() + offset;
        }
    };

    static void* writerMalloc(void* ctx, std::size_t size) noexcept {
        auto* writer = static_cast<PooledWriter*>(ctx);
        if (!writer || !writer->out || size == 0) return nullptr;
        try {
            writer->out->clear();
            return writer->resize(size);
        } catch (...) {
            return nullptr;
        }
    }

    static void* writerRealloc(void* ctx, void* ptr, std::size_t oldSize,
                               std::size_t size) noexcept {
        auto* writer = static_cast<PooledWriter*>(ctx);
        if (!writer || !writer->out) return nullptr;
        if (!ptr) return writerMalloc(ctx, size);
        if (size == 0) {
            writer->out->clear();
            return nullptr;
        }
        if (ptr != writer->out->data() + writer->offset) return nullptr;
        try {
            // Keep the previous buffer bytes intact up to oldSize; yyjson moves its
            // writer context to the tail after a successful realloc.
            (void)oldSize;
            return writer->resize(size);
        } catch (...) {
            return nullptr;
        }
    }

    static void writerFree(void* ctx, void* ptr) noexcept {
        auto* writer = static_cast<PooledWriter*>(ctx);
        if (writer && writer->out && ptr == writer->out->data() + writer->offset) {
            writer->out->clear();
        }
    }

    template <typename WriteFn>
    void encode(WriteFn&& writeFn) noexcept {
        if (http_ && &data_.memoryPool() == &BlockMemPool::global()) {
            auto& spare = httpSpare();
            if (!spare.isInline()) data_ = std::move(spare);
        }
        PooledWriter writer{&data_, http_ ? headerCapacity : 0};
        yyjson_alc alc{writerMalloc, writerRealloc, writerFree, &writer};
        std::size_t len = 0;
        char* result = nullptr;
        try {
            result = writeFn(&alc, &len);
        } catch (...) {
            result = nullptr;
        }
        if (result != nullptr && result == data_.data() + writer.offset) {
            data_.resize(len + writer.offset);
            if (http_) std::memset(data_.data(), 0, headerCapacity);
            valid_ = true;
        } else {
            data_.clear();
            valid_ = false;
        }
    }

public:
    explicit Encoded(const yyjson_val* value,
                     yyjson_write_flag flags = YYJSON_WRITE_NOFLAG,
                     BlockMemPool& pool = BlockMemPool::global(),
                     Layout layout = Layout::Body)
        : data_(pool), http_(layout == Layout::Http) {
        encode([&](yyjson_alc* alc, std::size_t* len) {
            return yyjson_val_write_opts(value, flags, alc, len, nullptr);
        });
    }
    explicit Encoded(const yyjson_mut_val* value,
                     yyjson_write_flag flags = YYJSON_WRITE_NOFLAG,
                     BlockMemPool& pool = BlockMemPool::global(),
                     Layout layout = Layout::Body)
        : data_(pool), http_(layout == Layout::Http) {
        encode([&](yyjson_alc* alc, std::size_t* len) {
            return yyjson_mut_val_write_opts(value, flags, alc, len, nullptr);
        });
    }
    explicit Encoded(const yyjson_mut_doc* doc,
                     yyjson_write_flag flags = YYJSON_WRITE_NOFLAG,
                     BlockMemPool& pool = BlockMemPool::global(),
                     Layout layout = Layout::Body)
        : data_(pool), http_(layout == Layout::Http) {
        encode([&](yyjson_alc* alc, std::size_t* len) {
            return yyjson_mut_write_opts(doc, flags, alc, len, nullptr);
        });
    }
    Encoded(const Encoded&) = delete;
    Encoded& operator=(const Encoded&) = delete;
    Encoded(Encoded&& other) noexcept
        : data_(std::move(other.data_)), http_(other.http_), valid_(std::exchange(other.valid_, false)) {}
    Encoded& operator=(Encoded&& other) noexcept {
        if (this != &other) {
            data_ = std::move(other.data_);
            http_ = other.http_;
            valid_ = std::exchange(other.valid_, false);
        }
        return *this;
    }

    explicit operator bool() const noexcept { return valid_; }
    std::string_view view() const noexcept {
        return valid_ ? data_.view().substr(http_ ? headerCapacity : 0) : std::string_view{};
    }
    static void recycleHttpStorage(PooledString&& storage) noexcept {
        if (&storage.memoryPool() != &BlockMemPool::global() ||
            storage.capacity() >= 65536 || storage.isInline()) return;
        auto& spare = httpSpare();
        if (spare.capacity() >= storage.capacity()) return;
        storage.clear();
        spare = std::move(storage);
    }
    bool hasHeaderSpace() const noexcept { return valid_ && http_; }
    PooledString release() noexcept {
        if (hasHeaderSpace()) data_.assign(view());
        return releaseStorage();
    }
    // Includes the reserved prefix for Layout::Http.
    PooledString releaseStorage() noexcept {
        valid_ = false;
        return std::move(data_);
    }
private:
    PooledString data_;
    bool http_ = false;
    bool valid_ = false;
};

} // namespace bh_net::json
