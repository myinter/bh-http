#pragma once
#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <cstddef>
#include <algorithm>
#include <cstring>
#include <limits>
#include <new>

namespace bh_http::detail {
// Protocol callbacks may release memory on a different thread.
struct alignas(std::max_align_t) ProtocolBlock {
    BlockMemPool::ByteBlock storage;
    std::size_t size;
};

inline std::size_t protocolCapacity(const void* ptr) noexcept {
    if (!ptr) return 0;
    auto* header = static_cast<const ProtocolBlock*>(ptr) - 1;
    return header->storage.byte_capacity();
}

inline void* protocolAllocate(std::size_t size, void*) noexcept {
    if (size > std::numeric_limits<std::size_t>::max() - sizeof(ProtocolBlock)) return nullptr;
    try {
        auto block = BlockMemPool::global().allocateAligned(sizeof(ProtocolBlock) + size, alignof(ProtocolBlock));
        auto* header = new (block.data()) ProtocolBlock{std::move(block), size};
        return header + 1;
    } catch (...) { return nullptr; }
}
inline void protocolFree(void* ptr, void*) noexcept {
    if (!ptr) return;
    auto* header = static_cast<ProtocolBlock*>(ptr) - 1;
    auto block = std::move(header->storage);
    header->~ProtocolBlock();
}
inline void* protocolCalloc(std::size_t count, std::size_t size, void* ctx) noexcept {
    if (size && count > std::numeric_limits<std::size_t>::max() / size) return nullptr;
    auto* p = protocolAllocate(count * size, ctx);
    if (p) std::memset(p, 0, count * size);
    return p;
}
inline void* protocolResize(void* ptr, std::size_t size, void* ctx) noexcept {
    if (!ptr) return protocolAllocate(size, ctx);
    if (!size) { protocolFree(ptr, ctx); return nullptr; }
    auto* old = static_cast<ProtocolBlock*>(ptr) - 1;
    const auto capacity = old->storage.byte_capacity() - sizeof(ProtocolBlock);
    if (size <= capacity && !(capacity >= 65536 && size <= capacity / 4)) {
        old->size = size;
        return ptr;
    }
    auto* next = protocolAllocate(size, ctx);
    if (!next) {
        if (size <= old->size) { old->size = size; return ptr; }
        return nullptr;
    }
    std::memcpy(next, ptr, std::min(old->size, size));
    protocolFree(ptr, ctx);
    return next;
}
} // namespace bh_http::detail
