#pragma once

#include <BHCppHPToolKit/HPContainer/PooledBuffer.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/Memory/ThreadScratch.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace bh_http::detail {

// Used only while submitting a request to the codec. The codec copies the
// authority before returning, so the buffer stays on the calling thread.
inline PooledString requestAuthority(std::string_view host, std::uint16_t port) {
    PooledString authority(BlockMemPool::threadLocal());
    authority.reserve(host.size() + 6);
    authority.append(host);
    authority.push_back(':');
    authority.appendNumber(port);
    return authority;
}

inline void trimPooledString(PooledString &value, std::size_t maxCapacity) noexcept {
    // capacity excludes the trailing NUL. acquire() clears retained strings.
    if (value.capacity() >= maxCapacity) {
        PooledString empty(BlockMemPool::threadLocal());
        std::swap(value, empty);
    }
}

// 仅在需要 URL Decode / 超长 Header 小写转换 / Cookie 合并时租借。
struct HttpParserScratch {
    PooledString queryKey{BlockMemPool::threadLocal()};
    PooledString queryValue{BlockMemPool::threadLocal()};
    PooledString lowerHeader{BlockMemPool::threadLocal()};
    PooledString cookieJoin{BlockMemPool::threadLocal()};

    void clear() noexcept {
        queryKey.clear();
        queryValue.clear();
        lowerHeader.clear();
        cookieJoin.clear();
    }
    void trim() noexcept {
        trimPooledString(queryKey, 8 * 1024);
        trimPooledString(queryValue, 8 * 1024);
        trimPooledString(lowerHeader, 4 * 1024);
        trimPooledString(cookieJoin, 8 * 1024);
    }
};

// WebSocket 客户端发送帧的 Mask 编码工作区（同步 send 调用内使用）。
struct WebSocketClientScratch {
    PooledBuffer frame{BlockMemPool::threadLocal()};

    void clear() noexcept { frame.clear(); }
    void trim() noexcept {
        if (frame.capacity() > 64 * 1024)
            frame = PooledBuffer(BlockMemPool::threadLocal());
    }
};

// HTTP/1 响应写出时 TLS 记录合并工作区。
struct HttpWriteScratch {
    std::array<char, 16384> tlsRecord{};

    void clear() noexcept {}
    void trim() noexcept {}
};

}  // namespace bh_http::detail
