#pragma once

#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/HPContainer/PooledBuffer.hpp>
#include <cstddef>
#include <cstdint>
#include <fstream>

#ifdef __APPLE__
#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#endif

namespace bh_http::detail {
// Called only from BlockingPool. On failure no uninitialized byte is exposed.
inline bool readFileChunk(const PooledString& path, std::size_t offset, std::size_t count,
                          bool noCache, PooledBuffer& out) {
    out.clear();
#ifdef __APPLE__
    if (noCache) {
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) return false;
        struct Close { int fd; ~Close() { ::close(fd); } } close{fd};
        if (::fcntl(fd, F_NOCACHE, 1) < 0) return false;
        out.resizeForOverwrite(count);
        std::size_t read = 0;
        while (read < count) {
            const auto n = ::pread(fd, out.data() + read, count - read,
                                   static_cast<off_t>(offset + read));
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) { out.clear(); return false; }
            read += static_cast<std::size_t>(n);
        }
        return true;
    }
#else
    if (noCache) return false;
#endif
    std::ifstream file(path.c_str(), std::ios::binary);
    if (!file || !file.seekg(static_cast<std::streamoff>(offset))) return false;
    out.resizeForOverwrite(count);
    if (!file.read(reinterpret_cast<char*>(out.data()), static_cast<std::streamsize>(count))) {
        out.clear();
        return false;
    }
    return true;
}
} // namespace bh_http::detail
