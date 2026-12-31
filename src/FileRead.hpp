#pragma once
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/HPContainer/PooledBuffer.hpp>
#include <atomic>
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdint>
#include <limits>
#ifdef _WIN32
#include <windows.h>
#else
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace bh_http::detail {
// One sequential worker at a time. The task owns the stream until completion.
class ResponseFile {
    static inline std::atomic<size_t> active{};
    std::uint64_t size_ = 0;
#ifdef _WIN32
    HANDLE file = INVALID_HANDLE_VALUE;
#else
    std::FILE* file = nullptr;
#endif
public:
    ResponseFile() = default;
    ResponseFile(const ResponseFile&) = delete;
    ~ResponseFile() {
#ifdef _WIN32
        if (file != INVALID_HANDLE_VALUE) { CloseHandle(file); --active; }
#else
        if (file) { std::fclose(file); --active; }
#endif
    }
    static size_t handles() noexcept { return active.load(); }

    bool read(std::string_view path, size_t offset, size_t count, bool noCache,
              PooledBuffer& out, size_t remaining) {
        out.clear();
#ifdef _WIN32
        if (noCache) return false;
        if (file == INVALID_HANDLE_VALUE) {
#else
        if (!file) {
#endif
            PooledString name(path, BlockMemPool::threadLocal());
            if (active.fetch_add(1) >= 256) { --active; return false; }
#ifdef _WIN32
            // Allow the path to be replaced while this response reads the old file.
            file = CreateFileA(name.c_str(), GENERIC_READ,
                               FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                               nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
            if (file == INVALID_HANDLE_VALUE) { --active; return false; }
            LARGE_INTEGER end{};
            if (!GetFileSizeEx(file, &end) || end.QuadPart < 0) return false;
            size_ = static_cast<std::uint64_t>(end.QuadPart);
#else
            do { file = std::fopen(name.c_str(), "rb"); } while (!file && errno == EINTR);
            if (!file) { --active; return false; }
            struct stat st{};
            if (fstat(fileno(file), &st) || !S_ISREG(st.st_mode) || st.st_size < 0) return false;
            size_ = static_cast<std::uint64_t>(st.st_size);
#ifdef __APPLE__
            if (noCache && ::fcntl(fileno(file), F_NOCACHE, 1) < 0) return false;
#else
            if (noCache) return false;
#endif
#endif
        }
#ifdef _WIN32
        LARGE_INTEGER pos{};
        if (offset > size_) return false;
        pos.QuadPart = static_cast<LONGLONG>(offset);
        if (!SetFilePointerEx(file, pos, nullptr, FILE_BEGIN)) return false;
#endif
        if (offset > size_ || remaining > size_ - offset ||
            count > remaining) return false;
        out.resizeForOverwrite(count);
        for (size_t done = 0; done < count;) {
#ifdef _WIN32
            DWORD n = 0;
            const auto len = static_cast<DWORD>(std::min<size_t>(count - done, MAXDWORD));
            if (!ReadFile(file, out.data() + done, len, &n, nullptr)) n = 0;
#else
            auto n = ::pread(fileno(file), out.data() + done, count - done, offset + done);
            if (n < 0 && errno == EINTR) continue;
#endif
            if (n <= 0) { out.clear(); return false; }
            done += static_cast<size_t>(n);
        }
        return true;
    }
};

// [0, submitted) remains pinned for retransmission. Moving a PooledBuffer
// transfers its allocation without relocating the data passed to nghttp3.
template<size_t N>
struct FileWindow {
    ResponseFile file;
    PooledBuffer blocks[N];
    size_t slots = 1, ready = 0, submitted = 0, consumed = 0, loaded = 0;
    bool reading = false, deferred = false;

    template<class Reserve>
    bool acquireSlot(Reserve reserve) {
        if (ready < slots) return true;
        if (slots == N || !reserve()) return false;
        ++slots;
        return true;
    }
    bool acknowledge(uint64_t bytes) {
        while (bytes) {
            if (!submitted) return false;
            auto n = std::min<uint64_t>(bytes, blocks[0].size() - consumed);
            bytes -= n;
            consumed += n;
            if (consumed != blocks[0].size()) break;
            consumed = 0;
            --submitted;
            --ready;
            blocks[0].clear();
            std::rotate(blocks, blocks + 1, blocks + ready + 1);
        }
        return true;
    }
};
} // namespace bh_http::detail
