#include "FileRead.hpp"
#include <fstream>
#include <stdexcept>

namespace {
struct TempFile {
    char path[MAX_PATH]{};
    explicit TempFile(const char* data) {
        char dir[MAX_PATH]{};
        auto n = GetTempPathA(MAX_PATH, dir);
        if (!n || n >= MAX_PATH || !GetTempFileNameA(dir, "bhf", 0, path))
            throw std::runtime_error("temporary file creation failed");
        std::ofstream(path, std::ios::binary) << data;
    }
    ~TempFile() { if (*path) DeleteFileA(path); }
};
}

int main() {
    using bh_http::detail::ResponseFile;
    TempFile path("AAAA"), replacement("BBBB");
    PooledBuffer out;
    {
        ResponseFile first;
        if (!first.read(path.path, 0, 2, false, out, 4) || out.view() != "AA") return 1;
        if (!MoveFileExA(replacement.path, path.path, MOVEFILE_REPLACE_EXISTING)) return 2;
        replacement.path[0] = 0;
        if (!first.read(path.path, 2, 2, false, out, 2) || out.view() != "AA") return 3;
        ResponseFile second;
        if (!second.read(path.path, 0, 4, false, out, 4) || out.view() != "BBBB") return 4;
        if (second.read(path.path, SIZE_MAX, 1, false, out, 1) || !out.empty()) return 5;
    }
    return ResponseFile::handles() ? 6 : 0;
}
