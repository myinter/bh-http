#include <trantor/utils/MsgBuffer.h>
#include "bench_stats.h"
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <ctime>
#include <iostream>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>

int main(int argc, char **argv)
{
    if (argc != 4) return 2;
    const size_t size = std::stoul(argv[1]);
    const size_t iterations = std::stoul(argv[2]);
    const bool reuse = std::stoi(argv[3]);
    int fd[2];
    if (!size || size > 16384 || socketpair(AF_UNIX, SOCK_STREAM, 0, fd)) return 2;
    // The writer and reader share a thread; the whole sample must fit before
    // the first read. Darwin's default Unix socket buffer can be smaller.
    int socketBytes = 256 * 1024;
    if (setsockopt(fd[0], SOL_SOCKET, SO_SNDBUF, &socketBytes, sizeof(socketBytes)) ||
        setsockopt(fd[1], SOL_SOCKET, SO_RCVBUF, &socketBytes, sizeof(socketBytes))) return 2;
    const std::string payload(size, 'x');
    auto persistent = trantor::MsgBuffer(1016, trantor::MsgBuffer::LazyInit{});
    size_t retained = 0;
    const auto cpuStart = std::clock();
    const auto start = std::chrono::steady_clock::now();
    for (size_t i = 0; i < iterations; ++i)
    {
        auto fresh = trantor::MsgBuffer(1016, trantor::MsgBuffer::LazyInit{});
        auto &buffer = reuse ? persistent : fresh;
        size_t sent = 0;
        while (sent < size)
        {
            auto n = ::write(fd[0], payload.data() + sent, size - sent);
            if (n <= 0) throw std::runtime_error("write");
            sent += static_cast<size_t>(n);
        }
        while (buffer.readableBytes() < size)
        {
            int error = 0;
            ++benchStats.reads;
            auto n = buffer.readFd(fd[1], &error);
            if (n <= 0) throw std::runtime_error("read");
        }
        if (buffer.readableBytes() != size || std::memcmp(buffer.peek(), payload.data(), size))
            throw std::runtime_error("payload mismatch");
        buffer.retrieveAll();
        retained = buffer.readableBytes() + buffer.writableBytes();
    }
    const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    const double cpu = double(std::clock() - cpuStart) / CLOCKS_PER_SEC;
    close(fd[0]);
    close(fd[1]);
    std::cout << "{\"wall_ns\":" << elapsed * 1e9 / iterations
              << ",\"cpu_ns\":" << cpu * 1e9 / iterations
              << ",\"reads\":" << benchStats.reads
              << ",\"allocations\":" << benchStats.allocations
              << ",\"allocated_bytes\":" << benchStats.allocated
              << ",\"copied_bytes\":" << benchStats.copied
              << ",\"retained_payload_capacity\":" << retained << "}\n";
}
