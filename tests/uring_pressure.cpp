#include <trantor/net/TcpServer.h>
#include <trantor/net/EventLoop.h>
#include <trantor/utils/MsgBuffer.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace
{
constexpr unsigned connections = 2304;
void check(bool ok, const char *message)
{
    if (!ok) throw std::runtime_error(message);
}
int connectTo(const sockaddr_in &addr)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    check(fd >= 0, "socket");
    timeval timeout{20, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    if (connect(fd, reinterpret_cast<const sockaddr *>(&addr), sizeof(addr)))
    {
        close(fd);
        throw std::runtime_error("connect");
    }
    return fd;
}
void sendByte(int fd, char c)
{
    check(send(fd, &c, 1, MSG_NOSIGNAL) == 1, "send");
}
std::string receive(int fd, size_t size)
{
    std::string data(size, '\0');
    size_t pos = 0;
    while (pos < size)
    {
        auto n = recv(fd, data.data() + pos, size - pos, 0);
        check(n > 0, "receive");
        pos += static_cast<size_t>(n);
    }
    return data;
}
}

int main(int argc, char **argv)
{
    using namespace trantor;
    const bool largeOnly = argc == 2 && std::string_view(argv[1]) == "--large-only";
    const unsigned largeRequests = largeOnly ? 5000 : 100;
    rlimit limit{};
    if (getrlimit(RLIMIT_NOFILE, &limit)) return 77;
    const rlim_t needed = largeOnly ? 128 : connections * 2 + 128;
    if (limit.rlim_max < needed) return 77;
    if (limit.rlim_cur < needed)
    {
        limit.rlim_cur = needed;
        if (setrlimit(RLIMIT_NOFILE, &limit)) return 77;
    }
    EventLoop loop;
    TcpServer server(&loop, InetAddress("127.0.0.1", 0), "uring-pressure");
    server.setIoUring(true);
    std::mutex mutex;
    std::condition_variable cv;
    unsigned accepted = 0;
    unsigned largeCallbacks = 0;
    bool ready = false, sent = false;
    server.setConnectionCallback([&](const TcpConnectionPtr &conn) {
        if (!conn->connected()) return;
        if (!largeOnly && ++accepted == connections)
        {
            // Hold the loop while all peers become readable, so more
            // receives compete for buffers than the provided ring holds.
            std::unique_lock lock(mutex);
            ready = true;
            cv.notify_one();
            cv.wait_for(lock, std::chrono::seconds(30), [&] { return sent; });
        }
    });
    server.setBorrowedReceiveCallback([&](TcpConnection &conn, MsgBuffer *buf) {
        while (buf->readableBytes())
        {
            char command = *buf->peek();
            if (command == 'r')
            {
                ++largeCallbacks;
                if (buf->readableBytes() < 3000) return;
                buf->retrieve(3000);
                conn.send("R", 1);
                continue;
            }
            buf->retrieve(1);
            if (command == 'x') conn.send(&command, 1);
            else if (command == 'h')
            {
                conn.sendHeaderAndBody("H:", std::make_shared<int>(1), {});
                conn.send("!", 1);
            }
            else if (command == 'u' || command == 's' || command == 'l' || command == 'v' || command == 'e')
            {
                auto header = std::make_shared<MsgBuffer>();
                header->append("discarded prefix");
                const std::string head = command == 'e' ? "" :
                    std::string(command == 'l' || command == 'v' ? 400 : 180, 'H');
                header->append(head);
                header->retrieve(16);
                auto body = std::make_shared<std::string>(96 * 1024, 'B');
                if (command == 's' || command == 'v')
                {
                    conn.sendBuffers(header, body, *body);
                    check(header->readableBytes() == 0, "shared header consumed");
                }
                else
                    conn.sendBuffers(std::move(header), body, *body);
                body.reset();
                conn.send("!", 1);
            }
            else if (command == 'o' || command == 'm' || command == 'b')
            {
                auto body = std::make_shared<std::string>(96 * 1024, 'B');
                MsgBuffer owned;
                std::string payload(70 * 1024, 'M');
                owned.append(payload.data(), payload.size());
                if (command == 'b')
                {
                    auto header = std::make_shared<MsgBuffer>();
                    header->append("H:", 2);
                    conn.sendBuffers(header, body, *body);
                    conn.send(std::move(owned));
                }
                else if (command == 'o')
                {
                    conn.sendHeaderAndBody("H:", body, *body);
                    conn.send(std::move(owned));
                }
                else
                {
                    conn.send(std::move(owned));
                    conn.sendHeaderAndBody("H:", body, *body);
                }
                body.reset();
                conn.send("!", 1);
            }
        }
    });
    server.start();
    if (!loop.tryIoUring()) return 77;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server.address().toPort());
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    std::exception_ptr failure;
    const auto start = std::chrono::steady_clock::now();
    std::thread client([&] {
        std::vector<int> fds;
        try
        {
            if (!largeOnly)
            {
                for (unsigned i = 0; i < connections; ++i) fds.push_back(connectTo(addr));
                {
                    std::unique_lock lock(mutex);
                    check(cv.wait_for(lock, std::chrono::seconds(30), [&] { return ready; }), "accept timeout");
                    for (int fd : fds) sendByte(fd, 'x');
                    sent = true;
                    cv.notify_one();
                }
                for (int fd : fds) check(receive(fd, 1) == "x", "pressure echo");
                for (int fd : fds) close(fd);
                fds.clear();
            }
            for (char command : {'o', 'm', 'b'})
            {
                int fd = connectTo(addr);
                fds.push_back(fd);
                sendByte(fd, command);
                shutdown(fd, SHUT_WR);
                const std::string header = "H:" + std::string(96 * 1024, 'B');
                const std::string memory(70 * 1024, 'M');
                const auto expected = (command != 'm' ? header + memory : memory + header) + "!";
                check(receive(fd, expected.size()) == expected, "ordered owned send");
                close(fd);
                fds.clear();
            }
            {
                int fd = connectTo(addr);
                fds.push_back(fd);
                sendByte(fd, 'h');
                check(receive(fd, 3) == "H:!", "header-only send");
                close(fd);
                fds.clear();
            }
            for (char command : {'u', 's', 'l', 'v', 'e'})
            {
                int fd = connectTo(addr);
                fds.push_back(fd);
                sendByte(fd, command);
                shutdown(fd, SHUT_WR);
                const std::string head = command == 'e' ? "" :
                    std::string(command == 'l' || command == 'v' ? 400 : 180, 'H');
                const auto expected = head + std::string(96 * 1024, 'B') + "!";
                check(receive(fd, expected.size()) == expected, "transferred or shared header");
                close(fd);
                fds.clear();
            }
            int fd = connectTo(addr);
            fds.push_back(fd);
            int one = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            const std::string request(3000, 'r');
            for (unsigned i = 0; i < largeRequests; ++i)
            {
                size_t pos = 0;
                while (pos < request.size())
                {
                    auto n = send(fd, request.data() + pos, request.size() - pos, MSG_NOSIGNAL);
                    check(n > 0, "large request send");
                    pos += static_cast<size_t>(n);
                }
                check(receive(fd, 1) == "R", "large request reply");
            }
            close(fd);
            fds.clear();
        }
        catch (...) { failure = std::current_exception(); }
        for (int fd : fds) close(fd);
        loop.queueInLoop([&] { server.stop(); loop.quit(); });
    });
    loop.loop();
    client.join();
    const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    const double cpu = usage.ru_utime.tv_sec + usage.ru_stime.tv_sec +
        (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1000000.0;
    std::cout << "3000-byte request callbacks: " << largeCallbacks << " / " << largeRequests
              << " requests; wall=" << elapsed << "s, process CPU=" << cpu << "s\n";
    if (failure)
    {
        try { std::rethrow_exception(failure); }
        catch (const std::exception &e) { std::cerr << e.what() << '\n'; }
        return 1;
    }
}
