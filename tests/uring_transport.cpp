#include "../third_party/trantor/trantor/net/inner/uring/IoUringContext.h"
#include <trantor/net/TcpServer.h>
#include <trantor/net/EventLoop.h>
#include <trantor/utils/MsgBuffer.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/epoll.h>
#include <unistd.h>
#include <array>
#include <chrono>
#include <cstring>
#include <stdexcept>
#include <thread>
#include <iostream>

namespace
{
void check(bool ok, const char *what)
{
    if (!ok) throw std::runtime_error(what);
}

// Leave the target attached until dispatch returns, matching deferred
// connection destruction after a fatal send completion.
bool checkFatalSend()
{
    const int epoll = epoll_create1(EPOLL_CLOEXEC);
    check(epoll >= 0, "epoll create");
    auto context = trantor::IoUringContext::create(epoll);
    if (!context) { close(epoll); return false; }
    int pair[2];
    check(socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, pair) == 0,
          "socketpair");
    struct Result
    {
        trantor::IoUringSlot *slot{};
        unsigned calls{}, writableCalls{};
        int error{};
        bool sending{};
    } result;
    result.slot = context->attach(pair[0], &result,
        [](void *target, trantor::IoUringSlot::Event event, int error,
           BlockMemPool::ByteBlock *) {
            auto &r = *static_cast<Result *>(target);
            if (event == trantor::IoUringSlot::Event::Writable) { ++r.writableCalls; return; }
            if (event != trantor::IoUringSlot::Event::Sent) return;
            ++r.calls;
            r.error = error;
            r.sending = r.slot->sending();
        });
    if (!result.slot)
    {
        close(pair[0]); close(pair[1]); context->shutdown(); close(epoll);
        return false;
    }
    close(pair[1]);
    result.slot->send("failed send", {});
    result.slot->update(false, true);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (!result.calls && std::chrono::steady_clock::now() < deadline)
    {
        context->wait(100000000);
        context->dispatch();
    }
    if (result.calls)
    {
        context->wait(50000000);
        context->dispatch();
    }
    result.slot->detach();
    context->shutdown();
    close(epoll);
    check(result.calls == 1 && result.error < 0, "missing fatal send completion");
    check(!result.sending, "fatal send retained state for resubmission");
    check(result.writableCalls == 0, "fatal send rearmed writable polling");
    return true;
}
}

int main(int argc, char **argv)
{
    using namespace trantor;
    const bool fallback = argc == 2 && std::string_view(argv[1]) == "--fallback";
    if (!fallback && !checkFatalSend()) return 77;
    EventLoop loop;
    TcpServer server(&loop, InetAddress("127.0.0.1", 0), "uring-test");
    server.setIoUring(true);
    unsigned replies = 0, writeCompletions = 0;
    server.setConnectionCallback([&](const TcpConnectionPtr &conn) {
        if (!conn->connected()) return;
        if ((replies / 80) % 2)
        {
            conn->setWriteCompleteCallback([&](const TcpConnectionPtr &completed) {
                check(completed->pendingWriteBytes() == 0, "write callback with pending bytes");
                ++writeCompletions;
            });
            return;
        }
        WriteBackpressureLimits limits;
        limits.enabled = true;
        limits.highWaterBytes = 512;
        limits.lowWaterBytes = 128;
        check(conn->setWriteBackpressure(limits), "install backpressure");
    });
    server.setBorrowedReceiveCallback([&](TcpConnection &conn, MsgBuffer *buf) {
        if (buf->readableBytes() < 4) return;
        check(buf->readableBytes() == 4 && !std::memcmp(buf->peek(), "ping", 4),
              "fragmented input");
        buf->retrieveAll();
        std::array<char, 512> reply;
        reply.fill('A' + replies % 26);
        auto result = conn.sendInLoopChecked(reply.data(), reply.size());
        check(result == SendResult::Queued || (fallback && result == SendResult::Sent),
              "unexpected send status");
        if (!fallback)
            check(conn.pendingWriteBytes() == reply.size(), "missing in-flight bytes");
        reply.fill('!');
        ++replies;
    });
    server.start();
    if (fallback) check(!loop.tryIoUring(), "expected epoll fallback");
    else if (!loop.tryIoUring())
    {
        std::cerr << "kernel or policy disabled io_uring\n";
        return 77;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server.address().toPort());
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    std::thread client([&] {
        unsigned received = 0;
        for (unsigned round = 0; round < 32; ++round)
        {
            int fd = socket(AF_INET, SOCK_STREAM, 0);
            check(fd >= 0 && !connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)),
                  "loopback connect");
            int one = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            for (unsigned i = 0; i < 80; ++i)
            {
                check(send(fd, "pi", 2, MSG_NOSIGNAL) == 2, "prefix");
                check(send(fd, "ng", 2, MSG_NOSIGNAL) == 2, "suffix");
                if (i == 79) shutdown(fd, SHUT_WR);
                std::array<char, 512> reply;
                check(recv(fd, reply.data(), reply.size(), MSG_WAITALL) == 512, "reply length");
                for (char c : reply) check(c == 'A' + received % 26, "stale send slot");
                ++received;
            }
            close(fd);
        }
        loop.queueInLoop([&] { server.stop(); loop.quit(); });
    });
    loop.loop();
    client.join();
    check(replies == 2560, "lost completions");
    if (!fallback) check(writeCompletions > 0, "missing write complete callbacks");
}
