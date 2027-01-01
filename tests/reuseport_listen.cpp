#include <trantor/net/EventLoop.h>
#include <trantor/net/TcpServer.h>
#include <trantor/utils/Logger.h>

#include <cerrno>
#include <cstdio>
#include <memory>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>
#if defined(__linux__) && defined(SO_ATTACH_REUSEPORT_CBPF)
#include <linux/filter.h>
#endif

namespace
{
void require(bool condition, const char *message)
{
    if (!condition) throw std::runtime_error(message);
}

#ifdef __linux__
int isListening(int fd)
{
    int value = -1;
    socklen_t size = sizeof(value);
    require(getsockopt(fd, SOL_SOCKET, SO_ACCEPTCONN, &value, &size) == 0,
            "SO_ACCEPTCONN failed");
    return value;
}
#else
// SO_ACCEPTCONN is unavailable on some platforms. Probe the first listener
// before any other socket has joined its reuseport group.
bool canConnect(int fd)
{
    sockaddr_storage address{};
    socklen_t size = sizeof(address);
    require(getsockname(fd, reinterpret_cast<sockaddr *>(&address), &size) == 0,
            "getsockname failed");
    int client = socket(address.ss_family, SOCK_STREAM, 0);
    require(client >= 0, "client socket failed");
    bool connected = connect(client, reinterpret_cast<sockaddr *>(&address), size) == 0;
    close(client);
    return connected;
}
#endif

void testErrorLog()
{
    std::string output;
    trantor::Logger::setOutputFunction(
        [&](const char *data, const uint64_t size) { output.append(data, size); }, [] {});
    errno = EADDRINUSE;
    LOG_SYSERR << "test saved errno";
    require(output.find("(errno=" + std::to_string(EADDRINUSE) + ")") != std::string::npos,
            "logger lost the original errno");
    trantor::Logger::setOutputFunction(
        [](const char *data, const uint64_t size) { fwrite(data, 1, size, stdout); },
        [] { fflush(stdout); });
}

void testListenCallbacks()
{
    trantor::EventLoop loop;
    std::vector<std::unique_ptr<trantor::TcpServer>> servers;
    int before = 0;
    int after = 0;
    uint16_t port = 0;
    for (int i = 0; i < 3; ++i)
    {
        auto server = std::make_unique<trantor::TcpServer>(
            &loop, trantor::InetAddress("127.0.0.1", port), "reuseport-test", true, true);
        if (i == 0) port = server->address().toPort();
        server->setBeforeListenSockOptCallback([&, i](int fd) {
#ifdef __linux__
            require(isListening(fd) == 0, "before-listen callback ran too late");
#else
            if (i == 0) require(!canConnect(fd), "before-listen callback ran too late");
#endif
            ++before;
        });
        server->setAfterListenSockOptCallback([&, i](int fd) {
#ifdef __linux__
            require(isListening(fd) != 0, "after-listen callback ran too early");
#else
            if (i == 0) require(canConnect(fd), "after-listen callback ran too early");
#endif
            require(before == i + 1 && after == i, "callback order mismatch");
            ++after;
#if defined(__linux__) && defined(SO_ATTACH_REUSEPORT_CBPF)
            if (i == 2)
            {
                // Attach only after all three sockets have joined the group.
                sock_filter instruction = BPF_STMT(BPF_RET | BPF_K, 0);
                sock_fprog program{1, &instruction};
                require(setsockopt(fd, SOL_SOCKET, SO_ATTACH_REUSEPORT_CBPF,
                                   &program, sizeof(program)) == 0,
                        "attaching reuseport cBPF to listening group failed");
            }
#endif
        });
        server->start();
        servers.push_back(std::move(server));
    }
    require(before == 3 && after == 3, "missing listen callback");
    for (auto &server : servers) server->stop();
}
}  // namespace

int main()
{
    testErrorLog();
    testListenCallbacks();
}
