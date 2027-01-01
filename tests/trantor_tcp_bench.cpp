// Linux loopback transport comparison. This executable is never part of a server build.
#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include <trantor/net/EventLoop.h>
#include <trantor/net/IoDiagnostics.h>
#include <trantor/net/TcpServer.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <deque>
#include <fcntl.h>
#include <iostream>
#include <fstream>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace {
using Clock = std::chrono::steady_clock;
std::atomic<bool> stopping{false};
SmartLock printLock;
constexpr size_t kTurnBytes = 64 * 1024;
constexpr size_t kQueueLimit = 1024 * 1024;

void check(bool ok, const char *what) {
    if (!ok) throw std::runtime_error(what);
}
void pinLoop(size_t index) {
    cpu_set_t allowed, selected;
    CPU_ZERO(&allowed);
    check(sched_getaffinity(0, sizeof(allowed), &allowed) == 0, "get affinity");
    std::vector<int> cpus;
    for (int i = 0; i < CPU_SETSIZE; ++i) if (CPU_ISSET(i, &allowed)) cpus.push_back(i);
    check(!cpus.empty(), "empty affinity");
    CPU_ZERO(&selected);
    CPU_SET(cpus[index % cpus.size()], &selected);
    check(pthread_setaffinity_np(pthread_self(), sizeof(selected), &selected) == 0, "set affinity");
}
void socketOptions(int fd) {
    int yes = 1;
    check(setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes)) == 0, "TCP_NODELAY");
}
std::string responseFor(const char *data, size_t req, size_t res) {
    std::string out(res, '\0');
    for (size_t i = 0; i < res; ++i) out[i] = data[i % req];
    return out;
}
void printStats(size_t loop, uint64_t requests, uint64_t accepted, uint64_t peak,
                const trantor::io_diagnostics::Counters &c) {
    SmartLock::Guard lock(printLock);
    std::cout << "STATS {\"loop\":" << loop << ",\"requests\":" << requests
              << ",\"accepted\":" << accepted << ",\"peak_connections\":" << peak
              << ",\"diagnostics\":" << (trantor::io_diagnostics::enabled() ? "true" : "false")
              << ",\"polls\":" << c.polls << ",\"ready\":" << c.ready << ",\"max_ready\":" << c.maxReady
              << ",\"ready_pairs\":" << c.readyPairs
              << ",\"ready_near_1k\":" << c.readyNear1K
              << ",\"ready_same_4k\":" << c.readySamePage
              << ",\"plain_receives\":" << c.plainReceives
              << ",\"direct_attempts\":" << c.directWriteAttempts
              << ",\"direct_complete\":" << c.directWriteComplete
              << ",\"epoll_add\":" << c.epollAdd << ",\"epoll_mod\":" << c.epollMod
              << ",\"epoll_del\":" << c.epollDel << ",\"epoll_errors\":" << c.epollErrors
              << ",\"reads\":" << c.reads << ",\"read_bytes\":" << c.readBytes
              << ",\"read_full\":" << c.readFull << ",\"read_short\":" << c.readShort
              << ",\"read_again\":" << c.readAgain << ",\"read_eof\":" << c.readEof
              << ",\"read_errors\":" << c.readErrors << ",\"writes\":" << c.writes
              << ",\"write_bytes\":" << c.writeBytes << ",\"write_partial\":" << c.writePartial
              << ",\"write_again\":" << c.writeAgain << ",\"write_errors\":" << c.writeErrors
              << ",\"writev\":" << c.writevCalls << ",\"allocations\":" << c.allocations
              << ",\"allocated_bytes\":" << c.allocatedBytes << ",\"growths\":" << c.growths
              << ",\"compactions\":" << c.compactions << ",\"copied_bytes\":" << c.copiedBytes
              << ",\"wakeups\":" << c.wakeups << ",\"wake_writes\":" << c.wakeWrites
              << ",\"tasks\":" << c.tasks << ",\"max_task_batch\":" << c.maxTaskBatch
              << ",\"max_task_depth\":" << c.maxTaskDepth
              << ",\"max_task_wait_us\":" << c.maxTaskWaitUs << ",\"capacities\":[";
    for (size_t i = 0; i < c.capacities.size(); ++i) {
        if (i) std::cout << ',';
        std::cout << c.capacities[i];
    }
    std::cout << "]}" << std::endl;
}

void trantorLoop(size_t index, uint16_t port, size_t req, size_t res,
                 SmartLatch &ready, std::vector<trantor::EventLoop *> &loops,
                 std::vector<trantor::TcpServer *> &servers) {
    pinLoop(index);
    trantor::EventLoop loop;
    if (std::getenv("BH_BENCH_READY_BATCH") || std::getenv("BH_BENCH_ADAPTIVE_IO")) {
        trantor::EventLoop::SchedulingOptions options;
        if (const char *value = std::getenv("BH_BENCH_READY_BATCH"))
            options.readyBatchLimit = std::stoul(value);
        options.adaptiveIoBudgets = std::getenv("BH_BENCH_ADAPTIVE_IO") != nullptr;
        check(loop.setSchedulingOptions(options), "invalid ready batch limit");
    }
    loops[index] = &loop;
    trantor::TcpServer server(&loop, trantor::InetAddress("127.0.0.1", port), "io-bench", true, true);
    servers[index] = &server;
    server.setInitialReadBufferBytes(512);
    server.setTcpKeepAlive(false);
    if (const char *value = std::getenv("BH_BENCH_IDLE_SECONDS")) {
        const auto seconds = std::stoul(value);
        if (seconds) server.kickoffIdleConnections(seconds);
    }
    uint64_t requests = 0, accepted = 0, live = 0, peak = 0;
    server.setConnectionCallback([&](const trantor::TcpConnectionPtr &conn) {
        if (conn->connected()) {
            ++accepted;
            peak = std::max(peak, ++live);
        } else if (live) {
            --live;
        }
    });
    server.setRecvMessageCallback([&](const trantor::TcpConnectionPtr &conn, trantor::MsgBuffer *buf) {
        while (buf->readableBytes() >= req) {
            const char *data = buf->peek();
            if (res <= req) conn->send(data, res);
            else {
                auto reply = responseFor(data, req, res);
                conn->send(reply.data(), reply.size());
            }
            buf->retrieve(req);
            ++requests;
            if (conn->pendingWriteBytes() > kQueueLimit) {
                conn->forceClose();
                return;
            }
        }
    });
    server.start();
    ready.count_down();
    loop.loop();
    printStats(index, requests, accepted, peak, loop.ioDiagnostics());
}

struct NativeConnection {
    std::vector<char> input = std::vector<char>(120);
    size_t used = 0;
    std::string output;
    size_t offset = 0;
    bool eof = false;
    uint32_t interest = EPOLLIN | EPOLLRDHUP;
};
void nativeLoop(size_t index, uint16_t port, size_t req, size_t res, SmartLatch &ready) {
    pinLoop(index);
    int listener = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    check(listener >= 0, "socket");
    int yes = 1;
    check(setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) == 0, "reuseaddr");
    check(setsockopt(listener, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes)) == 0, "reuseport");
    sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    check(bind(listener, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0, "bind");
    check(listen(listener, SOMAXCONN) == 0, "listen");
    int ep = epoll_create1(EPOLL_CLOEXEC); check(ep >= 0, "epoll_create");
    trantor::io_diagnostics::Counters stats;
    auto control = [&](int op, int fd, uint32_t flags) {
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
        if (op == EPOLL_CTL_ADD) ++stats.epollAdd;
        else if (op == EPOLL_CTL_MOD) ++stats.epollMod;
        else if (op == EPOLL_CTL_DEL) ++stats.epollDel;
#endif
        epoll_event ev{}; ev.events = flags; ev.data.fd = fd;
        return epoll_ctl(ep, op, fd, &ev);
    };
    check(control(EPOLL_CTL_ADD, listener, EPOLLIN) == 0, "epoll add listener");
    std::unordered_map<int, NativeConnection> connections;
    uint64_t requests = 0, accepted = 0, peak = 0;
    ready.count_down();
    std::array<epoll_event, 256> events{};
    while (!stopping.load(std::memory_order_relaxed)) {
        int count = epoll_wait(ep, events.data(), events.size(), 50);
        if (count < 0 && errno == EINTR) continue;
        check(count >= 0, "epoll_wait");
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
        ++stats.polls; stats.ready += count;
        stats.maxReady = std::max<uint64_t>(stats.maxReady, count);
#endif
        for (int i = 0; i < count; ++i) {
            int fd = events[i].data.fd;
            if (fd == listener) {
                for (int n = 0; n < 64; ++n) {
                    int client = accept4(listener, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
                    if (client < 0) {
                        if (errno == EINTR) continue;
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        check(false, "accept");
                    }
                    socketOptions(client);
                    if (control(EPOLL_CTL_ADD, client, EPOLLIN | EPOLLRDHUP) != 0) {
                        close(client); continue;
                    }
                    connections.try_emplace(client);
                    ++accepted;
                    peak = std::max<uint64_t>(peak, connections.size());
                }
                continue;
            }
            auto it = connections.find(fd);
            if (it == connections.end()) continue;
            auto &c = it->second;
            bool dead = false;
            auto flush = [&](const char *p, size_t len) -> size_t {
                ssize_t n;
                do {
                    n = send(fd, p, len, MSG_NOSIGNAL);
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
                    ++stats.writes;
                    if (n > 0) stats.writeBytes += n;
                    if (n >= 0 && size_t(n) < len) ++stats.writePartial;
                    else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) ++stats.writeAgain;
                    else if (n < 0) ++stats.writeErrors;
#endif
                } while (n < 0 && errno == EINTR);
                if (n < 0) {
                    if (errno != EAGAIN && errno != EWOULDBLOCK) dead = true;
                    return 0;
                }
                return static_cast<size_t>(n);
            };
            if (events[i].events & (EPOLLIN | EPOLLRDHUP | EPOLLHUP)) {
                size_t total = 0;
                while (total < kTurnBytes) {
                    if (c.used == c.input.size()) {
                        size_t next = std::max(c.input.size() * 2, c.used + size_t(504));
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
                        ++stats.growths; ++stats.allocations; stats.allocatedBytes += next;
#endif
                        c.input.resize(next);
                    }
                    size_t offered = std::min(c.input.size() - c.used, kTurnBytes - total);
                    ssize_t n;
                    do {
                        n = read(fd, c.input.data() + c.used, offered);
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
                        ++stats.reads;
                        if (n > 0) {
                            stats.readBytes += n;
                            if (size_t(n) == offered) ++stats.readFull; else ++stats.readShort;
                        } else if (!n) ++stats.readEof;
                        else if (errno == EAGAIN || errno == EWOULDBLOCK) ++stats.readAgain;
                        else ++stats.readErrors;
#endif
                    } while (n < 0 && errno == EINTR);
                    if (n == 0) { c.eof = true; break; }
                    if (n < 0) {
                        if (errno != EAGAIN && errno != EWOULDBLOCK) dead = true;
                        break;
                    }
                    c.used += n; total += n;
                    if (static_cast<size_t>(n) < offered) break;
                }
                size_t pos = 0;
                while (!dead && c.used - pos >= req) {
                    const char *p = c.input.data() + pos;
                    std::string generated;
                    if (res > req) { generated = responseFor(p, req, res); p = generated.data(); }
                    if (c.offset == c.output.size()) {
                        c.output.clear(); c.offset = 0;
                        size_t sent = flush(p, res);
                        if (sent < res) c.output.append(p + sent, res - sent);
                    } else {
                        // Bound retained sent prefixes even when a slow reader
                        // keeps the queue nonempty for a long time.
                        if (c.offset >= 64 * 1024 && c.offset >= c.output.size() / 2) {
                            c.output.erase(0, c.offset);
                            c.offset = 0;
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
                            ++stats.compactions;
#endif
                        }
                        c.output.append(p, res);
                    }
                    pos += req; ++requests;
                    if (c.output.size() - c.offset > kQueueLimit) dead = true;
                }
                if (pos) {
                    memmove(c.input.data(), c.input.data() + pos, c.used - pos);
                    c.used -= pos;
                }
            }
            if (!dead && (events[i].events & EPOLLOUT) && c.offset < c.output.size()) {
                c.offset += flush(c.output.data() + c.offset, c.output.size() - c.offset);
                if (c.offset == c.output.size()) { c.output.clear(); c.offset = 0; }
            }
            if ((events[i].events & EPOLLERR) || (c.eof && c.output.empty())) dead = true;
            uint32_t interest = (c.eof ? 0u : uint32_t(EPOLLIN | EPOLLRDHUP)) |
                                (c.offset < c.output.size() ? uint32_t(EPOLLOUT) : 0u);
            if (!dead && interest != c.interest) {
                if (control(EPOLL_CTL_MOD, fd, interest) != 0) dead = true;
                c.interest = interest;
            }
            if (dead) { epoll_ctl(ep, EPOLL_CTL_DEL, fd, nullptr); close(fd); connections.erase(it); }
        }
    }
    for (auto &entry : connections) close(entry.first);
    close(ep); close(listener);
    printStats(index, requests, accepted, peak, stats);
}

void serve(bool native, uint16_t port, size_t nloops, size_t req, size_t res) {
    sigset_t signals; sigemptyset(&signals); sigaddset(&signals, SIGTERM); sigaddset(&signals, SIGINT);
    check(pthread_sigmask(SIG_BLOCK, &signals, nullptr) == 0, "block signals");
    SmartLatch ready(nloops);
    std::vector<trantor::EventLoop *> loops(nloops);
    std::vector<trantor::TcpServer *> servers(nloops);
    std::vector<std::thread> threads;
    for (size_t i = 0; i < nloops; ++i) threads.emplace_back([&, i] {
        if (native) nativeLoop(i, port, req, res, ready);
        else trantorLoop(i, port, req, res, ready, loops, servers);
    });
    ready.wait();
    std::cout << "READY " << port << std::endl;
    int signal = 0; sigwait(&signals, &signal);
    stopping.store(true, std::memory_order_relaxed);
    if (!native) for (size_t i = 0; i < nloops; ++i) {
        auto *loop = loops[i];
        auto *server = servers[i];
        loop->queueInLoop([loop, server] {
            server->stop();
            loop->queueInLoop([loop] { loop->quit(); });
        });
    }
    for (auto &thread : threads) thread.join();
}

struct LoadConnection {
    uint64_t sentBytes = 0, receivedBytes = 0;
    uint64_t measuredCompletions = 0;
    bool queued = false, blocked = false;
    Clock::time_point lastProgress{};
    Clock::duration maxProgressGap{};
    std::vector<Clock::time_point> stamps;
};

double percentile(const std::vector<double> &sorted, double p) {
    if (sorted.empty()) return 0;
    size_t i = static_cast<size_t>(std::ceil(p * sorted.size())) - 1;
    return sorted[std::min(i, sorted.size() - 1)];
}

void load(uint16_t port, size_t count, size_t req, size_t res, size_t window,
          double warmup, double seconds, uint64_t rate) {
    check(count && req && res && window && window <= 64 && req <= 65536 &&
          res <= 65536 && warmup > 0 && seconds > 0, "invalid load parameters");
    std::string request(req, '\0'), expected(res, '\0');
    for (size_t i = 0; i < req; ++i) request[i] = static_cast<char>((i * 31 + 17) % 251);
    for (size_t i = 0; i < res; ++i) expected[i] = request[i % req];
    auto readFile = [](const char *path) {
        std::ifstream file(path, std::ios::binary);
        check(bool(file), "open wire fixture");
        return std::string(std::istreambuf_iterator<char>(file), {});
    };
    if (const char *path = std::getenv("BH_BENCH_REQUEST_FILE")) request = readFile(path);
    if (const char *path = std::getenv("BH_BENCH_RESPONSE_FILE")) expected = readFile(path);
    check(request.size() == req && expected.size() == res, "wire fixture length");
    const bool websocket = std::getenv("BH_BENCH_WEBSOCKET") != nullptr;
    std::string batch;
    for (size_t i = 0; i < window; ++i) batch += request;
    int ep = epoll_create1(EPOLL_CLOEXEC); check(ep >= 0, "load epoll");
    std::vector<int> fds(count);
    std::vector<LoadConnection> conns(count);
    std::deque<size_t> ready;
    auto interest = [&](size_t i, bool writable, int op) {
        epoll_event ev{}; ev.events = EPOLLIN | EPOLLRDHUP | (writable ? EPOLLOUT : 0);
        ev.data.u64 = i;
        check(epoll_ctl(ep, op, fds[i], &ev) == 0, "load epoll_ctl");
    };
    auto enqueue = [&](size_t i) {
        if (!conns[i].queued && !conns[i].blocked) {
            conns[i].queued = true; ready.push_back(i);
        }
    };
    for (size_t i = 0; i < count; ++i) {
        int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0); check(fd >= 0, "load socket");
        socketOptions(fd);
        sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(port);
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        check(connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0, "load connect");
        if (websocket) {
            const std::string upgrade =
                "GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n"
                "Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
            size_t sent = 0;
            while (sent < upgrade.size()) {
                ssize_t n = send(fd, upgrade.data() + sent, upgrade.size() - sent, MSG_NOSIGNAL);
                if (n < 0 && errno == EINTR) continue;
                check(n > 0, "websocket upgrade write"); sent += n;
            }
            std::string header;
            while (!header.ends_with("\r\n\r\n") && header.size() < 8192) {
                char ch;
                ssize_t n = recv(fd, &ch, 1, 0);
                if (n < 0 && errno == EINTR) continue;
                check(n == 1, "websocket upgrade read"); header += ch;
            }
            check(header.starts_with("HTTP/1.1 101 "), "websocket upgrade failed");
        }
        check(fcntl(fd, F_SETFL, O_NONBLOCK) == 0, "load nonblocking");
        fds[i] = fd;
        conns[i].stamps.resize(window);
        interest(i, false, EPOLL_CTL_ADD); enqueue(i);
    }
    const auto start = Clock::now();
    const auto measureStart = start + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(warmup));
    const auto end = measureStart + std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(seconds));
    bool measuring = false;
    uint64_t completed = 0, started = 0;
    double tokenBalance = 0;
    auto rateTime = start;
    std::vector<double> latencies;
    std::vector<double> fullLatencies;
    const size_t fullSampleLimit = std::getenv("BH_BENCH_FULL_SAMPLE_LIMIT")
        ? std::stoull(std::getenv("BH_BENCH_FULL_SAMPLE_LIMIT")) : 10000000;
    latencies.reserve(100000);
    fullLatencies.reserve(std::min<size_t>(100000, fullSampleLimit));
    uint64_t droppedSamples = 0;
    auto recordCompletion = [&](size_t i, uint64_t seq, Clock::time_point t) {
        auto &c = conns[i];
        const auto sent = c.stamps[seq % window];
        if (t >= measureStart && t < end) {
            ++completed;
            ++c.measuredCompletions;
            const auto previous = std::max(c.lastProgress, measureStart);
            c.maxProgressGap = std::max(c.maxProgressGap, t - previous);
            c.lastProgress = t;
        }
        if (sent >= measureStart && sent < end) {
            const double us = std::chrono::duration<double, std::micro>(t - sent).count();
            if (t < end && seq % 64 == i % 64 && latencies.size() < 1000000)
                latencies.push_back(us);
            if (fullLatencies.size() < fullSampleLimit) {
                fullLatencies.push_back(us);
            } else {
                ++droppedSamples;
            }
        }
    };
    std::array<epoll_event, 512> events{};
    std::array<char, 64 * 1024> data{};
    auto available = [&](size_t i) -> size_t {
        const auto &c = conns[i];
        const uint64_t sentFrames = c.sentBytes / req;
        const uint64_t receivedFrames = c.receivedBytes / res;
        const uint64_t inFlight = sentFrames - receivedFrames;
        if (inFlight >= window) return 0;
        return static_cast<size_t>((window - inFlight) * req - c.sentBytes % req);
    };
    for (;;) {
        auto now = Clock::now();
        if (!measuring && now >= measureStart) {
            measuring = true;
            std::cout << "MEASURE" << std::endl;
        }
        if (now >= end) break;
        uint64_t tokens = std::numeric_limits<uint64_t>::max();
        if (rate) {
            const double elapsed = std::chrono::duration<double>(now - rateTime).count();
            tokenBalance = std::min<double>(std::max<uint64_t>(1, rate / 100),
                                             tokenBalance + elapsed * rate);
            rateTime = now;
            tokens = static_cast<uint64_t>(tokenBalance);
        }
        size_t visits = ready.size();
        while (visits-- && !ready.empty()) {
            size_t i = ready.front(); ready.pop_front();
            auto &c = conns[i]; c.queued = false;
            size_t room = available(i);
            if (!room) continue;
            size_t partial = c.sentBytes % req;
            if (rate) {
                if (!tokens && !partial) { enqueue(i); continue; }
                uint64_t allowed = partial ? uint64_t(req - partial) + tokens * req : tokens * req;
                room = std::min<uint64_t>(room, allowed);
            }
            size_t offset = static_cast<size_t>((c.sentBytes / req) % window) * req + partial;
            size_t amount = std::min(room, batch.size() - offset);
            const auto stamp = Clock::now();
            if (stamp >= end) break;
            ssize_t n = send(fds[i], batch.data() + offset, amount, MSG_NOSIGNAL);
            if (n < 0) {
                if (errno == EINTR) { enqueue(i); continue; }
                check(errno == EAGAIN || errno == EWOULDBLOCK, "load send");
                c.blocked = true; interest(i, true, EPOLL_CTL_MOD); continue;
            }
            check(n > 0, "zero load send");
            uint64_t before = c.sentBytes;
            c.sentBytes += n;
            // Timestamp each sampled frame when its first byte is submitted.
            uint64_t first = (before + req - 1) / req;
            uint64_t last = (c.sentBytes - 1) / req;
            if (first <= last) {
                uint64_t newlyStarted = last - first + 1;
                started += newlyStarted;
                if (rate) {
                    const auto used = std::min(tokens, newlyStarted);
                    tokens -= used;
                    tokenBalance -= used;
                }
                for (uint64_t seq = first; seq <= last; ++seq)
                    c.stamps[seq % window] = stamp;
            }
            if (available(i)) enqueue(i);
        }
        int nEvents = epoll_wait(ep, events.data(), events.size(), (ready.empty() || (rate && !tokens)) ? 1 : 0);
        if (nEvents < 0 && errno == EINTR) continue;
        check(nEvents >= 0, "load epoll_wait");
        for (int e = 0; e < nEvents; ++e) {
            size_t i = events[e].data.u64;
            auto &c = conns[i];
            if (events[e].events & EPOLLOUT) {
                c.blocked = false; interest(i, false, EPOLL_CTL_MOD); enqueue(i);
            }
            if (events[e].events & (EPOLLIN | EPOLLRDHUP | EPOLLHUP)) {
                for (;;) {
                    ssize_t n = recv(fds[i], data.data(), data.size(), 0);
                    if (n < 0 && errno == EINTR) continue;
                    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
                    check(n > 0, "unexpected load EOF");
                    const auto received = Clock::now();
                    size_t pos = 0;
                    while (pos < static_cast<size_t>(n)) {
                        size_t offset = c.receivedBytes % res;
                        size_t take = std::min(res - offset, static_cast<size_t>(n) - pos);
                        check(std::memcmp(data.data() + pos, expected.data() + offset, take) == 0,
                              "incorrect response");
                        c.receivedBytes += take; pos += take;
                        if (c.receivedBytes % res == 0) {
                            uint64_t seq = c.receivedBytes / res - 1;
                            recordCompletion(i, seq, received);
                        }
                    }
                    if (static_cast<size_t>(n) < data.size()) break;
                }
                if (available(i)) enqueue(i);
            }
            check(!(events[e].events & EPOLLERR), "load socket error");
        }
    }
    // Let the controller stop its CPU measurement before the drain.
    std::cout << "END" << std::endl;
    std::vector<uint64_t> completions;
    std::vector<double> outstandingAges;
    std::vector<double> progressGaps;
    std::ofstream connectionDetails;
    if (const char *path = std::getenv("BH_BENCH_CONNECTIONS_FILE")) {
        connectionDetails.open(path);
        check(bool(connectionDetails), "open connection details");
    }
    uint64_t inFlight = 0, zeroConnections = 0;
    Clock::duration maxGap{};
    for (size_t i = 0; i < conns.size(); ++i) {
        const auto &c = conns[i];
        completions.push_back(c.measuredCompletions);
        if (!c.measuredCompletions) ++zeroConnections;
        const auto last = std::max(c.lastProgress, measureStart);
        const auto gap = std::max(end - last, c.maxProgressGap);
        maxGap = std::max(maxGap, gap);
        const double gapUs = std::chrono::duration<double, std::micro>(gap).count();
        progressGaps.push_back(gapUs);
        const uint64_t sentFrames = c.sentBytes / req + (c.sentBytes % req != 0);
        const uint64_t receivedFrames = c.receivedBytes / res;
        inFlight += sentFrames - receivedFrames;
        if (connectionDetails.is_open())
            connectionDetails << "{\"connection\":" << i << ",\"completions\":"
                << c.measuredCompletions << ",\"max_no_progress_us\":" << gapUs
                << ",\"inflight_at_end\":" << sentFrames - receivedFrames << "}\n";
        for (uint64_t seq = receivedFrames; seq < sentFrames; ++seq) {
            const auto sent = c.stamps[seq % window];
            outstandingAges.push_back(std::chrono::duration<double, std::micro>(end - sent).count());
        }
    }
    // Finish a partially submitted frame and drain replies before closing.
    // Otherwise teardown can inject resets and write errors into server counters.
    std::vector<bool> drained(count, false);
    size_t remaining = count;
    auto finish = [&](size_t i) {
        auto &c = conns[i];
        if (!drained[i] && c.sentBytes % req == 0 &&
            c.receivedBytes == (c.sentBytes / req) * res) {
            drained[i] = true;
            --remaining;
            check(epoll_ctl(ep, EPOLL_CTL_DEL, fds[i], nullptr) == 0, "load drain remove");
        }
    };
    for (size_t i = 0; i < count; ++i) {
        interest(i, conns[i].sentBytes % req != 0, EPOLL_CTL_MOD);
        finish(i);
    }
    const auto drainDeadline = Clock::now() + std::chrono::seconds(10);
    while (remaining) {
        check(Clock::now() < drainDeadline, "load drain timeout");
        int nEvents = epoll_wait(ep, events.data(), events.size(), 100);
        if (nEvents < 0 && errno == EINTR) continue;
        check(nEvents >= 0, "load drain epoll");
        for (int e = 0; e < nEvents; ++e) {
            size_t i = events[e].data.u64;
            if (drained[i]) continue;
            auto &c = conns[i];
            if ((events[e].events & EPOLLOUT) && c.sentBytes % req) {
                size_t offset = c.sentBytes % req;
                ssize_t n = send(fds[i], request.data() + offset, req - offset, MSG_NOSIGNAL);
                if (n > 0) {
                    c.sentBytes += n;
                    if (c.sentBytes % req == 0) interest(i, false, EPOLL_CTL_MOD);
                } else if (n < 0) {
                    check(errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK, "load drain send");
                } else check(false, "zero load drain send");
            }
            if (events[e].events & (EPOLLIN | EPOLLRDHUP | EPOLLHUP)) {
                for (;;) {
                    ssize_t n = recv(fds[i], data.data(), data.size(), 0);
                    if (n < 0 && errno == EINTR) continue;
                    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
                    check(n > 0, "unexpected load drain EOF");
                    const auto received = Clock::now();
                    size_t pos = 0;
                    while (pos < static_cast<size_t>(n)) {
                        size_t offset = c.receivedBytes % res;
                        size_t take = std::min(res - offset, static_cast<size_t>(n) - pos);
                        check(std::memcmp(data.data() + pos, expected.data() + offset, take) == 0,
                              "incorrect drained response");
                        c.receivedBytes += take;
                        pos += take;
                        if (c.receivedBytes % res == 0)
                            recordCompletion(i, c.receivedBytes / res - 1, received);
                    }
                    if (static_cast<size_t>(n) < data.size()) break;
                }
            }
            check(!(events[e].events & EPOLLERR), "load drain socket error");
            finish(i);
        }
    }
    std::sort(latencies.begin(), latencies.end());
    std::sort(fullLatencies.begin(), fullLatencies.end());
    std::sort(outstandingAges.begin(), outstandingAges.end());
    std::sort(progressGaps.begin(), progressGaps.end());
    std::sort(completions.begin(), completions.end());
    const double medianCompletions = count % 2 ? completions[count / 2] :
        (static_cast<double>(completions[count / 2 - 1]) + completions[count / 2]) / 2;
    std::cout << "RESULT {\"requests\":" << completed << ",\"seconds\":" << seconds
              << ",\"rps\":" << completed / seconds << ",\"samples\":" << latencies.size()
              << ",\"p50_us\":" << percentile(latencies, .50)
              << ",\"p99_us\":" << percentile(latencies, .99)
              << ",\"p999_us\":" << percentile(latencies, .999)
              << ",\"full_samples\":" << fullLatencies.size()
              << ",\"full_p50_us\":" << percentile(fullLatencies, .50)
              << ",\"full_p99_us\":" << percentile(fullLatencies, .99)
              << ",\"full_p999_us\":" << percentile(fullLatencies, .999)
              << ",\"dropped_samples\":" << droppedSamples
              << ",\"connection_completions_min\":" << completions.front()
              << ",\"connection_completions_median\":" << medianCompletions
              << ",\"connection_completions_max\":" << completions.back()
              << ",\"zero_progress_connections\":" << zeroConnections
              << ",\"max_no_progress_us\":" << std::chrono::duration<double, std::micro>(maxGap).count()
              << ",\"connection_gap_p50_us\":" << percentile(progressGaps, .50)
              << ",\"connection_gap_p99_us\":" << percentile(progressGaps, .99)
              << ",\"inflight_at_end\":" << inFlight
              << ",\"outstanding_age_p50_us\":" << percentile(outstandingAges, .50)
              << ",\"outstanding_age_p99_us\":" << percentile(outstandingAges, .99)
              << ",\"outstanding_age_max_us\":" << percentile(outstandingAges, 1.0)
              << "}" << std::endl;
    // Sorted samples allow exact percentile merging across load processes.
    if (const char *path = std::getenv("BH_BENCH_SAMPLES_FILE")) {
        auto save = [](const std::string &name, const std::vector<double> &values) {
            std::ofstream file(name, std::ios::binary);
            check(bool(file), "open latency samples");
            if (!values.empty())
                file.write(reinterpret_cast<const char *>(values.data()),
                           static_cast<std::streamsize>(values.size() * sizeof(double)));
            check(bool(file), "write latency samples");
        };
        save(path, latencies);
        save(std::string(path) + ".full", fullLatencies);
        save(std::string(path) + ".ages", outstandingAges);
        save(std::string(path) + ".gaps", progressGaps);
        std::ofstream file(std::string(path) + ".connections", std::ios::binary);
        check(bool(file), "open connection counts");
        file.write(reinterpret_cast<const char *>(completions.data()),
                   static_cast<std::streamsize>(completions.size() * sizeof(uint64_t)));
        check(bool(file), "write connection counts");
    }
    for (int fd : fds) close(fd);
    close(ep);
}
}  // namespace

int main(int argc, char **argv) {
    try {
        if (argc == 6 && (std::string(argv[1]) == "native" || std::string(argv[1]) == "trantor")) {
            serve(std::string(argv[1]) == "native", std::stoul(argv[2]), std::stoul(argv[3]),
                  std::stoul(argv[4]), std::stoul(argv[5]));
            return 0;
        }
        if (argc == 10 && std::string(argv[1]) == "load") {
            load(std::stoul(argv[2]), std::stoul(argv[3]), std::stoul(argv[4]),
                 std::stoul(argv[5]), std::stoul(argv[6]), std::stod(argv[7]),
                 std::stod(argv[8]), std::stoull(argv[9]));
            return 0;
        }
        std::cerr << "Usage: trantor-tcp-bench native|trantor PORT LOOPS REQUEST_BYTES RESPONSE_BYTES\n"
                     "       trantor-tcp-bench load PORT CONNECTIONS REQUEST_BYTES RESPONSE_BYTES WINDOW WARMUP_SECONDS SECONDS RATE\n";
        return 2;
    } catch (const std::exception &e) {
        std::cerr << "error: " << e.what() << std::endl;
        return 1;
    }
}
