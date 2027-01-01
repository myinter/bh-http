#include <trantor/net/inner/poller/ReadyBatchController.h>
#include "../bh_net/src/KtlsMissCache.hpp"
#include <bh_net/TlsCapabilities.hpp>
#include <trantor/net/inner/TcpConnectionImpl.h>
#include <trantor/net/EventLoop.h>
#include <trantor/net/IoDiagnostics.h>
#include <functional>
#include <trantor/net/Channel.h>
#include <trantor/net/EventLoopThread.h>
#include <atomic>
#include <trantor/utils/MsgBuffer.h>
#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cstdlib>
#include <cerrno>
#include <array>
#include <algorithm>
#include <thread>
#include <chrono>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>
#include <new>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

namespace {
void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void testKtlsMissCache() {
    bh_net::detail::KtlsMissCache cache;
    auto now = std::chrono::steady_clock::now();
    unsigned selected = 1, routes = 0, probes = 0, scans = 0;
    bool none = false;
    bh_net::TlsDeviceCapabilities caps;
    auto decide = [&] {
        return cache.decide(now, [&] { ++routes; return selected; },
                            [&](unsigned) { ++probes; return caps; },
                            [&](unsigned) { ++scans; return none; });
    };
    require(!decide() && !decide() && probes == 2 && scans == 0, "unknown cached");
    caps.known = true;
    require(!decide() && !decide() && probes == 3 && routes == 4, "interface miss");
    selected = 2;
    caps.txSupported = caps.rxSupported = caps.txEnabled = caps.rxEnabled = true;
    require(decide() && decide() && probes == 5, "positive must be rechecked");
    caps.rxEnabled = false;
    require(!decide() && scans == 1, "disabled RX or excessive scan");
    now += std::chrono::seconds(2);
    none = true;
    require(!decide() && scans == 2, "missing host negative");
    const auto previous = routes;
    selected = 3;
    caps.rxEnabled = true;
    require(!decide() && routes == previous, "host miss did not bypass route");
    now += std::chrono::seconds(2);
    require(decide() && routes == previous + 1, "hotplug expiry");
}

void testPreparedReceive() {
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "prepared socket pair");
    require(fcntl(pair[0], F_SETFL, O_NONBLOCK) == 0, "nonblocking prepared socket");
    trantor::MsgBuffer buffer(32, trantor::MsgBuffer::LazyInit{});
    size_t offered = 99;
    int error = 0;
    require(buffer.readIntoPreparedBuffer(pair[0], 8, &offered, &error) == 0 &&
            offered == 0, "lazy buffer must use first-read path");
    buffer.append("old", 3);
    require(buffer.readIntoPreparedBuffer(pair[0], 8, &offered, &error) == 0 &&
            offered == 0 && buffer.readableBytes() == 3, "retain partial input");
    buffer.retrieveAll();
    require(buffer.readIntoPreparedBuffer(pair[0], 8, &offered, &error) < 0 &&
            offered == 8 && (error == EAGAIN || error == EWOULDBLOCK), "prepared EAGAIN");
    require(write(pair[1], "123456789", 9) == 9, "prepared write");
    require(buffer.readIntoPreparedBuffer(pair[0], 8, &offered, &error) == 8 &&
            offered == 8 && std::string(buffer.peek(), 8) == "12345678", "bounded full read");
    buffer.retrieveAll();
    require(buffer.readIntoPreparedBuffer(pair[0], 8, &offered, &error) == 1 &&
            *buffer.peek() == '9', "prepared short read");
    buffer.retrieveAll();
    close(pair[1]);
    require(buffer.readIntoPreparedBuffer(pair[0], 8, &offered, &error) == 0 &&
            offered == 8, "prepared EOF");
    close(pair[0]);
}

void testBorrowedReceiveClose() {
    trantor::EventLoop loop;
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "borrowed socket pair");
    auto conn = make_segmented_shared<trantor::TcpConnectionImpl>(
        &loop, pair[0], trantor::InetAddress(), nullptr, nullptr, 512, false, false);
    auto callbacks = make_segmented_shared<trantor::TcpCallbacks>();
    struct State {
        trantor::EventLoop *loop;
        int peer;
        unsigned calls = 0;
        std::weak_ptr<trantor::TcpConnection> weak;
    } state{&loop, pair[1], 0, conn};
    callbacks->borrowedContext = &state;
    callbacks->borrowedRecv = [](void *p, trantor::TcpConnection &c, trantor::MsgBuffer *b) {
        auto &s = *static_cast<State *>(p);
        require(s.weak.use_count() == 1, "borrowed receive acquired an owner");
        require(b->readableBytes() == 1, "borrowed receive size");
        b->retrieveAll();
        if (++s.calls == 1) {
            require(c.sendInLoopChecked("a", 1) == trantor::SendResult::Sent, "direct send");
            require(write(s.peer, "2", 1) == 1, "second receive");
        } else {
            c.forceClose();
        }
    };
    callbacks->close = [&](const auto &c) {
        loop.queueConnectionDestruction(c);
        loop.queueInLoop([&] { loop.quit(); });
    };
    conn->setCallbacks(callbacks);
    conn->connectEstablished();
    trantor::SendResult offLoop = trantor::SendResult::Sent;
    std::thread other([&] { offLoop = conn->sendInLoopChecked("x", 1); });
    other.join();
    require(offLoop == trantor::SendResult::WrongThread, "off-loop checked send");
    require(write(pair[1], "1", 1) == 1, "first receive");
    loop.runAfter(2.0, [&] { loop.quit(); });
    loop.loop();
    require(state.calls == 2 && conn->disconnected(), "borrowed close");
    char reply = 0;
    require(read(pair[1], &reply, 1) == 1 && reply == 'a', "checked reply");
    close(pair[1]);
}

void testDuplexReadiness() {
    trantor::EventLoop loop;
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "duplex socket pair");
    trantor::Channel channel(&loop, pair[0]);
    int calls = 0, ready = 0;
    channel.setEventCallback([&] {
        ++calls;
        ready = channel.revents();
        loop.quit();
    });
    channel.enableReading();
    channel.enableWriting();
    require(write(pair[1], "x", 1) == 1, "prime duplex read");
    loop.runAfter(1.0, [&] { loop.quit(); });
    loop.loop();
    channel.disableAll();
    channel.remove();
    close(pair[0]);
    close(pair[1]);
    require(calls == 1 && (ready & channel.kReadEvent) && (ready & channel.kWriteEvent),
            "simultaneous read/write readiness must dispatch once with both bits");
}

void testRawChannelReadiness() {
    for (bool duplex : {false, true}) {
        trantor::EventLoop loop;
        int pair[2];
        require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "raw socket pair");
        struct State { trantor::EventLoop* loop; std::string calls; } state{&loop, {}};
        trantor::Channel channel(&loop, pair[0]);
        channel.setRawCallbacks(&state,
            [](void* p) { auto& s = *static_cast<State*>(p); s.calls += 'R'; s.loop->quit(); },
            [](void* p) { static_cast<State*>(p)->calls += 'W'; },
            [](void* p) { static_cast<State*>(p)->calls += 'C'; },
            [](void* p) { static_cast<State*>(p)->calls += 'E'; });
        channel.enableReading();
        if (duplex) channel.enableWriting();
        require(write(pair[1], "x", 1) == 1, "raw readiness prime");
        loop.runAfter(1.0, [&] { loop.quit(); });
        loop.loop();
        channel.disableAll();
        channel.remove();
        close(pair[0]);
        close(pair[1]);
        require(state.calls == (duplex ? "RW" : "R"), "raw event dispatch or ordering");
    }
    {
        trantor::EventLoop loop;
        int pair[2];
        require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "tied raw socket pair");
        bool called = false;
        trantor::Channel channel(&loop, pair[0]);
        channel.setRawCallbacks(&called, [](void* p) { *static_cast<bool*>(p) = true; },
                                nullptr, nullptr, nullptr);
        auto owner = std::make_shared<int>(1);
        channel.tie(owner);
        channel.enableReading();
        owner.reset();
        require(write(pair[1], "x", 1) == 1, "tied raw prime");
        loop.runAfter(0.01, [&] { loop.quit(); });
        loop.loop();
        channel.disableAll();
        channel.remove();
        close(pair[0]);
        close(pair[1]);
        require(!called, "expired tie dispatched raw callback");
    }
}

void testConcurrentQuit() {
    for (int i = 0; i < 32; ++i) {
        std::atomic<int> exits{};
        trantor::EventLoopThread thread;
        thread.getLoop()->runOnQuit([&] { ++exits; });
        thread.run();
        std::thread other([&] { thread.quit(); });
        thread.quit();
        other.join();
        thread.wait();
        thread.quit();  // already destroyed
        require(exits == 1, "quit callback must run exactly once");
    }
}

void testIdleWheelBursts() {
    using namespace std::chrono_literals;
    trantor::EventLoop loop;
    auto wheel = make_segmented_shared<trantor::TimingWheel>(&loop, 1, 0.01f, 10);
    struct Link : trantor::TimingWheel::IdleNode {
        unsigned* total = nullptr;
        unsigned calls = 0;
        void onKickoffExpired() override { ++calls; ++*total; }
    };
    constexpr size_t count = 50000;
    auto links = std::make_unique<Link[]>(count);
    unsigned total = 0;
    for (size_t i = 0; i < count; ++i) {
        links[i].total = &total;
        wheel->scheduleIdle(links[i], 50ms);
        wheel->scheduleIdle(links[i], 1ms);
        if (i % 5 == 0) links[i].cancelIdle();
    }
    bool yielded = false;
    loop.runEvery(0.005, [&] {
        if (total && total < count * 4 / 5) yielded = true;
        if (total == count * 4 / 5) loop.quit();
    });
    loop.runAfter(3.0, [&] { loop.quit(); });
    loop.loop();
    require(yielded && total == count * 4 / 5, "idle burst monopolized loop or lost callbacks");
    for (size_t i = 0; i < count; ++i)
        require(links[i].calls == (i % 5 != 0), "duplicate or cancelled idle callback");
    wheel->scheduleIdle(links[0], 1s);
    wheel.reset();
    links[0].cancelIdle(); // wheel destruction must detach even long-lived connections
}

void testIdleRenewal() {
    trantor::EventLoop loop;
    auto wheel = make_segmented_shared<trantor::TimingWheel>(&loop, 1, 0.05f, 24);
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "idle socket pair");
    auto conn = make_segmented_shared<trantor::TcpConnectionImpl>(
        &loop, pair[0], trantor::InetAddress(), nullptr, nullptr, 1024, false, false);
    using Clock = std::chrono::steady_clock;
    Clock::time_point last, closed;
    conn->setCloseCallback([&](const auto&) { closed = Clock::now(); loop.quit(); });
    conn->enableKickingOff(1, wheel);
    conn->connectEstablished();
    loop.runAfter(0.55, [&] {
        last = Clock::now();
        conn->send("x", 1);
    });
    loop.runAfter(3.0, [&] { loop.quit(); });
    loop.loop();
    require(last != Clock::time_point{} && closed >= last + std::chrono::seconds(1),
            "active connection closed early or never expired");
    conn->connectDestroyed();
    close(pair[1]);
}

void testLoopWakeups() {
    trantor::EventLoop loop;
    loop.resetIoDiagnostics();
    constexpr unsigned producers = 4, bursts = 32, perBurst = 16;
    std::array<unsigned, producers> next{};
    std::array<std::thread, producers> threads;
    unsigned received = 0;
    bool timerFired = false;
    const auto finish = [&] {
        if (timerFired && received == producers * bursts * perBurst) loop.quit();
    };
    loop.runAfter(0.005, [&] { timerFired = true; finish(); });
    loop.runAfter(3.0, [&] { loop.quit(); });
    for (unsigned i = 0; i < producers; ++i) {
        threads[i] = std::thread([&, i] {
            for (unsigned j = 0; j < bursts * perBurst; ++j) {
                if (j % perBurst == 0)
                    std::this_thread::sleep_for(std::chrono::microseconds(300));
                loop.queueInLoop([&, i, j] {
                    require(loop.isInLoopThread() && next[i]++ == j, "out-of-order loop wakeup");
                    ++received;
                    finish();
                });
            }
        });
    }
    loop.loop();
    for (auto& thread : threads) thread.join();
    require(timerFired && received == producers * bursts * perBurst, "lost timer or queued work");
    if (trantor::io_diagnostics::enabled()) {
        const auto stats = loop.ioDiagnostics();
        require(stats.tasks == received && stats.wakeups > 0 &&
                    stats.wakeWrites > 0 && stats.wakeWrites <= stats.wakeups,
                "loop wakeup counters missed producer activity");
    }
}

void testLoopTaskFairness() {
    trantor::EventLoop loop;
    constexpr unsigned total = 5000;
    unsigned done = 0, whenTimerFired = total;
    std::function<void()> task;
    task = [&] {
        std::this_thread::sleep_for(std::chrono::microseconds(30));
        if (++done < total) loop.queueInLoop(task);
        else loop.quit();
    };
    loop.runAfter(0.001, [&] { whenTimerFired = done; });
    loop.queueInLoop(task);
    loop.loop();
    require(done == total && whenTimerFired < total, "queued tasks starved timers");
}

void testTaskWaitDiagnostics() {
    trantor::EventLoop loop;
    loop.queueInLoop([] { std::this_thread::sleep_for(std::chrono::milliseconds(3)); });
    loop.queueInLoop([&] { loop.quit(); });
    loop.loop();
    if (trantor::io_diagnostics::enabled()) {
        const auto stats = loop.ioDiagnostics();
        require(stats.maxTaskDepth >= 2 && stats.maxTaskWaitUs >= 1000,
                "queued task depth or wait was not recorded");
    }
}

void testReadyBatchRemovalAndReuse() {
    trantor::EventLoop loop;
    int fds[2][2];
    alignas(trantor::Channel) unsigned char storage[2][sizeof(trantor::Channel)];
    trantor::Channel* channels[2]{};
    int calls[2]{};
    int replacementPeer = -1;
    int replacementCalls = 0;
    bool replaced = false;
    for (int i = 0; i < 2; ++i) {
        require(socketpair(AF_UNIX, SOCK_STREAM, 0, fds[i]) == 0, "batch reuse socketpair");
        channels[i] = new (storage[i]) trantor::Channel(&loop, fds[i][0]);
        channels[i]->setReadCallback([&, i] {
            ++calls[i];
            char byte;
            require(read(fds[i][0], &byte, 1) == 1, "batch reuse read");
            if (replaced) return;
            replaced = true;
            const int other = 1 - i;
            const int oldFd = fds[other][0];
            channels[other]->disableAll();
            channels[other]->remove();
            channels[other]->~Channel();
            close(oldFd);
            close(fds[other][1]);
            int fresh[2];
            require(socketpair(AF_UNIX, SOCK_STREAM, 0, fresh) == 0, "replacement socketpair");
            if (fresh[0] != oldFd) {
                require(dup2(fresh[0], oldFd) == oldFd, "replacement fd reuse");
                close(fresh[0]);
            }
            fds[other][0] = oldFd;
            replacementPeer = fresh[1];
            channels[other] = new (storage[other]) trantor::Channel(&loop, oldFd);
            channels[other]->setReadCallback([&, oldFd] {
                char c;
                require(read(oldFd, &c, 1) == 1, "replacement read");
                ++replacementCalls;
                loop.quit();
            });
            channels[other]->enableReading();
            require(write(replacementPeer, "n", 1) == 1, "prime replacement");
        });
        channels[i]->enableReading();
        require(write(fds[i][1], "o", 1) == 1, "prime old channel");
    }
    loop.runAfter(1.0, [&] { loop.quit(); });
    loop.loop();
    for (auto* channel : channels) {
        channel->disableAll();
        channel->remove();
        channel->~Channel();
    }
    for (int i = 0; i < 2; ++i) close(fds[i][0]);
    // One original peer was closed during replacement.
    if (calls[0]) close(fds[0][1]); else close(fds[1][1]);
    if (replacementPeer >= 0) close(replacementPeer);
    require(calls[0] + calls[1] == 1 && replacementCalls == 1,
            "stale event dispatched to replacement channel");
}

void testReadyBatchExceptionCleanup() {
    trantor::EventLoop loop;
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "exception socketpair");
    trantor::Channel channel(&loop, pair[0]);
    bool cleaned = false, caught = false;
    channel.setReadCallback([] { throw std::runtime_error("ready callback failure"); });
    channel.enableReading();
    loop.runOnQuit([&] {
        channel.disableAll();
        channel.remove();
        cleaned = true;
    });
    require(write(pair[1], "x", 1) == 1, "prime exception channel");
    try { loop.loop(); } catch (const std::runtime_error&) { caught = true; }
    close(pair[0]);
    close(pair[1]);
    require(cleaned && caught, "event exception cleanup");
}

void testReadyBatchFairness() {
    {
        trantor::EventLoop loop;
        constexpr size_t count = 96;
        std::array<std::array<int, 2>, count> fds{};
        std::vector<std::unique_ptr<trantor::Channel>> channels;
        std::array<unsigned, count> hits{};
        unsigned total = 0;
        for (size_t i = 0; i < count; ++i) {
            require(socketpair(AF_UNIX, SOCK_STREAM, 0, fds[i].data()) == 0, "hot socketpair");
            channels.emplace_back(new trantor::Channel(&loop, fds[i][0]));
            channels.back()->setReadCallback([&, i] {
                ++hits[i]; // Leave the socket readable throughout the test.
                if (total % 32 == 0) loop.queueInLoop([] {});
                if (++total == 4096) loop.quit();
            });
            channels.back()->enableReading();
            require(write(fds[i][1], "x", 1) == 1, "hot prime");
        }
        loop.loop();
        for (size_t i = 0; i < count; ++i) {
            channels[i]->disableAll();
            channels[i]->remove();
            close(fds[i][0]);
            close(fds[i][1]);
        }
        require(*std::min_element(hits.begin(), hits.end()) > 0, "hot fd starved");
    }
    for (size_t limit : {128u, 256u, 512u, 1024u}) {
        trantor::EventLoop loop;
        trantor::EventLoop::SchedulingOptions options;
        options.readyBatchLimit = limit;
        options.eventBudget = std::chrono::microseconds(100);
        options.taskBudget = std::chrono::microseconds(100);
        require(loop.setSchedulingOptions(options), "valid scheduling options rejected");
        auto invalid = options;
        invalid.readyBatchLimit = 0;
        require(!loop.setSchedulingOptions(invalid), "zero batch accepted");
        invalid.readyBatchLimit = 1025;
        require(!loop.setSchedulingOptions(invalid), "unbounded batch accepted");
        constexpr size_t count = 80;
        std::array<std::array<int, 2>, count> fds{};
        std::vector<std::unique_ptr<trantor::Channel>> channels(count);
        size_t handled = 0, atTask = count;
        bool posted = false, timerFired = false;
        for (size_t i = 0; i < count; ++i) {
            require(socketpair(AF_UNIX, SOCK_STREAM, 0, fds[i].data()) == 0, "batch socketpair");
            channels[i] = std::make_unique<trantor::Channel>(&loop, fds[i][0]);
            channels[i]->setReadCallback([&, i] {
                char byte;
                require(read(fds[i][0], &byte, 1) == 1, "batch read");
                ++handled;
                if (!posted) {
                    posted = true;
                    loop.queueInLoop([&] {
                        atTask = handled;
                        // Some of these channels can still be in the ready
                        // array. Removing them must not leave dangling pointers.
                        for (size_t j = count / 2; j < count; ++j) {
                            channels[j]->disableAll();
                            channels[j]->remove();
                            channels[j].reset();
                        }
                    });
                }
                std::this_thread::sleep_for(std::chrono::microseconds(100));
            });
            channels[i]->enableReading();
            require(write(fds[i][1], "x", 1) == 1, "batch prime");
        }
        loop.runAfter(0.02, [&] { timerFired = true; loop.quit(); });
        loop.loop();
        for (size_t i = 0; i < count; ++i) {
            if (channels[i]) {
                channels[i]->disableAll();
                channels[i]->remove();
                channels[i].reset();
            }
            close(fds[i][0]);
            close(fds[i][1]);
        }
        require(atTask < count && timerFired && handled >= count / 2,
                "ready batch starved queued work or timers");
    }
}

void testLoopQuitDrain() {
    trantor::EventLoop loop;
    unsigned done = 0;
    for (unsigned i = 0; i < 3000; ++i)
        loop.queueInLoop([&, i] { ++done; if (!i) loop.quit(); });
    loop.loop();
    require(done == 3000, "quit lost accepted tasks");
}

void testIdleAfterSlowCallback() {
    using Clock = std::chrono::steady_clock;
    trantor::EventLoop loop;
    auto wheel = make_segmented_shared<trantor::TimingWheel>(&loop, 1, 0.05f, 24);
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "slow idle socket pair");
    auto conn = make_segmented_shared<trantor::TcpConnectionImpl>(
        &loop, pair[0], trantor::InetAddress(), nullptr, nullptr, 1024, false, false);
    Clock::time_point sent, closed;
    conn->setRecvMsgCallback([&](const auto& c, auto* buf) {
        buf->retrieveAll();
        std::this_thread::sleep_for(std::chrono::milliseconds(1200));
        sent = Clock::now();
        c->send("x", 1);
    });
    conn->setCloseCallback([&](const auto&) { closed = Clock::now(); loop.quit(); });
    conn->enableKickingOff(1, wheel);
    conn->connectEstablished();
    loop.runAfter(0.1, [&] { require(write(pair[1], "a", 1) == 1, "slow idle write"); });
    loop.runAfter(5.0, [&] { loop.quit(); });
    loop.loop();
    require(sent != Clock::time_point{} && closed >= sent + std::chrono::seconds(1),
            "slow callback caused early idle close");
    conn->connectDestroyed();
    close(pair[1]);
}

void testOwnedPartialAndHalfClose() {
    trantor::EventLoop loop;
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "owned socket pair");
    int size = 4096;
    require(setsockopt(pair[0], SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) == 0,
            "small send buffer");
    require(fcntl(pair[0], F_SETFL, O_NONBLOCK) == 0, "owned nonblocking");
    timeval timeout{}; timeout.tv_sec = 4;
    setsockopt(pair[1], SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    auto conn = make_segmented_shared<trantor::TcpConnectionImpl>(
        &loop, pair[0], trantor::InetAddress(), nullptr, nullptr, 1024, false, false);
    unsigned closes = 0;
    conn->setCloseCallback([&](const auto&) { ++closes; loop.quit(); });
    conn->connectEstablished();
    std::string expected;
    for (int i = 0; i < 4; ++i) {
        std::string payload(128 * 1024 + i * 17, static_cast<char>('a' + i));
        expected += payload;
        trantor::MsgBuffer buf(payload.size());
        buf.append(payload);
        conn->send(std::move(buf));
        require(buf.readableBytes() == 0, "owned buffer was not transferred");
    }
    require(conn->pendingWriteBytes() > 0, "partial send was not exercised");
    require(shutdown(pair[1], SHUT_WR) == 0, "peer half close");
    std::string received;
    std::thread reader([&] {
        char chunk[2048];
        while (received.size() < expected.size()) {
            auto n = read(pair[1], chunk, sizeof(chunk));
            if (n <= 0) break;
            received.append(chunk, n);
        }
    });
    loop.runAfter(6.0, [&] { loop.quit(); });
    loop.loop();
    reader.join();
    require(closes == 1 && received == expected && conn->pendingWriteBytes() == 0,
            "partial write or half close lost ordered data");
    conn->connectDestroyed();
    close(pair[1]);
}

void testWriteBackpressure() {
    auto makePair = [] (int (&pair)[2]) {
        require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "backpressure socket pair");
        int size = 4096;
        require(setsockopt(pair[0], SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) == 0 &&
                fcntl(pair[0], F_SETFL, O_NONBLOCK) == 0, "backpressure socket options");
        timeval timeout{}; timeout.tv_sec = 2;
        setsockopt(pair[1], SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    };
    trantor::WriteBackpressureLimits limits;
    limits.enabled = true;
    limits.lowWaterBytes = 1024;
    limits.highWaterBytes = 4096;
    limits.maxConnectionBytes = 256 * 1024;
    limits.maxLoopBytes = limits.maxGlobalBytes = 512 * 1024;
    limits.slowTimeoutSeconds = .03;
    std::string payload(128 * 1024, 'x');
    for (int mode = 0; mode < 3; ++mode) {
        trantor::EventLoop loop;
        int pair[2]; makePair(pair);
        auto conn = make_segmented_shared<trantor::TcpConnectionImpl>(
            &loop, pair[0], trantor::InetAddress(), nullptr, nullptr, 1024, false, false);
        int closes = 0, reads = 0;
        conn->setCloseCallback([&](const auto&) { ++closes; loop.quit(); });
        conn->setRecvMsgCallback([&](const auto&, auto* buf) {
            ++reads; buf->retrieveAll(); loop.quit();
        });
        conn->connectEstablished();
        auto config = limits;
        if (mode == 0) config.maxConnectionBytes = config.highWaterBytes;
        if (mode == 2) config.slowTimeoutSeconds = 1;
        require(conn->setWriteBackpressure(config), "backpressure configuration");
        conn->send(payload);
        if (mode == 0) {
            require(closes == 1, "connection limit did not close");
        } else {
            require(conn->pendingWriteBytes() >= config.highWaterBytes, "high water not reached");
            std::thread reader;
            if (mode == 2) reader = std::thread([&] {
                size_t received = 0;
                char data[4096];
                while (received < payload.size()) {
                    auto n = read(pair[1], data, sizeof(data));
                    if (n <= 0) return;
                    received += static_cast<size_t>(n);
                }
                (void)write(pair[1], "r", 1);
            });
            loop.runAfter(2.0, [&] { loop.quit(); });
            loop.loop();
            if (reader.joinable()) reader.join();
            if (mode == 1) require(closes == 1, "slow connection timeout");
            else require(reads == 1 && !conn->pendingWriteBytes(), "low water did not resume reads");
        }
        conn->connectDestroyed();
        close(pair[1]);
    }
    for (bool global : {false, true}) {
        trantor::EventLoop loop;
        int a[2], b[2]; makePair(a); makePair(b);
        auto first = make_segmented_shared<trantor::TcpConnectionImpl>(
            &loop, a[0], trantor::InetAddress(), nullptr, nullptr, 1024, false, false);
        auto second = make_segmented_shared<trantor::TcpConnectionImpl>(
            &loop, b[0], trantor::InetAddress(), nullptr, nullptr, 1024, false, false);
        first->connectEstablished(); second->connectEstablished();
        auto config = limits;
        config.slowTimeoutSeconds = 2;
        if (global) config.maxGlobalBytes = 80 * 1024;
        else config.maxLoopBytes = 80 * 1024;
        require(first->setWriteBackpressure(config) && second->setWriteBackpressure(config),
                "shared backpressure configuration");
        const std::string data(64 * 1024, 'b');
        first->send(data);
        require(first->pendingWriteBytes() > 40 * 1024, "shared budget setup");
        second->send(data);
        require(!second->connected(), "shared backpressure budget exceeded");
        first->forceClose();
        first->connectDestroyed(); second->connectDestroyed();
        close(a[1]); close(b[1]);
    }
}

void testCrossThreadPooledSends() {
    trantor::EventLoop loop;
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "cross-thread socketpair");
    require(fcntl(pair[0], F_SETFL, O_NONBLOCK) == 0, "cross-thread nonblock");
    timeval timeout{};
    timeout.tv_sec = 3;
    require(setsockopt(pair[1], SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0,
            "cross-thread receive timeout");
    auto conn = make_segmented_shared<trantor::TcpConnectionImpl>(
        &loop, pair[0], trantor::InetAddress(), nullptr, nullptr, 1024, false, false);
    conn->connectEstablished();

    std::string payload(96, 'x');
    payload[5] = '\0';
    const std::string header = "H:";
    const std::string expected = payload + payload + payload + payload + header + payload + payload;
    bool streamOk = false;
    std::thread producer([&] {
        std::string data = payload;
        conn->send(data.data(), data.size());
        conn->send(static_cast<const void *>(data.data()), data.size());
        conn->send(data);
        std::string moved = data;
        conn->send(std::move(moved));
        conn->sendHeaderAndBody(header, {}, data);
        auto stream = conn->sendAsyncStream(false);
        streamOk = stream->send(data.data(), data.size());
        stream->close();
        std::fill(data.begin(), data.end(), 'z');
    });
    producer.join();
    std::string received;
    std::thread reader([&] {
        char buf[1024];
        while (received.size() < expected.size()) {
            const auto n = read(pair[1], buf, sizeof(buf));
            if (n <= 0) break;
            received.append(buf, static_cast<size_t>(n));
        }
        loop.queueInLoop([&] { loop.quit(); });
    });
    loop.runAfter(5.0, [&] { loop.quit(); });
    loop.loop();
    reader.join();
    conn->connectDestroyed();
    close(pair[1]);
    require(streamOk && received == expected, "cross-thread pooled send order or data lost");
}

void testMsgBufferPooledStorage() {
    trantor::MsgBuffer buffer(100);
    require(buffer.writableBytes() == 100, "MsgBuffer initial writableBytes changed");
    require(buffer.readableBytes() == 0, "MsgBuffer initial readableBytes changed");
    buffer.append("abcde", 5);
    require(buffer.readableBytes() == 5, "MsgBuffer append failed");
    buffer.append(std::string(100, 'x'));
    require(buffer.readableBytes() == 105 && buffer.writableBytes() == 111,
            "MsgBuffer growth capacity mismatch");
    buffer.retrieve(100);
    require(buffer.readableBytes() == 5 && buffer.peek()[0] == 'x',
            "MsgBuffer retrieve mismatch");
    buffer.append(std::string(112, 'c'));
    require(buffer.readableBytes() == 117 && buffer.writableBytes() == 99,
            "MsgBuffer compact-growth mismatch");

    // Copy must own an independent block.
    trantor::MsgBuffer copy(buffer);
    require(copy.readableBytes() == buffer.readableBytes() && copy.peek()[0] == 'x',
            "MsgBuffer copy mismatch");
    copy.retrieveAll();
    require(copy.readableBytes() == 0 && buffer.readableBytes() == 117,
            "MsgBuffer copy shares storage unexpectedly");

    trantor::MsgBuffer prefixed(4096);
    prefixed.append("body", 4);
    prefixed.addInFront("head", 4);
    trantor::MsgBuffer prefixCopy(prefixed);
    require(std::string(prefixCopy.peek(), prefixCopy.readableBytes()) == "headbody" &&
                prefixCopy.writableBytes() == prefixed.writableBytes(),
            "copy lost prepend data or capacity");

    // Move must preserve the pointer (pooled block ownership is transferred).
    const char *peek = buffer.peek();
    trantor::MsgBuffer moved(std::move(buffer));
    require(moved.peek() == peek && moved.readableBytes() == 117,
            "MsgBuffer move changed storage pointer");
    buffer.append("hello", 5);
    require(buffer.readableBytes() == 5 && buffer.peek()[0] == 'h',
            "MsgBuffer moved-from reuse failed");

    // Large buffers grow through the shared block pool and shrink back on retrieveAll.
    trantor::MsgBuffer big(256);
    const std::string large(64 * 1024, 'z');
    big.append(large);
    require(big.readableBytes() == large.size() && big.peek()[large.size() - 1] == 'z',
            "MsgBuffer large grow failed");
    big.retrieveAll();
    require(big.readableBytes() == 0 && big.writableBytes() == 256,
            "MsgBuffer large retrieveAll did not shrink");

    // Zero-capacity construction and prepend semantics.
    trantor::MsgBuffer zero(0);
    require(zero.writableBytes() == 0, "MsgBuffer zero capacity mismatch");
    zero.append("a", 1);
    require(zero.readableBytes() == 1, "MsgBuffer zero-capacity append failed");
    trantor::MsgBuffer front(16);
    front.append("tail", 4);
    front.addInFront("head", 4);
    require(front.readableBytes() == 8 &&
                std::string(front.peek(), front.readableBytes()) == "headtail",
            "MsgBuffer addInFront failed");
}

int connectLoopbackTcp(std::uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    require(fd >= 0, "socket failed");
    timeval tv{};
    tv.tv_sec = 3;
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

void testReadBufferRetention() {
    using trantor::MsgBuffer;
    constexpr size_t prefix = MsgBuffer::kBufferOffset;
    constexpr size_t limit = 16 * 1024 - prefix;
    for (size_t configured : {511, 512, 513, 519, 520, 1024, 2048}) {
        const size_t initial = configured - prefix;
        MsgBuffer buffer(initial);
        buffer.append(std::string(limit, 'a'));
        buffer.retrieveAll();
        require(buffer.writableBytes() == (configured < 512 ? initial : limit),
                "retention must use configured size including prefix");
        // Configurations of at least 512 bytes retain buffers up to 64 KiB.
        buffer.append(std::string(64 * 1024 + 1, 'b'));
        buffer.retrieveAll();
        require(buffer.writableBytes() == initial, "oversized block not returned");
    }

    // Repeatedly fill the current writable region as readFd does on a burst.
    for (size_t configured : {512, 1024, 2048}) {
        MsgBuffer buffer(configured - prefix);
        const std::string payload(10240, 'x');
        for (int round = 0; round < 100; ++round) {
            const char* start = buffer.peek();
            while (buffer.readableBytes() < payload.size()) {
                buffer.ensureWritableBytes(configured - prefix);
                const auto left = payload.size() - buffer.readableBytes();
                buffer.append(payload.data(), std::min(left, buffer.writableBytes()));
            }
            require(buffer.readableBytes() == payload.size(), "burst length changed");
            buffer.retrieveAll();
            require(buffer.writableBytes() >= payload.size() &&
                        buffer.writableBytes() <= 64 * 1024 - prefix,
                    "fragmented read crossed retention boundary");
            if (round) require(buffer.peek() == start, "warm block was replaced");
        }
        buffer.releaseStorage();
        require(buffer.writableBytes() == 0, "explicit idle release retained storage");
    }
}

void testReadFdNonBlocking() {
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "readFd socket pair");
    require(fcntl(pair[0], F_SETFL, O_NONBLOCK) == 0, "nonblocking readFd");
    trantor::MsgBuffer buffer(32);
    trantor::io_diagnostics::reset();
    int error = 0;
    size_t offered = 0;
    require(buffer.readFd(pair[0], &error, &offered, 8) == -1 &&
                (error == EAGAIN || error == EWOULDBLOCK) &&
                offered == 8 && buffer.readableBytes() == 0, "empty nonblocking read");
    require(write(pair[1], "abcdef", 6) == 6, "readFd write");
    require(buffer.readFd(pair[0], &error, &offered, 0) == 0 && offered == 0,
            "zero budget consumed data");
    require(buffer.readFd(pair[0], &error, &offered, 2) == 2 && offered == 2,
            "readFd exceeded remaining budget");
    require(buffer.readFd(pair[0], &error, &offered, 8) == 4 && offered == 8,
            "readFd short read");
    close(pair[1]);
    require(buffer.readFd(pair[0], &error, &offered, 8) == 0 &&
                buffer.read(6) == "abcdef", "EOF discarded readable data");
    if (trantor::io_diagnostics::enabled()) {
        const auto stats = trantor::io_diagnostics::snapshot();
        require(stats.reads == 4 && stats.readBytes == 6 && stats.readFull == 1 &&
                    stats.readShort == 1 && stats.readAgain == 1 && stats.readEof == 1,
                "per-loop read counters mismatch");
    }
    close(pair[0]);
}

void testSmallReadvBudget() {
    int pair[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "readv socketpair");
    require(fcntl(pair[0], F_SETFL, O_NONBLOCK) == 0, "readv nonblocking");
    trantor::MsgBuffer buffer(1016, trantor::MsgBuffer::LazyInit{});
    const std::string payload(400, 'v');
    require(write(pair[1], payload.data(), payload.size()) == 400, "readv prime");
    int error = 0;
    size_t offered = 0;
    require(buffer.readFd(pair[0], &error, &offered, 200) == 200 && offered == 200,
            "readv must respect byte budget");
    require(buffer.readFd(pair[0], &error, &offered, 200) == 200 && offered <= 200,
            "readv remainder");
    require(buffer.read(400) == payload, "readv payload mismatch");
    buffer.releaseStorage();
    require(write(pair[1], payload.data(), payload.size()) == 400, "readv second prime");
    require(buffer.readFd(pair[0], &error, &offered) == 400 &&
                buffer.read(400) == payload, "readv overflow copy");
    buffer.releaseStorage();
    require(write(pair[1], "x", 1) == 1 && buffer.readFd(pair[0], &error) == 1,
            "small first read");
    buffer.retrieveAll();
    require(write(pair[1], payload.data(), payload.size()) == 400, "reuse prime");
    require(buffer.readFd(pair[0], &error, &offered) == 120 && offered == 120,
            "reused small buffer uses direct read");
    require(buffer.readFd(pair[0], &error) == 280 && buffer.read(400) == payload,
            "reused buffer remainder");
    close(pair[0]);
    close(pair[1]);
}

void testBoundedReservation() {
    trantor::MsgBuffer buffer(16);
    buffer.append("abcdefghijkl", 12);
    buffer.retrieve(8);
    buffer.reserveWritableBytes(32);
    require(buffer.readableBytes() == 4 && buffer.writableBytes() == 32 &&
                std::string(buffer.peek(), 4) == "ijkl", "bounded reservation");
    bool rejected = false;
    try { buffer.reserveWritableBytes(std::numeric_limits<size_t>::max()); }
    catch (const std::bad_alloc &) { rejected = true; }
    require(rejected && buffer.readableBytes() == 4, "reservation overflow");
}

void testBatchedConnectionDestruction() {
    trantor::EventLoop loop;
    constexpr size_t count = 130;
    std::vector<std::shared_ptr<trantor::TcpConnectionImpl>> connections;
    std::array<int, count> peers{};
    unsigned disconnected = 0;
    for (size_t i = 0; i < count; ++i) {
        int pair[2];
        require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair) == 0, "destroy socketpair");
        peers[i] = pair[1];
        auto conn = make_segmented_shared<trantor::TcpConnectionImpl>(
            &loop, pair[0], trantor::InetAddress());
        conn->setConnectionCallback([&](const auto &c) {
            if (!c->connected()) ++disconnected;
        });
        conn->connectEstablished();
        connections.push_back(std::move(conn));
    }
    // Exercise both owner-loop and remote queues past their batch limits.
    for (size_t i = 0; i < count / 2; ++i)
        loop.queueConnectionDestruction(connections[i]);
    std::thread producer([&] {
        for (size_t i = count / 2; i < count; ++i)
            loop.queueConnectionDestruction(connections[i]);
    });
    producer.join();
    require(disconnected == 0, "connection destroyed synchronously");
    loop.queueInLoop([&] { loop.quit(); });
    loop.loop();
    require(disconnected == count, "batched destruction lost connections on quit");
    connections.clear();
    for (int fd : peers) close(fd);
}

void testTrantorIoLimits() {
    constexpr size_t budget = 65536;
    char path[] = "/tmp/bh-trantor-XXXXXX";
    int file = mkstemp(path);
    require(file >= 0, "temporary file failed");
    struct Cleanup {
        int fd;
        const char* name;
        ~Cleanup() { close(fd); unlink(name); }
    } cleanup{file, path};
    require(ftruncate(file, 8 * budget) == 0, "file setup failed");
    trantor::MsgBuffer buf(16384);
    int error = 0;
    for (int turn = 0; turn < 4; ++turn) {
        size_t left = budget;
        while (left) {
            size_t offered = 0;
            auto n = buf.readFd(file, &error, &offered, left);
            require(n > 0 && size_t(n) == offered && offered <= left, "read exceeded budget");
            left -= offered;
        }
    }

    for (bool truncateFile : {false, true}) {
        trantor::EventLoop loop;
        int listener = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t len = sizeof(addr);
        require(bind(listener, reinterpret_cast<sockaddr*>(&addr), len) == 0 &&
                listen(listener, 1) == 0 &&
                getsockname(listener, reinterpret_cast<sockaddr*>(&addr), &len) == 0,
                "listener setup failed");
        int peer = connectLoopbackTcp(ntohs(addr.sin_port));
        require(peer >= 0, "loopback connection failed");
        int fd = accept(listener, nullptr, nullptr);
        close(listener);
        require(!bh_net::TlsCapabilities::shouldRequestKtls(fd), "loopback kTLS policy");
        require(!bh_net::TlsCapabilities::detectSocket(fd).hardwareEnabled(),
                "loopback should not select hardware TLS");
        require(fd >= 0 && fcntl(fd, F_SETFL, O_NONBLOCK) == 0, "accept failed");
        auto conn = make_segmented_shared<trantor::TcpConnectionImpl>(
            &loop, fd, trantor::InetAddress());
        int closes = 0;
        conn->setCloseCallback([&](const auto&) { ++closes; loop.quit(); });
        conn->connectEstablished();
        if (truncateFile) {
            conn->sendFile(path, 17, 6 * budget);
            require(conn->bytesSent() > 0 && conn->bytesSent() <= budget,
                    "sendfile exceeded initial budget");
            require(ftruncate(file, 0) == 0, "truncate failed");
        } else {
            conn->shutdown();
            require(shutdown(peer, SHUT_WR) == 0, "peer shutdown failed");
        }
        loop.runAfter(2.0, [&] { loop.quit(); });
        loop.loop();
        close(peer);
        require(closes == 1, truncateFile ? "sendfile EOF stalled" : "shutdown EOF stalled");
        conn->connectDestroyed();
    }
}
}

static void testReadyBatch() {
    using Batch = trantor::ReadyBatchController;
    Batch batch;
    auto time = Batch::Clock::now();
    auto now = [&] { return time; };
    auto window = [&](int n) {
        for (int i = 0; i < 32; ++i)
            batch.observe(n, now);
    };
    for (int i = 0; i < 31; ++i) batch.opened(now);
    window(256);
    require(batch.limit(256) == 256, "fixed default");
    batch.enable(true);
    time += std::chrono::seconds(1);
    window(256);
    require(batch.limit(256) == 256, "few TCP channels");
    batch.opened(now);
    batch.observe(256, now);
    for (int i = 0; i < 31; ++i) batch.observe(1, now);
    require(batch.limit(256) == 256, "isolated spike");
    window(24);
    require(batch.limit(256) == 16 && batch.limit(4) == 4, "busy and bounded");
    for (int i = 0; i < 31; ++i) {
        batch.observe(-1, now);
        require(batch.limit(256) == 16, "interrupted wait");
        batch.observe(16, now);
    }
    require(batch.limit(256) == 256, "probe");
    batch.observe(128, now);
    require(batch.limit(256) == 16, "resume");
    for (int i = 0; i < 7; ++i) batch.opened(now);
    require(batch.limit(256) == 256, "burst restores ceiling");
    time += std::chrono::milliseconds(49);
    window(128);
    require(batch.limit(256) == 256, "hold during churn");
    time += std::chrono::seconds(1);
    window(128);
    require(batch.limit(256) == 16, "recovery");
    window(0);
    require(batch.limit(256) == 256, "idle");
    window(128);
    for (int i = 0; i < 8; ++i) batch.closed();
    require(batch.limit(256) == 256, "population dropped");
    batch.opened(now);
    window(128);
    batch.enable(false);
    require(batch.limit(256) == 256, "disable");
}

static void testCompactLayoutAndLazySubobjects() {
    // Print and guard the compacted object sizes so accidental bloat is caught.
    static_assert(sizeof(trantor::Channel) <= 64, "Channel grew beyond compact layout");
    static_assert(sizeof(trantor::TcpConnectionImpl) <= 368,
                  "TcpConnectionImpl grew beyond compact layout");

    trantor::EventLoopThread loopThread;
    loopThread.run();
    trantor::EventLoop *loop = loopThread.getLoop();

    // 1. Plain connection without idle / write queue / TLS / addr access.
    int pair1[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair1) == 0, "compact socketpair 1");
    require(fcntl(pair1[0], F_SETFL, O_NONBLOCK) == 0, "compact nonblock 1");
    trantor::TcpConnectionPtr conn1;
    std::atomic<bool> recvDone{false};
    std::atomic<bool> hwmHit{false};
    loop->runInLoop([&] {
        conn1 = make_segmented_shared<trantor::TcpConnectionImpl>(
            loop, pair1[0], trantor::InetAddress(), nullptr, nullptr, 512, false, false);
        require(conn1->isKeepAlive(), "default keepAlive");
        require(!conn1->isSSLConnection(), "plain is not SSL");
        require(!conn1->outputPending(), "no output pending initially");
        conn1->setHighWaterMarkCallback(
            [&](const trantor::TcpConnectionPtr &, size_t bytes) {
                if (bytes >= 8) hwmHit.store(true, std::memory_order_release);
            },
            8);
        conn1->setRecvMsgCallback([&](const trantor::TcpConnectionPtr &c, trantor::MsgBuffer *buf) {
            if (buf->readableBytes() >= 5) {
                std::string msg(buf->peek(), buf->readableBytes());
                buf->retrieveAll();
                c->send(msg);
                recvDone.store(true, std::memory_order_release);
            }
        });
        conn1->connectEstablished();
    });
    require(write(pair1[1], "hello", 5) == 5, "compact write 1");
    for (int i = 0; i < 100 && !recvDone.load(std::memory_order_acquire); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    require(recvDone.load(std::memory_order_acquire), "compact echo received");
    char echo[16]{};
    require(read(pair1[1], echo, 5) == 5 && std::string(echo, 5) == "hello", "compact echo body");

    // 2. IdleState allocate -> renew -> keepAlive release -> re-enable -> destroy.
    auto wheel = make_segmented_shared<trantor::TimingWheel>(loop, 10, 1.0f, 16);
    std::atomic<bool> idleOk{false};
    loop->runInLoop([&] {
        conn1->enableKickingOff(5, wheel);
        require(!conn1->isKeepAlive(), "idle enabled");
        conn1->keepAlive();
        require(conn1->isKeepAlive(), "keepAlive releases idleState");
        conn1->enableKickingOff(5, wheel);
        require(!conn1->isKeepAlive(), "idle re-enabled");
        idleOk.store(true, std::memory_order_release);
    });
    for (int i = 0; i < 100 && !idleOk.load(std::memory_order_acquire); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    require(idleOk.load(std::memory_order_acquire), "idle lifecycle ok");

    // 3. Concurrent lazy peerAddr() / localAddr() reads while connected.
    std::vector<std::thread> readers;
    for (int t = 0; t < 4; ++t) {
        readers.emplace_back([&] {
            for (int i = 0; i < 64; ++i) {
                (void)conn1->peerAddr();
                (void)conn1->localAddr();
            }
        });
    }
    for (auto &th : readers) th.join();

    // Destroy on I/O thread, then drop final shared_ptr on caller thread.
    std::atomic<bool> destroyed{false};
    loop->runInLoop([&] {
        conn1->forceClose();
        conn1->connectDestroyed();
        destroyed.store(true, std::memory_order_release);
    });
    for (int i = 0; i < 100 && !destroyed.load(std::memory_order_acquire); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    require(destroyed.load(std::memory_order_acquire), "compact destroy ok");
    conn1.reset();
    close(pair1[1]);

    // 4. First access to peerAddr()/localAddr() after connectDestroyed must not crash.
    int pair2[2];
    require(socketpair(AF_UNIX, SOCK_STREAM, 0, pair2) == 0, "compact socketpair 2");
    trantor::TcpConnectionPtr conn2;
    std::atomic<bool> postAddrOk{false};
    loop->runInLoop([&] {
        conn2 = make_segmented_shared<trantor::TcpConnectionImpl>(
            loop, pair2[0], trantor::InetAddress(), nullptr, nullptr, 512, false, false);
        conn2->connectDestroyed();
        require(conn2->peerAddr().toPort() == 0, "closed peerAddr empty");
        require(conn2->localAddr().toPort() == 0, "closed localAddr empty");
        postAddrOk.store(true, std::memory_order_release);
    });
    for (int i = 0; i < 100 && !postAddrOk.load(std::memory_order_acquire); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    require(postAddrOk.load(std::memory_order_acquire), "post-close addr ok");
    conn2.reset();
    close(pair2[1]);
    // Destroy TimingWheel on its owning loop.
    std::atomic<bool> wheelGone{false};
    loop->runInLoop([&] {
        wheel.reset();
        wheelGone.store(true, std::memory_order_release);
    });
    for (int i = 0; i < 100 && !wheelGone.load(std::memory_order_acquire); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    require(wheelGone.load(std::memory_order_acquire), "wheel released");
}

int main() {
    testCompactLayoutAndLazySubobjects();
    testReadyBatch();
    using bh_net::TlsCapabilities;
    require(!TlsCapabilities::detectSocket(-1).known, "invalid socket");
    require(!TlsCapabilities::detectInterface("").known, "empty interface");
    require(!TlsCapabilities::detectInterface(std::string_view("lo\0x", 4)).known, "embedded NUL");
    for (unsigned bits = 0; bits < 32; ++bits) {
        bh_net::TlsDeviceCapabilities caps;
        caps.known = bits & 1;
        caps.txSupported = bits & 2;
        caps.txEnabled = bits & 4;
        caps.rxSupported = bits & 8;
        caps.rxEnabled = bits & 16;
        require(caps.hardwareEnabled() == ((bits & 7) == 7 || (bits & 25) == 25),
                "hardware capability mismatch");
        require(caps.eligibleForKtls() == (bits == 31),
                "kTLS requires confirmed active offload in both directions");
    }
    testKtlsMissCache();
    testPreparedReceive();
    testBorrowedReceiveClose();
    testDuplexReadiness();
    testRawChannelReadiness();
    testConcurrentQuit();
    testIdleWheelBursts();
    testIdleRenewal();
    testLoopWakeups();
    testLoopTaskFairness();
    testTaskWaitDiagnostics();
    testReadyBatchFairness();
    testReadyBatchRemovalAndReuse();
    testReadyBatchExceptionCleanup();
    testLoopQuitDrain();
    testIdleAfterSlowCallback();
    testOwnedPartialAndHalfClose();
    testWriteBackpressure();
    testCrossThreadPooledSends();
    testMsgBufferPooledStorage();
    testReadBufferRetention();
    testReadFdNonBlocking();
    testSmallReadvBudget();
    testBoundedReservation();
    testBatchedConnectionDestruction();
    testTrantorIoLimits();
}
