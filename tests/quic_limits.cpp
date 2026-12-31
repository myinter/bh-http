#include "FileRead.hpp"
#include "bh_http/HttpClient.hpp"
#include <trantor/net/EventLoopThread.h>
#include <future>
#include "QuicRandom.hpp"
#include <array>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

using namespace bh_http;
using namespace bh_http::detail;

namespace {
void check(bool ok) {
    if (!ok) throw std::runtime_error("QUIC resource invariant failed");
}

void testFileWindow() {
    ServerConfig cfg;
    cfg.maxQuicMemoryBytes = 5 * 65536;
    QuicResources r(cfg);
    FileWindow<5> w;
    auto reserve = [&] { return r.reserve(65536); };
    check(reserve());
    for (int i = 0; i < 5; ++i) {
        check(w.acquireSlot(reserve));
        w.blocks[w.ready++].assign("abcd");
    }
    check(!w.acquireSlot(reserve) && !reserve());
    w.submitted = 4;
    auto* pinned = w.blocks[2].data();
    check(w.acknowledge(1) && w.consumed == 1);
    check(w.acknowledge(8) && w.submitted == 2 && w.blocks[0].data() == pinned);
    check(w.acknowledge(7) && w.ready == 1 && !w.submitted);
    check(w.acquireSlot(reserve));
    r.release(65536 * w.slots);
    check(!r.bytes.load());
}

void testLimits() {
    ServerConfig cfg;
    cfg.maxPendingQuicHandshakes = 1;
    cfg.maxQuicConnections = 2;
    cfg.maxQuicConnectionsPerIp = 1;
    QuicResources r(cfg);
    PooledString ip("127.0.0.1", BlockMemPool::global());
    check(r.admit(cfg, ip.view()));
    check(!r.admit(cfg, "::1"));
    r.established();
    check(!r.admit(cfg, ip.view()));
    check(r.admit(cfg, "::1"));
    check(!r.admit(cfg, "127.0.0.2"));
    check(!r.migrate(cfg, ip, "::1") && ip == "127.0.0.1");
    check(r.migrate(cfg, ip, "127.0.0.2") && r.byIp.size() == 2);
    r.retire(ip.view(), false);
    r.retire("::1", true);
    auto counters = r.snapshot();
    check(counters.activeConnections == 0 && counters.pendingHandshakes == 0 && r.byIp.empty());
    check(counters.pendingRejects == 1 && counters.connectionRejects == 1 && counters.ipRejects == 2);
    cfg.maxQuicConnectionsPerIp = 0;
    check(r.admit(cfg, ip.view()));
    r.established();
    check(r.admit(cfg, ip.view()) && r.byIp.empty());
    r.retire(ip.view(), false);
    r.retire(ip.view(), true);
}

void testMemory() {
    ServerConfig cfg;
    cfg.maxQuicMemoryBytes = 1024;
    QuicResources r(cfg);
    auto* p = static_cast<unsigned char*>(r.zeroed(4, 16, &r));
    check(p && !p[63]);
    p[0] = 42;
    auto charged = r.bytes.load();
    check(!r.resize(p, 1025, &r) && r.bytes == charged && p[0] == 42);
    check(!r.zeroed(SIZE_MAX, 2, &r));
    p = static_cast<unsigned char*>(r.resize(p, 256, &r));
    check(p && p[0] == 42 && r.bytes == charged + 192);
    p = static_cast<unsigned char*>(r.resize(p, 16, &r));
    check(p && p[0] == 42 && r.bytes == charged - 48);
    r.freeBlock(p, &r);
    check(r.bytes == 0 && r.memoryRejects == 1);
    check(r.snapshot().protocolPoolBytes == 0 && r.snapshot().protocolPoolPeakBytes > 0);
    {
        ServerConfig largeCfg;
        largeCfg.maxQuicMemoryBytes = 1024 * 1024;
        QuicResources large(largeCfg);
        auto* block = static_cast<unsigned char*>(large.allocate(65536, &large));
        check(block && large.protocolPoolBytes >= large.bytes);
        block[0] = 73;
        auto* same = static_cast<unsigned char*>(large.resize(block, 65000, &large));
        check(same == block && same[0] == 73);
        auto peak = large.protocolPoolPeakBytes.load();
        auto* small = static_cast<unsigned char*>(large.resize(same, 16, &large));
        check(small && small[0] == 73 && large.protocolPoolBytes < peak);
        large.freeBlock(small, &large);
        check(!large.bytes && !large.protocolPoolBytes && large.protocolPoolPeakBytes == peak);
    }
    std::vector<std::thread> workers;
    for (int i = 0; i < 8; ++i) {
        workers.emplace_back([&] {
            for (int j = 0; j < 2000; ++j) {
                if (!r.reserve(300)) continue;
                check(r.bytes <= r.limit);
                r.release(300);
            }
        });
    }
    for (auto& worker : workers) worker.join();
    check(!r.bytes);
}

int attempts;
bool failRandom(uint8_t*, size_t) noexcept { return false; }
bool failToken(uint8_t* p, size_t n) noexcept {
    return ++attempts == 1 && randomBytes(p, n);
}
void testEntropy() {
    QuicResources r(ServerConfig{});
    ngtcp2_cid cid{};
    ngtcp2_stateless_reset_token token{};
    QuicRandom initial{r, failRandom};
    check(!initial.connectionId(cid, 16, nullptr) && !cid.datalen);
    QuicRandom renewal{r, failToken};
    check(!renewal.connectionId(cid, 16, &token) && !cid.datalen);
    QuicRandom transport{r, failRandom};
    ngtcp2_rand_ctx context{&transport};
    uint8_t data[16];
    QuicRandom::transport(data, sizeof(data), &context);
    check(transport.failed && !data[0]);
    nghttp3_conn* http = nullptr;
    nghttp3_callbacks cb{};
    nghttp3_settings settings;
    nghttp3_settings_default(&settings);
    QuicRandom h3{r, failRandom};
    check(h3.createHttp(&http, cb, settings, nullptr, nullptr) == NGHTTP3_ERR_CALLBACK_FAILURE);
    if (http) nghttp3_conn_del(http);
    check(r.randomFailures == 4);
    QuicRandom next{r};
    check(next.connectionId(cid, 16, &token) && cid.datalen == 16);
    http = nullptr;
    check(!next.createHttp(&http, cb, settings, nullptr, nullptr));
    nghttp3_conn_del(http);
}

// Integration fixture: only stdin/stdout exposes counters, never a public route.
int serve(char** argv) {
    ServerConfig cfg;
    cfg.host = "127.0.0.1";
    cfg.port = static_cast<uint16_t>(std::stoi(argv[1]));
    cfg.tlsCertPath = argv[2];
    cfg.tlsKeyPath = argv[3];
    cfg.ioThreads = cfg.workers = 1;
#ifdef __APPLE__
    cfg.pinThreadsToCpu = false; // loopback protocol fixture
#endif
    cfg.enableHttp3 = true;
    cfg.maxPendingQuicHandshakes = 1;
    cfg.quicHandshakeTimeoutMs = 600;
    cfg.maxQuicConnectionsPerIp = 1;
    cfg.maxQuicMemoryBytes = std::stoull(argv[4]);
    cfg.maxQueuedResponseBytes = std::stoull(argv[5]);
    Server server(cfg);
    server.get("/large", [](const Request&) {
        // An in-memory body still has to fit the listener's QUIC budget.
        return Response::text(Status::Ok, std::string(2 * 1024 * 1024, 'x'));
    });
    server.get("/file", [path = std::string(argv[2]) + ".data"](const Request&) {
        Response response;
        response.sendFile(path, 512 * 1024 + 3);
        return response;
    }, Dispatch::Inline);
    server.get("/missing-file", [](const Request&) {
        Response response;
        response.sendFile("not-a-real-file", 2 * 1024 * 1024);
        return response;
    });
    server.get("/limit", [](const Request&) { return Response::text(Status::Ok, "oversized"); });
    server.get("/ok", [](const Request&) { return Response::text(Status::Ok, "ok"); });
    server.start();
    auto report = [&] {
        auto s = server.quicStats();
        std::cout << s.activeConnections << ' ' << s.pendingHandshakes << ' '
                  << s.memoryBytes << ' ' << s.handshakesCompleted << ' '
                  << s.handshakeTimeouts << ' ' << s.pendingRejects << ' '
                  << s.ipRejects << ' ' << s.memoryRejects << ' ' << ResponseFile::handles() << std::endl;
    };
    report();
    std::string cmd;
    while (std::getline(std::cin, cmd) && cmd != "stop") {
        if (cmd == "reject") server.blockingPool().stop();
        report();
    }
    server.stop();
    check(ResponseFile::handles() == 0);
    return 0;
}
}

int main(int argc, char** argv) {
    if (argc == 3) {
        trantor::EventLoopThread io;
        io.run();
        bh_net::CoroutinePool pool(1, 8, false);
        HttpClientConfig cfg;
        cfg.version = HttpVersion::Http3;
        cfg.maxResponseBodyBytes = 2;
        HttpClient client(io.getLoop(), cfg);
        const bool trusted = std::string_view(argv[2]) == "trusted";
        const int count = trusted ? 4 : 1;
        std::array<std::promise<bool>, 4> done;
        auto run = [&](int index) -> bh_net::Task {
            for (int n = 0; n < 2; ++n) {
                if (trusted && index == 0 && n == 0) {
                    auto url = std::string(argv[1]);
                    url.replace(url.rfind('/'), std::string::npos, "/limit");
                    auto limited = co_await client.get(url, std::chrono::seconds(2));
                    if (limited.error != bh_net::ClientError::Overloaded) {
                        done[index].set_value(false);
                        co_return;
                    }
                }
                auto reply = co_await client.get(argv[1], std::chrono::seconds(2));
                if (!trusted) {
                    done[index].set_value(!reply && reply.error != bh_net::ClientError::Timeout);
                    co_return;
                }
                if (!reply || reply.value.status() != Status::Ok || reply.value.body() != "ok") {
                    done[index].set_value(false);
                    co_return;
                }
            }
            done[index].set_value(true);
        };
        for (int i = 0; i < count; ++i) check(pool.dispatch(run(i)));
        bool ok = true;
        for (int i = 0; i < count; ++i) ok &= done[i].get_future().get();
        client.close();
        return ok ? 0 : 1;
    }
    if (argc == 6) return serve(argv);
    testFileWindow();
    testLimits();
    testMemory();
    testEntropy();
}
