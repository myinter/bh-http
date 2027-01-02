#pragma once
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/net/TcpConnection.h>

#include "HttpTypes.hpp"
#include "bh_net/TlsCapabilities.hpp"
#include "Router.hpp"
#include "WebSocket.hpp"
#include "bh_net/ClientTypes.hpp"
#include "bh_net/ConnectionHub.hpp"
#include "bh_net/Runtime.hpp"
#include "bh_net/TcpEndpoint.hpp"
#include "bh_net/UdpEndpoint.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace bh_http
{

    using bh_net::sleepFor;

    using CPUCoreType = multi_platforms::CPUCoreType;
    using CPUCoreInfo = multi_platforms::CPUCoreInfo;
    using ThreadRole = bh_net::ThreadRole;
    using ThreadAffinityInfo = bh_net::ThreadAffinityInfo;
    using ThreadAffinitySelector = bh_net::ThreadAffinitySelector;
    using DispatchLocality = bh_net::DispatchLocality;
    using WorkerLoopTopology = bh_net::WorkerLoopTopology;
    using WorkerDispatchSelector = bh_net::WorkerDispatchSelector;
    using TopologyThreadPlan = bh_net::TopologyThreadPlan;

    // Additional HTTP/HTTPS listener sharing the same Server runtime/thread pools.
    // 同一 Server 上追加的 HTTP/HTTPS 监听配置，复用 I/O/Worker/BlockingIo 线程池。
    struct HttpListenerConfig
    {
        std::string host = "127.0.0.1";
        std::uint16_t port = 0;
        std::string tlsCertPath;
        std::string tlsKeyPath;
        bool enableHttp2 = false;
        // 该监听接口每个连接的接收缓冲初始容量；0 表示继承 ServerConfig::initialReadBufferBytes。
        // 0 inherits ServerConfig::initialReadBufferBytes.
        std::size_t initialReadBufferBytes = 0;
    };

    // Per-role CoroutinePool sizing: threads=0 falls back to the general workers pool.
    // 按协议角色独立配置的协程工作池：threads=0 时回退复用通用 workers 池；默认每线程 4 个协程。
    struct RolePoolConfig
    {
        unsigned threads = 0;
        std::size_t coroutinesPerThread = 4;
    };

    enum class IoBackend { Epoll, Auto, IoUring };

    struct ServerConfig
    {
        std::string host = "127.0.0.1";
        std::uint16_t port = 8080;
        unsigned ioThreads = 0;                                                  // 0 -> auto-sized from CPU Cluster/CCD topology (~1 I/O per 6-8 worker physical cores)
        unsigned workers = 0;                                                    // 0 -> auto-sized from CPU Cluster/CCD topology
        unsigned blockingIoThreads = 0;                                          // 0 -> auto-sized dedicated BlockingIo threads (scales with workers)
        unsigned workerCoresPerIoThread = 0;                                     // 0 -> default 6-8 worker physical cores per I/O thread
        std::size_t coroutinesPerWorker = 4;                                     // Default 4 coroutines per worker thread | 默认每线程 4 个协程
        std::size_t maxInlineCoroutinesPerIoLoop = 0;                            // 0 = unlimited; >0 caps active Dispatch::Inline coroutines per I/O loop | 单 I/O 线程内联协程并发上限（0 表示不限）
        unsigned workerIdleSpinCount = bh_net::EventLoop::kDefaultIdleSpinCount; // Idle spin iterations before parking (0 disables) | 空闲自旋次数，0 表示直接休眠
        RolePoolConfig httpPool;                                                 // Dedicated HTTP/1.1+2+3 worker pool | HTTP 专用工作池
        RolePoolConfig wsPool;                                                   // Dedicated WebSocket worker pool    | WebSocket 专用工作池
        RolePoolConfig tcpPool;                                                  // Dedicated Raw TCP worker pool      | Raw TCP 专用工作池
        RolePoolConfig udpPool;                                                  // Dedicated Raw UDP worker pool      | Raw UDP 专用工作池
        std::size_t maxBodyBytes = 2 * 1024 * 1024;
        // 默认监听接口与服务端所有接口的接收缓冲初始容量（默认 1024 B，含 8B 预留偏移）；
        // 额外 HTTP 监听与 TCP 接口可在注册时单独覆盖。
        std::size_t initialReadBufferBytes = trantor::MsgBuffer::kDefaultInitialReadBufferBytes;
        // 连接级 socket 选项（默认保持原有行为）；CON-1M 等长连接场景建议关闭 tcpKeepAlive。
        bool tcpNoDelay = true;
        bool tcpKeepAlive = true;
        // 可选 TLS 1.3 cipher suites 优先级（OpenSSL 格式，例如
        // "TLS_AES_128_GCM_SHA256:TLS_CHACHA20_POLY1305_SHA256:TLS_AES_256_GCM_SHA384"）；
        // 为空时使用 OpenSSL 默认顺序。
        std::string tls13CipherSuites;
        std::size_t maxWsMessageBytes = 4 * 1024 * 1024;
        unsigned idleTimeoutSeconds = 30;
        std::string hugePages = "off";
        bool pinThreadsToCpu = true;
        // Give each I/O thread its own SO_REUSEPORT Acceptor (zero cross-thread accept handoff).
        // Automatically falls back to a single Acceptor on platforms without SO_REUSEPORT.
        // 为每个 I/O 线程创建独立的 SO_REUSEPORT Acceptor（零跨线程建连分发，显著提升短连接吞吐）。
        bool perIoThreadAcceptor = true;
        std::string allowedOrigin;
        std::string tlsCertPath;
        std::string tlsKeyPath;
        // OpenSSL TCP record buffers: 0 release immediately, negative
        // retain until close, positive idle delay (3s by default; busy loops batch checks).
        int tlsBufferIdleSeconds = 3;
        // Allow Linux kTLS only after both NIC directions report active TLS offload.
        bool tlsEnableKtls = true;
        bh_net::TlsBackend tlsBackend = bh_net::TlsBackend::Auto;
        bool tlsEnableSessionTickets = true; // Stateless server session tickets (static certificate path)
        std::size_t maxPipelineDepth = 32;
        // Bound unread pipeline bytes retained while parsing yields to the loop.
        std::size_t maxDeferredHttpInputBytes = 256 * 1024;
        // Coalesce synchronous small HTTP replies within one receive callback.
        bool batchHttpPipelineWrites = true;
        // Experimental. Most TLS reads produce one plaintext callback, so
        // enable only when measurements show multiple callbacks per read.
        bool batchWebSocketTlsReads = false;
        bool adaptiveIoBudgets = false;
        // Optional transport limits shared across this process's opted-in
        // connections. HTTP response reservations remain separately bounded.
        trantor::WriteBackpressureLimits tcpWriteBackpressure;
        std::size_t maxQueuedResponseBytes = 8 * 1024 * 1024;
        std::size_t maxBlockingQueuedJobs = 1024;
        std::size_t maxBlockingQueuedBytes = 16 * 1024 * 1024;
        // Maximum pool allocation per HTTP/2 or HTTP/3 file chunk, rounded down
        // to a power of two and capped by the response and QUIC budgets.
        std::size_t fileChunkBytes = 64 * 1024;
        // macOS only: bypass the unified buffer cache for HTTP/2/3 file reads.
        // Intended for controlled I/O measurements; unsupported platforms fail startup.
        bool fileReadNoCache = false;
        bool enableHttp2 = false;
        bool enableHttp3 = false;
        bool allowQuicMigration = true;
        // Empty by default. Only credential-free, bodyless GETs to exact paths.
        std::vector<std::string> earlyDataGetPaths;
        std::size_t maxQuicConnections = 512;
        unsigned drainTimeoutMs = 2000;
        std::size_t maxPendingQuicHandshakes = 128;
        unsigned quicHandshakeTimeoutMs = 5000;
        std::size_t maxQuicConnectionsPerIp = 32; // 0 disables this limit
        std::size_t maxQuicStreamsPerConnection = 128;
        std::size_t maxQuicMemoryBytes = 256 * 1024 * 1024;
        bool forceHeaderMap = false;
        // Thread scheduling applied after CPU pinning: nice 0 leaves it unchanged.
        // WorkerSchedPolicy::Batch/Idle map to Linux SCHED_BATCH/SCHED_IDLE.
        int workerNice = 0;
        int ioNice = 0;
        bh_net::WorkerSchedPolicy workerSchedPolicy = bh_net::WorkerSchedPolicy::Inherit;
        // Runs on every Worker thread after pinning/nice/policy and before its loop starts.
        bh_net::WorkerStartCallback workerStartHook;
        // Every pinned role must select an allowed CPU. Negative IDs fail startup.
        ThreadAffinitySelector threadAffinitySelector;
        DispatchLocality dispatchLocality = DispatchLocality::ClusterStrict;
        // Remote or unavailable choices fall back only to the source cluster.
        WorkerDispatchSelector workerDispatchSelector;
#ifdef BH_TRANTOR_ADAPTIVE_READY
        // Experimental Linux epoll maxevents policy, independent of byte budgets.
        bool adaptiveReadyBatch = false;
#endif
        IoBackend ioBackend = IoBackend::Epoll;
    };

    // Cumulative diagnostics for Dispatch::Inline coroutine timers on I/O loops.
    struct IoCoroutineTimerStats
    {
        std::uint64_t wakeups{};
        std::uint64_t resumed{};
        std::uint64_t maxBatch{};
        std::uint64_t maxOverdueNs{};
        std::size_t maxHeapDepth{};
    };

    // Gauges followed by cumulative counters for one listener.
    struct QuicStats
    {
        std::size_t activeConnections{}, pendingHandshakes{}, memoryBytes{};
        std::uint64_t admitted{}, handshakesCompleted{}, handshakeTimeouts{}, randomFailures{};
        std::uint64_t connectionRejects{}, pendingRejects{}, ipRejects{}, memoryRejects{}, streamRejects{};
        std::size_t protocolPoolBytes{}, protocolPoolPeakBytes{};
    };

    // All-in-one high-performance server integrating HTTP/1.1, WebSocket, Raw TCP, Raw UDP,
    // CPU-pinned CoroutinePool, and IM ConnectionHub.
    class Server
    {
    public:
        explicit Server(ServerConfig config = {});
        ~Server();

        Server(const Server &) = delete;
        Server &operator=(const Server &) = delete;

        // HTTP routing & middleware
        void use(Middleware middleware) { router_.use(std::move(middleware)); }
        void get(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker)
        {
            router_.get(pattern, std::move(handler), dispatch);
        }
        void post(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker)
        {
            router_.post(pattern, std::move(handler), dispatch);
        }
        void put(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker)
        {
            router_.put(pattern, std::move(handler), dispatch);
        }
        void delete_(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Worker)
        {
            router_.delete_(pattern, std::move(handler), dispatch);
        }
        void options(std::string_view pattern, Handler handler, Dispatch dispatch = Dispatch::Inline)
        {
            router_.options(pattern, std::move(handler), dispatch);
        }
        void get(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { router_.get(p, std::move(h), d); }
        void post(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { router_.post(p, std::move(h), d); }
        void put(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { router_.put(p, std::move(h), d); }
        void delete_(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { router_.delete_(p, std::move(h), d); }
        void options(std::string_view p, InlineHandler h, Dispatch d = Dispatch::Inline) { router_.options(p, std::move(h), d); }
        void getAsync(std::string_view pattern, AsyncHandler handler,
                      Dispatch dispatch = Dispatch::Worker)
        {
            router_.getAsync(pattern, std::move(handler), dispatch);
        }
        void postAsync(std::string_view pattern, AsyncHandler handler,
                       Dispatch dispatch = Dispatch::Worker)
        {
            router_.postAsync(pattern, std::move(handler), dispatch);
        }
        void putAsync(std::string_view pattern, AsyncHandler handler,
                      Dispatch dispatch = Dispatch::Worker)
        {
            router_.putAsync(pattern, std::move(handler), dispatch);
        }
        void deleteAsync(std::string_view pattern, AsyncHandler handler,
                         Dispatch dispatch = Dispatch::Worker)
        {
            router_.deleteAsync(pattern, std::move(handler), dispatch);
        }
        RouteGroup group(std::string prefix, std::vector<Middleware> middlewares = {})
        {
            return router_.group(std::move(prefix), std::move(middlewares));
        }

        // WebSocket route registration (RFC 6455, shares IMessageChannel with TCP).
        void ws(std::string path, WebSocketHandlers handlers, Dispatch dispatch = Dispatch::Inline);

        // Additional Raw TCP & Raw UDP listeners sharing the same Runtime / EventLoop / ConnectionHub.
        // initialReadBufferBytes 为 0 时继承 ServerConfig::initialReadBufferBytes。
        std::uint16_t listenTcp(std::string host,
                                std::uint16_t port,
                                std::shared_ptr<bh_net::ICodec> codec,
                                bh_net::TcpHandlers handlers,
                                std::size_t ioThreads = 1,
                                Dispatch dispatch = Dispatch::Inline,
                                std::size_t initialReadBufferBytes = 0);

        std::uint16_t listenUdp(std::string host,
                                std::uint16_t port,
                                bh_net::UdpHandlers handlers,
                                std::size_t maxDatagramBytes = 65507,
                                Dispatch dispatch = Dispatch::Inline);

        // Timers hosted on the main EventLoop.
        void scheduleAfter(double delaySeconds, std::function<void()> task);
        void scheduleEvery(double intervalSeconds, std::function<void()> task);

        // Additional HTTP/HTTPS listeners on the same Server. May be called before
        // start()/run() or after start(); returns the bound port (handles port 0).
        // 同一 Server 多监听端口：在共享运行时线程池上启动额外 HTTP/TLS 监听。
        std::uint16_t listen(const HttpListenerConfig &listener);

        // Stop accepting new connections on a listener identified by its bound port.
        // Existing accepted connections continue to be served until they close.
        // 取消指定端口的侦听（关闭 acceptor）；已建立的连接继续服务直到关闭。
        bool stopListener(std::uint16_t port);

        // Lifecycle
        void onShutdown(std::function<void()> callback);
        void start(); // Non-blocking start (launches EventLoop thread + listeners).
        int run();    // Blocking start until SIGINT/SIGTERM or stop().
        void stop();

        QuicStats quicStats() const noexcept;
        IoCoroutineTimerStats ioCoroutineTimerStats() const noexcept;
        std::uint16_t boundPort() const noexcept;
        static TopologyThreadPlan recommendedThreadPlan(unsigned workerCoresPerIoThread = 0)
        {
            return bh_net::buildTopologyThreadPlan(
                bh_net::availableCpus(), workerCoresPerIoThread);
        }
        bh_net::BlockingPool &blockingPool();
        bh_net::ConnectionHub &hub() noexcept { return hub_; }
        const Router &router() const noexcept { return router_; }
        Response dispatchLocal(Request &req) const { return router_.dispatchLocal(req); }

    private:
        void prepareRuntime();
        void drain();
        struct Impl;
        ServerConfig config_;
        Router router_;
        bh_net::ConnectionHub hub_;
        SegmentedUniquePtr<Impl> impl_;
    };

} // namespace bh_http
