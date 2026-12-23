#include "Exchange.hpp"
#include "CancellableStream.hpp"
#ifdef BH_HTTP_ENABLE_H3
#include "Http3Server.hpp"
#include "QuicResources.hpp"
#endif
#ifdef BH_HTTP_ENABLE_H2
#include "Http2Session.hpp"
#endif
#include "bh_http/HttpStream.hpp"
#include <chrono>
#include <thread>
#include "bh_http/Server.hpp"
#include "bh_http/HttpParser.hpp"
#include "bh_net/ClientTypes.hpp"
#include "SimdScan.hpp"
#include <fstream>

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledList.hpp>
#include <BHCppHPToolKit/Memory/SegmentedObjectPool.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <trantor/net/EventLoopThread.h>
#include <trantor/net/EventLoopThreadPool.h>
#include <trantor/net/InetAddress.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/net/TcpServer.h>
#include <trantor/utils/MsgBuffer.h>

#if defined(__linux__) || defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
#include <sys/socket.h>
#endif

#include <atomic>
#include <charconv>
#include <condition_variable>
#include <csignal>
#include <deque>
#include <future>
#include <iostream>
#include <mutex>
#include <unordered_map>
#include <vector>

namespace bh_http {

namespace {

std::atomic<std::uint64_t> nextWsChannelId{1'000'000};
std::atomic<bool> signalReceived{false};
static_assert(std::atomic<bool>::is_always_lock_free);

void handleSignal(int) {
    signalReceived.store(true, std::memory_order_relaxed);
}

const char* reasonPhrase(Status status) noexcept {
    switch (status) {
        case Status::Ok: return "OK";
        case Status::Created: return "Created";
        case Status::NoContent: return "No Content";
        case Status::PartialContent: return "Partial Content";
        case Status::NotModified: return "Not Modified";
        case Status::BadRequest: return "Bad Request";
        case Status::Unauthorized: return "Unauthorized";
        case Status::Forbidden: return "Forbidden";
        case Status::NotFound: return "Not Found";
        case Status::MethodNotAllowed: return "Method Not Allowed";
        case Status::Conflict: return "Conflict";
        case Status::PayloadTooLarge: return "Payload Too Large";
        case Status::TooEarly: return "Too Early";
        case Status::TooManyRequests: return "Too Many Requests";
        case Status::InternalServerError: return "Internal Server Error";
        case Status::ServiceUnavailable: return "Service Unavailable";
    }
    return "OK";
}

bool hasHeaderControl(std::string_view sv) noexcept {
    for (char c : sv) {
        if (c == '\r' || c == '\n' || c == '\0') return true;
    }
    return false;
}

void writeHttpResponse(const trantor::TcpConnectionPtr& conn,
                       Response&& res,
                       bool keepAlive,
                       bool isHead,
                       std::string_view allowedOrigin,
                       std::string_view requestOrigin) {
    if (!conn || !conn->connected()) return;

    const bool noContent = res.status() == Status::NoContent;
    const bool hasFile = !isHead && !noContent && !res.filePath().empty() && res.fileSize() > 0;
    const std::size_t contentLength =
        !res.filePath().empty() && res.fileSize() > 0 ? res.fileSize() : res.body().size();

    auto headerBuf = make_segmented_shared<trantor::MsgBuffer>(256);
    auto appendView = [&](std::string_view sv) {
        if (!sv.empty()) headerBuf->append(sv.data(), sv.size());
    };
    auto appendUint = [&](std::uint64_t value) {
        char num[24];
        const auto res = std::to_chars(num, num + sizeof(num), value);
        headerBuf->append(num, static_cast<std::size_t>(res.ptr - num));
    };

    appendView("HTTP/1.1 ");
    appendUint(static_cast<std::uint16_t>(res.status()));
    appendView(" ");
    appendView(reasonPhrase(res.status()));
    if (!res.contentType().empty() && !hasHeaderControl(res.contentType())) {
        appendView("\r\nContent-Type: ");
        appendView(res.contentType());
    }
    if (!noContent) {
        appendView("\r\nContent-Length: ");
        appendUint(contentLength);
    }
    if (!res.cacheControl().empty() && !hasHeaderControl(res.cacheControl())) {
        appendView("\r\nCache-Control: ");
        appendView(res.cacheControl());
    }
    if (!res.setCookieHeader().empty() && !hasHeaderControl(res.setCookieHeader())) {
        appendView("\r\nSet-Cookie: ");
        appendView(res.setCookieHeader());
    }
    if (!allowedOrigin.empty() && requestOrigin == allowedOrigin && !hasHeaderControl(allowedOrigin)) {
        appendView("\r\nAccess-Control-Allow-Origin: ");
        appendView(allowedOrigin);
        appendView("\r\nAccess-Control-Allow-Credentials: true\r\nVary: Origin");
    }
    for (const auto& [name, value] : res.extraHeaders()) {
        if (name.empty() || hasHeaderControl(name.view()) || hasHeaderControl(value.view())) continue;
        appendView("\r\n");
        appendView(name.view());
        appendView(": ");
        appendView(value.view());
    }
    appendView(keepAlive ? "\r\nConnection: keep-alive\r\n\r\n" : "\r\nConnection: close\r\n\r\n");

    if (isHead || noContent) {
        conn->send(headerBuf);
    } else if (hasFile) {
        conn->send(headerBuf);
        PooledString filePathStr(res.filePath(), BlockMemPool::threadLocal());
        conn->sendFile(filePathStr.c_str(),
                       static_cast<long long>(res.fileOffset()),
                       static_cast<long long>(res.fileSize()));
    } else if (res.sharedBody()) {
        auto owner = res.sharedBody();
        const auto view = owner->view();
        conn->sendBuffers(std::move(headerBuf), std::move(owner), view);
    } else if (!res.body().empty()) {
        auto bodyOwner = make_segmented_shared<PooledString>(std::move(res.mutableBody()));
        const auto view = bodyOwner->view();
        conn->sendBuffers(std::move(headerBuf), std::move(bodyOwner), view);
    } else {
        conn->send(headerBuf);
    }

    if (!keepAlive) {
        conn->shutdown();
    }
}

struct ConnectionContext;

struct Http1Stream final : detail::CancellableStream, std::enable_shared_from_this<Http1Stream> {
    std::weak_ptr<trantor::TcpConnection> connection;
    std::weak_ptr<ConnectionContext> context;
    std::uint64_t id = 0;
    std::atomic<bool> submitted{false};
    bool ready = false;
    bool keepAlive = true;
    bool isHead = false;
    PooledString origin{BlockMemPool::global()};
    Response response;
    std::size_t reserved = 0;

    HttpProtocol protocol() const noexcept override { return HttpProtocol::Http1; }
    std::uint64_t streamId() const noexcept override { return id; }
    std::size_t writableBytes() const noexcept override { return 0; } // no chunk producer yet
    StreamResult sendResponse(Response&& value) override;
    void reset() override {
        cancel();
        if (auto conn = connection.lock()) conn->forceClose();
    }
};

struct ConnectionContext : std::enable_shared_from_this<ConnectionContext> {
    HttpParser parser;
#ifdef BH_HTTP_ENABLE_H2
    std::shared_ptr<Http2Session> h2;
#endif
    std::shared_ptr<WebSocketConnection> ws;
    std::vector<std::shared_ptr<Http1Stream>> pending;
    std::size_t pendingHead = 0;
    PooledString allowedOrigin{BlockMemPool::global()};
    PooledString altSvc{BlockMemPool::global()};

    bool pendingEmpty() const noexcept { return pendingHead >= pending.size(); }
    void popPending() noexcept {
        if (pendingHead < pending.size()) {
            pending[pendingHead++].reset();
            if (pendingHead == pending.size()) {
                pending.clear();
                pendingHead = 0;
            } else if (pendingHead >= 64 && pendingHead * 2 >= pending.size()) {
                const std::size_t live = pending.size() - pendingHead;
                for (std::size_t i = 0; i < live; ++i) {
                    pending[i] = std::move(pending[pendingHead + i]);
                }
                pending.resize(live);
                pendingHead = 0;
            }
        }
    }
    PooledString remoteIp{BlockMemPool::global()};
    std::atomic<std::size_t> remaining;
    std::uint64_t sequence = 0;
    bool closing = false;

    explicit ConnectionContext(const ServerConfig& cfg)
        : parser(cfg.maxBodyBytes),
          allowedOrigin(cfg.allowedOrigin, BlockMemPool::global()),
          altSvc(detail::altSvc(cfg), BlockMemPool::global()),
          remaining(cfg.maxQueuedResponseBytes) {
        parser.setForceHeaderMap(cfg.forceHeaderMap);
    }

    HttpStreamPtr open(const trantor::TcpConnectionPtr& conn, bool keepAlive,
                       std::string_view origin = {}, bool isHead = false) {
        auto stream = make_segmented_shared<Http1Stream>();
        stream->context = weak_from_this();
        stream->connection = conn;
        stream->id = ++sequence;
        stream->keepAlive = keepAlive;
        stream->isHead = isHead;
        if (!allowedOrigin.empty() && !origin.empty()) {
            stream->origin = origin;
        }
        pending.push_back(stream);
        closing = !keepAlive;
        return stream;
    }

    void flushReady(const trantor::TcpConnectionPtr& conn) {
        // Only one response at a time may occupy the transport write queue.
        while (!pendingEmpty() && pending[pendingHead]->ready && conn->connected() &&
               !conn->outputPending()) {
            auto slot = std::move(pending[pendingHead]);
            popPending();
            remaining.fetch_add(slot->reserved);
            if (!altSvc.empty()) slot->response.addHeader("Alt-Svc", altSvc.view());
            writeHttpResponse(conn, std::move(slot->response), slot->keepAlive, slot->isHead,
                              allowedOrigin.view(), slot->origin.view());
            if (!slot->keepAlive) {
                while (!pendingEmpty()) {
                    pending[pendingHead]->cancel();
                    popPending();
                }
                break;
            }
        }
    }
};

StreamResult Http1Stream::sendResponse(Response&& value) {
    auto ctx = context.lock();
    auto conn = connection.lock();
    if (!ctx || !conn || cancelled() || submitted.exchange(true)) return StreamResult::Closed;

    // Reserve before posting so worker completions waiting on the loop count too.
    // Files remain on disk until their turn. Never drop a completed write's reply
    // in favour of a retryable error: close on an exhausted response budget.
    const auto bytes = value.body().size();
    auto available = ctx->remaining.load();
    do {
        if (bytes > available) {
            conn->getLoop()->runInLoop([self = shared_from_this()] { self->reset(); });
            return StreamResult::Closed;
        }
    } while (!ctx->remaining.compare_exchange_weak(available, available - bytes));
    reserved = bytes;
    response = std::move(value);
    conn->getLoop()->runInLoop([self = shared_from_this()] {
        if (self->cancelled()) return;
        auto conn = self->connection.lock();
        auto ctx = self->context.lock();
        if (!conn || !ctx) return;
        self->ready = true;
        ctx->flushReady(conn);
    });
    return StreamResult::Accepted;
}

Response executeRouteRef(const RouteRef& matched, Request& req) {
    try {
        struct Chain {
            const RouteRef& matched;
            std::size_t idx = 0;
            Response operator()(Request& r) {
                const std::size_t gSize =
                    matched.globalMiddlewares ? matched.globalMiddlewares->size() : 0;
                const std::size_t rSize =
                    matched.routeMiddlewares ? matched.routeMiddlewares->size() : 0;
                if (idx < gSize) {
                    const auto& mw = (*matched.globalMiddlewares)[idx++];
                    return mw(r, [this](Request& nextReq) { return (*this)(nextReq); });
                }
                const std::size_t rIdx = idx - gSize;
                if (rIdx < rSize) {
                    ++idx;
                    const auto& mw = (*matched.routeMiddlewares)[rIdx];
                    return mw(r, [this](Request& nextReq) { return (*this)(nextReq); });
                }
                return (*matched.handler)(r);
            }
        } chain{matched, 0};
        return chain(req);
    } catch (const std::exception& e) {
        std::cerr << "bh_http handler: " << e.what() << '\n';
        return Response::text(Status::InternalServerError, "Internal server error");
    } catch (...) {
        std::cerr << "bh_http handler: unknown exception\n";
        return Response::text(Status::InternalServerError, "Internal server error");
    }
}

Response executeRoute(const RouteMatch& matched, Request& req) {
    try {
        struct Chain {
            const RouteMatch& matched;
            std::size_t idx = 0;
            Response operator()(Request& r) {
                if (idx >= matched.middlewares.size()) {
                    return matched.handler(r);
                }
                const auto& mw = matched.middlewares[idx++];
                return mw(r, [this](Request& nextReq) { return (*this)(nextReq); });
            }
        } chain{matched, 0};
        return chain(req);
    } catch (const std::exception& e) {
        std::cerr << "bh_http handler: " << e.what() << '\n';
        return Response::text(Status::InternalServerError, "Internal server error");
    } catch (...) {
        std::cerr << "bh_http handler: unknown exception\n";
        return Response::text(Status::InternalServerError, "Internal server error");
    }
}

// RAII guard that returns a Request to RequestPool on any exit path
// (Inline handler, Worker coroutine completion, CORS preflight, 404, or 503 overload).
// RAII 回收守卫：确保 Request 在任意退出路径（Inline、Worker 协程、预检、404、503）都能安全归还复用池。
struct RequestRecycler {
    Request& req;
    bool active = true;
    ~RequestRecycler() {
        if (active) RequestPool::release(std::move(req));
    }
};

bh_net::BlockingPool& fileIoPool() {
    static bh_net::BlockingPool pool(2);
    return pool;
}

// All parameters are taken by value so C++20 stores them inside the coroutine frame
// rather than dangling on a temporary lambda closure.
bh_net::Task runWorkerRequest(HttpStreamPtr stream, Request request, RouteMatch matched,
                              std::size_t maxQueuedResponseBytes, std::size_t maxQuicMemoryBytes) {
    RequestRecycler recycler{request};
    auto res = executeRoute(matched, request);
    const std::size_t maxFileBudget = stream->protocol() == HttpProtocol::Http3
        ? std::min(maxQueuedResponseBytes, maxQuicMemoryBytes)
        : maxQueuedResponseBytes;
    if (!res.filePath().empty() && res.fileSize() > 0 &&
        res.fileSize() <= maxFileBudget &&
        stream->protocol() != HttpProtocol::Http1) {
        PooledString path(res.filePath(), BlockMemPool::global());
        const auto offset = res.fileOffset();
        const auto size = res.fileSize();
        auto loaded = co_await bh_net::offload(fileIoPool(), [path = std::move(path), offset, size]() -> PooledString {
            std::ifstream file(path.c_str(), std::ios::binary);
            if (!file) return PooledString(BlockMemPool::global());
            file.seekg(static_cast<std::streamoff>(offset));
            PooledString content(BlockMemPool::global());
            content.resize(size);
            if (!file.read(content.data(), static_cast<std::streamsize>(size))) {
                content.clear();
            }
            return content;
        });
        if (!loaded || loaded.value.size() != size) {
            stream->sendResponse(Response::text(Status::InternalServerError, "Failed to read file"));
            co_return;
        }
        res.sendFile({}, 0, 0);
        res.setPooledBody(std::move(loaded.value));
    }
    stream->sendResponse(std::move(res));
    co_return;
}

// Protocol adapters deliver a normalized Request and their own stream.
// Scheduling and application routing never depend on TCP or H1 ordering.
void dispatchRequest(const Router& router, bh_net::CoroutinePool& pool,
                     std::string_view allowedOrigin, std::size_t maxQueuedResponseBytes,
                     std::size_t maxQuicMemoryBytes,
                     Request&& request, HttpStreamPtr stream) {
    RequestRecycler recycler{request};
    // CORS preflight fast path
    if (request.method() == Method::Options && !allowedOrigin.empty()) {
        Response preflight(Status::NoContent);
        preflight.addHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
        preflight.addHeader("Access-Control-Allow-Headers", "Content-Type, Accept");
        preflight.addHeader("Access-Control-Max-Age", "7200");
        stream->sendResponse(std::move(preflight));
        return;
    }

    const auto matched = router.matchRef(request.method(), request.path(), request.params());
    if (!matched.found) {
        const auto code = matched.methodNotAllowed ? Status::MethodNotAllowed : Status::NotFound;
        stream->sendResponse(Response::text(code, reasonPhrase(code)));
        return;
    }
    if (matched.asyncHandler) {
        recycler.active = false;
        if (!pool.dispatchLazy([&] {
            return (*matched.asyncHandler)(std::move(request), stream);
        })) {
            recycler.active = true;
            stream->sendResponse(Response::text(Status::ServiceUnavailable, "Server busy"));
        }
    } else if (matched.dispatch == Dispatch::Inline) {
        stream->sendResponse(executeRouteRef(matched, request));
    } else {
        recycler.active = false;
        if (!pool.dispatchLazy([&] {
            RouteMatch copy;
            copy.found = true;
            copy.dispatch = matched.dispatch;
            if (matched.handler) copy.handler = *matched.handler;
            const std::size_t gSize =
                matched.globalMiddlewares ? matched.globalMiddlewares->size() : 0;
            const std::size_t rSize =
                matched.routeMiddlewares ? matched.routeMiddlewares->size() : 0;
            if (gSize + rSize > 0) {
                copy.middlewares.reserve(gSize + rSize);
                if (matched.globalMiddlewares) {
                    for (const auto& mw : *matched.globalMiddlewares) copy.middlewares.push_back(mw);
                }
                if (matched.routeMiddlewares) {
                    for (const auto& mw : *matched.routeMiddlewares) copy.middlewares.push_back(mw);
                }
            }
            return runWorkerRequest(stream, std::move(request), std::move(copy),
                                    maxQueuedResponseBytes, maxQuicMemoryBytes);
        })) {
            recycler.active = true;
            stream->sendResponse(Response::text(Status::ServiceUnavailable, "Server busy"));
        }
    }
}

template<class F>
auto onLoop(trantor::EventLoop* loop, F fn) {
    using R = decltype(fn());
    if (loop->isInLoopThread()) {
        return fn();
    }
    struct State {
        std::mutex mu;
        std::condition_variable cv;
        bool done = false;
        std::exception_ptr error;
        std::conditional_t<std::is_void_v<R>, char, std::optional<R>> value{};
    } state;
    loop->queueInLoop([&state, f = std::move(fn)]() mutable {
        std::exception_ptr err;
        try {
            if constexpr (std::is_void_v<R>) {
                f();
            } else {
                state.value.emplace(f());
            }
        } catch (...) {
            err = std::current_exception();
        }
        {
            std::lock_guard<std::mutex> lock(state.mu);
            state.error = std::move(err);
            state.done = true;
            // Notify while holding state.mu so the waiter cannot return and destroy `state` early.
            state.cv.notify_one();
        }
    });
    std::unique_lock<std::mutex> lock(state.mu);
    state.cv.wait(lock, [&state] { return state.done; });
    if (state.error) std::rethrow_exception(state.error);
    if constexpr (!std::is_void_v<R>) {
        return std::move(*state.value);
    }
}

}  // namespace

struct Server::Impl {
    trantor::EventLoopThread mainLoopThread;
    trantor::EventLoop* mainLoop = nullptr;
    std::shared_ptr<trantor::EventLoopThreadPool> ioLoopPool;
    std::unique_ptr<bh_net::CoroutinePool> pool;
    std::unique_ptr<bh_net::CoroutinePool> httpPool;
    std::unique_ptr<bh_net::CoroutinePool> wsPool;
    std::unique_ptr<bh_net::CoroutinePool> tcpPool;
    std::unique_ptr<bh_net::CoroutinePool> udpPool;
    std::unique_ptr<bh_net::BlockingPool> blockingPool;
    std::vector<std::unique_ptr<trantor::TcpServer>> httpServers;
    std::vector<trantor::EventLoop*> httpServerLoops;

    bh_net::CoroutinePool& poolFor(ThreadRole role) noexcept {
        if (role == ThreadRole::HttpWorker && httpPool) return *httpPool;
        if (role == ThreadRole::WebSocketWorker && wsPool) return *wsPool;
        if (role == ThreadRole::TcpWorker && tcpPool) return *tcpPool;
        if (role == ThreadRole::UdpWorker && udpPool) return *udpPool;
        return *pool;
    }

    void stopAllPools() noexcept {
        if (httpPool) httpPool->stop();
        if (wsPool) wsPool->stop();
        if (tcpPool) tcpPool->stop();
        if (udpPool) udpPool->stop();
        if (pool) pool->stop();
        if (blockingPool) blockingPool->stop();
    }
#ifdef BH_HTTP_ENABLE_H3
    std::shared_ptr<detail::QuicResources> quicResources;
    std::unique_ptr<Http3Server> h3;
#endif
    PooledList<PooledString> wsRouteKeys{BlockMemPool::global()};
    PooledHashMap<std::string_view, WebSocketHandlers> wsRoutes{
        BlockMemPool::global()};
    std::vector<std::unique_ptr<bh_net::TcpEndpoint>> tcpEndpoints;
    std::vector<std::unique_ptr<bh_net::UdpEndpoint>> udpEndpoints;
    std::vector<std::function<void()>> shutdownCallbacks;
    std::atomic<bool> started{false};
    std::atomic<bool> stopped{false};
    std::promise<void> stopSignal;
    std::shared_future<void> stopFuture;
    std::thread controller;
    std::atomic<std::uint16_t> port{0};

    Impl() : stopFuture(stopSignal.get_future().share()) {
        mainLoopThread.run();
        mainLoop = mainLoopThread.getLoop();
    }
};

Server::Server(ServerConfig config)
    : config_(std::move(config)), impl_(std::make_unique<Impl>()) {
#ifdef BH_HTTP_ENABLE_H3
    if (config_.enableHttp3)
        impl_->quicResources = std::make_shared<detail::QuicResources>(config_);
#endif
}

QuicStats Server::quicStats() const noexcept {
#ifdef BH_HTTP_ENABLE_H3
    if (impl_->quicResources) return impl_->quicResources->snapshot();
#endif
    return {};
}

Server::~Server() {
    stop();
    if (impl_->controller.joinable()) impl_->controller.join();
}

void Server::ws(std::string path, WebSocketHandlers handlers, Dispatch dispatch) {
    if (dispatch == Dispatch::Worker && handlers.onMessage) {
        auto origMsg = std::move(handlers.onMessage);
        auto* implPtr = impl_.get();
        handlers.onMessage = [implPtr, origMsg = std::move(origMsg)](
                                 const bh_net::ChannelPtr& ch, std::string_view payload, bool binary) {
            PooledString copy(payload, BlockMemPool::global());
            auto& targetPool = implPtr->poolFor(ThreadRole::WebSocketWorker);
            if (!targetPool.dispatchTo(
                ch->id(),
                bh_net::makeTask([origMsg, ch, data = std::move(copy), binary]() {
                    origMsg(ch, data.view(), binary);
                }))) {
                // A dropped stream message would leave the peer out of sync.
                ch->close();
            }
        };
    }
    if (auto existing = impl_->wsRoutes.find(path); existing != impl_->wsRoutes.end()) {
        existing->second = std::move(handlers);
    } else {
        impl_->wsRouteKeys.push_back(PooledString(path, BlockMemPool::global()));
        impl_->wsRoutes.try_emplace(impl_->wsRouteKeys.back().view(), std::move(handlers));
    }
}

std::uint16_t Server::listenTcp(std::string host,
                                std::uint16_t port,
                                std::shared_ptr<bh_net::ICodec> codec,
                                bh_net::TcpHandlers handlers,
                                std::size_t ioThreads,
                                Dispatch dispatch) {
    if (dispatch == Dispatch::Worker && handlers.onPacket) {
        auto origPacket = std::move(handlers.onPacket);
        auto* implPtr = impl_.get();
        handlers.onPacket = [implPtr, origPacket = std::move(origPacket)](
                                const bh_net::ChannelPtr& ch, std::string_view payload) {
            PooledString copy(payload, BlockMemPool::global());
            auto& targetPool = implPtr->poolFor(ThreadRole::TcpWorker);
            if (!targetPool.dispatchTo(
                ch->id(),
                bh_net::makeTask([origPacket, ch, data = std::move(copy)]() {
                    origPacket(ch, data.view());
                }))) {
                // A dropped stream message would leave the peer out of sync.
                ch->close();
            }
        };
    }
    trantor::InetAddress addr(host, port, host.find(':') != std::string::npos);
    if (addr.isUnspecified()) throw std::invalid_argument("Invalid TCP bind address");
    auto endpoint = std::make_unique<bh_net::TcpEndpoint>(
        impl_->mainLoop, addr, "bh-tcp", std::move(codec), std::move(handlers), ioThreads);
    endpoint->start();
    {
        std::promise<void> listening;
        impl_->mainLoop->queueInLoop([&listening] { listening.set_value(); });
        listening.get_future().wait();
    }
    const auto bound = endpoint->boundPort();
    impl_->tcpEndpoints.push_back(std::move(endpoint));
    return bound;
}

std::uint16_t Server::listenUdp(std::string host,
                                std::uint16_t port,
                                bh_net::UdpHandlers handlers,
                                std::size_t maxDatagramBytes,
                                Dispatch dispatch) {
    if (dispatch == Dispatch::Worker && handlers.onDatagram) {
        auto origDg = std::move(handlers.onDatagram);
        auto* implPtr = impl_.get();
        handlers.onDatagram = [implPtr, origDg = std::move(origDg)](
                                  bh_net::UdpEndpoint& ep, const bh_net::UdpPeer& peer, std::string_view payload) {
            PooledString copy(payload, BlockMemPool::global());
            auto& targetPool = implPtr->poolFor(ThreadRole::UdpWorker);
            (void)targetPool.dispatch(
                bh_net::makeTask([origDg, &ep, peer, data = std::move(copy)]() {
                    origDg(ep, peer, data.view());
                }));
        };
    }
    auto endpoint = std::make_unique<bh_net::UdpEndpoint>(
        impl_->mainLoop, std::move(host), port, std::move(handlers), maxDatagramBytes);
    endpoint->start();
    {
        std::promise<void> listening;
        impl_->mainLoop->queueInLoop([&listening] { listening.set_value(); });
        listening.get_future().wait();
    }
    const auto bound = endpoint->boundPort();
    impl_->udpEndpoints.push_back(std::move(endpoint));
    return bound;
}

void Server::scheduleAfter(double delaySeconds, std::function<void()> task) {
    impl_->mainLoop->runAfter(delaySeconds, std::move(task));
}

void Server::scheduleEvery(double intervalSeconds, std::function<void()> task) {
    impl_->mainLoop->runEvery(intervalSeconds, std::move(task));
}

void Server::onShutdown(std::function<void()> callback) {
    impl_->shutdownCallbacks.push_back(std::move(callback));
}

void Server::start() {
    bh_http::simd::init();
    if (config_.tlsCertPath.empty() != config_.tlsKeyPath.empty())
        throw std::invalid_argument("TLS requires both certificate and key");
    if (config_.enableHttp2 && config_.tlsCertPath.empty())
        throw std::invalid_argument("HTTP/2 requires TLS");
#ifndef BH_HTTP_ENABLE_H2
    if (config_.enableHttp2) throw std::invalid_argument("Rebuild with BH_HTTP_ENABLE_H2=ON");
#endif
#ifndef BH_HTTP_ENABLE_H3
    if (config_.enableHttp3) throw std::invalid_argument("Rebuild with BH_HTTP_ENABLE_H3=ON");
#endif
    if (config_.enableHttp3 && (config_.tlsCertPath.empty() || !config_.port || !config_.maxQuicConnections ||
        !config_.maxPendingQuicHandshakes || !config_.quicHandshakeTimeoutMs ||
        !config_.maxQuicMemoryBytes || !config_.maxQuicStreamsPerConnection ||
        config_.maxQuicStreamsPerConnection > (uint64_t{1} << 60)))
        throw std::invalid_argument("HTTP/3 requires TLS, a fixed port and valid QUIC resource limits");
    if (!config_.maxPipelineDepth || !config_.maxQueuedResponseBytes)
        throw std::invalid_argument("HTTP queue limits must be positive");
    if (impl_->stopped || impl_->started.exchange(true)) return;

    bh_net::CoroutinePool::configureHugePages(config_.hugePages);
    const unsigned cpus = bh_net::CoroutinePool::availableCpuCount();
    const auto plan = bh_net::buildTopologyThreadPlan(
        multi_platforms::getCPUCoreInfos(), config_.workerCoresPerIoThread);
    const unsigned workers = config_.workers == 0 ? plan.workers : config_.workers;
    const unsigned ioThreads = config_.ioThreads == 0 ? plan.ioThreads : config_.ioThreads;
    const unsigned blockingIoThreads =
        config_.blockingIoThreads == 0 ? plan.blockingIoThreads : config_.blockingIoThreads;
    const std::size_t totalThreads = static_cast<std::size_t>(ioThreads)
        + workers
        + blockingIoThreads
        + config_.httpPool.threads
        + config_.wsPool.threads
        + config_.tcpPool.threads
        + config_.udpPool.threads;
    const std::size_t targetShards = BlockMemPool::recommendedShardCount(totalThreads);
    if (BlockMemPool::global().shardCount() < targetShards) {
        BlockMemPool::configureGlobalShards(targetShards);
    }
    const std::size_t targetObjectShards =
        segmented_pool_detail::recommendedShardCount(totalThreads);
    if (segmentedObjectPoolGlobalShardCount() < targetObjectShards) {
        configureSegmentedObjectPoolGlobalShards(targetObjectShards);
    }

    impl_->pool = std::make_unique<bh_net::CoroutinePool>(
        workers, std::max<std::size_t>(1, config_.coroutinesPerWorker), config_.pinThreadsToCpu, 0,
        config_.threadAffinitySelector, ThreadRole::Worker,
        config_.dispatchLocality, config_.workerDispatchSelector, config_.workerCoresPerIoThread);
    if (config_.httpPool.threads > 0) {
        impl_->httpPool = std::make_unique<bh_net::CoroutinePool>(
            config_.httpPool.threads, std::max<std::size_t>(1, config_.httpPool.coroutinesPerThread),
            config_.pinThreadsToCpu, 0, config_.threadAffinitySelector, ThreadRole::HttpWorker,
            config_.dispatchLocality, config_.workerDispatchSelector, config_.workerCoresPerIoThread);
    }
    if (config_.wsPool.threads > 0) {
        impl_->wsPool = std::make_unique<bh_net::CoroutinePool>(
            config_.wsPool.threads, std::max<std::size_t>(1, config_.wsPool.coroutinesPerThread),
            config_.pinThreadsToCpu, 0, config_.threadAffinitySelector, ThreadRole::WebSocketWorker,
            config_.dispatchLocality, config_.workerDispatchSelector, config_.workerCoresPerIoThread);
    }
    if (config_.tcpPool.threads > 0) {
        impl_->tcpPool = std::make_unique<bh_net::CoroutinePool>(
            config_.tcpPool.threads, std::max<std::size_t>(1, config_.tcpPool.coroutinesPerThread),
            config_.pinThreadsToCpu, 0, config_.threadAffinitySelector, ThreadRole::TcpWorker,
            config_.dispatchLocality, config_.workerDispatchSelector, config_.workerCoresPerIoThread);
    }
    if (config_.udpPool.threads > 0) {
        impl_->udpPool = std::make_unique<bh_net::CoroutinePool>(
            config_.udpPool.threads, std::max<std::size_t>(1, config_.udpPool.coroutinesPerThread),
            config_.pinThreadsToCpu, 0, config_.threadAffinitySelector, ThreadRole::UdpWorker,
            config_.dispatchLocality, config_.workerDispatchSelector, config_.workerCoresPerIoThread);
    }
    if (!impl_->blockingPool) {
        impl_->blockingPool = std::make_unique<bh_net::BlockingPool>(
            blockingIoThreads, config_.pinThreadsToCpu,
            config_.threadAffinitySelector, config_.workerCoresPerIoThread);
    }

    if (config_.threadAffinitySelector || config_.pinThreadsToCpu) {
        auto selector = config_.threadAffinitySelector;
        const unsigned ratio = config_.workerCoresPerIoThread;
        impl_->mainLoop->runInLoop([selector, cpus, ratio] {
            const auto& topo = multi_platforms::getCPUCoreInfos();
            ThreadAffinityInfo info{ThreadRole::MainAccept, 0, 1, cpus,
                                    bh_net::currentCpuId(), "MainAccept#0"};
            const int targetCpu = selector ? selector(info, topo)
                                           : bh_net::defaultThreadAffinity(info, topo, ratio);
            if (targetCpu >= 0) {
                multi_platforms::bindCurrentThreadToCPU(static_cast<unsigned>(targetCpu));
            }
        });
    }

    impl_->ioLoopPool = std::make_shared<trantor::EventLoopThreadPool>(ioThreads, "bh-io");
    impl_->ioLoopPool->start();
    auto ioLoops = impl_->ioLoopPool->getLoops();
    if (config_.threadAffinitySelector || config_.pinThreadsToCpu) {
        auto selector = config_.threadAffinitySelector;
        const unsigned totalIo = static_cast<unsigned>(ioLoops.size());
        const unsigned ratio = config_.workerCoresPerIoThread;
        for (std::size_t i = 0; i < ioLoops.size(); ++i) {
            const unsigned idx = static_cast<unsigned>(i);
            ioLoops[i]->runInLoop([selector, idx, totalIo, cpus, ratio] {
                const std::string label = "HttpIo#" + std::to_string(idx);
                const auto& topo = multi_platforms::getCPUCoreInfos();
                ThreadAffinityInfo info{ThreadRole::HttpIo, idx, totalIo, cpus,
                                        bh_net::currentCpuId(), label};
                const int targetCpu = selector ? selector(info, topo)
                                               : bh_net::defaultThreadAffinity(info, topo, ratio);
                if (targetCpu >= 0) {
                    multi_platforms::bindCurrentThreadToCPU(static_cast<unsigned>(targetCpu));
                }
            });
        }
    }

    const bool isIpv6 = config_.host.find(':') != std::string::npos;
    trantor::InetAddress addr(config_.host, config_.port, isIpv6);
    if (addr.isUnspecified()) throw std::invalid_argument("Invalid TCP bind address");

    auto dispatch = [this](Request&& req, HttpStreamPtr stream) {
        if (impl_->stopped) {
            stream->sendResponse(Response::text(Status::ServiceUnavailable, "Stopping"));
            return;
        }
        dispatchRequest(router_, impl_->poolFor(ThreadRole::HttpWorker), config_.allowedOrigin,
                        config_.maxQueuedResponseBytes, config_.maxQuicMemoryBytes,
                        std::move(req), std::move(stream));
    };

    auto onConnection = [this, dispatch](const trantor::TcpConnectionPtr& conn) {
        if (conn->connected()) {
            auto ctx = make_segmented_shared<ConnectionContext>(config_);
            conn->setContext(ctx);
#ifdef BH_HTTP_ENABLE_H2
            if (config_.enableHttp2 && conn->applicationProtocol() == "h2") {
                ctx->h2 = Http2Session::create(conn, config_, dispatch);
                if (!ctx->h2) return conn->forceClose();
                ctx->h2->flush();
            }
#endif
        } else {
            if (auto ctx = conn->getContext<ConnectionContext>()) {
#ifdef BH_HTTP_ENABLE_H2
                if (ctx->h2) ctx->h2->disconnect();
#endif
                for (std::size_t i = ctx->pendingHead; i < ctx->pending.size(); ++i) {
                    ctx->pending[i]->cancel();
                }
                ctx->pending.clear();
                ctx->pendingHead = 0;
                if (ctx->ws) ctx->ws->onDisconnected();
            }
            conn->clearContext();
        }
    };

    auto onWriteComplete = [](const trantor::TcpConnectionPtr& conn) {
        if (auto ctx = conn->getContext<ConnectionContext>()) {
#ifdef BH_HTTP_ENABLE_H2
            if (ctx->h2) return ctx->h2->flush();
#endif
            ctx->flushReady(conn);
        }
    };

    auto onRecvMessage = [this, dispatch](const trantor::TcpConnectionPtr& conn,
                                          trantor::MsgBuffer* buf) {
        auto ctx = conn->getContext<ConnectionContext>();
#ifdef BH_HTTP_ENABLE_H2
        if (ctx && ctx->h2) {
            if (impl_->stopped) ctx->h2->drain();
            return ctx->h2->receive(*buf);
        }
#endif
        if (!ctx || ctx->closing || impl_->stopped) {
            buf->retrieveAll();
            return;
        }

        // Already upgraded to WebSocket
        if (ctx->ws) {
            if (!ctx->ws->onData(*buf)) {
                conn->forceClose();
            }
            return;
        }

        auto fail = [&](Status code) {
            buf->retrieveAll();
            ctx->open(conn, false)->sendResponse(Response::text(code, reasonPhrase(code)));
        };
        if (ctx->remoteIp.empty()) {
            ctx->remoteIp = conn->peerAddr().toIp();
        }
        while (!ctx->closing && buf->readableBytes() && !impl_->stopped) {
            if (ctx->pending.size() - ctx->pendingHead >= config_.maxPipelineDepth) {
                fail(Status::ServiceUnavailable);
                return;
            }
            ParsedRequest item;
            const auto status = ctx->parser.parseOne(*buf, item);
            if (status == ParseStatus::BadRequest) return fail(Status::BadRequest);
            if (status == ParseStatus::PayloadTooLarge) return fail(Status::PayloadTooLarge);
            if (status != ParseStatus::Complete) return;
            item.request.setRemoteIp(ctx->remoteIp.view());

            // Check WebSocket upgrade
            if (item.isWebSocketUpgrade && item.request.method() == Method::Get) {
                const auto wsIt = impl_->wsRoutes.find(item.request.path());
                if (wsIt != impl_->wsRoutes.end()) {
                    const auto handshake = WebSocketConnection::buildHandshakeResponse(item.request);
                    if (handshake.empty() || !ctx->pendingEmpty() || conn->outputPending())
                        return fail(Status::BadRequest);
                    conn->send(handshake);
                    auto wsConn = make_segmented_shared<WebSocketConnection>(
                        nextWsChannelId.fetch_add(1, std::memory_order_relaxed),
                        conn, wsIt->second, config_.maxWsMessageBytes);
                    ctx->ws = wsConn;
                    if (wsIt->second.onOpen) {
                        wsIt->second.onOpen(wsConn, item.request);
                    }
                    if (buf->readableBytes() > 0 && !wsConn->onData(*buf)) {
                        conn->forceClose();
                    }
                    return;
                }
            }

            const bool isHead = item.request.method() == Method::Head;
            auto stream = ctx->open(conn, item.keepAlive, item.request.header("origin"), isHead);
            dispatch(std::move(item.request), std::move(stream));
        }
    };

    auto configureTcpServer = [&](trantor::EventLoop* acceptLoop,
                                  const trantor::InetAddress& bindAddr,
                                  const std::string& name,
                                  bool attachIoPool) {
        auto srv = std::make_unique<trantor::TcpServer>(
            acceptLoop, bindAddr, name, /*reUseAddr=*/true, /*reUsePort=*/true);
        if (attachIoPool) {
            srv->setIoLoops(ioLoops);
        }
        if (config_.idleTimeoutSeconds > 0) {
            srv->kickoffIdleConnections(config_.idleTimeoutSeconds);
        }
        if (!config_.tlsCertPath.empty() && !config_.tlsKeyPath.empty()) {
            auto policy = trantor::TLSPolicy::defaultServerPolicy(
                config_.tlsCertPath, config_.tlsKeyPath);
            policy->setAlpnProtocols(config_.enableHttp2 ? std::vector<std::string>{"h2", "http/1.1"}
                                                         : std::vector<std::string>{"http/1.1"});
            srv->enableSSL(std::move(policy));
        }
        srv->setConnectionCallback(onConnection);
        srv->setWriteCompleteCallback(onWriteComplete);
        srv->setRecvMessageCallback(onRecvMessage);
        return srv;
    };

#ifdef BH_HTTP_ENABLE_H3
    if (config_.enableHttp3) {
        onLoop(impl_->mainLoop, [&] {
            impl_->h3 = Http3Server::start(impl_->mainLoop, config_, dispatch, impl_->quicResources);
        });
    }
#endif

#ifdef SO_REUSEPORT
    const bool usePerIoAcceptor = config_.perIoThreadAcceptor && ioLoops.size() > 1;
#else
    const bool usePerIoAcceptor = false;
#endif

    impl_->controller = std::thread([this] {
        impl_->stopped.wait(false);
        drain();
    });

    if (usePerIoAcceptor) {
        impl_->httpServers.reserve(ioLoops.size());
        impl_->httpServerLoops.reserve(ioLoops.size());

        // Start shard 0 first so ephemeral port 0 resolves to a concrete port shared by all acceptors.
        auto firstSrv = configureTcpServer(ioLoops[0], addr, "bh-http-0", /*attachIoPool=*/false);
        firstSrv->start();
        std::uint16_t actualPort = config_.port;
        onLoop(ioLoops[0], [&] {
            actualPort = firstSrv->address().toPort();
        });
        impl_->httpServers.push_back(std::move(firstSrv));
        impl_->httpServerLoops.push_back(ioLoops[0]);

        const trantor::InetAddress sharedAddr(config_.host, actualPort, isIpv6);
        for (std::size_t i = 1; i < ioLoops.size(); ++i) {
            auto srv = configureTcpServer(
                ioLoops[i], sharedAddr, "bh-http-" + std::to_string(i), /*attachIoPool=*/false);
            srv->start();
            impl_->httpServers.push_back(std::move(srv));
            impl_->httpServerLoops.push_back(ioLoops[i]);
        }
        for (std::size_t i = 1; i < ioLoops.size(); ++i) {
            onLoop(ioLoops[i], [] {});
        }
        if (!impl_->stopped) impl_->port = actualPort;
    } else {
        auto srv = configureTcpServer(impl_->mainLoop, addr, "bh-http", /*attachIoPool=*/true);
        srv->start();
        onLoop(impl_->mainLoop, [&] {
            if (!impl_->stopped) impl_->port = srv->address().toPort();
        });
        impl_->httpServers.push_back(std::move(srv));
        impl_->httpServerLoops.push_back(impl_->mainLoop);
    }
}

int Server::run() {
    start();
    signalReceived = false;
    const auto previousInt = std::signal(SIGINT, handleSignal);
    const auto previousTerm = std::signal(SIGTERM, handleSignal);
    while (impl_->stopFuture.wait_for(std::chrono::milliseconds(50)) != std::future_status::ready) {
        if (signalReceived.load()) stop();
    }
    std::signal(SIGINT, previousInt);
    std::signal(SIGTERM, previousTerm);
    return 0;
}

void Server::stop() {
    if (!impl_->stopped.exchange(true)) {
        if (!impl_->controller.joinable()) return drain();
        impl_->stopped.notify_all();
    }
    // Callbacks must return before the controller can join their loops.
    if (trantor::EventLoop::getEventLoopOfCurrentThread() ||
        (impl_->httpPool && impl_->httpPool->onWorkerThread()) ||
        (impl_->wsPool && impl_->wsPool->onWorkerThread()) ||
        (impl_->tcpPool && impl_->tcpPool->onWorkerThread()) ||
        (impl_->udpPool && impl_->udpPool->onWorkerThread()) ||
        (impl_->pool && impl_->pool->onWorkerThread()) ||
        std::this_thread::get_id() == impl_->controller.get_id()) return;
    impl_->stopFuture.wait();
}

void Server::drain() {
    auto loops = impl_->ioLoopPool ? impl_->ioLoopPool->getLoops()
                                  : std::vector<trantor::EventLoop*>{};
    auto barrier = [&] {
        for (auto* loop : loops) onLoop(loop, [] {});
    };
    if (!impl_->httpServers.empty()) {
        std::vector<trantor::TcpConnectionPtr> connections;
        onLoop(impl_->mainLoop, [this] {
#ifdef BH_HTTP_ENABLE_H3
            if (impl_->h3) impl_->h3->drain();
#endif
            impl_->port = 0;
        });
        for (std::size_t i = 0; i < impl_->httpServers.size(); ++i) {
            auto* srv = impl_->httpServers[i].get();
            auto* srvLoop = impl_->httpServerLoops[i];
            auto part = onLoop(srvLoop, [srv] {
                return srv->stopAccepting();
            });
            connections.insert(connections.end(),
                               std::make_move_iterator(part.begin()),
                               std::make_move_iterator(part.end()));
        }
        barrier(); // finish dispatch before shutting the worker queues
        impl_->stopAllPools();
        barrier(); // publish all worker replies before checking transport buffers
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(config_.drainTimeoutMs);
        do {
            std::atomic<bool> busy{false};
            for (const auto& conn : connections) {
                conn->getLoop()->queueInLoop([conn, &busy] {
                    if (!conn->connected()) return;
                    auto ctx = conn->getContext<ConnectionContext>();
#ifdef BH_HTTP_ENABLE_H2
                    if (ctx && ctx->h2) {
                        ctx->h2->drain();
                        if (ctx->h2->busy() || conn->outputPending()) busy = true;
                        else conn->shutdown();
                        return;
                    }
#endif
                    if (ctx) ctx->flushReady(conn);
                    if (conn->outputPending() || (ctx && !ctx->pendingEmpty())) busy = true;
                    else conn->shutdown();
                });
            }
            barrier();
#ifdef BH_HTTP_ENABLE_H3
            if (impl_->h3 && onLoop(impl_->mainLoop, [this] { return impl_->h3->busy(); })) busy = true;
#endif
            if (!busy) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        } while (std::chrono::steady_clock::now() < deadline);
#ifdef BH_HTTP_ENABLE_H3
        if (impl_->h3) onLoop(impl_->mainLoop, [this] { impl_->h3.reset(); });
#endif
        for (auto& srv : impl_->httpServers) {
            srv->stop();
        }
        barrier();
        onLoop(impl_->mainLoop, [] {}); // process connectionClosed
        barrier(); // process connectDestroyed before releasing I/O loops
        impl_->httpServers.clear();
        impl_->httpServerLoops.clear();
    } else {
        impl_->stopAllPools();
    }
    for (auto& tcp : impl_->tcpEndpoints) tcp->stop();
    for (auto& udp : impl_->udpEndpoints) udp->stop();
    impl_->ioLoopPool.reset();
    for (auto& cb : impl_->shutdownCallbacks) {
        try {
            if (cb) cb();
        } catch (...) {
            std::cerr << "bh_http shutdown callback failed\n";
        }
    }
    impl_->stopSignal.set_value();
}

std::uint16_t Server::boundPort() const noexcept {
    return impl_->port.load();
}

bh_net::BlockingPool& Server::blockingPool() {
    if (!impl_->blockingPool) {
        const auto plan = bh_net::buildTopologyThreadPlan(
            multi_platforms::getCPUCoreInfos(), config_.workerCoresPerIoThread);
        const unsigned blockingIoThreads =
            config_.blockingIoThreads == 0 ? plan.blockingIoThreads : config_.blockingIoThreads;
        impl_->blockingPool = std::make_unique<bh_net::BlockingPool>(
            blockingIoThreads, config_.pinThreadsToCpu,
            config_.threadAffinitySelector, config_.workerCoresPerIoThread);
    }
    return *impl_->blockingPool;
}

}  // namespace bh_http
