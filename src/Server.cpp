#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include <trantor/net/inner/TlsDiagnostics.h>
#include "BodyReuse.hpp"
#include <cstdlib>
#include <optional>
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
#include <cmath>
#include <thread>
#include "bh_http/Server.hpp"
#include "bh_http/HttpParser.hpp"
#include "bh_net/ClientTypes.hpp"
#include "SimdScan.hpp"
#include "Scratch.hpp"
#include "PeerAddress.hpp"
#include <fstream>
#include <filesystem>
#include <limits>

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledList.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/Memory/SegmentedObjectPool.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <trantor/net/EventLoopThread.h>
#include <trantor/net/EventLoopThreadPool.h>
#include <trantor/net/InetAddress.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/net/TcpServer.h>
#include <trantor/net/inner/BufferNode.h>
#include <trantor/utils/MsgBuffer.h>

#if defined(__linux__) || defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
#include <sys/socket.h>
#endif
#ifdef __linux__
#include <linux/filter.h>
#endif

#include <array>
#include <atomic>
#include <charconv>
#include <csignal>
#include <deque>
#include <future>
#include <iostream>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace bh_http
{

    namespace
    {

        std::size_t resolveInitialReadBufferBytes(std::size_t overrideBytes,
                                                  std::size_t fallbackBytes)
        {
            const std::size_t value =
                overrideBytes != 0
                    ? overrideBytes
                    : (fallbackBytes != 0 ? fallbackBytes
                                          : trantor::MsgBuffer::kDefaultInitialReadBufferBytes);
            if (value < trantor::MsgBuffer::kMinInitialReadBufferBytes)
                throw std::invalid_argument("initialReadBufferBytes is too small");
            return value;
        }

        std::atomic<std::uint64_t> nextWsChannelId{1'000'000};
        std::atomic<bool> signalReceived{false};
        static_assert(std::atomic<bool>::is_always_lock_free);

        void handleSignal(int)
        {
            signalReceived.store(true, std::memory_order_relaxed);
        }

        const char *reasonPhrase(Status status) noexcept
        {
            switch (status)
            {
            case Status::Ok:
                return "OK";
            case Status::Created:
                return "Created";
            case Status::NoContent:
                return "No Content";
            case Status::PartialContent:
                return "Partial Content";
            case Status::NotModified:
                return "Not Modified";
            case Status::BadRequest:
                return "Bad Request";
            case Status::Unauthorized:
                return "Unauthorized";
            case Status::Forbidden:
                return "Forbidden";
            case Status::NotFound:
                return "Not Found";
            case Status::MethodNotAllowed:
                return "Method Not Allowed";
            case Status::Conflict:
                return "Conflict";
            case Status::PayloadTooLarge:
                return "Payload Too Large";
            case Status::TooEarly:
                return "Too Early";
            case Status::TooManyRequests:
                return "Too Many Requests";
            case Status::InternalServerError:
                return "Internal Server Error";
            case Status::ServiceUnavailable:
                return "Service Unavailable";
            }
            return "OK";
        }

        bool hasHeaderControl(std::string_view sv) noexcept
        {
            for (char c : sv)
            {
                if (c == '\r' || c == '\n' || c == '\0')
                    return true;
            }
            return false;
        }

        // The first write keeps the direct path. Later synchronous replies
        // share a bounded buffer within the current receive callback.
        struct HttpWriteBatch
        {
            static constexpr std::size_t capacity = 16 * 1024;
            static thread_local char buffer[capacity];
            static thread_local HttpWriteBatch *active;
            HttpWriteBatch *previous;
            trantor::TcpConnection *conn;
            std::size_t used = 0;
            bool wrote = false;

            HttpWriteBatch(trantor::TcpConnection *c, bool enabled)
                : previous(active), conn(c)
            {
                if (previous) previous->flush();
                active = enabled ? this : nullptr;
            }
            void flush()
            {
                if (used) {
                    const auto n = std::exchange(used, 0);
                    conn->send(buffer, n);
                }
            }
            void send(const char *data, std::size_t size)
            {
                if (!wrote || size > capacity) {
                    flush();
                    conn->send(data, size);
                    wrote = true;
                    return;
                }
                if (size > capacity - used) flush();
                std::memcpy(buffer + used, data, size);
                used += size;
            }
            ~HttpWriteBatch()
            {
                flush();
                active = previous;
            }
        };
        thread_local char HttpWriteBatch::buffer[HttpWriteBatch::capacity];
        thread_local HttpWriteBatch *HttpWriteBatch::active = nullptr;

        // Inline 快速路径：同步小响应直接序列化到栈缓冲并一次 send，覆盖
        // Content-Type/Cache-Control/Set-Cookie/额外头/CORS 与内联正文；
        // 无文件、非 204/HEAD 且总长不超过 1024 B 时完全避免创建 Http1Stream
        // 与连接级 responseHeader；预留头部的 JSON 可直接发送至 16 KiB。
        bool tryWriteSimpleHttpResponse(trantor::TcpConnection *conn,
                                        Response &res,
                                        bool keepAlive,
                                        std::string_view allowedOrigin,
                                        std::string_view requestOrigin,
                                        std::string_view altSvc,
                                        HttpWriteBatch *batch = nullptr)
        {
            if (!conn
#ifdef BH_HTTP_LEGACY_SEND_CHECKS
                || !conn->connected()
#endif
            )
                return true;
            if (res.status() == Status::NoContent || res.status() == Status::NotModified || !res.filePath().empty() || res.fileSize() != 0)
                return false;
            const auto body = res.body();
            auto send = [&](const char *data, std::size_t size) {
                if (batch) batch->send(data, size);
#ifdef BH_HTTP_LEGACY_SEND_CHECKS
                else conn->send(data, size);
#else
                else conn->sendInLoopChecked(data, size);
#endif
            };
            auto shutdown = [&] {
                if (batch) batch->flush();
                conn->shutdown();
            };
            std::array<char, 1024> out; // Only the initialized prefix [0, used) is sent.
            std::size_t used = 0;
            auto append = [&](std::string_view sv) -> bool
            {
                if (sv.size() > out.size() - used)
                    return false;
                if (!sv.empty())
                    std::memcpy(out.data() + used, sv.data(), sv.size());
                used += sv.size();
                return true;
            };
            auto appendUint = [&](std::uint64_t value) -> bool
            {
                const auto r = std::to_chars(out.data() + used, out.data() + out.size(), value);
                if (r.ec != std::errc{}) return false;
                used = static_cast<std::size_t>(r.ptr - out.data());
                return true;
            };
            // Common small responses have no optional headers. Keep the
            // same dynamic body and length; all other cases use the full
            // serializer below.
            const auto type = res.contentType();
            const bool plainText = res.status() == Status::Ok && type == "text/plain; charset=utf-8";
            const bool json = !plainText && res.status() == Status::Ok &&
                              type == "application/json; charset=utf-8";
            if (res.status() == Status::Ok && (plainText || json) &&
                body.size() <= 512 && res.cacheControl().empty() &&
                res.setCookieHeader().empty() && res.extraHeaders().empty() &&
                altSvc.empty() && (allowedOrigin.empty() || requestOrigin != allowedOrigin))
            {
                if (!append(plainText ? "HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: "
                                      : "HTTP/1.1 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: ") ||
                    !appendUint(body.size()) ||
                    !append(keepAlive ? "\r\nConnection: keep-alive\r\n\r\n"
                                      : "\r\nConnection: close\r\n\r\n") ||
                    !append(body))
                    return false;
                send(out.data(), used);
                if (!keepAlive) shutdown();
                return true;
            }
            if (res.status() == Status::Ok)
                append("HTTP/1.1 200 OK");
            else if (!append("HTTP/1.1 ") || !appendUint(static_cast<std::uint16_t>(res.status())) ||
                !append(" ") || !append(reasonPhrase(res.status())))
                return false;
            if (res.contentType() == "application/json; charset=utf-8")
            {
                if (!append("\r\nContent-Type: application/json; charset=utf-8")) return false;
            }
            else if (!res.contentType().empty() && !hasHeaderControl(res.contentType()))
            {
                if (!append("\r\nContent-Type: ") || !append(res.contentType()))
                    return false;
            }
            if (!append("\r\nContent-Length: ") || !appendUint(body.size()))
                return false;
            if (!res.cacheControl().empty() && !hasHeaderControl(res.cacheControl()))
            {
                if (!append("\r\nCache-Control: ") || !append(res.cacheControl()))
                    return false;
            }
            if (!res.setCookieHeader().empty() && !hasHeaderControl(res.setCookieHeader()))
            {
                if (!append("\r\nSet-Cookie: ") || !append(res.setCookieHeader()))
                    return false;
            }
            if (!allowedOrigin.empty() && requestOrigin == allowedOrigin &&
                !hasHeaderControl(allowedOrigin))
            {
                if (!append("\r\nAccess-Control-Allow-Origin: ") ||
                    !append(allowedOrigin) ||
                    !append("\r\nAccess-Control-Allow-Credentials: true\r\nVary: Origin"))
                    return false;
            }
            for (const auto &[name, value] : res.extraHeaders())
            {
                if (name.empty() || hasHeaderControl(name.view()) || hasHeaderControl(value.view()))
                    continue;
                if (!append("\r\n") || !append(name.view()) || !append(": ") ||
                    !append(value.view()))
                    return false;
            }
            if (!altSvc.empty())
            {
                if (!append("\r\nAlt-Svc: ") || !append(altSvc))
                    return false;
            }
            if (!append(keepAlive ? "\r\nConnection: keep-alive\r\n\r\n"
                                  : "\r\nConnection: close\r\n\r\n"))
                return false;
            // HTTP and TLS both accept a contiguous response. Any response
            // buffer with reserved header space (JSON, gzip, protobuf, binary)
            // can prepend the header in place and send once. send() owns any
            // unsent tail. Keep large bodies on shared nodes.
            if (body.size() <= 16384 - used)
            {
                BH_TLS_TRACE(if (conn->isSSLConnection()) ++trantor::tls_diag::ownedPrependAttempts;)
                const auto wire = res.prefixHeader({out.data(), used});
                if (!wire.empty())
                {
                    BH_TLS_TRACE(if (conn->isSSLConnection()) ++trantor::tls_diag::ownedPrependHits;)
                    send(wire.data(), wire.size());
#ifdef BH_HTTP_ENABLE_JSON
                    // The synchronous send consumed the bytes or copied its
                    // unsent tail. Only a private prefixed body reaches here.
                    if (conn->isSSLConnection() && res.contentType() == "application/json; charset=utf-8")
                        bh_net::json::Encoded::recycleHttpStorage(res.takeStorage());
#endif
                    if (!keepAlive) shutdown();
                    return true;
                }
            }
            if (body.size() > out.size() - used)
            {
                // Only a parser-owned private prefix may be written, never the body.
                // Bound the copy to a single TLS fragment. send() synchronously
                // consumes or owns any unsent suffix before this scratch is reused.
                if ((!res.bodyOwner() && !res.sharedBody()) || body.size() > 16384 - used)
                    return false;
#ifdef BH_LINUX_BIO_PROBE
                static const bool split = [] {
                    const auto* style = std::getenv("BH_WRITE");
                    return style && std::string_view(style) == "split";
                }();
                if (split && conn->isSSLConnection())
                {
                    send(out.data(), used);
                    send(body.data(), body.size());
                    if (!keepAlive) shutdown();
                    return true;
                }
#endif
                BH_TLS_TRACE(if (conn->isSSLConnection()) ++trantor::tls_diag::prependAttempts;)
                const auto prefixed = detail::BodyReuse::prepend(res.bodyOwner(), body, {out.data(), used});
                if (!prefixed.empty())
                {
                    BH_TLS_TRACE(if (conn->isSSLConnection()) ++trantor::tls_diag::prepend;)
                    send(prefixed.data(), prefixed.size());
                    if (!keepAlive) shutdown();
                    return true;
                }
                auto recordLease = ThreadScratch<detail::HttpWriteScratch>::acquire();
                auto& record = recordLease->tlsRecord;
                BH_TLS_TRACE(if (conn->isSSLConnection()) { ++trantor::tls_diag::copies; trantor::tls_diag::copyBytes += used + body.size(); })
                std::memcpy(record.data(), out.data(), used);
                std::memcpy(record.data() + used, body.data(), body.size());
                send(record.data(), used + body.size());
                if (!keepAlive) shutdown();
                return true;
            }
            if (!body.empty())
            {
                std::memcpy(out.data() + used, body.data(), body.size());
                used += body.size();
            }
            send(out.data(), used);
            if (!keepAlive)
                shutdown();
            return true;
        }

        void writeHttpResponse(const trantor::TcpConnectionPtr &conn,
                               Response &&res,
                               bool keepAlive,
                               bool isHead,
                               std::string_view allowedOrigin,
                               std::string_view requestOrigin,
                               const std::shared_ptr<trantor::MsgBuffer> &headerBuf)
        {
            if (!conn || !conn->connected())
                return;

            trantor::BufferNodePtr fileNode;
            if (!isHead && res.status() != Status::NoContent && res.status() != Status::NotModified &&
                !res.filePath().empty() && res.fileSize() > 0) {
                try {
                    if (res.fileOffset() <= static_cast<unsigned long long>(std::numeric_limits<long long>::max()) &&
                        res.fileSize() <= static_cast<unsigned long long>(std::numeric_limits<long long>::max())) {
#ifdef _WIN32
                        const auto path = std::filesystem::u8path(res.filePath()).wstring();
#else
                        const PooledString path(res.filePath(), BlockMemPool::threadLocal());
#endif
                        fileNode = trantor::BufferNode::newFileBufferNode(path.c_str(),
                            static_cast<long long>(res.fileOffset()), static_cast<long long>(res.fileSize()));
                    }
                } catch (...) { fileNode.reset(); }
                if (!fileNode || !fileNode->available()) {
                    fileNode.reset();
                    res = Response::text(Status::InternalServerError, "File unavailable");
                }
            }
            const bool noContent = res.status() == Status::NoContent || res.status() == Status::NotModified;
            const bool hasFile = !isHead && !noContent && !res.filePath().empty() && res.fileSize() > 0;
            const std::size_t contentLength =
                !res.filePath().empty() && res.fileSize() > 0 ? res.fileSize() : res.body().size();

            headerBuf->retrieveAll();
            auto appendView = [&](std::string_view sv)
            {
                if (!sv.empty())
                    headerBuf->append(sv.data(), sv.size());
            };
            auto appendUint = [&](std::uint64_t value)
            {
                char num[24];
                const auto res = std::to_chars(num, num + sizeof(num), value);
                headerBuf->append(num, static_cast<std::size_t>(res.ptr - num));
            };

            appendView("HTTP/1.1 ");
            appendUint(static_cast<std::uint16_t>(res.status()));
            appendView(" ");
            appendView(reasonPhrase(res.status()));
            if (!res.contentType().empty() && !hasHeaderControl(res.contentType()))
            {
                appendView("\r\nContent-Type: ");
                appendView(res.contentType());
            }
            if (!noContent)
            {
                appendView("\r\nContent-Length: ");
                appendUint(contentLength);
            }
            if (!res.cacheControl().empty() && !hasHeaderControl(res.cacheControl()))
            {
                appendView("\r\nCache-Control: ");
                appendView(res.cacheControl());
            }
            if (!res.setCookieHeader().empty() && !hasHeaderControl(res.setCookieHeader()))
            {
                appendView("\r\nSet-Cookie: ");
                appendView(res.setCookieHeader());
            }
            if (!allowedOrigin.empty() && requestOrigin == allowedOrigin && !hasHeaderControl(allowedOrigin))
            {
                appendView("\r\nAccess-Control-Allow-Origin: ");
                appendView(allowedOrigin);
                appendView("\r\nAccess-Control-Allow-Credentials: true\r\nVary: Origin");
            }
            for (const auto &[name, value] : res.extraHeaders())
            {
                if (name.empty() || hasHeaderControl(name.view()) || hasHeaderControl(value.view()))
                    continue;
                appendView("\r\n");
                appendView(name.view());
                appendView(": ");
                appendView(value.view());
            }
            appendView(keepAlive ? "\r\nConnection: keep-alive\r\n\r\n" : "\r\nConnection: close\r\n\r\n");

            if (isHead || noContent)
            {
                conn->send(headerBuf);
            }
            else if (hasFile)
            {
                conn->send(headerBuf);
                conn->sendFileNode(std::move(fileNode));
            }
            else if (res.body().size() <= trantor::BufferNode::kInlineBodyCapacity &&
                     res.body().size() <= headerBuf->writableBytes())
            {
                // On the I/O loop send() copies any unsent tail before returning. Reuse
                // header slack for tiny bodies without allocating a scatter/gather node.
                appendView(res.body());
                conn->send(headerBuf);
            }
            else if (res.bodyOwner() || res.sharedBody())
            {
                std::shared_ptr<const void> owner = res.bodyOwner()
                                                        ? res.bodyOwner()
                                                        : std::shared_ptr<const void>(res.sharedBody());
                const auto view = res.body();
                conn->sendBuffers(headerBuf, std::move(owner), view);
            }
            else if (!res.body().empty())
            {
                const auto view = res.body();
                if (view.size() <= trantor::BufferNode::kInlineBodyCapacity)
                {
                    conn->sendBuffers(headerBuf, view);
                }
                else
                {
                    auto bodyOwner = make_segmented_shared<PooledString>(res.takeStorage());
                    const auto v = bodyOwner->view().substr(bodyOwner->size() - view.size());
                    conn->sendBuffers(headerBuf, std::move(bodyOwner), v);
                }
            }
            else
            {
                conn->send(headerBuf);
            }

            if (!keepAlive)
            {
                conn->shutdown();
            }
        }

        struct ConnectionContext;

        struct Http1Stream final : detail::CancellableStream, std::enable_shared_from_this<Http1Stream>
        {
            std::weak_ptr<ConnectionContext> context;
            std::uint64_t id = 0;
            std::atomic<bool> submitted{false};
            // Set by the producing (Worker) thread with release semantics right after
            // `response` is filled, so the first loop callback can batch-flush every
            // response that became ready since the previous turn.
            std::atomic<bool> ready{false};
            bool keepAlive = true;
            bool isHead = false;
            PooledString origin{BlockMemPool::global()};
            Response response;
            std::size_t reserved = 0;

            HttpProtocol protocol() const noexcept override { return HttpProtocol::Http1; }
            std::uint64_t streamId() const noexcept override { return id; }
            std::size_t writableBytes() const noexcept override { return 0; } // no chunk producer yet
            StreamResult sendResponse(Response &&value) override;
            void reset() override;
        };

        // Single in-flight stream stays inline; pipelined overflow is allocated
        // lazily so every keep-alive connection avoids an 88B queue struct.
        // 单个在途流内联保存，只有 pipeline 溢出时才分配 Overflow，普通长连接仅占 24B。
        struct PendingStreams
        {
            struct Overflow
            {
                PooledVector<std::shared_ptr<Http1Stream>> items{BlockMemPool::global()};
                std::size_t head = 0;
            };
            std::shared_ptr<Http1Stream> inline_;
            Overflow *overflow_ = nullptr;

            PendingStreams() = default;
            PendingStreams(const PendingStreams &) = delete;
            PendingStreams &operator=(const PendingStreams &) = delete;
            ~PendingStreams() { reset_segmented_raw_local(overflow_); }

            bool empty() const noexcept
            {
                return overflow_ ? overflow_->head >= overflow_->items.size() : !inline_;
            }
            std::size_t size() const noexcept
            {
                return overflow_ ? (overflow_->items.size() - overflow_->head) : (inline_ ? 1 : 0);
            }
            std::shared_ptr<Http1Stream> &front() noexcept
            {
                return overflow_ ? overflow_->items[overflow_->head] : inline_;
            }
            void push_back(std::shared_ptr<Http1Stream> stream)
            {
                if (!overflow_)
                {
                    if (!inline_)
                    {
                        inline_ = std::move(stream);
                        return;
                    }
                    overflow_ = make_segmented_raw_local<Overflow>();
                    overflow_->items.reserve(4);
                    overflow_->items.push_back(std::move(inline_));
                    overflow_->items.push_back(std::move(stream));
                    return;
                }
                overflow_->items.push_back(std::move(stream));
            }
            void pop_front() noexcept
            {
                if (empty())
                    return;
                if (!overflow_)
                {
                    inline_.reset();
                    return;
                }
                auto &items = overflow_->items;
                front().reset();
                ++overflow_->head;
                if (overflow_->head >= items.size())
                {
                    if (items.capacity() > 8)
                    {
                        reset_segmented_raw_local(overflow_);
                    }
                    else
                    {
                        items.clear();
                        overflow_->head = 0;
                    }
                    return;
                }
                if (overflow_->head >= 32 && overflow_->head * 2 >= items.size())
                {
                    const auto remaining = items.size() - overflow_->head;
                    for (std::size_t i = 0; i < remaining; ++i)
                        items[i] = std::move(items[i + overflow_->head]);
                    while (items.size() > remaining) items.pop_back();
                    overflow_->head = 0;
                }
            }
            void clear() noexcept
            {
                inline_.reset();
                reset_segmented_raw_local(overflow_);
            }
            void cancel_all()
            {
                while (!empty())
                {
                    front()->cancel();
                    pop_front();
                }
                // 关闭路径在连接 I/O 线程回收溢出队列，保证与本地池分配到同一线程。
                reset_segmented_raw_local(overflow_);
            }
        };

        struct ConnectionContext : std::enable_shared_from_this<ConnectionContext>
        {
            // Immutable owning I/O loop pointer (safe to read from any thread holding ctx).
            trantor::EventLoop *loop = nullptr;
            // Accessed ONLY on `loop` thread; cleared alongside conn->clearContext() to
            // break the conn <-> ctx cycle without requiring a second weak_ptr lock on Workers.
            trantor::TcpConnectionPtr conn;
            // HTTP state is released on WebSocket upgrade; HTTP/2 and
            // WebSocket-only connections never retain an HTTP/1 parser.
            std::shared_ptr<HttpParser> parser;
            // Only touched on the connection's I/O loop. Format once on first use.
            PooledString peerIp{BlockMemPool::global()};
            bool peerIpInitialized = false;
            // Yielded HTTP/1 input must outlive the receive callback. New
            // socket data is appended here until the continuation catches up.
            std::shared_ptr<trantor::MsgBuffer> deferredInput;
            bool httpResumePending = false;
            bool resumingHttp = false;
#ifdef BH_HTTP_ENABLE_H2
            std::shared_ptr<Http2Session> h2;
#endif
            // Assigned only on successful WebSocket upgrade and never reset
            // while this context is alive. Handlers can copy the owning channel.
            bh_net::ChannelPtr ws;
            WebSocketConnection& webSocket() const noexcept {
                return static_cast<WebSocketConnection&>(*ws);
            }
            PendingStreams pending;
            // 响应头序列化缓冲：同一连接同一时刻只允许一个响应占用发送队列（flushReady 串行化），
            // 因此整条连接复用一个块池化 MsgBuffer，常规响应头零堆分配、零块池重复分配。
            std::shared_ptr<trantor::MsgBuffer> responseHeader;
            // 配置级不可变响应头直接引用 Server::Impl 持有的字符串，避免每连接复制一份。
            const PooledString *allowedOrigin = nullptr;
            const PooledString *altSvc = nullptr;

            bool pendingEmpty() const noexcept { return pending.empty(); }
            std::string_view allowedOriginView() const noexcept
            {
                return allowedOrigin ? allowedOrigin->view() : std::string_view{};
            }
            std::string_view altSvcView() const noexcept
            {
                return altSvc ? altSvc->view() : std::string_view{};
            }
            std::atomic<std::size_t> remaining;
            std::atomic<bool> flushPosted{false};
            std::size_t inFlightReserved = 0;
            std::uint64_t sequence = 0;
            bool closing = false;
            // Accessed only on the connection loop, including nested callbacks.
            unsigned borrowDepth = 0;
            bool clearWhenUnborrowed = false;

            ConnectionContext(const trantor::TcpConnectionPtr &connection,
                              const ServerConfig &cfg, const PooledString &allowedOriginStr,
                              const PooledString &altSvcStr)
                : loop(connection->getLoop()),
                  conn(connection),
                  allowedOrigin(&allowedOriginStr),
                  altSvc(&altSvcStr),
                  remaining(cfg.maxQueuedResponseBytes)
            {
            }

            HttpStreamPtr open(const trantor::TcpConnectionPtr &connection, bool keepAlive,
                               std::string_view origin = {}, bool isHead = false)
            {
                auto stream = make_segmented_shared<Http1Stream>();
                stream->context = weak_from_this();
                stream->id = ++sequence;
                stream->keepAlive = keepAlive;
                stream->isHead = isHead;
                if (!allowedOriginView().empty() && !origin.empty())
                {
                    stream->origin = origin;
                }
                pending.push_back(stream);
                connection->deferPeerClose(true);
                closing = !keepAlive;
                return stream;
            }

            void flushReady(const trantor::TcpConnectionPtr &conn)
            {
                if (!conn->outputPending() && inFlightReserved) {
                    remaining.fetch_add(inFlightReserved);
                    inFlightReserved = 0;
                }
                // Only one response at a time may occupy the transport write queue.
                while (!pendingEmpty() && pending.front()->ready.load(std::memory_order_acquire) &&
                       conn->connected() && !conn->outputPending())
                {
                    auto slot = std::move(pending.front());
                    pending.pop_front();
                    inFlightReserved = slot->reserved;
                    // 同步/Worker 小响应同样免分配连接级 responseHeader：直接栈缓冲直写。
                    if (!slot->isHead &&
                        tryWriteSimpleHttpResponse(conn.get(), slot->response, slot->keepAlive,
                                                   allowedOriginView(), slot->origin.view(),
                                                   altSvcView()))
                    {
                        if (!slot->keepAlive)
                        {
                            pending.cancel_all();
                            break;
                        }
                        if (!conn->outputPending()) {
                            remaining.fetch_add(inFlightReserved);
                            inFlightReserved = 0;
                        }
                        continue;
                    }
                    if (!altSvcView().empty())
                        slot->response.addHeader("Alt-Svc", altSvcView());
                    if (!responseHeader)
                    {
                        responseHeader = make_segmented_shared<trantor::MsgBuffer>(
                            512 - trantor::MsgBuffer::kBufferOffset);
                    }
                    writeHttpResponse(conn, std::move(slot->response), slot->keepAlive, slot->isHead,
                                      allowedOriginView(), slot->origin.view(), responseHeader);
                    if (!conn->outputPending()) {
                        remaining.fetch_add(inFlightReserved);
                        inFlightReserved = 0;
                    }
                    if (!slot->keepAlive)
                    {
                        pending.cancel_all();
                        break;
                    }
                }
                // An inline response can finish midway through a resumed slice.
                if (!resumingHttp && !httpResumePending && pendingEmpty())
                    conn->deferPeerClose(false);
            }
        };

        // A synchronous close may run inside a receive or write callback.
        // Defer clearing until the outermost borrower exits, even if the loop
        // is nested or stopping. No task or connection reference is queued.
        // A synchronous receive does not need a shared_ptr. Acquire one
        // lazily when a stream, upgrade or continuation must retain it.
        class InlineConnection
        {
          public:
            InlineConnection(trantor::TcpConnection &c) noexcept : conn_(&c) {}
            InlineConnection(const trantor::TcpConnectionPtr &c) noexcept
                : conn_(c.get()), owner_(c) {}
            trantor::TcpConnection *operator->() const noexcept { return conn_; }
            trantor::TcpConnection *get() const noexcept { return conn_; }
            const trantor::TcpConnectionPtr &own() const
            {
                if (!owner_) owner_ = conn_->owningHandle();
                return owner_;
            }
          private:
            trantor::TcpConnection *conn_;
            mutable trantor::TcpConnectionPtr owner_;
        };
        struct ContextBorrow
        {
            trantor::TcpConnection *conn;
            ConnectionContext *ctx;
            ContextBorrow(trantor::TcpConnection *c, ConnectionContext *p) noexcept
                : conn(c), ctx(p) { if (ctx) ++ctx->borrowDepth; }
            ContextBorrow(const trantor::TcpConnectionPtr &c, ConnectionContext *p) noexcept
                : ContextBorrow(c.get(), p) {}
            ~ContextBorrow()
            {
                if (ctx && --ctx->borrowDepth == 0 && ctx->clearWhenUnborrowed)
                {
                    ctx->conn.reset();
                    conn->clearContext();
                }
            }
            ContextBorrow(const ContextBorrow &) = delete;
            ContextBorrow &operator=(const ContextBorrow &) = delete;
        };

        void Http1Stream::reset()
        {
            cancel();
            if (auto ctx = context.lock())
            {
                auto *loop = ctx->loop;
                loop->runInLoop([ctx = std::move(ctx)] {
                    if (ctx->conn)
                        ctx->conn->forceClose();
                });
            }
        }

        StreamResult Http1Stream::sendResponse(Response &&value)
        {
            auto ctx = context.lock();
            if (!ctx || cancelled() || submitted.exchange(true))
                return StreamResult::Closed;

            // Reserve before posting so worker completions waiting on the loop count too.
            // Files remain on disk until their turn. Never drop a completed write's reply
            // in favour of a retryable error: close on an exhausted response budget.
            const auto bytes = value.queuedBytes(!isHead);
            auto available = ctx->remaining.load();
            do
            {
                if (bytes > available)
                {
                    ctx->loop->runInLoop([self = shared_from_this()]
                                         { self->reset(); });
                    return StreamResult::Closed;
                }
            } while (!ctx->remaining.compare_exchange_weak(available, available - bytes));
            reserved = bytes;
            response = std::move(value);
            ready.store(true, std::memory_order_release);
            auto *loop = ctx->loop;
            if (loop->isInLoopThread())
            {
                if (!ctx->conn)
                    return StreamResult::Closed;
                ctx->flushReady(ctx->conn);
                return StreamResult::Accepted;
            }
            // Clear before flushing so a racing producer can post another wakeup.
            // Single shared_ptr capture (16B) fits well within PooledFunc inline storage.
            if (!ctx->flushPosted.exchange(true, std::memory_order_acq_rel))
                loop->queueInLoop([ctx = std::move(ctx)] {
                    ctx->flushPosted.store(false, std::memory_order_release);
                    if (ctx->conn)
                        ctx->flushReady(ctx->conn);
                });
            return StreamResult::Accepted;
        }

        Response executeRouteRef(const RouteRef &matched, Request &req)
        {
            try
            {
                struct Chain
                {
                    const RouteRef &matched;
                    std::size_t idx = 0;
                    Response operator()(Request &r)
                    {
                        const std::size_t gSize =
                            matched.globalMiddlewares ? matched.globalMiddlewares->size() : 0;
                        const std::size_t rSize =
                            matched.routeMiddlewares ? matched.routeMiddlewares->size() : 0;
                        if (idx < gSize)
                        {
                            const auto &mw = (*matched.globalMiddlewares)[idx++];
                            return mw(r, [this](Request &nextReq)
                                      { return (*this)(nextReq); });
                        }
                        const std::size_t rIdx = idx - gSize;
                        if (rIdx < rSize)
                        {
                            ++idx;
                            const auto &mw = (*matched.routeMiddlewares)[rIdx];
                            return mw(r, [this](Request &nextReq)
                                      { return (*this)(nextReq); });
                        }
                        return (*matched.handler)(r);
                    }
                } chain{matched, 0};
                return chain(req);
            }
            catch (const std::exception &e)
            {
                std::cerr << "bh_http handler: " << e.what() << '\n';
                return Response::text(Status::InternalServerError, "Internal server error");
            }
            catch (...)
            {
                std::cerr << "bh_http handler: unknown exception\n";
                return Response::text(Status::InternalServerError, "Internal server error");
            }
        }

        Response executeRoute(const RouteMatch &matched, Request &req)
        {
            try
            {
                struct Chain
                {
                    const RouteMatch &matched;
                    std::size_t idx = 0;
                    Response operator()(Request &r)
                    {
                        if (idx >= matched.middlewares.size())
                        {
                            return matched.handler(r);
                        }
                        const auto &mw = matched.middlewares[idx++];
                        return mw(r, [this](Request &nextReq)
                                  { return (*this)(nextReq); });
                    }
                } chain{matched, 0};
                return chain(req);
            }
            catch (const std::exception &e)
            {
                std::cerr << "bh_http handler: " << e.what() << '\n';
                return Response::text(Status::InternalServerError, "Internal server error");
            }
            catch (...)
            {
                std::cerr << "bh_http handler: unknown exception\n";
                return Response::text(Status::InternalServerError, "Internal server error");
            }
        }

        // RAII guard that returns a Request to RequestPool on any exit path
        // (Inline handler, Worker coroutine completion, CORS preflight, 404, or 503 overload).
        // RAII 回收守卫：确保 Request 在任意退出路径（Inline、Worker 协程、预检、404、503）都能安全归还复用池。
        struct RequestRecycler
        {
            Request *req;
            bool active = true;
            explicit RequestRecycler(Request &value) noexcept : req(&value) {}
            // Handle owners recycle themselves, including on failed admission.
            explicit RequestRecycler(RequestPool::Handle &) noexcept : req(nullptr) {}
            ~RequestRecycler()
            {
                if (active && req)
                    RequestPool::release(std::move(*req));
            }
        };

        static Request &requestRef(Request &request) noexcept { return request; }
        static Request &requestRef(RequestPool::Handle &request) noexcept { return *request; }

        // HTTP/1 files are sent by the transport. Keep the offload awaiter and
        // suspended response out of the frame for synchronous HTTP/1 handlers.
        // The frame owns either the stable HTTP/1 slot or the legacy value.
        template <class Owner>
        bh_net::Task runWorkerRequest(HttpStreamPtr stream, Owner owner, RouteRef matched)
        {
            RequestRecycler recycler{owner};
            auto res = executeRouteRef(matched, requestRef(owner));
            stream->sendResponse(std::move(res));
            co_return;
        }

        // Stream submission is one-shot on all protocols, including after a partial handler success.
        void asyncFailed(void *ptr) noexcept
        {
            auto &stream = *static_cast<IHttpStream *>(ptr);
            try {
                if (!stream.cancelled())
                    stream.sendResponse(Response::text(Status::InternalServerError, "Internal server error"));
            } catch (...) {
                try { stream.reset(); } catch (...) {}
            }
        }

        // Legacy middleware has a synchronous next() returning a Response. Run
        // that stack on a separate bounded pool while the async handler keeps
        // its normal executor. The proxy holds the response for the unwind.
        class MiddlewareStream final : public detail::CancellableStream,
                                       public std::enable_shared_from_this<MiddlewareStream>
        {
            HttpStreamPtr target_;
            SmartLock mu_;
            SmartCondition cv_;
            std::optional<Response> response_;
        public:
            explicit MiddlewareStream(HttpStreamPtr target) : target_(std::move(target)) {}
            void attach() {
                std::weak_ptr<MiddlewareStream> weak = shared_from_this();
                target_->onCancel([weak] {
                    if (auto self = weak.lock()) { self->cancel(); self->cv_.notify_all(); }
                });
            }
            HttpProtocol protocol() const noexcept override { return target_->protocol(); }
            std::uint64_t streamId() const noexcept override { return target_->streamId(); }
            std::size_t writableBytes() const noexcept override { return 0; }
            void reset() override { cancel(); cv_.notify_all(); target_->reset(); }
            StreamResult sendResponse(Response&& response) override {
                SmartLock::Guard lock(mu_);
                if (cancelled() || response_) return StreamResult::Closed;
                response_.emplace(std::move(response));
                cv_.notify_one();
                return StreamResult::Accepted;
            }
            Response wait(const std::atomic<bool>& stopping) {
                SmartLock::UniqueLock lock(mu_);
                while (!response_ && !cancelled() && !stopping.load())
                    cv_.wait_for(lock, std::chrono::milliseconds(10));
                if (response_) return std::move(*response_);
                return Response::text(Status::ServiceUnavailable, "Request cancelled");
            }
            void forward(Response response) {
                if (!cancelled() && !target_->cancelled()) target_->sendResponse(std::move(response));
            }
        };

        // Protocol adapters deliver a normalized Request and their own stream.
        // Scheduling and application routing never depend on TCP or H1 ordering.
        template <class Owner>
        void dispatchRequest(const Router &router, bh_net::CoroutinePool &pool,
                             bh_net::BlockingPool *middlewarePool, const std::atomic<bool> *middlewareStopping,
                             std::string_view allowedOrigin,
                             Owner &&owner, HttpStreamPtr stream, const RouteRef *resolved = nullptr)
        {
            RequestRecycler recycler{owner};
            Request &request = requestRef(owner);
            // CORS preflight fast path
            if (request.method() == Method::Options && !allowedOrigin.empty())
            {
                Response preflight(Status::NoContent);
                preflight.addHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
                preflight.addHeader("Access-Control-Allow-Headers", "Content-Type, Accept");
                preflight.addHeader("Access-Control-Max-Age", "7200");
                stream->sendResponse(std::move(preflight));
                return;
            }

            const auto matched = resolved ? *resolved : router.matchRef(request.method(), request.path(), request.params());
            if (!matched.found)
            {
                const auto code = matched.methodNotAllowed ? Status::MethodNotAllowed : Status::NotFound;
                stream->sendResponse(Response::text(code, reasonPhrase(code)));
                return;
            }
            if (matched.asyncHandler)
            {
                if ((matched.globalMiddlewares && !matched.globalMiddlewares->empty()) ||
                    (matched.routeMiddlewares && !matched.routeMiddlewares->empty()))
                {
                    if (!middlewarePool || !middlewareStopping) {
                        stream->sendResponse(Response::text(Status::ServiceUnavailable, "Middleware unavailable"));
                        return;
                    }
                    auto *loop = trantor::EventLoop::getEventLoopOfCurrentThread();
                    // The request remains alive until next() returns. The async
                    // copy owns its body and rebinds path parameter views.
                    recycler.active = false;
                    const auto bodyBytes = request.body().size();
                    const auto targetBytes = request.target().size();
                    const auto requestBytes =
                        bodyBytes > SIZE_MAX - sizeof(Request) ||
                        targetBytes > SIZE_MAX - sizeof(Request) - bodyBytes
                            ? SIZE_MAX : sizeof(Request) + bodyBytes + targetBytes;
                    if (!middlewarePool->enqueue([&router, &pool, matched, stream, loop, middlewareStopping,
                                                  owner = std::move(owner)]() mutable {
                        RequestRecycler recycle{owner};
                        Request &request = requestRef(owner);
                        auto proxy = make_segmented_shared<MiddlewareStream>(stream);
                        proxy->attach();
                        bool invoked = false;
                        struct Chain {
                            const Router &router;
                            bh_net::CoroutinePool &pool;
                            RouteRef matched;
                            std::shared_ptr<MiddlewareStream> proxy;
                            trantor::EventLoop *loop;
                            const std::atomic<bool> &stopping;
                            bool &invoked;
                            std::size_t idx = 0;
                            Response operator()(Request &r) {
                                const auto g = matched.globalMiddlewares ? matched.globalMiddlewares->size() : 0;
                                const auto n = matched.routeMiddlewares ? matched.routeMiddlewares->size() : 0;
                                if (idx < g + n) {
                                    const auto &mw = idx < g ? (*matched.globalMiddlewares)[idx]
                                                             : (*matched.routeMiddlewares)[idx - g];
                                    ++idx;
                                    return mw(r, [this](Request &next) { return (*this)(next); });
                                }
                                if (invoked || proxy->cancelled() || stopping.load())
                                    return Response::text(Status::ServiceUnavailable, "Request cancelled");
                                invoked = true;
                                Request copy = r;
                                auto body = r.shareBody();
                                copy.borrowBody(body.view, std::move(body.owner));
                                router.matchRef(copy.method(), copy.path(), copy.params());
                                auto create = [handler = matched.asyncHandler, proxy = proxy,
                                               copy = std::move(copy)]() mutable {
                                    auto task = (*handler)(std::move(copy), proxy);
                                    if (task.valid()) task.onFailure(std::static_pointer_cast<IHttpStream>(proxy), asyncFailed);
                                    else asyncFailed(static_cast<IHttpStream*>(proxy.get()));
                                    return task;
                                };
                                if (matched.dispatch == Dispatch::Inline && loop) {
                                    loop->queueInLoop([create = std::move(create), proxy = proxy]() mutable {
                                        if (proxy->cancelled()) return;
                                        try {
                                            auto task = create();
                                            if (task.valid() && !bh_net::detail::startCoroutineOnCurrentContext(task))
                                                asyncFailed(static_cast<IHttpStream*>(proxy.get()));
                                        } catch (...) { asyncFailed(static_cast<IHttpStream*>(proxy.get())); }
                                    });
                                } else if (!pool.dispatchLazy(create)) {
                                    return Response::text(Status::ServiceUnavailable, "Server busy");
                                }
                                return proxy->wait(stopping);
                            }
                        } chain{router, pool, matched, proxy, loop, *middlewareStopping, invoked};
                        try { proxy->forward(chain(request)); }
                        catch (...) { proxy->forward(Response::text(Status::InternalServerError, "Internal server error")); }
                    }, requestBytes)) {
                        stream->sendResponse(Response::text(Status::ServiceUnavailable, "Server busy"));
                    }
                    return;
                }
                recycler.active = false;
                // Dispatch::Inline async routes stay on the current I/O loop: coroutine timers
                // and offload/async-client continuations resume on that loop via CoroutineContext.
                auto create = [&] {
                    auto task = (*matched.asyncHandler)(std::move(request), stream);
                    if (task.valid()) task.onFailure(stream, asyncFailed);
                    else asyncFailed(stream.get());
                    return task;
                };
                try {
                    if (matched.dispatch == Dispatch::Inline &&
                        bh_net::detail::canStartCoroutineOnCurrentContext()) {
                        auto task = create();
                        if (task.valid() && !bh_net::detail::startCoroutineOnCurrentContext(task))
                            asyncFailed(stream.get());
                    } else if (!pool.dispatchLazy(create)) {
                        stream->sendResponse(Response::text(Status::ServiceUnavailable, "Server busy"));
                    }
                } catch (...) {
                    asyncFailed(stream.get());
                }
            }
            else if (matched.dispatch == Dispatch::Inline)
            {
                stream->sendResponse(executeRouteRef(matched, request));
            }
            else
            {
                recycler.active = false;
                if (!pool.dispatchLazy([&]
                                       {
            // RouteRef points into the immutable Router.
            return runWorkerRequest(stream, std::move(owner), matched); }))
                {
                    recycler.active = true;
                    stream->sendResponse(Response::text(Status::ServiceUnavailable, "Server busy"));
                }
            }
        }

        template <class F>
        auto onLoop(trantor::EventLoop *loop, F fn)
        {
            using R = decltype(fn());
            if (loop->isInLoopThread())
            {
                return fn();
            }
            struct State
            {
                SmartLock mu;
                SmartCondition cv;
                bool done = false;
                std::exception_ptr error;
                std::conditional_t<std::is_void_v<R>, char, std::optional<R>> value{};
            } state;
            loop->queueInLoop([&state, f = std::move(fn)]() mutable
                              {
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
            SmartLock::Guard lock(state.mu);
            state.error = std::move(err);
            state.done = true;
            // Notify while holding state.mu so the waiter cannot return and destroy `state` early.
            state.cv.notify_one();
        } });
            SmartLock::UniqueLock lock(state.mu);
            state.cv.wait(lock, [&state]
                          { return state.done; });
            if (state.error)
                std::rethrow_exception(state.error);
            if constexpr (!std::is_void_v<R>)
            {
                return std::move(*state.value);
            }
        }

    } // namespace

    // Per-I/O-loop coroutine executor: runs Dispatch::Inline async routes and
    // ClientOpState continuations on the trantor loop thread, with a local timer
    // heap sharing one trantor timer for the earliest deadline.
    // 每个 I/O loop 的协程执行器：在 trantor loop 线程上运行 Dispatch::Inline 异步路由，
    // 并用本地定时器堆 + 单个 trantor 定时器承载大量协程定时器。
    struct IoCoroutineLoop
    {
        struct TimerNode
        {
            std::chrono::steady_clock::time_point deadline;
            bh_net::Task::Handle handle;
        };
        struct TimerLater
        {
            bool operator()(const TimerNode &a, const TimerNode &b) const noexcept
            {
                return a.deadline > b.deadline;
            }
        };

        trantor::EventLoop *loop = nullptr;
        std::size_t maxPending = 0;
        bh_net::detail::CoroutineContext context{};
        PooledVector<TimerNode> timers{BlockMemPool::global()};
        bh_net::Task::Handle activeHead{};
        trantor::TimerId wakeupTimer = trantor::InvalidTimerId;
        std::chrono::steady_clock::time_point wakeupDeadline{};
        std::chrono::steady_clock::time_point timerBase{};
        std::atomic<bool> stopping{false};
        std::atomic<std::size_t> activeCount{0};
        std::atomic<std::uint64_t> wakeupCount{0};
        std::atomic<std::uint64_t> resumedCount{0};
        // 统计字段统一使用 size_t，避免在 size_t 与 uint64_t 同型（Linux/GCC）时
        // 原子最大值辅助函数出现签名冲突。
        std::atomic<std::size_t> maxBatch{0};
        std::atomic<std::size_t> maxOverdueNs{0};
        std::atomic<std::size_t> maxHeapDepth{0};

        static void atomicMax(std::atomic<std::size_t> &slot, std::size_t value) noexcept
        {
            auto cur = slot.load(std::memory_order_relaxed);
            while (value > cur &&
                   !slot.compare_exchange_weak(cur, value, std::memory_order_relaxed))
            {
            }
        }

        explicit IoCoroutineLoop(trantor::EventLoop *target, std::size_t maxPendingCoroutines = 0)
            : loop(target), maxPending(maxPendingCoroutines)
        {
            timerBase = std::chrono::steady_clock::now();
            context.owner = this;
            context.start = &IoCoroutineLoop::startThunk;
            context.resume = &IoCoroutineLoop::resumeThunk;
            context.timer = &IoCoroutineLoop::timerThunk;
        }

        bool isActive(bh_net::Task::Handle h) const noexcept
        {
            return h && h.promise().externalOwner == this;
        }

        // Intrusive doubly-linked active list stored in the Task promise: no
        // per-request hash-node allocation on the hot path.
        void linkActive(bh_net::Task::Handle h) noexcept
        {
            h.promise().externalOwner = this;
            h.promise().externalPrev = nullptr;
            h.promise().externalNext = activeHead ? activeHead.address() : nullptr;
            if (activeHead)
                activeHead.promise().externalPrev = h.address();
            activeHead = h;
            activeCount.fetch_add(1, std::memory_order_relaxed);
        }

        void unlinkActive(bh_net::Task::Handle h) noexcept
        {
            if (!isActive(h))
                return;
            void *prev = h.promise().externalPrev;
            void *next = h.promise().externalNext;
            if (prev)
            {
                bh_net::Task::Handle::from_address(prev).promise().externalNext = next;
            }
            else
            {
                activeHead = next ? bh_net::Task::Handle::from_address(next)
                                  : bh_net::Task::Handle{};
            }
            if (next)
            {
                bh_net::Task::Handle::from_address(next).promise().externalPrev = prev;
            }
            h.promise().externalOwner = nullptr;
            h.promise().externalPrev = nullptr;
            h.promise().externalNext = nullptr;
            activeCount.fetch_sub(1, std::memory_order_relaxed);
        }

        static bool startThunk(void *owner, bh_net::Task::Handle h) noexcept
        {
            return static_cast<IoCoroutineLoop *>(owner)->startHandle(h);
        }
        static void resumeThunk(void *owner, bh_net::Task::Handle h) noexcept
        {
            static_cast<IoCoroutineLoop *>(owner)->postResume(h);
        }
        static void timerThunk(void *owner, bh_net::Task::Handle h,
                               std::chrono::steady_clock::time_point deadline) noexcept
        {
            static_cast<IoCoroutineLoop *>(owner)->addTimer(h, deadline);
        }

        bool startHandle(bh_net::Task::Handle h) noexcept
        {
            if (stopping.load(std::memory_order_acquire) || !h)
                return false;
            if (!isActive(h))
            {
                if (maxPending > 0 && activeCount.load(std::memory_order_relaxed) >= maxPending)
                    return false;
                linkActive(h);
            }
            resumeWithContext(h);
            return true;
        }

        // May be called from any thread (e.g. BlockingPool completing offload());
        // resumption is posted back onto the owning loop thread.
        void postResume(bh_net::Task::Handle h) noexcept
        {
            if (stopping.load(std::memory_order_acquire) || !h)
                return;
            loop->queueInLoop([this, h]
                              { resumeWithContext(h); });
        }

        void resumeWithContext(bh_net::Task::Handle h) noexcept
        {
            if (stopping.load(std::memory_order_acquire) || !isActive(h))
                return;
            bh_net::detail::CoroutineContextScope scope(&context);
            h.resume();
            if (h.done())
            {
                if (h.promise().error)
                {
                    try
                    {
                        std::rethrow_exception(h.promise().error);
                    }
                    catch (const std::exception &e)
                    {
                        std::cerr << "bh_net::Task: " << e.what() << '\n';
                    }
                    catch (...)
                    {
                        std::cerr << "bh_net::Task: unknown exception\n";
                    }
                }
                unlinkActive(h);
                h.destroy();
            }
        }

        void addTimer(bh_net::Task::Handle h, std::chrono::steady_clock::time_point deadline)
        {
            if (stopping.load(std::memory_order_acquire) || !isActive(h))
                return;
            deadline = bh_net::coalesceTimerDeadline(deadline, timerBase,
                                                     std::chrono::steady_clock::now());
            timers.push_back(TimerNode{deadline, h});
            std::push_heap(timers.begin(), timers.end(), TimerLater{});
            atomicMax(maxHeapDepth, timers.size());
            if (wakeupTimer == trantor::InvalidTimerId || deadline < wakeupDeadline)
            {
                scheduleWakeup(deadline);
            }
        }

        void scheduleWakeup(std::chrono::steady_clock::time_point deadline)
        {
            if (wakeupTimer != trantor::InvalidTimerId)
            {
                loop->invalidateTimer(wakeupTimer);
                wakeupTimer = trantor::InvalidTimerId;
            }
            wakeupDeadline = deadline;
            wakeupTimer = loop->runAtSteady(deadline, [this]
                                            { onWakeup(); });
        }

        void onWakeup()
        {
            wakeupTimer = trantor::InvalidTimerId;
            if (stopping.load(std::memory_order_acquire))
                return;
            wakeupCount.fetch_add(1, std::memory_order_relaxed);
            const auto now = std::chrono::steady_clock::now();
            std::size_t batch = 0;
            while (!timers.empty() && timers.front().deadline <= now)
            {
                std::pop_heap(timers.begin(), timers.end(), TimerLater{});
                const TimerNode node = timers.back();
                timers.pop_back();
                const auto overdue = std::chrono::duration_cast<std::chrono::nanoseconds>(
                    now > node.deadline ? now - node.deadline : std::chrono::steady_clock::duration{0});
                if (overdue.count() > 0)
                    atomicMax(maxOverdueNs, static_cast<std::size_t>(overdue.count()));
                ++batch;
                resumeWithContext(node.handle);
            }
            if (batch)
            {
                atomicMax(maxBatch, batch);
                resumedCount.fetch_add(batch, std::memory_order_relaxed);
            }
            if (wakeupTimer == trantor::InvalidTimerId && !timers.empty())
            {
                scheduleWakeup(timers.front().deadline);
            }
        }

        IoCoroutineTimerStats snapshot() const noexcept
        {
            IoCoroutineTimerStats out;
            out.wakeups = wakeupCount.load(std::memory_order_relaxed);
            out.resumed = resumedCount.load(std::memory_order_relaxed);
            out.maxBatch = maxBatch.load(std::memory_order_relaxed);
            out.maxOverdueNs = maxOverdueNs.load(std::memory_order_relaxed);
            out.maxHeapDepth = maxHeapDepth.load(std::memory_order_relaxed);
            return out;
        }

        // Must run on the owning loop thread before the loop is destroyed.
        void cleanup()
        {
            stopping.store(true, std::memory_order_release);
            if (wakeupTimer != trantor::InvalidTimerId)
            {
                loop->invalidateTimer(wakeupTimer);
                wakeupTimer = trantor::InvalidTimerId;
            }
            timers.clear();
            while (activeHead)
            {
                bh_net::Task::Handle h = activeHead;
                void *next = h.promise().externalNext;
                h.promise().externalOwner = nullptr;
                h.promise().externalPrev = nullptr;
                h.promise().externalNext = nullptr;
                h.destroy();
                activeHead = next ? bh_net::Task::Handle::from_address(next)
                                  : bh_net::Task::Handle{};
            }
            activeCount.store(0, std::memory_order_relaxed);
            if (bh_net::detail::currentCoroutineContext == &context)
            {
                bh_net::detail::currentCoroutineContext = nullptr;
            }
        }
    };

    struct Server::Impl
    {
        trantor::EventLoopThread mainLoopThread;
        trantor::EventLoop *mainLoop = nullptr;
        std::shared_ptr<trantor::EventLoopThreadPool> ioLoopPool;
        SegmentedUniquePtr<bh_net::CoroutinePool> pool;
        SegmentedUniquePtr<bh_net::CoroutinePool> httpPool;
        SegmentedUniquePtr<bh_net::CoroutinePool> wsPool;
        SegmentedUniquePtr<bh_net::CoroutinePool> tcpPool;
        SegmentedUniquePtr<bh_net::CoroutinePool> udpPool;
        SegmentedUniquePtr<bh_net::BlockingPool> blockingPool;
        SegmentedUniquePtr<bh_net::BlockingPool> middlewarePool;
        std::atomic<bool> middlewareStopping{false};
        SegmentedUniquePtr<IoCoroutineLoop> mainCoroutineLoop;
        PooledVector<SegmentedUniquePtr<IoCoroutineLoop>> ioCoroutineLoops{BlockMemPool::global()};
        ThreadAffinitySelector affinity;
        PooledVector<unsigned> activeClusters{BlockMemPool::global()};
        PooledVector<int> ioCpus{BlockMemPool::global()};
        bool runtimeReady = false;

        struct BoundIoResult
        {
            unsigned cluster = 0;
            int cpu = -1;
        };

        BoundIoResult bindCurrentIoThread(ThreadRole role, unsigned index,
                                          unsigned count, bool pinned)
        {
            if (!bh_net::setCurrentThreadNice(owner->config_.ioNice))
                throw std::runtime_error("Failed to apply I/O thread nice value");
            if (!affinity) return {0u, -1};
            const auto& cpus = bh_net::availableCpus();
            const auto name = std::string(bh_net::threadRoleName(role)) + "#" + std::to_string(index);
            const int cpu = affinity({role, index, count, static_cast<unsigned>(cpus.size()),
                                      bh_net::currentCpuId(), name}, cpus);
            if (!pinned && cpu < 0) return {0u, -1};
            if (!pinned) throw std::invalid_argument("Cannot mix pinned and unpinned I/O");
            auto cluster = bh_net::allowedCpu(cpu).clusterId;
            if (std::find(activeClusters.begin(), activeClusters.end(), cluster) == activeClusters.end())
                throw std::invalid_argument("I/O thread without a local worker pool");
            bh_net::pinCurrentThread(cpu);
            return {cluster, cpu};
        }

        unsigned bindIo(trantor::EventLoop *loop, ThreadRole role, unsigned index,
                        unsigned count, bool pinned)
        {
            return onLoop(loop, [&]
                          { return bindCurrentIoThread(role, index, count, pinned).cluster; });
        }

#if defined(__linux__) && defined(SO_ATTACH_REUSEPORT_CBPF)
        // Build a compact cBPF program mapping incoming SoftIRQ CPU (SKF_AD_CPU)
        // to the best local SO_REUSEPORT listener index:
        //   1) exact logical CPU match
        //   2) same physical core (SMT sibling) match
        //   3) same L3 cluster / CCX match (spread evenly across local listeners)
        //   4) fallback: cpu % listenerCount
        void attachReusePortCpuCbpf(int fd, std::size_t listenerCount) const noexcept
        {
            if (listenerCount <= 1)
                return;
            std::vector<sock_filter> prog;
            auto emitSimpleMod = [&] {
                prog.clear();
                prog.push_back(BPF_STMT(BPF_LD | BPF_W | BPF_ABS,
                                        static_cast<std::uint32_t>(SKF_AD_OFF + SKF_AD_CPU)));
                prog.push_back(BPF_STMT(BPF_ALU | BPF_MOD | BPF_K,
                                        static_cast<std::uint32_t>(listenerCount)));
                prog.push_back(BPF_STMT(BPF_RET | BPF_A, 0));
            };

            bool allPinned = ioCpus.size() == listenerCount;
            if (allPinned)
            {
                for (int c : ioCpus)
                    if (c < 0) { allPinned = false; break; }
            }
            if (!allPinned)
            {
                emitSimpleMod();
            }
            else
            {
                const auto &topo = bh_net::availableCpus();
                unsigned maxCpu = 0;
                for (const auto &c : topo)
                    if (c.index > maxCpu) maxCpu = c.index;
                for (int c : ioCpus)
                    if (static_cast<unsigned>(c) > maxCpu) maxCpu = static_cast<unsigned>(c);
                const std::size_t tableSize = static_cast<std::size_t>(maxCpu) + 1;

                std::vector<std::uint32_t> table(tableSize);
                for (std::size_t cpu = 0; cpu < tableSize; ++cpu)
                {
                    std::uint32_t chosen = static_cast<std::uint32_t>(cpu % listenerCount);
                    // 1. Exact logical CPU match
                    bool matched = false;
                    for (std::size_t i = 0; i < listenerCount; ++i)
                    {
                        if (ioCpus[i] == static_cast<int>(cpu))
                        {
                            chosen = static_cast<std::uint32_t>(i);
                            matched = true;
                            break;
                        }
                    }
                    if (!matched)
                    {
                        const bh_net::CPUCoreInfo *info = nullptr;
                        for (const auto &c : topo)
                        {
                            if (c.index == cpu) { info = &c; break; }
                        }
                        if (info)
                        {
                            // 2. Same physical core (SMT sibling)
                            for (std::size_t i = 0; i < listenerCount; ++i)
                            {
                                const auto &ic = bh_net::allowedCpu(ioCpus[i]);
                                if (ic.clusterId == info->clusterId &&
                                    ic.physicalCoreId == info->physicalCoreId)
                                {
                                    chosen = static_cast<std::uint32_t>(i);
                                    matched = true;
                                    break;
                                }
                            }
                            // 3. Same L3 cluster / CCX
                            if (!matched)
                            {
                                std::vector<std::uint32_t> clusterListeners;
                                for (std::size_t i = 0; i < listenerCount; ++i)
                                {
                                    const auto &ic = bh_net::allowedCpu(ioCpus[i]);
                                    if (ic.clusterId == info->clusterId)
                                        clusterListeners.push_back(static_cast<std::uint32_t>(i));
                                }
                                if (!clusterListeners.empty())
                                {
                                    chosen = clusterListeners[cpu % clusterListeners.size()];
                                }
                            }
                        }
                    }
                    table[cpu] = chosen;
                }

                // Check if table is equivalent to simple (cpu % listenerCount)
                bool isSimpleMod = true;
                for (std::size_t cpu = 0; cpu < tableSize; ++cpu)
                {
                    if (table[cpu] != static_cast<std::uint32_t>(cpu % listenerCount))
                    {
                        isSimpleMod = false;
                        break;
                    }
                }
                if (isSimpleMod)
                {
                    emitSimpleMod();
                }
                else
                {
                    struct Run { std::uint32_t lo; std::uint32_t idx; };
                    std::vector<Run> runs;
                    runs.reserve(tableSize);
                    for (std::size_t cpu = 0; cpu < tableSize; ++cpu)
                    {
                        if (runs.empty() || runs.back().idx != table[cpu])
                            runs.push_back({static_cast<std::uint32_t>(cpu), table[cpu]});
                    }
                    if (runs.size() == 1)
                    {
                        prog.push_back(BPF_STMT(BPF_RET | BPF_K, runs[0].idx));
                    }
                    else
                    {
                        const std::size_t treeSize = runs.size() * 2 - 1;
                        if (treeSize > 255)
                        {
                            emitSimpleMod();
                        }
                        else
                        {
                            prog.reserve(treeSize + 4);
                            prog.push_back(BPF_STMT(BPF_LD | BPF_W | BPF_ABS,
                                                    static_cast<std::uint32_t>(SKF_AD_OFF + SKF_AD_CPU)));
                            prog.push_back(BPF_JUMP(BPF_JMP | BPF_JGE | BPF_K,
                                                    static_cast<std::uint32_t>(tableSize),
                                                    static_cast<std::uint8_t>(treeSize), 0));
                            auto emitTree = [&](const auto &self, std::size_t l, std::size_t r) -> void {
                                if (r - l == 1)
                                {
                                    prog.push_back(BPF_STMT(BPF_RET | BPF_K, runs[l].idx));
                                    return;
                                }
                                const std::size_t mid = l + (r - l) / 2;
                                const std::size_t leftSize = (mid - l) * 2 - 1;
                                prog.push_back(BPF_JUMP(BPF_JMP | BPF_JGE | BPF_K,
                                                        runs[mid].lo,
                                                        static_cast<std::uint8_t>(leftSize), 0));
                                self(self, l, mid);
                                self(self, mid, r);
                            };
                            emitTree(emitTree, 0, runs.size());
                            prog.push_back(BPF_STMT(BPF_ALU | BPF_MOD | BPF_K,
                                                    static_cast<std::uint32_t>(listenerCount)));
                            prog.push_back(BPF_STMT(BPF_RET | BPF_A, 0));
                        }
                    }
                }
            }

            sock_fprog fprog{};
            fprog.len = static_cast<unsigned short>(prog.size());
            fprog.filter = prog.data();
            // Best-effort: restricted containers or older kernels may reject cBPF.
            (void)::setsockopt(fd, SOL_SOCKET, SO_ATTACH_REUSEPORT_CBPF, &fprog, sizeof(fprog));
        }
#endif
        PooledVector<SegmentedUniquePtr<trantor::TcpServer>> httpServers{BlockMemPool::global()};
        PooledVector<trantor::EventLoop *> httpServerLoops{BlockMemPool::global()};

        bh_net::CoroutinePool &poolFor(ThreadRole role) noexcept
        {
            if (role == ThreadRole::HttpWorker && httpPool)
                return *httpPool;
            if (role == ThreadRole::WebSocketWorker && wsPool)
                return *wsPool;
            if (role == ThreadRole::TcpWorker && tcpPool)
                return *tcpPool;
            if (role == ThreadRole::UdpWorker && udpPool)
                return *udpPool;
            return *pool;
        }

        template <class Handlers>
        void wrapStreamCallbacks(ThreadRole role, Handlers &handlers)
        {
            if (handlers.onClose)
            {
                handlers.onClose = [this, role, fn = std::move(handlers.onClose)](const auto &ch)
                {
                    poolFor(role).dispatchTo(ch->id(), bh_net::makeTask([fn, ch]
                                                                        { fn(ch); }),
                                             true);
                };
            }
#ifdef BH_HTTP_ENABLE_JSON
            if (handlers.onJson)
            {
                handlers.onJson = [this, role, fn = std::move(handlers.onJson)](
                                      const auto &ch, bh_net::json::Document doc)
                {
                    if (!poolFor(role).dispatchTo(ch->id(), bh_net::makeTask(
                                                                [fn, ch, doc = std::move(doc)]() mutable
                                                                { try { fn(ch, std::move(doc)); } catch (...) { ch->close(); } })))
                        ch->close();
                };
            }
#endif
        }

        void stopAllPools() noexcept
        {
            middlewareStopping.store(true);
            if (middlewarePool)
                middlewarePool->stop();
            if (httpPool)
                httpPool->stop();
            if (wsPool)
                wsPool->stop();
            if (tcpPool)
                tcpPool->stop();
            if (udpPool)
                udpPool->stop();
            if (pool)
                pool->stop();
            if (blockingPool)
                blockingPool->stop();
        }

        void cleanupCoroutineLoops()
        {
            for (auto &state : ioCoroutineLoops)
            {
                if (state && state->loop)
                {
                    onLoop(state->loop, [p = state.get()]
                           { p->cleanup(); });
                }
            }
            if (mainCoroutineLoop && mainLoop)
            {
                onLoop(mainLoop, [p = mainCoroutineLoop.get()]
                       { p->cleanup(); });
            }
        }
#ifdef BH_HTTP_ENABLE_H3
        std::shared_ptr<detail::QuicResources> quicResources;
        std::shared_ptr<Http3Server> h3;
#endif
        PooledList<PooledString> wsRouteKeys{BlockMemPool::global()};
        PooledHashMap<std::string_view, WebSocketHandlers> wsRoutes{
            BlockMemPool::global()};
        PooledVector<SegmentedUniquePtr<bh_net::TcpEndpoint>> tcpEndpoints{BlockMemPool::global()};
        PooledVector<SegmentedUniquePtr<bh_net::UdpEndpoint>> udpEndpoints{BlockMemPool::global()};
        PooledVector<std::function<void()>> shutdownCallbacks{BlockMemPool::global()};
        std::atomic<bool> started{false};
        std::atomic<bool> stopped{false};
        std::promise<void> stopSignal;
        std::shared_future<void> stopFuture;
        std::thread controller;
        std::atomic<std::uint16_t> port{0};

        struct HttpListenerRecord
        {
            std::uint16_t port = 0;
            bool isDefault = false;
            std::atomic<bool> active{true};
            PooledVector<trantor::TcpServer *> servers{BlockMemPool::global()};
            PooledVector<trantor::EventLoop *> loops{BlockMemPool::global()};
        };
        Server *owner = nullptr;
        std::atomic<std::size_t> timerCursor{0};
        PooledString allowedOriginHeader{BlockMemPool::global()};
        PooledString altSvcHeader{BlockMemPool::global()};
        SmartLock listenerMutex;
        PooledVector<SegmentedUniquePtr<HttpListenerRecord>> listeners{BlockMemPool::global()};

        std::function<void(Request &&, HttpStreamPtr)> makeDispatch()
        {
            return [this](Request &&req, HttpStreamPtr stream)
            {
                if (stopped)
                {
                    stream->sendResponse(Response::text(Status::ServiceUnavailable, "Stopping"));
                    return;
                }
                dispatchRequest(owner->router_, poolFor(ThreadRole::HttpWorker),
                                middlewarePool.get(), &middlewareStopping,
                                owner->config_.allowedOrigin, std::move(req), std::move(stream));
            };
        }

        std::uint16_t startHttpListener(const HttpListenerConfig &spec, bool isDefault)
        {
            if (spec.tlsCertPath.empty() != spec.tlsKeyPath.empty())
                throw std::invalid_argument("TLS requires both certificate and key");
            if (spec.enableHttp2 && spec.tlsCertPath.empty())
                throw std::invalid_argument("HTTP/2 requires TLS");
#ifndef BH_HTTP_ENABLE_H2
            if (spec.enableHttp2)
                throw std::invalid_argument("Rebuild with BH_HTTP_ENABLE_H2=ON");
#endif
            const auto readBufferBytes =
                resolveInitialReadBufferBytes(spec.initialReadBufferBytes,
                                              owner->config_.initialReadBufferBytes);
            const bool isIpv6 = spec.host.find(':') != std::string::npos;
            trantor::InetAddress addr(spec.host, spec.port, isIpv6);
            if (addr.isUnspecified())
                throw std::invalid_argument("Invalid TCP bind address");
            auto ioLoops = ioLoopPool->getLoops();
            auto dispatch = makeDispatch();
            const auto &config = owner->config_;

            auto onConnection = [this, dispatch, &config](const trantor::TcpConnectionPtr &conn)
            {
                if (conn->connected())
                {
                    if (config.tcpWriteBackpressure.enabled &&
                        !conn->setWriteBackpressure(config.tcpWriteBackpressure))
                        return conn->forceClose();
                    auto ctx = make_segmented_shared<ConnectionContext>(
                        conn, config, allowedOriginHeader, altSvcHeader);
                    conn->setContext(ctx);
#ifdef BH_HTTP_ENABLE_H2
                    if (conn->applicationProtocol() == "h2")
                    {
                        ctx->h2 = Http2Session::create(conn, config, dispatch, *blockingPool);
                        if (!ctx->h2)
                            return conn->forceClose();
                        ctx->h2->flush();
                    }
#endif
                }
                else
                {
                    if (auto ctx = conn->getContext<ConnectionContext>())
                    {
                        ctx->closing = true;
#ifdef BH_HTTP_ENABLE_H2
                        if (ctx->h2)
                            ctx->h2->disconnect();
#endif
                        ctx->pending.cancel_all();
                        // 在连接 I/O 线程归还解析器的线程本地池对象，避免上下文引用
                        // 在其他线程释放时产生跨线程回收。
                        ctx->parser.reset();
                        if (ctx->ws)
                            ctx->webSocket().onDisconnected();
                        if (ctx->borrowDepth)
                            ctx->clearWhenUnborrowed = true;
                        else
                        {
                            ctx->conn.reset();
                            conn->clearContext();
                        }
                    }
                }
            };
            auto onWriteComplete = [](const trantor::TcpConnectionPtr &conn)
            {
                if (auto *ctx = conn->getContextRaw<ConnectionContext>())
                {
                    ContextBorrow borrow{conn, ctx};
#ifdef BH_HTTP_ENABLE_H2
                    if (ctx->h2)
                        return ctx->h2->flush();
#endif
                    ctx->flushReady(conn);
                }
            };
            auto processReceived = [this, &config](const auto &self,
                                      const InlineConnection &conn,
                                      trantor::MsgBuffer *buf,
                                      ConnectionContext *ctx) -> void
            {
                ContextBorrow borrow{conn.get(), ctx};
                if (ctx && ctx->deferredInput && buf != &*ctx->deferredInput)
                {
                    if (!ctx->httpResumePending && !ctx->deferredInput->readableBytes())
                        ctx->deferredInput.reset();
                    else
                    {
                        const auto retained = ctx->deferredInput->readableBytes();
                        const auto incoming = buf->readableBytes();
                        if (retained > config.maxDeferredHttpInputBytes ||
                            incoming > config.maxDeferredHttpInputBytes - retained)
                        {
                            buf->retrieveAll();
                            conn->forceClose();
                            return;
                        }
                        ctx->deferredInput->append(*buf);
                        buf->retrieveAll();
                        if (ctx->httpResumePending) return;
                        buf = &*ctx->deferredInput;
                    }
                }
#ifdef BH_HTTP_ENABLE_H2
                if (ctx && ctx->h2)
                {
                    if (stopped)
                        ctx->h2->drain();
                    return ctx->h2->receive(*buf);
                }
#endif
                if (!ctx || ctx->closing || stopped)
                {
                    buf->retrieveAll();
                    return;
                }
                if (ctx->ws)
                {
                    if (!ctx->webSocket().onOwnedData(*buf, ctx->ws) && !ctx->webSocket().invalidText())
                        conn->forceClose();
                    return;
                }
                // A single request never installs a batch in thread-local
                // state. A nested receive must first flush its parent's bytes.
                if (HttpWriteBatch::active) HttpWriteBatch::active->flush();
                std::optional<HttpWriteBatch> batch;
                auto flushBatch = [&] { if (batch) batch->flush(); };
                HttpWriteBatch *httpBatch = nullptr;
                auto fail = [&](Status code)
                {
                    flushBatch();
                    buf->retrieveAll();
                    ctx->open(conn.own(), false)->sendResponse(Response::text(code, reasonPhrase(code)));
                };
                constexpr size_t maxRequestsPerTurn = 32;
                constexpr auto requestBudget = std::chrono::microseconds(1000);
                size_t requests = 0;
                std::chrono::steady_clock::time_point started{};
                while (!ctx->closing && buf->readableBytes() && !stopped)
                {
                    if (requests >= maxRequestsPerTurn ||
                        ((requests == 1 || (requests > 1 && requests % 8 == 0)) &&
                         std::chrono::steady_clock::now() - started >= requestBudget))
                    {
                        if (buf->readableBytes() > config.maxDeferredHttpInputBytes)
                        {
                            buf->retrieveAll();
                            conn->forceClose();
                            return;
                        }
                        if (!ctx->deferredInput || buf != &*ctx->deferredInput)
                            ctx->deferredInput = make_segmented_shared<trantor::MsgBuffer>(std::move(*buf));
                        ctx->httpResumePending = true;
                        conn->deferPeerClose(true);
                        // Stop accepting more plaintext while the existing
                        // pipeline is waiting for its next parsing slice.
                        conn->setReadPaused(true);
                        conn->getLoop()->queueInLoop([self, conn = conn.own(), ctx = ctx->shared_from_this()] {
                            ctx->httpResumePending = false;
                            if (conn->connected() && !ctx->closing && ctx->deferredInput)
                            {
                                ctx->resumingHttp = true;
                                self(self, conn, &*ctx->deferredInput, ctx.get());
                                ctx->resumingHttp = false;
                            }
                            if (!ctx->httpResumePending)
                                conn->setReadPaused(false);
                            conn->deferPeerClose(ctx->httpResumePending || !ctx->pendingEmpty());
                        });
                        return;
                    }
                    if (ctx->pending.size() >= config.maxPipelineDepth)
                    {
                        fail(Status::ServiceUnavailable);
                        return;
                    }
                    OwnedParsedRequest item;
                    if (!ctx->parser)
                    {
                        ctx->parser = make_segmented_shared<HttpParser>(config.maxBodyBytes);
                        ctx->parser->setForceHeaderMap(config.forceHeaderMap);
                    }
                    const auto status = ctx->parser->parseOneOwned(*buf, item);
                    if (status == ParseStatus::BadRequest)
                        return fail(Status::BadRequest);
                    if (status == ParseStatus::PayloadTooLarge)
                        return fail(Status::PayloadTooLarge);
                    if (status != ParseStatus::Complete)
                        return;
                    ++requests;
                    if (requests == 2 && config.batchHttpPipelineWrites)
                    {
                        batch.emplace(conn.get(), true);
                        // The first response has already been sent.
                        batch->wrote = true;
                        httpBatch = &*batch;
                    }
                    // Time the first handler too when more input is buffered.
                    // A single request with no trailing bytes needs no clock read.
                    if (requests == 1 && buf->readableBytes())
                        started = std::chrono::steady_clock::now();
                    Request &request = *item.request;
                    auto attachPeer = [&] {
                        if (!ctx->peerIpInitialized) {
                            ctx->peerIp = detail::peerIp(conn->peerAddr(), BlockMemPool::global());
                            ctx->peerIpInitialized = true;
                        }
                        request.setRemoteIp(ctx->peerIp.view());
                    };

                    if (item.isWebSocketUpgrade && request.method() == Method::Get)
                    {
                        flushBatch();
                        const auto wsIt = wsRoutes.find(request.path());
                        if (wsIt != wsRoutes.end())
                        {
                            std::array<char, 192> reply;
                            const auto handshake = WebSocketConnection::buildHandshakeResponse(request, reply);
                            if (handshake.empty() || !ctx->pendingEmpty() || conn->outputPending())
                                return fail(Status::BadRequest);
                            conn->send(handshake.data(), handshake.size());
                            auto wsConn = make_segmented_shared<WebSocketConnection>(
                                nextWsChannelId.fetch_add(1, std::memory_order_relaxed),
                                conn.own(), wsIt->second, config.maxWsMessageBytes,
                                config.maxQueuedResponseBytes);
                            ctx->ws = wsConn;
                            if (config.batchWebSocketTlsReads && conn->isSSLConnection())
                            {
                                conn->setTlsReadScope([](void *context,
                                                         trantor::TcpConnection::TlsReadFn read,
                                                         void *readContext) {
                                    WebSocketConnection::withWriteBatchRaw(
                                        static_cast<trantor::TcpConnection *>(context), read, readContext);
                                }, conn.get());
                            }
                            if (wsIt->second.onOpen)
                            {
                                attachPeer();
                                try { wsIt->second.onOpen(wsConn, request); }
                                catch (...) { conn->forceClose(); return; }
                            }
                            // Release idle HTTP parser/response state after upgrade.
                            ctx->parser.reset();
                            ctx->pending.clear();
                            ctx->responseHeader.reset();
                            if (buf->readableBytes() > 0 && !wsConn->onOwnedData(*buf, ctx->ws) && !wsConn->invalidText())
                                conn->forceClose();
                            return;
                        }
                    }
                    attachPeer();
                    const bool isHead = request.method() == Method::Head;
                    const auto origin = ctx->allowedOriginView().empty() ? std::string_view{}
                                                                         : request.header("origin");
                    // 同步 Inline 路由快速路径：队列为空且无待写时直接执行并回包，
                    // 不创建 Http1Stream；复杂响应或流水线背压时回退到通用流路径。
                    if (!isHead && request.method() != Method::Options &&
                        ctx->pendingEmpty() && !conn->outputPending())
                    {
                        const auto matched = owner->router_.matchRef(
                            request.method(), request.path(), request.params());
                        if (matched.found && !matched.asyncHandler &&
                            matched.dispatch == Dispatch::Inline)
                        {
                            Response res = executeRouteRef(matched, request);
                            // No queued stream here. Oversized replies still go through
                            // Http1Stream's normal budget rejection before any bytes are sent.
                            if (res.queuedBytes() <= config.maxQueuedResponseBytes &&
                                tryWriteSimpleHttpResponse(conn.get(), res, item.keepAlive,
                                                           ctx->allowedOriginView(), origin,
                                                           ctx->altSvcView(), httpBatch))
                            {
                                if (!item.keepAlive)
                                {
                                    ctx->closing = true;
                                    ctx->pending.cancel_all();
                                }
                                continue;
                            }
                            // The handler may have closed the connection.
                            // The simple send checks on the loop; the stream
                            // path must check before acquiring ownership.
                            if (!conn->connected()) return;
                            flushBatch();
                            auto stream = ctx->open(conn.own(), item.keepAlive, origin, false);
                            stream->sendResponse(std::move(res));
                            continue;
                        }
                        // Reuse the lookup and captured path parameters on the slow path too.
                        flushBatch();
                        auto stream = ctx->open(conn.own(), item.keepAlive, origin, false);
                        if (stopped)
                            stream->sendResponse(Response::text(Status::ServiceUnavailable, "Stopping"));
                        else
                            dispatchRequest(owner->router_, poolFor(ThreadRole::HttpWorker),
                                middlewarePool.get(), &middlewareStopping,
                                config.allowedOrigin, std::move(item.request), std::move(stream), &matched);
                        continue;
                    }
                    flushBatch();
                    auto stream = ctx->open(conn.own(), item.keepAlive, origin, isHead);
                    if (stopped)
                        stream->sendResponse(Response::text(Status::ServiceUnavailable, "Stopping"));
                    else
                        dispatchRequest(owner->router_, poolFor(ThreadRole::HttpWorker),
                            middlewarePool.get(), &middlewareStopping, config.allowedOrigin,
                            std::move(item.request), std::move(stream));
                }
            };
            auto configureTcpServer = [&](trantor::EventLoop *acceptLoop,
                                          const trantor::InetAddress &bindAddr,
                                          const std::string &name,
                                          bool attachIoPool)
            {
                auto srv = make_segmented_unique<trantor::TcpServer>(
                    acceptLoop, bindAddr, name, /*reUseAddr=*/true, /*reUsePort=*/true);
                srv->setInitialReadBufferBytes(readBufferBytes);
                srv->setTcpNoDelay(config.tcpNoDelay);
                srv->setTcpKeepAlive(config.tcpKeepAlive);
                if (attachIoPool)
                    srv->setIoLoops(ioLoops);
                if (config.idleTimeoutSeconds > 0)
                    srv->kickoffIdleConnections(config.idleTimeoutSeconds);
                if (!spec.tlsCertPath.empty() && !spec.tlsKeyPath.empty())
                {
                    auto policy = trantor::TLSPolicy::defaultServerPolicy(spec.tlsCertPath, spec.tlsKeyPath);
                    policy->setAdaptiveTls(config.tlsBackend != bh_net::TlsBackend::OpenSSL)
                        .setEnableKtls(config.tlsEnableKtls && config.tlsBackend != bh_net::TlsBackend::PicoTLS)
                        .setBufferIdleSeconds(config.tlsBufferIdleSeconds)
                        .setEnableSessionTickets(config.tlsEnableSessionTickets)
                        .setTls13CipherSuites(config.tls13CipherSuites)
                        .setAlpnProtocols(spec.enableHttp2 ? std::vector<std::string>{"h2", "http/1.1"}
                                                           : std::vector<std::string>{"http/1.1"});
                    srv->enableSSL(std::move(policy));
                    // TLS 同样走 borrowed 回调，避免每条明文消息的 shared_ptr<TcpConnection> 复制。
                    srv->setBorrowedReceiveCallback(
                        [processReceived](trantor::TcpConnection &conn, trantor::MsgBuffer *buf) {
                            const InlineConnection borrowed(conn);
                            auto *ctx = conn.getContextRaw<ConnectionContext>();
                            if (buf->readableBytes() < detail::BodyReuse::minBodyBytes)
                                return processReceived(processReceived, borrowed, buf, ctx);
                            detail::BodyReuse reuse(*buf);
                            processReceived(processReceived, borrowed, buf, ctx);
                        });
                }
                else
                {
                    // The receiver is stored for the lifetime of this server.
                    srv->setBorrowedReceiveCallback(
                        [processReceived](trantor::TcpConnection &conn, trantor::MsgBuffer *buf) {
                            const InlineConnection borrowed(conn);
                            processReceived(processReceived, borrowed, buf,
                                            conn.getContextRaw<ConnectionContext>());
                        });
                }
                srv->setConnectionCallback(onConnection);
                srv->setWriteCompleteCallback(onWriteComplete);
                return srv;
            };

            std::uint16_t actualPort = spec.port;
            PooledVector<trantor::TcpServer *> createdServers{BlockMemPool::global()};
            PooledVector<trantor::EventLoop *> createdLoops{BlockMemPool::global()};
            PooledVector<SegmentedUniquePtr<trantor::TcpServer>> owned{BlockMemPool::threadLocal()};
#ifdef SO_REUSEPORT
            const bool usePerIoAcceptor = config.perIoThreadAcceptor && ioLoops.size() > 1;
#else
            const bool usePerIoAcceptor = false;
#endif
            const auto count = usePerIoAcceptor ? ioLoops.size() : std::size_t{1};
            owned.reserve(count);
            createdServers.reserve(count);
            createdLoops.reserve(count);
            try {
                for (std::size_t i = 0; i < count; ++i) {
                    auto *loop = usePerIoAcceptor ? ioLoops[i] : mainLoop;
                    trantor::InetAddress bindAddr(spec.host, actualPort, isIpv6);
                    auto srv = onLoop(loop, [&] {
                        auto result = configureTcpServer(loop, bindAddr,
                            (isDefault ? "bh-http-" : "bh-http-extra-") + std::to_string(i),
                            !usePerIoAcceptor);
#if defined(__linux__) && defined(SO_ATTACH_REUSEPORT_CBPF)
                        if (usePerIoAcceptor && config.reusePortCpuAffinity && i + 1 == count)
                        {
                            // A reuseport filter on a bound but not yet listening
                            // socket prevents it joining the existing group.
                            // Earlier starts complete synchronously via onLoop.
                            result->setAfterListenSockOptCallback([this, count](int fd) {
                                attachReusePortCpuCbpf(fd, count);
                            });
                        }
#endif
                        result->start();
                        return result;
                    });
                    actualPort = onLoop(loop, [&] { return srv->address().toPort(); });
                    createdServers.push_back(srv.get());
                    createdLoops.push_back(loop);
                    owned.push_back(std::move(srv));
                }
            } catch (...) {
                // A partially opened listener must be removed on its owning loop.
                for (std::size_t i = 0; i < owned.size(); ++i) {
                    onLoop(createdLoops[i], [&] { owned[i]->stop(); owned[i].reset(); });
                }
                throw;
            }
            for (auto &srv : owned) httpServers.push_back(std::move(srv));
            for (auto *loop : createdLoops) httpServerLoops.push_back(loop);
            {
                auto record = make_segmented_unique<HttpListenerRecord>();
                record->port = actualPort;
                record->isDefault = isDefault;
                record->servers = std::move(createdServers);
                record->loops = std::move(createdLoops);
                SmartLock::Guard lock(listenerMutex);
                listeners.push_back(std::move(record));
            }
            if (isDefault && !stopped)
                port.store(actualPort);
            return actualPort;
        }

        Impl() : stopFuture(stopSignal.get_future().share())
        {
            mainLoopThread.run();
            mainLoop = mainLoopThread.getLoop();
        }
    };

    Server::Server(ServerConfig config)
        : config_(std::move(config)), impl_(make_segmented_unique<Impl>())
    {
        impl_->owner = this;
#ifdef BH_HTTP_ENABLE_H3
        if (config_.enableHttp3)
            impl_->quicResources = make_segmented_shared<detail::QuicResources>(config_);
#endif
    }

    QuicStats Server::quicStats() const noexcept
    {
#ifdef BH_HTTP_ENABLE_H3
        if (impl_->quicResources)
            return impl_->quicResources->snapshot();
#endif
        return {};
    }

    IoCoroutineTimerStats Server::ioCoroutineTimerStats() const noexcept
    {
        IoCoroutineTimerStats total;
        auto merge = [&](const IoCoroutineTimerStats &s)
        {
            total.wakeups += s.wakeups;
            total.resumed += s.resumed;
            total.maxBatch = std::max(total.maxBatch, s.maxBatch);
            total.maxOverdueNs = std::max(total.maxOverdueNs, s.maxOverdueNs);
            total.maxHeapDepth = std::max(total.maxHeapDepth, s.maxHeapDepth);
        };
        if (impl_->mainCoroutineLoop)
            merge(impl_->mainCoroutineLoop->snapshot());
        for (const auto &state : impl_->ioCoroutineLoops)
        {
            if (state)
                merge(state->snapshot());
        }
        return total;
    }

    Server::~Server()
    {
        stop();
        if (impl_->controller.joinable())
            impl_->controller.join();
    }

    void Server::ws(std::string path, WebSocketHandlers handlers, Dispatch dispatch)
    {
        if (dispatch == Dispatch::Worker)
        {
            impl_->wrapStreamCallbacks(ThreadRole::WebSocketWorker, handlers);
            if (handlers.onOpen)
            {
                handlers.onOpen = [p = impl_.get(), fn = std::move(handlers.onOpen)](
                                      const auto &ch, const Request &request)
                {
                    Request owned = request;
                    owned.mutableBody(); // detach parser-owned bytes before returning to I/O
                    if (!p->poolFor(ThreadRole::WebSocketWorker).dispatchTo(ch->id(), bh_net::makeTask([fn, ch, req = std::move(owned)]
                                                                                                       { try { fn(ch, req); } catch (...) { ch->close(); } })))
                        ch->close();
                };
            }
        }
        if (dispatch == Dispatch::Worker && handlers.onMessage)
        {
            auto origMsg = std::move(handlers.onMessage);
            auto *implPtr = impl_.get();
            handlers.onMessage = [implPtr, origMsg = std::move(origMsg)](
                                     const bh_net::ChannelPtr &ch, std::string_view payload, bool binary)
            {
                PooledString copy(payload, BlockMemPool::global());
                auto &targetPool = implPtr->poolFor(ThreadRole::WebSocketWorker);
                if (!targetPool.dispatchTo(
                        ch->id(),
                        bh_net::makeTask([origMsg, ch, data = std::move(copy), binary]()
                                         { try { origMsg(ch, data.view(), binary); } catch (...) { ch->close(); } })))
                {
                    // A dropped stream message would leave the peer out of sync.
                    ch->close();
                }
            };
        }
        if (auto existing = impl_->wsRoutes.find(path); existing != impl_->wsRoutes.end())
        {
            existing->second = std::move(handlers);
        }
        else
        {
            impl_->wsRouteKeys.push_back(PooledString(path, BlockMemPool::global()));
            impl_->wsRoutes.try_emplace(impl_->wsRouteKeys.back().view(), std::move(handlers));
        }
    }

    std::uint16_t Server::listenTcp(std::string host,
                                    std::uint16_t port,
                                    std::shared_ptr<bh_net::ICodec> codec,
                                    bh_net::TcpHandlers handlers,
                                    std::size_t ioThreads,
                                    Dispatch dispatch,
                                    std::size_t initialReadBufferBytes)
    {
        if (!ioThreads || ioThreads > std::numeric_limits<unsigned>::max())
            throw std::invalid_argument("Invalid TCP I/O thread count");
        if (impl_->stopped)
            throw std::logic_error("Server stopped");
        const auto readBufferBytes = resolveInitialReadBufferBytes(
            initialReadBufferBytes, config_.initialReadBufferBytes);
        prepareRuntime();
        if (dispatch == Dispatch::Worker)
        {
            impl_->wrapStreamCallbacks(ThreadRole::TcpWorker, handlers);
            if (handlers.onConnect)
            {
                handlers.onConnect = [p = impl_.get(), fn = std::move(handlers.onConnect)](const auto &ch)
                {
                    if (!p->poolFor(ThreadRole::TcpWorker).dispatchTo(ch->id(), bh_net::makeTask([fn, ch]
                                                                                                 { fn(ch); })))
                        ch->close();
                };
            }
        }
        if (dispatch == Dispatch::Worker && handlers.onPacket)
        {
            auto origPacket = std::move(handlers.onPacket);
            auto *implPtr = impl_.get();
            handlers.onPacket = [implPtr, origPacket = std::move(origPacket)](
                                    const bh_net::ChannelPtr &ch, std::string_view payload)
            {
                PooledString copy(payload, BlockMemPool::global());
                auto &targetPool = implPtr->poolFor(ThreadRole::TcpWorker);
                if (!targetPool.dispatchTo(
                        ch->id(),
                        bh_net::makeTask([origPacket, ch, data = std::move(copy)]()
                                         { origPacket(ch, data.view()); })))
                {
                    // A dropped stream message would leave the peer out of sync.
                    ch->close();
                }
            };
        }
        trantor::InetAddress addr(host, port, host.find(':') != std::string::npos);
        if (addr.isUnspecified())
            throw std::invalid_argument("Invalid TCP bind address");
        auto endpoint = make_segmented_unique<bh_net::TcpEndpoint>(
            impl_->mainLoop, addr, "bh-tcp", std::move(codec), std::move(handlers), ioThreads,
            readBufferBytes, config_.tcpWriteBackpressure);
        auto loops = endpoint->ioLoops();
        for (unsigned i = 0; i < loops.size(); ++i)
            impl_->bindIo(loops[i], ThreadRole::TcpIo, i, static_cast<unsigned>(loops.size()),
                          config_.pinThreadsToCpu);
        endpoint->start();
        {
            std::promise<void> listening;
            impl_->mainLoop->queueInLoop([&listening]
                                         { listening.set_value(); });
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
                                    Dispatch dispatch)
    {
        if (impl_->stopped)
            throw std::logic_error("Server stopped");
        prepareRuntime();
        if (dispatch == Dispatch::Worker)
        {
            auto *pool = &impl_->poolFor(ThreadRole::UdpWorker);
            if (handlers.onDatagram)
            {
                handlers.onDatagram = [pool, fn = std::move(handlers.onDatagram)](
                                          bh_net::UdpEndpoint &ep, const bh_net::UdpPeer &peer, std::string_view payload)
                {
                    (void)pool->dispatchTo(peer.shardKey(ep.boundPort()), bh_net::makeTask(
                                                                              [fn, &ep, peer, data = PooledString(payload, BlockMemPool::global())]
                                                                              {
                                                                                  fn(ep, peer, data.view());
                                                                              }));
                };
            }
#ifdef BH_HTTP_ENABLE_JSON
            if (handlers.onJson)
            {
                handlers.onJson = [pool, fn = std::move(handlers.onJson)](
                                      bh_net::UdpEndpoint &ep, const bh_net::UdpPeer &peer, bh_net::json::Document doc)
                {
                    (void)pool->dispatchTo(peer.shardKey(ep.boundPort()), bh_net::makeTask(
                                                                              [fn, &ep, peer, doc = std::move(doc)]() mutable
                                                                              {
                                                                                  fn(ep, peer, std::move(doc));
                                                                              }));
                };
            }
#endif
        }
        auto endpoint = make_segmented_unique<bh_net::UdpEndpoint>(
            impl_->mainLoop, std::move(host), port, std::move(handlers), maxDatagramBytes);
        endpoint->start();
        {
            std::promise<void> listening;
            impl_->mainLoop->queueInLoop([&listening]
                                         { listening.set_value(); });
            listening.get_future().wait();
        }
        const auto bound = endpoint->boundPort();
        impl_->udpEndpoints.push_back(std::move(endpoint));
        return bound;
    }

    void Server::scheduleAfter(double delaySeconds, std::function<void()> task)
    {
        prepareRuntime();
        auto *pool = impl_->ioLoopPool.get();
        if (!pool || !pool->size())
        {
            impl_->mainLoop->runAfter(delaySeconds, std::move(task));
            return;
        }
        // Shard one-shot timers across I/O loops instead of piling every delay
        // route onto the single mainLoop timer queue.
        for (std::size_t i = 0; i < pool->size(); ++i)
        {
            auto *loop = pool->getLoop(i);
            if (loop->isInLoopThread())
            {
                loop->runAfter(delaySeconds, std::move(task));
                return;
            }
        }
        const auto idx = impl_->timerCursor.fetch_add(1, std::memory_order_relaxed) % pool->size();
        pool->getLoop(idx)->runAfter(delaySeconds, std::move(task));
    }

    void Server::scheduleEvery(double intervalSeconds, std::function<void()> task)
    {
        prepareRuntime();
        auto *pool = impl_->ioLoopPool.get();
        if (!pool || !pool->size())
        {
            impl_->mainLoop->runEvery(intervalSeconds, std::move(task));
            return;
        }
        const auto idx = impl_->timerCursor.fetch_add(1, std::memory_order_relaxed) % pool->size();
        pool->getLoop(idx)->runEvery(intervalSeconds, std::move(task));
    }

    std::uint16_t Server::listen(const HttpListenerConfig &listener)
    {
        if (impl_->stopped)
            throw std::logic_error("Server stopped");
        prepareRuntime();
        return impl_->startHttpListener(listener, false);
    }

    bool Server::stopListener(std::uint16_t port)
    {
        PooledVector<std::pair<trantor::TcpServer *, trantor::EventLoop *>> targets{BlockMemPool::threadLocal()};
        bool wasDefault = false;
        {
            SmartLock::Guard lock(impl_->listenerMutex);
            for (auto &record : impl_->listeners)
            {
                if (record->port != port || !record->active.exchange(false))
                    continue;
                wasDefault = record->isDefault;
                for (std::size_t i = 0; i < record->servers.size(); ++i)
                {
                    targets.emplace_back(record->servers[i], record->loops[i]);
                }
                break;
            }
        }
        if (targets.empty())
            return false;
        for (auto &[srv, loop] : targets)
        {
            onLoop(loop, [srv]
                   { (void)srv->stopAccepting(); });
        }
        if (wasDefault && !impl_->stopped)
            impl_->port.store(0);
        return true;
    }

    void Server::onShutdown(std::function<void()> callback)
    {
        impl_->shutdownCallbacks.push_back(std::move(callback));
    }

    void Server::prepareRuntime()
    {
        if (impl_->runtimeReady)
            return;
        if (impl_->stopped)
            throw std::logic_error("Server stopped");
        if (!bh_net::isValidNiceValue(config_.workerNice) ||
            !bh_net::isValidNiceValue(config_.ioNice))
        {
            throw std::invalid_argument("Thread nice values must be in [-20, 19]");
        }
        bh_net::CoroutinePool::configureHugePages(config_.hugePages);
        if (!impl_->mainCoroutineLoop)
        {
            impl_->mainCoroutineLoop = make_segmented_unique<IoCoroutineLoop>(
                impl_->mainLoop, config_.maxInlineCoroutinesPerIoLoop);
            onLoop(impl_->mainLoop, [c = impl_->mainCoroutineLoop.get()]
                   { bh_net::detail::currentCoroutineContext = &c->context; });
        }
        // A narrow pool limits the number of active clusters for all protocols.
        // Truncating each role independently can strand an entire I/O domain.
        unsigned limit = 0;
        for (auto n : {config_.ioThreads, config_.workers, config_.blockingIoThreads,
                       config_.httpPool.threads, config_.wsPool.threads,
                       config_.tcpPool.threads, config_.udpPool.threads})
            if (n && (!limit || n < limit))
                limit = n;
        const auto &topo = bh_net::availableCpus();
        const auto plan = bh_net::buildTopologyThreadPlan(topo, config_.workerCoresPerIoThread, limit);
        const unsigned workers = config_.workers == 0 ? plan.workers : config_.workers;
        const unsigned ioThreads = config_.ioThreads == 0 ? plan.ioThreads : config_.ioThreads;
        const unsigned blockingIoThreads =
            config_.blockingIoThreads == 0 ? plan.blockingIoThreads : config_.blockingIoThreads;
        const std::size_t totalThreads = static_cast<std::size_t>(ioThreads) + workers + blockingIoThreads + config_.httpPool.threads + config_.wsPool.threads + config_.tcpPool.threads + config_.udpPool.threads;
        const std::size_t targetShards = BlockMemPool::recommendedShardCount(totalThreads);
        if (BlockMemPool::global().shardCount() < targetShards)
        {
            BlockMemPool::configureGlobalShards(targetShards);
        }
        const std::size_t targetObjectShards =
            segmented_pool_detail::recommendedShardCount(totalThreads);
        if (segmentedObjectPoolGlobalShardCount() < targetObjectShards)
        {
            configureSegmentedObjectPoolGlobalShards(targetObjectShards);
        }

        const bool pinned = config_.pinThreadsToCpu;
        if (pinned)
            bh_net::requireHardAffinity();
        impl_->affinity = config_.threadAffinitySelector;
        if (pinned && !impl_->affinity)
        {
            impl_->affinity = [plan = make_segmented_shared<const TopologyThreadPlan>(plan)](const ThreadAffinityInfo &info, std::span<const CPUCoreInfo>)
            {
                return plan->target(info.role, info.roleIndex);
            };
        }
        auto makePool = [&](ThreadRole role, unsigned count, std::size_t capacity)
        {
            return make_segmented_unique<bh_net::CoroutinePool>(count, std::max<std::size_t>(1, capacity),
                                                           pinned, 0, impl_->affinity, role, config_.dispatchLocality, config_.workerDispatchSelector,
                                                           0, config_.workerIdleSpinCount, config_.workerNice, config_.workerSchedPolicy,
                                                           config_.workerStartHook);
        };
        impl_->pool = makePool(ThreadRole::Worker, workers, config_.coroutinesPerWorker);
        auto dedicated = [&](ThreadRole role, const RolePoolConfig &cfg)
        {
            return cfg.threads ? makePool(role, cfg.threads, cfg.coroutinesPerThread) : nullptr;
        };
        impl_->httpPool = dedicated(ThreadRole::HttpWorker, config_.httpPool);
        impl_->wsPool = dedicated(ThreadRole::WebSocketWorker, config_.wsPool);
        impl_->tcpPool = dedicated(ThreadRole::TcpWorker, config_.tcpPool);
        impl_->udpPool = dedicated(ThreadRole::UdpWorker, config_.udpPool);

        impl_->activeClusters.clear();
        const auto general = impl_->pool->workerTopologies();
        for (const auto &worker : general)
        {
            auto &ids = impl_->activeClusters;
            if (std::find(ids.begin(), ids.end(), worker.clusterId) == ids.end())
                ids.push_back(worker.clusterId);
        }
        for (auto *pool : {impl_->httpPool.get(), impl_->wsPool.get(),
                           impl_->tcpPool.get(), impl_->udpPool.get()})
        {
            if (!pool)
                continue;
            for (auto id : impl_->activeClusters)
                if (!pool->covers(id))
                    throw std::invalid_argument("Protocol pool missing a local worker");
            for (const auto &w : pool->workerTopologies())
                if (!impl_->pool->covers(w.clusterId))
                    throw std::invalid_argument("Protocol worker outside active clusters");
        }

        // Validate even custom selectors. A blocking helper must always share
        // a physical core with a real, successfully registered Worker.
        PooledVector<unsigned> covered{BlockMemPool::threadLocal()};
        auto blockingAffinity = [&](const ThreadAffinityInfo &info, std::span<const CPUCoreInfo> cpus)
        {
            const int target = impl_->affinity ? impl_->affinity(info, cpus) : -1;
            if (!pinned)
                return target;
            const auto &b = bh_net::allowedCpu(target);
            if (std::none_of(general.begin(), general.end(), [&](const auto &w)
                             { return w.clusterId == b.clusterId &&
                                      bh_net::allowedCpu(w.cpuId).physicalCoreId == b.physicalCoreId; }))
                throw std::invalid_argument("BlockingIo needs a Worker on the same physical core");
            covered.push_back(b.clusterId);
            return target;
        };
        impl_->blockingPool = make_segmented_unique<bh_net::BlockingPool>(
            blockingIoThreads, pinned, blockingAffinity, 0,
            config_.maxBlockingQueuedJobs, config_.maxBlockingQueuedBytes);
        if (router_.needsAsyncMiddlewareBridge())
            impl_->middlewarePool = make_segmented_unique<bh_net::BlockingPool>(
                blockingIoThreads, pinned, blockingAffinity, 0,
                config_.maxBlockingQueuedJobs, config_.maxBlockingQueuedBytes);
        if (pinned)
        {
            for (auto id : impl_->activeClusters)
                if (std::find(covered.begin(), covered.end(), id) == covered.end())
                    throw std::invalid_argument("Missing local BlockingIo thread");
        }
        impl_->bindIo(impl_->mainLoop, ThreadRole::MainAccept, 0, 1, pinned);
        // 在 EventLoop 构造之前完成绑核与内存池线程注册，避免 NUMA 跨节点初始分配。
        PooledVector<unsigned> ioClusters{BlockMemPool::threadLocal()};
        ioClusters.resize(ioThreads, 0u);
        impl_->ioCpus.clear();
        impl_->ioCpus.resize(ioThreads, -1);
        impl_->ioLoopPool = make_segmented_shared<trantor::EventLoopThreadPool>(
            ioThreads, "bh-io",
            [this, ioThreads, pinned, &ioClusters](size_t index) {
                const auto bound = impl_->bindCurrentIoThread(
                    ThreadRole::HttpIo, static_cast<unsigned>(index), ioThreads, pinned);
                ioClusters[index] = bound.cluster;
                impl_->ioCpus[index] = bound.cpu;
            });
        impl_->ioLoopPool->start();
        auto loops = impl_->ioLoopPool->getLoops();
        impl_->ioCoroutineLoops.clear();
        impl_->ioCoroutineLoops.reserve(loops.size());
        for (auto *loop : loops)
        {
            auto state = make_segmented_unique<IoCoroutineLoop>(
                loop, config_.maxInlineCoroutinesPerIoLoop);
            auto *ptr = state.get();
#ifdef BH_TRANTOR_ADAPTIVE_READY
            onLoop(loop, [ptr, adaptive = config_.adaptiveIoBudgets,
                          ready = config_.adaptiveReadyBatch, loop]
#else
            onLoop(loop, [ptr, adaptive = config_.adaptiveIoBudgets, loop]
#endif
                   {
                       bh_net::detail::currentCoroutineContext = &ptr->context;
                       if (adaptive) loop->setAdaptiveIoBudgets(true);
#ifdef BH_TRANTOR_ADAPTIVE_READY
                       if (ready) loop->setAdaptiveReadyBatch(true);
#endif
                   });
            impl_->ioCoroutineLoops.push_back(std::move(state));
        }
        PooledVector<unsigned> missing{BlockMemPool::threadLocal()};
        for (auto id : impl_->activeClusters) missing.push_back(id);
        for (unsigned i = 0; i < loops.size(); ++i)
        {
            const auto cluster = ioClusters[i];
            for (auto it = std::find(missing.begin(), missing.end(), cluster); it != missing.end();
                 it = std::find(missing.begin(), missing.end(), cluster))
                missing.erase(it);
        }
        if (!missing.empty())
            throw std::invalid_argument("Missing local HTTP I/O thread");
        impl_->allowedOriginHeader = config_.allowedOrigin;
        impl_->altSvcHeader = detail::altSvc(config_);
        impl_->controller = std::thread([this]
                                        {
        impl_->stopped.wait(false);
        drain(); });
        impl_->runtimeReady = true;
    }

    void Server::start()
    {
        bh_http::simd::init();
#ifdef BH_HTTP_ENABLE_JSON
        (void)bh_yyjson_simd_backend();
#endif
        if (config_.tlsCertPath.empty() != config_.tlsKeyPath.empty())
            throw std::invalid_argument("TLS requires both certificate and key");
        if (config_.enableHttp2 && config_.tlsCertPath.empty())
            throw std::invalid_argument("HTTP/2 requires TLS");
#ifndef BH_HTTP_ENABLE_H2
        if (config_.enableHttp2)
            throw std::invalid_argument("Rebuild with BH_HTTP_ENABLE_H2=ON");
#endif
#ifndef BH_HTTP_ENABLE_H3
        if (config_.enableHttp3)
            throw std::invalid_argument("Rebuild with BH_HTTP_ENABLE_H3=ON");
#endif
        if (config_.enableHttp3 && (config_.tlsCertPath.empty() || !config_.port || !config_.maxQuicConnections ||
                                    !config_.maxPendingQuicHandshakes || !config_.quicHandshakeTimeoutMs ||
                                    !config_.maxQuicMemoryBytes || !config_.maxQuicStreamsPerConnection ||
                                    config_.maxQuicStreamsPerConnection > (uint64_t{1} << 60)))
            throw std::invalid_argument("HTTP/3 requires TLS, a fixed port and valid QUIC resource limits");
        if (!config_.maxPipelineDepth || !config_.maxQueuedResponseBytes ||
            !config_.maxDeferredHttpInputBytes)
            throw std::invalid_argument("HTTP queue limits must be positive");
        const auto &bp = config_.tcpWriteBackpressure;
        if (bp.enabled && (bp.lowWaterBytes >= bp.highWaterBytes ||
            bp.highWaterBytes > bp.maxConnectionBytes || !bp.maxLoopBytes ||
            !bp.maxGlobalBytes || !std::isfinite(bp.slowTimeoutSeconds) ||
            bp.slowTimeoutSeconds <= 0))
            throw std::invalid_argument("Invalid TCP write backpressure limits");
#ifndef __APPLE__
        if (config_.fileReadNoCache)
            throw std::invalid_argument("fileReadNoCache requires macOS F_NOCACHE");
#endif
        if (impl_->stopped || impl_->started.exchange(true))
            return;
        try {
        prepareRuntime();
#ifdef BH_HTTP_ENABLE_H3
        if (config_.enableHttp3)
        {
            auto dispatch = impl_->makeDispatch();
            onLoop(impl_->mainLoop, [&]
                   { impl_->h3 = Http3Server::start(impl_->mainLoop, config_, dispatch, impl_->quicResources, *impl_->blockingPool); });
        }
#endif
        HttpListenerConfig defaultListener;
        defaultListener.host = config_.host;
        defaultListener.port = config_.port;
        defaultListener.tlsCertPath = config_.tlsCertPath;
        defaultListener.tlsKeyPath = config_.tlsKeyPath;
        defaultListener.enableHttp2 = config_.enableHttp2;
        const auto port = impl_->startHttpListener(defaultListener, true);
        if (!impl_->stopped && port != 0)
            impl_->port.store(port);
        } catch (...) {
#ifdef BH_HTTP_ENABLE_H3
            if (impl_->h3) onLoop(impl_->mainLoop, [this] { impl_->h3.reset(); });
#endif
            impl_->started.store(false);
            throw;
        }
    }

    int Server::run()
    {
        start();
        signalReceived = false;
        const auto previousInt = std::signal(SIGINT, handleSignal);
        const auto previousTerm = std::signal(SIGTERM, handleSignal);
        while (impl_->stopFuture.wait_for(std::chrono::milliseconds(50)) != std::future_status::ready)
        {
            if (signalReceived.load())
                stop();
        }
        std::signal(SIGINT, previousInt);
        std::signal(SIGTERM, previousTerm);
        return 0;
    }

    void Server::stop()
    {
        if (!impl_->stopped.exchange(true))
        {
            if (!impl_->controller.joinable())
                return drain();
            impl_->stopped.notify_all();
        }
        // Callbacks must return before the controller can join their loops.
        if (trantor::EventLoop::getEventLoopOfCurrentThread() ||
            (impl_->httpPool && impl_->httpPool->onWorkerThread()) ||
            (impl_->wsPool && impl_->wsPool->onWorkerThread()) ||
            (impl_->tcpPool && impl_->tcpPool->onWorkerThread()) ||
            (impl_->udpPool && impl_->udpPool->onWorkerThread()) ||
            (impl_->pool && impl_->pool->onWorkerThread()) ||
            (impl_->blockingPool && impl_->blockingPool->onWorkerThread()) ||
            (impl_->middlewarePool && impl_->middlewarePool->onWorkerThread()) ||
            std::this_thread::get_id() == impl_->controller.get_id())
            return;
        impl_->stopFuture.wait();
    }

    void Server::drain()
    {
        auto barrier = [&]
        {
            if (auto *pool = impl_->ioLoopPool.get())
                for (std::size_t i = 0; i < pool->size(); ++i)
                    onLoop(pool->getLoop(i), [] {});
        };
        // Stop ingress before draining callbacks. Keep UDP descriptors valid for replies.
        for (auto &tcp : impl_->tcpEndpoints)
        {
            auto ioLoops = tcp->ioLoops();
            tcp->stop();
            // forceClose runs on the connection loop, then the accept loop
            // removes the connection and posts connectDestroyed back to I/O.
            for (auto *loop : ioLoops)
                onLoop(loop, [] {});
            onLoop(impl_->mainLoop, [] {});
            for (auto *loop : ioLoops)
                onLoop(loop, [] {});
        }
        for (auto &udp : impl_->udpEndpoints)
            udp->stopReading();
        if (!impl_->httpServers.empty())
        {
            PooledVector<trantor::TcpConnectionPtr> connections{BlockMemPool::threadLocal()};
            onLoop(impl_->mainLoop, [this]
                   {
#ifdef BH_HTTP_ENABLE_H3
            if (impl_->h3) impl_->h3->drain();
#endif
            impl_->port = 0; });
            for (std::size_t i = 0; i < impl_->httpServers.size(); ++i)
            {
                auto *srv = impl_->httpServers[i].get();
                auto *srvLoop = impl_->httpServerLoops[i];
                auto part = onLoop(srvLoop, [srv]
                                   { return srv->stopAccepting(); });
                for (auto &conn : part) connections.push_back(std::move(conn));
            }
            for (const auto &conn : connections)
            {
                conn->getLoop()->queueInLoop([conn]
                                             {
                auto ctx = conn->getContext<ConnectionContext>();
                if (ctx && ctx->ws) conn->forceClose(); });
            }
            barrier(); // finish dispatch before shutting the worker queues
            // Accepted streams may still need workers and BlockingIo for file windows.
            barrier();
            const auto deadline = std::chrono::steady_clock::now() +
                                  std::chrono::milliseconds(config_.drainTimeoutMs);
            do
            {
                std::atomic<bool> busy{false};
                for (const auto &conn : connections)
                {
                    conn->getLoop()->queueInLoop([conn, &busy]
                                                 {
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
                    else conn->shutdown(); });
                }
                barrier();
#ifdef BH_HTTP_ENABLE_H3
                if (impl_->h3 && onLoop(impl_->mainLoop, [this]
                                        { return impl_->h3->busy(); }))
                    busy = true;
#endif
                if (!busy)
                    break;
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            } while (std::chrono::steady_clock::now() < deadline);
#ifdef BH_HTTP_ENABLE_H3
            if (impl_->h3)
                onLoop(impl_->mainLoop, [this]
                       { impl_->h3.reset(); });
#endif
            impl_->stopAllPools();
            barrier();
            impl_->cleanupCoroutineLoops();
            for (auto &srv : impl_->httpServers)
            {
                srv->stop();
            }
            barrier();
            onLoop(impl_->mainLoop, [] {}); // process connectionClosed
            barrier();                      // process connectDestroyed before releasing I/O loops
            impl_->httpServers.clear();
            impl_->httpServerLoops.clear();
        }
        else
        {
            impl_->stopAllPools();
            impl_->cleanupCoroutineLoops();
        }
        impl_->tcpEndpoints.clear();
        for (auto &udp : impl_->udpEndpoints)
            udp->stop();
        impl_->ioLoopPool.reset();
        for (auto &cb : impl_->shutdownCallbacks)
        {
            try
            {
                if (cb)
                    cb();
            }
            catch (...)
            {
                std::cerr << "bh_http shutdown callback failed\n";
            }
        }
        impl_->stopSignal.set_value();
    }

    std::uint16_t Server::boundPort() const noexcept
    {
        return impl_->port.load();
    }

    bh_net::BlockingPool &Server::blockingPool()
    {
        prepareRuntime();
        return *impl_->blockingPool;
    }

} // namespace bh_http
