#include <BHCppHPToolKit/HPContainer/PooledDeque.hpp>
#include "ProtocolMemory.hpp"
#include "bh_http/HttpClient.hpp"
#include "SimdScan.hpp"
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>

#ifdef BH_HTTP_ENABLE_H2
#include <nghttp2/nghttp2.h>
#endif
#ifdef BH_HTTP_ENABLE_H3
#include "Http3Client.hpp"
#endif

#include <trantor/net/TcpClient.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/utils/MsgBuffer.h>

#include <atomic>
#include <charconv>
#include <deque>
#include <mutex>
#include <string>
#include <unordered_map>

namespace bh_http {

namespace {

struct ParsedUrl {
    bool https = false;
    std::string host;
    std::uint16_t port = 80;
    std::string target = "/";
};

bool parseUrl(std::string_view url, ParsedUrl& out) {
    if (url.starts_with("http://")) {
        out.https = false;
        out.port = 80;
        url.remove_prefix(7);
    } else if (url.starts_with("https://")) {
        out.https = true;
        out.port = 443;
        url.remove_prefix(8);
    } else {
        return false;
    }

    const std::size_t slash = url.find('/');
    const std::string_view authority = (slash == std::string_view::npos) ? url : url.substr(0, slash);
    out.target = (slash == std::string_view::npos) ? "/" : std::string(url.substr(slash));
    if (authority.empty()) return false;

    const std::size_t colon = authority.rfind(':');
    if (colon != std::string_view::npos && authority.find(']') == std::string_view::npos) {
        out.host = std::string(authority.substr(0, colon));
        const auto portStr = authority.substr(colon + 1);
        std::uint16_t port = 0;
        const auto res = std::from_chars(portStr.data(), portStr.data() + portStr.size(), port);
        if (res.ec != std::errc{} || res.ptr != portStr.data() + portStr.size() || port == 0) {
            return false;
        }
        out.port = port;
    } else {
        out.host = std::string(authority);
    }
    return !out.host.empty();
}

std::string_view methodName(Method m) noexcept {
    switch (m) {
        case Method::Get: return "GET";
        case Method::Post: return "POST";
        case Method::Put: return "PUT";
        case Method::Delete: return "DELETE";
        case Method::Patch: return "PATCH";
        case Method::Head: return "HEAD";
        case Method::Options: return "OPTIONS";
        default: return "GET";
    }
}

std::string_view trimSpaces(std::string_view s) noexcept {
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) s.remove_suffix(1);
    return s;
}

bool equalsIgnoreCase(std::string_view a, std::string_view b) noexcept {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        char ca = a[i];
        char cb = b[i];
        if (ca >= 'A' && ca <= 'Z') ca += ('a' - 'A');
        if (cb >= 'A' && cb <= 'Z') cb += ('a' - 'A');
        if (ca != cb) return false;
    }
    return true;
}

// Minimal incremental HTTP/1.1 response parser supporting Content-Length, Chunked, and EOF-delimited bodies.
struct ResponseParser {
    enum class State { StatusLine, Headers, Body, ChunkSize, ChunkData, ChunkCrlf, Done, Error };

    State state = State::StatusLine;
    Response response;
    std::size_t contentLength = 0;
    std::size_t chunkRemaining = 0;
    bool hasContentLength = false;
    bool chunked = false;
    bool keepAlive = true;
    bool headMethod = false;
    std::size_t maxBodyBytes = 8 * 1024 * 1024;
    PooledString bodyBuf{BlockMemPool::global()};

    void reset(bool isHead, std::size_t maxBytes) {
        state = State::StatusLine;
        response = Response{};
        contentLength = 0;
        chunkRemaining = 0;
        hasContentLength = false;
        chunked = false;
        keepAlive = true;
        headMethod = isHead;
        maxBodyBytes = maxBytes;
        bodyBuf.clear();
    }

    bool feed(trantor::MsgBuffer& buf) {
        for (;;) {
            if (state == State::StatusLine) {
                const char* crlf = simd::findCRLF(buf.peek(), buf.readableBytes());
                if (!crlf) return false;
                const std::size_t len = static_cast<std::size_t>(crlf - buf.peek());
                const std::string_view line(buf.peek(), len);
                const std::size_t sp1 = line.find(' ');
                if (sp1 == std::string_view::npos) {
                    state = State::Error;
                    return true;
                }
                const auto version = line.substr(0, sp1);
                keepAlive = (version == "HTTP/1.1");
                const auto rest = line.substr(sp1 + 1);
                const std::size_t sp2 = rest.find(' ');
                const auto codeStr = (sp2 == std::string_view::npos) ? rest : rest.substr(0, sp2);
                int code = 0;
                const auto res = std::from_chars(codeStr.data(), codeStr.data() + codeStr.size(), code);
                if (res.ec != std::errc{} || code < 100 || code > 599) {
                    state = State::Error;
                    return true;
                }
                response.setStatus(static_cast<Status>(code));
                buf.retrieve(len + 2);
                state = State::Headers;
                continue;
            }
            if (state == State::Headers) {
                const char* crlf = simd::findCRLF(buf.peek(), buf.readableBytes());
                if (!crlf) return false;
                const std::size_t len = static_cast<std::size_t>(crlf - buf.peek());
                if (len == 0) {
                    buf.retrieve(2);
                    const int statusInt = static_cast<int>(response.status());
                    if (headMethod || statusInt == 204 || statusInt == 304) {
                        state = State::Done;
                        return true;
                    }
                    if (chunked) {
                        state = State::ChunkSize;
                        continue;
                    }
                    if (hasContentLength) {
                        if (contentLength > maxBodyBytes) {
                            state = State::Error;
                            return true;
                        }
                        if (contentLength == 0) {
                            state = State::Done;
                            return true;
                        }
                        state = State::Body;
                        continue;
                    }
                    // No Content-Length and not chunked: wait for EOF
                    keepAlive = false;
                    state = State::Body;
                    continue;
                }
                const std::string_view line(buf.peek(), len);
                const char* colonPtr = simd::findByte(line.data(), line.size(), ':');
                if (!colonPtr) {
                    state = State::Error;
                    return true;
                }
                const auto name = trimSpaces(line.substr(0, static_cast<std::size_t>(colonPtr - line.data())));
                const auto val = trimSpaces(line.substr(static_cast<std::size_t>(colonPtr - line.data()) + 1));
                if (equalsIgnoreCase(name, "content-length")) {
                    std::size_t parsed = 0;
                    const auto res = std::from_chars(val.data(), val.data() + val.size(), parsed);
                    if (res.ec != std::errc{}) {
                        state = State::Error;
                        return true;
                    }
                    contentLength = parsed;
                    hasContentLength = true;
                } else if (equalsIgnoreCase(name, "transfer-encoding")) {
                    if (val.find("chunked") != std::string_view::npos) chunked = true;
                } else if (equalsIgnoreCase(name, "connection")) {
                    if (equalsIgnoreCase(val, "close")) keepAlive = false;
                    else if (equalsIgnoreCase(val, "keep-alive")) keepAlive = true;
                } else if (equalsIgnoreCase(name, "content-type")) {
                    response.setContentType(val);
                } else if (equalsIgnoreCase(name, "cache-control")) {
                    response.setCacheControl(val);
                } else if (equalsIgnoreCase(name, "set-cookie")) {
                    response.setRawCookie(val);
                } else {
                    response.addHeader(name, val);
                }
                buf.retrieve(len + 2);
                continue;
            }
            if (state == State::Body) {
                if (hasContentLength) {
                    if (buf.readableBytes() < contentLength) return false;
                    response.setBody(std::string_view(buf.peek(), contentLength));
                    buf.retrieve(contentLength);
                    state = State::Done;
                    return true;
                }
                if (bodyBuf.size() + buf.readableBytes() > maxBodyBytes) {
                    state = State::Error;
                    return true;
                }
                bodyBuf.append(std::string_view(buf.peek(), buf.readableBytes()));
                buf.retrieveAll();
                return false;
            }
            if (state == State::ChunkSize) {
                const char* crlf = simd::findCRLF(buf.peek(), buf.readableBytes());
                if (!crlf) return false;
                const std::size_t len = static_cast<std::size_t>(crlf - buf.peek());
                std::string_view sizeStr(buf.peek(), len);
                const std::size_t semi = sizeStr.find(';');
                if (semi != std::string_view::npos) sizeStr = sizeStr.substr(0, semi);
                sizeStr = trimSpaces(sizeStr);
                std::size_t chunkSz = 0;
                const auto res = std::from_chars(sizeStr.data(), sizeStr.data() + sizeStr.size(), chunkSz, 16);
                if (res.ec != std::errc{} || res.ptr != sizeStr.data() + sizeStr.size()) {
                    state = State::Error;
                    return true;
                }
                buf.retrieve(len + 2);
                if (chunkSz == 0) {
                    if (buf.readableBytes() >= 2) buf.retrieve(2);
                    response.setPooledBody(std::move(bodyBuf));
                    state = State::Done;
                    return true;
                }
                if (chunkSz > maxBodyBytes - bodyBuf.size()) {
                    state = State::Error;
                    return true;
                }
                chunkRemaining = chunkSz;
                state = State::ChunkData;
                continue;
            }
            if (state == State::ChunkData) {
                if (buf.readableBytes() < chunkRemaining) return false;
                bodyBuf.append(std::string_view(buf.peek(), chunkRemaining));
                buf.retrieve(chunkRemaining);
                chunkRemaining = 0;
                state = State::ChunkCrlf;
                continue;
            }
            if (state == State::ChunkCrlf) {
                if (buf.readableBytes() < 2) return false;
                buf.retrieve(2);
                state = State::ChunkSize;
                continue;
            }
            return true;
        }
    }
};

PooledString serializeRequest(const ParsedUrl& url, const Request& req) {
    PooledString out(BlockMemPool::global());
    out.reserve(256 + req.body().size());
    out.append(methodName(req.method()));
    out.append(" ");
    out.append(url.target);
    out.append(" HTTP/1.1\r\nHost: ");
    out.append(url.host);
    if ((!url.https && url.port != 80) || (url.https && url.port != 443)) {
        char portBuf[16];
        auto res = std::to_chars(portBuf, portBuf + sizeof(portBuf), url.port);
        out.append(":");
        out.append(std::string_view(portBuf, static_cast<std::size_t>(res.ptr - portBuf)));
    }
    out.append("\r\nConnection: keep-alive\r\n");
    if (const auto ct = req.header("content-type"); !ct.empty()) {
        out.append("Content-Type: ");
        out.append(ct);
        out.append("\r\n");
    }
    if (const auto auth = req.header("authorization"); !auth.empty()) {
        out.append("Authorization: ");
        out.append(auth);
        out.append("\r\n");
    }
    if (const auto accept = req.header("accept"); !accept.empty()) {
        out.append("Accept: ");
        out.append(accept);
        out.append("\r\n");
    }
    if (!req.body().empty()) {
        char lenBuf[32];
        auto res = std::to_chars(lenBuf, lenBuf + sizeof(lenBuf), req.body().size());
        out.append("Content-Length: ");
        out.append(std::string_view(lenBuf, static_cast<std::size_t>(res.ptr - lenBuf)));
        out.append("\r\n\r\n");
        out.append(req.body());
    } else {
        out.append("\r\n");
    }
    return out;
}

}  // namespace

struct HttpClient::Impl : std::enable_shared_from_this<Impl> {
    struct PooledConn {
        trantor::EventLoop* loop = nullptr;
        std::string key;
        std::shared_ptr<trantor::TcpClient> client;
        trantor::TcpConnectionPtr conn;
        ResponseParser parser;
        std::shared_ptr<bh_net::ClientOpState<Response>> activeState;
#ifdef BH_HTTP_ENABLE_H2
        nghttp2_session* h2 = nullptr;
        PooledHashMap<int32_t, std::shared_ptr<bh_net::ClientOpState<Response>>> h2States{BlockMemPool::global()};
        PooledHashMap<int32_t, Response> h2Responses{BlockMemPool::global()};
        PooledHashMap<int32_t, PooledString> h2Bodies{BlockMemPool::global()};
        PooledHashMap<int32_t, std::pair<PooledString, std::size_t>> h2ReqBodies{BlockMemPool::global()};
        ~PooledConn() {
            if (h2) {
                nghttp2_session_del(h2);
                h2 = nullptr;
            }
        }
#endif
    };

    trantor::EventLoop* singleLoop = nullptr;
    trantor::EventLoopThreadPool* ioPool = nullptr;
    HttpClientConfig config;
    std::atomic<bool> closed{false};

    std::mutex poolMu;
    PooledHashMap<PooledString, PooledDeque<std::shared_ptr<PooledConn>>, PooledStringHash, PooledStringEqual> idlePools{BlockMemPool::global()};
#ifdef BH_HTTP_ENABLE_H2
    PooledHashMap<std::string, std::shared_ptr<PooledConn>, PooledStringHash, PooledStringEqual> h2Sessions{BlockMemPool::global()};
#endif
#ifdef BH_HTTP_ENABLE_H3
    detail::Http3ClientPool h3Pool;
#endif

    trantor::EventLoop* pickLoop() const {
        if (ioPool) return ioPool->getNextLoop();
        return singleLoop;
    }

#ifdef BH_HTTP_ENABLE_H2
    std::shared_ptr<PooledConn> findActiveH2(const std::string& key) {
        std::lock_guard<std::mutex> lock(poolMu);
        auto it = h2Sessions.find(key);
        if (it != h2Sessions.end() && it->second && it->second->h2 &&
            it->second->conn && it->second->conn->connected()) {
            return it->second;
        }
        return nullptr;
    }

    static void submitH2StreamOnLoop(const std::shared_ptr<PooledConn>& pc,
                                     const ParsedUrl& url,
                                     const std::string& reqMethod,
                                     const std::string& reqContentType,
                                     const std::string& reqAuth,
                                     const std::string& reqAccept,
                                     PooledString reqBodyCopy,
                                     std::chrono::milliseconds effectiveTimeout,
                                     std::shared_ptr<bh_net::ClientOpState<Response>> state) {
        if (!pc->h2 || !pc->conn || !pc->conn->connected()) {
            state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::ConnectionClosed));
            return;
        }
        const std::string authority = url.host + ":" + std::to_string(url.port);
        auto makeNv = [](std::string_view n, std::string_view v) {
            return nghttp2_nv{const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(n.data())),
                              const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(v.data())),
                              n.size(), v.size(), NGHTTP2_NV_FLAG_NONE};
        };
        PooledVector<nghttp2_nv> nva{BlockMemPool::global()};
        nva.push_back(makeNv(":method", reqMethod));
        nva.push_back(makeNv(":scheme", url.https ? "https" : "http"));
        nva.push_back(makeNv(":authority", authority));
        nva.push_back(makeNv(":path", url.target));
        if (!reqContentType.empty()) nva.push_back(makeNv("content-type", reqContentType));
        if (!reqAuth.empty()) nva.push_back(makeNv("authorization", reqAuth));
        if (!reqAccept.empty()) nva.push_back(makeNv("accept", reqAccept));

        nghttp2_data_provider prd{};
        nghttp2_data_provider* prdPtr = nullptr;
        if (!reqBodyCopy.empty()) {
            prd.read_callback = [](nghttp2_session*, int32_t streamId, uint8_t* buf,
                                   size_t length, uint32_t* dataFlags,
                                   nghttp2_data_source*, void* userData) -> ssize_t {
                auto* p = static_cast<PooledConn*>(userData);
                auto it = p->h2ReqBodies.find(streamId);
                if (it == p->h2ReqBodies.end()) {
                    *dataFlags |= NGHTTP2_DATA_FLAG_EOF;
                    return 0;
                }
                auto& [body, off] = it->second;
                const std::size_t rem = body.size() - off;
                const std::size_t toCopy = std::min(rem, length);
                if (toCopy > 0) std::memcpy(buf, body.data() + off, toCopy);
                off += toCopy;
                if (off >= body.size()) *dataFlags |= NGHTTP2_DATA_FLAG_EOF;
                return static_cast<ssize_t>(toCopy);
            };
            prdPtr = &prd;
        }
        const int32_t sid = nghttp2_submit_request(pc->h2, nullptr, nva.data(), nva.size(), prdPtr, nullptr);
        if (sid > 0) {
            pc->h2States[sid] = state;
            if (!reqBodyCopy.empty()) {
                pc->h2ReqBodies.emplace(sid, std::make_pair(std::move(reqBodyCopy), std::size_t{0}));
            }
            const uint8_t* outData = nullptr;
            ssize_t outLen = 0;
            while ((outLen = nghttp2_session_mem_send(pc->h2, &outData)) > 0) {
                pc->conn->send(reinterpret_cast<const char*>(outData), static_cast<std::size_t>(outLen));
            }
            if (effectiveTimeout.count() > 0) {
                const double sec = std::chrono::duration<double>(effectiveTimeout).count();
                state->armDeadline(pc->loop, sec, [pc, sid, state]() {
                    if (state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::Timeout))) {
                        pc->h2States.erase(sid);
                        pc->h2Responses.erase(sid);
                        pc->h2Bodies.erase(sid);
                        pc->h2ReqBodies.erase(sid);
                    }
                });
            }
        } else {
            state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::ProtocolError));
        }
    }
#endif

    std::shared_ptr<PooledConn> borrowIdle(const std::string& key) {
        std::lock_guard<std::mutex> lock(poolMu);
        auto it = idlePools.find(key);
        if (it == idlePools.end()) return nullptr;
        while (!it->second.empty()) {
            auto pc = std::move(it->second.front());
            it->second.pop_front();
            if (pc && pc->conn && pc->conn->connected()) {
                return pc;
            }
        }
        return nullptr;
    }

    void returnIdle(std::shared_ptr<PooledConn> pc) {
        if (!pc || !pc->conn || !pc->conn->connected() || closed.load(std::memory_order_relaxed)) {
            if (pc && pc->client) pc->client->disconnect();
            return;
        }
        std::lock_guard<std::mutex> lock(poolMu);
        auto it = idlePools.find(pc->key);
        if (it == idlePools.end()) {
            it = idlePools.try_emplace(PooledString(pc->key, BlockMemPool::global()), PooledDeque<std::shared_ptr<PooledConn>>{}).first;
        }
        auto& q = it->second;
        if (q.size() < config.maxConnectionsPerHost) {
            q.push_back(std::move(pc));
        } else if (pc->client) {
            pc->client->disconnect();
        }
    }

    void executeRequest(ParsedUrl url,
                        Request req,
                        std::chrono::milliseconds timeout,
                        std::shared_ptr<bh_net::ClientOpState<Response>> state) {
        if (closed.load(std::memory_order_relaxed)) {
            state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::Cancelled));
            return;
        }
        const std::string key =
            (url.https ? "https://" : "http://") + url.host + ":" + std::to_string(url.port);
        if (!url.https && config.version == HttpVersion::Http3) {
            state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::InvalidArgument));
            return;
        }
        const bool isHead = (req.method() == Method::Head);
        const auto effectiveTimeout =
            timeout.count() > 0 ? timeout : config.defaultTimeout;

#ifdef BH_HTTP_ENABLE_H3
        if (url.https && (config.version == HttpVersion::Http3 || (config.version == HttpVersion::Auto && config.enableHttp3))) {
            const bool allowFallback = (config.version == HttpVersion::Auto);
            std::function<void()> fallback;
            if (allowFallback) {
                auto self = shared_from_this();
                fallback = [self, url, method = req.method(),
                            reqContentType = std::string(req.header("content-type")),
                            reqAuth = std::string(req.header("authorization")),
                            reqAccept = std::string(req.header("accept")),
                            reqBody = PooledString(req.body(), BlockMemPool::global()),
                            effectiveTimeout, state]() mutable {
                    if (self->closed.load()) {
                        state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::Cancelled));
                        return;
                    }
                    Request fbReq(method, url.target);
                    if (!reqContentType.empty()) fbReq.setHeader("content-type", reqContentType);
                    if (!reqAuth.empty()) fbReq.setHeader("authorization", reqAuth);
                    if (!reqAccept.empty()) fbReq.setHeader("accept", reqAccept);
                    if (!reqBody.empty()) fbReq.mutableBody() = reqBody.view();
                    self->executeTcpRequest(std::move(url), std::move(fbReq), effectiveTimeout, std::move(state));
                };
            }
            h3Pool.execute(
                pickLoop(), url.host, url.port, std::string(methodName(req.method())),
                url.target, std::string(req.header("content-type")),
                std::string(req.header("authorization")), std::string(req.header("accept")),
                PooledString(req.body(), BlockMemPool::global()), config.verifyTls,
                config.maxResponseBodyBytes, effectiveTimeout, std::move(state), std::move(fallback));
            return;
        }
#else
        if (config.version == HttpVersion::Http3) {
            state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::ProtocolError));
            return;
        }
#endif
        executeTcpRequest(std::move(url), std::move(req), effectiveTimeout, std::move(state));
    }

    void executeTcpRequest(ParsedUrl url,
                           Request req,
                           std::chrono::milliseconds effectiveTimeout,
                           std::shared_ptr<bh_net::ClientOpState<Response>> state) {
        const std::string key =
            (url.https ? "https://" : "http://") + url.host + ":" + std::to_string(url.port);
        const std::string reqMethod(methodName(req.method()));
        const std::string reqContentType(req.header("content-type"));
        const std::string reqAuth(req.header("authorization"));
        const std::string reqAccept(req.header("accept"));
        PooledString reqBodyCopy(req.body(), BlockMemPool::global());
        const bool isHead = (req.method() == Method::Head);

#ifdef BH_HTTP_ENABLE_H2
        if (url.https && config.enableHttp2 && config.version != HttpVersion::Http1) {
            if (auto h2Conn = findActiveH2(key)) {
                h2Conn->loop->runInLoop([h2Conn, url = std::move(url), reqMethod, reqContentType,
                                         reqAuth, reqAccept, reqBodyCopy = std::move(reqBodyCopy),
                                         effectiveTimeout, state = std::move(state)]() mutable {
                    submitH2StreamOnLoop(h2Conn, url, reqMethod, reqContentType, reqAuth, reqAccept,
                                         std::move(reqBodyCopy), effectiveTimeout, std::move(state));
                });
                return;
            }
        }
#endif
        PooledString wire = serializeRequest(url, req);
        if (auto reused = borrowIdle(key)) {
            auto self = shared_from_this();
            reused->loop->runInLoop([self, reused, wire = std::move(wire), isHead, effectiveTimeout, state]() {
                if (!reused->conn || !reused->conn->connected()) {
                    state->tryComplete(
                        bh_net::ClientResult<Response>::fail(bh_net::ClientError::ConnectionClosed));
                    return;
                }
                reused->activeState = state;
                reused->parser.reset(isHead, self->config.maxResponseBodyBytes);
                reused->conn->send(wire.data(), wire.size());
                if (effectiveTimeout.count() > 0) {
                    const double sec = std::chrono::duration<double>(effectiveTimeout).count();
                    state->armDeadline(reused->loop, sec, [reused, state]() {
                        if (state->tryComplete(
                                bh_net::ClientResult<Response>::fail(bh_net::ClientError::Timeout))) {
                            reused->activeState.reset();
                            if (reused->conn) reused->conn->forceClose();
                        }
                    });
                }
            });
            return;
        }

        trantor::EventLoop* loop = pickLoop();
        if (!loop) {
            state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::InvalidArgument));
            return;
        }
        auto self = shared_from_this();
        loop->runInLoop([self, loop, url = std::move(url), key, wire = std::move(wire), isHead,
                         effectiveTimeout, state, reqMethod, reqContentType, reqAuth, reqAccept,
                         reqBodyCopy = std::move(reqBodyCopy)]() mutable {
            auto pc = make_segmented_shared<PooledConn>();
            pc->loop = loop;
            pc->key = key;
            pc->activeState = state;
            pc->parser.reset(isHead, self->config.maxResponseBodyBytes);

            trantor::InetAddress addr(url.host, url.port);
            pc->client = make_segmented_shared<trantor::TcpClient>(loop, addr, "bh_http_client");
            if (url.https) {
                auto tls = trantor::TLSPolicy::defaultClientPolicy();
                tls->setHostname(url.host);
                tls->setValidate(self->config.verifyTls);
#ifdef BH_HTTP_ENABLE_H2
                if (self->config.enableHttp2 && self->config.version != HttpVersion::Http1) {
                    if (self->config.version == HttpVersion::Http2) {
                        tls->setAlpnProtocols({"h2"});
                    } else {
                        tls->setAlpnProtocols({"h2", "http/1.1"});
                    }
                }
#endif
                pc->client->enableSSL(std::move(tls));
            }
            auto detachClient = [](const std::shared_ptr<PooledConn>& conn) {
                if (conn && conn->loop) {
                    conn->loop->queueInLoop([conn]() {
                        if (conn->client) {
                            conn->client->setConnectionCallback({});
                            conn->client->setConnectionErrorCallback({});
                            conn->client->setMessageCallback({});
                            conn->client.reset();
                        }
                    });
                }
            };
            std::weak_ptr<Impl> weakSelf = self;
            pc->client->setConnectionCallback(
                [weakSelf, pc, detachClient, url, wire = std::move(wire), reqMethod, reqContentType, reqAuth, reqAccept,
                 effectiveTimeout, reqBodyCopy = std::move(reqBodyCopy)](const trantor::TcpConnectionPtr& c) mutable {
                    auto self = weakSelf.lock();
                    if (!self) {
                        detachClient(pc);
                        return;
                    }
                    if (c->connected()) {
                        pc->conn = c;
                        if (!pc->activeState || pc->activeState->isCompleted()) return;
#ifdef BH_HTTP_ENABLE_H2
                        if (c->applicationProtocol() == "h2") {
                            nghttp2_session_callbacks* cbs = nullptr;
                            nghttp2_session_callbacks_new(&cbs);
                            nghttp2_session_callbacks_set_on_header_callback(
                                cbs, [](nghttp2_session*, const nghttp2_frame* frame,
                                        const uint8_t* name, size_t namelen,
                                        const uint8_t* value, size_t valuelen, uint8_t, void* userData) -> int {
                                    if (frame->hd.type != NGHTTP2_HEADERS) return 0;
                                    auto* p = static_cast<PooledConn*>(userData);
                                    auto& resp = p->h2Responses[frame->hd.stream_id];
                                    std::string_view k(reinterpret_cast<const char*>(name), namelen);
                                    std::string_view v(reinterpret_cast<const char*>(value), valuelen);
                                    if (k == ":status") {
                                        int code = 200;
                                        std::from_chars(v.data(), v.data() + v.size(), code);
                                        resp.setStatus(static_cast<Status>(code));
                                    } else if (k == "content-type") {
                                        resp.setContentType(v);
                                    } else if (k == "cache-control") {
                                        resp.setCacheControl(v);
                                    } else if (k == "set-cookie") {
                                        resp.setRawCookie(v);
                                    } else if (!k.empty() && k[0] != ':') {
                                        resp.addHeader(k, v);
                                    }
                                    return 0;
                                });
                            nghttp2_session_callbacks_set_on_data_chunk_recv_callback(
                                cbs, [](nghttp2_session*, uint8_t, int32_t streamId,
                                        const uint8_t* data, size_t len, void* userData) -> int {
                                    auto* p = static_cast<PooledConn*>(userData);
                                    auto it = p->h2Bodies.find(streamId);
                                    if (it == p->h2Bodies.end()) {
                                        it = p->h2Bodies.emplace(streamId, PooledString(BlockMemPool::global())).first;
                                    }
                                    it->second.append(std::string_view(reinterpret_cast<const char*>(data), len));
                                    return 0;
                                });
                            nghttp2_session_callbacks_set_on_stream_close_callback(
                                cbs, [](nghttp2_session*, int32_t streamId, uint32_t errorCode, void* userData) -> int {
                                    auto* p = static_cast<PooledConn*>(userData);
                                    auto stIt = p->h2States.find(streamId);
                                    if (stIt != p->h2States.end()) {
                                        auto st = std::move(stIt->second);
                                        p->h2States.erase(stIt);
                                        auto respIt = p->h2Responses.find(streamId);
                                        Response resp = (respIt != p->h2Responses.end()) ? std::move(respIt->second) : Response{};
                                        p->h2Responses.erase(streamId);
                                        auto bodyIt = p->h2Bodies.find(streamId);
                                        if (bodyIt != p->h2Bodies.end()) {
                                            resp.setPooledBody(std::move(bodyIt->second));
                                            p->h2Bodies.erase(bodyIt);
                                        }
                                        p->h2ReqBodies.erase(streamId);
                                        if (errorCode == 0) {
                                            st->tryComplete(bh_net::ClientResult<Response>::ok(std::move(resp)));
                                        } else {
                                            st->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::ProtocolError));
                                        }
                                    }
                                    return 0;
                                });
                            nghttp2_mem memory{nullptr, detail::protocolAllocate, detail::protocolFree,
                                               detail::protocolCalloc, detail::protocolResize};
                            nghttp2_session_client_new3(&pc->h2, cbs, pc.get(), nullptr, &memory);
                            nghttp2_session_callbacks_del(cbs);
                            nghttp2_submit_settings(pc->h2, NGHTTP2_FLAG_NONE, nullptr, 0);
                            {
                                std::lock_guard<std::mutex> lock(self->poolMu);
                                self->h2Sessions.try_emplace(pc->key, pc);
                            }
                            auto st = std::exchange(pc->activeState, nullptr);
                            submitH2StreamOnLoop(pc, url, reqMethod, reqContentType, reqAuth, reqAccept,
                                                 std::move(reqBodyCopy), effectiveTimeout, std::move(st));
                            return;
                        }
#endif
                        c->send(wire.data(), wire.size());
                    } else {
                        pc->conn.reset();
#ifdef BH_HTTP_ENABLE_H2
                        {
                            std::lock_guard<std::mutex> lock(self->poolMu);
                            auto it = self->h2Sessions.find(pc->key);
                            if (it != self->h2Sessions.end() && it->second == pc) {
                                self->h2Sessions.erase(it);
                            }
                        }
                        for (auto& [_, st] : pc->h2States) {
                            st->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::ConnectionClosed));
                        }
                        pc->h2States.clear();
#endif
                        if (auto st = std::exchange(pc->activeState, nullptr)) {
                            if (pc->parser.state == ResponseParser::State::Body && !pc->parser.hasContentLength) {
                                pc->parser.response.setPooledBody(std::move(pc->parser.bodyBuf));
                                st->tryComplete(bh_net::ClientResult<Response>::ok(std::move(pc->parser.response)));
                            } else {
                                st->tryComplete(
                                    bh_net::ClientResult<Response>::fail(bh_net::ClientError::ConnectionClosed));
                            }
                        }
                        detachClient(pc);
                    }
                });
            pc->client->setConnectionErrorCallback([pc, detachClient]() {
                if (auto st = std::exchange(pc->activeState, nullptr)) {
                    st->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::ConnectFailed));
                }
                detachClient(pc);
            });
            pc->client->setMessageCallback([weakSelf, pc](const trantor::TcpConnectionPtr& c, trantor::MsgBuffer* buf) {
                auto self = weakSelf.lock();
                if (!self || !buf) return;
#ifdef BH_HTTP_ENABLE_H2
                if (pc->h2) {
                    const ssize_t consumed = nghttp2_session_mem_recv(
                        pc->h2, reinterpret_cast<const uint8_t*>(buf->peek()), buf->readableBytes());
                    if (consumed < 0) {
                        if (pc->client) pc->client->disconnect();
                        return;
                    }
                    buf->retrieve(static_cast<std::size_t>(consumed));
                    const uint8_t* outData = nullptr;
                    ssize_t outLen = 0;
                    while ((outLen = nghttp2_session_mem_send(pc->h2, &outData)) > 0) {
                        c->send(reinterpret_cast<const char*>(outData), static_cast<std::size_t>(outLen));
                    }
                    return;
                }
#endif
                if (!pc->activeState) return;
                if (!pc->parser.feed(*buf)) return;
                auto st = std::exchange(pc->activeState, nullptr);
                if (pc->parser.state == ResponseParser::State::Done) {
                    const bool keep = pc->parser.keepAlive;
                    Response resp = std::move(pc->parser.response);
                    if (keep) {
                        self->returnIdle(pc);
                    } else if (pc->client) {
                        pc->client->disconnect();
                    }
                    st->tryComplete(bh_net::ClientResult<Response>::ok(std::move(resp)));
                } else {
                    if (pc->client) pc->client->disconnect();
                    st->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::ProtocolError));
                }
            });
            pc->client->connect();

            if (effectiveTimeout.count() > 0) {
                const double sec = std::chrono::duration<double>(effectiveTimeout).count();
                state->armDeadline(loop, sec, [pc, state]() {
                    if (state->tryComplete(
                            bh_net::ClientResult<Response>::fail(bh_net::ClientError::Timeout))) {
                        pc->activeState.reset();
                        if (pc->client) pc->client->disconnect();
                    }
                });
            }
        });
    }
};

HttpClient::HttpClient(trantor::EventLoop* loop, HttpClientConfig config)
    : impl_(make_segmented_shared<Impl>()) {
    impl_->singleLoop = loop;
    impl_->config = config;
}

HttpClient::HttpClient(trantor::EventLoopThreadPool* ioPool, HttpClientConfig config)
    : impl_(make_segmented_shared<Impl>()) {
    impl_->ioPool = ioPool;
    impl_->config = config;
}

HttpClient::~HttpClient() { close(); }

bh_net::ClientAwaitable<Response> HttpClient::send(std::string_view url,
                                                   Request req,
                                                   std::chrono::milliseconds timeout) {
    auto state = make_segmented_shared<bh_net::ClientOpState<Response>>();
    ParsedUrl parsed;
    if (!parseUrl(url, parsed)) {
        state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::InvalidArgument));
        return bh_net::ClientAwaitable<Response>(std::move(state));
    }
    auto self = impl_;
    return bh_net::ClientAwaitable<Response>(
        state, [self, parsed = std::move(parsed), req = std::move(req), timeout](
                   std::shared_ptr<bh_net::ClientOpState<Response>> st) mutable {
            self->executeRequest(std::move(parsed), std::move(req), timeout, std::move(st));
        });
}

bh_net::ClientAwaitable<Response> HttpClient::get(std::string_view url,
                                                  std::chrono::milliseconds timeout) {
    return send(url, Request(Method::Get, "/"), timeout);
}

bh_net::ClientAwaitable<Response> HttpClient::post(std::string_view url,
                                                   std::string_view body,
                                                   std::string_view contentType,
                                                   std::chrono::milliseconds timeout) {
    Request req(Method::Post, "/");
    req.setHeader("content-type", contentType);
    req.mutableBody() = body;
    return send(url, std::move(req), timeout);
}

void HttpClient::close() {
    if (impl_->closed.exchange(true, std::memory_order_acq_rel)) return;
#ifdef BH_HTTP_ENABLE_H3
    impl_->h3Pool.close();
#endif
    PooledHashMap<PooledString, PooledDeque<std::shared_ptr<Impl::PooledConn>>, PooledStringHash, PooledStringEqual>
        pools{BlockMemPool::global()};
#ifdef BH_HTTP_ENABLE_H2
    PooledHashMap<std::string, std::shared_ptr<Impl::PooledConn>, PooledStringHash, PooledStringEqual>
        h2Copy{BlockMemPool::global()};
#endif
    {
        std::lock_guard<std::mutex> lock(impl_->poolMu);
        pools.swap(impl_->idlePools);
#ifdef BH_HTTP_ENABLE_H2
        h2Copy.swap(impl_->h2Sessions);
#endif
    }
#ifdef BH_HTTP_ENABLE_H2
    for (auto& [_, pc] : h2Copy) {
        if (pc && pc->loop) {
            pc->loop->runInLoop([pc]() {
                if (pc->client) {
                    pc->client->disconnect();
                    pc->client->setConnectionCallback({});
                    pc->client->setConnectionErrorCallback({});
                    pc->client->setMessageCallback({});
                    pc->client.reset();
                }
            });
        }
    }
#endif
    for (auto& [_, q] : pools) {
        for (auto& pc : q) {
            if (pc && pc->loop) {
                pc->loop->runInLoop([pc]() {
                    if (pc->client) {
                        pc->client->disconnect();
                        pc->client->setConnectionCallback({});
                        pc->client->setConnectionErrorCallback({});
                        pc->client->setMessageCallback({});
                        pc->client.reset();
                    }
                });
            }
        }
    }
}

}  // namespace bh_http
