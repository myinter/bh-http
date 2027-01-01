#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include <BHCppHPToolKit/HPContainer/PooledDeque.hpp>
#include "Http3Client.hpp"
#include "ProtocolMemory.hpp"
#include "Scratch.hpp"
#include "PeerAddress.hpp"
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include "bh_net/UdpEndpoint.hpp"
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>

#include <nghttp3/nghttp3.h>
#include <ngtcp2/ngtcp2.h>
#include <ngtcp2/ngtcp2_crypto.h>
#include <ngtcp2/ngtcp2_crypto_ossl.h>
#include <openssl/rand.h>
#include <openssl/ssl.h>
#include <trantor/net/Channel.h>
#include <trantor/net/Resolver.h>
#include <trantor/net/InetAddress.h>
#include <openssl/x509v3.h>



#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <cstring>
#include <deque>
#include <unordered_map>
#include <vector>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <fcntl.h>
#include <arpa/inet.h>
#include <unistd.h>
#endif

namespace bh_http::detail {

namespace {

#ifdef _WIN32
using SocketFd = SOCKET;
constexpr SocketFd kInvalidFd = INVALID_SOCKET;
void closeFd(SocketFd fd) { ::closesocket(fd); }
void setNonBlocking(SocketFd fd) {
    u_long mode = 1;
    ::ioctlsocket(fd, FIONBIO, &mode);
}
#else
using SocketFd = int;
constexpr SocketFd kInvalidFd = -1;
void closeFd(SocketFd fd) { ::close(fd); }
void setNonBlocking(SocketFd fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}
#endif

ngtcp2_tstamp nowNs() noexcept {
    using namespace std::chrono;
    return static_cast<ngtcp2_tstamp>(
        duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count());
}

struct PendingH3Req {
    PooledString method{BlockMemPool::global()};
    PooledString target{BlockMemPool::global()};
    PooledString contentType{BlockMemPool::global()};
    PooledString authorization{BlockMemPool::global()};
    PooledString accept{BlockMemPool::global()};
    Request::SharedBody reqBody;
    std::size_t reqBodyOffset = 0;
    std::size_t maxRespBodyBytes = 8 * 1024 * 1024;
    std::chrono::milliseconds timeout{5000};
    std::shared_ptr<bh_net::ClientOpState<Response>> state;
    std::function<void()> onFallback;
    int64_t streamId = -1;
    bool done = false;
    trantor::TimerId timer = 0;
    Response response;
    PooledString respBody{BlockMemPool::global()};
};

// Reusable multiplexed QUIC + HTTP/3 client session for one host:port.
// 单个 host:port 的可复用多路复用 QUIC + HTTP/3 客户端会话。
struct H3ClientSession : std::enable_shared_from_this<H3ClientSession> {
    trantor::EventLoop* loop = nullptr;
    PooledString key{BlockMemPool::global()};
    PooledString host{BlockMemPool::global()};
    std::uint16_t port = 443;
    bool verifyTls = true;
    std::function<void(std::string_view)> onEvict;

    SocketFd fd = kInvalidFd;
    std::shared_ptr<trantor::Channel> channel;
    bh_net::UdpPeer localPeer;
    bh_net::UdpPeer remotePeer;

    ngtcp2_crypto_conn_ref connRef{};
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> sslCtx{nullptr, SSL_CTX_free};
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, SSL_free};
    ngtcp2_crypto_ossl_ctx* osslCtx = nullptr;
    ngtcp2_conn* qconn = nullptr;
    nghttp3_conn* h3 = nullptr;

    std::shared_ptr<trantor::Resolver> resolver;
    bool handshakeReady = false;
    trantor::TimerId connectTimer = 0;
    std::atomic<bool> closed{false};
    trantor::TimerId expiryTimer = 0;

    PooledDeque<std::shared_ptr<PendingH3Req>> queuedBeforeHandshake;
    PooledHashMap<int64_t, std::shared_ptr<PendingH3Req>> activeStreams{BlockMemPool::global()};

    ~H3ClientSession() { closeAll(bh_net::ClientError::ConnectionClosed); }

    void failRequest(const std::shared_ptr<PendingH3Req>& req, bh_net::ClientError err) {
        if (!req || req->done) return;
        req->done = true;
        if (req->timer) loop->invalidateTimer(req->timer);
        if (err == bh_net::ClientError::Cancelled || err == bh_net::ClientError::Timeout)
            req->onFallback = nullptr;
        if (req->onFallback && !req->state->isCompleted()) {
            auto fb = std::exchange(req->onFallback, nullptr);
            fb();
            return;
        }
        if (req->state) {
            req->state->tryComplete(bh_net::ClientResult<Response>::fail(err));
        }
    }

    void closeAll(bh_net::ClientError err) {
        if (closed.exchange(true, std::memory_order_acq_rel)) return;
        if (connectTimer && loop) {
            loop->invalidateTimer(connectTimer);
            connectTimer = 0;
        }
        if (onEvict) {
            auto evict = std::exchange(onEvict, nullptr);
            evict(key.view());
        }
        if (expiryTimer != 0 && loop) {
            loop->invalidateTimer(expiryTimer);
            expiryTimer = 0;
        }
        if (qconn && fd != kInvalidFd && handshakeReady && err != bh_net::ClientError::ProtocolError) {
            std::array<uint8_t, 1280> closeBuf{};
            ngtcp2_path_storage ps{};
            ngtcp2_path_storage_zero(&ps);
            ngtcp2_pkt_info pi{};
            ngtcp2_ccerr ccerr{};
            ngtcp2_ccerr_default(&ccerr);
            const ngtcp2_ssize n = ngtcp2_conn_write_connection_close(
                qconn, &ps.path, &pi, closeBuf.data(), closeBuf.size(), &ccerr, nowNs());
            if (n > 0) {
                (void)::send(fd, reinterpret_cast<const char*>(closeBuf.data()),
#ifdef _WIN32
                             static_cast<int>(n),
#else
                             static_cast<size_t>(n),
#endif
                             0);
            }
        }
        if (channel) {
            channel->disableAll();
            channel->remove();
            auto ch = std::move(channel);
            if (loop) {
                loop->queueInLoop([ch]() {});
            }
        }
        if (fd != kInvalidFd) {
            closeFd(fd);
            fd = kInvalidFd;
        }
        if (h3) {
            nghttp3_conn_del(h3);
            h3 = nullptr;
        }
        if (ssl) SSL_set_app_data(ssl.get(), nullptr);
        if (qconn) {
            ngtcp2_conn_del(qconn);
            qconn = nullptr;
        }
        ssl.reset();
        if (osslCtx) {
            ngtcp2_crypto_ossl_ctx_del(osslCtx);
            osslCtx = nullptr;
        }
        sslCtx.reset();

        for (auto& req : queuedBeforeHandshake) failRequest(req, err);
        queuedBeforeHandshake.clear();
        for (auto& [_, req] : activeStreams) failRequest(req, err);
        activeStreams.clear();
    }

    void completeStream(int64_t streamId, uint64_t appErr) {
        auto it = activeStreams.find(streamId);
        if (it == activeStreams.end()) return;
        auto req = it->second;
        // The upload buffer must survive response FIN until QUIC releases the stream.
        if (req->done) return;
        if (appErr == 0) {
            req->done = true;
            if (req->timer) loop->invalidateTimer(req->timer);
            if (!req->respBody.empty()) {
                req->response.setPooledBody(std::move(req->respBody));
            }
            req->onFallback = nullptr;
            if (req->state) {
                req->state->tryComplete(bh_net::ClientResult<Response>::ok(std::move(req->response)));
            }
        } else {
            failRequest(req, bh_net::ClientError::ProtocolError);
        }
    }

    bool setupH3() {
        if (h3) return true;
        nghttp3_callbacks cbs{};
        cbs.acked_stream_data = [](nghttp3_conn*, int64_t, uint64_t, void*, void*) -> int { return 0; };
        cbs.stream_close = [](nghttp3_conn*, int64_t streamId, uint64_t appErr, void* userData, void*) -> int {
            static_cast<H3ClientSession*>(userData)->completeStream(streamId, appErr);
            return 0;
        };
        cbs.recv_data = [](nghttp3_conn*, int64_t streamId, const uint8_t* data, size_t len,
                           void* userData, void*) -> int {
            auto* self = static_cast<H3ClientSession*>(userData);
            auto it = self->activeStreams.find(streamId);
            if (it != self->activeStreams.end()) {
                auto& req = it->second;
                if (!req->done && len > req->maxRespBodyBytes - req->respBody.size()) {
                    // Fail only this stream. A callback failure would tear down all siblings.
                    req->onFallback = nullptr;
                    self->failRequest(req, bh_net::ClientError::Overloaded);
                    self->loop->queueInLoop([owner = self->shared_from_this(), streamId] {
                        if (owner->qconn && owner->activeStreams.contains(streamId)) {
                            ngtcp2_conn_shutdown_stream(owner->qconn, 0, streamId, NGHTTP3_H3_REQUEST_CANCELLED);
                            owner->writePackets();
                        }
                    });
                } else if (!req->done) {
                    req->respBody.append(std::string_view(reinterpret_cast<const char*>(data), len));
                }
            }
            if (self->qconn) {
                ngtcp2_conn_extend_max_stream_offset(self->qconn, streamId, len);
                ngtcp2_conn_extend_max_offset(self->qconn, len);
            }
            return 0;
        };
        cbs.deferred_consume = [](nghttp3_conn*, int64_t streamId, size_t consumed, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientSession*>(userData);
            if (self->qconn) {
                ngtcp2_conn_extend_max_stream_offset(self->qconn, streamId, consumed);
                ngtcp2_conn_extend_max_offset(self->qconn, consumed);
            }
            return 0;
        };
        cbs.recv_header = [](nghttp3_conn*, int64_t streamId, int32_t, nghttp3_rcbuf* name,
                             nghttp3_rcbuf* value, uint8_t, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientSession*>(userData);
            auto it = self->activeStreams.find(streamId);
            if (it == self->activeStreams.end()) return 0;
            auto& resp = it->second->response;
            const auto nb = nghttp3_rcbuf_get_buf(name);
            const auto vb = nghttp3_rcbuf_get_buf(value);
            std::string_view k(reinterpret_cast<const char*>(nb.base), nb.len);
            std::string_view v(reinterpret_cast<const char*>(vb.base), vb.len);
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
        };
        cbs.end_stream = [](nghttp3_conn*, int64_t streamId, void* userData, void*) -> int {
            static_cast<H3ClientSession*>(userData)->completeStream(streamId, 0);
            return 0;
        };
        cbs.stop_sending = [](nghttp3_conn*, int64_t streamId, uint64_t appErr, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientSession*>(userData);
            if (self->qconn) ngtcp2_conn_shutdown_stream_read(self->qconn, 0, streamId, appErr);
            return 0;
        };
        cbs.reset_stream = [](nghttp3_conn*, int64_t streamId, uint64_t appErr, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientSession*>(userData);
            if (self->qconn) ngtcp2_conn_shutdown_stream_write(self->qconn, 0, streamId, appErr);
            return 0;
        };

        nghttp3_settings settings{};
        nghttp3_settings_default(&settings);
        settings.max_field_section_size = 65536;
        static const nghttp3_mem memory{nullptr, protocolAllocate, protocolFree, protocolCalloc, protocolResize};
        if (nghttp3_conn_client_new(&h3, &cbs, &settings, &memory, this) != 0) return false;

        int64_t ctrlId = -1, encId = -1, decId = -1;
        if (ngtcp2_conn_open_uni_stream(qconn, &ctrlId, nullptr) != 0 ||
            nghttp3_conn_bind_control_stream(h3, ctrlId) != 0) return false;
        if (ngtcp2_conn_open_uni_stream(qconn, &encId, nullptr) != 0 ||
            ngtcp2_conn_open_uni_stream(qconn, &decId, nullptr) != 0 ||
            nghttp3_conn_bind_qpack_streams(h3, encId, decId) != 0) return false;
        return true;
    }

    void submitRequestOnLoop(std::shared_ptr<PendingH3Req> req) {
        if (closed.load(std::memory_order_relaxed)) {
            failRequest(req, bh_net::ClientError::ConnectionClosed);
            return;
        }
        if (req->timeout.count() > 0) {
            const double sec = std::chrono::duration<double>(req->timeout).count();
            req->timer = loop->runAfter(sec, [weak = weak_from_this(), pending = std::weak_ptr<PendingH3Req>(req)] {
                auto self = weak.lock();
                auto r = pending.lock();
                if (!self || !r || r->done) return;
                r->timer = 0;
                if (r->streamId < 0) {
                    self->queuedBeforeHandshake.eraseValue(r);
                    if (self->queuedBeforeHandshake.empty())
                        self->closeAll(bh_net::ClientError::Timeout);
                } else if (self->qconn) {
                    ngtcp2_conn_shutdown_stream(self->qconn, 0, r->streamId, NGHTTP3_H3_REQUEST_CANCELLED);
                }
                self->failRequest(r, bh_net::ClientError::Timeout);
                self->writePackets();
            });
        }
        if (!handshakeReady) {
            queuedBeforeHandshake.push_back(std::move(req));
            return;
        }
        submitBidiStream(std::move(req));
        writePackets();
    }

    void submitBidiStream(std::shared_ptr<PendingH3Req> req) {
        if (!qconn || !h3) {
            failRequest(req, bh_net::ClientError::ConnectionClosed);
            return;
        }
        int64_t streamId = -1;
        if (ngtcp2_conn_open_bidi_stream(qconn, &streamId, nullptr) != 0) {
            failRequest(req, bh_net::ClientError::Overloaded);
            return;
        }
        const auto authority = detail::requestAuthority(host, port);
        auto makeNv = [](std::string_view n, std::string_view v) {
            return nghttp3_nv{const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(n.data())),
                              const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(v.data())),
                              n.size(), v.size(), NGHTTP3_NV_FLAG_NONE};
        };
        PooledVector<nghttp3_nv> nva{BlockMemPool::threadLocal()};
        nva.reserve(7);
        nva.push_back(makeNv(":method", req->method));
        nva.push_back(makeNv(":scheme", "https"));
        nva.push_back(makeNv(":authority", authority.view()));
        nva.push_back(makeNv(":path", req->target));
        if (!req->contentType.empty()) nva.push_back(makeNv("content-type", req->contentType));
        if (!req->authorization.empty()) nva.push_back(makeNv("authorization", req->authorization));
        if (!req->accept.empty()) nva.push_back(makeNv("accept", req->accept));

        nghttp3_data_reader dr{};
        nghttp3_data_reader* drPtr = nullptr;
        if (!req->reqBody.view.empty()) {
            dr.read_data = [](nghttp3_conn*, int64_t sid, nghttp3_vec* vec, size_t veccnt,
                              uint32_t* pflags, void* userData, void*) -> nghttp3_ssize {
                auto* self = static_cast<H3ClientSession*>(userData);
                auto it = self->activeStreams.find(sid);
                if (it == self->activeStreams.end() || veccnt == 0) {
                    *pflags |= NGHTTP3_DATA_FLAG_EOF;
                    return 0;
                }
                auto& r = it->second;
                const std::size_t rem = r->reqBody.view.size() - r->reqBodyOffset;
                if (rem > 0) {
                    vec[0].base = const_cast<uint8_t*>(
                        reinterpret_cast<const uint8_t*>(r->reqBody.view.data() + r->reqBodyOffset));
                    vec[0].len = rem;
                    r->reqBodyOffset += rem;
                    *pflags |= NGHTTP3_DATA_FLAG_EOF;
                    return 1;
                }
                *pflags |= NGHTTP3_DATA_FLAG_EOF;
                return 0;
            };
            drPtr = &dr;
        }
        req->streamId = streamId;
        // Never replay an unsafe operation after it may have reached the peer.
        if (req->method != "GET" && req->method != "HEAD") req->onFallback = nullptr;
        activeStreams[streamId] = req;
        if (nghttp3_conn_submit_request(h3, streamId, nva.data(), nva.size(), drPtr, nullptr) != 0) {
            activeStreams.erase(streamId);
            failRequest(req, bh_net::ClientError::ProtocolError);
        }
    }

    void scheduleExpiry() {
        if (!qconn || closed.load(std::memory_order_relaxed)) return;
        if (expiryTimer != 0) {
            loop->invalidateTimer(expiryTimer);
            expiryTimer = 0;
        }
        const ngtcp2_tstamp exp = ngtcp2_conn_get_expiry(qconn);
        if (exp == UINT64_MAX) return;
        const ngtcp2_tstamp ts = nowNs();
        const double delaySec = (exp > ts) ? static_cast<double>(exp - ts) / 1e9 : 0.001;
        auto self = shared_from_this();
        expiryTimer = loop->runAfter(std::max(0.001, delaySec), [self]() {
            self->expiryTimer = 0;
            if (self->closed.load(std::memory_order_relaxed) || !self->qconn) return;
            if (ngtcp2_conn_handle_expiry(self->qconn, nowNs()) != 0) {
                self->closeAll(bh_net::ClientError::Timeout);
                return;
            }
            self->writePackets();
        });
    }

    void writePackets() {
        if (!qconn || closed.load(std::memory_order_relaxed)) return;
        std::array<uint8_t, 1452> pktBuf{};
        ngtcp2_path_storage ps{};
        ngtcp2_path_storage_zero(&ps);
        ngtcp2_pkt_info pi{};
        const ngtcp2_tstamp ts = nowNs();

        for (int iter = 0; iter < 64 && !closed.load(std::memory_order_relaxed) && qconn; ++iter) {
            int64_t streamId = -1;
            int fin = 0;
            std::array<nghttp3_vec, 16> vec{};
            nghttp3_ssize sveccnt = 0;

            if (h3 && ngtcp2_conn_get_max_data_left(qconn) > 0) {
                sveccnt = nghttp3_conn_writev_stream(h3, &streamId, &fin, vec.data(), vec.size());
                if (sveccnt < 0) {
                    closeAll(bh_net::ClientError::ProtocolError);
                    return;
                }
            }

            ngtcp2_ssize wdatalen = 0;
            const uint32_t flags = (fin ? NGTCP2_WRITE_STREAM_FLAG_FIN : 0) |
                                   NGTCP2_WRITE_STREAM_FLAG_MORE;
            const ngtcp2_ssize nwrite = ngtcp2_conn_writev_stream(
                qconn, &ps.path, &pi, pktBuf.data(), pktBuf.size(), &wdatalen,
                flags, streamId, reinterpret_cast<const ngtcp2_vec*>(vec.data()),
                static_cast<size_t>(std::max<nghttp3_ssize>(0, sveccnt)), ts);

            if (nwrite < 0) {
                if (nwrite == NGTCP2_ERR_STREAM_DATA_BLOCKED || nwrite == NGTCP2_ERR_STREAM_SHUT_WR) {
                    if (h3 && streamId >= 0) nghttp3_conn_block_stream(h3, streamId);
                    continue;
                }
                if (nwrite == NGTCP2_ERR_WRITE_MORE) {
                    if (h3 && streamId >= 0 && wdatalen > 0) {
                        nghttp3_conn_add_write_offset(h3, streamId, static_cast<size_t>(wdatalen));
                    }
                    continue;
                }
                closeAll(bh_net::ClientError::ProtocolError);
                return;
            }
            if (nwrite == 0) break;
            if (h3 && streamId >= 0 && wdatalen > 0) {
                nghttp3_conn_add_write_offset(h3, streamId, static_cast<size_t>(wdatalen));
            }
            (void)::send(fd, reinterpret_cast<const char*>(pktBuf.data()),
#ifdef _WIN32
                         static_cast<int>(nwrite),
#else
                         static_cast<size_t>(nwrite),
#endif
                         0);
        }
        scheduleExpiry();
    }

    bool start(std::string_view ip) {
        static const int osslInit = ngtcp2_crypto_ossl_init();
        if (osslInit != 0) return false;
        remotePeer = bh_net::UdpPeer::fromIpPort(ip, port);
        const int family = remotePeer.storage.ss_family == AF_INET6 ? AF_INET6 : AF_INET;
        fd = ::socket(family, SOCK_DGRAM, 0);
        if (fd == kInvalidFd) return false;
        setNonBlocking(fd);
        if (::connect(fd, reinterpret_cast<const sockaddr*>(&remotePeer.storage), remotePeer.length) != 0) {
            return false;
        }
        localPeer.length = sizeof(localPeer.storage);
        if (::getsockname(fd, reinterpret_cast<sockaddr*>(&localPeer.storage), &localPeer.length) != 0) {
            return false;
        }

        sslCtx.reset(SSL_CTX_new(TLS_client_method()));
        if (!sslCtx) return false;
        if (verifyTls) {
            if (SSL_CTX_set_default_verify_paths(sslCtx.get()) != 1) return false;
            SSL_CTX_set_verify(sslCtx.get(), SSL_VERIFY_PEER, nullptr);
        } else {
            SSL_CTX_set_verify(sslCtx.get(), SSL_VERIFY_NONE, nullptr);
        }
        static const unsigned char kAlpn[] = {2, 'h', '3'};
        SSL_CTX_set_alpn_protos(sslCtx.get(), kAlpn, sizeof(kAlpn));

        ssl.reset(SSL_new(sslCtx.get()));
        if (!ssl || ngtcp2_crypto_ossl_configure_client_session(ssl.get()) != 0) return false;
        SSL_set_connect_state(ssl.get());
        if (host.view() == ip) {
            if (verifyTls && X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl.get()), host.c_str()) != 1)
                return false;
        } else {
            if (SSL_set_tlsext_host_name(ssl.get(), host.c_str()) != 1) return false;
            if (verifyTls && SSL_set1_host(ssl.get(), host.c_str()) != 1) return false;
        }

        if (ngtcp2_crypto_ossl_ctx_new(&osslCtx, ssl.get()) != 0) return false;

        ngtcp2_cid dcid{}, scid{};
        dcid.datalen = 16;
        scid.datalen = 16;
        if (RAND_bytes(dcid.data, static_cast<int>(dcid.datalen)) != 1 ||
            RAND_bytes(scid.data, static_cast<int>(scid.datalen)) != 1) {
            return false;
        }

        ngtcp2_callbacks cbs{};
        cbs.client_initial = ngtcp2_crypto_client_initial_cb;
        cbs.recv_crypto_data = ngtcp2_crypto_recv_crypto_data_cb;
        cbs.encrypt = ngtcp2_crypto_encrypt_cb;
        cbs.decrypt = ngtcp2_crypto_decrypt_cb;
        cbs.hp_mask = ngtcp2_crypto_hp_mask_cb;
        cbs.recv_retry = ngtcp2_crypto_recv_retry_cb;
        cbs.update_key = ngtcp2_crypto_update_key_cb;
        cbs.delete_crypto_aead_ctx = ngtcp2_crypto_delete_crypto_aead_ctx_cb;
        cbs.delete_crypto_cipher_ctx = ngtcp2_crypto_delete_crypto_cipher_ctx_cb;
        cbs.get_path_challenge_data = ngtcp2_crypto_get_path_challenge_data_cb;
        cbs.version_negotiation = ngtcp2_crypto_version_negotiation_cb;
        cbs.rand = [](uint8_t* dest, size_t destlen, const ngtcp2_rand_ctx*) {
            (void)RAND_bytes(dest, static_cast<int>(destlen));
        };
        cbs.get_new_connection_id = [](ngtcp2_conn*, ngtcp2_cid* cid, uint8_t* token,
                                       size_t cidlen, void*) -> int {
            cid->datalen = cidlen;
            return (RAND_bytes(cid->data, static_cast<int>(cidlen)) == 1 &&
                    RAND_bytes(token, NGTCP2_STATELESS_RESET_TOKENLEN) == 1)
                       ? 0
                       : NGTCP2_ERR_CALLBACK_FAILURE;
        };
        cbs.handshake_completed = [](ngtcp2_conn*, void* userData) -> int {
            auto* self = static_cast<H3ClientSession*>(userData);
            if (!self->setupH3()) return NGTCP2_ERR_CALLBACK_FAILURE;
            self->handshakeReady = true;
            if (self->connectTimer) {
                self->loop->invalidateTimer(self->connectTimer);
                self->connectTimer = 0;
            }
            while (!self->queuedBeforeHandshake.empty()) {
                auto req = std::move(self->queuedBeforeHandshake.front());
                self->queuedBeforeHandshake.pop_front();
                self->submitBidiStream(std::move(req));
            }
            return 0;
        };
        cbs.recv_stream_data = [](ngtcp2_conn*, uint32_t flags, int64_t streamId, uint64_t,
                                  const uint8_t* data, size_t datalen, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientSession*>(userData);
            if (!self->h3) return 0;
            const int fin = (flags & NGTCP2_STREAM_DATA_FLAG_FIN) ? 1 : 0;
            const auto n = nghttp3_conn_read_stream(self->h3, streamId, data, datalen, fin);
            if (n < 0) return NGTCP2_ERR_CALLBACK_FAILURE;
            ngtcp2_conn_extend_max_stream_offset(self->qconn, streamId, n);
            ngtcp2_conn_extend_max_offset(self->qconn, n);
            return 0;
        };
        cbs.acked_stream_data_offset = [](ngtcp2_conn*, int64_t streamId, uint64_t, uint64_t datalen,
                                          void* userData, void*) -> int {
            auto* self = static_cast<H3ClientSession*>(userData);
            return (self->h3 && nghttp3_conn_add_ack_offset(self->h3, streamId, datalen) != 0)
                       ? NGTCP2_ERR_CALLBACK_FAILURE
                       : 0;
        };
        cbs.stream_close = [](ngtcp2_conn*, uint32_t, int64_t streamId, uint64_t appErr,
                              void* userData, void*) -> int {
            auto* self = static_cast<H3ClientSession*>(userData);
            if (self->h3) (void)nghttp3_conn_close_stream(self->h3, streamId, appErr);
            self->completeStream(streamId, appErr);
            self->activeStreams.erase(streamId);
            return 0;
        };
        cbs.extend_max_stream_data = [](ngtcp2_conn*, int64_t id, uint64_t, void* data, void*) -> int {
            auto* h = static_cast<H3ClientSession*>(data)->h3;
            return h && nghttp3_conn_unblock_stream(h, id) ? NGTCP2_ERR_CALLBACK_FAILURE : 0;
        };
        cbs.extend_max_local_streams_bidi = [](ngtcp2_conn*, uint64_t, void*) -> int { return 0; };

        ngtcp2_settings settings{};
        ngtcp2_settings_default(&settings);
        settings.initial_ts = nowNs();

        ngtcp2_transport_params params{};
        ngtcp2_transport_params_default(&params);
        params.max_idle_timeout = 30 * NGTCP2_SECONDS;
        params.initial_max_streams_bidi = 128;
        params.initial_max_streams_uni = 16;
        params.initial_max_data = 8 * 1024 * 1024;
        params.initial_max_stream_data_bidi_local = 1024 * 1024;
        params.initial_max_stream_data_bidi_remote = 1024 * 1024;
        params.initial_max_stream_data_uni = 256 * 1024;

        ngtcp2_path path{
            {reinterpret_cast<sockaddr*>(&localPeer.storage), localPeer.length},
            {reinterpret_cast<sockaddr*>(&remotePeer.storage), remotePeer.length},
            nullptr};

        static const ngtcp2_mem memory{nullptr, protocolAllocate, protocolFree, protocolCalloc, protocolResize};
        if (ngtcp2_conn_client_new(&qconn, &dcid, &scid, &path, NGTCP2_PROTO_VER_V1,
                                   &cbs, &settings, &params, &memory, this) != 0) {
            return false;
        }
        connRef.get_conn = [](ngtcp2_crypto_conn_ref* ref) -> ngtcp2_conn* {
            return static_cast<H3ClientSession*>(ref->user_data)->qconn;
        };
        connRef.user_data = this;
        SSL_set_app_data(ssl.get(), &connRef);
        ngtcp2_conn_set_tls_native_handle(qconn, osslCtx);

        channel = make_segmented_shared<trantor::Channel>(loop, static_cast<int>(fd));
        auto self = shared_from_this();
        channel->setReadCallback([self]() {
            if (self->closed.load(std::memory_order_relaxed) || !self->qconn) return;
            std::array<uint8_t, 65536> buf{};
            for (;;) {
                const auto n = ::recv(self->fd, reinterpret_cast<char*>(buf.data()),
#ifdef _WIN32
                                      static_cast<int>(buf.size()),
#else
                                      buf.size(),
#endif
                                      0);
                if (n <= 0) break;
                ngtcp2_path p{
                    {reinterpret_cast<sockaddr*>(&self->localPeer.storage), self->localPeer.length},
                    {reinterpret_cast<sockaddr*>(&self->remotePeer.storage), self->remotePeer.length},
                    nullptr};
                ngtcp2_pkt_info pi{};
                if (ngtcp2_conn_read_pkt(self->qconn, &p, &pi, buf.data(),
                                         static_cast<size_t>(n), nowNs()) != 0) {
                    self->closeAll(bh_net::ClientError::ProtocolError);
                    return;
                }
                if (self->closed.load(std::memory_order_relaxed)) return;
            }
            self->writePackets();
        });
        channel->enableReading();
        writePackets();
        return true;
    }
};

}  // namespace

struct Http3ClientPool::Impl : std::enable_shared_from_this<Impl> {
    SmartLock mu;
    PooledHashMap<PooledString, std::shared_ptr<H3ClientSession>, PooledStringHash, PooledStringEqual> sessions{BlockMemPool::global()};
    std::atomic<bool> closed{false};
};

Http3ClientPool::Http3ClientPool() : impl_(make_segmented_shared<Impl>()) {}
Http3ClientPool::~Http3ClientPool() { close(); }

void Http3ClientPool::execute(trantor::EventLoop* loop,
                              std::string_view host,
                              std::uint16_t port,
                              std::string_view method,
                              std::string_view target,
                              std::string_view contentType,
                              std::string_view authorization,
                              std::string_view accept,
                              Request::SharedBody body,
                              bool verifyTls,
                              std::size_t maxResponseBodyBytes,
                              std::chrono::milliseconds connectTimeout,
                              std::chrono::milliseconds timeout,
                              std::shared_ptr<bh_net::ClientOpState<Response>> state,
                              std::function<void()> onFallback) {
    if (!loop || impl_->closed.load(std::memory_order_relaxed)) {
        state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::Cancelled));
        return;
    }
    auto req = make_segmented_shared<PendingH3Req>();
    req->method = method;
    req->target = target;
    req->contentType = contentType;
    req->authorization = authorization;
    req->accept = accept;
    req->reqBody = std::move(body);
    req->maxRespBodyBytes = maxResponseBodyBytes;
    req->timeout = timeout;
    req->state = std::move(state);
    req->onFallback = std::move(onFallback);

    PooledString key{BlockMemPool::global()};
    key.append(host);
    key.push_back(':');
    key.appendNumber(port);
    std::shared_ptr<H3ClientSession> session;
    bool isNew = false;
    {
        SmartLock::Guard lock(impl_->mu);
        if (impl_->closed.load()) {
            loop->queueInLoop([req] {
                req->state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::Cancelled));
            });
            return;
        }
        auto it = impl_->sessions.find(key);
        if (it != impl_->sessions.end() && !it->second->closed.load(std::memory_order_relaxed)) {
            session = it->second;
        } else {
            session = make_segmented_shared<H3ClientSession>();
            session->loop = loop;
            session->key = key;
            session->host = host;
            session->port = port;
            session->verifyTls = verifyTls;
            std::weak_ptr<Impl> weakImpl = impl_;
            session->onEvict = [weakImpl, identity = session.get()](std::string_view k) {
                if (auto s = weakImpl.lock()) {
                    SmartLock::Guard g(s->mu);
                    auto it = s->sessions.find(k);
                    if (it != s->sessions.end() && it->second.get() == identity) s->sessions.erase(it);
                }
            };
            impl_->sessions.try_emplace(key, session);
            isNew = true;
        }
    }

    session->loop->queueInLoop([session, req = std::move(req), isNew, connectTimeout]() mutable {
        session->submitRequestOnLoop(std::move(req));
        if (!isNew || session->closed.load()) return;
        if (connectTimeout.count() > 0) {
            const double seconds = std::chrono::duration<double>(connectTimeout).count();
            session->connectTimer = session->loop->runAfter(seconds, [weak = session->weak_from_this()] {
                if (auto s = weak.lock(); s && !s->handshakeReady)
                    s->closeAll(bh_net::ClientError::Timeout);
            });
        }
        const auto& host = session->host;
        if (host.empty() || host.view().find('\0') != std::string_view::npos) {
            session->closeAll(bh_net::ClientError::InvalidArgument);
            return;
        }
        unsigned char addr[16];
        if (inet_pton(AF_INET, host.c_str(), addr) == 1 || inet_pton(AF_INET6, host.c_str(), addr) == 1) {
            if (!session->start(host.view())) session->closeAll(bh_net::ClientError::ConnectFailed);
            return;
        }
        session->resolver = trantor::Resolver::newResolver(session->loop);
        session->resolver->resolve(host.view(), [weak = session->weak_from_this()](const trantor::Resolver::PooledResults& addresses) {
            const auto address = addresses.empty() ? trantor::InetAddress{} : addresses[0];
            if (auto owner = weak.lock()) {
                owner->loop->queueInLoop([owner, address] {
                    if (owner->closed.load()) return;
                    if (address.isUnspecified() ||
                        !owner->start(peerIp(address, BlockMemPool::threadLocal()).view()))
                        owner->closeAll(bh_net::ClientError::ConnectFailed);
                });
            }
        });
    });
}

void Http3ClientPool::close() {
    if (impl_->closed.exchange(true, std::memory_order_acq_rel)) return;
    PooledHashMap<PooledString, std::shared_ptr<H3ClientSession>, PooledStringHash, PooledStringEqual> copy{BlockMemPool::global()};
    {
        SmartLock::Guard lock(impl_->mu);
        copy.swap(impl_->sessions);
    }
    for (auto& [_, s] : copy) {
        if (s && s->loop) {
            s->loop->queueInLoop([s]() { s->closeAll(bh_net::ClientError::Cancelled); });
        }
    }
}

}  // namespace bh_http::detail
