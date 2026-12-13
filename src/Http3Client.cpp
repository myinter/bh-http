#include "Http3Client.hpp"
#include "bh_net/UdpEndpoint.hpp"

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
#include <charconv>
#include <chrono>
#include <cstring>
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

struct H3ClientCall : std::enable_shared_from_this<H3ClientCall> {
    trantor::EventLoop* loop = nullptr;
    std::string host;
    std::uint16_t port = 443;
    std::string method;
    std::string target;
    std::string contentType;
    std::string authorization;
    std::string accept;
    PooledString reqBody{BlockMemPool::global()};
    std::size_t reqBodyOffset = 0;
    bool verifyTls = true;
    std::size_t maxRespBodyBytes = 8 * 1024 * 1024;
    std::shared_ptr<bh_net::ClientOpState<Response>> state;

    SocketFd fd = kInvalidFd;
    std::unique_ptr<trantor::Channel> channel;
    bh_net::UdpPeer localPeer;
    bh_net::UdpPeer remotePeer;

    ngtcp2_crypto_conn_ref connRef{};
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> sslCtx{nullptr, SSL_CTX_free};
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl{nullptr, SSL_free};
    ngtcp2_crypto_ossl_ctx* osslCtx = nullptr;
    ngtcp2_conn* qconn = nullptr;
    nghttp3_conn* h3 = nullptr;

    int64_t reqStreamId = -1;
    Response response;
    PooledString respBody{BlockMemPool::global()};
    trantor::TimerId expiryTimer = 0;
    bool finished = false;
    trantor::TimerId timeoutTimer = 0;
    std::shared_ptr<trantor::Resolver> resolver;

    ~H3ClientCall() { cleanup(); }

    void cleanup() {
        if (timeoutTimer) {
            loop->invalidateTimer(timeoutTimer);
            timeoutTimer = 0;
        }
        if (expiryTimer != 0 && loop) {
            loop->invalidateTimer(expiryTimer);
            expiryTimer = 0;
        }
        if (channel) {
            channel->disableAll();
            channel->remove();
            channel.reset();
        }
        if (qconn && fd != kInvalidFd && ngtcp2_conn_get_tls_native_handle(qconn)) {
            ngtcp2_ccerr error;
            ngtcp2_ccerr_default(&error);
            if (ngtcp2_conn_get_handshake_completed(qconn))
                ngtcp2_ccerr_set_application_error(&error, NGHTTP3_H3_NO_ERROR, nullptr, 0);
            uint8_t packet[1452];
            ngtcp2_path_storage path;
            ngtcp2_path_storage_zero(&path);
            const auto n = ngtcp2_conn_write_connection_close(qconn, &path.path, nullptr,
                packet, sizeof(packet), &error, nowNs());
            if (n > 0) (void)::send(fd, reinterpret_cast<const char*>(packet), static_cast<int>(n), 0);
        }
        if (fd != kInvalidFd) {
            closeFd(fd);
            fd = kInvalidFd;
        }
        if (h3) {
            nghttp3_conn_del(h3);
            h3 = nullptr;
        }
        if (qconn) {
            ngtcp2_conn_del(qconn);
            qconn = nullptr;
        }
        // SSL_free can still call the QUIC record callbacks during a failed handshake.
        if (ssl) SSL_set_app_data(ssl.get(), nullptr);
        ssl.reset();
        if (osslCtx) {
            ngtcp2_crypto_ossl_ctx_del(osslCtx);
            osslCtx = nullptr;
        }
        sslCtx.reset();
    }

    void finishOk() {
        if (finished) return;
        finished = true;
        // The QUIC and channel callbacks still use their objects until they return.
        loop->queueInLoop([self = shared_from_this()] {
            if (!self->respBody.empty()) self->response.setPooledBody(std::move(self->respBody));
            auto st = std::exchange(self->state, nullptr);
            self->cleanup();
            if (st) st->tryComplete(bh_net::ClientResult<Response>::ok(std::move(self->response)));
        });
    }

    void finishError(bh_net::ClientError err) {
        if (finished) return;
        finished = true;
        loop->queueInLoop([self = shared_from_this(), err] {
            auto st = std::exchange(self->state, nullptr);
            self->cleanup();
            if (st) st->tryComplete(bh_net::ClientResult<Response>::fail(err));
        });
    }

    bool setupH3AndSubmitRequest() {
        if (h3) return true;
        nghttp3_callbacks cbs{};
        cbs.acked_stream_data = [](nghttp3_conn*, int64_t, uint64_t, void*, void*) -> int { return 0; };
        cbs.stream_close = [](nghttp3_conn*, int64_t streamId, uint64_t appErr, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (streamId == self->reqStreamId && !self->finished) {
                if (appErr == 0) self->finishOk();
                else self->finishError(bh_net::ClientError::ProtocolError);
            }
            return 0;
        };
        cbs.recv_data = [](nghttp3_conn*, int64_t streamId, const uint8_t* data, size_t len,
                           void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (streamId == self->reqStreamId) {
                if (self->respBody.size() + len > self->maxRespBodyBytes) {
                    return NGHTTP3_ERR_CALLBACK_FAILURE;
                }
                self->respBody.append(std::string_view(reinterpret_cast<const char*>(data), len));
            }
            if (self->qconn) {
                ngtcp2_conn_extend_max_stream_offset(self->qconn, streamId, len);
                ngtcp2_conn_extend_max_offset(self->qconn, len);
            }
            return 0;
        };
        cbs.deferred_consume = [](nghttp3_conn*, int64_t streamId, size_t consumed, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (self->qconn) {
                ngtcp2_conn_extend_max_stream_offset(self->qconn, streamId, consumed);
                ngtcp2_conn_extend_max_offset(self->qconn, consumed);
            }
            return 0;
        };
        cbs.recv_header = [](nghttp3_conn*, int64_t streamId, int32_t, nghttp3_rcbuf* name,
                             nghttp3_rcbuf* value, uint8_t, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (streamId != self->reqStreamId) return 0;
            const auto nb = nghttp3_rcbuf_get_buf(name);
            const auto vb = nghttp3_rcbuf_get_buf(value);
            std::string_view k(reinterpret_cast<const char*>(nb.base), nb.len);
            std::string_view v(reinterpret_cast<const char*>(vb.base), vb.len);
            if (k == ":status") {
                int code = 200;
                std::from_chars(v.data(), v.data() + v.size(), code);
                self->response.setStatus(static_cast<Status>(code));
            } else if (k == "content-type") {
                self->response.setContentType(v);
            } else if (k == "cache-control") {
                self->response.setCacheControl(v);
            } else if (k == "set-cookie") {
                self->response.setRawCookie(v);
            } else if (!k.empty() && k[0] != ':') {
                self->response.addHeader(k, v);
            }
            return 0;
        };
        cbs.end_stream = [](nghttp3_conn*, int64_t streamId, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (streamId == self->reqStreamId) {
                self->finishOk();
            }
            return 0;
        };
        cbs.stop_sending = [](nghttp3_conn*, int64_t streamId, uint64_t appErr, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (self->qconn) ngtcp2_conn_shutdown_stream_read(self->qconn, 0, streamId, appErr);
            return 0;
        };
        cbs.reset_stream = [](nghttp3_conn*, int64_t streamId, uint64_t appErr, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (self->qconn) ngtcp2_conn_shutdown_stream_write(self->qconn, 0, streamId, appErr);
            return 0;
        };

        nghttp3_settings settings{};
        nghttp3_settings_default(&settings);
        settings.max_field_section_size = 65536;
        if (nghttp3_conn_client_new(&h3, &cbs, &settings, nullptr, this) != 0) return false;

        int64_t ctrlId = -1, encId = -1, decId = -1;
        if (ngtcp2_conn_open_uni_stream(qconn, &ctrlId, nullptr) != 0 ||
            nghttp3_conn_bind_control_stream(h3, ctrlId) != 0) return false;
        if (ngtcp2_conn_open_uni_stream(qconn, &encId, nullptr) != 0 ||
            ngtcp2_conn_open_uni_stream(qconn, &decId, nullptr) != 0 ||
            nghttp3_conn_bind_qpack_streams(h3, encId, decId) != 0) return false;

        if (ngtcp2_conn_open_bidi_stream(qconn, &reqStreamId, nullptr) != 0) return false;

        const std::string authority = host + ":" + std::to_string(port);
        auto makeNv = [](std::string_view n, std::string_view v) {
            return nghttp3_nv{const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(n.data())),
                              const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(v.data())),
                              n.size(), v.size(), NGHTTP3_NV_FLAG_NONE};
        };
        std::vector<nghttp3_nv> nva;
        nva.push_back(makeNv(":method", method));
        nva.push_back(makeNv(":scheme", "https"));
        nva.push_back(makeNv(":authority", authority));
        nva.push_back(makeNv(":path", target));
        if (!contentType.empty()) nva.push_back(makeNv("content-type", contentType));
        if (!authorization.empty()) nva.push_back(makeNv("authorization", authorization));
        if (!accept.empty()) nva.push_back(makeNv("accept", accept));

        nghttp3_data_reader dr{};
        nghttp3_data_reader* drPtr = nullptr;
        if (!reqBody.empty()) {
            dr.read_data = [](nghttp3_conn*, int64_t, nghttp3_vec* vec, size_t veccnt,
                              uint32_t* pflags, void* userData, void*) -> nghttp3_ssize {
                auto* self = static_cast<H3ClientCall*>(userData);
                if (veccnt == 0) return 0;
                const std::size_t rem = self->reqBody.size() - self->reqBodyOffset;
                if (rem > 0) {
                    vec[0].base = const_cast<uint8_t*>(
                        reinterpret_cast<const uint8_t*>(self->reqBody.data() + self->reqBodyOffset));
                    vec[0].len = rem;
                    self->reqBodyOffset += rem;
                    *pflags |= NGHTTP3_DATA_FLAG_EOF;
                    return 1;
                }
                *pflags |= NGHTTP3_DATA_FLAG_EOF;
                return 0;
            };
            drPtr = &dr;
        }
        return nghttp3_conn_submit_request(h3, reqStreamId, nva.data(), nva.size(), drPtr, nullptr) == 0;
    }

    void scheduleExpiry() {
        if (!qconn || finished) return;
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
            if (self->finished || !self->qconn) return;
            if (ngtcp2_conn_handle_expiry(self->qconn, nowNs()) != 0) {
                self->finishError(bh_net::ClientError::Timeout);
                return;
            }
            self->writePackets();
        });
    }

    void writePackets() {
        if (!qconn || finished) return;
        std::array<uint8_t, 1452> pktBuf{};
        ngtcp2_path_storage ps{};
        ngtcp2_path_storage_zero(&ps);
        ngtcp2_pkt_info pi{};
        const ngtcp2_tstamp ts = nowNs();

        for (int iter = 0; iter < 64 && !finished && qconn; ++iter) {
            int64_t streamId = -1;
            int fin = 0;
            std::array<nghttp3_vec, 16> vec{};
            nghttp3_ssize sveccnt = 0;

            if (h3 && ngtcp2_conn_get_max_data_left(qconn) > 0) {
                sveccnt = nghttp3_conn_writev_stream(h3, &streamId, &fin, vec.data(), vec.size());
                if (sveccnt < 0) {
                    finishError(bh_net::ClientError::ProtocolError);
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
                finishError(bh_net::ClientError::ProtocolError);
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

    bool start(const std::string& ip) {
        static const int init = ngtcp2_crypto_ossl_init();
        if (init != 0) return false;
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
        if (host == ip) {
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
            auto* self = static_cast<H3ClientCall*>(userData);
            return self->setupH3AndSubmitRequest() ? 0 : NGTCP2_ERR_CALLBACK_FAILURE;
        };
        cbs.recv_stream_data = [](ngtcp2_conn*, uint32_t flags, int64_t streamId, uint64_t,
                                  const uint8_t* data, size_t datalen, void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (!self->h3) return 0;
            const int fin = (flags & NGTCP2_STREAM_DATA_FLAG_FIN) ? 1 : 0;
            const nghttp3_ssize n = nghttp3_conn_read_stream(self->h3, streamId, data, datalen, fin);
            if (n < 0) return NGTCP2_ERR_CALLBACK_FAILURE;
            ngtcp2_conn_extend_max_stream_offset(self->qconn, streamId, n);
            ngtcp2_conn_extend_max_offset(self->qconn, n);
            return 0;
        };
        cbs.acked_stream_data_offset = [](ngtcp2_conn*, int64_t streamId, uint64_t, uint64_t datalen,
                                          void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (self->h3) {
                if (nghttp3_conn_add_ack_offset(self->h3, streamId, datalen) != 0) {
                    return NGTCP2_ERR_CALLBACK_FAILURE;
                }
            }
            return 0;
        };
        cbs.stream_close = [](ngtcp2_conn*, uint32_t, int64_t streamId, uint64_t appErr,
                              void* userData, void*) -> int {
            auto* self = static_cast<H3ClientCall*>(userData);
            if (self->h3) (void)nghttp3_conn_close_stream(self->h3, streamId, appErr);
            return 0;
        };
        cbs.extend_max_local_streams_bidi = [](ngtcp2_conn*, uint64_t, void*) -> int { return 0; };

        ngtcp2_settings settings{};
        ngtcp2_settings_default(&settings);
        settings.initial_ts = nowNs();

        ngtcp2_transport_params params{};
        ngtcp2_transport_params_default(&params);
        params.initial_max_streams_bidi = 16;
        params.initial_max_streams_uni = 16;
        params.initial_max_data = 4 * 1024 * 1024;
        params.initial_max_stream_data_bidi_local = 1024 * 1024;
        params.initial_max_stream_data_bidi_remote = 1024 * 1024;
        params.initial_max_stream_data_uni = 256 * 1024;

        ngtcp2_path path{
            {reinterpret_cast<sockaddr*>(&localPeer.storage), localPeer.length},
            {reinterpret_cast<sockaddr*>(&remotePeer.storage), remotePeer.length},
            nullptr};

        if (ngtcp2_conn_client_new(&qconn, &dcid, &scid, &path, NGTCP2_PROTO_VER_V1,
                                   &cbs, &settings, &params, nullptr, this) != 0) {
            return false;
        }
        connRef.get_conn = [](ngtcp2_crypto_conn_ref* ref) -> ngtcp2_conn* {
            return static_cast<H3ClientCall*>(ref->user_data)->qconn;
        };
        connRef.user_data = this;
        SSL_set_app_data(ssl.get(), &connRef);
        ngtcp2_conn_set_tls_native_handle(qconn, osslCtx);

        channel = std::make_unique<trantor::Channel>(loop, static_cast<int>(fd));
        auto self = shared_from_this();
        channel->setReadCallback([self]() {
            if (self->finished || !self->qconn) return;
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
                const int rv = ngtcp2_conn_read_pkt(
                    self->qconn, &p, &pi, buf.data(), static_cast<size_t>(n), nowNs());
                if (rv != 0) {
                    self->finishError(bh_net::ClientError::ProtocolError);
                    return;
                }
                if (self->finished) return;
            }
            self->writePackets();
        });
        channel->enableReading();

        writePackets();
        return true;
    }
};

}  // namespace

void executeHttp3Request(trantor::EventLoop* loop,
                         std::string host,
                         std::uint16_t port,
                         std::string method,
                         std::string target,
                         std::string contentType,
                         std::string authorization,
                         std::string accept,
                         PooledString body,
                         bool verifyTls,
                         std::size_t maxResponseBodyBytes,
                         std::chrono::milliseconds timeout,
                         std::shared_ptr<bh_net::ClientOpState<Response>> state) {
    if (!loop) {
        state->tryComplete(bh_net::ClientResult<Response>::fail(bh_net::ClientError::InvalidArgument));
        return;
    }
    auto call = std::make_shared<H3ClientCall>();
    call->loop = loop;
    call->host = std::move(host);
    call->port = port;
    call->method = std::move(method);
    call->target = std::move(target);
    call->contentType = std::move(contentType);
    call->authorization = std::move(authorization);
    call->accept = std::move(accept);
    call->reqBody = std::move(body);
    call->verifyTls = verifyTls;
    call->maxRespBodyBytes = maxResponseBodyBytes;
    call->state = std::move(state);

    loop->runInLoop([call, timeout]() {
        const double sec = timeout.count() > 0 ? std::chrono::duration<double>(timeout).count() : 30.0;
        call->timeoutTimer = call->loop->runAfter(sec, [call] {
            call->timeoutTimer = 0;
            call->finishError(bh_net::ClientError::Timeout);
        });
        if (call->host.find('\0') != std::string::npos) {
            call->finishError(bh_net::ClientError::InvalidArgument);
            return;
        }
        unsigned char addr[16];
        if (inet_pton(AF_INET, call->host.c_str(), addr) == 1 ||
            inet_pton(AF_INET6, call->host.c_str(), addr) == 1) {
            if (!call->start(call->host)) call->finishError(bh_net::ClientError::ConnectFailed);
            return;
        }
        call->resolver = trantor::Resolver::newResolver(call->loop);
        call->resolver->resolve(call->host, [weak = std::weak_ptr<H3ClientCall>(call)](const trantor::InetAddress& address) {
            if (auto owner = weak.lock()) {
                owner->loop->queueInLoop([owner, address] {
                    if (owner->finished) return;
                    if (address.isUnspecified() || !owner->start(address.toIp()))
                        owner->finishError(bh_net::ClientError::ConnectFailed);
                });
            }
        });
    });
}

}  // namespace bh_http::detail
