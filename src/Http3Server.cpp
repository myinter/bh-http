#include "Http3Server.hpp"
#include "Exchange.hpp"
#include "FileRead.hpp"
#include "bh_net/ClientTypes.hpp"
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include "ReusableStream.hpp"
#include <nghttp3/nghttp3.h>
#include <ngtcp2/ngtcp2_crypto_ossl.h>
#include <ngtcp2/ngtcp2_crypto.h>
#include "QuicRandom.hpp"
#include <openssl/ssl.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstring>
#include <limits>
#include <unordered_set>
#include <unordered_map>
#include <atomic>
#include <bit>

namespace bh_http {
namespace {
struct Http3Scratch {
    PooledVector<PooledString> names{BlockMemPool::threadLocal()};
    PooledVector<nghttp3_nv> headers{BlockMemPool::threadLocal()};

    void clear() noexcept {
        names.clear();
        headers.clear();
    }
    void trim() noexcept {
        names.clear();
        headers.clear();
        if (names.capacity() > 256) names.shrink_to_fit();
        if (headers.capacity() > 256) headers.shrink_to_fit();
    }
};
constexpr size_t cidSize = 16;
// Keep one warm stream only when the QUIC connection has drained.
constexpr size_t maxReusableStreams = 1;
using detail::QuicResources;
constexpr size_t maxHeaders = 64 * 1024;
constexpr int failure = NGTCP2_ERR_CALLBACK_FAILURE;
constexpr int h3Failure = NGHTTP3_ERR_CALLBACK_FAILURE;

ngtcp2_tstamp now() {
    using namespace std::chrono;
    return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
}

std::string_view keyOf(const ngtcp2_cid& id) noexcept {
    return {reinterpret_cast<const char*>(id.data), id.datalen};
}

struct Session;
struct Listener final : Http3Server {
    trantor::EventLoop* loop;
    const ServerConfig& cfg;
    Dispatch dispatch;
    bh_net::BlockingPool& blocking;
    std::shared_ptr<QuicResources> resources;
    ngtcp2_mem transportMem{resources.get(), QuicResources::allocate, QuicResources::freeBlock,
                           QuicResources::zeroed, QuicResources::resize};
    nghttp3_mem httpMem{resources.get(), QuicResources::allocate, QuicResources::freeBlock,
                        QuicResources::zeroed, QuicResources::resize};
    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> tls{SSL_CTX_new(TLS_server_method()), SSL_CTX_free};
    bh_net::UdpPeer local;
    // Listener 与所有 Session 均创建/销毁在主事件循环线程，路由表与流表使用无锁线程私有池。
    PooledHashMap<PooledString, std::weak_ptr<Session>, PooledStringHash, PooledStringEqual> routes{BlockMemPool::threadLocal()};
    PooledHashMap<std::shared_ptr<Session>, bool> connections{BlockMemPool::threadLocal()};
    bool draining = false;
    bh_net::UdpEndpoint socket;

    Listener(trantor::EventLoop* eventLoop, const ServerConfig& config, Dispatch fn,
             std::shared_ptr<QuicResources> limits, bh_net::BlockingPool& pool);
    ~Listener() override;
    void receive(const bh_net::UdpPeer& peer, std::string_view packet);
    void drain() override;
    bool busy() const override;
};

struct Budget {
    std::atomic<size_t> input, output;
    const size_t maxFileChunk;
    const bool fileReadNoCache;
    std::shared_ptr<QuicResources> resources;
    Budget(const ServerConfig& cfg, std::shared_ptr<QuicResources> limits)
        : input(std::max(cfg.maxBodyBytes, cfg.maxQueuedResponseBytes)), output(cfg.maxQueuedResponseBytes),
          maxFileChunk(std::min({cfg.fileChunkBytes, cfg.maxQueuedResponseBytes, cfg.maxQuicMemoryBytes}) > 1
                           ? std::bit_floor(std::min({cfg.fileChunkBytes, cfg.maxQueuedResponseBytes, cfg.maxQuicMemoryBytes})) : 0), fileReadNoCache(cfg.fileReadNoCache), resources(std::move(limits)) {}
};

struct Stream final : detail::ReusableStream, detail::Exchange, std::enable_shared_from_this<Stream> {
    int64_t id;
    trantor::EventLoop* const loop;
    const std::weak_ptr<Session> owner;
    const std::shared_ptr<Budget> budget;
    size_t responseHeaderBytes = 0;
    size_t reuseCharge = 0;
    using Window = detail::FileWindow<5>;
    std::shared_ptr<Window> window;
    void readFileChunk();
    bool headersDone = false;
    std::atomic<bool> submitted{false};

    Stream(int64_t number, trantor::EventLoop* io, std::weak_ptr<Session> session,
           std::shared_ptr<Budget> limits) : id(number), loop(io), owner(session), budget(limits) {}
    ~Stream() override {
        releaseBudgets();
        if (reuseCharge) budget->resources->release(reuseCharge);
    }
    void releaseBudgets();
    void resetForReuse(int64_t number);
    bool chargeForReuse();
    HttpStreamPtr retain() override { return shared_from_this(); }
    StreamResult sendPreparedResponse() override { return sendResponse(std::move(response)); }
    HttpProtocol protocol() const noexcept override { return HttpProtocol::Http3; }
    uint64_t streamId() const noexcept override { return id; }
    size_t writableBytes() const noexcept override { return 0; }
    StreamResult sendResponse(Response&&) override;
    void reset() override;
};

struct Session : std::enable_shared_from_this<Session> {
    Listener& server;
    std::shared_ptr<Budget> budget;
    PooledHashMap<PooledString, bool, PooledStringHash, PooledStringEqual> ids{BlockMemPool::threadLocal()};
    // Remember partial early HEADERS even if QPACK completes after the handshake.
    PooledHashMap<int64_t, bool> earlyStreams{BlockMemPool::threadLocal()};
    PooledHashMap<int64_t, std::shared_ptr<Stream>> streams{BlockMemPool::threadLocal()};
    PooledVector<std::shared_ptr<Stream>> freeStreams{BlockMemPool::global()};
    PooledString ip{BlockMemPool::global()};
    ngtcp2_crypto_conn_ref ref{};
    ngtcp2_crypto_ossl_ctx* crypto = nullptr;
    SSL* ssl = nullptr;
    ngtcp2_conn* quic = nullptr;
    nghttp3_conn* http = nullptr;
    PooledVector<int64_t> pendingReplies{BlockMemPool::global()};
    bool inCodecCallback = false;
    bool multiplexed = false;
    trantor::TimerId timer = 0;
    ngtcp2_tstamp scheduled = UINT64_MAX;
    bool dead = false;
    bool handshaking = true;
    detail::QuicRandom random;

    explicit Session(Listener& listener)
        : server(listener), budget(make_segmented_shared<Budget>(listener.cfg, listener.resources)),
          random{*listener.resources} {}
    ~Session() {
        if (http) nghttp3_conn_del(http);
        if (quic) ngtcp2_conn_del(quic);
        if (ssl) {
            SSL_set_app_data(ssl, nullptr);
            SSL_free(ssl);
        }
        if (crypto) ngtcp2_crypto_ossl_ctx_del(crypto);
    }

    static Session& get(void* p) { return *static_cast<Session*>(p); }
    Stream* find(int64_t id) {
        auto it = streams.find(id);
        return it == streams.end() ? nullptr : it->second.get();
    }

    bool remember(const ngtcp2_cid& cid) {
        auto key = keyOf(cid);
        if (!server.routes.try_emplace(PooledString(key, BlockMemPool::threadLocal()), weak_from_this()).second)
            return false;
        ids.try_emplace(PooledString(key, BlockMemPool::threadLocal()), true);
        return true;
    }

    void retire() {
        if (dead) return;
        dead = true;
        server.resources->retire(ip.view(), handshaking);
        if (timer) server.loop->invalidateTimer(timer);
        for (auto& [id, stream] : streams) stream->cancel();
        freeStreams.clear();
        pendingReplies.clear();
        for (const auto& [key, unused] : ids) server.routes.erase(key.view());
        server.connections.erase(shared_from_this());
    }

    void consume(int64_t id, size_t bytes) {
        ngtcp2_conn_extend_max_stream_offset(quic, id, bytes);
        ngtcp2_conn_extend_max_offset(quic, bytes);
    }

    int setupHttp() {
        if (http) return 0;
        nghttp3_callbacks cb{};
        cb.acked_stream_data = [](nghttp3_conn* h, int64_t id, uint64_t n, void* p, void*) {
            auto* stream = get(p).find(id);
            if (!stream || !stream->window || stream->cancelled()) return 0;
            auto& w = *stream->window;
            const auto before = w.submitted;
            if (!w.acknowledge(n)) return h3Failure;
            if (w.deferred && w.submitted < before && !w.reading) {
                w.deferred = false;
                if (nghttp3_conn_resume_stream(h, id)) return h3Failure;
            }
            return 0;
        };
        cb.begin_headers = [](nghttp3_conn*, int64_t id, void* p, void*) {
            auto& s = get(p);
            if (s.find(id) != nullptr) return 0; // Trailer HEADERS on an existing stream.
            if (s.server.draining || s.streams.size() >= s.server.cfg.maxQuicStreamsPerConnection) {
                ++s.server.resources->streamRejects;
                ngtcp2_conn_shutdown_stream(s.quic, 0, id, NGHTTP3_H3_REQUEST_REJECTED);
                return 0;
            }
            if (!s.streams.empty() && !s.multiplexed) {
                s.multiplexed = true;
                s.freeStreams.clear();
            }
            std::shared_ptr<Stream> stream;
            if (!s.multiplexed && s.streams.empty() && !s.freeStreams.empty()) {
                stream = std::move(s.freeStreams.back());
                s.freeStreams.pop_back();
                stream->id = id;
            } else {
                stream = make_segmented_shared<Stream>(id, s.server.loop, s.weak_from_this(), s.budget);
            }
            s.streams.emplace(id, std::move(stream));
            return 0;
        };
        cb.recv_header = [](nghttp3_conn*, int64_t id, int32_t, nghttp3_rcbuf* name,
                            nghttp3_rcbuf* value, uint8_t, void* p, void*) {
            auto* stream = get(p).find(id);
            if (!stream || stream->dispatched) return 0;
            auto n = nghttp3_rcbuf_get_buf(name);
            auto v = nghttp3_rcbuf_get_buf(value);
            const size_t charge = n.len + v.len + 32;
            if (charge > maxHeaders - stream->headerBytes ||
                !stream->budget->resources->reserve(charge)) return h3Failure;
            stream->headerBytes += charge;
            if (stream->headersDone) return 0; // Charge trailers against header budget without overwriting request.
            stream->addHeader({reinterpret_cast<char*>(n.base), n.len},
                              {reinterpret_cast<char*>(v.base), v.len}, get(p).server.cfg.maxBodyBytes,
                              get(p).server.cfg.forceHeaderMap);
            return 0;
        };
        cb.end_headers = [](nghttp3_conn*, int64_t id, int, void* p, void*) {
            auto& s = get(p);
            auto* stream = s.find(id);
            if (!stream || stream->headersDone) return 0;
            stream->headersDone = true;
            if (!stream->normalize(s.server.cfg.maxBodyBytes, s.ip, s.server.cfg.forceHeaderMap))
                s.reject(*stream, Status::BadRequest, "Bad Request");
            else if (stream->oversized)
                s.reject(*stream, Status::PayloadTooLarge, "Payload Too Large");
            return 0;
        };
        cb.recv_data = [](nghttp3_conn*, int64_t id, const uint8_t* data, size_t len, void* p, void*) {
            auto& s = get(p);
            s.consume(id, len);
            auto* stream = s.find(id);
            if (!stream || stream->dispatched) return 0;
            if (len > s.server.cfg.maxBodyBytes - stream->received)
                s.reject(*stream, Status::PayloadTooLarge, "Payload Too Large");
            else if (len > s.budget->input.load() || !s.server.resources->reserve(len))
                s.reject(*stream, Status::ServiceUnavailable, "Server busy");
            else {
                s.budget->input.fetch_sub(len);
                stream->received += len;
                stream->request.appendBody({reinterpret_cast<const char*>(data), len});
            }
            return 0;
        };
        cb.deferred_consume = [](nghttp3_conn*, int64_t id, size_t len, void* p, void*) {
            get(p).consume(id, len);
            return 0;
        };
        cb.end_stream = [](nghttp3_conn*, int64_t id, void* p, void*) {
            auto& s = get(p);
            auto* stream = s.find(id);
            if (!stream || stream->dispatched || stream->cancelled()) return 0;
            if (s.random.failed) return h3Failure;
            if (s.earlyStreams.contains(id)) {
                const auto& req = stream->request;
                const auto& paths = s.server.cfg.earlyDataGetPaths;
                if (req.method() != Method::Get || !req.body().empty() ||
                    !req.header("cookie").empty() || !req.header("authorization").empty() ||
                    std::find(paths.begin(), paths.end(), req.path()) == paths.end()) {
                    s.reject(*stream, Status::TooEarly, "Too Early");
                    return 0;
                }
            }
            stream->dispatched = true;
            s.server.dispatch(stream->request, stream->response, *stream);
            return 0;
        };
        cb.stop_sending = [](nghttp3_conn*, int64_t id, uint64_t err, void* p, void*) {
            return ngtcp2_conn_shutdown_stream_read(get(p).quic, 0, id, err) ? h3Failure : 0;
        };
        cb.reset_stream = [](nghttp3_conn*, int64_t id, uint64_t err, void* p, void*) {
            return ngtcp2_conn_shutdown_stream_write(get(p).quic, 0, id, err) ? h3Failure : 0;
        };

        nghttp3_settings opts;
        nghttp3_settings_default(&opts);
        opts.max_field_section_size = maxHeaders;
        if (random.createHttp(&http, cb, opts, &server.httpMem, this)) return failure;
        nghttp3_conn_set_max_client_streams_bidi(http, server.cfg.maxQuicStreamsPerConnection);
        int64_t control, encoder, decoder;
        if (ngtcp2_conn_open_uni_stream(quic, &control, nullptr) ||
            ngtcp2_conn_open_uni_stream(quic, &encoder, nullptr) ||
            ngtcp2_conn_open_uni_stream(quic, &decoder, nullptr) ||
            nghttp3_conn_bind_control_stream(http, control) ||
            nghttp3_conn_bind_qpack_streams(http, encoder, decoder)) return failure;
        return 0;
    }

    void reject(Stream& stream, Status status, std::string_view text) {
        stream.dispatched = true;
        stream.sendResponse(Response::text(status, text));
    }

    bool init(const ngtcp2_pkt_hd& hd, const ngtcp2_path& path) {
        ngtcp2_callbacks cb{};
        cb.recv_client_initial = ngtcp2_crypto_recv_client_initial_cb;
        cb.recv_crypto_data = ngtcp2_crypto_recv_crypto_data_cb;
        cb.encrypt = ngtcp2_crypto_encrypt_cb;
        cb.decrypt = ngtcp2_crypto_decrypt_cb;
        cb.hp_mask = ngtcp2_crypto_hp_mask_cb;
        cb.update_key = ngtcp2_crypto_update_key_cb;
        cb.delete_crypto_aead_ctx = ngtcp2_crypto_delete_crypto_aead_ctx_cb;
        cb.delete_crypto_cipher_ctx = ngtcp2_crypto_delete_crypto_cipher_ctx_cb;
        cb.version_negotiation = ngtcp2_crypto_version_negotiation_cb;
        cb.get_path_challenge_data2 = ngtcp2_crypto_get_path_challenge_data2_cb;
        cb.rand = detail::QuicRandom::transport;
        cb.handshake_completed = [](ngtcp2_conn*, void* p) {
            auto& s = get(p);
            if (s.handshaking) {
                s.handshaking = false;
                s.server.resources->established();
            }
            return 0;
        };
        cb.get_new_connection_id2 = [](ngtcp2_conn*, ngtcp2_cid* cid, ngtcp2_stateless_reset_token* token,
                                        size_t length, void* p) {
            auto& s = get(p);
            return s.random.connectionId(*cid, length, token) && s.remember(*cid) ? 0 : failure;
        };
        cb.remove_connection_id = [](ngtcp2_conn*, const ngtcp2_cid* cid, void* p) {
            auto& s = get(p);
            auto key = keyOf(*cid);
            if (s.ids.erase(key)) s.server.routes.erase(key);
            return 0;
        };
        cb.path_validation = [](ngtcp2_conn*, uint32_t, const ngtcp2_path* path,
                                const ngtcp2_path*, ngtcp2_path_validation_result result, void* p) {
            if (result == NGTCP2_PATH_VALIDATION_RESULT_SUCCESS) {
                bh_net::UdpPeer peer{};
                peer.length = path->remote.addrlen;
                std::memcpy(&peer.storage, path->remote.addr, peer.length);
                auto& s = get(p);
                if (!s.server.resources->migrate(s.server.cfg, s.ip,
                        peer.ip(BlockMemPool::threadLocal()).view())) return failure;
            }
            return 0;
        };
        cb.recv_tx_key = [](ngtcp2_conn*, ngtcp2_encryption_level level, void* p) {
            return level == NGTCP2_ENCRYPTION_LEVEL_1RTT ? get(p).setupHttp() : 0;
        };
        cb.recv_stream_data = [](ngtcp2_conn* c, uint32_t flags, int64_t id, uint64_t,
                                 const uint8_t* data, size_t len, void* p, void*) {
            auto& s = get(p);
            if (!s.http) return failure;
            if ((id & 3) == 0 && (flags & NGTCP2_STREAM_DATA_FLAG_0RTT))
                s.earlyStreams.try_emplace(id, true);
            auto n = nghttp3_conn_read_stream2(s.http, id, data, len, flags & NGTCP2_STREAM_DATA_FLAG_FIN,
                                                ngtcp2_conn_get_timestamp(c));
            if (n < 0) return failure;
            s.consume(id, n);
            return 0;
        };
        cb.acked_stream_data_offset = [](ngtcp2_conn*, int64_t id, uint64_t, uint64_t n, void* p, void*) {
            auto* h = get(p).http;
            return h && nghttp3_conn_add_ack_offset(h, id, n) ? failure : 0;
        };
        cb.extend_max_stream_data = [](ngtcp2_conn*, int64_t id, uint64_t, void* p, void*) {
            auto* h = get(p).http;
            return h && nghttp3_conn_unblock_stream(h, id) ? failure : 0;
        };
        cb.extend_max_remote_streams_bidi = [](ngtcp2_conn*, uint64_t limit, void* p) {
            if (get(p).http) nghttp3_conn_set_max_client_streams_bidi(get(p).http, limit);
            return 0;
        };
        cb.stream_reset = [](ngtcp2_conn*, int64_t id, uint64_t, uint64_t, void* p, void*) {
            auto& s = get(p);
            if (auto* stream = s.find(id)) stream->cancel();
            if (s.http) nghttp3_conn_shutdown_stream_read(s.http, id);
            // A reset before END_STREAM cannot produce an application reply.
            // Close the send half too so the stream slot can be reclaimed.
            if (auto* stream = s.find(id); stream && !stream->dispatched)
                ngtcp2_conn_shutdown_stream_write(s.quic, 0, id, NGHTTP3_H3_REQUEST_CANCELLED);
            return 0;
        };
        cb.recv_stop_sending = [](ngtcp2_conn*, int64_t id, uint64_t, void* p, void*) {
            auto& s = get(p);
            if (auto* stream = s.find(id)) stream->cancel();
            if (s.http) nghttp3_conn_shutdown_stream_write(s.http, id);
            return 0;
        };
        cb.stream_close2 = [](ngtcp2_conn* c, uint32_t flags, int64_t id, uint64_t rx,
                              uint64_t tx, void* p, void*) {
            auto& s = get(p);
            if (s.http) {
                int rc = nghttp3_conn_close_stream2(s.http, flags, id, rx, tx);
                if (rc && rc != NGHTTP3_ERR_STREAM_NOT_FOUND) return failure;
            }
            if (auto* stream = s.find(id); stream && (flags || !stream->submitted)) stream->cancel();
            s.earlyStreams.erase(id);
            if (auto it = s.streams.find(id); it != s.streams.end()) {
                auto stream = std::move(it->second);
                s.streams.erase(it);
                if (!s.dead && !s.server.draining && !s.multiplexed && s.streams.empty() && !stream->escaped() && stream.use_count() == 1 &&
                    s.freeStreams.size() < maxReusableStreams) {
                    stream->resetForReuse(id);
                    if (stream->chargeForReuse()) s.freeStreams.push_back(std::move(stream));
                }
            }
            if ((id & 3) == 0) ngtcp2_conn_extend_max_streams_bidi(c, 1);
            return 0;
        };

        ngtcp2_settings settings;
        ngtcp2_settings_default(&settings);
        settings.initial_ts = now();
        settings.rand_ctx.native_handle = &random;
        settings.handshake_timeout = server.cfg.quicHandshakeTimeoutMs * NGTCP2_MILLISECONDS;
        settings.max_tx_udp_payload_size = 1200;
        settings.no_pmtud = 1;
        ngtcp2_transport_params params;
        ngtcp2_transport_params_default(&params);
        params.original_dcid = hd.dcid;
        params.original_dcid_present = 1;
        params.initial_max_streams_bidi = server.cfg.maxQuicStreamsPerConnection;
        params.initial_max_streams_uni = 3;
        params.initial_max_stream_data_bidi_remote = 256 * 1024;
        params.initial_max_stream_data_uni = 64 * 1024;
        params.initial_max_data = 1024 * 1024;
        params.max_idle_timeout = server.cfg.idleTimeoutSeconds * NGTCP2_SECONDS;
        params.active_connection_id_limit = 4;
        params.disable_active_migration = !server.cfg.allowQuicMigration;
        ngtcp2_cid local{};
        if (!random.connectionId(local, cidSize, nullptr)) return false;
        if (!remember(hd.dcid) || !remember(local) ||
            ngtcp2_conn_server_new(&quic, &hd.scid, &local, &path, hd.version,
                                   &cb, &settings, &params, &server.transportMem, this) || random.failed) return false;
        ref.get_conn = [](ngtcp2_crypto_conn_ref* r) { return get(r->user_data).quic; };
        ref.user_data = this;
        ssl = SSL_new(server.tls.get());
        if (!ssl || ngtcp2_crypto_ossl_ctx_new(&crypto, ssl) ||
            ngtcp2_crypto_ossl_configure_server_session(ssl)) return false;
        SSL_set_app_data(ssl, &ref);
        SSL_set_accept_state(ssl);
        if (!server.cfg.earlyDataGetPaths.empty() && !SSL_set_quic_tls_early_data_enabled(ssl, 1))
            return false;
        ngtcp2_conn_set_tls_native_handle(quic, crypto);
        return true;
    }

    void reply(Stream& stream, bool flushNow = true) {
        if (dead || stream.cancelled() || find(stream.id) != &stream) return;
        if (stream.response.fileSize() && stream.method != "HEAD" && !stream.window) {
            stream.window = make_segmented_shared<Stream::Window>();
            return stream.readFileChunk();
        }
        auto lease = ThreadScratch<Http3Scratch>::acquire();
        auto& scratch = lease.get();
        char status[32], length[32];
        scratch.headers.reserve(stream.response.extraHeaders().size() + 9);
        auto add = [&](std::string_view key, std::string_view val) {
            scratch.headers.push_back({reinterpret_cast<uint8_t*>(const_cast<char*>(key.data())),
                                       reinterpret_cast<uint8_t*>(const_cast<char*>(val.data())),
                                       key.size(), val.size(), static_cast<uint8_t>(
                                           key == "set-cookie" ? NGHTTP3_NV_FLAG_NEVER_INDEX
                                                               : NGHTTP3_NV_FLAG_NONE)});
        };
        stream.responseHeaders(server.cfg.allowedOrigin, scratch.names, status, length, add);
        // ngtcp2 can retransmit these bytes until stream_close2. Keep the
        // response owner in streams even after nghttp3 has emitted FIN.
        nghttp3_data_reader reader{};
        reader.read_data = [](nghttp3_conn*, int64_t id, nghttp3_vec* vec, size_t,
                              uint32_t* flags, void* p, void*) -> nghttp3_ssize {
            auto* stream = get(p).find(id);
            if (!stream) return h3Failure;
            if (stream->response.fileSize()) {
                auto& w = *stream->window;
                if (w.submitted == 4 || w.submitted == w.ready) {
                    w.deferred = true;
                    if (w.submitted < 4) stream->readFileChunk();
                    return NGHTTP3_ERR_WOULDBLOCK;
                }
                auto& block = w.blocks[w.submitted++];
                vec[0].base = reinterpret_cast<uint8_t*>(block.data());
                vec[0].len = block.size();
                if (w.loaded == stream->response.fileSize() && w.submitted == w.ready)
                    *flags |= NGHTTP3_DATA_FLAG_EOF;
                else if (ngtcp2_conn_get_max_data_left(get(p).quic) &&
                         ngtcp2_conn_get_max_stream_data_left(get(p).quic, id))
                    stream->readFileChunk();
                return 1;
            }
            auto body = stream->response.body();
            vec[0].base = reinterpret_cast<uint8_t*>(const_cast<char*>(body.data()));
            vec[0].len = body.size();
            *flags |= NGHTTP3_DATA_FLAG_EOF;
            return 1;
        };
        const bool noBody = stream.method == "HEAD" || (stream.response.body().empty() && !stream.response.fileSize());
        if (nghttp3_conn_submit_response(http, stream.id, scratch.headers.data(),
                                         scratch.headers.size(),
                                         noBody ? nullptr : &reader)) return stream.reset();
        if (flushNow) flush();
    }

    void submitPending() {
        for (auto id : pendingReplies)
            if (auto* stream = find(id)) reply(*stream, false);
        pendingReplies.clear();
    }

    void send(const ngtcp2_path& path, const uint8_t* buf, size_t len) {
        bh_net::UdpPeer peer{};
        peer.length = path.remote.addrlen;
        std::memcpy(&peer.storage, path.remote.addr, peer.length);
        server.socket.sendTo(peer, {reinterpret_cast<const char*>(buf), len});
    }

    void schedule(ngtcp2_tstamp deadline) {
        if (scheduled <= deadline) return;
        if (timer) server.loop->invalidateTimer(timer);
        scheduled = deadline;
        auto ts = now();
        double delay = deadline > ts ? double(deadline - ts) / NGTCP2_SECONDS : 0;
        timer = server.loop->runAfter(std::max(0.001, delay), [weak = weak_from_this()] {
            auto s = weak.lock();
            if (!s || s->dead) return;
            s->timer = 0;
            s->scheduled = UINT64_MAX;
            auto ts = now();
            if (ts >= ngtcp2_conn_get_expiry2(s->quic)) {
                const int rc = ngtcp2_conn_handle_expiry(s->quic, ts);
                if (rc == NGTCP2_ERR_HANDSHAKE_TIMEOUT) ++s->server.resources->timedOut;
                if (rc || s->random.failed) return s->retire();
            }
            s->flush();
        });
    }

    void flush() {
        if (dead) return;
        if (random.failed) return retire();
        const auto ts = now();
        auto quantum = ngtcp2_conn_get_send_quantum2(quic);
        size_t sent = 0;
        uint8_t packet[1200];
        for (unsigned i = 0; i < 128; ++i) {
            ngtcp2_path_storage path;
            ngtcp2_path_storage_zero(&path);
            ngtcp2_pkt_info pi{};
            int64_t id = -1;
            int fin = 0;
            nghttp3_vec src[16];
            ngtcp2_vec data[16];
            nghttp3_ssize count = 0;
            if (http && ngtcp2_conn_get_max_data_left2(quic)) {
                count = nghttp3_conn_writev_stream(http, &id, &fin, src, 16);
                if (count < 0) return retire();
                for (int j = 0; j < count; ++j) data[j] = {src[j].base, src[j].len};
            }
            ngtcp2_ssize used = -1;
            auto len = ngtcp2_conn_writev_stream(quic, &path.path, &pi, packet, sizeof(packet),
                &used, fin ? NGTCP2_WRITE_STREAM_FLAG_FIN : 0, id, data, count, ts);
            if (random.failed) return retire();
            if (len == NGTCP2_ERR_STREAM_DATA_BLOCKED) {
                nghttp3_conn_block_stream(http, id);
                continue;
            }
            if (len == NGTCP2_ERR_STREAM_SHUT_WR || len == NGTCP2_ERR_STREAM_NOT_FOUND) {
                nghttp3_conn_shutdown_stream_write(http, id);
                continue;
            }
            if (len < 0) return retire();
            if (used >= 0 && id >= 0 && nghttp3_conn_add_write_offset(http, id, used)) return retire();
            if (!len) break;
            send(path.path, packet, len);
            sent += len;
            if (sent >= quantum) break;
        }
        ngtcp2_conn_update_pkt_tx_time(quic, ts);
        schedule(ngtcp2_conn_get_expiry2(quic));
    }

    void close() {
        ngtcp2_ccerr error;
        ngtcp2_ccerr_default(&error);
        ngtcp2_ccerr_set_application_error(&error, NGHTTP3_H3_NO_ERROR, nullptr, 0);
        uint8_t packet[1200];
        ngtcp2_path_storage path;
        ngtcp2_path_storage_zero(&path);
        auto n = ngtcp2_conn_write_connection_close(quic, &path.path, nullptr, packet,
                                                    sizeof(packet), &error, now());
        if (n > 0 && !random.failed) send(path.path, packet, n);
        retire();
    }
};

void Stream::readFileChunk() {
    auto peer = owner.lock();
    auto& w = *window;
    if (!peer || peer->dead || w.reading || cancelled() || w.loaded >= response.fileSize()) return;
    auto* eventLoop = loop;
    const auto remaining = response.fileSize() - w.loaded;
    const auto count = std::min(budget->maxFileChunk, remaining);
    // The first slot was charged by sendResponse. Retain each additional
    // charge until stream destruction, including queued and cancelled reads.
    if (!w.acquireSlot([&] {
        const auto charge = std::max(BlockMemPool::global().minBlockSize(), std::bit_ceil(count));
        auto& available = budget->output;
        auto free = available.load();
        do {
            if (charge > free) return false;
        } while (!available.compare_exchange_weak(free, free - charge));
        if (!budget->resources->reserve(charge)) {
            available.fetch_add(charge);
            return false;
        }
        reserved += charge;
        return true;
    })) return;

    const auto offset = response.fileOffset() + w.loaded;
    const auto slot = w.ready;
    auto self = shared_from_this();
    const bool noCache = budget->fileReadNoCache;
    w.reading = true;
    auto complete = [self, slot, count](Status error) {
        if (self->cancelled()) return;
        auto peer = self->owner.lock();
        if (!peer || peer->dead || peer->find(self->id) != self.get()) return;
        auto& w = *self->window;
        w.reading = false;
        const bool first = !w.loaded;
        if (error != Status::Ok) {
            if (!first) return self->reset();
            self->response = Response::text(error, "");
            return peer->reply(*self);
        }
        // Consumption may have advanced while this slot was being filled.
        if (slot != w.ready) std::swap(w.blocks[slot], w.blocks[w.ready]);
        ++w.ready;
        w.loaded += count;
        if (first) return peer->reply(*self);
        if (!w.deferred) return;
        w.deferred = false;
        if (nghttp3_conn_resume_stream(peer->http, self->id)) return self->reset();
        peer->flush();
    };
    const bool queued = peer->server.blocking.enqueue([self, eventLoop, complete, slot, offset, count, remaining, noCache] {
        if (self->cancelled()) return;
        bool ok = false;
        try {
            auto& w = *self->window;
            ok = w.file.read(self->response.filePath(), offset, count, noCache, w.blocks[slot], remaining);
        } catch (...) { ok = false; }
        eventLoop->queueInLoop([complete, ok] { complete(ok ? Status::Ok : Status::InternalServerError); });
    });
    if (!queued) eventLoop->queueInLoop([complete] { complete(Status::ServiceUnavailable); });
}

void Stream::releaseBudgets() {
    budget->resources->release(received + reserved + headerBytes + responseHeaderBytes);
    budget->input.fetch_add(received);
    budget->output.fetch_add(reserved);
    received = reserved = headerBytes = responseHeaderBytes = 0;
}

void Stream::resetForReuse(int64_t number) {
    releaseBudgets();
    detail::ReusableStream::resetForReuse();
    window.reset();
    detail::Exchange::resetForReuse();
    headersDone = false;
    submitted.store(false, std::memory_order_relaxed);
    id = number;
}

bool Stream::chargeForReuse() {
    // Charge retained storage for the whole lifetime of a recycled stream.
    // Do not pin large buffers or consume the QUIC budget for an idle slot
    // when the connection is under memory pressure.
    constexpr size_t maxRetained = 32 * 1024;
    const size_t charge = sizeof(Stream) + 128 + detail::Exchange::retainedStorageBytes();
    if (charge > maxRetained) return false;
    if (charge > reuseCharge && !budget->resources->reserve(charge - reuseCharge, false)) return false;
    if (charge < reuseCharge) budget->resources->release(reuseCharge - charge);
    reuseCharge = charge;
    return true;
}

StreamResult Stream::sendResponse(Response&& value) {
    if (!value.permitsBody()) value.setBody({});
    const auto maxOffset = static_cast<std::uintmax_t>(std::numeric_limits<std::streamoff>::max());
    if (value.fileSize() &&
        (value.fileOffset() > maxOffset || value.fileSize() > maxOffset - value.fileOffset()))
        value = Response::text(Status::InternalServerError, "Invalid file range");
    if (cancelled() || submitted.exchange(true)) return StreamResult::Closed;
    if (value.fileSize() && method != "HEAD" && !budget->maxFileChunk) {
        loop->queueInLoop([self = shared_from_this()] { self->reset(); });
        return StreamResult::Closed;
    }
    const size_t window = value.fileSize() && method != "HEAD"
        ? std::max(BlockMemPool::global().minBlockSize(), std::bit_ceil(std::min(value.fileSize(), budget->maxFileChunk))) : 0;
    const size_t bytes = value.queuedBytes(method != "HEAD") + window;
    auto left = budget->output.load();
    do {
        if (bytes > left) {
            loop->queueInLoop([self = shared_from_this()] { self->reset(); });
            return StreamResult::Closed;
        }
    } while (!budget->output.compare_exchange_weak(left, left - bytes));
    // Reserve before queueing or loading a file. Keep the charge through
    // retransmission and until all worker references have been released.
    if (!budget->resources->reserve(bytes)) {
        budget->output.fetch_add(bytes);
        loop->queueInLoop([self = shared_from_this()] { self->reset(); });
        return StreamResult::Closed;
    }
    responseHeaderBytes = 0;
    reserved = bytes;
    if (&value != &response) response = std::move(value);
    if (loop->isInLoopThread()) {
        if (auto session = owner.lock(); session && !escaped() && !session->multiplexed &&
            session->inCodecCallback && session->streams.size() == 1) {
            session->pendingReplies.push_back(id);
            return StreamResult::Accepted;
        }
    }
    loop->queueInLoop([self = shared_from_this()] {
        if (auto session = self->owner.lock()) session->reply(*self);
    });
    return StreamResult::Accepted;
}

void Stream::reset() {
    if (auto s = owner.lock(); s && !s->dead && s->find(id) == this) {
        cancel();
        nghttp3_conn_shutdown_stream_write(s->http, id);
        ngtcp2_conn_shutdown_stream(s->quic, 0, id, NGHTTP3_H3_REQUEST_CANCELLED);
        s->flush();
    }
}

Listener::Listener(trantor::EventLoop* eventLoop, const ServerConfig& config, Dispatch fn,
                       std::shared_ptr<QuicResources> limits, bh_net::BlockingPool& pool)
    : loop(eventLoop), cfg(config), dispatch(std::move(fn)), blocking(pool), resources(std::move(limits)),
      socket(loop, cfg.host, cfg.port, {.onDatagram = [this](auto&, const auto& peer, auto data) {
          receive(peer, data);
      }}) {
    static const int init = ngtcp2_crypto_ossl_init();
    if (init || !tls || !SSL_CTX_set_min_proto_version(tls.get(), TLS1_3_VERSION) ||
        !SSL_CTX_use_certificate_chain_file(tls.get(), cfg.tlsCertPath.c_str()) ||
        !SSL_CTX_use_PrivateKey_file(tls.get(), cfg.tlsKeyPath.c_str(), SSL_FILETYPE_PEM) ||
        !SSL_CTX_check_private_key(tls.get())) throw std::runtime_error("HTTP/3 TLS initialization failed");
    if (!cfg.earlyDataGetPaths.empty()) {
        static constexpr unsigned char context[] = "bh_http/h3";
        // Keep OpenSSL's single-use anti-replay cache. Tickets are local to
        // this listener and expire on restart or configuration changes.
        if (!SSL_CTX_set_session_id_context(tls.get(), context, sizeof(context) - 1) ||
            !SSL_CTX_set_max_early_data(tls.get(), UINT32_MAX))
            throw std::runtime_error("Unable to enable QUIC early data");
        SSL_CTX_set_timeout(tls.get(), 600);
        SSL_CTX_sess_set_cache_size(tls.get(), 4096);
    }
    SSL_CTX_set_alpn_select_cb(tls.get(), [](SSL*, const unsigned char** out, unsigned char* len,
                                             const unsigned char* in, unsigned int size, void*) -> int {
        for (unsigned int i = 0; i < size;) {
            auto n = in[i++];
            if (n > size - i) break;
            if (n == 2 && std::memcmp(in + i, "h3", 2) == 0) {
                *out = in + i;
                *len = 2;
                return SSL_TLSEXT_ERR_OK;
            }
            i += n;
        }
        return SSL_TLSEXT_ERR_ALERT_FATAL;
    }, nullptr);
    local = bh_net::UdpPeer::fromIpPort(cfg.host, cfg.port);
    socket.start();
}

void Listener::receive(const bh_net::UdpPeer& peer, std::string_view packet) {
    auto* bytes = reinterpret_cast<const uint8_t*>(packet.data());
    ngtcp2_version_cid header{};
    if (ngtcp2_pkt_decode_version_cid(&header, bytes, packet.size(), cidSize)) return;
    auto addr = peer.storage;
    ngtcp2_path path{{reinterpret_cast<sockaddr*>(&local.storage), local.length},
                     {reinterpret_cast<sockaddr*>(&addr), peer.length}, nullptr};
    std::shared_ptr<Session> session;
    auto it = routes.find(std::string_view(reinterpret_cast<const char*>(header.dcid), header.dcidlen));
    if (it != routes.end()) session = it->second.lock();
    if (!session) {
        if (draining) return;
        ngtcp2_pkt_hd hd{};
        if (ngtcp2_accept(&hd, bytes, packet.size())) return;
        auto ip = peer.ip(BlockMemPool::threadLocal());
        if (!resources->admit(cfg, ip.view())) return;
        session = make_segmented_shared<Session>(*this);
        session->ip = std::move(ip);
        if (!session->init(hd, path)) return session->retire();
        connections.try_emplace(session, true);
    }
    ngtcp2_pkt_info pi{};
    int rc;
    {
        struct CallbackScope {
            bool& active;
            explicit CallbackScope(bool& flag) : active(flag) { active = true; }
            ~CallbackScope() { active = false; }
        } scope(session->inCodecCallback);
        rc = ngtcp2_conn_read_pkt(session->quic, &path, &pi, bytes, packet.size(), now());
    }
    if (rc == NGTCP2_ERR_HANDSHAKE_TIMEOUT) ++resources->timedOut;
    if (rc || session->random.failed) return session->retire();
    session->submitPending();
    session->flush();
}

void Listener::drain() {
    draining = true;
    auto active = connections;
    for (auto& [s, unused] : active) {
        if (!s->http) continue;
        nghttp3_conn_shutdown(s->http);
        s->flush();
    }
}

bool Listener::busy() const {
    for (const auto& [s, unused] : connections) if (!s->streams.empty()) return true;
    return false;
}

Listener::~Listener() {
    while (!connections.empty()) {
        auto session = connections.begin()->first;
        session->close();
    }
    socket.stop();
}
} // namespace

std::shared_ptr<Http3Server> Http3Server::start(trantor::EventLoop* loop, const ServerConfig& cfg, Dispatch fn,
                                                  std::shared_ptr<QuicResources> limits, bh_net::BlockingPool& pool) {
    return make_segmented_shared<Listener>(loop, cfg, std::move(fn), std::move(limits), pool);
}
} // namespace bh_http
