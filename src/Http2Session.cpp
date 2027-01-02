#include "ProtocolMemory.hpp"
#include "PeerAddress.hpp"
#include "Http2Session.hpp"
#include "Exchange.hpp"
#include "FileRead.hpp"
#include "ReusableStream.hpp"
#include "bh_http/Server.hpp"
#include "bh_net/ClientTypes.hpp"
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/net/EventLoop.h>
#include <nghttp2/nghttp2.h>
#include <algorithm>
#include <atomic>
#include <bit>
#include <charconv>
#include <cstring>
#include <fstream>
#include <limits>
#include <unordered_map>

namespace bh_http {
namespace {
struct Http2Scratch {
    PooledVector<PooledString> names{BlockMemPool::threadLocal()};
    PooledVector<nghttp2_nv> headers{BlockMemPool::threadLocal()};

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
constexpr uint32_t maxHeaders = 64 * 1024;
constexpr uint32_t maxStreams = 128;
constexpr size_t maxReusableStreams = 8;
struct Session;

struct Stream final : detail::ReusableStream, detail::Exchange, std::enable_shared_from_this<Stream> {
    std::weak_ptr<Session> session;
    int32_t id;
    std::atomic<bool> submitted{false};
    size_t offset = 0;
    using Window = detail::FileWindow<2>;
    std::shared_ptr<Window> window;
    void readFileChunk();
    Stream(std::weak_ptr<Session> owner, int32_t number) : session(owner), id(number) {}
    ~Stream() override;
    void releaseBudgets();
    void resetForReuse(int32_t number);
    HttpStreamPtr retain() override { return shared_from_this(); }
    StreamResult sendPreparedResponse() override { return sendResponse(std::move(response)); }
    HttpProtocol protocol() const noexcept override { return HttpProtocol::Http2; }
    uint64_t streamId() const noexcept override { return id; }
    size_t writableBytes() const noexcept override { return 0; }
    StreamResult sendResponse(Response&&) override;
    void reset() override;
};

struct Session final : Http2Session, std::enable_shared_from_this<Session> {
    std::weak_ptr<trantor::TcpConnection> connection;
    const size_t maxBody, maxFileChunk;
    const bool forceHeaderMap, fileReadNoCache;
    const PooledString allowedOrigin, altSvc, remoteIp;
    DispatchRequest dispatch;
    bh_net::BlockingPool& blocking;
    std::atomic<size_t> available;
    std::atomic<size_t> inputAvailable;
    PooledHashMap<int32_t, std::shared_ptr<Stream>> streams{BlockMemPool::global()};
    PooledVector<std::shared_ptr<Stream>> freeStreams{BlockMemPool::global()};
    std::unique_ptr<nghttp2_session, decltype(&nghttp2_session_del)> codec{nullptr, nghttp2_session_del};
    PooledVector<int32_t> pendingReplies{BlockMemPool::global()};
    bool inCodecCallback = false;
    bool multiplexed = false;
    bool draining = false, closed = false;
    int32_t lastAccepted = 0;

    Session(const trantor::TcpConnectionPtr& conn, const ServerConfig& cfg, DispatchRequest fn, bh_net::BlockingPool& pool)
        : connection(conn), maxBody(cfg.maxBodyBytes), maxFileChunk(std::min(cfg.fileChunkBytes, cfg.maxQueuedResponseBytes) > 1 ? std::bit_floor(std::min(cfg.fileChunkBytes, cfg.maxQueuedResponseBytes)) : 0), forceHeaderMap(cfg.forceHeaderMap), fileReadNoCache(cfg.fileReadNoCache),
          allowedOrigin(cfg.allowedOrigin, BlockMemPool::global()),
          altSvc(detail::altSvc(cfg)),
          remoteIp(conn ? detail::peerIp(conn->peerAddr(), BlockMemPool::global()) : PooledString{BlockMemPool::global()}),
          dispatch(std::move(fn)), blocking(pool), available(cfg.maxQueuedResponseBytes),
          inputAvailable(std::max(cfg.maxBodyBytes, cfg.maxQueuedResponseBytes)) {}

    Stream* find(int32_t id) {
        auto it = streams.find(id);
        return it == streams.end() ? nullptr : it->second.get();
    }

    static int begin(nghttp2_session* h, const nghttp2_frame* f, void* ptr) {
        auto& self = *static_cast<Session*>(ptr);
        if (f->headers.cat != NGHTTP2_HCAT_REQUEST) return 0;
        const auto id = f->hd.stream_id;
        if (self.draining || self.streams.size() >= maxStreams) {
            nghttp2_submit_rst_stream(h, 0, id, NGHTTP2_REFUSED_STREAM);
            return NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE;
        }
        // Multiplexed workloads showed worse tail latency with recycling.
        // Once streams overlap, keep the connection on the independent path.
        if (!self.streams.empty() && !self.multiplexed) {
            self.multiplexed = true;
            self.freeStreams.clear();
        }
        std::shared_ptr<Stream> stream;
        if (!self.multiplexed && !self.freeStreams.empty()) {
            stream = std::move(self.freeStreams.back());
            self.freeStreams.pop_back();
            stream->id = id;
        } else {
            stream = make_segmented_shared<Stream>(self.weak_from_this(), id);
        }
        self.streams.emplace(id, std::move(stream));
        return 0;
    }

    static int header(nghttp2_session*, const nghttp2_frame* f, const uint8_t* name, size_t n,
                      const uint8_t* value, size_t len, uint8_t, void* ptr) {
        auto& self = *static_cast<Session*>(ptr);
        auto* s = self.find(f->hd.stream_id);
        if (!s || (s->headerBytes += n + len + 32) > maxHeaders)
            return NGHTTP2_ERR_TEMPORAL_CALLBACK_FAILURE;
        if (f->headers.cat != NGHTTP2_HCAT_REQUEST) return 0; // never override auth with trailers
        s->addHeader({reinterpret_cast<const char*>(name), n},
                     {reinterpret_cast<const char*>(value), len}, self.maxBody, self.forceHeaderMap);
        return 0;
    }

    static int data(nghttp2_session*, uint8_t, int32_t id, const uint8_t* bytes, size_t len, void* ptr) {
        auto& self = *static_cast<Session*>(ptr);
        auto* s = self.find(id);
        if (!s || s->dispatched || s->oversized || s->overloaded) return 0;
        if (len > self.maxBody - s->request.body().size()) s->oversized = true;
        else if (len > self.inputAvailable.load()) s->overloaded = true;
        else {
            self.inputAvailable.fetch_sub(len);
            s->received += len;
            s->request.appendBody(std::string_view(reinterpret_cast<const char*>(bytes), len));
        }
        return 0;
    }

    static int frame(nghttp2_session*, const nghttp2_frame* f, void* ptr) {
        if (f->hd.type != NGHTTP2_HEADERS && f->hd.type != NGHTTP2_DATA) return 0;
        auto& self = *static_cast<Session*>(ptr);
        auto* s = self.find(f->hd.stream_id);
        if (!s || s->dispatched || self.draining) return 0;
        const bool initial = f->hd.type == NGHTTP2_HEADERS && f->headers.cat == NGHTTP2_HCAT_REQUEST;
        auto conn = self.connection.lock();
        if (initial && (!conn || !s->normalize(self.maxBody, self.remoteIp, self.forceHeaderMap))) {
            s->dispatched = true;
            s->sendResponse(Response::text(Status::BadRequest, "Bad Request"));
        } else if (s->overloaded) {
            s->dispatched = true;
            s->sendResponse(Response::text(Status::ServiceUnavailable, "Server busy"));
        } else if (s->oversized) {
            s->dispatched = true;
            s->sendResponse(Response::text(Status::PayloadTooLarge, "Payload Too Large"));
        } else if (f->hd.flags & NGHTTP2_FLAG_END_STREAM) {
            s->dispatched = true;
            self.lastAccepted = std::max(self.lastAccepted, s->id);
            self.dispatch(s->request, s->response, *s);
        }
        return 0;
    }

    static int closeStream(nghttp2_session*, int32_t id, uint32_t error, void* ptr) {
        auto& self = *static_cast<Session*>(ptr);
        if (auto it = self.streams.find(id); it != self.streams.end()) {
            auto stream = std::move(it->second);
            self.streams.erase(it);
            if (error != NGHTTP2_NO_ERROR || !stream->submitted) stream->cancel();
            if (!self.closed && !self.draining && !self.multiplexed && !stream->escaped() && stream.use_count() == 1 &&
                self.freeStreams.size() < maxReusableStreams) {
                stream->resetForReuse(id);
                if (sizeof(Stream) + stream->retainedStorageBytes() <= 32 * 1024)
                    self.freeStreams.push_back(std::move(stream));
            }
        }
        return 0;
    }

    static nghttp2_ssize readBody(nghttp2_session* codecPtr, int32_t, uint8_t* out, size_t len,
                                  uint32_t* flags, nghttp2_data_source* source, void*) {
        auto& s = *static_cast<Stream*>(source->ptr);
        if (s.response.fileSize()) {
            auto& w = *s.window;
            if (!w.ready) {
                w.deferred = true;
                s.readFileChunk();
                return NGHTTP2_ERR_DEFERRED;
            }
            auto& block = w.blocks[0];
            if (nghttp2_session_get_remote_window_size(codecPtr) > 0 &&
                nghttp2_session_get_stream_remote_window_size(codecPtr, s.id) > 0)
                s.readFileChunk();
            const auto count = std::min(len, block.size() - w.consumed);
            std::memcpy(out, block.data() + w.consumed, count);
            w.submitted = 1;
            w.acknowledge(count);
            if (!w.ready && w.loaded == s.response.fileSize()) *flags |= NGHTTP2_DATA_FLAG_EOF;
            return static_cast<nghttp2_ssize>(count);
        }
        auto body = s.response.body().substr(s.offset);
        const auto count = std::min(len, body.size());
        std::memcpy(out, body.data(), count);
        s.offset += count;
        if (count == body.size()) *flags |= NGHTTP2_DATA_FLAG_EOF;
        return static_cast<nghttp2_ssize>(count);
    }

    void reply(Stream& s, bool flushNow = true) {
        if (closed || find(s.id) != &s || s.cancelled()) return;
        const auto& r = s.response;
        if (s.response.fileSize() && s.method != "HEAD" && !s.window) {
            s.window = make_segmented_shared<Stream::Window>();
            return s.readFileChunk();
        }
        auto lease = ThreadScratch<Http2Scratch>::acquire();
        auto& scratch = lease.get();
        char status[32], length[32];
        scratch.headers.reserve(s.response.extraHeaders().size() + 9);
        auto add = [&](std::string_view key, std::string_view val) {
            scratch.headers.push_back({reinterpret_cast<uint8_t*>(const_cast<char*>(key.data())),
                                       reinterpret_cast<uint8_t*>(const_cast<char*>(val.data())),
                                       key.size(), val.size(), static_cast<uint8_t>(
                                           key == "set-cookie" ? NGHTTP2_NV_FLAG_NO_INDEX
                                                               : NGHTTP2_NV_FLAG_NONE)});
        };
        s.responseHeaders(allowedOrigin, scratch.names, status, length, add);
        if (!altSvc.empty()) add("alt-svc", altSvc);
        nghttp2_data_provider2 provider{};
        provider.source.ptr = &s;
        provider.read_callback = readBody;
        if (nghttp2_submit_response2(codec.get(), s.id, scratch.headers.data(),
                                    scratch.headers.size(),
                                    (r.body().empty() && !r.fileSize()) || s.method == "HEAD" ? nullptr : &provider) < 0)
            nghttp2_submit_rst_stream(codec.get(), 0, s.id, NGHTTP2_INTERNAL_ERROR);
        if (flushNow) flush();
    }

    bool init() {
        nghttp2_session_callbacks* raw = nullptr;
        if (nghttp2_session_callbacks_new(&raw)) return false;
        std::unique_ptr<nghttp2_session_callbacks, decltype(&nghttp2_session_callbacks_del)>
            callbacks(raw, nghttp2_session_callbacks_del);
        nghttp2_session_callbacks_set_on_begin_headers_callback(raw, begin);
        nghttp2_session_callbacks_set_on_header_callback(raw, header);
        nghttp2_session_callbacks_set_on_frame_recv_callback(raw, frame);
        nghttp2_session_callbacks_set_on_data_chunk_recv_callback(raw, data);
        nghttp2_session_callbacks_set_on_stream_close_callback(raw, closeStream);
        nghttp2_session* h = nullptr;
        nghttp2_mem memory{nullptr, detail::protocolAllocate, detail::protocolFree,
                           detail::protocolCalloc, detail::protocolResize};
        if (nghttp2_session_server_new3(&h, raw, this, nullptr, &memory)) return false;
        codec.reset(h);
        const nghttp2_settings_entry settings[] = {
            {NGHTTP2_SETTINGS_MAX_CONCURRENT_STREAMS, maxStreams},
            {NGHTTP2_SETTINGS_MAX_HEADER_LIST_SIZE, maxHeaders}};
        return nghttp2_submit_settings(h, 0, settings, 2) == 0;
    }

    void receive(trantor::MsgBuffer& buf) override {
        while (!closed && buf.readableBytes()) {
            struct CallbackScope {
                bool& active;
                explicit CallbackScope(bool& flag) : active(flag) { active = true; }
                ~CallbackScope() { active = false; }
            };
            nghttp2_ssize n;
            {
                CallbackScope scope(inCodecCallback);
                n = nghttp2_session_mem_recv2(codec.get(),
                    reinterpret_cast<const uint8_t*>(buf.peek()), buf.readableBytes());
            }
            if (n <= 0) {
                pendingReplies.clear();
                if (auto conn = connection.lock()) conn->forceClose();
                return;
            }
            buf.retrieve(static_cast<size_t>(n));
        }
        // A stream can close in the same receive call. Resolve IDs after the
        // codec returns rather than keeping pointers to potentially closed streams.
        for (auto id : pendingReplies)
            if (auto* s = find(id)) reply(*s, false);
        pendingReplies.clear();
        flush();
    }

    void flush() override {
        auto conn = connection.lock();
        if (!conn || closed) return;
        while (conn->connected() && !conn->outputPending()) {
            const uint8_t* bytes = nullptr;
            auto n = nghttp2_session_mem_send2(codec.get(), &bytes);
            if (n < 0) { conn->forceClose(); break; }
            if (!n) {
                if (!nghttp2_session_want_read(codec.get()) && !nghttp2_session_want_write(codec.get()))
                    conn->shutdown();
                break;
            }
            conn->send(bytes, static_cast<size_t>(n));
        }
    }

    void drain() override {
        if (draining || closed) return;
        draining = true;
        nghttp2_submit_goaway(codec.get(), 0, lastAccepted, NGHTTP2_NO_ERROR, nullptr, 0);
        flush();
    }
    bool busy() const override { return !streams.empty() || nghttp2_session_want_write(codec.get()); }
    void disconnect() override {
        closed = true;
        for (auto& [id, s] : streams) s->cancel();
        streams.clear();
        freeStreams.clear();
        pendingReplies.clear();
    }
};

void Stream::readFileChunk() {
    auto peer = session.lock();
    auto& w = *window;
    if (!peer || peer->closed || w.reading || cancelled() || w.loaded >= response.fileSize()) return;
    auto conn = peer->connection.lock();
    if (!conn) return;
    auto* eventLoop = conn->getLoop();
    const auto remaining = response.fileSize() - w.loaded;
    const auto count = std::min(peer->maxFileChunk, remaining);
    // The first slot was charged by sendResponse. Retain each additional
    // charge until stream destruction, including queued and cancelled reads.
    if (!w.acquireSlot([&] {
        const auto charge = std::max(BlockMemPool::global().minBlockSize(), std::bit_ceil(count));
        auto& available = peer->available;
        auto free = available.load();
        do {
            if (charge > free) return false;
        } while (!available.compare_exchange_weak(free, free - charge));
        reserved += charge;
        return true;
    })) return;

    const auto offset = response.fileOffset() + w.loaded;
    const auto slot = w.ready;
    auto self = shared_from_this();
    const bool noCache = peer->fileReadNoCache;
    w.reading = true;
    auto complete = [self, slot, count](Status error) {
        if (self->cancelled()) return;
        auto peer = self->session.lock();
        if (!peer || peer->closed || peer->find(self->id) != self.get()) return;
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
        if (nghttp2_session_resume_data(peer->codec.get(), self->id)) return self->reset();
        peer->flush();
    };
    const bool queued = peer->blocking.enqueue([self, eventLoop, complete, slot, offset, count, remaining, noCache] {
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
    if (auto owner = session.lock()) {
        owner->available.fetch_add(reserved);
        owner->inputAvailable.fetch_add(received);
    }
    reserved = received = 0;
}

Stream::~Stream() { releaseBudgets(); }

void Stream::resetForReuse(int32_t number) {
    releaseBudgets();
    detail::ReusableStream::resetForReuse();
    window.reset();
    detail::Exchange::resetForReuse();
    submitted.store(false, std::memory_order_relaxed);
    offset = 0;
    id = number;
}

void Stream::reset() {
    if (auto owner = session.lock(); owner && !owner->closed && owner->find(id) == this) {
        cancel();
        nghttp2_submit_rst_stream(owner->codec.get(), 0, id, NGHTTP2_CANCEL);
        owner->flush();
    }
}

StreamResult Stream::sendResponse(Response&& value) {
    if (!value.permitsBody()) value.setBody({});
    const auto maxOffset = static_cast<std::uintmax_t>(std::numeric_limits<std::streamoff>::max());
    if (value.fileSize() &&
        (value.fileOffset() > maxOffset || value.fileSize() > maxOffset - value.fileOffset()))
        value = Response::text(Status::InternalServerError, "Invalid file range");
    auto owner = session.lock();
    if (!owner || cancelled() || submitted.exchange(true)) return StreamResult::Closed;
    auto conn = owner->connection.lock();
    if (!conn) return StreamResult::Closed;
    if (value.fileSize() && method != "HEAD" && !owner->maxFileChunk) {
        conn->getLoop()->queueInLoop([self = shared_from_this()] { self->reset(); });
        return StreamResult::Closed;
    }
    const size_t window = value.fileSize() && method != "HEAD"
        ? std::max(BlockMemPool::global().minBlockSize(), std::bit_ceil(std::min(value.fileSize(), owner->maxFileChunk))) : 0;
    const size_t bytes = value.queuedBytes(method != "HEAD") + window;
    auto free = owner->available.load();
    do {
        if (bytes > free) {
            conn->getLoop()->queueInLoop([self = shared_from_this()] { self->reset(); });
            return StreamResult::Closed;
        }
    } while (!owner->available.compare_exchange_weak(free, free - bytes));
    reserved = bytes;

    if (&value != &response) response = std::move(value);
    if (!escaped() && !owner->multiplexed && conn->getLoop()->isInLoopThread() && owner->inCodecCallback) {
        owner->pendingReplies.push_back(id);
        return StreamResult::Accepted;
    }
    // Worker and asynchronous replies must enter the connection loop.
    conn->getLoop()->queueInLoop([owner, self = shared_from_this()] { owner->reply(*self); });
    return StreamResult::Accepted;
}
} // namespace

std::shared_ptr<Http2Session> Http2Session::create(const trantor::TcpConnectionPtr& conn,
                                                  const ServerConfig& cfg, DispatchRequest dispatch, bh_net::BlockingPool& pool) {
    auto session = make_segmented_shared<Session>(conn, cfg, std::move(dispatch), pool);
    if (!session->init()) return {};
    return session;
}
} // namespace bh_http
