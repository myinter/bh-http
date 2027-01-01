#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include "bh_net/TcpEndpoint.hpp"

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/net/TcpConnection.h>

#include <atomic>
#include <cstring>
#include <limits>
#include <trantor/net/EventLoop.h>
#include <stdexcept>

namespace bh_net {

namespace {

std::atomic<std::uint64_t> nextTcpChannelId{1};

// 在目标事件循环上同步执行一个空任务并等待其完成，用于确保该循环已经处理完
// 先前投递的回调（连接关闭、connectDestroyed 等）。若当前线程就是目标循环线程，
// 无法通过阻塞等待自身队列，直接返回。
void drainEventLoop(trantor::EventLoop* loop) {
    if (!loop || loop->isInLoopThread()) return;
    struct State {
        SmartLock mu;
        SmartCondition cv;
        bool done = false;
    } state;
    loop->queueInLoop([&state] {
        {
            SmartLock::Guard lock(state.mu);
            state.done = true;
            // Keep the stack state alive until notification has finished.
            state.cv.notify_one();
        }
    });
    SmartLock::UniqueLock lock(state.mu);
    state.cv.wait(lock, [&state] { return state.done; });
}

class TcpChannel final : public IMessageChannel {
public:
    TcpChannel(std::uint64_t id, trantor::TcpConnectionPtr conn, std::shared_ptr<ICodec> codec)
        : id_(id), conn_(std::move(conn)), codec_(std::move(codec)) {}

    std::uint64_t id() const noexcept override { return id_; }
    bool isOpen() const noexcept override { return conn_ && conn_->connected(); }
    std::string peerAddress() const override {
        return conn_ ? conn_->peerAddr().toIpPort() : std::string{};
    }

    void send(std::shared_ptr<const PooledString> payload, bool) override {
        sendShared(payload, true);
    }

    void sendShared(const std::shared_ptr<const PooledString>& payload, bool) override {
        if (!conn_ || !conn_->connected() || !payload) return;
        const auto& codec = *codec_;
        if (typeid(codec) == typeid(RawStreamCodec)) {
            // A shared_ptr does not extend the lifetime of a thread-local pool.
            if (&payload->memoryPool() != &BlockMemPool::global())
                return send(payload->view(), true);
            auto emptyHeader = make_segmented_shared<trantor::MsgBuffer>(0);
            conn_->sendBuffers(std::move(emptyHeader), payload, payload->view());
            return;
        }
        bh_net::sendEncoded(*conn_, *codec_, payload->view());
    }

    void send(std::string_view payload, bool) override {
        if (!conn_ || !conn_->connected()) return;
        bh_net::sendEncoded(*conn_, *codec_, payload);
    }

    void close() override {
        if (conn_) conn_->shutdown();
    }

    void setHighWaterMark(std::size_t bytes, HighWaterCallback callback) override {
        if (!conn_ || !conn_->connected()) return;
        // onOpen/onConnect can run on a Worker. Install the transport
        // callback on the same I/O loop that reads the water mark.
        conn_->getLoop()->runInLoop([conn = conn_, bytes, cb = std::move(callback)] {
            conn->setHighWaterMarkCallback(
                [cb](const trantor::TcpConnectionPtr&, std::size_t pending) {
                    if (cb) cb(pending);
                }, bytes);
        });
    }

private:
    std::uint64_t id_;
    trantor::TcpConnectionPtr conn_;
    std::shared_ptr<ICodec> codec_;
};

}  // namespace

bool LengthFieldCodec::decode(trantor::MsgBuffer& buffer, const FrameCallback& onFrame) const {
    while (buffer.readableBytes() >= 4) {
        const auto* bytes = reinterpret_cast<const unsigned char*>(buffer.peek());
        const std::uint32_t length =
            (static_cast<std::uint32_t>(bytes[0]) << 24) |
            (static_cast<std::uint32_t>(bytes[1]) << 16) |
            (static_cast<std::uint32_t>(bytes[2]) << 8) |
            static_cast<std::uint32_t>(bytes[3]);
        if (length > maxFrameBytes_) {
            return false;
        }
        if (buffer.readableBytes() - 4 < length) {
            break;
        }
        buffer.retrieve(4);
        onFrame(std::string_view(buffer.peek(), length));
        buffer.retrieve(length);
    }
    return true;
}

PooledString LengthFieldCodec::encode(std::string_view payload) const {
    if (payload.size() > BlockMemPool::maxBlockBytes - 5) throw std::length_error("frame too large");
    const auto len = static_cast<std::uint32_t>(payload.size());
    PooledString out(BlockMemPool::global());
    out.reserve(4 + payload.size());
    out.push_back(static_cast<char>((len >> 24) & 0xff));
    out.push_back(static_cast<char>((len >> 16) & 0xff));
    out.push_back(static_cast<char>((len >> 8) & 0xff));
    out.push_back(static_cast<char>(len & 0xff));
    out.append(payload);
    return out;
}

void LengthFieldCodec::encodeInto(std::string_view payload, PooledBuffer& out) const {
    if (payload.size() > BlockMemPool::maxBlockBytes - 4) throw std::length_error("frame too large");
    const auto n = static_cast<std::uint32_t>(payload.size());
    out.clear();
    out.resizeForOverwrite(4 + payload.size());
    auto* dst = reinterpret_cast<char*>(out.data());
    dst[0] = static_cast<char>((n >> 24) & 0xff);
    dst[1] = static_cast<char>((n >> 16) & 0xff);
    dst[2] = static_cast<char>((n >> 8) & 0xff);
    dst[3] = static_cast<char>(n & 0xff);
    if (!payload.empty()) std::memcpy(dst + 4, payload.data(), payload.size());
}

PooledBuffer LengthFieldCodec::encodeBuffer(std::string_view payload) const {
    PooledBuffer out(BlockMemPool::global());
    encodeInto(payload, out);
    return out;
}

bool DelimiterCodec::decode(trantor::MsgBuffer& buffer, const FrameCallback& onFrame) const {
    if (delimiter_.empty()) return false;
    while (buffer.readableBytes() > 0) {
        const std::string_view view(buffer.peek(), buffer.readableBytes());
        const auto pos = view.find(delimiter_);
        if (pos == std::string_view::npos) {
            return view.size() <= maxFrameBytes_;
        }
        if (pos > maxFrameBytes_) {
            return false;
        }
        onFrame(view.substr(0, pos));
        buffer.retrieve(pos + delimiter_.size());
    }
    return true;
}

PooledString DelimiterCodec::encode(std::string_view payload) const {
    if (payload.size() > BlockMemPool::maxBlockBytes - 1 ||
        delimiter_.size() > BlockMemPool::maxBlockBytes - 1 - payload.size())
        throw std::length_error("frame too large");
    PooledString out(BlockMemPool::global());
    out.reserve(payload.size() + delimiter_.size());
    out.append(payload);
    out.append(delimiter_);
    return out;
}

void DelimiterCodec::encodeInto(std::string_view payload, PooledBuffer& out) const {
    if (payload.size() > BlockMemPool::maxBlockBytes ||
        delimiter_.size() > BlockMemPool::maxBlockBytes - payload.size())
        throw std::length_error("frame too large");
    const auto total = payload.size() + delimiter_.size();
    out.clear();
    out.resizeForOverwrite(total);
    auto* dst = reinterpret_cast<char*>(out.data());
    if (!payload.empty()) std::memcpy(dst, payload.data(), payload.size());
    if (!delimiter_.empty()) std::memcpy(dst + payload.size(), delimiter_.data(), delimiter_.size());
}

PooledBuffer DelimiterCodec::encodeBuffer(std::string_view payload) const {
    PooledBuffer out(BlockMemPool::global());
    encodeInto(payload, out);
    return out;
}

bool RawStreamCodec::decode(trantor::MsgBuffer& buffer, const FrameCallback& onFrame) const {
    if (buffer.readableBytes() > 0) {
        onFrame(std::string_view(buffer.peek(), buffer.readableBytes()));
        buffer.retrieveAll();
    }
    return true;
}

PooledString RawStreamCodec::encode(std::string_view payload) const {
    return PooledString(payload, BlockMemPool::global());
}

void RawStreamCodec::encodeInto(std::string_view payload, PooledBuffer& out) const {
    out.clear();
    if (payload.empty()) return;
    out.resizeForOverwrite(payload.size());
    std::memcpy(out.data(), payload.data(), payload.size());
}

PooledBuffer RawStreamCodec::encodeBuffer(std::string_view payload) const {
    PooledBuffer out(BlockMemPool::global());
    encodeInto(payload, out);
    return out;
}

struct TcpEndpoint::Impl {
    // Retain loops across TcpServer::stop(). Close callbacks and queued
    // Worker replies must finish before the event loops can be destroyed.
    std::shared_ptr<trantor::EventLoopThreadPool> ioPool;
    trantor::EventLoop* acceptLoop = nullptr;
    trantor::TcpServer server;
    bool stopped = false;
    std::shared_ptr<ICodec> codec;
    TcpHandlers handlers;
    trantor::WriteBackpressureLimits backpressure;

    Impl(trantor::EventLoop* loop,
         const trantor::InetAddress& addr,
         const std::string& name,
         std::shared_ptr<ICodec> c,
         TcpHandlers h,
         std::size_t ioThreads,
         std::size_t initialReadBufferBytes,
         trantor::WriteBackpressureLimits limits)
        : acceptLoop(loop),
          server(loop, addr, name, /*reUseAddr=*/true, /*reUsePort=*/true),
          codec(c ? std::move(c) : make_segmented_shared<RawStreamCodec>()),
          handlers(std::move(h)), backpressure(limits) {
#ifdef BH_HTTP_ENABLE_JSON
        if (handlers.onJson && dynamic_cast<RawStreamCodec*>(codec.get()))
            throw std::invalid_argument("JSON over TCP needs a message framing codec");
#endif
        if (!ioThreads) throw std::invalid_argument("TCP needs an I/O thread");
        if (initialReadBufferBytes)
            server.setInitialReadBufferBytes(initialReadBufferBytes);
        ioPool = make_segmented_shared<trantor::EventLoopThreadPool>(ioThreads);
        server.setIoLoopThreadPool(ioPool);
        server.setConnectionCallback([this](const trantor::TcpConnectionPtr& conn) {
            if (conn->connected()) {
                if (backpressure.enabled && !conn->setWriteBackpressure(backpressure))
                    return conn->forceClose();
                auto ch = make_segmented_shared<TcpChannel>(
                    nextTcpChannelId.fetch_add(1, std::memory_order_relaxed), conn, codec);
                conn->setContext(ch);
                if (handlers.onConnect) handlers.onConnect(ch);
            } else {
                auto ch = conn->getContext<TcpChannel>();
                if (ch && handlers.onClose) handlers.onClose(ch);
                conn->clearContext();
            }
        });
        server.setRecvMessageCallback([this](const trantor::TcpConnectionPtr& conn,
                                             trantor::MsgBuffer* buf) {
            auto ch = conn->getContext<TcpChannel>();
            if (!ch) return;
            const bool ok = codec->decode(*buf, [&](std::string_view frame) {
#ifdef BH_HTTP_ENABLE_JSON
                if (handlers.onJson) return handlers.onJson(ch, json::parse(frame));
#endif
                if (handlers.onPacket) handlers.onPacket(ch, frame);
            });
            if (!ok) {
                conn->forceClose();
            }
        });
    }
};

TcpEndpoint::TcpEndpoint(trantor::EventLoop* loop,
                         const trantor::InetAddress& listenAddr,
                         std::string name,
                         std::shared_ptr<ICodec> codec,
                         TcpHandlers handlers,
                         std::size_t ioThreads,
                         std::size_t initialReadBufferBytes,
                         trantor::WriteBackpressureLimits backpressure)
    : impl_(make_segmented_unique<Impl>(loop, listenAddr, std::move(name), std::move(codec),
                                   std::move(handlers), ioThreads, initialReadBufferBytes, backpressure)) {}

TcpEndpoint::~TcpEndpoint() { stop(); }

std::vector<trantor::EventLoop*> TcpEndpoint::ioLoops() const {
    return impl_->server.getIoLoops();
}

void TcpEndpoint::start() { impl_->server.start(); }

void TcpEndpoint::stop() {
    if (!impl_ || impl_->stopped) return;
    impl_->stopped = true;
    impl_->server.stop();

    // TcpServer::stop() 只负责把 forceClose 投递到各连接循环，随后立即重置线程池；
    // 连接关闭后的回调链（forceClose -> handleClose -> connectionClosed ->
    // handleCloseInLoop -> connectDestroyed）仍可能在队列中执行并引用 TcpServer / 端点对象。
    // 在释放端点前按顺序排空：连接循环执行 forceClose，接收循环移除连接，连接循环执行
    // connectDestroyed，确保所有回调都在对象销毁前完成。
    const auto ioLoops = impl_->server.getIoLoops();
    for (auto* loop : ioLoops) drainEventLoop(loop);
    drainEventLoop(impl_->acceptLoop);
    for (auto* loop : ioLoops) drainEventLoop(loop);
}

std::uint16_t TcpEndpoint::boundPort() const noexcept {
    return impl_ ? impl_->server.address().toPort() : 0;
}

}  // namespace bh_net
