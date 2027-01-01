/**
 *
 *  @file TcpConnectionImpl.h
 *  @author An Tao
 *
 *  Public header file in trantor lib.
 *
 *  Copyright 2018, An Tao.  All rights reserved.
 *  Use of this source code is governed by a BSD-style license
 *  that can be found in the License file.
 *
 *
 */

#pragma once

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/net/TcpConnection.h>
#include <trantor/net/Channel.h>
#include <trantor/net/inner/Socket.h>
#include <trantor/utils/TimingWheel.h>
#include <trantor/net/inner/TLSProvider.h>
#include <trantor/net/inner/BufferNode.h>
#include <list>
#ifndef _WIN32
#include <unistd.h>
#endif
#include <thread>
#include <array>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include <atomic>

namespace trantor
{
class TcpServer;
class TcpConnectionImpl : public TcpConnection,
                          public NonCopyable,
                          private TimingWheel::IdleNode,
                          public std::enable_shared_from_this<TcpConnectionImpl>
{
    friend class TcpServer;
    friend class TcpClient;

  public:
    TcpConnectionImpl(EventLoop *loop,
                      int socketfd,
                      const InetAddress &peerAddr,
                      TLSPolicyPtr policy = nullptr,
                      SSLContextPtr ctx = nullptr,
                      size_t initialReadBufferBytes = MsgBuffer::kDefaultInitialReadBufferBytes,
                      bool tcpNoDelay = true,
                      bool tcpKeepAlive = true,
                      bool optionsInherited = false);
    ~TcpConnectionImpl() override;
    // Resume TLS work already buffered in user space, without requiring a new
    // socket readiness notification. Called only on the owning loop.
    void resumeTlsRead();
    void dispatchTlsRead(MsgBuffer *buffer);
    // Called only for a live TCP channel in the current epoll batch.
    static void prefetchHot(const void *owner) noexcept
    {
#if defined(__linux__) && (defined(__GNUC__) || defined(__clang__))
        const auto *self = static_cast<const TcpConnectionImpl *>(owner);
        __builtin_prefetch(&self->readBuffer_, 0, 1);
        __builtin_prefetch(&self->bytesReceived_, 0, 1);
#else
        (void)owner;
#endif
    }
    TcpConnectionPtr owningHandle() override { return shared_from_this(); }
    SendResult sendInLoopChecked(const char *msg, size_t len) override;
    void send(const char *msg, size_t len) override;
    void send(const void *msg, size_t len) override;
    void send(const std::string &msg) override;
    void send(std::string &&msg) override;
    void send(const MsgBuffer &buffer) override;
    void send(MsgBuffer &&buffer) override;
    void send(const std::shared_ptr<std::string> &msgPtr) override;
    void send(const std::shared_ptr<MsgBuffer> &msgPtr) override;
    void sendHeaderAndBody(std::string_view header, std::shared_ptr<const void> owner,
                           std::string_view body) override;
    void sendBuffers(std::shared_ptr<MsgBuffer> header,
                     std::shared_ptr<const void> bodyOwner,
                     std::string_view body) override;
    void sendBuffers(std::shared_ptr<MsgBuffer> header,
                     std::string_view inlineBody) override;
    void sendFile(const char *fileName,
                  long long offset,
                  long long length) override;
    void sendFileNode(BufferNodePtr node) override { sendOwnedNode(std::move(node)); }
    void sendFile(const wchar_t *fileName,
                  long long offset,
                  long long length) override;
    void sendStream(
        std::function<std::size_t(char *, std::size_t)> callback) override;

    const InetAddress &localAddr() const override;
    const InetAddress &peerAddr() const override
    {
        return peerAddr_;
    }

    bool outputPending() const override;
    bool setReadPaused(bool paused) override;
    bool setWriteBackpressure(const WriteBackpressureLimits &limits) override;
    std::size_t pendingWriteBytes() const override {
        return pendingWriteBytes_.load(std::memory_order_relaxed);
    }
    bool connected() const override
    {
        return status_.load(std::memory_order_relaxed) == ConnStatus::Connected;
    }
    bool disconnected() const override
    {
        return status_.load(std::memory_order_relaxed) == ConnStatus::Disconnected;
    }

    // virtual MsgBuffer* getSendBuffer() override{ return  &writeBuffer_;}
    // virtual MsgBuffer *getRecvBuffer() override
    // {
    //     return &readBuffer_;
    // }
    // set callbacks
    void setHighWaterMarkCallback(const HighWaterMarkCallback &cb,
                                  size_t markLen) override
    {
        storeHighWaterMarkCallback(cb);
        highWaterMarkLen_ = markLen;
    }

    void keepAlive() override;
    bool isKeepAlive() override
    {
        return idleTimeout_ == 0;
    }
    void setTcpNoDelay(bool on) override;
    void shutdown() override;
    void forceClose() override;
    EventLoop *getLoop() override
    {
        return loop_;
    }

    size_t bytesSent() const override
    {
        return bytesSent_;
    }
    size_t bytesReceived() const override
    {
        return bytesReceived_;
    }

    bool isSSLConnection() const override
    {
        return tlsProviderPtr_ != nullptr;
    }
    void connectEstablished() override;
    void connectDestroyed() override;

    MsgBuffer *getRecvBuffer() override
    {
        if (tlsProviderPtr_)
            return &tlsProviderPtr_->getRecvBuffer();
        return &readBuffer_;
    }

    std::string applicationProtocol() const override
    {
        if (tlsProviderPtr_)
            return tlsProviderPtr_->applicationProtocol();
        return "";
    }

    CertificatePtr peerCertificate() const override
    {
        if (tlsProviderPtr_)
            return tlsProviderPtr_->peerCertificate();
        return nullptr;
    }

    CertificatePtr localCertificate() const override
    {
        if (tlsProviderPtr_)
            return tlsProviderPtr_->localCertificate();
        return nullptr;
    }

    std::string sniName() const override
    {
        if (tlsProviderPtr_)
            return tlsProviderPtr_->sniName();
        return "";
    }

    void startEncryption(
        TLSPolicyPtr policy,
        bool isServer,
        std::function<void(const TcpConnectionPtr &)> upgradeCallback) override;
    AsyncStreamPtr sendAsyncStream(bool disableKickoff) override;

    void enableKickingOff(size_t timeout,
                          const std::shared_ptr<TimingWheel> &timingWheel) override;

    void forwardToTLSBuffer(MsgBuffer *buffer) override
    {
        if (tlsProviderPtr_)
            tlsProviderPtr_->recvData(buffer);
    }

  private:
    /// Internal use only.
    void establish(size_t timeout, std::shared_ptr<TimingWheel> wheel);

    std::weak_ptr<TimingWheel> timingWheelWeakPtr_;
    std::atomic<size_t> idleTimeout_{0};
    size_t idleTimeoutBackup_{0};
    std::chrono::steady_clock::time_point lastActiveTime_;
    void extendLife();
    void onKickoffExpired() override;
    // 连接写队列节点：单线程（I/O 线程）内部节点用对象池裸指针 RawBufferNode，
    // 跨线程创建/外部 API 传入的节点保留 BufferNodePtr 共享所有权。
    struct PendingNode
    {
        RawBufferNode raw;
        BufferNodePtr shared;
        PendingNode() = default;
        explicit PendingNode(BufferNodePtr node) : shared(std::move(node)) {}
        explicit PendingNode(RawBufferNode node) : raw(std::move(node)) {}
        PendingNode(PendingNode &&) noexcept = default;
        PendingNode &operator=(PendingNode &&) noexcept = default;
        PendingNode(const PendingNode &) = delete;
        PendingNode &operator=(const PendingNode &) = delete;
        BufferNode *get() const noexcept { return raw ? raw.get() : shared.get(); }
        BufferNode *operator->() const noexcept { return get(); }
        explicit operator bool() const noexcept { return get() != nullptr; }
    };
    void sendOwnedNode(BufferNodePtr node, bool tryDirect = true);
    void sendRawNode(RawBufferNode node, bool tryDirect = true);
    void sendPendingNode(PendingNode node, bool tryDirect);
    bool reserveQueuedBytes(size_t bytes);
    void releaseQueuedBytes(size_t bytes);
    void clearWriteBackpressure();
    struct BackpressureState
    {
        WriteBackpressureLimits limits;
        TimerId timer = InvalidTimerId;
        bool paused = false;
    };
    BackpressureState *backpressure_ = nullptr;

  protected:
    enum class ConnStatus
    {
        Disconnected,
        Connecting,
        Connected,
        Disconnecting
    };
    // Fields used by both directions are grouped before the channel and
    // optional connection state.
    EventLoop *loop_;
    Socket socket_;
    std::atomic<ConnStatus> status_{ConnStatus::Connecting};
    // 连接读缓冲按需增长：初始容量可由监听接口配置（默认 1024 B，含 8 B 头部偏移），
    // 足以一次 readv 读完常规 HTTP 请求头；大请求由 readFd 自动扩容，超过 16 KiB 的空闲
    // 缓冲在 retrieveAll 时回收到初始容量，显著降低百万长连接场景的常驻内存。
    MsgBuffer readBuffer_{MsgBuffer::kDefaultInitialReadBufferBytes - MsgBuffer::kBufferOffset,
                          MsgBuffer::LazyInit{}};
    size_t bytesSent_{0};
    size_t bytesReceived_{0};
    std::uint8_t fullReadStreak_{0};
    // Stable for the entire connection. No independent pool allocations.
    Channel ioChannel_;
    using WriteQueue = std::list<PendingNode, bh_pool_detail::SharedAllocator<PendingNode>>;
    WriteQueue writeBufferList_;
    // TLS 升级/握手期间的暂存状态：普通 HTTP 连接不分配，避免每连接常驻约 100B。
    struct TlsPendingState
    {
        std::function<void(const TcpConnectionPtr &)> upgradeCallback;
        WriteQueue pendingTlsWriteBufferList;
        TLSPolicyPtr pendingTlsPolicy;
        std::function<void(const TcpConnectionPtr &)> pendingUpgradeCallback;
    };
    TlsPendingState &ensureTlsPendingState()
    {
        if (!tlsPending_)
            tlsPending_ = make_segmented_raw_local<TlsPendingState>();
        return *tlsPending_;
    }
    void releaseTlsPendingState() noexcept
    {
        reset_segmented_raw_local(tlsPending_);
    }
    bool hasPendingTlsWrites() const noexcept
    {
        return tlsPending_ && !tlsPending_->pendingTlsWriteBufferList.empty();
    }

    void readCallback();
    void readPlainCallback();
    void readGeneric(bool haveFirstRead = false, ssize_t firstRead = 0,
                     size_t firstOffered = 0, int firstError = 0);
    void dispatchPlainRead(size_t bytes);
    void writeCallback();
#ifndef _WIN32
    // 0 means no batch, 1 means progress, -1 means wait or close.
    int flushQueuedMemory(size_t &bytesLeft);
#endif
    void startPendingEncryption();
    void finishEncryptionHandshake();
    // 本地地址延迟到首次访问时解析，避免每个新连接都执行一次 getsockname。
    struct LocalAddrState
    {
        InetAddress addr;
    };
    // Allocated on first localAddr() call. Published once for concurrent readers.
    mutable std::atomic<LocalAddrState *> localAddrState_{nullptr};
    InetAddress peerAddr_;
    // Only the I/O loop transitions the connection. Workers may sample its
    // status concurrently before queueing a send. The loop rechecks on write.
    void handleClose();
    void handleError();
    // virtual void sendInLoop(const std::string &msg);
    void sendAsyncDataInLoop(const BufferNodePtr &node,
                             const char *data,
                             size_t len);
    // -1: error, 0: EAGAIN, >0: bytes sent
    ssize_t sendNodeInLoop(BufferNode *node, size_t budgetLimit);
#ifndef _WIN32
    SendResult sendInLoop(const void *buffer, size_t length);
    ssize_t writeRaw(const void *buffer, size_t length);
    ssize_t writeInLoop(const void *buffer, size_t length);
#else
    SendResult sendInLoop(const char *buffer, size_t length);
    // -1: error, 0: EAGAIN, >0: bytes sent
    ssize_t writeRaw(const char *buffer, size_t length);
    // -1: error, 0: EAGAIN, >0: bytes sent
    ssize_t writeInLoop(const char *buffer, size_t length);
#endif
    size_t highWaterMarkLen_{0};
     std::atomic<std::size_t> pendingWriteBytes_{0};

    // std::unique_ptr<std::vector<char>> fileBufferPtr_;
    std::shared_ptr<TLSProvider> tlsProviderPtr_;
    TlsPendingState *tlsPending_ = nullptr;
    bool pendingTlsIsServer_{false};
    bool encryptionPending_{false};
    bool tlsHandshakePending_{false};

    bool closeOnEmpty_{false};
    bool peerTlsClosed_{false};
    bool applicationReadPaused_{false};

    static void onSslError(TcpConnection *self, SSLError err);
    static void onHandshakeFinished(TcpConnection *self);
    static void onSslMessage(TcpConnection *self, MsgBuffer *buffer);
    static ssize_t onSslWrite(TcpConnection *self,
                              const void *data,
                              size_t len);
    static void onSslCloseAlert(TcpConnection *self);
};

using TcpConnectionImplPtr = std::shared_ptr<TcpConnectionImpl>;

}  // namespace trantor
