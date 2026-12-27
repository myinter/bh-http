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
#include <trantor/utils/TimingWheel.h>
#include <trantor/net/inner/TLSProvider.h>
#include <trantor/net/inner/BufferNode.h>
#include <list>
#ifndef _WIN32
#include <unistd.h>
#endif
#include <thread>
#include <array>
#include <mutex>
#include <atomic>

namespace trantor
{
class Channel;
class Socket;
class TcpServer;
class TcpConnectionImpl : public TcpConnection,
                          public NonCopyable,
                          public std::enable_shared_from_this<TcpConnectionImpl>
{
    friend class TcpServer;
    friend class TcpClient;

  public:
    class KickoffEntry
    {
      public:
        explicit KickoffEntry(const std::shared_ptr<TcpConnectionImpl> &conn);
        void reset()
        {
            conn_.reset();
        }
        ~KickoffEntry();

      private:
        std::weak_ptr<TcpConnectionImpl> conn_;
    };

    TcpConnectionImpl(EventLoop *loop,
                      int socketfd,
                      const InetAddress &peerAddr,
                      TLSPolicyPtr policy = nullptr,
                      SSLContextPtr ctx = nullptr,
                      size_t initialReadBufferBytes = MsgBuffer::kDefaultInitialReadBufferBytes,
                      bool tcpNoDelay = true,
                      bool tcpKeepAlive = true);
    ~TcpConnectionImpl() override;
    void send(const char *msg, size_t len) override;
    void send(const void *msg, size_t len) override;
    void send(const std::string &msg) override;
    void send(std::string &&msg) override;
    void send(const MsgBuffer &buffer) override;
    void send(MsgBuffer &&buffer) override;
    void send(const std::shared_ptr<std::string> &msgPtr) override;
    void send(const std::shared_ptr<MsgBuffer> &msgPtr) override;
    void sendBuffers(std::shared_ptr<MsgBuffer> header,
                     std::shared_ptr<const void> bodyOwner,
                     std::string_view body) override;
    void sendBuffers(std::shared_ptr<MsgBuffer> header,
                     std::string_view inlineBody) override;
    void sendFile(const char *fileName,
                  long long offset,
                  long long length) override;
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
    std::size_t pendingWriteBytes() const override {
        return pendingWriteBytes_.load(std::memory_order_relaxed);
    }
    bool connected() const override
    {
        return status_ == ConnStatus::Connected;
    }
    bool disconnected() const override
    {
        return status_ == ConnStatus::Disconnected;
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
        highWaterMarkCallback_ = cb;
        highWaterMarkLen_ = markLen;
    }

    void keepAlive() override
    {
        idleTimeout_ = 0;
        auto entry = kickoffEntry_.lock();
        if (entry)
        {
            entry->reset();
        }
    }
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

    void enableKickingOff(
        size_t timeout,
        const std::shared_ptr<TimingWheel> &timingWheel) override
    {
        assert(timingWheel);
        assert(timingWheel->getLoop() == loop_);
        assert(timeout > 0);
        auto entry = make_segmented_shared<KickoffEntry>(shared_from_this());
        kickoffEntry_ = entry;
        timingWheelWeakPtr_ = timingWheel;
        idleTimeout_ = timeout;
        lastActiveTime_ = Date::date();
        timingWheel->insertEntry(timeout, entry);
    }

    void forwardToTLSBuffer(MsgBuffer *buffer) override
    {
        if (tlsProviderPtr_)
            tlsProviderPtr_->recvData(buffer);
    }

  private:
    /// Internal use only.

    std::weak_ptr<KickoffEntry> kickoffEntry_;
    std::weak_ptr<TimingWheel> timingWheelWeakPtr_;
    size_t idleTimeout_{0};
    size_t idleTimeoutBackup_{0};
    Date lastTimingWheelUpdateTime_;
    Date lastActiveTime_;
    void extendLife();
    void onKickoffExpired();
    void sendOwnedNode(BufferNodePtr node);

  protected:
    enum class ConnStatus
    {
        Disconnected,
        Connecting,
        Connected,
        Disconnecting
    };
    EventLoop *loop_;
    SegmentedUniquePtr<Channel> ioChannelPtr_;
    SegmentedUniquePtr<Socket> socketPtr_;
    // 连接读缓冲按需增长：初始容量可由监听接口配置（默认 1024 B，含 8 B 头部偏移），
    // 足以一次 readv 读完常规 HTTP 请求头；大请求由 readFd 自动扩容，超过 8 KiB 的空闲
    // 缓冲在 retrieveAll 时回收到初始容量，显著降低百万长连接场景的常驻内存。
    MsgBuffer readBuffer_{MsgBuffer::kDefaultInitialReadBufferBytes - MsgBuffer::kBufferOffset,
                          MsgBuffer::LazyInit{}};
    using WriteQueue = std::list<BufferNodePtr, bh_pool_detail::SharedAllocator<BufferNodePtr>>;
    WriteQueue writeBufferList_;
    void readCallback();
    void writeCallback();
    void startPendingEncryption();
    void finishEncryptionHandshake();
    // 本地地址延迟到首次访问时解析，避免每个新连接都执行一次 getsockname。
    mutable std::once_flag localAddrOnce_;
    mutable InetAddress localAddr_;
    InetAddress peerAddr_;
    ConnStatus status_{ConnStatus::Connecting};
    void handleClose();
    void handleError();
    // virtual void sendInLoop(const std::string &msg);
    void sendAsyncDataInLoop(const BufferNodePtr &node,
                             const char *data,
                             size_t len);
    // -1: error, 0: EAGAIN, >0: bytes sent
    ssize_t sendNodeInLoop(const BufferNodePtr &node, size_t budgetLimit);
#ifndef _WIN32
    void sendInLoop(const void *buffer, size_t length);
    ssize_t writeRaw(const void *buffer, size_t length);
    ssize_t writeInLoop(const void *buffer, size_t length);
#else
    void sendInLoop(const char *buffer, size_t length);
    // -1: error, 0: EAGAIN, >0: bytes sent
    ssize_t writeRaw(const char *buffer, size_t length);
    // -1: error, 0: EAGAIN, >0: bytes sent
    ssize_t writeInLoop(const char *buffer, size_t length);
#endif
    size_t highWaterMarkLen_{0};
    std::atomic<std::size_t> pendingWriteBytes_{0};

    size_t bytesSent_{0};
    size_t bytesReceived_{0};

    // std::unique_ptr<std::vector<char>> fileBufferPtr_;
    std::shared_ptr<TLSProvider> tlsProviderPtr_;
    std::function<void(const TcpConnectionPtr &)> upgradeCallback_;
    WriteQueue pendingTlsWriteBufferList_;
    TLSPolicyPtr pendingTlsPolicy_;
    std::function<void(const TcpConnectionPtr &)> pendingUpgradeCallback_;
    bool pendingTlsIsServer_{false};
    bool encryptionPending_{false};
    bool tlsHandshakePending_{false};

    bool closeOnEmpty_{false};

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
