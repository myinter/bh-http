/**
 *
 *  @file TcpConnection.h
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
#include <trantor/exports.h>
#include <trantor/net/EventLoop.h>
#include <trantor/net/InetAddress.h>
#include <trantor/utils/NonCopyable.h>
#include <trantor/utils/MsgBuffer.h>
#include <trantor/net/callbacks.h>
#include <trantor/net/Certificate.h>
#include <trantor/net/TLSPolicy.h>
#include <trantor/net/AsyncStream.h>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <memory>
#include <functional>
#include <string>
#include <string_view>

namespace trantor
{
class BufferNode;
class TimingWheel;

struct SSLContext;
using SSLContextPtr = std::shared_ptr<SSLContext>;

// 同一 TcpServer/TcpClient 创建的连接共享一份回调集合，避免每条连接内嵌
// 4 个 std::function（128B）。单独 set*Callback 时按需复制（COW）。
struct TcpCallbacks
{
    RecvMessageCallback recvMsg;
    // Internal server callback. The connection is borrowed only until return;
    // TcpServer defers destruction on the owning loop.
    void *borrowedContext = nullptr;
    void (*borrowedRecv)(void *, TcpConnection &, MsgBuffer *) = nullptr;
    ConnectionCallback connection;
    CloseCallback close;
    WriteCompleteCallback writeComplete;
};

// Limits apply to queued transport payload bytes. File and stream nodes are
// not charged for their entire logical length.
// Result of a synchronous send on the owning I/O loop. Queued means the
// transport owns the remaining bytes before returning.
enum class SendResult { Sent, Queued, Closed, Rejected, WrongThread };

struct WriteBackpressureLimits
{
    bool enabled = false;
    std::size_t lowWaterBytes = 2 * 1024 * 1024;
    std::size_t highWaterBytes = 4 * 1024 * 1024;
    std::size_t maxConnectionBytes = 8 * 1024 * 1024;
    std::size_t maxLoopBytes = 64 * 1024 * 1024;
    std::size_t maxGlobalBytes = 512 * 1024 * 1024;
    double slowTimeoutSeconds = 30;
};

/**
 * @brief This class represents a TCP connection.
 *
 */
class TRANTOR_EXPORT TcpConnection
{
  public:
    friend class TcpServer;
    friend class TcpConnectionImpl;
    friend class TcpClient;

    TcpConnection() = default;
    virtual ~TcpConnection()
    {
        reset_segmented_raw_local(rareCallbacks_);
        reset_segmented_raw_local(tlsPolicy_);
    };

    /**
     * @brief Send some data to the peer.
     *
     * @param msg
     * @param len
     */
    // Internal protocol fast path. Off-loop callers must use send(), which
    // copies and posts the payload. Implementations may reject off-loop use.
    virtual TcpConnectionPtr owningHandle() { return {}; }
    virtual SendResult sendInLoopChecked(const char *msg, size_t len)
    {
        if (!getLoop()->isInLoopThread()) return SendResult::WrongThread;
        if (!connected()) return SendResult::Closed;
        send(msg, len);
        return SendResult::Queued;
    }
    virtual void send(const char *msg, size_t len) = 0;
    virtual void send(const void *msg, size_t len) = 0;
    virtual void send(const std::string &msg) = 0;
    virtual void send(std::string &&msg) = 0;
    virtual void send(const MsgBuffer &buffer) = 0;
    virtual void send(MsgBuffer &&buffer) = 0;
    virtual void send(const std::shared_ptr<std::string> &msgPtr) = 0;
    virtual void send(const std::shared_ptr<MsgBuffer> &msgPtr) = 0;

    // Optional synchronous scope around a TLS read dispatch. The supplied
    // function must be invoked exactly once and must not be retained.
    // 使用裸函数指针 + 上下文，避免每次 TLS 读构造 std::function 及复制。
    using TlsReadFn = void (*)(void *context);
    using TlsReadScope = void (*)(void *scopeContext, TlsReadFn read, void *readContext);
    void setTlsReadScope(TlsReadScope scope, void *context) {
        auto &rare = ensureRareCallbacks();
        rare.tlsReadScope = scope;
        rare.tlsReadScopeContext = context;
    }

    // Header is copied before return. With no owner, the body is consumed or
    // copied before return. Implementations may gather the two buffers.
    virtual void sendHeaderAndBody(std::string_view header,
                                   std::shared_ptr<const void> /*owner*/,
                                   std::string_view body)
    {
        send(header.data(), header.size());
        send(body.data(), body.size());
    }

    // Keep the body owner alive until all bytes have reached the transport.
    virtual void sendBuffers(std::shared_ptr<MsgBuffer> header,
                             std::shared_ptr<const void> /*bodyOwner*/,
                             std::string_view body)
    {
        send(header);
        send(body.data(), body.size());
    }

    // Header + small inline body (<=64B) without an owning body allocation.
    virtual void sendBuffers(std::shared_ptr<MsgBuffer> header,
                             std::string_view inlineBody)
    {
        send(header);
        send(inlineBody.data(), inlineBody.size());
    }

    // Transfer a file node opened and validated before the response header.
    virtual void sendFileNode(std::shared_ptr<BufferNode> node) = 0;

    /**
     * @brief Send a file to the peer.
     *
     * @param fileName in UTF-8
     * @param offset
     * @param length
     */
    virtual void sendFile(const char *fileName,
                          long long offset = 0,
                          long long length = 0) = 0;
    /**
     * @brief Send a file to the peer.
     *
     * @param fileName in wide string (eg. windows native UCS-2)
     * @param offset
     * @param length
     */
    virtual void sendFile(const wchar_t *fileName,
                          long long offset = 0,
                          long long length = 0) = 0;
    /**
     * @brief Send a stream to the peer.
     *
     * @param callback function to retrieve the stream data (stream ends when a
     * zero size is returned) the callback will be called with nullptr when the
     * send is finished/interrupted, so that it cleans up any internal data (ex:
     * close file).
     * @warning The buffer size should be >= 10 to allow http chunked-encoding
     * data stream
     */
    virtual void sendStream(std::function<std::size_t(char *, std::size_t)>
                                callback) = 0;  // (buffer, buffer size) -> size
                                                // of data put in buffer

    /**
     * @brief Send a stream to the peer asynchronously.
     * @param disableKickoff Disable the kickoff mechanism. If this parameter is
     * enabled, the connection will not be closed after the inactive timeout.
     * @note The subsequent data sent after the async stream will be sent after
     * the stream is closed.
     */
    virtual AsyncStreamPtr sendAsyncStream(bool disableKickoff = false) = 0;
    /**
     * @brief Get the local address of the connection.
     *
     * @return const InetAddress&
     */

    virtual const InetAddress &localAddr() const = 0;

    /**
     * @brief Get the remote address of the connection.
     *
     * @return const InetAddress&
     */
    virtual const InetAddress &peerAddr() const = 0;

    /**
     * @brief Return true if the connection is established.
     *
     * @return true
     * @return false
     */
    // Only valid on the owning event loop.
    virtual bool outputPending() const = 0;

    // Owner loop only. TLS may need reads to make write/handshake progress;
    // implementations may decline to pause such connections.
    virtual bool setReadPaused(bool) { return false; }
    // Configure on the owner loop before sending data.
    virtual bool setWriteBackpressure(const WriteBackpressureLimits &) { return false; }

#ifdef BH_TRANTOR_IO_URING
    // Call on the owner loop before a protocol begins enforcing a small
    // aggregate write cap. Its next frame may depend on an immediate flush.
    void preferImmediateWrites() noexcept { immediateWrites_ = true; }
#endif
    // Owner loop only. A plaintext FIN may precede protocol continuations
    // and worker replies. The last producer releases the hold after sending.
    void deferPeerClose(bool pending)
    {
        peerCloseDeferred_ = pending;
        if (peerReadClosed_ && !pending && !outputPending())
            forceClose();
    }
  protected:
    bool peerReadClosed_{false};
    bool peerCloseDeferred_{false};
#ifdef BH_TRANTOR_IO_URING
    bool immediateWrites_{false};
#endif

  public:
    // Approximate bytes queued in the transport write buffer; safe to read
    // from other threads (atomic counter, no loop affinity required).
    virtual std::size_t pendingWriteBytes() const { return 0; }
    virtual bool connected() const = 0;

    /**
     * @brief Return false if the connection is established.
     *
     * @return true
     * @return false
     */
    virtual bool disconnected() const = 0;

    /* *
     * @brief Get the buffer in which the received data stored.
     *
     * @return MsgBuffer*
     */
    // virtual MsgBuffer *getRecvBuffer() = 0;

    /**
     * @brief Set the high water mark callback
     *
     * @param cb The callback is called when the data in sending buffer is
     * larger than the water mark.
     * @param markLen The water mark in bytes.
     */
    virtual void setHighWaterMarkCallback(const HighWaterMarkCallback &cb,
                                          size_t markLen) = 0;

    /**
     * @brief Set the TCP_NODELAY option to the socket.
     *
     * @param on
     */
    virtual void setTcpNoDelay(bool on) = 0;

    /**
     * @brief Shutdown the connection.
     * @note This method only closes the writing direction.
     */
    virtual void shutdown() = 0;

    /**
     * @brief Close the connection forcefully.
     *
     */
    virtual void forceClose() = 0;

    /**
     * @brief Get the event loop in which the connection I/O is handled.
     *
     * @return EventLoop*
     */
    virtual EventLoop *getLoop() = 0;

    /**
     * @brief Set the custom data on the connection.
     *
     * @param context
     */
    void setContext(const std::shared_ptr<void> &context)
    {
        contextPtr_ = context;
    }
    void setContext(std::shared_ptr<void> &&context)
    {
        contextPtr_ = std::move(context);
    }
    virtual std::string applicationProtocol() const = 0;

    /**
     * @brief Get the custom data from the connection.
     *
     * @tparam T
     * @return std::shared_ptr<T>
     */
    template <typename T>
    std::shared_ptr<T> getContext() const
    {
        return std::static_pointer_cast<T>(contextPtr_);
    }

    // Borrow only on the connection loop while the owner guarantees that the
    // context cannot be replaced or cleared. Use getContext() for async work.
    template <typename T>
    T *getContextRaw() const noexcept
    {
        return static_cast<T *>(contextPtr_.get());
    }

    /**
     * @brief Return true if the custom data is set by user.
     *
     * @return true
     * @return false
     */
    bool hasContext() const
    {
        return (bool)contextPtr_;
    }

    /**
     * @brief Clear the custom data.
     *
     */
    void clearContext()
    {
        contextPtr_.reset();
    }

    /**
     * @brief Call this method to avoid being kicked off by TcpServer, refer to
     * the kickoffIdleConnections method in the TcpServer class.
     *
     */
    virtual void keepAlive() = 0;

    /**
     * @brief Return true if the keepAlive() method is called.
     *
     * @return true
     * @return false
     */
    virtual bool isKeepAlive() = 0;

    /**
     * @brief Return the number of bytes sent
     *
     * @return size_t
     */
    virtual size_t bytesSent() const = 0;

    /**
     * @brief Return the number of bytes received.
     *
     * @return size_t
     */
    virtual size_t bytesReceived() const = 0;

    /**
     * @brief Check whether the connection is SSL encrypted.
     *
     * @return true
     * @return false
     */
    virtual bool isSSLConnection() const = 0;

    /**
     * @brief Get buffer of unprompted data.
     */
    virtual MsgBuffer *getRecvBuffer() = 0;

    /**
     * @brief Get peer certificate (if any).
     *
     * @return pointer to Certificate object or nullptr if no certificate was
     * provided
     */
    virtual CertificatePtr peerCertificate() const = 0;

    /**
     * @brief Get the certificate selected by this TLS server connection.
     *
     * @return nullptr for clients, non-TLS connections, or when no server
     * certificate was selected.
     */
    virtual CertificatePtr localCertificate() const = 0;

    /**
     * @brief Get the SNI name (for server connections only)
     *
     * @return Empty string if no SNI name was provided (not an SSL connection
     * or peer did not provide SNI)
     */
    virtual std::string sniName() const = 0;

    /**
     * @brief Start TLS. If the connection is specified as a server, the
     * connection will be upgraded to a TLS server connection. If the connection
     * is specified as a client, the connection will be upgraded to a TLS client
     * @note This method is only available for non-SSL connections.
     * @note Remove the plaintext upgrade request from the receive buffer before
     * calling this method. Any remaining bytes are treated as pipelined TLS
     * records. Plaintext already queued for sending is flushed before the TLS
     * handshake starts.
     * Application data sent while the upgrade is pending is buffered and sent
     * over TLS after the handshake completes.
     */
    virtual void startEncryption(TLSPolicyPtr policy,
                                 bool isServer,
                                 std::function<void(const TcpConnectionPtr &)>
                                     upgradeCallback = nullptr) = 0;
    /**
     * @brief Start TLS as a client.
     * @note This method is only available for non-SSL connections.
     */
    [[deprecated("Use startEncryption(TLSPolicyPtr) instead")]] void
    startClientEncryption(
        std::function<void(const TcpConnectionPtr &)> &&callback,
        bool useOldTLS = false,
        bool validateCert = true,
        const std::string &hostname = "",
        const std::vector<std::pair<std::string, std::string>> &sslConfCmds =
            {})
    {
        auto policy = TLSPolicy::defaultClientPolicy();
        policy->setUseOldTLS(useOldTLS)
            .setValidate(validateCert)
            .setHostname(hostname)
            .setConfCmds(sslConfCmds);
        startEncryption(std::move(policy), false, std::move(callback));
    }

    void setValidationPolicy(TLSPolicy &&policy)
    {
        auto *fresh = make_segmented_raw_local<TLSPolicy>(std::move(policy));
        reset_segmented_raw_local(tlsPolicy_);
        tlsPolicy_ = fresh;
    }

    void setCallbacks(std::shared_ptr<TcpCallbacks> callbacks)
    {
        callbacks_ = std::move(callbacks);
    }

    void setRecvMsgCallback(const RecvMessageCallback &cb)
    {
        auto &callbacks = ensureMutableCallbacks();
        callbacks.borrowedRecv = nullptr;
        callbacks.borrowedContext = nullptr;
        callbacks.recvMsg = cb;
    }
    void setRecvMsgCallback(RecvMessageCallback &&cb)
    {
        auto &callbacks = ensureMutableCallbacks();
        callbacks.borrowedRecv = nullptr;
        callbacks.borrowedContext = nullptr;
        callbacks.recvMsg = std::move(cb);
    }
    void setConnectionCallback(const ConnectionCallback &cb)
    {
        ensureMutableCallbacks().connection = cb;
    }
    void setConnectionCallback(ConnectionCallback &&cb)
    {
        ensureMutableCallbacks().connection = std::move(cb);
    }
    void setWriteCompleteCallback(const WriteCompleteCallback &cb)
    {
        ensureMutableCallbacks().writeComplete = cb;
    }
    void setWriteCompleteCallback(WriteCompleteCallback &&cb)
    {
        ensureMutableCallbacks().writeComplete = std::move(cb);
    }
    void setCloseCallback(const CloseCallback &cb)
    {
        ensureMutableCallbacks().close = cb;
    }
    void setCloseCallback(CloseCallback &&cb)
    {
        ensureMutableCallbacks().close = std::move(cb);
    }
    CloseCallback getCloseCallback() const
    {
        return callbacks_ ? callbacks_->close : CloseCallback{};
    }
    void setSSLErrorCallback(const SSLErrorCallback &cb)
    {
        ensureRareCallbacks().sslErrorCallback = cb;
    }
    void setSSLErrorCallback(SSLErrorCallback &&cb)
    {
        ensureRareCallbacks().sslErrorCallback = std::move(cb);
    }

    // TODO: These should be internal APIs
    virtual void connectEstablished() = 0;
    virtual void connectDestroyed() = 0;
    virtual void enableKickingOff(
        size_t timeout,
        const std::shared_ptr<TimingWheel> &timingWheel) = 0;

    virtual void forwardToTLSBuffer(MsgBuffer *buffer) = 0;

  protected:
    // 低频回调（高水位与 TLS 错误）独立延迟分配，普通 HTTP 连接不承担存储成本。
    struct RareCallbacks
    {
        HighWaterMarkCallback highWaterMarkCallback;
        size_t highWaterMarkLen = 0;
        TlsReadScope tlsReadScope = nullptr;
        void *tlsReadScopeContext = nullptr;
        SSLErrorCallback sslErrorCallback;
    };

    RareCallbacks &ensureRareCallbacks()
    {
        if (!rareCallbacks_)
            rareCallbacks_ = make_segmented_raw_local<RareCallbacks>();
        return *rareCallbacks_;
    }
    TcpCallbacks &ensureMutableCallbacks()
    {
        if (!callbacks_)
        {
            callbacks_ = make_segmented_shared<TcpCallbacks>();
        }
        else if (callbacks_.use_count() > 1)
        {
            // 与其它连接共享服务器级回调集合时，单独修改需先复制，避免串改。
            callbacks_ = make_segmented_shared<TcpCallbacks>(*callbacks_);
        }
        return *callbacks_;
    }
    bool hasRecvMsgCallback() const noexcept
    {
        return callbacks_ && static_cast<bool>(callbacks_->recvMsg);
    }
    bool hasBorrowedReceive() const noexcept
    {
        return callbacks_ && callbacks_->borrowedRecv;
    }
    void invokeBorrowedReceive(TcpConnection &conn, MsgBuffer *buf) const
    {
        callbacks_->borrowedRecv(callbacks_->borrowedContext, conn, buf);
    }
    void invokeRecvMsgCallback(const TcpConnectionPtr &conn, MsgBuffer *buf) const
    {
        if (callbacks_ && callbacks_->recvMsg)
            callbacks_->recvMsg(conn, buf);
    }
    bool hasConnectionCallback() const noexcept
    {
        return callbacks_ && static_cast<bool>(callbacks_->connection);
    }
    void invokeConnectionCallback(const TcpConnectionPtr &conn) const
    {
        if (callbacks_ && callbacks_->connection)
            callbacks_->connection(conn);
    }
    bool hasWriteCompleteCallback() const noexcept
    {
        return callbacks_ && static_cast<bool>(callbacks_->writeComplete);
    }
    void invokeWriteCompleteCallback(const TcpConnectionPtr &conn) const
    {
        if (callbacks_ && callbacks_->writeComplete)
            callbacks_->writeComplete(conn);
    }
    bool hasCloseCallback() const noexcept
    {
        return callbacks_ && static_cast<bool>(callbacks_->close);
    }
    void invokeCloseCallback(const TcpConnectionPtr &conn) const
    {
        if (callbacks_ && callbacks_->close)
            callbacks_->close(conn);
    }
    const RareCallbacks *rareCallbacksForRead() const noexcept {
        return rareCallbacks_ ? &*rareCallbacks_ : nullptr;
    }
    bool hasHighWaterMarkCallback() const noexcept
    {
        return rareCallbacks_ && static_cast<bool>(rareCallbacks_->highWaterMarkCallback);
    }
    void storeHighWaterMarkCallback(const HighWaterMarkCallback &cb, size_t markLen)
    {
        auto &rare = ensureRareCallbacks();
        rare.highWaterMarkCallback = cb;
        rare.highWaterMarkLen = markLen;
    }
    size_t highWaterMarkLen() const noexcept
    {
        return rareCallbacks_ ? rareCallbacks_->highWaterMarkLen : 0;
    }
    void notifyHighWaterMark(const TcpConnectionPtr &conn, size_t bytes) const
    {
        if (rareCallbacks_ && rareCallbacks_->highWaterMarkCallback)
            rareCallbacks_->highWaterMarkCallback(conn, bytes);
    }
    void notifySslError(SSLError err) const
    {
        if (rareCallbacks_ && rareCallbacks_->sslErrorCallback)
            rareCallbacks_->sslErrorCallback(err);
    }
    // 在连接所属 I/O 线程归还线程本地池对象，确保跨线程析构时也不会误用本地池。
    void releaseThreadLocalResources() noexcept
    {
        reset_segmented_raw_local(rareCallbacks_);
        reset_segmented_raw_local(tlsPolicy_);
    }

    // 连接回调共享服务器级回调集合，单连接只占一个 shared_ptr。
    std::shared_ptr<TcpCallbacks> callbacks_;
    RareCallbacks *rareCallbacks_ = nullptr;
    // TLS 校验策略只在客户端需要时存在，使用对象池裸指针分配，析构时归还池。
    TLSPolicy *tlsPolicy_ = nullptr;

  private:
    std::shared_ptr<void> contextPtr_;
};
TRANTOR_EXPORT SSLContextPtr newSSLContext(const TLSPolicy &policy,
                                           bool server);

}  // namespace trantor
