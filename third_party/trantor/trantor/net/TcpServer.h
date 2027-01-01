/**
 *
 *  @file TcpServer.h
 *  @author An Tao
 *
 *  Copyright 2018, An Tao.  All rights reserved.
 *  https://github.com/an-tao/trantor
 *  Use of this source code is governed by a BSD-style license
 *  that can be found in the License file.
 *
 *  Trantor
 *
 */

#pragma once
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>

#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/exports.h>
#include <trantor/net/EventLoopThreadPool.h>
#include <trantor/net/InetAddress.h>
#include <trantor/net/TcpConnection.h>
#include <trantor/net/callbacks.h>
#include <trantor/utils/Logger.h>
#include <trantor/utils/MsgBuffer.h>
#include <trantor/utils/NonCopyable.h>
#include <trantor/utils/TimingWheel.h>
#include <csignal>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>

namespace trantor
{
class Acceptor;
/**
 * @brief This class represents a TCP server.
 *
 */
class TRANTOR_EXPORT TcpServer : NonCopyable
{
  public:
    /**
     * @brief Construct a new TCP server instance.
     *
     * @param loop The event loop in which the acceptor of the server is
     * handled.
     * @param address The address of the server.
     * @param name The name of the server.
     * @param reUseAddr The SO_REUSEADDR option.
     * @param reUsePort The SO_REUSEPORT option.
     */
    TcpServer(EventLoop *loop,
              const InetAddress &address,
              std::string name,
              bool reUseAddr = true,
              bool reUsePort = true);
    ~TcpServer();

    /**
     * @brief Start the server.
     *
     */
    void start();

    /**
     * @brief Stop the server.
     *
     */
    // Call on the acceptor loop before draining existing connections.
    std::vector<TcpConnectionPtr> stopAccepting();
    void stop();

    /**
     * @brief Set the number of event loops in which the I/O of connections to
     * the server is handled.
     * An EventLoopThreadPool is created and managed by TcpServer.
     *
     * @param num
     */
    void setIoLoopNum(size_t num)
    {
        assert(!started_);
        loopPoolPtr_ = make_segmented_shared<EventLoopThreadPool>(num);
        loopPoolPtr_->start();
        auto loops = loopPoolPtr_->getLoops();
        ioLoops_.clear();
        ioLoops_.reserve(loops.size());
        for (auto *loop : loops) ioLoops_.push_back(loop);
        numIoLoops_ = ioLoops_.size();
    }

    /**
     * @brief Set the event loops pool in which the I/O of connections to
     * the server is handled.
     * A shared_ptr of EventLoopThreadPool is copied.
     *
     * @param pool
     */
    void setIoLoopThreadPool(const std::shared_ptr<EventLoopThreadPool> &pool)
    {
        assert(pool->size() > 0);
        assert(!started_);
        loopPoolPtr_ = pool;
        loopPoolPtr_->start();  // TODO: should not start by TcpServer
        auto loops = loopPoolPtr_->getLoops();
        ioLoops_.clear();
        ioLoops_.reserve(loops.size());
        for (auto *loop : loops) ioLoops_.push_back(loop);
        numIoLoops_ = ioLoops_.size();
    }

    /**
     * @brief Set the event loops in which the I/O of connections to
     * the server is handled.
     * The loops are managed by caller. Caller should ensure that ioLoops
     * lives longer than TcpServer.
     *
     * @param ioLoops
     */
    void setIoLoops(const std::vector<trantor::EventLoop *> &ioLoops)
    {
        assert(!ioLoops.empty());
        assert(!started_);
        ioLoops_.clear();
        ioLoops_.reserve(ioLoops.size());
        for (auto *loop : ioLoops) ioLoops_.push_back(loop);
        numIoLoops_ = ioLoops_.size();
        loopPoolPtr_.reset();
    }

    /**
     * @brief Configure the initial capacity of each accepted connection's read buffer.
     * 每个接口（监听端口）在启动前独立配置连接读缓冲初始容量。
     */
    void setInitialReadBufferBytes(size_t bytes)
    {
        if (bytes < MsgBuffer::kMinInitialReadBufferBytes)
            throw std::invalid_argument("initial read buffer bytes is too small");
        initialReadBufferBytes_ = bytes;
    }
    size_t initialReadBufferBytes() const noexcept { return initialReadBufferBytes_; }
    // 连接级 socket 选项：可按监听接口关闭 SO_KEEPALIVE / TCP_NODELAY。
    void setTcpNoDelay(bool on) noexcept { tcpNoDelay_ = on; }
    void setTcpKeepAlive(bool on) noexcept { tcpKeepAlive_ = on; }

    /**
     * @brief Set the message callback.
     *
     * @param cb The callback is called when some data is received on a
     * connection to the server.
     */
    // Configure before start. Borrowed callbacks may acquire an owningHandle()
    // when handing the connection to asynchronous or user code.
    void setBorrowedReceiveCallback(std::function<void(TcpConnection &, MsgBuffer *)> cb)
    {
        borrowedReceiveCallback_ = std::move(cb);
        connectionCallbacks_->borrowedContext = this;
        connectionCallbacks_->borrowedRecv = [](void *p, TcpConnection &c, MsgBuffer *b) {
            static_cast<TcpServer *>(p)->borrowedReceiveCallback_(c, b);
        };
    }
    void setRecvMessageCallback(const RecvMessageCallback &cb)
    {
        connectionCallbacks_->borrowedRecv = nullptr;
        connectionCallbacks_->borrowedContext = nullptr;
        recvMessageCallback_ = cb;
    }
    void setRecvMessageCallback(RecvMessageCallback &&cb)
    {
        connectionCallbacks_->borrowedRecv = nullptr;
        connectionCallbacks_->borrowedContext = nullptr;
        recvMessageCallback_ = std::move(cb);
    }

    /**
     * @brief Set the connection callback.
     *
     * @param cb The callback is called when a connection is established or
     * closed.
     */
    void setConnectionCallback(const ConnectionCallback &cb)
    {
        connectionCallback_ = cb;
    }
    void setConnectionCallback(ConnectionCallback &&cb)
    {
        connectionCallback_ = std::move(cb);
    }

    /**
     * @brief Set the write complete callback.
     *
     * @param cb The callback is called when data to send is written to the
     * socket of a connection.
     */
    void setWriteCompleteCallback(const WriteCompleteCallback &cb)
    {
        writeCompleteCallback_ = cb;
    }
    void setWriteCompleteCallback(WriteCompleteCallback &&cb)
    {
        writeCompleteCallback_ = std::move(cb);
    }

    /**
     * @brief Set the before listen setsockopt callback.
     *
     * @param cb This callback will be called before the listen
     */
    void setBeforeListenSockOptCallback(SockOptCallback cb);
    /**
     * @brief Set a callback invoked after listen succeeds, on the acceptor loop.
     * Configure before start. The socket remains owned by the server.
     */
    void setAfterListenSockOptCallback(SockOptCallback cb);
    /**
     * @brief Set the after accept setsockopt callback.
     *
     * @param cb This callback will be called after accept
     */
    void setAfterAcceptSockOptCallback(SockOptCallback cb);

    /**
     * @brief Get the name of the server.
     *
     * @return const std::string&
     */
    const std::string &name() const
    {
        return serverName_;
    }

    /**
     * @brief Get the IP and port string of the server.
     *
     * @return const std::string
     */
    std::string ipPort() const;

    /**
     * @brief Get the address of the server.
     *
     * @return const trantor::InetAddress&
     */
    const trantor::InetAddress &address() const;

    /**
     * @brief Get the event loop of the server.
     *
     * @return EventLoop*
     */
    EventLoop *getLoop() const
    {
        return loop_;
    }

    /**
     * @brief Get the I/O event loops of the server.
     *
     * @return std::vector<EventLoop *>
     */
    std::vector<EventLoop *> getIoLoops() const
    {
        return {ioLoops_.begin(), ioLoops_.end()};
    }

    /**
     * @brief An idle connection is a connection that has no read or write, kick
     * off it after timeout seconds.
     *
     * @param timeout
     */
    void kickoffIdleConnections(size_t timeout)
    {
        loop_->runInLoop([this, timeout]() {
            assert(!started_);
            idleTimeout_ = timeout;
        });
    }

    /**
     * @brief Enable SSL encryption.
     *
     * @param certPath The path of the certificate file.
     * @param keyPath The path of the private key file.
     * @param useOldTLS If true, the TLS 1.0 and 1.1 are supported by the
     * server.
     * @param sslConfCmds The commands used to call the SSL_CONF_cmd function in
     * OpenSSL.
     * @param caPath The path of the certificate authority file.
     * @note It's well known that TLS 1.0 and 1.1 are not considered secure in
     * 2020. And it's a good practice to only use TLS 1.2 and above.
     */
    [[deprecated("Use enableSSL(TLSPolicyPtr) instead")]] void enableSSL(
        const std::string &certPath,
        const std::string &keyPath,
        bool useOldTLS = false,
        const std::vector<std::pair<std::string, std::string>> &sslConfCmds =
            {},
        const std::string &caPath = "");
    /**
     * @brief Enable SSL encryption.
     */
    void enableSSL(TLSPolicyPtr policy)
    {
        policyPtr_ = std::move(policy);
        sslContextPtr_ = newSSLContext(*policyPtr_, true);
    }

    /**
     * @brief Reload the SSL context.
     * @note Call this function when the certificate or private key is updated.
     * The server will reload the SSL context and use the new certificate and
     * private key. new connections will use the new SSL context.
     */
    void reloadSSL();

  private:
    void handleCloseInLoop(const TcpConnectionPtr &connectionPtr);
    void newConnection(int fd, const InetAddress &peer);
    void connectionClosed(const TcpConnectionPtr &connectionPtr);

    EventLoop *loop_;
    std::unique_ptr<Acceptor> acceptorPtr_;
    std::string serverName_;
    PooledHashMap<TcpConnectionPtr, uint8_t> connSet_{BlockMemPool::global()};
    std::shared_ptr<TcpCallbacks> connectionCallbacks_;
    RecvMessageCallback recvMessageCallback_;
    std::function<void(TcpConnection &, MsgBuffer *)> borrowedReceiveCallback_;
    ConnectionCallback connectionCallback_;
    WriteCompleteCallback writeCompleteCallback_;

    size_t idleTimeout_{0};
    std::map<EventLoop *, std::shared_ptr<TimingWheel>> timingWheelMap_;

    // `loopPoolPtr_` may and may not hold the internal thread pool.
    // We should not access it directly in codes.
    // Instead, we should use its delegation variable `ioLoops_`.
    std::shared_ptr<EventLoopThreadPool> loopPoolPtr_;
    // If one of `setIoLoopNum()`, `setIoLoopThreadPool()` and `setIoLoops()` is
    // called, `ioLoops_` will hold the loops passed in.
    // Otherwise, it should contain only one element, which is `loop_`.
    PooledVector<EventLoop *> ioLoops_{BlockMemPool::global()};
    size_t nextLoopIdx_{0};
    size_t numIoLoops_{0};

#ifndef _WIN32
    class IgnoreSigPipe
    {
      public:
        IgnoreSigPipe()
        {
            ::signal(SIGPIPE, SIG_IGN);
            LOG_TRACE << "Ignore SIGPIPE";
        }
    };

    IgnoreSigPipe initObj;
#endif
    bool started_{false};
    size_t initialReadBufferBytes_{MsgBuffer::kDefaultInitialReadBufferBytes};
    bool tcpNoDelay_{true};
    bool tcpKeepAlive_{true};
    TLSPolicyPtr policyPtr_{nullptr};
    SSLContextPtr sslContextPtr_{nullptr};
};

}  // namespace trantor
