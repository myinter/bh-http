/**
 *
 *  @file TcpConnectionImpl.cc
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

#ifndef _WIN32
#include <sys/uio.h>
#include <sys/ioctl.h>
#endif
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include "TcpConnectionImpl.h"
#include "TlsDiagnostics.h"
#include "Socket.h"
#include "Channel.h"
#include <trantor/utils/Utilities.h>
#include <algorithm>
#include <cstring>
#include <limits>
#include <mutex>
#ifdef __linux__
#include <sys/sendfile.h>
#include <poll.h>
#endif
#ifdef __APPLE__
#include <sys/types.h>
#include <sys/socket.h>
#endif
#include <sys/types.h>
#ifndef _WIN32
#include <unistd.h>
#endif

using namespace trantor;

// 每轮事件循环中流式/文件节点最多发送的字节数，超过后把事件循环让给同一循环上的其它连接。
// 原先该上限写在 sendNodeInLoop 内部，每个节点都会重新获得 64 KiB 预算；
// 现在改为由调用方传入，在 writeCallback 中按回调累计，保证排队多个节点时总预算仍然有界。
static constexpr size_t kMaxStreamBytesPerLoopTurn = 64 * 1024;

#ifdef _WIN32
// Winsock does not set errno, and WSAGetLastError() has different values than
// errno socket errors
#undef EWOULDBLOCK
#define EWOULDBLOCK WSAEWOULDBLOCK
#undef EPIPE
#define EPIPE WSAENOTCONN
#undef ECONNRESET
#define ECONNRESET WSAECONNRESET
#endif
static inline bool isEAGAIN()
{
    if (errno == EWOULDBLOCK || errno == EAGAIN || errno == 0)
    {
        LOG_TRACE << "write buffer is full";
        return true;
    }
    else if (errno == EPIPE || errno == ECONNRESET)
    {
#ifdef _WIN32
        LOG_TRACE << "WSAENOTCONN or WSAECONNRESET, errno=" << errno;
#else
        LOG_TRACE << "EPIPE or ECONNRESET, errno=" << errno;
#endif
        LOG_TRACE << "send node in loop: return on connection closed";
        return false;
    }
    else
    {
        // TODO: any others?
        LOG_SYSERR << "send node in loop: return on unexpected error(" << errno
                   << ")";
        return false;
    }
}

static bool isTrackedPendingNode(const BufferNodePtr &node) noexcept
{
    return node && !node->isFile() && !node->isStream() && !node->isAsync();
}

TcpConnectionImpl::TcpConnectionImpl(EventLoop *loop,
                                     int socketfd,
                                     const InetAddress &peerAddr,
                                     TLSPolicyPtr policy,
                                     SSLContextPtr ctx,
                                     size_t initialReadBufferBytes,
                                     bool tcpNoDelay,
                                     bool tcpKeepAlive)
    : loop_(loop),
      ioChannel_(loop, socketfd),
      socket_(socketfd),
      readBuffer_(initialReadBufferBytes > MsgBuffer::kBufferOffset
                      ? initialReadBufferBytes - MsgBuffer::kBufferOffset
                      : size_t{0},
                  MsgBuffer::LazyInit{}),
      peerAddr_(peerAddr)
{
    LOG_TRACE << "new connection:" << peerAddr.toIpPort();
    ioChannel_.setRawCallbacks(
        this,
        [](void *p) { static_cast<TcpConnectionImpl *>(p)->readCallback(); },
        [](void *p) { static_cast<TcpConnectionImpl *>(p)->writeCallback(); },
        [](void *p) { static_cast<TcpConnectionImpl *>(p)->handleClose(); },
        [](void *p) { static_cast<TcpConnectionImpl *>(p)->handleError(); });
    // 连接级 socket 选项可由监听接口配置：CON-1M 等长连接场景可关闭
    // 内核 keepalive 以省去 1M socket 的定时器与 setsockopt 开销。
    if (tcpKeepAlive)
        socket_.setKeepAlive(true);
    // HTTP/1.1 短响应、TLS 记录和 WebSocket 小帧经常需要多次 write；
    // 默认关闭 Nagle，避免等待对端 ACK / delayed ACK 造成的延迟抖动。
    if (tcpNoDelay)
        socket_.setTcpNoDelay(true);

    if (policy != nullptr)
    {
        tlsHandshakePending_ = true;
        tlsProviderPtr_ =
            newTLSProvider(this, std::move(policy), std::move(ctx));
#ifndef _WIN32
        tlsProviderPtr_->initialFd = socket_.fd();
#endif
        tlsProviderPtr_->setWriteCallback(onSslWrite);
        tlsProviderPtr_->setErrorCallback(onSslError);
        tlsProviderPtr_->setHandshakeCallback(onHandshakeFinished);
        tlsProviderPtr_->setMessageCallback(onSslMessage);
        // This is triggered when peer sends a close alert
        tlsProviderPtr_->setCloseCallback(onSslCloseAlert);
    }
}
const InetAddress &TcpConnectionImpl::localAddr() const
{
    // 本地地址只在真正被读取时通过 getsockname 解析一次。
    // 大多数连接从不调用 localAddr()，延迟解析既省去 connect 时的系统调用，
    // 也把 36B 的缓存状态移出每个连接对象（仅首次访问时池化分配）。
    if (!localAddrState_)
        localAddrState_ = make_segmented_raw_local<LocalAddrState>();
    std::call_once(localAddrState_->once, [this]() {
        localAddrState_->addr = InetAddress(Socket::getLocalAddr(socket_.fd()));
    });
    return localAddrState_->addr;
}

TcpConnectionImpl::~TcpConnectionImpl()
{
    std::size_t readableTlsBytes = 0;
    if (tlsProviderPtr_)
    {
        readableTlsBytes = tlsProviderPtr_->getBufferedData().readableBytes();
    }
    if (!writeBufferList_.empty())
    {
        LOG_DEBUG << "write node list size: " << writeBufferList_.size()
                  << " first node is file? "
                  << writeBufferList_.front()->isFile()
                  << " first node is stream? "
                  << writeBufferList_.front()->isStream()
                  << " first node is async? "
                  << writeBufferList_.front()->isAsync() << " first node size: "
                  << writeBufferList_.front()->remainingBytes()
                  << " buffered TLS data size: " << readableTlsBytes;
    }
    else if (readableTlsBytes != 0)
    {
        LOG_DEBUG << "write node list size: 0 buffered TLS data size: "
                  << readableTlsBytes;
    }
    // send a close alert to peer if we are still connected
    if (tlsProviderPtr_ && status_ == ConnStatus::Connected)
        tlsProviderPtr_->close();
    releaseTlsPendingState();
    reset_segmented_raw_local(localAddrState_);
}

void TcpConnectionImpl::readCallback()
{
    // LOG_TRACE<<"read Callback";
    loop_->assertInLoopThread();
    // 单次事件循环最多读取 64 KiB，与发送侧的每轮预算保持一致，
    // 防止持续有数据的连接独占事件循环，让同一循环上的其它连接有机会被处理。
    if (tlsProviderPtr_ && tlsProviderPtr_->direct)
    {
        // SSL_write can need inbound control records. Retry the saved
        // operation first, without spinning on a continuously writable fd.
        if (tlsProviderPtr_->writeNeedsRead)
        {
            if (!ioChannel_.isWriting()) ioChannel_.enableWriting();
            writeCallback();
            if (disconnected() || tlsProviderPtr_->writeNeedsRead) return;
        }
        const auto before = tlsProviderPtr_->received;
        tlsProviderPtr_->recvData(nullptr);
        bytesReceived_ = tlsProviderPtr_->received;
        if (bytesReceived_ != before) extendLife();
        if (!disconnected() && tlsProviderPtr_->wantWrite && !ioChannel_.isWriting())
            ioChannel_.enableWriting();
        return;
    }
    static constexpr size_t kMaxReadBytesPerLoopTurn = 64 * 1024;

    int ret = 0;
    size_t totalRead = 0;
    bool peerClosed = false;
    bool closeOnError = false;

    while (totalRead < kMaxReadBytesPerLoopTurn)
    {
        size_t offered = 0;
        ssize_t n;
#ifdef BH_NET_PICOTLS
        // A warm picotls connection usually receives a complete small request
        // in one contiguous read. Keep the existing drain, fairness budget and
        // error handling. Partial records still use readFd's growth policy.
        if (tlsProviderPtr_ && tlsProviderPtr_->initialFd >= 0 && !tlsHandshakePending_ &&
            !readBuffer_.readableBytes() && readBuffer_.writableBytes())
        {
            offered = std::min(readBuffer_.writableBytes(), kMaxReadBytesPerLoopTurn - totalRead);
            n = ::read(socket_.fd(), readBuffer_.beginWrite(), offered);
            if (n > 0) readBuffer_.hasWritten(static_cast<size_t>(n));
            else if (n < 0) ret = errno;
        }
        else
#endif
        {
            n = readBuffer_.readFd(socket_.fd(), &ret, &offered,
                                   kMaxReadBytesPerLoopTurn - totalRead);
        }
        // LOG_TRACE<<"read "<<n<<" bytes from socket";
        if (n == 0)
        {
            // 对端关闭了写方向。若本轮已经读到数据，先派发数据再关闭连接。
            peerClosed = true;
            break;
        }
        if (n < 0)
        {
            if (errno == EINTR)
            {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK)
            {
                LOG_TRACE << "EAGAIN, errno=" << errno
                          << " fd=" << socket_.fd();
                break;
            }
            if (errno == EPIPE || errno == ECONNRESET)
            {
#ifdef _WIN32
                LOG_TRACE << "WSAENOTCONN or WSAECONNRESET, errno=" << errno
                          << " fd=" << socket_.fd();
#else
                LOG_TRACE << "EPIPE or ECONNRESET, errno=" << errno
                          << " fd=" << socket_.fd();
#endif
                // 保持原有行为：这类错误不在读回调中直接关闭连接，
                // 本轮已经读到的数据仍交给上层处理。
                break;
            }
#ifdef _WIN32
            if (errno == WSAECONNABORTED)
            {
                LOG_TRACE << "WSAECONNABORTED, errno=" << errno;
            }
            else
#endif
            {
                LOG_SYSERR << "read socket error";
            }
            closeOnError = true;
            break;
        }
        totalRead += static_cast<size_t>(n);
        // 没有读满本次提供的空间，说明内核当前已没有立即可读的数据；
        // 直接结束本轮，省掉对小请求再探测一次 EAGAIN 的多余系统调用。
        // 若之后还有数据到达，水平触发的 kqueue/epoll 会再次唤醒本连接。
        if (static_cast<size_t>(n) < offered)
        {
            break;
        }
#ifndef _WIN32
        // The parser only runs after this drain. If a small first read filled
        // the buffer, size the second read from queued bytes, never from an
        // untrusted Content-Length. No extra syscall on a short first read.
        constexpr size_t bulkSize = 16 * 1024 - MsgBuffer::kBufferOffset;
        const size_t have = readBuffer_.readableBytes();
        if (totalRead == offered && have < bulkSize / 2)
        {
            int waiting = 0;
            if (::ioctl(socket_.fd(), FIONREAD, &waiting) == 0 && waiting >= 4096)
                readBuffer_.ensureWritableBytes(bulkSize - have);
        }
#endif
    }

    if (totalRead > 0)
    {
        extendLife();
        bytesReceived_ += totalRead;
        if (tlsProviderPtr_)
        {
            tlsProviderPtr_->recvData(&readBuffer_);
        }
        else if (encryptionPending_)
        {
            // The peer may pipeline its first TLS record behind the plaintext
            // STARTTLS exchange. Retain it until all pre-upgrade writes have
            // drained and the TLS provider is installed.
        }
        else
        {
            invokeRecvMsgCallback(shared_from_this(), &readBuffer_);
        }
    }

    // 关闭路径放在数据派发之后，并检查当前状态，避免上层回调已经主动关闭连接时重复触发关闭回调。
    if ((peerClosed || closeOnError) && status_ != ConnStatus::Disconnected)
    {
        handleClose();
    }
}
void TcpConnectionImpl::enableKickingOff(size_t timeout,
                                          const std::shared_ptr<TimingWheel> &wheel)
{
    assert(wheel && wheel->getLoop() == loop_ && timeout > 0);
    if (!loop_->isInLoopThread())
    {
        loop_->runInLoop([self = shared_from_this(), timeout, wheel] {
            self->enableKickingOff(timeout, wheel);
        });
        return;
    }
    if (status_ == ConnStatus::Disconnected) return;
    timingWheelWeakPtr_ = wheel;
    idleTimeout_ = timeout;
    lastActiveTime_ = std::chrono::steady_clock::now();
    wheel->scheduleIdle(*this, std::chrono::seconds(timeout));
}

void TcpConnectionImpl::keepAlive()
{
    if (!loop_->isInLoopThread())
    {
        loop_->runInLoop([self = shared_from_this()] { self->keepAlive(); });
        return;
    }
    cancelIdle();
    idleTimeout_ = 0;
    idleTimeoutBackup_ = 0;
}

void TcpConnectionImpl::extendLife()
{
    if (idleTimeout_.load(std::memory_order_relaxed))
        lastActiveTime_ = std::chrono::steady_clock::now();
}

void TcpConnectionImpl::onKickoffExpired()
{
    const auto timeout = idleTimeout_.load(std::memory_order_relaxed);
    if (!timeout || status_ == ConnStatus::Disconnected) return;
    const auto remaining = lastActiveTime_ + std::chrono::seconds(timeout) -
                           std::chrono::steady_clock::now();
    if (remaining > std::chrono::steady_clock::duration::zero())
    {
        if (auto wheel = timingWheelWeakPtr_.lock())
            wheel->scheduleIdle(*this, remaining);
        return;
    }
    // The receive buffer can still be borrowed by an active message callback.
    // Only reclaim it on actual expiry, never while renewing an active link.
    if (!readBuffer_.readableBytes() && !encryptionPending_ && !tlsHandshakePending_)
        readBuffer_.releaseStorage();
    forceClose();
}

bool TcpConnectionImpl::outputPending() const
{
    loop_->assertInLoopThread();
    return !writeBufferList_.empty() || hasPendingTlsWrites() ||
           (tlsProviderPtr_ && (tlsProviderPtr_->wantWrite ||
                               tlsProviderPtr_->getBufferedData().readableBytes()));
}

void TcpConnectionImpl::writeCallback()
{
    loop_->assertInLoopThread();
    if (ioChannel_.isWriting())
    {
        if (tlsProviderPtr_)
        {
            bool sentAll = tlsProviderPtr_->sendBufferedData();
            if (tlsProviderPtr_->direct && bytesSent_ != tlsProviderPtr_->sent)
            {
                bytesSent_ = tlsProviderPtr_->sent;
                extendLife();
            }
            if (disconnected()) return;
            if (!sentAll)
            {
                if (tlsProviderPtr_->writeNeedsRead) ioChannel_.disableWriting();
                return;
            }
        }
        // 每轮事件循环为流式/文件节点共享 64 KiB 发送预算：
        // 预算按整个回调累计，而不是在每次 sendNodeInLoop 调用里重新开始，
        // 避免队列里多个节点叠加后绕过单连接限流。
        // 内存响应节点的数据已经全部就绪，直接写入内核缓冲区即可，不受此预算限制，
        // 这样大体积已编码响应不会被拆成多次事件循环往返。
        size_t streamBytesLeft = kMaxStreamBytesPerLoopTurn;
        while (!writeBufferList_.empty())
        {
            auto &nodePtr = writeBufferList_.front();
            if (nodePtr->remainingBytes() == 0)
            {
                if (!nodePtr->isAsync() || !nodePtr->available())
                {
                    // finished sending
                    writeBufferList_.pop_front();
                }
                else
                {
                    // the first node is an async node and is available
                    ioChannel_.disableWriting();
                    return;
                }
            }
            else
            {
                const bool limited = nodePtr->isStream() || nodePtr->isFile();
                if (limited && streamBytesLeft == 0)
                {
                    // 本轮预算已用完：保持可写事件，下一轮事件循环再继续。
                    if (!ioChannel_.isWriting())
                        ioChannel_.enableWriting();
                    return;
                }
                const size_t nodeBudget =
                    limited ? streamBytesLeft : std::numeric_limits<size_t>::max();
                const long long beforeBytes = nodePtr->remainingBytes();
                // continue sending
                auto n = sendNodeInLoop(nodePtr, nodeBudget);
                const long long afterBytes = nodePtr->remainingBytes();
                if (isTrackedPendingNode(nodePtr) && beforeBytes > afterBytes) {
                    const auto consumed = static_cast<std::size_t>(beforeBytes - afterBytes);
                    std::size_t cur = pendingWriteBytes_.load(std::memory_order_relaxed);
                    while (cur != 0 &&
                           !pendingWriteBytes_.compare_exchange_weak(
                               cur, cur > consumed ? cur - consumed : 0,
                               std::memory_order_relaxed)) {}
                }
                if (limited && n > 0)
                {
                    const auto sent = static_cast<size_t>(n);
                    streamBytesLeft =
                        sent >= streamBytesLeft ? 0 : streamBytesLeft - sent;
                }
                if (nodePtr->remainingBytes() > 0 || n < 0)
                    return;
            }
        }
        assert(writeBufferList_.empty());

        if (encryptionPending_)
        {
            startPendingEncryption();
        }

        if (tlsProviderPtr_ == nullptr ||
            tlsProviderPtr_->getBufferedData().readableBytes() == 0)
        {
            ioChannel_.disableWriting();
            if (status_ == ConnStatus::Disconnecting)
            {
                socket_.closeWrite();
                if (peerTlsClosed_) handleClose();
            }
            else if (closeOnEmpty_)
            {
                shutdown();
            }
            else
            {
                invokeWriteCompleteCallback(shared_from_this());
            }
        }
    }
    else
    {
        LOG_SYSERR << "no writing but write callback called";
    }
}
void TcpConnectionImpl::connectEstablished()
{
    establish(0, nullptr);
}

void TcpConnectionImpl::establish(size_t timeout, std::shared_ptr<TimingWheel> wheel)
{
    // Only the acceptor initializes the timeout before publishing this task.
    // Keep both owners alive without a third capture or nested loop dispatch.
    if (wheel) idleTimeout_.store(timeout, std::memory_order_relaxed);
    auto start = [thisPtr = shared_from_this(), wheel = std::move(wheel)] {
        LOG_TRACE << "connectEstablished";
        assert(thisPtr->status_ == ConnStatus::Connecting);
        if (wheel)
            thisPtr->enableKickingOff(thisPtr->idleTimeout_.load(std::memory_order_relaxed), wheel);
        // TcpServer / TcpClient 会在连接关闭后把 connectDestroyed() 投递回连接所属循环，
        // 并由投递任务持续持有连接引用直到当前事件轮次结束，因此事件分发期间对象必定存活，
        // 不再需要在每个就绪事件里 weak_ptr::lock() 维护一次原子引用计数。
        thisPtr->ioChannel_.enableReading();
        thisPtr->status_ = ConnStatus::Connected;

        if (thisPtr->tlsProviderPtr_)
            thisPtr->tlsProviderPtr_->startEncryption();
        else
            thisPtr->invokeConnectionCallback(thisPtr);
    };
    static_assert(sizeof(start) <= 32, "connection setup must fit PooledFunc inline storage");
    loop_->runInLoop(std::move(start));
}
void TcpConnectionImpl::handleClose()
{
    LOG_TRACE << "connection closed, fd=" << socket_.fd();
    LOG_TRACE << "write buffer size: " << writeBufferList_.size();
    if (!writeBufferList_.empty())
    {
        LOG_TRACE << writeBufferList_.front()->isFile();
        LOG_TRACE << writeBufferList_.front()->isStream();
    }
    loop_->assertInLoopThread();
    cancelIdle();
    status_ = ConnStatus::Disconnected;
    ioChannel_.disableAll();
    //  ioChannel_.remove();
    auto guardThis = shared_from_this();
    invokeConnectionCallback(guardThis);
    if (hasCloseCallback())
    {
        LOG_TRACE << "to call close callback";
        invokeCloseCallback(guardThis);
    }
    releaseTlsPendingState();
    reset_segmented_raw_local(localAddrState_);
    releaseThreadLocalResources();
}
void TcpConnectionImpl::handleError()
{
    int err = socket_.getSocketError();
    if (err == 0)
        return;
    if (err == EPIPE ||
#ifndef _WIN32
        err == EBADMSG ||  // ??? 104=EBADMSG
#endif
        err == ECONNRESET)
    {
        LOG_TRACE << "[" << localAddr().toIpPort() << "--"
                  << peerAddr_.toIpPort() << "] - SO_ERROR = " << err << " "
                  << strerror_tl(err);
    }
    else
    {
        LOG_ERROR << "[" << localAddr().toIpPort() << "--"
                  << peerAddr_.toIpPort() << "] - SO_ERROR = " << err << " "
                  << strerror_tl(err);
    }
}
void TcpConnectionImpl::setTcpNoDelay(bool on)
{
    socket_.setTcpNoDelay(on);
}
void TcpConnectionImpl::connectDestroyed()
{
    loop_->assertInLoopThread();
    cancelIdle();
    if (status_ == ConnStatus::Connected)
    {
        status_ = ConnStatus::Disconnected;
        ioChannel_.disableAll();

        invokeConnectionCallback(shared_from_this());
    }
    ioChannel_.remove();
}
void TcpConnectionImpl::shutdown()
{
    auto thisPtr = shared_from_this();
    loop_->runInLoop([thisPtr]() {
        if (thisPtr->status_ == ConnStatus::Connected)
        {
            if (thisPtr->tlsProviderPtr_)
            {
                // there's still data to be sent, so we can't close the
                // connection just yet
                if (thisPtr->tlsProviderPtr_->getBufferedData()
                            .readableBytes() != 0 ||
                    !thisPtr->writeBufferList_.empty() ||
                    !thisPtr->hasPendingTlsWrites())
                {
                    thisPtr->closeOnEmpty_ = true;
                    return;
                }
                thisPtr->tlsProviderPtr_->close();
                if (thisPtr->disconnected()) return;
                if (thisPtr->tlsProviderPtr_->wantWrite &&
                    !thisPtr->ioChannel_.isWriting())
                    thisPtr->ioChannel_.enableWriting();
            }
            if (thisPtr->tlsProviderPtr_ == nullptr &&
                !thisPtr->writeBufferList_.empty())
            {
                thisPtr->closeOnEmpty_ = true;
                return;
            }
            thisPtr->status_ = ConnStatus::Disconnecting;
            if (!thisPtr->ioChannel_.isWriting())
            {
                thisPtr->socket_.closeWrite();
                if (thisPtr->peerTlsClosed_) thisPtr->handleClose();
            }
        }
    });
}

void TcpConnectionImpl::forceClose()
{
    auto thisPtr = shared_from_this();
    loop_->runInLoop([thisPtr]() {
        if (thisPtr->status_ == ConnStatus::Connected ||
            thisPtr->status_ == ConnStatus::Disconnecting)
        {
            thisPtr->status_ = ConnStatus::Disconnecting;
            thisPtr->handleClose();

            if (thisPtr->tlsProviderPtr_)
                thisPtr->tlsProviderPtr_->close();
        }
    });
}
#ifndef _WIN32
void TcpConnectionImpl::sendInLoop(const void *buffer, size_t length)
#else
void TcpConnectionImpl::sendInLoop(const char *buffer, size_t length)
#endif
{
    loop_->assertInLoopThread();
    if (status_ != ConnStatus::Connected)
    {
        LOG_DEBUG << "Connection is not connected,give up sending";
        return;
    }
    if (encryptionPending_ || tlsHandshakePending_)
    {
        auto &pending = ensureTlsPendingState().pendingTlsWriteBufferList;
        if (pending.empty() || !pending.back()->canAppend())
        {
            pending.push_back(BufferNode::newMemBufferNode());
        }
        pending.back()->append(static_cast<const char *>(buffer), length);
        pendingWriteBytes_.fetch_add(length, std::memory_order_relaxed);
        if (hasHighWaterMarkCallback() &&
            pending.back()->remainingBytes() >
                static_cast<long long>(highWaterMarkLen_))
        {
            notifyHighWaterMark(shared_from_this(),
                                pending.back()->remainingBytes());
        }
        return;
    }
    ssize_t sendLen = 0;
    if (!ioChannel_.isWriting() && writeBufferList_.empty())
    {
        // send directly
        sendLen = writeInLoop(buffer, length);
        if (sendLen < 0)
        {
            LOG_TRACE << "write error";
            return;
        }
        length -= sendLen;
    }
    if (length > 0 && status_ == ConnStatus::Connected)
    {
        BH_TLS_TRACE(if (tlsProviderPtr_) tls_diag::queuedBytes += length;)
        if (writeBufferList_.empty() || !writeBufferList_.back()->canAppend())
        {
            writeBufferList_.push_back(BufferNode::newMemBufferNode());
        }
        writeBufferList_.back()->append(static_cast<const char *>(buffer) +
                                            sendLen,
                                        length);
        pendingWriteBytes_.fetch_add(length, std::memory_order_relaxed);
        if (hasHighWaterMarkCallback() &&
            writeBufferList_.back()->remainingBytes() >
                static_cast<long long>(highWaterMarkLen_))
        {
            notifyHighWaterMark(shared_from_this(),
                                writeBufferList_.back()->remainingBytes());
        }
        if (hasHighWaterMarkCallback() && tlsProviderPtr_ &&
            tlsProviderPtr_->getBufferedData().readableBytes() >
                highWaterMarkLen_)
        {
            notifyHighWaterMark(
                shared_from_this(),
                tlsProviderPtr_->getBufferedData().readableBytes());
        }
    }
}
// The order of data sending should be same as the order of calls of send()
void TcpConnectionImpl::send(const std::shared_ptr<std::string> &msgPtr)
{
    if (loop_->isInLoopThread())
    {
        sendInLoop(msgPtr->data(), msgPtr->length());
    }
    else
    {
        loop_->queueInLoop([thisPtr = shared_from_this(), msgPtr]() {
            thisPtr->sendInLoop(msgPtr->data(), msgPtr->length());
        });
    }
}
// The order of data sending should be same as the order of calls of send()
void TcpConnectionImpl::send(const std::shared_ptr<MsgBuffer> &msgPtr)
{
    if (loop_->isInLoopThread())
    {
        sendInLoop(msgPtr->peek(), msgPtr->readableBytes());
    }
    else
    {
        loop_->queueInLoop([thisPtr = shared_from_this(), msgPtr]() {
            thisPtr->sendInLoop(msgPtr->peek(), msgPtr->readableBytes());
        });
    }
}
void TcpConnectionImpl::send(const char *msg, size_t len)
{
    if (loop_->isInLoopThread())
    {
        sendInLoop(msg, len);
    }
    else
    {
        auto buffer = make_segmented_shared<std::string>(msg, len);
        loop_->queueInLoop(
            [thisPtr = shared_from_this(), buffer = std::move(buffer)]() {
                thisPtr->sendInLoop(buffer->data(), buffer->length());
            });
    }
}
void TcpConnectionImpl::send(const void *msg, size_t len)
{
    if (loop_->isInLoopThread())
    {
#ifndef _WIN32
        sendInLoop(msg, len);
#else
        sendInLoop(static_cast<const char *>(msg), len);
#endif
    }
    else
    {
        auto buffer =
            make_segmented_shared<std::string>(static_cast<const char *>(msg), len);
        loop_->queueInLoop(
            [thisPtr = shared_from_this(), buffer = std::move(buffer)]() {
                thisPtr->sendInLoop(buffer->data(), buffer->length());
            });
    }
}
void TcpConnectionImpl::send(const std::string &msg)
{
    if (loop_->isInLoopThread())
    {
        sendInLoop(msg.data(), msg.length());
    }
    else
    {
        loop_->queueInLoop([thisPtr = shared_from_this(), msg]() {
            thisPtr->sendInLoop(msg.data(), msg.length());
        });
    }
}
void TcpConnectionImpl::send(std::string &&msg)
{
    if (loop_->isInLoopThread())
    {
        sendInLoop(msg.data(), msg.length());
    }
    else
    {
        loop_->queueInLoop(
            [thisPtr = shared_from_this(), msg = std::move(msg)]() {
                thisPtr->sendInLoop(msg.data(), msg.length());
            });
    }
}

void TcpConnectionImpl::send(const MsgBuffer &buffer)
{
    if (loop_->isInLoopThread())
    {
        sendInLoop(buffer.peek(), buffer.readableBytes());
    }
    else
    {
        loop_->queueInLoop([thisPtr = shared_from_this(), buffer]() {
            thisPtr->sendInLoop(buffer.peek(), buffer.readableBytes());
        });
    }
}

void TcpConnectionImpl::send(MsgBuffer &&buffer)
{
    if (loop_->isInLoopThread())
    {
        sendInLoop(buffer.peek(), buffer.readableBytes());
    }
    else
    {
        loop_->queueInLoop(
            [thisPtr = shared_from_this(), buffer = std::move(buffer)]() {
                thisPtr->sendInLoop(buffer.peek(), buffer.readableBytes());
            });
    }
}
void TcpConnectionImpl::sendFile(const char *fileName,
                                 long long offset,
                                 long long length)
{
    assert(fileName);
#ifdef _WIN32
    sendFile(utils::toWidePath(fileName).c_str(), offset, length);
#else   // _WIN32
    auto fileNode = BufferNode::newFileBufferNode(fileName, offset, length);

    if (!fileNode->available())
    {
        LOG_SYSERR << fileName << " open error";
        return;
    }

    sendOwnedNode(std::move(fileNode));
#endif  // _WIN32
}

void TcpConnectionImpl::sendFile(const wchar_t *fileName,
                                 long long offset,
                                 long long length)
{
    assert(fileName);
#ifndef _WIN32
    sendFile(utils::toNativePath(fileName).c_str(), offset, length);
#else
    auto fileNode = BufferNode::newFileBufferNode(fileName, offset, length);
    if (!fileNode->available())
    {
        LOG_SYSERR << fileName << " open error";
        return;
    }
    sendOwnedNode(std::move(fileNode));
#endif  // _WIN32
}

void TcpConnectionImpl::sendBuffers(std::shared_ptr<MsgBuffer> header,
                                    std::shared_ptr<const void> bodyOwner,
                                    std::string_view body)
{
    sendOwnedNode(BufferNode::newSharedBufferNode(
        std::move(header), std::move(bodyOwner), body));
}

void TcpConnectionImpl::sendBuffers(std::shared_ptr<MsgBuffer> header,
                                    std::string_view inlineBody)
{
    auto node = BufferNode::newInlineBufferNode(header, inlineBody);
    if (!node) {
        send(header);
        send(inlineBody.data(), inlineBody.size());
        return;
    }
    sendOwnedNode(std::move(node));
}

void TcpConnectionImpl::sendOwnedNode(BufferNodePtr node)
{
    if (!loop_->isInLoopThread())
    {
        loop_->queueInLoop([self = shared_from_this(), node = std::move(node)]() mutable {
            self->sendOwnedNode(std::move(node));
        });
        return;
    }
    if (status_ != ConnStatus::Connected || node->remainingBytes() == 0)
        return;
    if (encryptionPending_ || tlsHandshakePending_)
    {
        if (isTrackedPendingNode(node))
            pendingWriteBytes_.fetch_add(static_cast<std::size_t>(node->remainingBytes()),
                                         std::memory_order_relaxed);
        ensureTlsPendingState().pendingTlsWriteBufferList.push_back(std::move(node));
        return;
    }
    const bool limitedNode = node->isStream() || node->isFile();
    const size_t directBudget =
        limitedNode ? kMaxStreamBytesPerLoopTurn : std::numeric_limits<size_t>::max();
    if (writeBufferList_.empty() && sendNodeInLoop(node, directBudget) < 0)
        return;
    if (node->remainingBytes() > 0)
    {
        if (!ioChannel_.isWriting())
            ioChannel_.enableWriting();
        const auto remaining = node->remainingBytes();
        BH_TLS_TRACE(if (tlsProviderPtr_) tls_diag::queuedBytes += static_cast<size_t>(remaining);)
        if (isTrackedPendingNode(node))
            pendingWriteBytes_.fetch_add(static_cast<std::size_t>(remaining),
                                         std::memory_order_relaxed);
        writeBufferList_.push_back(std::move(node));
        if (hasHighWaterMarkCallback() && remaining > static_cast<long long>(highWaterMarkLen_))
            notifyHighWaterMark(shared_from_this(), remaining);
    }
}

void TcpConnectionImpl::sendStream(
    std::function<std::size_t(char *, std::size_t)> callback)
{
    auto node = BufferNode::newStreamBufferNode(std::move(callback));
    if (loop_->isInLoopThread())
    {
        if (encryptionPending_ || tlsHandshakePending_)
        {
            ensureTlsPendingState().pendingTlsWriteBufferList.push_back(std::move(node));
            return;
        }
        if (writeBufferList_.empty())
        {
            auto n = sendNodeInLoop(node, kMaxStreamBytesPerLoopTurn);
            if (node->remainingBytes() > 0 && n >= 0)
                writeBufferList_.push_back(std::move(node));
            return;
        }
        else
        {
            writeBufferList_.push_back(std::move(node));
        }
    }
    else
    {
        loop_->queueInLoop([thisPtr = shared_from_this(),
                            node = std::move(node)]() mutable {
            LOG_TRACE << "Push send stream to list";
            if (thisPtr->encryptionPending_ || thisPtr->tlsHandshakePending_)
            {
                thisPtr->ensureTlsPendingState().pendingTlsWriteBufferList.push_back(std::move(node));
                return;
            }
            if (thisPtr->writeBufferList_.empty())
            {
                auto n = thisPtr->sendNodeInLoop(node, kMaxStreamBytesPerLoopTurn);
                if (node->remainingBytes() > 0 && n >= 0)
                    thisPtr->writeBufferList_.push_back(std::move(node));
            }
            else
            {
                thisPtr->writeBufferList_.push_back(std::move(node));
            }
        });
    }
}

ssize_t TcpConnectionImpl::sendNodeInLoop(const BufferNodePtr &nodePtr,
                                          size_t budgetLimit)
{
    loop_->assertInLoopThread();
#if defined(__linux__) || defined(__APPLE__)
    if (nodePtr->isFile() && !tlsProviderPtr_)
    {
        static const long long kMaxSendBytes = 0x7ffff000;
        LOG_TRACE << "send file in loop using kernel sendfile()";
        auto toSend = nodePtr->remainingBytes();
        if (toSend <= 0)
        {
            LOG_ERROR << "0 or negative bytes to send";
            return -1;
        }
        // 先限制在内核上限内，再转换为 size_t，避免大文件在 32 位平台截断。
        const auto chunk = std::min(
            static_cast<size_t>(std::min(toSend, kMaxSendBytes)), budgetLimit);
        if (chunk == 0)
        {
            if (!ioChannel_.isWriting())
                ioChannel_.enableWriting();
            return 0;
        }
        ssize_t bytesSent = 0;
#ifdef __linux__
        // Linux 的 sendfile 在传入 offset=nullptr 时会使用并推进文件描述符自身的偏移量。
        do
        {
            bytesSent = sendfile(socket_.fd(),
                                 nodePtr->getFd(),
                                 nullptr,
                                 static_cast<size_t>(chunk));
        } while (bytesSent < 0 && errno == EINTR);
        if (bytesSent > 0)
        {
            nodePtr->retrieve(static_cast<size_t>(bytesSent));
            bytesSent_ += bytesSent;
        }
        else if (bytesSent < 0 && isEAGAIN())
        {
            bytesSent = 0;
        }
        else
        {
            // The announced file length cannot be delivered on this connection.
            forceClose();
            return -1;
        }
#else
        // macOS 的 sendfile 按值接收 offset，并由 len 参数返回实际发送字节数；
        // 非阻塞套接字发送缓冲区不足时返回 -1 且 errno 为 EAGAIN，同时 len 给出已发送部分。
        off_t sentLen = static_cast<off_t>(chunk);
        int rc = 0;
        do
        {
            sentLen = static_cast<off_t>(chunk);
            rc = ::sendfile(nodePtr->getFd(),
                            socket_.fd(),
                            static_cast<off_t>(nodePtr->getOffset()),
                            &sentLen,
                            nullptr,
                            0);
        } while (rc < 0 && errno == EINTR && sentLen == 0);
        // 成功但没有进展表示文件提前结束。EAGAIN 零进展仍需等待可写。
        if (rc == 0 && sentLen == 0)
        {
            forceClose();
            return -1;
        }
        if (rc == 0 ||
            (rc < 0 &&
             (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)))
        {
            bytesSent = static_cast<ssize_t>(sentLen);
        }
        else
        {
            // 出错前可能已经发出了一部分数据，先记账再按原有策略关闭连接。
            if (sentLen > 0)
            {
                nodePtr->retrieve(static_cast<size_t>(sentLen));
                bytesSent_ += static_cast<size_t>(sentLen);
            }
            forceClose();
            return -1;
        }
        if (bytesSent > 0)
        {
            nodePtr->retrieve(static_cast<size_t>(bytesSent));
            bytesSent_ += bytesSent;
        }
#endif
        if (bytesSent > 0) extendLife();
        // 文件节点还可能有剩余数据时保持可写通知，下一轮事件循环继续发送。
        // 这里按剩余量判断，避免超过单次 sendfile 长度上限的文件漏开可写事件。
        if (nodePtr->remainingBytes() > 0)
        {
            LOG_TRACE << "bytesSent = " << bytesSent << " toSend = " << toSend;
            if (!ioChannel_.isWriting())
                ioChannel_.enableWriting();
        }
        return bytesSent;
    }
#endif
    // Send stream

    LOG_TRACE << "send node in loop";
    const char *data;
    size_t len;
    ssize_t hasSent = 0;
    while ((nodePtr->remainingBytes() > 0))
    {
        // 对端消费速度与生产者一样快时 write() 不会返回 EAGAIN，短写是唯一的其它退出条件。
        // 因此由调用方传入本轮预算：流式节点达到预算后立即让出事件循环，
        // 通道是水平触发的，下一轮 poll 会在处理完其它就绪连接后继续发送本节点。
        // 内存响应节点传入 size_t 最大值，表示不设人为上限，交由内核发送缓冲区决定。
        const size_t sentSoFar = static_cast<size_t>(hasSent);
        if (sentSoFar >= budgetLimit)
        {
            if (!ioChannel_.isWriting())
                ioChannel_.enableWriting();
            break;
        }
        // get next chunk
        nodePtr->getData(data, len);
        if (len == 0)
        {
            if (nodePtr->isFile())
            {
                // A truncated or unreadable file cannot satisfy the announced length.
                forceClose();
                return -1;
            }
            nodePtr->done();
            break;
        }
        const size_t budget = budgetLimit - sentSoFar;
        len = std::min(len, budget);
        ssize_t nWritten;
        const auto next = nodePtr->nextData().substr(0, budget - len);
#ifndef _WIN32
        if (!tlsProviderPtr_ && !next.empty())
        {
            iovec parts[] = {{const_cast<char *>(data), len},
                             {const_cast<char *>(next.data()), next.size()}};
            len += next.size();
            do
            {
                nWritten = ::writev(socket_.fd(), parts, 2);
            } while (nWritten < 0 && errno == EINTR);
            if (nWritten < 0 && isEAGAIN())
                nWritten = 0;
            if (nWritten >= 0)
            {
                bytesSent_ += nWritten;
                if (static_cast<std::size_t>(nWritten) < len && !ioChannel_.isWriting())
                    ioChannel_.enableWriting();
                if (nWritten > 0) extendLife();
            }
        }
        else
#endif
        {
            // TLS gather: a small header+body response is encrypted into one TLS
            // record (one SSL_write) instead of two records for header and body.
            // Large bodies stay on the zero-copy path to avoid a full-body copy.
            static constexpr size_t recordSize = 16 * 1024;
            if (tlsProviderPtr_ && !next.empty() && len < recordSize &&
                next.size() <= recordSize - len)
            {
                // Scratch belongs to this I/O thread. No MsgBuffer growth or
                // retrieveAll shrink cycle, even for repeated 10 KiB frames.
                thread_local std::array<char, recordSize> tlsGather;
                BH_TLS_TRACE(++tls_diag::gatherCopies; tls_diag::gatherBytes += len + next.size();)
                std::memcpy(tlsGather.data(), data, len);
                std::memcpy(tlsGather.data() + len, next.data(), next.size());
                const size_t combined = len + next.size();
                nWritten = writeInLoop(tlsGather.data(), combined);
                len = combined;
            }
            else
            {
                nWritten = writeInLoop(data, len);
            }
        }
        if (nWritten >= 0)
        {
            hasSent += nWritten;
            nodePtr->retrieve(nWritten);
            if (static_cast<std::size_t>(nWritten) < len)
            {
                BH_TLS_TRACE(if (tlsProviderPtr_) tls_diag::blockedBytes += len - static_cast<std::size_t>(nWritten);)
                break;
            }
            continue;
        }
        else
        {
            LOG_TRACE << "error(" << errno << ") on send Node in loop";
            return -1;
        }
    }
    return hasSent;
}
#ifndef _WIN32
ssize_t TcpConnectionImpl::writeRaw(const void *buffer, size_t length)
#else
ssize_t TcpConnectionImpl::writeRaw(const char *buffer, size_t length)
#endif
{
    // TODO: Abstract this away to support io_uring (and IOCP?)
#ifndef _WIN32
    ssize_t nWritten = 0;
    do
    {
        nWritten = ::write(socket_.fd(), buffer, length);
    } while (nWritten < 0 && errno == EINTR);
#else
    const int toSend = static_cast<int>(
        std::min<size_t>(length, static_cast<size_t>(std::numeric_limits<int>::max())));
    ssize_t nWritten = ::send(socket_.fd(), buffer, toSend, 0);
    errno = (nWritten < 0) ? ::WSAGetLastError() : 0;
#endif
    if (nWritten > 0)
        bytesSent_ += static_cast<size_t>(nWritten);
    else if (!isEAGAIN())
        return nWritten;
    if (nWritten < 0)
    {
        nWritten = 0;
    }
    if (static_cast<size_t>(nWritten) < length)
    {
        LOG_TRACE << "nWritten = " << nWritten << " length = " << length;
        if (!ioChannel_.isWriting())
            ioChannel_.enableWriting();
    }
    if (nWritten > 0) extendLife();
    return nWritten;
}

#ifndef _WIN32
ssize_t TcpConnectionImpl::writeInLoop(const void *buffer, size_t length)
#else
ssize_t TcpConnectionImpl::writeInLoop(const char *buffer, size_t length)
#endif
{
    if (tlsProviderPtr_)
    {
        auto result = tlsProviderPtr_->sendData((const char *)buffer, length);
        if (tlsProviderPtr_->direct)
        {
            if (disconnected()) return result;
            if (tlsProviderPtr_->writeNeedsRead && ioChannel_.isWriting())
                ioChannel_.disableWriting();
            else if (tlsProviderPtr_->wantWrite && !ioChannel_.isWriting())
                ioChannel_.enableWriting();
            if (bytesSent_ != tlsProviderPtr_->sent)
            {
                bytesSent_ = tlsProviderPtr_->sent;
                extendLife();
            }
        }
        return result;
    }
    else
        return writeRaw(buffer, length);
}

#if !(defined(USE_OPENSSL) || defined(USE_BOTAN))
SSLContextPtr trantor::newSSLContext(const TLSPolicy &policy, bool isServer)
{
    (void)policy;
    (void)isServer;
    throw std::runtime_error("SSL is not supported");
}

std::shared_ptr<TLSProvider> trantor::newTLSProvider(TcpConnection *conn,
                                                     TLSPolicyPtr policy,
                                                     SSLContextPtr sslContext)
{
    (void)conn;
    (void)policy;
    (void)sslContext;
    throw std::runtime_error("SSL is not supported");
}
#endif

void TcpConnectionImpl::startEncryption(
    TLSPolicyPtr policy,
    bool isServer,
    std::function<void(const TcpConnectionPtr &)> upgradeCallback)
{
    if (!loop_->isInLoopThread())
    {
        loop_->queueInLoop(
            [thisPtr = shared_from_this(),
             policy = std::move(policy),
             isServer,
             upgradeCallback = std::move(upgradeCallback)]() mutable {
                thisPtr->startEncryption(std::move(policy),
                                         isServer,
                                         std::move(upgradeCallback));
            });
        return;
    }

    if (tlsProviderPtr_ || encryptionPending_)
    {
        LOG_ERROR << "TLS is already started";
        return;
    }

    auto &pendingState = ensureTlsPendingState();
    pendingState.pendingTlsPolicy = std::move(policy);
    pendingTlsIsServer_ = isServer;
    pendingState.pendingUpgradeCallback = std::move(upgradeCallback);
    encryptionPending_ = true;

    // writeBufferList_ contains plaintext accepted before startEncryption().
    // Its partial write already enabled the channel's write notification, so
    // finish it before allowing a TLS handshake to write to the socket.
    if (writeBufferList_.empty())
        startPendingEncryption();
}

void TcpConnectionImpl::startPendingEncryption()
{
    loop_->assertInLoopThread();
    assert(encryptionPending_);
    assert(!tlsProviderPtr_);
    assert(writeBufferList_.empty());
    assert(tlsPending_ && tlsPending_->pendingTlsPolicy);

    auto policy = std::move(tlsPending_->pendingTlsPolicy);
    auto upgradeCallback = std::move(tlsPending_->pendingUpgradeCallback);
    const bool isServer = pendingTlsIsServer_;
    encryptionPending_ = false;
    tlsHandshakePending_ = true;

    auto sslContextPtr = newSSLContext(*policy, isServer);
    tlsProviderPtr_ =
        newTLSProvider(this, std::move(policy), std::move(sslContextPtr));
    tlsProviderPtr_->setWriteCallback(onSslWrite);
    tlsProviderPtr_->setErrorCallback(onSslError);
    tlsProviderPtr_->setHandshakeCallback(onHandshakeFinished);
    tlsProviderPtr_->setMessageCallback(onSslMessage);
    // This is triggered when peer sends a close alert
    tlsProviderPtr_->setCloseCallback(onSslCloseAlert);
    ensureTlsPendingState().upgradeCallback = std::move(upgradeCallback);
    tlsProviderPtr_->startEncryption();

    if (readBuffer_.readableBytes() != 0)
        tlsProviderPtr_->recvData(&readBuffer_);
}

void TcpConnectionImpl::finishEncryptionHandshake()
{
    if (!tlsHandshakePending_)
        return;
    tlsHandshakePending_ = false;
    if (tlsPending_)
        writeBufferList_.splice(writeBufferList_.end(),
                                tlsPending_->pendingTlsWriteBufferList);
    if (!writeBufferList_.empty() && !ioChannel_.isWriting())
        ioChannel_.enableWriting();
}

void TcpConnectionImpl::onSslError(TcpConnection *self, SSLError err)
{
    self->notifySslError(err);
    self->forceClose();
}
void TcpConnectionImpl::onHandshakeFinished(TcpConnection *self)
{
    auto connPtr = ((TcpConnectionImpl *)self)->shared_from_this();
    connPtr->finishEncryptionHandshake();
    std::function<void(const TcpConnectionPtr &)> upgradeCallback;
    if (connPtr->tlsPending_)
    {
        upgradeCallback = std::move(connPtr->tlsPending_->upgradeCallback);
        // 握手完成后升级暂存状态不再需要，归还对象池。
        connPtr->releaseTlsPendingState();
    }
    if (upgradeCallback)
        upgradeCallback(connPtr);
    else
        self->invokeConnectionCallback(connPtr);
}
void TcpConnectionImpl::onSslMessage(TcpConnection *self, MsgBuffer *buffer)
{
    self->invokeRecvMsgCallback(((TcpConnectionImpl *)self)->shared_from_this(),
                                buffer);
}
ssize_t TcpConnectionImpl::onSslWrite(TcpConnection *self,
                                      const void *data,
                                      size_t len)
{
    auto connPtr = (TcpConnectionImpl *)self;
    return connPtr->writeRaw((const char *)data, len);
}
void TcpConnectionImpl::onSslCloseAlert(TcpConnection *self)
{
    auto *connection = static_cast<TcpConnectionImpl *>(self);
    if (connection->tlsProviderPtr_->direct)
    {
        // SSL_read reports close_notify repeatedly even after TCP EOF.
        // Stop reading and drain any queued response before retiring the fd.
        if (connection->disconnected()) return;
        connection->peerTlsClosed_ = true;
        connection->ioChannel_.disableReading();
        if (connection->status_ == ConnStatus::Disconnecting &&
            !connection->ioChannel_.isWriting())
        {
            connection->handleClose();
            return;
        }
    }
    self->shutdown();
}
class AsyncStreamImpl : public AsyncStream
{
  public:
    explicit AsyncStreamImpl(std::function<bool(const char *, size_t)> callback)
        : callback_(std::move(callback))
    {
    }
    AsyncStreamImpl() = delete;
    bool send(const char *data, size_t len) override
    {
        return callback_(data, len);
    }
    void close() override
    {
        callback_(nullptr, 0);
        callback_ = nullptr;
    }
    ~AsyncStreamImpl() override
    {
        if (callback_)
            callback_(nullptr, 0);
    }

  private:
    std::function<bool(const char *, size_t)> callback_;
};
AsyncStreamPtr TcpConnectionImpl::sendAsyncStream(bool disableKickoff)
{
    auto asyncStreamNode = BufferNode::newAsyncStreamBufferNode();
    std::weak_ptr<TcpConnectionImpl> weakPtr = shared_from_this();
    auto asyncStream = std::make_unique<AsyncStreamImpl>(
        [asyncStreamNode, weakPtr = std::move(weakPtr)](const char *data,
                                                        size_t len) -> bool {
            auto thisPtr = weakPtr.lock();
            if (!thisPtr)
            {
                LOG_DEBUG << "Connection is closed,give up sending";
                return false;
            }
            if (thisPtr->status_ != ConnStatus::Connected)
            {
                LOG_DEBUG << "Connection is not connected,give up sending";
                return false;
            }
            if (thisPtr->loop_->isInLoopThread())
            {
                thisPtr->sendAsyncDataInLoop(asyncStreamNode, data, len);
            }
            else
            {
                if (data)
                {
                    std::string buffer(data, len);
                    thisPtr->loop_->queueInLoop([thisPtr,
                                                 asyncStreamNode,
                                                 buffer = std::move(buffer)]() {
                        thisPtr->sendAsyncDataInLoop(asyncStreamNode,
                                                     buffer.data(),
                                                     buffer.length());
                    });
                }
                else
                {
                    thisPtr->loop_->queueInLoop([thisPtr, asyncStreamNode]() {
                        thisPtr->sendAsyncDataInLoop(asyncStreamNode,
                                                     nullptr,
                                                     0);
                    });
                }
            }
            return true;
        });
    if (loop_->isInLoopThread())
    {
        if (disableKickoff)
        {
            cancelIdle();
            idleTimeoutBackup_ = idleTimeout_;
            idleTimeout_ = 0;
        }

        if (encryptionPending_ || tlsHandshakePending_)
            ensureTlsPendingState().pendingTlsWriteBufferList.push_back(asyncStreamNode);
        else
            writeBufferList_.push_back(asyncStreamNode);
    }
    else
    {
        loop_->queueInLoop([this,
                            thisPtr = shared_from_this(),
                            node = std::move(asyncStreamNode),
                            disableKickoff]() mutable {
            if (disableKickoff)
            {
                cancelIdle();
                idleTimeoutBackup_ = idleTimeout_;
                idleTimeout_ = 0;
            }

            if (thisPtr->encryptionPending_ || thisPtr->tlsHandshakePending_)
            {
                thisPtr->ensureTlsPendingState().pendingTlsWriteBufferList.push_back(std::move(node));
            }
            else if (thisPtr->writeBufferList_.empty() &&
                     node->remainingBytes() > 0)
            {
                auto n = thisPtr->sendNodeInLoop(node, kMaxStreamBytesPerLoopTurn);
                if (n >= 0 && (node->remainingBytes() > 0 || node->available()))
                    thisPtr->writeBufferList_.push_back(std::move(node));
            }
            else
            {
                thisPtr->writeBufferList_.push_back(std::move(node));
            }
        });
    }
    return asyncStream;
}
void TcpConnectionImpl::sendAsyncDataInLoop(const BufferNodePtr &node,
                                            const char *data,
                                            size_t len)
{
    loop_->assertInLoopThread();
    const bool isPendingTlsNode =
        tlsPending_ &&
        std::find(tlsPending_->pendingTlsWriteBufferList.begin(),
                  tlsPending_->pendingTlsWriteBufferList.end(),
                  node) != tlsPending_->pendingTlsWriteBufferList.end();
    if (data)
    {
        if (len > 0)
        {
            if (!isPendingTlsNode && !writeBufferList_.empty() &&
                node == writeBufferList_.front() && node->remainingBytes() == 0)
            {
                auto nWritten = writeInLoop(data, len);
                if (nWritten < 0)
                {
                    LOG_TRACE << "write error";
                    return;
                }
                if (static_cast<size_t>(nWritten) < len)
                {
                    node->append(data + nWritten, len - nWritten);
                }
            }
            else
            {
                node->append(data, len);
            }
        }
    }
    else
    {
        // stream is closed
        node->done();
        if (!isPendingTlsNode && !writeBufferList_.empty() &&
            node == writeBufferList_.front() && !ioChannel_.isWriting())
            ioChannel_.enableWriting();

        if (idleTimeoutBackup_ > 0)
        {
            auto timingWheel = timingWheelWeakPtr_.lock();
            if (timingWheel)
            {
                enableKickingOff(idleTimeoutBackup_, timingWheel);
                idleTimeoutBackup_ = 0;
            }
        }
    }
}
