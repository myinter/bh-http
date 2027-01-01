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
#endif
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include "TcpConnectionImpl.h"
#include "TlsDiagnostics.h"
#include <trantor/net/TrafficDiagnostics.h>
#include <trantor/net/inner/IoDiagnostics.h>
#include "Socket.h"
#include "Channel.h"
#include <trantor/utils/Utilities.h>
#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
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

// 排队发送按回调共享预算。首次直写允许较大的一次突发。
static constexpr size_t kMaxStreamBytesPerLoopTurn = 64 * 1024;
static constexpr size_t kMaxDirectMemoryBytes = 256 * 1024;

namespace
{
// There is at most one EventLoop per thread. Only opted-in connections
// participate in these logical queued-payload budgets.
std::atomic<std::size_t> globalBackpressureBytes{0};
thread_local std::size_t loopBackpressureBytes = 0;

// A TLS read can deliver several plaintext messages. Keep one owning
// reference for that synchronous read instead of locking weak_this for every
// message. Nested reads restore the previous scope; callbacks outside a read
// still acquire their own reference.
class TlsReadDispatch
{
  public:
    explicit TlsReadDispatch(TcpConnectionImpl *owner) noexcept
        : owner_(owner), previous_(current_) { current_ = this; }
    ~TlsReadDispatch() { current_ = previous_; }
    static const TcpConnectionPtr *ownerFor(TcpConnectionImpl *owner)
    {
        if (current_ && current_->owner_ == owner)
        {
            auto &conn = current_->connection_;
            if (!conn) conn = owner->shared_from_this();
            return &conn;
        }
        return nullptr;
    }

  private:
    TcpConnectionImpl *owner_;
    TcpConnectionPtr connection_;
    TlsReadDispatch *previous_;
    static thread_local TlsReadDispatch *current_;
};
thread_local TlsReadDispatch *TlsReadDispatch::current_ = nullptr;

// Successful reads and inline writes can occur inside the same callback.
// Stamp at callback exit, so a slow handler cannot cause an early idle close.
class ActivityScope
{
  public:
    ActivityScope(const void *owner,
                  std::chrono::steady_clock::time_point &stamp,
                  EventLoop *loop,
                  std::size_t idleTimeoutSeconds) noexcept
        : stamp_(stamp),
          loop_(loop),
          enabled_(idleTimeoutSeconds != 0),
          useLoopNow_(idleTimeoutSeconds >= 5)
    {
        if (enabled_)
        {
            previousOwner_ = currentOwner_;
            previousActive_ = currentActive_;
            currentOwner_ = owner;
            currentActive_ = false;
        }
    }
    ~ActivityScope()
    {
        if (!enabled_) return;
        // For typical timeouts (>= 5s) the 1s timing wheel does not need a
        // fresh clock read per callback; keep exact completion time for very
        // short timeouts so a slow callback cannot cause an early idle close.
        if (currentActive_)
            stamp_ = useLoopNow_ ? loop_->steadyNow() : std::chrono::steady_clock::now();
        currentOwner_ = previousOwner_;
        currentActive_ = previousActive_;
    }
    static void mark(const void *owner,
                     std::chrono::steady_clock::time_point &stamp,
                     std::chrono::steady_clock::time_point now) noexcept
    {
        if (currentOwner_ == owner)
            currentActive_ = true;
        else
            stamp = now;
    }

  private:
    std::chrono::steady_clock::time_point &stamp_;
    EventLoop *loop_;
    bool enabled_;
    bool useLoopNow_;
    const void *previousOwner_ = nullptr;
    bool previousActive_ = false;
    static thread_local const void *currentOwner_;
    static thread_local bool currentActive_;
};
thread_local const void *ActivityScope::currentOwner_ = nullptr;
thread_local bool ActivityScope::currentActive_ = false;

// 单线程直写用的临时节点：不分配对象池节点、不复制 shared_ptr；
// 仅在完整写出时零开销，未写完后半部再转为真正的 SharedBufferNode 入队。
class BorrowedHeaderBodyNode final : public BufferNode
{
  public:
    BorrowedHeaderBodyNode(MsgBuffer &header, std::string_view body) noexcept
        : header_(header), body_(body) {}

    void getData(const char *&data, size_t &len) override
    {
        if (header_.readableBytes() != 0)
        {
            data = header_.peek();
            len = header_.readableBytes();
        }
        else
        {
            data = body_.data();
            len = body_.size();
        }
    }
    std::string_view nextData() const override
    {
        return header_.readableBytes() != 0 ? body_ : std::string_view{};
    }
    void retrieve(size_t len) override
    {
        const size_t head = std::min(len, header_.readableBytes());
        header_.retrieve(head);
        body_.remove_prefix(len - head);
    }
    long long remainingBytes() const override
    {
        return static_cast<long long>(header_.readableBytes() + body_.size());
    }
    std::string_view bodyView() const noexcept { return body_; }

  private:
    MsgBuffer &header_;
    std::string_view body_;
};
}  // namespace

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

static bool isTrackedPendingNode(const BufferNode *node) noexcept
{
    return node && !node->isFile() && !node->isStream() && !node->isAsync();
}

// 跨线程 send(const char*, len) 的复制缓冲：单所有权可移动句柄，避免 shared_ptr
// 原子引用计数；仅在极少数确实发生 lambda 拷贝时复制数据，正常队列移动不复制。
template <class T>
class PooledOwner
{
  public:
    PooledOwner() = default;
    explicit PooledOwner(T *ptr) : ptr_(ptr) {}
    template <class... Args>
    static PooledOwner create(Args &&...args)
    {
        return PooledOwner(make_segmented_raw<T>(std::forward<Args>(args)...));
    }
    PooledOwner(const PooledOwner &other)
        : ptr_(other.ptr_ ? make_segmented_raw<T>(*other.ptr_) : nullptr)
    {
    }
    PooledOwner(PooledOwner &&other) noexcept : ptr_(std::exchange(other.ptr_, nullptr)) {}
    PooledOwner &operator=(const PooledOwner &other)
    {
        if (this != &other)
        {
            reset();
            if (other.ptr_)
                ptr_ = make_segmented_raw<T>(*other.ptr_);
        }
        return *this;
    }
    PooledOwner &operator=(PooledOwner &&other) noexcept
    {
        if (this != &other)
        {
            reset();
            ptr_ = std::exchange(other.ptr_, nullptr);
        }
        return *this;
    }
    ~PooledOwner() { reset(); }
    void reset() noexcept
    {
        if (ptr_)
        {
            T *old = ptr_;
            ptr_ = nullptr;
            destroy_segmented_raw(old);
        }
    }
    T *get() const noexcept { return ptr_; }
    T *operator->() const noexcept { return ptr_; }
    T &operator*() const noexcept { return *ptr_; }
    explicit operator bool() const noexcept { return ptr_ != nullptr; }

  private:
    T *ptr_ = nullptr;
};

TcpConnectionImpl::TcpConnectionImpl(EventLoop *loop,
                                     int socketfd,
                                     const InetAddress &peerAddr,
                                     TLSPolicyPtr policy,
                                     SSLContextPtr ctx,
                                     size_t initialReadBufferBytes,
                                     bool tcpNoDelay,
                                     bool tcpKeepAlive,
                                     bool optionsInherited)
    : loop_(loop),
      socket_(socketfd),
      readBuffer_(initialReadBufferBytes > MsgBuffer::kBufferOffset
                      ? initialReadBufferBytes - MsgBuffer::kBufferOffset
                      : size_t{0},
                  MsgBuffer::LazyInit{}),
      ioChannel_(loop, socketfd),
      peerAddr_(peerAddr)
{
    LOG_TRACE << "new connection:" << peerAddr.toIpPort();
    ioChannel_.tcpConnection_ = true;
    ioChannel_.setRawCallbacks(
        this,
        [](void *p) { static_cast<TcpConnectionImpl *>(p)->readPlainCallback(); },
        [](void *p) { static_cast<TcpConnectionImpl *>(p)->writeCallback(); },
        [](void *p) { static_cast<TcpConnectionImpl *>(p)->handleClose(); },
        [](void *p) { static_cast<TcpConnectionImpl *>(p)->handleError(); });
    // 连接级 socket 选项可由监听接口配置：Linux 上由监听 socket 继承，
    // 省去每个已接受连接两次 setsockopt() 系统调用。
    if (!optionsInherited)
    {
        if (tcpKeepAlive)
            socket_.setKeepAlive(true);
        // HTTP/1.1 短响应、TLS 记录和 WebSocket 小帧经常需要多次 write；
        // 默认关闭 Nagle，避免等待对端 ACK / delayed ACK 造成的延迟抖动。
        if (tcpNoDelay)
            socket_.setTcpNoDelay(true);
    }

    if (policy != nullptr)
    {
        ioChannel_.setRawReadCallback([](void *p) {
            static_cast<TcpConnectionImpl *>(p)->readCallback();
        });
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
    auto *state = localAddrState_.load(std::memory_order_acquire);
    if (!state)
    {
        auto *fresh = make_segmented_raw<LocalAddrState>(InetAddress(Socket::getLocalAddr(socket_.fd())));
        if (localAddrState_.compare_exchange_strong(state, fresh,
                    std::memory_order_acq_rel, std::memory_order_acquire))
            state = fresh;
        else
            reset_segmented_raw(fresh);
    }
    return state->addr;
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
    auto *localState = localAddrState_.load(std::memory_order_relaxed);
    reset_segmented_raw(localState);
}

void TcpConnectionImpl::readCallback()
{
    loop_->assertInLoopThread();
    // A readiness event may have been returned before reading was paused.
    if (applicationReadPaused_ ||
        (backpressure_ && backpressure_->paused && !tlsProviderPtr_ &&
         !encryptionPending_ && !tlsHandshakePending_))
        return;
    ActivityScope activity(this, lastActiveTime_, loop_, idleTimeout_.load(std::memory_order_relaxed));
    readGeneric();
}

void TcpConnectionImpl::dispatchPlainRead(size_t bytes)
{
    extendLife();
    bytesReceived_ += bytes;
    TRANTOR_IO_ADD(plainReceives, 1);
    if (hasBorrowedReceive())
        invokeBorrowedReceive(*this, &readBuffer_);
    else
        invokeRecvMsgCallback(shared_from_this(), &readBuffer_);
}

void TcpConnectionImpl::readPlainCallback()
{
    loop_->assertInLoopThread();
    if (applicationReadPaused_ || (backpressure_ && backpressure_->paused))
        return;
    ActivityScope activity(this, lastActiveTime_, loop_, idleTimeout_.load(std::memory_order_relaxed));
    // A filled buffer or an error is passed to the generic reader together
    // with the actual syscall result. It must never read the prefix twice.
    if (fullReadStreak_ == 0 && readBuffer_.isPreparedForRead())
    {
        size_t offered = 0;
        int error = 0;
        const auto n = readBuffer_.readIntoPreparedBuffer(socket_.fd(),
                                    loop_->ioByteBudget(false), &offered, &error);
        if (n > 0 && static_cast<size_t>(n) < offered)
        {
            dispatchPlainRead(static_cast<size_t>(n));
            return;
        }
        if (offered)
        {
            readGeneric(true, n, offered, error);
            return;
        }
    }
    readGeneric();
}

void TcpConnectionImpl::readGeneric(bool haveFirstRead, ssize_t firstRead,
                                    size_t firstOffered, int firstError)
{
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
        dispatchTlsRead(nullptr);
        bytesReceived_ = tlsProviderPtr_->received;
        if (bytesReceived_ != before) extendLife();
        if (!disconnected() && tlsProviderPtr_->wantWrite && !ioChannel_.isWriting())
            ioChannel_.enableWriting();
        return;
    }
    const size_t kMaxReadBytesPerLoopTurn = loop_->ioByteBudget(fullReadStreak_ >= 3);
    constexpr size_t bulkPayload = 64 * 1024 - MsgBuffer::kBufferOffset;
    // A connection that recently filled large reads can reuse the bounded
    // bulk size at the start of its next burst.
    if (fullReadStreak_ >= 2 && !readBuffer_.readableBytes() &&
        readBuffer_.writableBytes() < bulkPayload)
        readBuffer_.reserveWritableBytes(bulkPayload);

    int ret = 0;
    size_t totalRead = 0;
    bool peerClosed = false;
    bool closeOnError = false;

    while (totalRead < kMaxReadBytesPerLoopTurn)
    {
        size_t offered = 0;
        ssize_t n;
        if (haveFirstRead)
        {
            haveFirstRead = false;
            n = firstRead;
            offered = firstOffered;
            ret = firstError;
        }
        else
#ifdef BH_NET_PICOTLS
        // A warm picotls connection usually receives a complete small request
        // in one contiguous read. Keep the existing drain, fairness budget and
        // error handling. Partial records still use readFd's growth policy.
        if (tlsProviderPtr_ && tlsProviderPtr_->initialFd >= 0 && !tlsHandshakePending_ &&
            !readBuffer_.readableBytes() && readBuffer_.writableBytes())
        {
            offered = std::min(readBuffer_.writableBytes(), kMaxReadBytesPerLoopTurn - totalRead);
            n = ::read(socket_.fd(), readBuffer_.beginWrite(), offered);
            TRANTOR_IO_READ(n, offered, errno);
            if (n > 0) readBuffer_.hasWritten(static_cast<size_t>(n));
            else if (n < 0) ret = errno;
        }
        else
#endif
        {
            n = readBuffer_.readFd(socket_.fd(), &ret, &offered,
                                   kMaxReadBytesPerLoopTurn - totalRead,
                                   fullReadStreak_ >= 1 ? bulkPayload : 0);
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
            if (ret == EINTR)
            {
                continue;
            }
            if (ret == EAGAIN || ret == EWOULDBLOCK)
            {
                LOG_TRACE << "EAGAIN, errno=" << errno
                          << " fd=" << socket_.fd();
                break;
            }
            if (ret == EPIPE || ret == ECONNRESET)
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
            if (ret == WSAECONNABORTED)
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
            // 短读表示当前请求/记录小于缓冲，逐步减弱历史读满信号。
            if (fullReadStreak_ > 0)
                --fullReadStreak_;
            break;
        }
        // 读满：累计历史读满次数；连续多次读满说明该连接确实需要大缓冲，
        // 直接扩到 16 KiB 档位，避免每轮 ioctl(FIONREAD) 或逐级倍增扩容。
        if (fullReadStreak_ < 8)
            ++fullReadStreak_;
        const size_t have = readBuffer_.readableBytes();
        if (totalRead < kMaxReadBytesPerLoopTurn &&
            fullReadStreak_ >= 1 && have >= 1024 && have < bulkPayload / 2)
            readBuffer_.reserveWritableBytes(bulkPayload - have);
    }

    if (totalRead > 0)
    {
        extendLife();
        bytesReceived_ += totalRead;
        if (tlsProviderPtr_)
        {
            dispatchTlsRead(&readBuffer_);
        }
        else if (encryptionPending_)
        {
            // The peer may pipeline its first TLS record behind the plaintext
            // STARTTLS exchange. Retain it until all pre-upgrade writes have
            // drained and the TLS provider is installed.
        }
        else
        {
            TRANTOR_IO_ADD(plainReceives, 1);
            if (hasBorrowedReceive())
                invokeBorrowedReceive(*this, &readBuffer_);
            else
                invokeRecvMsgCallback(shared_from_this(), &readBuffer_);
        }
    }

    // 关闭路径放在数据派发之后，并检查当前状态，避免上层回调已经主动关闭连接时重复触发关闭回调。
    if ((peerClosed || closeOnError) && status_ != ConnStatus::Disconnected)
    {
        // A TCP FIN closes only the peer's write direction. Flush already
        // accepted plaintext replies before releasing the connection.
        if (peerClosed && !closeOnError && !tlsProviderPtr_ &&
            !encryptionPending_ && (peerCloseDeferred_ || !writeBufferList_.empty()))
        {
            peerReadClosed_ = true;
            ioChannel_.disableReading();
            if (!writeBufferList_.empty() && !ioChannel_.isWriting())
                ioChannel_.enableWriting();
        }
        else
        {
            handleClose();
        }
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
    lastActiveTime_ = loop_->steadyNow();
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
        ActivityScope::mark(this, lastActiveTime_, loop_->steadyNow());
}

void TcpConnectionImpl::onKickoffExpired()
{
    const auto timeout = idleTimeout_.load(std::memory_order_relaxed);
    if (!timeout || status_ == ConnStatus::Disconnected) return;
    const auto remaining = lastActiveTime_ + std::chrono::seconds(timeout) -
                           loop_->steadyNow();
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

bool TcpConnectionImpl::setReadPaused(bool paused)
{
    loop_->assertInLoopThread();
    if (tlsProviderPtr_ || encryptionPending_ || tlsHandshakePending_ ||
        peerReadClosed_ || status_ != ConnStatus::Connected)
        return false;
    if (applicationReadPaused_ == paused) return true;
    applicationReadPaused_ = paused;
    if (paused) ioChannel_.disableReading();
    else if (!backpressure_ || !backpressure_->paused) ioChannel_.enableReading();
    return true;
}

bool TcpConnectionImpl::setWriteBackpressure(const WriteBackpressureLimits &limits)
{
    loop_->assertInLoopThread();
    if (pendingWriteBytes_.load(std::memory_order_relaxed) || backpressure_) return false;
    if (!limits.enabled) return true;
    if (limits.lowWaterBytes >= limits.highWaterBytes ||
        limits.highWaterBytes > limits.maxConnectionBytes ||
        !limits.maxLoopBytes || !limits.maxGlobalBytes ||
        !std::isfinite(limits.slowTimeoutSeconds) || limits.slowTimeoutSeconds <= 0)
        return false;
    backpressure_ = make_segmented_raw_local<BackpressureState>();
    backpressure_->limits = limits;
    return true;
}

bool TcpConnectionImpl::reserveQueuedBytes(size_t bytes)
{
    if (!bytes) return true;
    if (!backpressure_) {
        pendingWriteBytes_.fetch_add(bytes, std::memory_order_relaxed);
        return true;
    }
    const auto &limits = backpressure_->limits;
    const auto pending = pendingWriteBytes_.load(std::memory_order_relaxed);
    auto global = globalBackpressureBytes.load(std::memory_order_relaxed);
    if (pending > limits.maxConnectionBytes || bytes > limits.maxConnectionBytes - pending ||
        loopBackpressureBytes > limits.maxLoopBytes || bytes > limits.maxLoopBytes - loopBackpressureBytes)
    {
        forceClose();
        return false;
    }
    do {
        if (global > limits.maxGlobalBytes || bytes > limits.maxGlobalBytes - global) {
            forceClose();
            return false;
        }
    } while (!globalBackpressureBytes.compare_exchange_weak(
        global, global + bytes, std::memory_order_relaxed));
    loopBackpressureBytes += bytes;
    pendingWriteBytes_.fetch_add(bytes, std::memory_order_relaxed);
    if (!backpressure_->paused && pending + bytes >= limits.highWaterBytes) {
        backpressure_->paused = true;
        if (!tlsProviderPtr_ && !encryptionPending_ && !tlsHandshakePending_)
            ioChannel_.disableReading();
        std::weak_ptr<TcpConnectionImpl> weak = shared_from_this();
        backpressure_->timer = loop_->runAfter(limits.slowTimeoutSeconds, [weak] {
            if (auto conn = weak.lock(); conn && conn->backpressure_ && conn->backpressure_->paused)
                conn->forceClose();
        });
    }
    return true;
}

void TcpConnectionImpl::releaseQueuedBytes(size_t bytes)
{
    auto pending = pendingWriteBytes_.load(std::memory_order_relaxed);
    const auto released = std::min(bytes, pending);
    pendingWriteBytes_.store(pending - released, std::memory_order_relaxed);
    if (!backpressure_ || !released) return;
    loopBackpressureBytes -= released;
    globalBackpressureBytes.fetch_sub(released, std::memory_order_relaxed);
    if (backpressure_->paused && pending - released <= backpressure_->limits.lowWaterBytes) {
        backpressure_->paused = false;
        loop_->invalidateTimer(backpressure_->timer);
        backpressure_->timer = InvalidTimerId;
        if (!applicationReadPaused_ && !peerReadClosed_ && !tlsProviderPtr_ &&
            !encryptionPending_ && !tlsHandshakePending_ && status_ == ConnStatus::Connected)
            ioChannel_.enableReading();
    }
}

void TcpConnectionImpl::clearWriteBackpressure()
{
    if (!backpressure_) return;
    if (backpressure_->timer != InvalidTimerId) loop_->invalidateTimer(backpressure_->timer);
    writeBufferList_.clear();
    if (tlsPending_) tlsPending_->pendingTlsWriteBufferList.clear();
    const auto pending = pendingWriteBytes_.exchange(0, std::memory_order_relaxed);
    loopBackpressureBytes -= pending;
    globalBackpressureBytes.fetch_sub(pending, std::memory_order_relaxed);
    reset_segmented_raw_local(backpressure_);
}

#ifndef _WIN32
int TcpConnectionImpl::flushQueuedMemory(size_t &bytesLeft)
{
    // Only gather owned, contiguous plaintext nodes. Files, streams, TLS and
    // multi-segment nodes retain their existing send paths and ordering.
    if (tlsProviderPtr_ || encryptionPending_ || writeBufferList_.size() < 2)
        return 0;
    std::array<iovec, 16> parts{};
    size_t count = 0, offered = 0;
    for (const auto &node : writeBufferList_)
    {
        if (!node->isContiguousMemory() || !node->remainingBytes() ||
            count == parts.size() || offered == bytesLeft)
            break;
        const char *data = nullptr;
        size_t len = 0;
        node->getData(data, len);
        if (!data || !len) break;
        len = std::min(len, bytesLeft - offered);
        parts[count++] = {const_cast<char *>(data), len};
        offered += len;
    }
    if (count < 2) return 0;
    ssize_t n;
    do
    {
        BH_TRAFFIC_ADD(writevCalls, 1);
        n = ::writev(socket_.fd(), parts.data(), static_cast<int>(count));
        TRANTOR_IO_ADD(writevCalls, 1);
        TRANTOR_IO_WRITE(n, offered, errno);
    } while (n < 0 && errno == EINTR);
    if (n < 0)
    {
        if (!isEAGAIN()) forceClose();
        return -1;
    }
    if (n == 0) return -1;
    bytesLeft -= static_cast<size_t>(n);
    bytesSent_ += static_cast<size_t>(n);
    extendLife();
    size_t left = static_cast<size_t>(n);
    while (left)
    {
        auto &node = writeBufferList_.front();
        const size_t take = std::min(left, static_cast<size_t>(node->remainingBytes()));
        node->retrieve(take);
        left -= take;
        if (!node->remainingBytes()) writeBufferList_.pop_front();
    }
    releaseQueuedBytes(static_cast<size_t>(n));
    return static_cast<size_t>(n) < offered ? -1 : 1;
}
#endif

void TcpConnectionImpl::dispatchTlsRead(MsgBuffer *buffer)
{
    BH_TRAFFIC_ADD(tlsReads, 1);
    TlsReadDispatch dispatch(this);
    const auto *rare = rareCallbacksForRead();
    if (rare && rare->tlsReadScope)
    {
        // Copy the raw function/context before dispatch: a synchronous close
        // may release the connection's rare callbacks during the read.
        const auto scope = rare->tlsReadScope;
        void *scopeContext = rare->tlsReadScopeContext;
        struct ReadContext
        {
            TcpConnectionImpl *self;
            MsgBuffer *buffer;
        } readContext{this, buffer};
        scope(scopeContext, [](void *p) {
            auto *ctx = static_cast<ReadContext *>(p);
            ctx->self->tlsProviderPtr_->recvData(ctx->buffer);
        }, &readContext);
    }
    else
        tlsProviderPtr_->recvData(buffer);
}

void TcpConnectionImpl::resumeTlsRead()
{
    loop_->assertInLoopThread();
    if (disconnected() || !tlsProviderPtr_) return;
    if (tlsProviderPtr_->direct)
        readCallback();
    else
    {
        dispatchTlsRead(&readBuffer_);
    }
}

void TcpConnectionImpl::writeCallback()
{
    loop_->assertInLoopThread();
    ActivityScope activity(this, lastActiveTime_, loop_, idleTimeout_.load(std::memory_order_relaxed));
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
        // 文件、流、内存和 writev 共用本轮预算。保持写事件开启，让其他
        // 连接和排队任务先获得执行机会。首次直接发送仍走原来的快速路径。
        size_t bytesLeft = loop_->ioByteBudget(true);
        while (!writeBufferList_.empty())
        {
            if (!bytesLeft) return;
#ifndef _WIN32
            const int batch = flushQueuedMemory(bytesLeft);
            if (batch < 0) return;
            if (batch > 0) continue;
#endif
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
                const long long beforeBytes = nodePtr->remainingBytes();
                // continue sending
                auto n = sendNodeInLoop(nodePtr.get(), bytesLeft);
                if (disconnected()) return;
                const long long afterBytes = nodePtr->remainingBytes();
                if (isTrackedPendingNode(nodePtr.get()) && beforeBytes > afterBytes) {
                    const auto consumed = static_cast<std::size_t>(beforeBytes - afterBytes);
                    releaseQueuedBytes(consumed);
                }
                if (n > 0)
                {
                    const auto sent = static_cast<size_t>(n);
                    bytesLeft = sent >= bytesLeft ? 0 : bytesLeft - sent;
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
            if (peerReadClosed_ && !peerCloseDeferred_)
            {
                handleClose();
            }
            else if (status_ == ConnStatus::Disconnecting)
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
#if defined(__linux__) || defined(__APPLE__)
    // Defer kernel epoll/kqueue removal to close(fd) in connectDestroyed() when
    // the connection is removed from the loop, avoiding EPOLL_CTL_DEL / EV_DELETE.
    ioChannel_.disableAllNoUpdate();
#else
    ioChannel_.disableAll();
#endif
    //  ioChannel_.remove();
    auto guardThis = shared_from_this();
    invokeConnectionCallback(guardThis);
    if (hasCloseCallback())
    {
        LOG_TRACE << "to call close callback";
        invokeCloseCallback(guardThis);
    }
    releaseTlsPendingState();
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
#if defined(__linux__) || defined(__APPLE__)
        ioChannel_.disableAllNoUpdate();
#else
        ioChannel_.disableAll();
#endif

        invokeConnectionCallback(shared_from_this());
    }
    clearWriteBackpressure();
#if defined(__linux__) || defined(__APPLE__)
    // Closing the socket removes an un-dup'd fd from epoll/kqueue automatically,
    // allowing removeChannel() to skip EPOLL_CTL_DEL / EV_DELETE.
    if (ioChannel_.isNoneEvent() && socket_.fd() >= 0)
    {
        socket_.closeFd();
        ioChannel_.markFdClosed();
    }
#endif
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
SendResult TcpConnectionImpl::sendInLoop(const void *buffer, size_t length)
#else
SendResult TcpConnectionImpl::sendInLoop(const char *buffer, size_t length)
#endif
{
    loop_->assertInLoopThread();
    if (status_ != ConnStatus::Connected)
    {
        LOG_DEBUG << "Connection is not connected,give up sending";
        return SendResult::Closed;
    }
    if (!length) return SendResult::Sent;
    if (encryptionPending_ || tlsHandshakePending_)
    {
        if (!reserveQueuedBytes(length)) return SendResult::Rejected;
        auto &pending = ensureTlsPendingState().pendingTlsWriteBufferList;
        if (pending.empty() || !pending.back()->canAppend())
        {
            pending.push_back(PendingNode(BufferNode::newMemBufferNodeRaw()));
        }
        pending.back()->append(static_cast<const char *>(buffer), length);
        if (hasHighWaterMarkCallback() &&
            pending.back()->remainingBytes() >
                static_cast<long long>(highWaterMarkLen_))
        {
            notifyHighWaterMark(shared_from_this(),
                                pending.back()->remainingBytes());
        }
        return SendResult::Queued;
    }
    ssize_t sendLen = 0;
    if (!ioChannel_.isWriting() && writeBufferList_.empty())
    {
        // send directly
        TRANTOR_IO_ADD(directWriteAttempts, 1);
        const auto offered = std::min(length, kMaxDirectMemoryBytes);
        // Plain sockets bypass the TLS dispatch. writeRaw handles EINTR,
        // EAGAIN, byte accounting, activity and write readiness.
#ifdef BH_TRANTOR_LEGACY_WRITE_DISPATCH
        sendLen = writeInLoop(buffer, offered);
#else
        sendLen = tlsProviderPtr_ ? writeInLoop(buffer, offered)
                                  : writeRaw(static_cast<const char *>(buffer), offered);
#endif
        TRANTOR_IO_ADD(directWriteComplete, sendLen >= 0 && static_cast<size_t>(sendLen) == length);
        if (sendLen < 0)
        {
            LOG_TRACE << "write error";
            return SendResult::Rejected;
        }
        length -= sendLen;
    }
    if (length > 0 && status_ == ConnStatus::Connected)
    {
        if (!reserveQueuedBytes(length)) return SendResult::Rejected;
        // A budget-limited direct write can finish its offered prefix in
        // full. The remaining bytes still need a writable notification.
        if (!ioChannel_.isWriting()) ioChannel_.enableWriting();
        BH_TLS_TRACE(if (tlsProviderPtr_) tls_diag::queuedBytes += length;)
        if (writeBufferList_.empty() || !writeBufferList_.back()->canAppend())
        {
            writeBufferList_.push_back(PendingNode(BufferNode::newMemBufferNodeRaw()));
        }
        BH_TRAFFIC_ADD(copiedBytes, length);
        writeBufferList_.back()->append(static_cast<const char *>(buffer) +
                                            sendLen,
                                        length);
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
        return SendResult::Queued;
    }
    return length ? SendResult::Closed : SendResult::Sent;
}

SendResult TcpConnectionImpl::sendInLoopChecked(const char *data, size_t length)
{
    if (!loop_->isInLoopThread()) return SendResult::WrongThread;
    return sendInLoop(data, length);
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
        auto buffer = PooledOwner<std::string>::create(msg, len);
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
            PooledOwner<std::string>::create(static_cast<const char *>(msg), len);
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
        auto buffer = PooledOwner<std::string>::create(msg);
        loop_->queueInLoop(
            [thisPtr = shared_from_this(), buffer = std::move(buffer)]() {
                thisPtr->sendInLoop(buffer->data(), buffer->length());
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
        auto buffer = PooledOwner<std::string>::create(std::move(msg));
        loop_->queueInLoop(
            [thisPtr = shared_from_this(), buffer = std::move(buffer)]() {
                thisPtr->sendInLoop(buffer->data(), buffer->length());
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
    if (!loop_->isInLoopThread())
    {
        loop_->queueInLoop([thisPtr = shared_from_this(), buffer = std::move(buffer)]() mutable {
            thisPtr->send(std::move(buffer));
        });
        return;
    }
    if (status_ != ConnStatus::Connected || !buffer.readableBytes()) return;
    if (tlsProviderPtr_ || encryptionPending_ || tlsHandshakePending_)
    {
        sendInLoop(buffer.peek(), buffer.readableBytes());
        return;
    }
    // Keep the allocation-free direct write for small responses. If it
    // blocks, transfer the remaining storage instead of copying it.
    if (!ioChannel_.isWriting() && writeBufferList_.empty())
    {
        const auto n = writeRaw(buffer.peek(),
                                std::min(buffer.readableBytes(), kMaxDirectMemoryBytes));
        if (n < 0) return;
        if (static_cast<size_t>(n) == buffer.readableBytes()) return;
        buffer.retrieve(static_cast<size_t>(n));
    }
    sendRawNode(BufferNode::newOwnedBufferNodeRaw(std::move(buffer)), false);
}

void TcpConnectionImpl::sendFile(const char *fileName,
                                 long long offset,
                                 long long length)
{
    assert(fileName);
#ifdef _WIN32
    sendFile(utils::toWidePath(fileName).c_str(), offset, length);
#else   // _WIN32
    if (loop_->isInLoopThread())
    {
        auto fileNode = BufferNode::newFileBufferNodeRaw(fileName, offset, length);
        if (!fileNode->available())
        {
            LOG_SYSERR << fileName << " open error";
            return;
        }
        sendRawNode(std::move(fileNode));
        return;
    }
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

void TcpConnectionImpl::sendHeaderAndBody(std::string_view header,
                                             std::shared_ptr<const void> owner,
                                             std::string_view body)
{
    if (header.size() > 10) {
        send(header.data(), header.size());
        send(body.data(), body.size());
        return;
    }
    if (!loop_->isInLoopThread()) {
        // Borrowed input must be copied before returning to the caller.
        if (!owner) {
            std::string copy(header);
            copy.append(body);
            send(std::move(copy));
            return;
        }
        auto node = BufferNode::newHeaderBodyNodeRaw(header, std::move(owner), body);
        loop_->queueInLoop([self = shared_from_this(), node = std::move(node)]() mutable {
            self->sendRawNode(std::move(node));
        });
        return;
    }
    if (owner) {
        sendRawNode(BufferNode::newHeaderBodyNodeRaw(header, std::move(owner), body));
        return;
    }
    if (status_ != ConnStatus::Connected) return;
    // Plain sockets can writev directly from the caller's bytes. Only the
    // unsent tail is copied into the ordered transport queue.
    InlineHeaderBodyNode node(header, {}, body);
    if (!tlsProviderPtr_ && !encryptionPending_ && !tlsHandshakePending_ &&
        writeBufferList_.empty() && !ioChannel_.isWriting()) {
        if (sendNodeInLoop(&node, kMaxDirectMemoryBytes) < 0) return;
    }
    while (node.remainingBytes() > 0 && status_ == ConnStatus::Connected) {
        const char *data;
        size_t len;
        node.getData(data, len);
        sendInLoop(data, len);
        node.retrieve(len);
    }
}

void TcpConnectionImpl::sendBuffers(std::shared_ptr<MsgBuffer> header,
                                    std::shared_ptr<const void> bodyOwner,
                                    std::string_view body)
{
    if (loop_->isInLoopThread())
    {
        // 空闲连接且非 TLS：先用栈上借用节点 writev 直写，避免为每个响应
        // 构造/回收 BufferNode 以及复制 bodyOwner 的原子引用计数。
        if (!tlsProviderPtr_ && !encryptionPending_ && !tlsHandshakePending_ &&
            writeBufferList_.empty() && !ioChannel_.isWriting() &&
            status_ == ConnStatus::Connected && header && !body.empty() &&
            header->readableBytes() + body.size() <= kMaxDirectMemoryBytes)
        {
            BorrowedHeaderBodyNode node(*header, body);
            if (sendNodeInLoop(&node, kMaxDirectMemoryBytes) < 0)
                return;
            if (node.remainingBytes() == 0)
                return;
            if (status_ == ConnStatus::Connected)
            {
                sendRawNode(BufferNode::newSharedBufferNodeRaw(
                    std::move(header), std::move(bodyOwner), node.bodyView()), false);
            }
            return;
        }
        sendRawNode(BufferNode::newSharedBufferNodeRaw(
            std::move(header), std::move(bodyOwner), body));
        return;
    }
    sendOwnedNode(BufferNode::newSharedBufferNode(
        std::move(header), std::move(bodyOwner), body));
}

void TcpConnectionImpl::sendBuffers(std::shared_ptr<MsgBuffer> header,
                                    std::string_view inlineBody)
{
    if (loop_->isInLoopThread())
    {
        auto node = BufferNode::newInlineBufferNodeRaw(header, inlineBody);
        if (!node) {
            send(header);
            send(inlineBody.data(), inlineBody.size());
            return;
        }
        sendRawNode(std::move(node));
        return;
    }
    auto node = BufferNode::newInlineBufferNode(header, inlineBody);
    if (!node) {
        send(header);
        send(inlineBody.data(), inlineBody.size());
        return;
    }
    sendOwnedNode(std::move(node));
}

void TcpConnectionImpl::sendOwnedNode(BufferNodePtr node, bool tryDirect)
{
    if (!loop_->isInLoopThread())
    {
        loop_->queueInLoop([self = shared_from_this(), node = std::move(node), tryDirect]() mutable {
            self->sendOwnedNode(std::move(node), tryDirect);
        });
        return;
    }
    sendPendingNode(PendingNode(std::move(node)), tryDirect);
}

void TcpConnectionImpl::sendRawNode(RawBufferNode node, bool tryDirect)
{
    assert(loop_->isInLoopThread());
    sendPendingNode(PendingNode(std::move(node)), tryDirect);
}

void TcpConnectionImpl::sendPendingNode(PendingNode node, bool tryDirect)
{
    if (status_ != ConnStatus::Connected || node->remainingBytes() == 0)
        return;
    if (encryptionPending_ || tlsHandshakePending_)
    {
        if (isTrackedPendingNode(node.get()) &&
            !reserveQueuedBytes(static_cast<std::size_t>(node->remainingBytes()))) return;
        ensureTlsPendingState().pendingTlsWriteBufferList.push_back(std::move(node));
        return;
    }
    const bool limitedNode = node->isStream() || node->isFile();
    const size_t directBudget =
        limitedNode ? kMaxStreamBytesPerLoopTurn : kMaxDirectMemoryBytes;
    if (tryDirect && writeBufferList_.empty() && sendNodeInLoop(node.get(), directBudget) < 0)
        return;
    if (status_ != ConnStatus::Connected) return;
    if (node->remainingBytes() > 0)
    {
        if (!ioChannel_.isWriting())
            ioChannel_.enableWriting();
        const auto remaining = node->remainingBytes();
        BH_TLS_TRACE(if (tlsProviderPtr_) tls_diag::queuedBytes += static_cast<size_t>(remaining);)
        if (isTrackedPendingNode(node.get()) &&
            !reserveQueuedBytes(static_cast<std::size_t>(remaining))) return;
        writeBufferList_.push_back(std::move(node));
        if (hasHighWaterMarkCallback() && remaining > static_cast<long long>(highWaterMarkLen_))
            notifyHighWaterMark(shared_from_this(), remaining);
    }
}

void TcpConnectionImpl::sendStream(
    std::function<std::size_t(char *, std::size_t)> callback)
{
    if (loop_->isInLoopThread())
    {
        auto node = BufferNode::newStreamBufferNodeRaw(std::move(callback));
        if (encryptionPending_ || tlsHandshakePending_)
        {
            ensureTlsPendingState().pendingTlsWriteBufferList.push_back(PendingNode(std::move(node)));
            return;
        }
        if (writeBufferList_.empty())
        {
            auto n = sendNodeInLoop(node.get(), kMaxStreamBytesPerLoopTurn);
            if (node->remainingBytes() > 0 && n >= 0)
                writeBufferList_.push_back(PendingNode(std::move(node)));
            return;
        }
        else
        {
            writeBufferList_.push_back(PendingNode(std::move(node)));
        }
    }
    else
    {
        auto node = BufferNode::newStreamBufferNode(std::move(callback));
        loop_->queueInLoop([thisPtr = shared_from_this(),
                            node = std::move(node)]() mutable {
            LOG_TRACE << "Push send stream to list";
            if (thisPtr->encryptionPending_ || thisPtr->tlsHandshakePending_)
            {
                thisPtr->ensureTlsPendingState().pendingTlsWriteBufferList.push_back(PendingNode(std::move(node)));
                return;
            }
            if (thisPtr->writeBufferList_.empty())
            {
                auto n = thisPtr->sendNodeInLoop(node.get(), kMaxStreamBytesPerLoopTurn);
                if (node->remainingBytes() > 0 && n >= 0)
                    thisPtr->writeBufferList_.push_back(PendingNode(std::move(node)));
            }
            else
            {
                thisPtr->writeBufferList_.push_back(PendingNode(std::move(node)));
            }
        });
    }
}

ssize_t TcpConnectionImpl::sendNodeInLoop(BufferNode *nodePtr,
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
        // 内存响应的首次直写和排队续写也由调用方分别传入预算。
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
                BH_TRAFFIC_ADD(writevCalls, 1);
                nWritten = ::writev(socket_.fd(), parts, 2);
                TRANTOR_IO_ADD(writevCalls, 1);
                TRANTOR_IO_WRITE(nWritten, len, errno);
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
            // Gather the header and as much body as fits in the first TLS
            // record. Larger bodies remain borrowed after that first record.
            static constexpr size_t recordSize = 16 * 1024;
            if (tlsProviderPtr_ && !next.empty() && len < recordSize)
            {
                // Scratch belongs to this I/O thread. No MsgBuffer growth or
                // retrieveAll shrink cycle, even for repeated 10 KiB frames.
                thread_local std::array<char, recordSize> tlsGather;
                const size_t bodyBytes = std::min(next.size(), recordSize - len);
                BH_TRAFFIC_ADD(copiedBytes, len + bodyBytes);
                BH_TLS_TRACE(++tls_diag::gatherCopies; tls_diag::gatherBytes += len + bodyBytes;)
                std::memcpy(tlsGather.data(), data, len);
                std::memcpy(tlsGather.data() + len, next.data(), bodyBytes);
                const size_t combined = len + bodyBytes;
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
        BH_TRAFFIC_ADD(writeCalls, 1);
        nWritten = ::write(socket_.fd(), buffer, length);
        TRANTOR_IO_WRITE(nWritten, length, errno);
    } while (nWritten < 0 && errno == EINTR);
#else
    const int toSend = static_cast<int>(
        std::min<size_t>(length, static_cast<size_t>(std::numeric_limits<int>::max())));
    BH_TRAFFIC_ADD(writeCalls, 1);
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
    // Switch before any plaintext writes drain; pipelined TLS records must
    // remain in the generic STARTTLS path even while the upgrade is pending.
    ioChannel_.setRawReadCallback([](void *p) {
        static_cast<TcpConnectionImpl *>(p)->readCallback();
    });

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
    {
        dispatchTlsRead(&readBuffer_);
    }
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
    BH_TRAFFIC_ADD(plaintextCallbacks, 1);
    auto *connection = static_cast<TcpConnectionImpl *>(self);
    if (connection->hasBorrowedReceive())
    {
        connection->invokeBorrowedReceive(*self, buffer);
        return;
    }
    if (const auto *owner = TlsReadDispatch::ownerFor(connection))
        self->invokeRecvMsgCallback(*owner, buffer);
    else
        self->invokeRecvMsgCallback(connection->shared_from_this(), buffer);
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
            ensureTlsPendingState().pendingTlsWriteBufferList.push_back(PendingNode(asyncStreamNode));
        else
            writeBufferList_.push_back(PendingNode(asyncStreamNode));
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
                thisPtr->ensureTlsPendingState().pendingTlsWriteBufferList.push_back(PendingNode(std::move(node)));
            }
            else if (thisPtr->writeBufferList_.empty() &&
                     node->remainingBytes() > 0)
            {
                auto n = thisPtr->sendNodeInLoop(node.get(), kMaxStreamBytesPerLoopTurn);
                if (n >= 0 && (node->remainingBytes() > 0 || node->available()))
                    thisPtr->writeBufferList_.push_back(PendingNode(std::move(node)));
            }
            else
            {
                thisPtr->writeBufferList_.push_back(PendingNode(std::move(node)));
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
        std::find_if(tlsPending_->pendingTlsWriteBufferList.begin(),
                     tlsPending_->pendingTlsWriteBufferList.end(),
                     [&](const PendingNode &entry) {
                         return entry.get() == node.get();
                     }) != tlsPending_->pendingTlsWriteBufferList.end();
    if (data)
    {
        if (len > 0)
        {
            if (!isPendingTlsNode && !writeBufferList_.empty() &&
                node.get() == writeBufferList_.front().get() &&
                node->remainingBytes() == 0)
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
            node.get() == writeBufferList_.front().get() &&
            !ioChannel_.isWriting())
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
