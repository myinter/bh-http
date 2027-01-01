/**
 *
 *  @file TcpServer.cc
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

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/net/TcpServer.h>
#include <trantor/utils/Logger.h>
#include <trantor/utils/SmartSync.h>
#include <functional>
#include <vector>
#include "Acceptor.h"
#include "inner/TcpConnectionImpl.h"
#ifdef BH_TRANTOR_ORDERED_SLOTS
#include <algorithm>
#include <array>
#include <type_traits>

namespace
{
// Only unused storage is sorted. Never relocate a live connection or change
// epoll callback order. allocate_shared rebinds this to its control-block type.
template <class T>
struct OrderedSlots
{
    using value_type = T;
    using is_always_equal = std::true_type;
    using Pool = bh_pool_detail::SharedAllocator<T>;

    OrderedSlots() = default;
    template <class U>
    OrderedSlots(const OrderedSlots<U> &) noexcept {}
    template <class U>
    bool operator==(const OrderedSlots<U> &) const noexcept { return true; }

    struct Batch
    {
        std::array<T *, 32> slots{};
        size_t count = 0;

        Batch()
        {
            // Initialize the underlying thread cache first so it outlives us.
            slots[0] = Pool{}.allocate(1);
            count = 1;
        }
        ~Batch()
        {
            while (count) Pool{}.deallocate(slots[--count], 1);
        }
        void refill()
        {
            while (count < slots.size())
            {
                try
                {
                    T *slot = Pool{}.allocate(1);
                    slots[count++] = slot;
                }
                catch (const std::bad_alloc &)
                {
                    // Speculative reservations must not reject a valid accept.
                    if (!count) throw;
                    break;
                }
            }
            std::sort(slots.begin(), slots.begin() + count, std::less<T *>{});
        }
    };

    T *allocate(size_t n)
    {
        if (n != 1) return Pool{}.allocate(n);
        static thread_local Batch batch;
        if (!batch.count) batch.refill();
        return batch.slots[--batch.count];
    }
    void deallocate(T *p, size_t n) noexcept
    {
        // Last release can occur on a Worker after the accept thread exits.
        Pool{}.deallocate(p, n);
    }
};
}  // namespace
#endif

using namespace trantor;
using namespace std::placeholders;

TcpServer::TcpServer(EventLoop *loop,
                     const InetAddress &address,
                     std::string name,
                     bool reUseAddr,
                     bool reUsePort)
    : loop_(loop),
      acceptorPtr_(new Acceptor(loop, address, reUseAddr, reUsePort)),
      serverName_(std::move(name)),
      recvMessageCallback_([](const TcpConnectionPtr &, MsgBuffer *buffer) {
          LOG_ERROR << "unhandled recv message [" << buffer->readableBytes()
                    << " bytes]";
          buffer->retrieveAll();
      }),
      ioLoops_(BlockMemPool::global()),
      numIoLoops_(1)
{
    ioLoops_.push_back(loop);
    // 连接表只做插入/查找/删除，没有遍历扩容以外的用途；提高装载因子使 100 万连接
    // 仍停留在 2^20 桶（32 MiB 条目表），而不是扩容到 2^21 桶（128 MiB 取整块）。
    connSet_.max_load_factor(0.96f);
    // 所有连接共享同一份回调集合：每个 TcpConnection 只需保存一个 shared_ptr，
    // 不再为每条连接内嵌 4 个 std::function。
    connectionCallbacks_ = make_segmented_shared<TcpCallbacks>();
    connectionCallbacks_->recvMsg = [this](const TcpConnectionPtr &conn, MsgBuffer *buf) {
        if (recvMessageCallback_)
            recvMessageCallback_(conn, buf);
    };
    connectionCallbacks_->connection = [this](const TcpConnectionPtr &connectionPtr) {
        if (connectionCallback_)
            connectionCallback_(connectionPtr);
    };
    connectionCallbacks_->writeComplete = [this](const TcpConnectionPtr &connectionPtr) {
        if (writeCompleteCallback_)
            writeCompleteCallback_(connectionPtr);
    };
    connectionCallbacks_->close = [this](const TcpConnectionPtr &closeConnPtr) {
        connectionClosed(closeConnPtr);
    };
    acceptorPtr_->setNewConnectionCallback(
        [this](int fd, const InetAddress &peer) { newConnection(fd, peer); });
}

TcpServer::~TcpServer()
{
    // loop_->assertInLoopThread();
    LOG_TRACE << "TcpServer::~TcpServer [" << serverName_ << "] destructing";
}

void TcpServer::setBeforeListenSockOptCallback(SockOptCallback cb)
{
    acceptorPtr_->setBeforeListenSockOptCallback(std::move(cb));
}

void TcpServer::setAfterAcceptSockOptCallback(SockOptCallback cb)
{
    acceptorPtr_->setAfterAcceptSockOptCallback(std::move(cb));
}

void TcpServer::newConnection(int sockfd, const InetAddress &peer)
{
    LOG_TRACE << "new connection:fd=" << sockfd
              << " address=" << peer.toIpPort();
    loop_->assertInLoopThread();
    EventLoop *ioLoop = ioLoops_[nextLoopIdx_];
    if (++nextLoopIdx_ >= numIoLoops_)
    {
        nextLoopIdx_ = 0;
    }
    std::shared_ptr<TcpConnectionImpl> newPtr;
    if (policyPtr_)
    {
        assert(sslContextPtr_);
        newPtr = make_segmented_shared<TcpConnectionImpl>(
            ioLoop, sockfd, peer, policyPtr_, sslContextPtr_, initialReadBufferBytes_,
            tcpNoDelay_, tcpKeepAlive_,
#ifdef __linux__
            true
#else
            false
#endif
        );
    }
    else
    {
#ifdef BH_TRANTOR_ORDERED_SLOTS
        newPtr = std::allocate_shared<TcpConnectionImpl>(OrderedSlots<TcpConnectionImpl>{},
#else
        newPtr = make_segmented_shared<TcpConnectionImpl>(
#endif
            ioLoop, sockfd, peer, nullptr, nullptr, initialReadBufferBytes_,
            tcpNoDelay_, tcpKeepAlive_,
#ifdef __linux__
            true
#else
            false
#endif
        );
    }

#ifdef BH_TRANTOR_IO_URING
    newPtr->useIoUring_ = useIoUring_ && !policyPtr_;
#endif
    newPtr->setCallbacks(connectionCallbacks_);
    connSet_.try_emplace(newPtr, uint8_t{1});
    if (idleTimeout_ > 0)
    {
        // Publish a fully initialized connection once. Registering idle
        // expiry separately used to wake the I/O loop before callbacks were set.
        newPtr->establish(idleTimeout_, timingWheelMap_.at(ioLoop));
    }
    else
        newPtr->connectEstablished();
}

void TcpServer::start()
{
    loop_->runInLoop([this]() {
        assert(!started_);
        if (idleTimeout_ > 0)
        {
            for (EventLoop *loop : ioLoops_)
            {
                timingWheelMap_[loop] =
                    make_segmented_shared<TimingWheel>(loop,
                                                  idleTimeout_,
                                                  1.0F,
                                                  idleTimeout_ < 500
                                                      ? idleTimeout_ + 1
                                                      : 100);
            }
        }
        LOG_TRACE << "map size=" << timingWheelMap_.size();
        acceptorPtr_->setListenSocketOptions(tcpNoDelay_, tcpKeepAlive_);
#ifdef BH_TRANTOR_IO_URING
        if (useIoUring_ && !policyPtr_) acceptorPtr_->enableIoUring();
#endif
        acceptorPtr_->listen();
        started_ = true;
    });
}
std::vector<TcpConnectionPtr> TcpServer::stopAccepting()
{
    loop_->assertInLoopThread();
    acceptorPtr_.reset();
    std::vector<TcpConnectionPtr> out;
    out.reserve(connSet_.size());
    for (const auto &kv : connSet_)
    {
        out.push_back(kv.first);
    }
    return out;
}

void TcpServer::stop()
{
    if (loop_->isInLoopThread())
    {
        acceptorPtr_.reset();
        // copy the connSet_ to a vector, use the vector to close the
        // connections to avoid the iterator invalidation.
        PooledVector<TcpConnectionPtr> connPtrs{BlockMemPool::threadLocal()};
        connPtrs.reserve(connSet_.size());
        for (auto &conn : connSet_)
        {
            connPtrs.push_back(conn.first);
        }
        for (auto &connection : connPtrs)
        {
            connection->forceClose();
        }
    }
    else
    {
        sync::Event done;
        loop_->queueInLoop([this, &done]() {
            acceptorPtr_.reset();
            PooledVector<TcpConnectionPtr> connPtrs{BlockMemPool::threadLocal()};
            connPtrs.reserve(connSet_.size());
            for (auto &conn : connSet_)
            {
                connPtrs.push_back(conn.first);
            }
            for (auto &connection : connPtrs)
            {
                connection->forceClose();
            }
            done.set();
        });
        done.wait();
    }
    loopPoolPtr_.reset();
    for (auto &iter : timingWheelMap_)
    {
        sync::Event done;
        iter.second->getLoop()->runInLoop([&iter, &done]() mutable {
            iter.second.reset();
            done.set();
        });
        done.wait();
    }
}
void TcpServer::handleCloseInLoop(const TcpConnectionPtr &connectionPtr)
{
    size_t n = connSet_.erase(connectionPtr);
    (void)n;
    assert(n == 1);
    auto connLoop = connectionPtr->getLoop();

    // NOTE: always queue this operation in connLoop, because this connection
    // may be in loop_'s current active channels, waiting to be processed.
    // If `connectDestroyed()` is called here, we will be using an wild pointer
    // later.
    connLoop->queueConnectionDestruction(connectionPtr);
}
void TcpServer::connectionClosed(const TcpConnectionPtr &connectionPtr)
{
    LOG_TRACE << "connectionClosed";
    if (loop_->isInLoopThread())
    {
        handleCloseInLoop(connectionPtr);
    }
    else
    {
        loop_->queueInLoop(
            [this, connectionPtr]() { handleCloseInLoop(connectionPtr); });
    }
}

std::string TcpServer::ipPort() const
{
    return acceptorPtr_->addr().toIpPort();
}

const trantor::InetAddress &TcpServer::address() const
{
    return acceptorPtr_->addr();
}

void TcpServer::enableSSL(
    const std::string &certPath,
    const std::string &keyPath,
    bool useOldTLS,
    const std::vector<std::pair<std::string, std::string>> &sslConfCmds,
    const std::string &caPath)
{
    policyPtr_ = TLSPolicy::defaultServerPolicy(certPath, keyPath);
    policyPtr_->setUseOldTLS(useOldTLS)
        .setConfCmds(sslConfCmds)
        .setCaPath(caPath)
        .setValidate(caPath.empty() ? false : true);
    sslContextPtr_ = newSSLContext(*policyPtr_, true);
}

void TcpServer::reloadSSL()
{
    if (loop_->isInLoopThread())
    {
        if (policyPtr_)
        {
            sslContextPtr_ = newSSLContext(*policyPtr_, true);
        }
    }
    else
    {
        loop_->queueInLoop([this]() {
            if (policyPtr_)
            {
                sslContextPtr_ = newSSLContext(*policyPtr_, true);
            }
        });
    }
}
