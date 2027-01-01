#ifdef BH_TRANTOR_IO_URING
#include <trantor/net/inner/uring/IoUringContext.h>
#endif
/**
 *
 *  Acceptor.cc
 *  An Tao
 *
 *  Public header file in trantor lib.
 *
 *  Copyright 2018, An Tao.  All rights reserved.
 *  Use of this source code is governed by a BSD-style license
 *  that can be found in the License file.
 *
 *
 */

#include "Acceptor.h"
using namespace trantor;

#ifndef O_CLOEXEC
#define O_CLOEXEC O_NOINHERIT
#endif

Acceptor::Acceptor(EventLoop *loop,
                   const InetAddress &addr,
                   bool reUseAddr,
                   bool reUsePort)

    :
#ifndef _WIN32
      idleFd_(::open("/dev/null", O_RDONLY | O_CLOEXEC)),
#endif
      sock_(
          Socket::createNonblockingSocketOrDie(addr.getSockAddr()->sa_family)),
      addr_(addr),
      loop_(loop),
      acceptChannel_(loop, sock_.fd())
{
    sock_.setReuseAddr(reUseAddr);
    sock_.setReusePort(reUsePort);
    sock_.bindAddress(addr_);
    acceptChannel_.setReadCallback(std::bind(&Acceptor::readCallback, this));
    if (addr_.toPort() == 0)
    {
        addr_ = InetAddress{Socket::getLocalAddr(sock_.fd())};
    }
}
Acceptor::~Acceptor()
{
#ifdef BH_TRANTOR_IO_URING
    if (uring_)
    {
        if (uring_->detach()) sock_.releaseFd();
    }
    else
#endif
    {
        acceptChannel_.disableAll();
        acceptChannel_.remove();
    }
#ifndef _WIN32
    ::close(idleFd_);
#endif
}
void Acceptor::listen()
{
    loop_->assertInLoopThread();
#ifdef __linux__
    // On Linux, accepted sockets inherit SO_KEEPALIVE and TCP_NODELAY from the
    // listening socket, avoiding two setsockopt() calls per accepted connection.
    if (tcpKeepAlive_)
        sock_.setKeepAlive(true);
    if (tcpNoDelay_)
        sock_.setTcpNoDelay(true);
#endif
    if (beforeListenSetSockOptCallback_)
        beforeListenSetSockOptCallback_(sock_.fd());
    sock_.listen();
#ifdef BH_TRANTOR_IO_URING
    if (uring_) return uring_->update(true, false);
#endif
    acceptChannel_.enableReading();
}

void Acceptor::readCallback()
{
    // 每次可读事件最多接受 kMaxAcceptPerTurn 个连接，避免突发建连长时间占用事件循环。
    // 串行建连（上一轮仅接到 1 个连接且遇到 EAGAIN）时进入单次 accept 模式，
    // 省去每个连接一次失败的 accept4()；连续 4 次后放开一次批量探测以应对突发。
    static constexpr int kMaxAcceptPerTurn = 64;
    static constexpr std::uint8_t kSingleAcceptProbeInterval = 4;
    const int acceptLimit = singleAcceptMode_ ? 1 : kMaxAcceptPerTurn;
    int accepted = 0;
    InetAddress peer;
    for (; accepted < acceptLimit; ++accepted)
    {
        int newsock = sock_.accept(&peer);
        if (newsock >= 0)
        {
            if (afterAcceptSetSockOptCallback_)
                afterAcceptSetSockOptCallback_(newsock);
            if (newConnectionCallback_)
            {
                newConnectionCallback_(newsock, peer);
            }
            else
            {
#ifndef _WIN32
                ::close(newsock);
#else
                closesocket(newsock);
#endif
            }
            continue;
        }

#ifndef _WIN32
        if (errno == EAGAIN || errno == EWOULDBLOCK)
        {
            // 监听队列已经取空，这是最常见的情况。
            if (accepted == 1)
            {
                singleAcceptMode_ = true;
                singleAcceptStreak_ = 0;
            }
            else if (accepted > 1)
            {
                singleAcceptMode_ = false;
                singleAcceptStreak_ = 0;
            }
            return;
        }
        if (errno == EINTR)
        {
            continue;
        }
        if (errno == EMFILE)
        {
            // 延续原逻辑：先关掉占位的 /dev/null，再接受并立即关闭一个连接，
            // 给上层留出 fd 名额后重新占用 /dev/null，然后返回等待下一轮事件。
            ::close(idleFd_);
            idleFd_ = sock_.accept(&peer);
            if (idleFd_ >= 0)
                ::close(idleFd_);
            idleFd_ = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
            return;
        }
#endif
        LOG_SYSERR << "Acceptor::readCallback";
        return;
    }
    if (acceptLimit == 1)
    {
        if (++singleAcceptStreak_ >= kSingleAcceptProbeInterval)
        {
            singleAcceptMode_ = false;
            singleAcceptStreak_ = 0;
        }
    }
    else if (accepted >= 2)
    {
        singleAcceptMode_ = false;
        singleAcceptStreak_ = 0;
    }
}
