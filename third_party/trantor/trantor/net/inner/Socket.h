/**
 *
 *  Socket.h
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

#pragma once

#include <trantor/utils/NonCopyable.h>
#include <trantor/net/InetAddress.h>
#include <trantor/utils/Logger.h>
#include <string>
#include <system_error>
#ifndef _WIN32
#include <unistd.h>
#endif
#include <fcntl.h>

namespace trantor
{
class Socket : NonCopyable
{
  public:
    static int createNonblockingSocketOrDie(int family)
    {
#ifdef __linux__
        int sock = ::socket(family,
                            SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC,
                            IPPROTO_TCP);
#else
        int sock = static_cast<int>(::socket(family, SOCK_STREAM, IPPROTO_TCP));
        if (sock >= 0) setNonBlockAndCloseOnExec(sock);
#endif
        if (sock < 0)
        {
            LOG_SYSERR << "sockets::createNonblockingOrDie";
#ifdef _WIN32
            throw std::system_error(WSAGetLastError(), std::system_category(), "socket");
#else
            throw std::system_error(errno, std::generic_category(), "socket");
#endif
        }
        LOG_TRACE << "sock=" << sock;
        return sock;
    }

    static int getSocketError(int sockfd)
    {
        int optval;
        socklen_t optlen = static_cast<socklen_t>(sizeof optval);
#ifdef _WIN32
        if (::getsockopt(
                sockfd, SOL_SOCKET, SO_ERROR, (char *)&optval, &optlen) < 0)
#else
        if (::getsockopt(sockfd, SOL_SOCKET, SO_ERROR, &optval, &optlen) < 0)
#endif
        {
            return errno;
        }
        else
        {
            return optval;
        }
    }

    static int connect(int sockfd, const InetAddress &addr)
    {
        if (addr.isIpV6())
            return ::connect(sockfd,
                             addr.getSockAddr(),
                             static_cast<socklen_t>(
                                 sizeof(struct sockaddr_in6)));
        else
            return ::connect(sockfd,
                             addr.getSockAddr(),
                             static_cast<socklen_t>(
                                 sizeof(struct sockaddr_in)));
    }

    static bool isSelfConnect(int sockfd);

    explicit Socket(int sockfd) : sockFd_(sockfd)
    {
    }
    ~Socket();
    /// abort if address in use
    void bindAddress(const InetAddress &localaddr);
    /// abort if address in use
    void listen();
    int accept(InetAddress *peeraddr);
    void closeWrite();
    int read(char *buffer, uint64_t len);
    int fd() const
    {
        return sockFd_;
    }
    /// Close the underlying descriptor early (idempotent).
    int releaseFd() noexcept { int fd = sockFd_; sockFd_ = -1; return fd; }
    void closeFd();
    static struct sockaddr_in6 getLocalAddr(int sockfd);
    static struct sockaddr_in6 getPeerAddr(int sockfd);

    ///
    /// Enable/disable TCP_NODELAY (disable/enable Nagle's algorithm).
    ///
    void setTcpNoDelay(bool on);

    ///
    /// Enable/disable SO_REUSEADDR
    ///
    void setReuseAddr(bool on);

    ///
    /// Enable/disable SO_REUSEPORT
    ///
    void setReusePort(bool on);

    ///
    /// Enable/disable SO_KEEPALIVE
    ///
    void setKeepAlive(bool on);
    int getSocketError();

  protected:
    int sockFd_;

  public:
    // taken from muduo
    static void setNonBlockAndCloseOnExec(int sockfd)
    {
#ifdef _WIN32
        // TODO how to set FD_CLOEXEC on windows? is it necessary?
        u_long arg = 1;
        auto ret = ioctlsocket(sockfd, (long)FIONBIO, &arg);
        if (ret)
        {
            LOG_ERROR << "ioctlsocket error";
        }
#else
        // 新创建或新接受的套接字默认没有额外状态标志，直接设置目标标志即可，
        // 省掉 F_GETFL / F_GETFD 两次系统调用（每个新连接由 4 次 fcntl 降为 2 次）。
        int ret = ::fcntl(sockfd, F_SETFL, O_NONBLOCK);
        (void)ret;
        ret = ::fcntl(sockfd, F_SETFD, FD_CLOEXEC);
        (void)ret;
#endif
    }
};

}  // namespace trantor
