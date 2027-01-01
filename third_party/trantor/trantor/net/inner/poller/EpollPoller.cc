/**
 *
 *  EpollPoller.cc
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

#include <trantor/utils/Logger.h>
#include <algorithm>
#include <trantor/net/inner/IoDiagnostics.h>
#include "Channel.h"
#include "EpollPoller.h"
#ifdef __linux__
#include <poll.h>
#include <sys/epoll.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <assert.h>
#include <strings.h>
#include <iostream>
#include <atomic>
#if (defined(__sparc__) || defined(__sparc))
#define TRANTOR_RDHUP 0x2800 /* EPOLLRDHUP | POLLRDHUP */
#endif
#elif defined _WIN32
#include "Wepoll.h"
#include <assert.h>
#include <iostream>
#include <winsock2.h>
#include <fcntl.h>
#define EPOLL_CLOEXEC _O_NOINHERIT
#endif
namespace trantor
{
#if defined __linux__ || defined _WIN32

#if defined __linux__
static_assert(EPOLLIN == POLLIN, "EPOLLIN != POLLIN");
static_assert(EPOLLPRI == POLLPRI, "EPOLLPRI != POLLPRI");
static_assert(EPOLLOUT == POLLOUT, "EPOLLOUT != POLLOUT");
#if (defined(__sparc__) || defined(__sparc))
static_assert(EPOLLRDHUP & TRANTOR_RDHUP,
              "EPOLLRDHUP not included in TRANTOR_RDHUP");
#else
static_assert(EPOLLRDHUP == POLLRDHUP, "EPOLLRDHUP != POLLRDHUP");
#endif
static_assert(EPOLLERR == POLLERR, "EPOLLERR != POLLERR");
static_assert(EPOLLHUP == POLLHUP, "EPOLLHUP != POLLHUP");
#endif

namespace
{
const int kNew = -1;
const int kAdded = 1;
const int kDeleted = 2;
}  // namespace

EpollPoller::EpollPoller(EventLoop *loop)
    : Poller(loop),
#ifdef _WIN32
      // wepoll does not support flags
      epollfd_(::epoll_create1(0)),
#else
      epollfd_(::epoll_create1(EPOLL_CLOEXEC)),
#endif
      events_(kInitEventListSize)
{
}
EpollPoller::~EpollPoller()
{
#ifdef _WIN32
    epoll_close(epollfd_);
#else
    close(epollfd_);
#endif
}
#ifdef _WIN32
bool EpollPoller::postEvent(uint64_t event)
{
    return epoll_post_signal(epollfd_, event) != 0;
}
#endif
void EpollPoller::poll(int timeoutMs, PooledChannelList *activeChannels)
{
    const int64_t timeoutNs =
        timeoutMs < 0 ? -1 : static_cast<int64_t>(timeoutMs) * 1000000LL;
    pollNs(timeoutNs, activeChannels);
}

void EpollPoller::pollNs(int64_t timeoutNs, PooledChannelList *activeChannels)
{
#if defined(__linux__) && defined(BH_TRANTOR_DIRECT_EPOLL) && !defined(__sparc__) && !defined(__sparc)
    (void)activeChannels;
    // Grow only after the previous batch has been consumed.
    if (growOnNextPoll_)
    {
        events_.resize(std::min(events_.size() * 2, readyBatchLimit_));
        growOnNextPoll_ = false;
    }
    readyCount_ = 0;
#endif
#ifdef BH_TRANTOR_ADAPTIVE_READY
    const int maxEvents = static_cast<int>(batch_.limit(std::min(events_.size(), readyBatchLimit_)));
#else
    const int maxEvents = static_cast<int>(std::min(events_.size(), readyBatchLimit_));
#endif
    int numEvents = -1;
#if defined(__linux__) && defined(SYS_epoll_pwait2)
    static std::atomic<bool> usePwait2{true};
    if (timeoutNs > 0 && timeoutNs < 1000000LL && usePwait2.load(std::memory_order_relaxed))
    {
        struct timespec ts;
        ts.tv_sec = static_cast<time_t>(timeoutNs / 1000000000LL);
        ts.tv_nsec = static_cast<long>(timeoutNs % 1000000000LL);
        numEvents = static_cast<int>(
            ::syscall(SYS_epoll_pwait2, epollfd_, events_.data(), maxEvents, &ts, nullptr, size_t{0}));
        if (numEvents < 0 && errno == ENOSYS)
        {
            usePwait2.store(false, std::memory_order_relaxed);
            const int timeoutMs = static_cast<int>(std::min<int64_t>(
                (timeoutNs + 999999) / 1000000, std::numeric_limits<int>::max()));
            numEvents = ::epoll_wait(epollfd_, events_.data(), maxEvents, timeoutMs);
        }
    }
    else
#endif
    {
        int timeoutMs = 0;
        if (timeoutNs > 0)
        {
            const int64_t ms = (timeoutNs + 999999) / 1000000;
            timeoutMs = ms > std::numeric_limits<int>::max()
                            ? std::numeric_limits<int>::max()
                            : static_cast<int>(ms);
        }
        else if (timeoutNs < 0)
        {
            timeoutMs = -1;
        }
        numEvents = ::epoll_wait(epollfd_, events_.data(), maxEvents, timeoutMs);
    }
    int savedErrno = errno;
#ifdef BH_TRANTOR_IO_URING
    mayHaveMore_ = numEvents == maxEvents;
#endif
#ifdef BH_TRANTOR_ADAPTIVE_READY
    batch_.observe(numEvents, [] { return ReadyBatchController::Clock::now(); });
#endif
    TRANTOR_IO_ADD(polls, 1);
    if (numEvents > 0)
    {
        TRANTOR_IO_ADD(ready, numEvents);
        TRANTOR_IO_MAX(maxReady, numEvents);
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
        // Numeric addresses only. Never inspect a returned pointer after a callback.
        for (int i = 1; i < numEvents; ++i)
        {
            const auto a = reinterpret_cast<std::uintptr_t>(events_[i - 1].data.ptr);
            const auto b = reinterpret_cast<std::uintptr_t>(events_[i].data.ptr);
            TRANTOR_IO_ADD(readyPairs, 1);
            TRANTOR_IO_ADD(readyNear1K, (a > b ? a - b : b - a) <= 1024);
            TRANTOR_IO_ADD(readySamePage, (a >> 12) == (b >> 12));
        }
#endif
    }
    // Timestamp now(Timestamp::now());
    if (numEvents > 0)
    {
        // LOG_TRACE << numEvents << " events happened";
#if defined(__linux__) && defined(BH_TRANTOR_DIRECT_EPOLL) && !defined(__sparc__) && !defined(__sparc)
        readyCount_ = numEvents;
        growOnNextPoll_ = static_cast<size_t>(numEvents) == events_.size() &&
                          events_.size() < readyBatchLimit_;
#else
        fillActiveChannels(numEvents, activeChannels);
        if (static_cast<size_t>(numEvents) == events_.size() &&
            events_.size() < readyBatchLimit_)
        {
            events_.resize(std::min(events_.size() * 2, readyBatchLimit_));
        }
#endif
    }
    else if (numEvents == 0)
    {
        // std::cout << "nothing happened" << std::endl;
    }
    else
    {
        // error happens, log uncommon ones
        if (savedErrno != EINTR)
        {
            errno = savedErrno;
            LOG_SYSERR << "EPollEpollPoller::poll()";
        }
    }
    return;
}
void EpollPoller::fillActiveChannels(int numEvents,
                                     PooledChannelList *activeChannels) const
{
    assert(static_cast<size_t>(numEvents) <= events_.size());
    for (int i = 0; i < numEvents; ++i)
    {
#ifdef _WIN32
        if (events_[i].events == EPOLLEVENT)
        {
            eventCallback_(events_[i].data.u64);
            continue;
        }
#endif
        Channel *channel = static_cast<Channel *>(events_[i].data.ptr);
#ifndef NDEBUG
        int fd = channel->fd();
        ChannelMap::const_iterator it = channels_.find(fd);
        assert(it != channels_.end());
        assert(it->second == channel);
#endif
        int revents = events_[i].events;
#if defined(__linux__) && (defined(__sparc__) || defined(__sparc))
        if (revents & EPOLLRDHUP)
        {
            revents &= ~EPOLLRDHUP;
            revents |= POLLRDHUP;
        }
#endif
        activeChannels->push_back(ReadyEvent{channel, revents});
    }
    // LOG_TRACE<<"active Channels num:"<<activeChannels->size();
}
void EpollPoller::updateChannel(Channel *channel)
{
    assertInLoopThread();
    assert(channel->fd() >= 0);

    const int index = channel->index();
    // LOG_TRACE << "fd = " << channel->fd()
    //  << " events = " << channel->events() << " index = " << index;
    if (index == kNew || index == kDeleted)
    {
// a new one, add with EPOLL_CTL_ADD
#ifndef NDEBUG
        int fd = channel->fd();
        if (index == kNew)
        {
            assert(channels_.find(fd) == channels_.end());
            channels_[fd] = channel;
        }
        else
        {  // index == kDeleted
            assert(channels_.find(fd) != channels_.end());
            assert(channels_[fd] == channel);
        }
#endif
#ifdef BH_TRANTOR_ADAPTIVE_READY
        if (index == kNew && channel->tcpConnection_)
            batch_.opened();
#endif
        channel->setIndex(kAdded);
        update(EPOLL_CTL_ADD, channel);
    }
    else
    {
// update existing one with EPOLL_CTL_MOD/DEL
#ifndef NDEBUG
        int fd = channel->fd();
        (void)fd;
        assert(channels_.find(fd) != channels_.end());
        assert(channels_[fd] == channel);
#endif
        assert(index == kAdded);
        if (channel->isNoneEvent())
        {
            update(EPOLL_CTL_DEL, channel);
            channel->setIndex(kDeleted);
        }
        else
        {
            // interest 未变化时无需再次 epoll_ctl(MOD)。
            if (channel->registeredEvents() == channel->events())
                return;
            update(EPOLL_CTL_MOD, channel);
        }
    }
}
void EpollPoller::removeChannel(Channel *channel)
{
    EpollPoller::assertInLoopThread();
#ifndef NDEBUG
    int fd = channel->fd();
    assert(channels_.find(fd) != channels_.end());
    assert(channels_[fd] == channel);
    size_t n = channels_.erase(fd);
    (void)n;
    assert(n == 1);
#endif
    assert(channel->isNoneEvent());
    int index = channel->index();
    assert(index == kAdded || index == kDeleted);
    if (index == kAdded && !channel->isFdClosed())
    {
        update(EPOLL_CTL_DEL, channel);
    }
#ifdef BH_TRANTOR_ADAPTIVE_READY
    if (channel->tcpConnection_)
        batch_.closed();
#endif
    channel->setIndex(kNew);
    channel->setRegisteredEvents(-1);
}
void EpollPoller::update(int operation, Channel *channel)
{
    struct epoll_event event;
    memset(&event, 0, sizeof(event));
    event.events = channel->events();
#if defined(__linux__) && (defined(__sparc__) || defined(__sparc))
    if (event.events & TRANTOR_RDHUP)
    {
        event.events &= ~TRANTOR_RDHUP;
        event.events |= EPOLLRDHUP;
    }
#endif
    if (operation == EPOLL_CTL_MOD &&
        channel->registeredEvents() == channel->events())
        return;
    event.data.ptr = channel;
    int fd = channel->fd();
    if (operation == EPOLL_CTL_ADD) TRANTOR_IO_ADD(epollAdd, 1);
    else if (operation == EPOLL_CTL_MOD) TRANTOR_IO_ADD(epollMod, 1);
    else if (operation == EPOLL_CTL_DEL) TRANTOR_IO_ADD(epollDel, 1);
    if (::epoll_ctl(epollfd_, operation, fd, &event) == 0)
    {
        channel->setRegisteredEvents(operation == EPOLL_CTL_DEL ? -1
                                                               : channel->events());
    }
    else
    {
        TRANTOR_IO_ADD(epollErrors, 1);
        if (operation == EPOLL_CTL_DEL)
        {
            // LOG_SYSERR << "epoll_ctl op =" << operationToString(operation) <<
            // " fd =" << fd;
        }
        else
        {
            //  LOG_SYSFATAL << "epoll_ctl op =" << operationToString(operation)
            //  << " fd =" << fd;
        }
    }
}
#else
EpollPoller::EpollPoller(EventLoop *loop) : Poller(loop)
{
    assert(false);
}
EpollPoller::~EpollPoller()
{
}
void EpollPoller::poll(int, PooledChannelList *)
{
}
void EpollPoller::pollNs(int64_t, PooledChannelList *)
{
}
void EpollPoller::updateChannel(Channel *)
{
}
void EpollPoller::removeChannel(Channel *)
{
}

#endif
}  // namespace trantor
