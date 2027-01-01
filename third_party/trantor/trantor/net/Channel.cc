#ifdef BH_TRANTOR_IO_URING
#include <trantor/net/inner/uring/IoUringContext.h>
#endif
/**
 *
 *  Channel.cc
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

#include "Channel.h"
#include "inner/TcpConnectionImpl.h"
#include <trantor/net/EventLoop.h>
#ifdef _WIN32
#include "Wepoll.h"
#define POLLIN EPOLLIN
#define POLLPRI EPOLLPRI
#define POLLOUT EPOLLOUT
#define POLLHUP EPOLLHUP
#define POLLNVAL 0
#define POLLERR EPOLLERR
#else
#include <poll.h>
#endif
#include <iostream>
namespace trantor
{
const int Channel::kNoneEvent = 0;

const int Channel::kReadEvent = POLLIN | POLLPRI;
#ifdef __linux__
const int Channel::kTcpReadEvent = POLLIN | POLLPRI | POLLRDHUP;
#else
const int Channel::kTcpReadEvent = POLLIN | POLLPRI;
#endif
const int Channel::kWriteEvent = POLLOUT;

Channel::Channel(EventLoop *loop, int fd)
    : loop_(loop), fd_(fd), events_(0), revents_(0), index_(-1)
{
}

Channel::~Channel()
{
    reset_segmented_raw(extra_);
}

void Channel::setRawCallbacks(void *owner,
                              RawCallback read,
                              RawCallback write,
                              RawCallback close,
                              RawCallback error)
{
    rawOwner_ = owner;
    rawMode_ = RawMode::Custom;
    auto &extra = ensureExtra();
    extra.generic.reset();
    if (!extra.raw)
        extra.raw.reset(make_segmented_raw<RawCallbacks>());
    extra.raw->read = read;
    extra.raw->write = write;
    extra.raw->close = close;
    extra.raw->error = error;
}

void Channel::setRawReadCallback(RawCallback read) noexcept
{
    if (extra_ && extra_->raw)
        extra_->raw->read = read;
}

void Channel::remove()
{
    assert(events_ == kNoneEvent);
    addedToLoop_ = false;
    loop_->removeChannel(this);
}

void Channel::update()
{
#ifdef BH_TRANTOR_IO_URING
    if (tcpConnection_ && rawOwner_)
        if (auto *slot = static_cast<TcpConnectionImpl *>(rawOwner_)->uring_)
            return slot->update(isReading(), isWriting());
#endif
    loop_->updateChannel(this);
}

void Channel::handleEvent()
{
    handleEvent(revents_);
}
void Channel::handleEvent(int revents)
{
    // LOG_TRACE<<"revents="<<revents;
    if (events_ == kNoneEvent)
        return;
    if (extra_ && extra_->tied)
    {
        std::shared_ptr<void> guard = extra_->tie.lock();
        if (guard)
        {
            handleEventSafely(revents);
        }
    }
    else
    {
        handleEventSafely(revents);
    }
}
void Channel::handleEventSafely()
{
    handleEventSafely(revents_);
}
void Channel::handleEventSafely(int revents)
{
    if (rawMode_ == RawMode::PlainTcp || rawMode_ == RawMode::TlsTcp)
    {
        auto *conn = static_cast<TcpConnectionImpl *>(rawOwner_);
#ifdef BH_TRANTOR_PURE_READ_DISPATCH
        if (revents == POLLIN) [[likely]]
        {
            if (rawMode_ == RawMode::PlainTcp)
                TcpConnectionImpl::onChannelReadPlain(conn);
            else
                TcpConnectionImpl::onChannelReadTls(conn);
            return;
        }
#endif
        if ((revents & POLLHUP) && !(revents & POLLIN))
            TcpConnectionImpl::onChannelClose(conn);
        if (revents & (POLLNVAL | POLLERR))
            TcpConnectionImpl::onChannelError(conn);
#ifdef __linux__
        if (revents & (POLLIN | POLLPRI | POLLRDHUP))
#else
        if (revents & (POLLIN | POLLPRI))
#endif
        {
            if (rawMode_ == RawMode::PlainTcp)
                TcpConnectionImpl::onChannelReadPlain(conn);
            else
                TcpConnectionImpl::onChannelReadTls(conn);
        }
#ifdef _WIN32
        if ((revents & POLLOUT) && !(revents & POLLHUP))
#else
        if (revents & POLLOUT)
#endif
            TcpConnectionImpl::onChannelWrite(conn);
        return;
    }
    if (rawMode_ == RawMode::Custom && extra_ && extra_->raw)
    {
        const auto &raw = *extra_->raw;
#ifdef BH_TRANTOR_PURE_READ_DISPATCH
        if (revents == POLLIN && rawOwner_ && raw.read) [[likely]]
        {
            raw.read(rawOwner_);
            return;
        }
#endif
        if ((revents & POLLHUP) && !(revents & POLLIN))
        {
            if (raw.close)
                raw.close(rawOwner_);
        }
        if (revents & (POLLNVAL | POLLERR))
        {
            if (raw.error)
                raw.error(rawOwner_);
        }
#ifdef __linux__
        if (revents & (POLLIN | POLLPRI | POLLRDHUP))
#else
        if (revents & (POLLIN | POLLPRI))
#endif
        {
            if (raw.read)
                raw.read(rawOwner_);
        }
#ifdef _WIN32
        if ((revents & POLLOUT) && !(revents & POLLHUP))
#else
        if (revents & POLLOUT)
#endif
        {
            if (raw.write)
                raw.write(rawOwner_);
        }
        return;
    }
    if (!extra_ || !extra_->generic)
        return;
    auto &generic = *extra_->generic;
    if (generic.event)
    {
        // Direct epoll dispatch passes the mask as an argument. Generic
        // callbacks consume it through revents(), unlike raw TCP callbacks.
        revents_ = revents;
        generic.event();
        return;
    }
    if ((revents & POLLHUP) && !(revents & POLLIN))
    {
        if (generic.close)
            generic.close();
    }
    if (revents & (POLLNVAL | POLLERR))
    {
        if (generic.error)
            generic.error();
    }
#ifdef __linux__
    if (revents & (POLLIN | POLLPRI | POLLRDHUP))
#else
    if (revents & (POLLIN | POLLPRI))
#endif
    {
        if (generic.read)
            generic.read();
    }
#ifdef _WIN32
    if ((revents & POLLOUT) && !(revents & POLLHUP))
#else
    if (revents & POLLOUT)
#endif
    {
        if (generic.write)
            generic.write();
    }
}

}  // namespace trantor
