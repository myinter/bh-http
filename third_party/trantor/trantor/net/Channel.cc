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
const int Channel::kWriteEvent = POLLOUT;

Channel::Channel(EventLoop *loop, int fd)
    : loop_(loop), fd_(fd), events_(0), revents_(0), index_(-1), tied_(false)
{
}

Channel::~Channel()
{
    reset_segmented_raw(genericCallbacks_);
}

void Channel::remove()
{
    assert(events_ == kNoneEvent);
    addedToLoop_ = false;
    loop_->removeChannel(this);
}

void Channel::update()
{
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
    if (tied_)
    {
        std::shared_ptr<void> guard = tie_.lock();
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
#ifdef BH_TRANTOR_PURE_READ_DISPATCH
    // Exact match only: error, hangup, half close and writable events must
    // still run through the ordered generic dispatch below.
    if (revents == POLLIN && rawOwner_ && rawRead_) [[likely]]
    {
        rawRead_(rawOwner_);
        return;
    }
#endif
    if (rawOwner_)
    {
        if ((revents & POLLHUP) && !(revents & POLLIN))
        {
            if (rawClose_)
                rawClose_(rawOwner_);
        }
        if (revents & (POLLNVAL | POLLERR))
        {
            if (rawError_)
                rawError_(rawOwner_);
        }
#ifdef __linux__
        if (revents & (POLLIN | POLLPRI | POLLRDHUP))
#else
        if (revents & (POLLIN | POLLPRI))
#endif
        {
            if (rawRead_)
                rawRead_(rawOwner_);
        }
#ifdef _WIN32
        if ((revents & POLLOUT) && !(revents & POLLHUP))
#else
        if (revents & POLLOUT)
#endif
        {
            if (rawWrite_)
                rawWrite_(rawOwner_);
        }
        return;
    }
    if (!genericCallbacks_)
        return;
    auto &generic = *genericCallbacks_;
    if (generic.event)
    {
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
