/**
 *
 *  EpollPoller.h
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

#include "../Poller.h"
#include <trantor/utils/NonCopyable.h>
#include <trantor/net/EventLoop.h>

#if defined __linux__ || defined _WIN32
#include <memory>
#include <map>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#ifdef __linux__
#include <sys/epoll.h>
#else
#include "Wepoll.h"
#endif
using EventList = PooledVector<struct epoll_event>;
#endif
namespace trantor
{
class Channel;

class EpollPoller : public Poller
{
  public:
    explicit EpollPoller(EventLoop *loop);
    virtual ~EpollPoller();
    virtual void poll(int timeoutMs, PooledChannelList *activeChannels) override;
    void setReadyBatchLimit(size_t limit) override { readyBatchLimit_ = limit; }
    virtual void updateChannel(Channel *channel) override;
    virtual void removeChannel(Channel *channel) override;
#ifdef _WIN32
    virtual bool postEvent(uint64_t event) override;
    virtual void setEventCallback(const EventCallback &cb) override
    {
        eventCallback_ = cb;
    }
#endif

  private:
    size_t readyBatchLimit_ = 256;
#if defined __linux__ || defined _WIN32
    static const int kInitEventListSize = 256;
#ifdef _WIN32
    void *epollfd_;
    EventCallback eventCallback_{[](uint64_t event) {}};
#else
    int epollfd_;
#endif
    EventList events_;
    void update(int operation, Channel *channel);
#ifndef NDEBUG
    using ChannelMap = PooledHashMap<int, Channel *>;
    ChannelMap channels_{BlockMemPool::global()};
#endif
    void fillActiveChannels(int numEvents, PooledChannelList *activeChannels) const;
#endif
};
}  // namespace trantor
