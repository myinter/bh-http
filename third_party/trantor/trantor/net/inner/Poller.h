/**
 *
 *  Poller.h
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
#include "NonCopyable.h"
#include "EventLoop.h"

#include <memory>
#include <map>

namespace trantor
{
class Channel;
#ifdef _WIN32
using EventCallback = std::function<void(uint64_t)>;
#endif
class Poller : NonCopyable
{
  public:
    explicit Poller(EventLoop *loop) : ownerLoop_(loop){};
    virtual ~Poller()
    {
    }
    void assertInLoopThread()
    {
        ownerLoop_->assertInLoopThread();
    }
    virtual void poll(int timeoutMs, PooledChannelList *activeChannels) = 0;
    virtual void setReadyBatchLimit(size_t) {}
    virtual void updateChannel(Channel *channel) = 0;
    virtual void removeChannel(Channel *channel) = 0;
#ifdef _WIN32
    virtual bool postEvent(uint64_t event) = 0;
    virtual void setEventCallback(const EventCallback &cb) = 0;
#endif
#ifdef __APPLE__
    // The pipe stays registered as a fallback if a native wakeup fails.
    virtual void setWakeupFlag(std::atomic<bool> &) {}
    virtual bool postWakeup() noexcept { return false; }
#endif
    virtual void resetAfterFork()
    {
    }
    static std::shared_ptr<Poller> newPoller(EventLoop *loop);

  private:
    EventLoop *ownerLoop_;
};
}  // namespace trantor
