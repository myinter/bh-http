/**
 *
 *  KQueue.h
 *  An Tao
 *
 *  Copyright 2018, An Tao.  All rights reserved.
 *  https://github.com/an-tao/trantor
 *  Use of this source code is governed by a BSD-style license
 *  that can be found in the License file.
 *
 *  Trantor
 *
 */

#pragma once
#include "../Poller.h"
#include <trantor/utils/NonCopyable.h>
#include <trantor/net/EventLoop.h>

#if (defined(__unix__) && !defined(__linux__)) || \
    (defined(__APPLE__) && defined(__MACH__))
#define USE_KQUEUE
#include <sys/types.h>
#include <sys/event.h>
#include <memory>
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <vector>
using EventList = PooledVector<struct kevent>;
#endif
namespace trantor
{
class Channel;

class KQueue : public Poller
{
  public:
    explicit KQueue(EventLoop *loop);
    virtual ~KQueue();
    virtual void poll(int timeoutMs, PooledChannelList *activeChannels) override;
    virtual void pollNs(int64_t timeoutNs, PooledChannelList *activeChannels) override;
    void setReadyBatchLimit(size_t limit) override { readyBatchLimit_ = limit; }
    virtual void updateChannel(Channel *channel) override;
    virtual void removeChannel(Channel *channel) override;
    virtual void resetAfterFork() override;

#ifdef __APPLE__
    void setWakeupFlag(std::atomic<bool> &flag) override;
    bool postWakeup() noexcept override;
#endif

  private:
#ifdef __APPLE__
    std::atomic<bool> *wakeupFlag_ = nullptr;
    bool userEventReady_ = false;
    void registerWakeup() noexcept;
#endif
    size_t readyBatchLimit_ = 256;
#ifdef USE_KQUEUE
    static const int kInitEventListSize = 16;
    int kqfd_;
    EventList events_;
    std::uint64_t batch_ = 0;
    using ChannelMap = PooledHashMap<int, std::pair<int, Channel *>>;
    ChannelMap channels_{BlockMemPool::global()};

    void fillActiveChannels(int numEvents, PooledChannelList *activeChannels);
    void update(Channel *channel);
#endif
};

}  // namespace trantor
