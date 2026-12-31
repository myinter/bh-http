/**
 *
 *  PollPoller.h
 *  Martin Chang
 *
 *  Copyright 2021, An Tao.  All rights reserved.
 *  https://github.com/an-tao/trantor
 *  Use of this source code is governed by a BSD-style license
 *  that can be found in the License file.
 *
 *  Trantor
 *
 */
#pragma once
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>


#include "../Poller.h"
#include <vector>

#if defined __unix__ || defined __HAIKU__
#include <poll.h>
#endif

namespace trantor
{
class PollPoller : public Poller
{
  public:
    PollPoller(EventLoop* loop);
    ~PollPoller() override;

    void poll(int timeoutMs, PooledChannelList* activeChannels) override;
    void updateChannel(Channel* channel) override;
    void removeChannel(Channel* channel) override;

  private:
    void fillActiveChannels(int numEvents, PooledChannelList* activeChannels) const;

#if defined __unix__ || defined __HAIKU__
    PooledVector<struct pollfd> pollfds_{BlockMemPool::global()};
    PooledHashMap<int, Channel*> channels_{BlockMemPool::global()};
#endif
};

}  // namespace trantor
