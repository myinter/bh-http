// Copyright 2016, Tao An.  All rights reserved.
//
// Use of this source code is governed by a BSD-style license
// that can be found in the License file.

// Author: Tao An

#pragma once
#include <trantor/utils/SmartSync.h>
#include <trantor/net/Resolver.h>
#include <trantor/utils/NonCopyable.h>
#include <trantor/net/EventLoopThread.h>
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <memory>
#include <string_view>

extern "C"
{
    struct ares_addrinfo;
    struct ares_channeldata;
    struct ares_addrinfo_hints;
    using ares_channel = struct ares_channeldata*;
}
namespace trantor
{
class AresResolver : public Resolver,
                     public NonCopyable,
                     public std::enable_shared_from_this<AresResolver>
{
  public:
    AresResolver(trantor::EventLoop* loop, size_t timeout);
    ~AresResolver();

    void resolve(std::string_view hostname, PooledResultsCallback cb) override
    {
        std::shared_ptr<PooledResults> results;
        {
            SmartLock::Guard lock(globalMutex());
            auto it = globalCache().find(hostname);
            if (it != globalCache().end() &&
                (timeout_ == 0 || it->second.second.after(timeout_) > Date::date()))
                results = it->second.first;
        }
        if (results)
        {
            cb(*results);
            return;
        }
        if (loop_->isInLoopThread())
        {
            startQuery(make_segmented_raw<QueryData>(this, std::move(cb), hostname));
        }
        else
        {
            loop_->queueInLoop([self = shared_from_this(), hostname = PooledString(hostname),
                                cb = std::move(cb)]() mutable {
                self->startQuery(make_segmented_raw<QueryData>(
                    self.get(), std::move(cb), hostname.view()));
            });
        }
    }

  private:
    struct QueryData
    {
        AresResolver* owner_;
        PooledResultsCallback callback_;
        PooledString hostname_;
        QueryData(AresResolver* owner, PooledResultsCallback callback,
                  std::string_view hostname)
            : owner_(owner), callback_(std::move(callback)), hostname_(hostname)
        {
        }
    };
    void startQuery(QueryData* query);
    void init();
    trantor::EventLoop* loop_;
    std::shared_ptr<bool> loopValid_;
    ares_channel ctx_{nullptr};
    bool timerActive_{false};
    using ChannelList = PooledHashMap<int, std::shared_ptr<trantor::Channel>>;
    ChannelList channels_{BlockMemPool::global()};
    using DnsCache = PooledHashMap<
        PooledString,
        std::pair<std::shared_ptr<PooledResults>,
                  trantor::Date>,
        PooledStringHash,
        PooledStringEqual>;
    static DnsCache& globalCache()
    {
        static DnsCache dnsCache{BlockMemPool::global()};
        return dnsCache;
    }
    static SmartLock& globalMutex()
    {
        static SmartLock mutex_;
        return mutex_;
    }
    static EventLoop* getLoop()
    {
        static EventLoopThread loopThread;
        loopThread.run();
        return loopThread.getLoop();
    }
    const size_t timeout_{60};

    void onRead(int sockfd);
    void onTimer();
    void onQueryResult(int status,
                       struct ares_addrinfo* result,
                       QueryData& query);
    void onSockCreate(int sockfd, int type);
    void onSockStateChange(int sockfd, bool read, bool write);

    static void ares_hostcallback_(void* data,
                                   int status,
                                   int timeouts,
                                   struct ares_addrinfo* hostent);
#ifdef _WIN32
    static int ares_sock_createcallback_(SOCKET sockfd, int type, void* data);
#else
    static int ares_sock_createcallback_(int sockfd, int type, void* data);
#endif
    static void ares_sock_statecallback_(void* data,
#ifdef _WIN32
                                         SOCKET sockfd,
#else
                                         int sockfd,
#endif
                                         int read,
                                         int write);
    struct LibraryInitializer
    {
        LibraryInitializer();
        ~LibraryInitializer();
        ares_addrinfo_hints* hints_;
    };
    static LibraryInitializer libraryInitializer_;
};
}  // namespace trantor
