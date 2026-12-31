// Copyright 2016, Tao An.  All rights reserved.
//
// Use of this source code is governed by a BSD-style license
// that can be found in the License file.

// Author: Tao An

#pragma once
#include <BHCppHPToolKit/HPContainer/PooledHashMap.hpp>
#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <trantor/utils/SmartSync.h>
#include <trantor/net/Resolver.h>
#include <trantor/utils/NonCopyable.h>
#include <trantor/utils/ConcurrentTaskQueue.h>
#include <memory>
#include <thread>

namespace trantor
{
class NormalResolver : public Resolver,
                       public NonCopyable,
                       public std::enable_shared_from_this<NormalResolver>
{
  public:
    void resolve(std::string_view hostname, PooledResultsCallback callback) override;
    explicit NormalResolver(size_t timeout) : timeout_(timeout)
    {
    }
    virtual ~NormalResolver()
    {
    }

  private:
    using DnsCache = PooledHashMap<PooledString,
        std::pair<std::shared_ptr<const PooledResults>, Date>,
        PooledStringHash, PooledStringEqual>;
    static DnsCache& globalCache()
    {
        static DnsCache cache{BlockMemPool::global()};
        return cache;
    }
    static SmartLock& globalMutex()
    {
        static SmartLock mutex_;
        return mutex_;
    }
    static trantor::ConcurrentTaskQueue& concurrentTaskQueue()
    {
        static trantor::ConcurrentTaskQueue queue(
            std::thread::hardware_concurrency() < 8
                ? 8
                : std::thread::hardware_concurrency(),
            "Dns Queue");
        return queue;
    }
    const size_t timeout_;
};
}  // namespace trantor
