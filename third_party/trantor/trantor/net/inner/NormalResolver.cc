#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include "NormalResolver.h"
#include <trantor/utils/Logger.h>
#ifdef _WIN32
#include <ws2tcpip.h>
#else
#include <sys/socket.h>
#include <netdb.h>
#include <netinet/in.h>
#endif

using namespace trantor;

std::shared_ptr<Resolver> Resolver::newResolver(trantor::EventLoop *,
                                                size_t timeout)
{
    return make_segmented_shared<NormalResolver>(timeout);
}

bool Resolver::isCAresUsed()
{
    return false;
}

void NormalResolver::resolve(std::string_view hostname,
                                   PooledResultsCallback callback)
{
    std::shared_ptr<const PooledResults> cached;
    {
        SmartLock::Guard lock(globalMutex());
        auto it = globalCache().find(hostname);
        if (it != globalCache().end() &&
            (timeout_ == 0 || it->second.second.after(static_cast<double>(timeout_)) > Date::date()))
            cached = it->second.first;
    }
    if (cached)
    {
        callback(*cached);
        return;
    }

    concurrentTaskQueue().runPooledTask(
        [self = shared_from_this(), host = PooledString(hostname),
         callback = std::move(callback)]() mutable {
            std::shared_ptr<const PooledResults> cached;
            {
                SmartLock::Guard lock(globalMutex());
                auto it = globalCache().find(host.view());
                if (it != globalCache().end() &&
                    (self->timeout_ == 0 ||
                     it->second.second.after(static_cast<double>(self->timeout_)) > Date::date()))
                    cached = it->second.first;
            }
            if (cached)
            {
                callback(*cached);
                return;
            }

            struct addrinfo hints{}, *result = nullptr;
            hints.ai_family = PF_UNSPEC;
            hints.ai_socktype = SOCK_STREAM;
            hints.ai_flags = AI_PASSIVE;
            const auto error = getaddrinfo(host.c_str(), nullptr, &hints, &result);
            std::unique_ptr<addrinfo, decltype(&freeaddrinfo)> owner(result, &freeaddrinfo);
            auto addresses = make_segmented_shared<PooledResults>(BlockMemPool::global());
            if (error != 0 || !result)
            {
                LOG_SYSERR << "InetAddress::resolve";
                callback(*addresses);
                return;
            }
            for (auto* item = result; item; item = item->ai_next)
            {
                if (item->ai_family == AF_INET)
                    addresses->emplace_back(*reinterpret_cast<const sockaddr_in*>(item->ai_addr));
                else if (item->ai_family == AF_INET6)
                    addresses->emplace_back(*reinterpret_cast<const sockaddr_in6*>(item->ai_addr));
            }
            owner.reset();
            {
                SmartLock::Guard lock(globalMutex());
                auto& cache = globalCache();
                auto it = cache.find(host.view());
                if (it == cache.end()) it = cache.try_emplace(PooledString(host.view())).first;
                it->second.first = addresses;
                it->second.second = Date::date();
            }
            callback(*addresses);
        });
}
