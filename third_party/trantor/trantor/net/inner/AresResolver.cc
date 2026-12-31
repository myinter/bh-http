// Copyright 2016, Tao An.  All rights reserved.
//
// Use of this source code is governed by a BSD-style license
// that can be found in the License file.

// Author: Tao An

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/utils/SmartSync.h>
#include "AresResolver.h"
#include <trantor/net/Channel.h>
#include <ares.h>
#ifdef _WIN32
#include <winsock2.h>
#else
#include <netdb.h>
#include <arpa/inet.h>  // inet_ntop
#include <netinet/in.h>
#endif
#include <stdlib.h>
#include <stdio.h>
#include <assert.h>

using namespace trantor;

namespace
{
double getSeconds(struct timeval* tv)
{
    if (tv)
        return double(tv->tv_sec) + double(tv->tv_usec) / 1000000.0;
    else
        return -1.0;
}

const char* getSocketType(int type)
{
    if (type == SOCK_DGRAM)
        return "UDP";
    else if (type == SOCK_STREAM)
        return "TCP";
    else
        return "Unknown";
}

}  // namespace

bool Resolver::isCAresUsed()
{
    return true;
}

AresResolver::LibraryInitializer::LibraryInitializer()
{
    ares_library_init(ARES_LIB_INIT_ALL);

    static ares_addrinfo_hints hints{};
    hints_ = &hints;
    hints_->ai_flags = 0;
    hints_->ai_family = AF_INET;
    hints_->ai_socktype = 0;
    hints_->ai_protocol = 0;
}
AresResolver::LibraryInitializer::~LibraryInitializer()
{
    ares_library_cleanup();
}

AresResolver::LibraryInitializer AresResolver::libraryInitializer_;

std::shared_ptr<Resolver> Resolver::newResolver(trantor::EventLoop* loop,
                                                size_t timeout)
{
    return make_segmented_shared<AresResolver>(loop, timeout);
}

AresResolver::AresResolver(EventLoop* loop, size_t timeout)
    : loop_(loop), timeout_(timeout)
{
    if (!loop)
    {
        loop_ = getLoop();
    }
    loopValid_ = make_segmented_shared<bool>(true);
    loop_->runOnQuit([loopValid = loopValid_]() { *loopValid = false; });
}
void AresResolver::init()
{
    if (!ctx_)
    {
        struct ares_options options;
        int optmask = ARES_OPT_FLAGS;
        options.flags = ARES_FLAG_NOCHECKRESP;
        options.flags |= ARES_FLAG_STAYOPEN;
        options.flags |= ARES_FLAG_IGNTC;  // UDP only
        optmask |= ARES_OPT_SOCK_STATE_CB;
        options.sock_state_cb = &AresResolver::ares_sock_statecallback_;
        options.sock_state_cb_data = this;
        optmask |= ARES_OPT_TIMEOUT;
        options.timeout = 2;
        // optmask |= ARES_OPT_LOOKUPS;
        // options.lookups = lookups;

        int status = ares_init_options(&ctx_, &options, optmask);
        if (status != ARES_SUCCESS)
        {
            assert(0);
        }
        ares_set_socket_callback(ctx_,
                                 &AresResolver::ares_sock_createcallback_,
                                 this);
    }
}
AresResolver::~AresResolver()
{
    if (ctx_)
        ares_destroy(ctx_);
}

void AresResolver::startQuery(QueryData* query)
{
    SegmentedUniquePtr<QueryData> owner(query);
    loop_->assertInLoopThread();
#ifdef _WIN32
    if (query->hostname_.view() == "localhost")
    {
        PooledResults localhost{BlockMemPool::global()};
        localhost.emplace_back("127.0.0.1", 0);
        query->callback_(localhost);
        return;
    }
#endif
    init();
    owner.release();  // c-ares may invoke the callback synchronously.
    ares_getaddrinfo(ctx_,
                     query->hostname_.c_str(),
                     NULL,
                     libraryInitializer_.hints_,
                     &AresResolver::ares_hostcallback_,
                     query);
    struct timeval tv;
    struct timeval* tvp = ares_timeout(ctx_, NULL, &tv);
    double timeout = getSeconds(tvp);
    if (!timerActive_ && timeout >= 0.0)
    {
        loop_->runAfter(timeout, [self = shared_from_this()]() {
            self->onTimer();
        });
        timerActive_ = true;
    }
    return;
}

void AresResolver::onRead(int sockfd)
{
    ares_process_fd(ctx_, sockfd, ARES_SOCKET_BAD);
}

void AresResolver::onTimer()
{
    assert(timerActive_ == true);
    ares_process_fd(ctx_, ARES_SOCKET_BAD, ARES_SOCKET_BAD);
    struct timeval tv;
    struct timeval* tvp = ares_timeout(ctx_, NULL, &tv);
    double timeout = getSeconds(tvp);

    if (timeout < 0)
    {
        timerActive_ = false;
    }
    else
    {
        loop_->runAfter(timeout, [self = shared_from_this()]() {
            self->onTimer();
        });
    }
}

void AresResolver::onQueryResult(int status,
                                 struct ares_addrinfo* result,
                                 QueryData& query)
{
    LOG_TRACE << "onQueryResult " << status;
    auto inets_ptr = make_segmented_shared<PooledResults>(BlockMemPool::global());
    auto& addresses = *inets_ptr;
    if (result)
    {
        size_t count = 0;
        for (auto* node = result->nodes; node; node = node->ai_next)
            if (node->ai_family == AF_INET || node->ai_family == AF_INET6)
                ++count;
        addresses.reserve(count);
        auto pptr = (struct ares_addrinfo_node*)result->nodes;
        for (; pptr != NULL; pptr = pptr->ai_next)
        {
            trantor::InetAddress inet;
            if (pptr->ai_family == AF_INET)
            {
                struct sockaddr_in* addr4 = (struct sockaddr_in*)pptr->ai_addr;
                addresses.emplace_back(trantor::InetAddress{*addr4});
            }
            else if (pptr->ai_family == AF_INET6)
            {
                struct sockaddr_in6* addr6 =
                    (struct sockaddr_in6*)pptr->ai_addr;
                addresses.emplace_back(trantor::InetAddress{*addr6});
            }
            else
            {
                // TODO: Handle unknown family?
            }
        }
        ares_freeaddrinfo(result);
    }
    if (addresses.empty())
    {
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof addr);
        addr.sin_family = AF_INET;
        addr.sin_port = 0;
        InetAddress inet(addr);
        addresses.emplace_back(std::move(inet));
    }
    {
        SmartLock::Guard lock(globalMutex());
        auto& cache = globalCache();
        auto it = cache.find(query.hostname_.view());
        if (it == cache.end())
            it = cache.try_emplace(PooledString(query.hostname_.view())).first;
        auto& addrItem = it->second;
        addrItem.first = inets_ptr;
        addrItem.second = trantor::Date::date();
    }
    query.callback_(*inets_ptr);
}

void AresResolver::onSockCreate(int sockfd, int type)
{
    (void)type;
    loop_->assertInLoopThread();
    assert(channels_.find(sockfd) == channels_.end());
    auto channel = make_segmented_shared<Channel>(loop_, sockfd);
    channel->setReadCallback([this, sockfd]() { onRead(sockfd); });
    channel->enableReading();
    channels_.try_emplace(sockfd, std::move(channel));
}

void AresResolver::onSockStateChange(int sockfd, bool read, bool write)
{
    (void)write;
    if (read)
    {
        // update
        // if (write) { } else { }
    }
    else if (*loopValid_)
    {
        loop_->assertInLoopThread();
        ChannelList::iterator it = channels_.find(sockfd);
        assert(it != channels_.end());
        if (it == channels_.end())
            return;
        // remove
        it->second->disableAll();
        it->second->remove();
        auto channel = std::move(it->second);
        channels_.erase(it);
        // The current event batch may still refer to this channel.
        loop_->queueInLoop([channel = std::move(channel)]() {});
    }
}

void AresResolver::ares_hostcallback_(void* data,
                                      int status,
                                      int timeouts,
                                      struct ares_addrinfo* hostent)
{
    (void)timeouts;
    SegmentedUniquePtr<QueryData> query(static_cast<QueryData*>(data));
    query->owner_->onQueryResult(status, hostent, *query);
}

#ifdef _WIN32
int AresResolver::ares_sock_createcallback_(SOCKET sockfd, int type, void* data)
#else
int AresResolver::ares_sock_createcallback_(int sockfd, int type, void* data)
#endif
{
    LOG_TRACE << "sockfd=" << sockfd << " type=" << getSocketType(type);
    static_cast<AresResolver*>(data)->onSockCreate(sockfd, type);
    return 0;
}

void AresResolver::ares_sock_statecallback_(void* data,
#ifdef _WIN32
                                            SOCKET sockfd,
#else
                                            int sockfd,
#endif
                                            int read,
                                            int write)
{
    LOG_TRACE << "sockfd=" << sockfd << " read=" << read << " write=" << write;
    static_cast<AresResolver*>(data)->onSockStateChange(sockfd, read, write);
}
