#include "KQueue.h"
#include "Channel.h"
#ifdef USE_KQUEUE
#include <trantor/utils/Logger.h>
#include <sys/types.h>
#include <sys/event.h>
#include <sys/time.h>
#include <unistd.h>
#include <poll.h>
#endif
namespace trantor
{
#ifdef USE_KQUEUE
namespace
{
const int kNew = -1;
const int kAdded = 1;
const int kDeleted = 2;
}  // namespace

KQueue::KQueue(EventLoop *loop)
    : Poller(loop), kqfd_(kqueue()), events_(kInitEventListSize)
{
    assert(kqfd_ >= 0);
}

KQueue::~KQueue()
{
    close(kqfd_);
}

#ifdef __APPLE__
void KQueue::setWakeupFlag(std::atomic<bool> &flag)
{
    wakeupFlag_ = &flag;
    registerWakeup();
}

void KQueue::registerWakeup() noexcept
{
    struct kevent change;
    EV_SET(&change, 1, EVFILT_USER, EV_ADD | EV_CLEAR, 0, 0, nullptr);
    userEventReady_ = kevent(kqfd_, &change, 1, nullptr, 0, nullptr) == 0;
}

bool KQueue::postWakeup() noexcept
{
    if (!userEventReady_)
        return false;
    struct kevent change;
    EV_SET(&change, 1, EVFILT_USER, 0, NOTE_TRIGGER, 0, nullptr);
    return kevent(kqfd_, &change, 1, nullptr, 0, nullptr) == 0;
}
#endif

void KQueue::resetAfterFork()
{
    close(kqfd_);
    kqfd_ = kqueue();
#ifdef __APPLE__
    if (wakeupFlag_)
        registerWakeup();
#endif
    for (auto &ch : channels_)
    {
        ch.second.first = 0;
        if (ch.second.second->isReading() || ch.second.second->isWriting())
        {
            update(ch.second.second);
        }
    }
}

void KQueue::poll(int timeoutMs, PooledChannelList *activeChannels)
{
    const int64_t timeoutNs =
        timeoutMs < 0 ? -1 : static_cast<int64_t>(timeoutMs) * 1000000LL;
    pollNs(timeoutNs, activeChannels);
}

void KQueue::pollNs(int64_t timeoutNs, PooledChannelList *activeChannels)
{
    struct timespec timeout;
    struct timespec *timeoutPtr = nullptr;
    if (timeoutNs >= 0)
    {
        timeout.tv_sec = static_cast<time_t>(timeoutNs / 1000000000LL);
        timeout.tv_nsec = static_cast<long>(timeoutNs % 1000000000LL);
        timeoutPtr = &timeout;
    }

    int numEvents = kevent(kqfd_,
                           NULL,
                           0,
                           events_.data(),
                           static_cast<int>(std::min(events_.size(), readyBatchLimit_)),
                           timeoutPtr);
    int savedErrno = errno;
    // Timestamp now(Timestamp::now());
    if (numEvents > 0)
    {
        // LOG_TRACE << numEvents << " events happened";
        fillActiveChannels(numEvents, activeChannels);
        if (static_cast<size_t>(numEvents) == events_.size() &&
            events_.size() < readyBatchLimit_)
        {
            events_.resize(std::min(events_.size() * 2, readyBatchLimit_));
        }
    }
    else if (numEvents == 0)
    {
        // std::cout << "nothing happened" << std::endl;
    }
    else
    {
        // error happens, log uncommon ones
        if (savedErrno != EINTR)
        {
            errno = savedErrno;
            LOG_SYSERR << "KQueue::poll()";
        }
    }
    return;
}

void KQueue::fillActiveChannels(int numEvents,
                                PooledChannelList *activeChannels)
{
    assert(static_cast<size_t>(numEvents) <= events_.size());
    if (++batch_ == 0)
    {
        for (auto &entry : channels_) entry.second.second->kqueueBatch_ = 0;
        ++batch_;
    }
    for (int i = 0; i < numEvents; ++i)
    {
#ifdef __APPLE__
        if (events_[i].filter == EVFILT_USER)
        {
            // EV_CLEAR consumed this notification. Re-arm before draining
            // queued functions so a concurrent producer can wake the next poll.
            wakeupFlag_->exchange(false, std::memory_order_acq_rel);
            continue;
        }
#endif
        int events = events_[i].filter;
        if (events != EVFILT_READ && events != EVFILT_WRITE)
        {
            LOG_ERROR << "events=" << events;
            continue;
        }
        Channel *channel = static_cast<Channel *>(events_[i].udata);
        assert(channels_.find(channel->fd()) != channels_.end());
        if (channel->kqueueBatch_ != batch_)
        {
            channel->kqueueBatch_ = batch_;
            channel->setRevents(0);
            activeChannels->push_back(ReadyEvent{channel, -1});
        }
        channel->setRevents(channel->revents() | (events == EVFILT_READ ? POLLIN : POLLOUT));
    }
}

void KQueue::updateChannel(Channel *channel)
{
    assertInLoopThread();
    assert(channel->fd() >= 0);

    const int index = channel->index();
    // LOG_TRACE << "fd = " << channel->fd()
    //           << " events = " << channel->events() << " index = " << index;
    if (index == kNew || index == kDeleted)
    {
        if (index == kNew)
        {
            assert(channels_.find(channel->fd()) == channels_.end());
        }
        else
        {  // index == kDeleted
            assert(channels_.find(channel->fd()) != channels_.end());
            assert(channels_[channel->fd()].second == channel);
        }
        update(channel);
        channel->setIndex(kAdded);
    }
    else
    {
        // update existing one
        int fd = channel->fd();
        (void)fd;
        assert(channels_.find(fd) != channels_.end());
        assert(index == kAdded);
        if (channel->isNoneEvent())
        {
            update(channel);
            channel->setIndex(kDeleted);
        }
        else
        {
            update(channel);
        }
    }
}
void KQueue::removeChannel(Channel *channel)
{
    assertInLoopThread();
    int fd = channel->fd();
    assert(channels_.find(fd) != channels_.end());
    assert(channel->isNoneEvent());
    int index = channel->index();
    assert(index == kAdded || index == kDeleted);

    if (index == kAdded && !channel->isFdClosed())
    {
        update(channel);
    }

    size_t n = channels_.erase(fd);
    (void)n;
    assert(n == 1);
    channel->setIndex(kNew);
}

void KQueue::update(Channel *channel)
{
    struct kevent ev[2];
    int n = 0;
    const auto events = channel->events();
    const int fd = channel->fd();
    int oldEvents = 0;
    Channel *oldChannel = nullptr;
    // 一次查找同时读取旧事件掩码并更新登记项，避免 find + operator[] 两次哈希查找。
    auto it = channels_.find(fd);
    if (it == channels_.end())
    {
        channels_.emplace(fd, std::make_pair(events, channel));
    }
    else
    {
        oldEvents = it->second.first;
        oldChannel = it->second.second;
        it->second = {events, channel};
    }

    // 事件掩码和所属 Channel 都没有变化时不需要进入内核；
    // 原来即使 n == 0 也会调用一次空 kevent。
    if (oldEvents == events && oldChannel == channel)
    {
        return;
    }
    if (oldChannel != channel)
    {
        // 极少数情况下同一 fd 上换了 Channel 对象：内核里 knote 的 udata 仍指向旧对象，
        // 按“全新注册”重新下发一次 EV_ADD 以更新 udata；kqueue 会修改已有条目而不是重复添加。
        oldEvents = 0;
    }

    if ((events & Channel::kReadEvent) && (!(oldEvents & Channel::kReadEvent)))
    {
        EV_SET(&ev[n++],
               fd,
               EVFILT_READ,
               EV_ADD | EV_ENABLE,
               0,
               0,
               (void *)(intptr_t)channel);
    }
    else if ((!(events & Channel::kReadEvent)) &&
             (oldEvents & Channel::kReadEvent))
    {
        EV_SET(&ev[n++],
               fd,
               EVFILT_READ,
               EV_DELETE,
               0,
               0,
               (void *)(intptr_t)channel);
    }
    if ((events & Channel::kWriteEvent) &&
        (!(oldEvents & Channel::kWriteEvent)))
    {
        EV_SET(&ev[n++],
               fd,
               EVFILT_WRITE,
               EV_ADD | EV_ENABLE,
               0,
               0,
               (void *)(intptr_t)channel);
    }
    else if ((!(events & Channel::kWriteEvent)) &&
             (oldEvents & Channel::kWriteEvent))
    {
        EV_SET(&ev[n++],
               fd,
               EVFILT_WRITE,
               EV_DELETE,
               0,
               0,
               (void *)(intptr_t)channel);
    }
    if (n > 0)
    {
        kevent(kqfd_, ev, n, NULL, 0, NULL);
    }
}
#else
KQueue::KQueue(EventLoop *loop) : Poller(loop)
{
    assert(false);
}
KQueue::~KQueue()
{
}
void KQueue::poll(int, PooledChannelList *)
{
}
void KQueue::pollNs(int64_t, PooledChannelList *)
{
}
void KQueue::updateChannel(Channel *)
{
}
void KQueue::removeChannel(Channel *)
{
}
#ifdef __APPLE__
void KQueue::setWakeupFlag(std::atomic<bool> &flag)
{
    wakeupFlag_ = &flag;
    registerWakeup();
}

void KQueue::registerWakeup() noexcept
{
    struct kevent change;
    EV_SET(&change, 1, EVFILT_USER, EV_ADD | EV_CLEAR, 0, 0, nullptr);
    userEventReady_ = kevent(kqfd_, &change, 1, nullptr, 0, nullptr) == 0;
}

bool KQueue::postWakeup() noexcept
{
    if (!userEventReady_)
        return false;
    struct kevent change;
    EV_SET(&change, 1, EVFILT_USER, 0, NOTE_TRIGGER, 0, nullptr);
    return kevent(kqfd_, &change, 1, nullptr, 0, nullptr) == 0;
}
#endif

void KQueue::resetAfterFork()
{
}
#endif
}  // namespace trantor
