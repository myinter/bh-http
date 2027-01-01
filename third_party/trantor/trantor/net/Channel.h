/**
 *
 *  @file Channel.h
 *  @author An Tao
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

#include <trantor/utils/Logger.h>
#include <trantor/utils/NonCopyable.h>
#include <trantor/utils/PooledFunc.h>
#include <trantor/exports.h>
#include <functional>
#include <assert.h>
#include <memory>
#include <cstdint>
namespace trantor
{
class EventLoop;
/**
 * @brief This class is used to implement reactor pattern. A Channel object
 * manages a socket fd. Users use a Channel object to receive write or read
 * events on the socket it manages.
 *
 */
class TRANTOR_EXPORT Channel : NonCopyable
{
  public:
    using EventCallback = SmallPooledFunc;
    using RawCallback = void (*)(void *);
    /**
     * @brief Construct a new Channel instance.
     *
     * @param loop The event loop in which the channel works.
     * @param fd The socket fd.
     */
    Channel(EventLoop *loop, int fd);

    /**
     * @brief Set the read callback.
     *
     * @param cb The callback is called when read event occurs on the socket.
     * @note One should call the enableReading() method to ensure that the
     * callback would be called when some data is received on the socket.
     */
    void setReadCallback(const EventCallback &cb)
    {
        ensureGeneric().read = cb;
    };
    void setReadCallback(EventCallback &&cb)
    {
        ensureGeneric().read = std::move(cb);
    }

    /**
     * @brief Set the write callback.
     *
     * @param cb The callback is called when write event occurs on the socket.
     * @note One should call the enableWriting() method to ensure that the
     * callback would be called when the socket can be written.
     */
    void setWriteCallback(const EventCallback &cb)
    {
        ensureGeneric().write = cb;
    };
    void setWriteCallback(EventCallback &&cb)
    {
        ensureGeneric().write = std::move(cb);
    }

    /**
     * @brief Set the close callback.
     *
     * @param cb The callback is called when the socket is closed.
     */
    void setCloseCallback(const EventCallback &cb)
    {
        ensureGeneric().close = cb;
    }
    void setCloseCallback(EventCallback &&cb)
    {
        ensureGeneric().close = std::move(cb);
    }

    /**
     * @brief Set the error callback.
     *
     * @param cb The callback is called when an error occurs on the socket.
     */
    void setErrorCallback(const EventCallback &cb)
    {
        ensureGeneric().error = cb;
    }
    void setErrorCallback(EventCallback &&cb)
    {
        ensureGeneric().error = std::move(cb);
    }

    /**
     * @brief Set the event callback.
     *
     * @param cb The callback is called when any event occurs on the socket.
     * @note If the event callback is set to the channel, any other callback
     * wouldn't be called again.
     */
    void setEventCallback(const EventCallback &cb)
    {
        ensureGeneric().event = cb;
    }
    void setEventCallback(EventCallback &&cb)
    {
        ensureGeneric().event = std::move(cb);
    }

    // 轻量回调模式：TCP 连接热路径只保存 owner 与 1B 模式枚举，
    // 无需内嵌 4 个函数指针（省 32B）；通用 raw 回调和 tie() 按需池化分配。
    enum class RawMode : std::uint8_t
    {
        None = 0,
        PlainTcp = 1,
        TlsTcp = 2,
        Custom = 3
    };
    void setTcpCallbacks(void *owner, bool tls) noexcept
    {
        rawOwner_ = owner;
        rawMode_ = tls ? RawMode::TlsTcp : RawMode::PlainTcp;
        tcpConnection_ = true;
        if (extra_)
        {
            extra_->generic.reset();
            extra_->raw.reset();
            releaseExtraIfEmpty();
        }
    }
    void setTcpTlsMode(bool tls) noexcept
    {
        assert(tcpConnection_);
        rawMode_ = tls ? RawMode::TlsTcp : RawMode::PlainTcp;
    }
    void setRawCallbacks(void *owner,
                         RawCallback read,
                         RawCallback write,
                         RawCallback close,
                         RawCallback error);
    // Change only the read handler; STARTTLS switches it before accepting
    // further socket events. Must be called on the owning loop.
    void setRawReadCallback(RawCallback read) noexcept;
    // Used only after the event loop has checked batch removal.
    const void *tcpRawOwner() const noexcept { return tcpConnection_ ? rawOwner_ : nullptr; }

    ~Channel();

    /**
     * @brief Return the fd of the socket.
     *
     * @return int
     */
    int fd() const
    {
        return fd_;
    }

    /**
     * @brief Return the events enabled on the socket.
     *
     * @return int
     */
    int events() const
    {
        return events_;
    }

    /**
     * @brief Return the events that occurred on the socket.
     *
     * @return int
     */
    int revents() const
    {
        return revents_;
    }

    /**
     * @brief Check whether there is no event enabled on the socket.
     *
     * @return true
     * @return false
     */
    bool isNoneEvent() const
    {
        return events_ == kNoneEvent;
    };

    /**
     * @brief Disable all events on the socket.
     *
     */
    void disableAll()
    {
        if (events_ == kNoneEvent)
            return;
        events_ = kNoneEvent;
        update();
    }
    // Clear local interest without issuing EPOLL_CTL_DEL; the caller guarantees
    // close(fd) runs before the Channel is removed/destroyed.
    void disableAllNoUpdate() noexcept
    {
        events_ = kNoneEvent;
    }
    void markFdClosed() noexcept
    {
        fdClosed_ = true;
    }
    bool isFdClosed() const noexcept
    {
        return fdClosed_;
    }

    /**
     * @brief Remove the socket from the poller in the event loop.
     *
     */
    void remove();

    /**
     * @brief Return the event loop.
     *
     * @return EventLoop*
     */
    EventLoop *ownerLoop()
    {
        return loop_;
    };

    /**
     * @brief Enable the read event on the socket.
     *
     */
    void enableReading()
    {
        const int next = events_ | (tcpConnection_ ? kTcpReadEvent : kReadEvent);
        if (next == events_)
            return;
        events_ = next;
        update();
    }

    /**
     * @brief Disable the read event on the socket.
     *
     */
    void disableReading()
    {
        const int next = events_ & ~(kReadEvent | kTcpReadEvent);
        if (next == events_)
            return;
        events_ = next;
        update();
    }

    /**
     * @brief Enable the write event on the socket.
     *
     */
    void enableWriting()
    {
        const int next = events_ | kWriteEvent;
        if (next == events_)
            return;
        events_ = next;
        update();
    }

    /**
     * @brief Disable the write event on the socket.
     *
     */
    void disableWriting()
    {
        const int next = events_ & ~kWriteEvent;
        if (next == events_)
            return;
        events_ = next;
        update();
    }

    /**
     * @brief Check whether the write event is enabled on the socket.
     *
     * @return true
     * @return false
     */
    bool isWriting() const
    {
        return events_ & kWriteEvent;
    }

    /**
     * @brief Check whether the read event is enabled on the socket.
     *
     * @return true
     * @return false
     */
    bool isReading() const
    {
        return events_ & kReadEvent;
    }

    /**
     * @brief Set and update the events enabled.
     *
     * @param events
     */
    void updateEvents(int events)
    {
        if (events == events_)
            return;
        events_ = events;
        update();
    }

    /**
     * @brief This method is used to ensure that the callback owner is valid
     * when a callback is called.
     *
     * @param obj The callback owner. Usually, the owner is also the owner of
     * the channel.
     * @note The 'obj' is kept in a weak_ptr object, so this method does not
     * cause a circular reference problem.
     */
    void tie(const std::shared_ptr<void> &obj)
    {
        auto &extra = ensureExtra();
        extra.tie = obj;
        extra.tied = true;
    }

    static const int kNoneEvent;
    static const int kReadEvent;
    static const int kWriteEvent;

  private:
    // TCP also subscribes to peer write shutdown on Linux. Generic channels
    // retain their original read mask.
    static const int kTcpReadEvent;
    friend class EventLoop;
    friend class EpollPoller;
    friend class KQueue;
    friend class PollPoller;
    void update();
    void handleEvent();
    void handleEvent(int revents);
    void handleEventSafely();
    void handleEventSafely(int revents);
    int setRevents(int revt)
    {
        // LOG_TRACE<<"revents="<<revt;
        revents_ = revt;
        return revt;
    };
    int index()
    {
        return index_;
    };
    void setIndex(int index)
    {
        index_ = index;
    };
    int registeredEvents() const
    {
        return registeredEvents_;
    }
    void setRegisteredEvents(int events)
    {
        registeredEvents_ = events;
    };
    struct GenericCallbacks
    {
        EventCallback read;
        EventCallback write;
        EventCallback error;
        EventCallback close;
        EventCallback event;
    };
    struct RawCallbacks
    {
        RawCallback read = nullptr;
        RawCallback write = nullptr;
        RawCallback close = nullptr;
        RawCallback error = nullptr;
    };
    struct ExtraState
    {
        std::unique_ptr<GenericCallbacks, void (*)(GenericCallbacks *) noexcept> generic{
            nullptr, [](GenericCallbacks *p) noexcept { destroy_segmented_raw(p); }};
        std::unique_ptr<RawCallbacks, void (*)(RawCallbacks *) noexcept> raw{
            nullptr, [](RawCallbacks *p) noexcept { destroy_segmented_raw(p); }};
        std::weak_ptr<void> tie;
        bool tied = false;
        bool empty() const noexcept { return !generic && !raw && !tied; }
    };
    ExtraState &ensureExtra()
    {
        if (!extra_)
            extra_ = make_segmented_raw<ExtraState>();
        return *extra_;
    }
    void releaseExtraIfEmpty() noexcept
    {
        if (extra_ && extra_->empty())
            reset_segmented_raw(extra_);
    }
    GenericCallbacks &ensureGeneric()
    {
        rawOwner_ = nullptr;
        rawMode_ = RawMode::None;
        tcpConnection_ = false;
        auto &extra = ensureExtra();
        extra.raw.reset();
        if (!extra.generic)
            extra.generic.reset(make_segmented_raw<GenericCallbacks>());
        return *extra.generic;
    }

    EventLoop *loop_;
    const int fd_;
    int events_;
    int revents_;
    int index_;
    int registeredEvents_{-1};
    friend class TcpConnectionImpl;
    bool tcpConnection_{false};
    bool addedToLoop_{false};
    bool fdClosed_{false};
    RawMode rawMode_{RawMode::None};
#if (defined(__unix__) && !defined(__linux__)) || defined(__APPLE__)
    // Used only by kqueue to merge filters from the current poll.
    std::uint64_t kqueueBatch_ = 0;
#endif
    void *rawOwner_ = nullptr;
    ExtraState *extra_ = nullptr;
};
}  // namespace trantor
