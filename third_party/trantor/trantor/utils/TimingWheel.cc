/**
 *
 *  TimingWheel.cc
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

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/utils/TimingWheel.h>
#include <algorithm>
#include <cmath>
#include <array>

using namespace trantor;

// TCP timeouts have one link per connection. Generic EntryPtr users retain
// their existing ownership and deduplication semantics.
struct TimingWheel::IdleRing
{
    EventLoop *loop;
    // The sentinels live inside the single globally pooled ring allocation.
    static constexpr size_t size = TIMING_BUCKET_NUM_PER_WHEEL;
    std::array<IdleNode, size> slots;
    IdleNode ready;
    size_t index = 0;
    bool deferred = false;
    TimerId drainTimerId = InvalidTimerId;
    // 单线程手动引用计数（非原子）：TimingWheel 持有一份，advance/drain 回调期间
    // 额外持有，保证回调中销毁 TimingWheel 时 IdleRing 在返回前有效。
    std::uint32_t refs = 1;

    explicit IdleRing(EventLoop *owner) : loop(owner) {}

    void retain() noexcept { ++refs; }
    void release() noexcept
    {
        if (--refs == 0)
            destroy_segmented_raw(this);
    }

    static void clear(IdleNode &root)
    {
        while (root.next_ != &root) root.next_->cancelIdle();
    }

    void stop()
    {
        if (drainTimerId != InvalidTimerId)
        {
            loop->invalidateTimer(drainTimerId);
            drainTimerId = InvalidTimerId;
        }
        deferred = false;
        clear(ready);
        for (size_t i = 0; i < size; ++i) clear(slots[i]);
    }

    void insert(IdleNode &node, size_t ticks)
    {
        node.cancelIdle();
        auto &root = slots[(index + ticks) % size];
        node.prev_ = root.prev_;
        node.next_ = &root;
        root.prev_->next_ = &node;
        root.prev_ = &node;
    }

    void advance()
    {
        retain();
        struct Guard {
            IdleRing *ring;
            ~Guard() { ring->release(); }
        } guard{this};
        index = (index + 1) % size;
        auto &root = slots[index];
        if (root.next_ == &root) return;
        // Splice in O(1). A close or keepAlive() can still unlink a node
        // while it waits for a later batch, including from another callback.
        ready.prev_->next_ = root.next_;
        root.next_->prev_ = ready.prev_;
        ready.prev_ = root.prev_;
        ready.prev_->next_ = &ready;
        root.prev_ = root.next_ = &root;
        if (!deferred) drain();
    }

    void drain()
    {
        retain();
        struct Guard {
            IdleRing *ring;
            ~Guard() { ring->release(); }
        } guard{this};
        deferred = false;
        for (size_t n = 0; n < 512 && ready.next_ != &ready; ++n)
        {
            auto *node = ready.next_;
            node->cancelIdle();
            node->onKickoffExpired(); // may destroy this node or cancel peers
        }
        if (ready.next_ != &ready)
        {
            deferred = true;
            drainTimerId = loop->runAfter(0.001, [this] {
                drainTimerId = InvalidTimerId;
                drain();
            });
        }
    }
};

void TimingWheel::scheduleIdle(IdleNode &node, std::chrono::steady_clock::duration remaining)
{
    loop_->assertInLoopThread();
    const double seconds = std::chrono::duration<double>(remaining).count();
    // Visit long timeouts once per revolution. The connection checks the
    // monotonic deadline, so a partial tick cannot close a connection early.
    const auto ticks = std::clamp(std::ceil(seconds / ticksInterval_),
                                  1.0, static_cast<double>(idleRing_->size));
    idleRing_->insert(node, static_cast<size_t>(ticks));
}

TimingWheel::TimingWheel(trantor::EventLoop *loop,
                         size_t maxTimeout,
                         float ticksInterval,
                         size_t bucketsNumPerWheel)
    : loop_(loop),
      ticksInterval_(ticksInterval),
      bucketsNumPerWheel_(bucketsNumPerWheel)
{
    assert(maxTimeout > 0);
    assert(ticksInterval > 0);
    assert(bucketsNumPerWheel_ > 1);
    idleRing_ = make_segmented_raw<IdleRing>(loop_);
    size_t maxTickNum = static_cast<size_t>(maxTimeout / ticksInterval);
    auto ticksNum = bucketsNumPerWheel;
    wheelsNum_ = 1;
    while (maxTickNum > ticksNum)
    {
        ++wheelsNum_;
        ticksNum *= bucketsNumPerWheel_;
    }
    wheels_.resize(wheelsNum_);
    wheelHeads_.resize(wheelsNum_);
    for (size_t i = 0; i < wheelsNum_; ++i)
    {
        for (size_t j = 0; j < bucketsNumPerWheel_; ++j)
        {
            wheels_[i].emplace_back(BlockMemPool::global());
        }
    }
    timerId_ = loop_->runEvery(ticksInterval_, [this]() {
        ++ticksCounter_;
        size_t t = ticksCounter_;
        size_t pow = 1;
        for (size_t i = 0; i < wheelsNum_; ++i)
        {
            if ((t % pow) == 0)
            {
                auto &old = bucket(i, 0);
                EntryBucket expired = std::move(old);
                old = EntryBucket(BlockMemPool::global());
                wheelHeads_[i] = (wheelHeads_[i] + 1) % bucketsNumPerWheel_;
            }
            pow = pow * bucketsNumPerWheel_;
        }
        if (auto *ring = idleRing_) // callbacks may stop the server
            ring->advance();
    });
}

TimingWheel::~TimingWheel()
{
    loop_->assertInLoopThread();
    loop_->invalidateTimer(timerId_);
    if (idleRing_)
    {
        idleRing_->stop();
        idleRing_->release();
        idleRing_ = nullptr;
    }
    for (size_t i = wheels_.size(); i > 0; --i)
        wheels_[i - 1].clear();
    LOG_TRACE << "TimingWheel destruct!";
}

void TimingWheel::insertEntry(size_t delay, EntryPtr entryPtr)
{
    if (delay <= 0)
        return;
    if (!entryPtr)
        return;
    if (loop_->isInLoopThread())
    {
        insertEntryInloop(delay, entryPtr);
    }
    else
    {
        loop_->runInLoop(
            [this, delay, entryPtr]() { insertEntryInloop(delay, entryPtr); });
    }
}

void TimingWheel::insertEntryInloop(size_t delay, EntryPtr entryPtr)
{
    loop_->assertInLoopThread();

    delay = static_cast<size_t>(delay / ticksInterval_ + 1);
    size_t t = ticksCounter_;
    for (size_t i = 0; i < wheelsNum_; ++i)
    {
        if (delay <= bucketsNumPerWheel_)
        {
            bucket(i, delay - 1).try_emplace(entryPtr, uint8_t{1});
            break;
        }
        if (i < (wheelsNum_ - 1))
        {
            entryPtr = make_segmented_shared<CallbackEntry>(
                [this, delay, i, t, entryPtr]() {
                    if (delay > 0)
                    {
                        bucket(i, (delay + (t % bucketsNumPerWheel_) - 1) % bucketsNumPerWheel_)
                            .try_emplace(entryPtr, uint8_t{1});
                    }
                });
        }
        else
        {
            // delay is too long to put entry at valid position in wheels;
            bucket(i, bucketsNumPerWheel_ - 1).try_emplace(entryPtr,
                                                                 uint8_t{1});
        }
        delay = (delay + (t % bucketsNumPerWheel_) - 1) / bucketsNumPerWheel_;
        t = t / bucketsNumPerWheel_;
    }
}