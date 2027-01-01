/**
 *
 *  @file LockFreeQueue.h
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
#include <trantor/utils/NonCopyable.h>
#include <atomic>
#include <algorithm>
#include <array>
#include <type_traits>
#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <optional>
#include <utility>
#include <memory>
#include <thread>
#include <assert.h>
namespace trantor
{
/**
 * @brief This class template represents a lock-free multiple producers single
 * consumer queue. Pointer publication is lock-free; pooled node allocation
 * and reclamation use the shared allocator.
 *
 * @tparam T The type of the items in the queue.
 */
template <typename T>
class MpscQueue : public NonCopyable
{
  public:
    MpscQueue()
        : head_(makeNode()), tail_(head_.load(std::memory_order_relaxed))
    {
    }
    ~MpscQueue()
    {
        auto *node = tail_.load(std::memory_order_relaxed);
        while (node)
        {
            auto *next = node->next_.load(std::memory_order_relaxed);
            releaseNode(node);
            node = next;
        }
    }

    /**
     * @brief Put a item into the queue.
     *
     * @param input
     * @note This method can be called in multiple threads.
     */
    void enqueue(T &&input)
    {
        BufferNode *node{makeNode(std::move(input))};
        BufferNode *prevhead{head_.exchange(node, std::memory_order_acq_rel)};
        prevhead->next_.store(node, std::memory_order_release);
    }
    void enqueue(const T &input)
    {
        BufferNode *node{makeNode(input)};
        BufferNode *prevhead{head_.exchange(node, std::memory_order_acq_rel)};
        prevhead->next_.store(node, std::memory_order_release);
    }

    /**
     * @brief Get a item from the queue.
     *
     * @param output
     * @return false if the queue is empty.
     * @note This method must be called in a single thread.
     */
    bool dequeue(T &output)
    {
        BufferNode *tail = tail_.load(std::memory_order_relaxed);
        BufferNode *next = tail->next_.load(std::memory_order_acquire);

        if (next == nullptr)
        {
            return false;
        }
        output = std::move(*next->data_);
        next->data_.reset();
        tail_.store(next, std::memory_order_release);
        releaseNode(tail);
        return true;
    }

    // Single consumer only. Publish the new tail once for the whole batch.
    // Producers still publish each link independently.
    size_t dequeueBatch(T *output, size_t limit)
    {
        static_assert(std::is_nothrow_move_assignable_v<T>);
        std::array<BufferNode *, 64> retired{};
        size_t count = 0;
        auto *tail = tail_.load(std::memory_order_relaxed);
        limit = std::min(limit, retired.size());
        while (count < limit)
        {
            auto *next = tail->next_.load(std::memory_order_acquire);
            if (!next) break;
            output[count] = std::move(*next->data_);
            next->data_.reset();
            retired[count++] = tail;
            tail = next;
        }
        if (count)
        {
            tail_.store(tail, std::memory_order_release);
            for (size_t i = 0; i < count; ++i) releaseNode(retired[i]);
        }
        return count;
    }

    // Only the consumer may inspect the tail.
    bool empty()
    {
        BufferNode *tail = tail_.load(std::memory_order_relaxed);
        BufferNode *next = tail->next_.load(std::memory_order_acquire);
        return next == nullptr;
    }

  private:
    struct BufferNode
    {
        BufferNode() = default;
        template <typename U>
        explicit BufferNode(U &&data)
            : data_(std::in_place, std::forward<U>(data))
        {
        }

        BlockMemPool::ByteBlock block_;
        std::optional<T> data_;
        std::atomic<BufferNode *> next_{nullptr};
    };

    template <typename... Args>
    static BufferNode *makeNode(Args &&...args)
    {
        static_assert(alignof(BufferNode) <= alignof(std::max_align_t),
                      "MpscQueue pool storage only supports fundamental alignment");
        auto block = BlockMemPool::global().allocate(sizeof(BufferNode));
        auto *node = new (block.data()) BufferNode(std::forward<Args>(args)...);
        node->block_ = std::move(block);
        return node;
    }

    static void releaseNode(BufferNode *node) noexcept
    {
        auto block = std::move(node->block_);
        node->~BufferNode();
    }

    std::atomic<BufferNode *> head_;
    std::atomic<BufferNode *> tail_;
};

/**
 * @brief Bounded MPMC/MPSC ring with a linked-queue overflow.
 *
 * 跨线程任务的高频路径使用固定槽位环：生产者在环上用 CAS 预留槽位并发布，
 * 消费者按序批量取走；槽位内联存储任务，免去每任务一次节点分配/释放。
 * 环满或已有溢出任务时改走内部 MpscQueue，保持每个生产者的 FIFO 顺序：
 * 消费者先排空环再排空溢出队列，且仅在溢出队列排空后清除溢出标志。
 */
template <typename T, std::size_t Capacity = 2048>
class MpscRingQueue : public NonCopyable
{
    static_assert(Capacity != 0 && (Capacity & (Capacity - 1)) == 0, "Capacity must be power of two");
    struct Cell
    {
        std::atomic<std::size_t> sequence{0};
        std::optional<T> data;
    };

  public:
    MpscRingQueue() : cells_(new Cell[Capacity])
    {
        for (std::size_t i = 0; i < Capacity; ++i)
            cells_[i].sequence.store(i, std::memory_order_relaxed);
    }

    void enqueue(T &&input)
    {
        if (!overflowFlag_.load(std::memory_order_acquire))
        {
            std::size_t pos = enqueuePos_.load(std::memory_order_relaxed);
            for (;;)
            {
                if (pos - dequeuePos_.load(std::memory_order_acquire) >= Capacity)
                {
                    spill(std::move(input));
                    return;
                }
                if (enqueuePos_.compare_exchange_weak(pos, pos + 1,
                                                      std::memory_order_acq_rel,
                                                      std::memory_order_relaxed))
                    break;
            }
            Cell &cell = cells_[pos & (Capacity - 1)];
            // 同一槽位上一轮必须已经释放；正常不会等待，极端预抢占时短暂让出。
            while (cell.sequence.load(std::memory_order_acquire) != pos)
                std::this_thread::yield();
            cell.data.emplace(std::move(input));
            cell.sequence.store(pos + 1, std::memory_order_release);
            return;
        }
        spill(std::move(input));
    }
    void enqueue(const T &input)
    {
        T copy(input);
        enqueue(std::move(copy));
    }

    bool dequeue(T &output) { return dequeueBatch(&output, 1) == 1; }

    std::size_t dequeueBatch(T *output, std::size_t limit)
    {
        static_assert(std::is_nothrow_move_assignable_v<T>);
        std::size_t count = 0;
        std::size_t pos = dequeuePos_.load(std::memory_order_relaxed);
        const std::size_t mask = Capacity - 1;
        while (count < limit)
        {
            Cell &cell = cells_[pos & mask];
            if (cell.sequence.load(std::memory_order_acquire) != pos + 1)
                break;
            output[count++] = std::move(*cell.data);
            cell.data.reset();
            cell.sequence.store(pos + Capacity, std::memory_order_release);
            ++pos;
        }
        if (count)
            dequeuePos_.store(pos, std::memory_order_release);
        if (count < limit)
            count += overflow_.dequeueBatch(output + count, limit - count);
        if (overflowFlag_.load(std::memory_order_relaxed) &&
            overflowFlag_.exchange(false, std::memory_order_seq_cst))
        {
            // 清除期间若生产者刚溢出，可能把任务放进溢出队列；重新确认并恢复标志。
            if (!overflow_.empty())
                overflowFlag_.store(true, std::memory_order_seq_cst);
        }
        return count;
    }

    bool empty()
    {
        return dequeuePos_.load(std::memory_order_relaxed) ==
                   enqueuePos_.load(std::memory_order_acquire) &&
               overflow_.empty();
    }

  private:
    void spill(T &&input)
    {
        overflow_.enqueue(std::move(input));
        overflowFlag_.store(true, std::memory_order_seq_cst);
    }

    std::unique_ptr<Cell[]> cells_;
    std::atomic<std::size_t> enqueuePos_{0};
    std::atomic<std::size_t> dequeuePos_{0};
    MpscQueue<T> overflow_;
    std::atomic<bool> overflowFlag_{false};
};

}  // namespace trantor
