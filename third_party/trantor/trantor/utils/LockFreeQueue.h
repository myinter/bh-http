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
        std::array<BufferNode *, 16> retired{};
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

}  // namespace trantor
