#pragma once

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include <cstddef>
#include <memory>
#include <new>
#include <type_traits>
#include <utility>

namespace trantor
{
// Copyable void() callable with configurable inline storage and
// SegmentedObjectPool fallback via make_segmented_shared for larger callables
// (avoids BlockMemPool::global()).
template <std::size_t InlineBytes = 64>
class BasicPooledFunc
{
    static constexpr std::size_t kInlineBytes = InlineBytes;
    static constexpr std::size_t kAlign = alignof(std::max_align_t);

    struct VTable
    {
        void (*invoke)(void *);
        void (*copy)(void *dst, const void *src);
        void (*move)(void *dst, void *src) noexcept;
        void (*destroy)(void *) noexcept;
    };

    struct HeapBox
    {
        std::shared_ptr<void> holder;
    };

  public:
    BasicPooledFunc() noexcept = default;
    BasicPooledFunc(std::nullptr_t) noexcept
    {
    }

    template <typename Fn,
              typename Decay = std::decay_t<Fn>,
              std::enable_if_t<!std::is_same_v<Decay, BasicPooledFunc> &&
                                   std::is_invocable_v<Decay &>,
                               int> = 0>
    BasicPooledFunc(Fn &&fn)
    {
        assign(std::forward<Fn>(fn));
    }

    BasicPooledFunc(const BasicPooledFunc &other) : vtable_(other.vtable_)
    {
        if (vtable_)
        {
            vtable_->copy(&storage_, &other.storage_);
        }
    }

    BasicPooledFunc(BasicPooledFunc &&other) noexcept : vtable_(other.vtable_)
    {
        if (vtable_)
        {
            vtable_->move(&storage_, &other.storage_);
            other.vtable_ = nullptr;
        }
    }

    BasicPooledFunc &operator=(std::nullptr_t) noexcept
    {
        reset();
        return *this;
    }

    BasicPooledFunc &operator=(const BasicPooledFunc &other)
    {
        if (this != &other)
        {
            BasicPooledFunc tmp(other);
            swap(tmp);
        }
        return *this;
    }

    BasicPooledFunc &operator=(BasicPooledFunc &&other) noexcept
    {
        if (this != &other)
        {
            reset();
            if (other.vtable_)
            {
                vtable_ = other.vtable_;
                vtable_->move(&storage_, &other.storage_);
                other.vtable_ = nullptr;
            }
        }
        return *this;
    }

    ~BasicPooledFunc()
    {
        reset();
    }

    void reset() noexcept
    {
        if (vtable_)
        {
            vtable_->destroy(&storage_);
            vtable_ = nullptr;
        }
    }

    void swap(BasicPooledFunc &other) noexcept
    {
        if (this == &other)
            return;
        BasicPooledFunc tmp(std::move(other));
        other = std::move(*this);
        *this = std::move(tmp);
    }

    explicit operator bool() const noexcept
    {
        return vtable_ != nullptr;
    }

    bool operator==(std::nullptr_t) const noexcept
    {
        return vtable_ == nullptr;
    }
    bool operator!=(std::nullptr_t) const noexcept
    {
        return vtable_ != nullptr;
    }

    void operator()() const
    {
        vtable_->invoke(const_cast<void *>(static_cast<const void *>(&storage_)));
    }

  private:
    template <typename Fn>
    void assign(Fn &&fn)
    {
        using Decay = std::decay_t<Fn>;
        if constexpr (sizeof(Decay) <= kInlineBytes && alignof(Decay) <= kAlign &&
                      std::is_copy_constructible_v<Decay> &&
                      std::is_nothrow_move_constructible_v<Decay>)
        {
            new (&storage_) Decay(std::forward<Fn>(fn));
            static const VTable kVTable{
                [](void *p) { (*static_cast<Decay *>(p))(); },
                [](void *dst, const void *src) {
                    new (dst) Decay(*static_cast<const Decay *>(src));
                },
                [](void *dst, void *src) noexcept {
                    auto *s = static_cast<Decay *>(src);
                    new (dst) Decay(std::move(*s));
                    s->~Decay();
                },
                [](void *p) noexcept { static_cast<Decay *>(p)->~Decay(); },
            };
            vtable_ = &kVTable;
        }
        else
        {
            auto holder = make_segmented_shared<Decay>(std::forward<Fn>(fn));
            new (&storage_) HeapBox{std::move(holder)};
            static const VTable kVTable{
                [](void *p) {
                    auto *box = static_cast<HeapBox *>(p);
                    (*static_cast<Decay *>(box->holder.get()))();
                },
                [](void *dst, const void *src) {
                    new (dst) HeapBox(*static_cast<const HeapBox *>(src));
                },
                [](void *dst, void *src) noexcept {
                    auto *s = static_cast<HeapBox *>(src);
                    new (dst) HeapBox(std::move(*s));
                    s->~HeapBox();
                },
                [](void *p) noexcept {
                    static_cast<HeapBox *>(p)->~HeapBox();
                },
            };
            vtable_ = &kVTable;
        }
    }

    alignas(kAlign) std::byte storage_[kInlineBytes]{};
    const VTable *vtable_ = nullptr;
};

using PooledFunc = BasicPooledFunc<32>;
// 事件通道回调只需容纳 [this] / shared_ptr / weak_ptr 等小捕获（≤16B），
// 更小的内联容量可减少每个 Channel 的常驻内存。
using SmallPooledFunc = BasicPooledFunc<16>;

}  // namespace trantor
