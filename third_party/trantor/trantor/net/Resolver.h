// Copyright 2016, Tao An.  All rights reserved.
//
// Use of this source code is governed by a BSD-style license
// that can be found in the License file.

// Author: Tao An

#pragma once
#include <trantor/exports.h>
#include <memory>
#include <trantor/net/EventLoop.h>
#include <trantor/net/InetAddress.h>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <cstddef>
#include <string_view>
#include <type_traits>
#include <utility>

namespace trantor
{
/**
 * @brief This class represents an asynchronous DNS resolver.
 * @note Although the c-ares library is not essential, it is recommended to
 * install it for higher performance
 */
class TRANTOR_EXPORT Resolver
{
  public:
    using PooledResults = PooledVector<InetAddress>;

    // Move-only callback with inline storage and a segmented-pool fallback.
    class PooledResultsCallback
    {
        static constexpr size_t kInlineBytes = 48;
        static constexpr size_t kAlign = alignof(std::max_align_t);
        struct Ops
        {
            void (*invoke)(void*, const PooledResults&);
            void (*move)(void*, void*) noexcept;
            void (*destroy)(void*) noexcept;
        };

      public:
        PooledResultsCallback() noexcept = default;
        template <typename Fn,
                  typename F = std::decay_t<Fn>,
                  std::enable_if_t<!std::is_same_v<F, PooledResultsCallback> &&
                                       std::is_invocable_r_v<void, F&, const PooledResults&>,
                                   int> = 0>
        PooledResultsCallback(Fn&& fn)
        {
            if constexpr (sizeof(F) <= kInlineBytes && alignof(F) <= kAlign &&
                          std::is_nothrow_move_constructible_v<F>)
            {
                new (storage_) F(std::forward<Fn>(fn));
                static const Ops ops{
                    [](void* p, const PooledResults& r) { (*static_cast<F*>(p))(r); },
                    [](void* dst, void* src) noexcept {
                        auto* f = static_cast<F*>(src);
                        new (dst) F(std::move(*f));
                        f->~F();
                    },
                    [](void* p) noexcept { static_cast<F*>(p)->~F(); }};
                ops_ = &ops;
            }
            else
            {
                F* f = make_segmented_raw<F>(std::forward<Fn>(fn));
                new (storage_) F*(f);
                static const Ops ops{
                    [](void* p, const PooledResults& r) { (**static_cast<F**>(p))(r); },
                    [](void* dst, void* src) noexcept {
                        new (dst) F*(*static_cast<F**>(src));
                    },
                    [](void* p) noexcept { destroy_segmented_raw(*static_cast<F**>(p)); }};
                ops_ = &ops;
            }
        }
        PooledResultsCallback(PooledResultsCallback&& other) noexcept
            : ops_(other.ops_)
        {
            if (ops_)
            {
                ops_->move(storage_, other.storage_);
                other.ops_ = nullptr;
            }
        }
        PooledResultsCallback& operator=(PooledResultsCallback&& other) noexcept
        {
            if (this != &other)
            {
                if (ops_) ops_->destroy(storage_);
                ops_ = other.ops_;
                if (ops_)
                {
                    ops_->move(storage_, other.storage_);
                    other.ops_ = nullptr;
                }
            }
            return *this;
        }
        PooledResultsCallback(const PooledResultsCallback&) = delete;
        PooledResultsCallback& operator=(const PooledResultsCallback&) = delete;
        ~PooledResultsCallback() { if (ops_) ops_->destroy(storage_); }
        explicit operator bool() const noexcept { return ops_ != nullptr; }
        void operator()(const PooledResults& results)
        {
            ops_->invoke(storage_, results);
        }

      private:
        alignas(kAlign) std::byte storage_[kInlineBytes];
        const Ops* ops_{nullptr};
    };

    /**
     * @brief Create a new DNS resolver.
     *
     * @param loop The event loop in which the DNS resolver runs.
     * @param timeout The timeout in seconds for DNS.
     * @return std::shared_ptr<Resolver>
     */
    static std::shared_ptr<Resolver> newResolver(EventLoop* loop = nullptr,
                                                 size_t timeout = 60);

    // The results view is valid for the duration of the callback.
    virtual void resolve(std::string_view hostname,
                         PooledResultsCallback callback) = 0;

    virtual ~Resolver()
    {
    }

    /**
     * @brief Check whether the c-ares library is used.
     *
     * @return true
     * @return false
     */
    static bool isCAresUsed();
};
}  // namespace trantor
