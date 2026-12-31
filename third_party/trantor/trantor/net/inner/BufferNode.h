/**
 *
 *  @file BufferNode.h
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
#ifdef _WIN32
#include <stdio.h>
#endif
#include <trantor/utils/MsgBuffer.h>
#include <trantor/utils/NonCopyable.h>
#include <trantor/utils/Logger.h>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <functional>
#include <array>
#include <algorithm>
#include <cassert>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

namespace trantor
{
class BufferNode;
struct RawBufferNode;
using BufferNodePtr = std::shared_ptr<BufferNode>;
using StreamCallback = std::function<std::size_t(char *, std::size_t)>;
class BufferNode : public NonCopyable
{
  public:
    virtual bool isFile() const
    {
        return false;
    }
    virtual ~BufferNode() = default;
    virtual bool isStream() const
    {
        return false;
    }
    virtual void getData(const char *&data, size_t &len) = 0;
    virtual std::string_view nextData() const { return {}; }
    virtual bool isContiguousMemory() const { return false; }
    virtual bool canAppend() const { return false; }
    virtual void append(const char *, size_t)
    {
        LOG_FATAL << "Not a memory buffer node";
    }
    virtual void retrieve(size_t len) = 0;
    virtual long long remainingBytes() const = 0;
    virtual int getFd() const
    {
        LOG_FATAL << "Not a file buffer node";
        return -1;
    }
    // 文件节点当前待发送部分在文件中的起始偏移量。
    // 供不支持自动推进文件描述符偏移的 sendfile 实现（如 macOS）使用。
    virtual long long getOffset() const
    {
        LOG_FATAL << "Not a file buffer node";
        return 0;
    }
    virtual bool available() const
    {
        return true;
    }
    virtual bool isAsync() const
    {
        return false;
    }

    void done()
    {
        isDone_ = true;
    }
    static BufferNodePtr newMemBufferNode();
    static BufferNodePtr newOwnedBufferNode(MsgBuffer &&buffer);
    // 单线程（连接 I/O 线程）内部节点使用对象池裸指针 create/recycle，避免
    // 每节点一份 shared_ptr 控制块和原子引用计数；跨线程创建仍走 shared_ptr。
    static RawBufferNode newMemBufferNodeRaw();
    static RawBufferNode newOwnedBufferNodeRaw(MsgBuffer &&buffer);
    // Header is stored in the node. The owner keeps the body alive while queued.
    static RawBufferNode newHeaderBodyNodeRaw(std::string_view header,
                                              std::shared_ptr<const void> owner,
                                              std::string_view body);
    static BufferNodePtr newSharedBufferNode(std::shared_ptr<MsgBuffer> header,
                                             std::shared_ptr<const void> bodyOwner,
                                             std::string_view body);
    static RawBufferNode newSharedBufferNodeRaw(std::shared_ptr<MsgBuffer> header,
                                                std::shared_ptr<const void> bodyOwner,
                                                std::string_view body);

    // Inline small-body node: header + <=64B body live in the pooled node itself,
    // avoiding a separate PooledString/heap allocation per small response.
    static constexpr std::size_t kInlineBodyCapacity = 64;
    static BufferNodePtr newInlineBufferNode(std::shared_ptr<MsgBuffer> header,
                                             std::string_view body);
    static RawBufferNode newInlineBufferNodeRaw(std::shared_ptr<MsgBuffer> header,
                                                std::string_view body);

    static BufferNodePtr newStreamBufferNode(StreamCallback &&cb);
    static RawBufferNode newStreamBufferNodeRaw(StreamCallback &&cb);
#ifdef _WIN32
    static BufferNodePtr newFileBufferNode(const wchar_t *fileName,
                                           long long offset,
                                           long long length);
    static RawBufferNode newFileBufferNodeRaw(const wchar_t *fileName,
                                              long long offset,
                                              long long length);
#else
    static BufferNodePtr newFileBufferNode(const char *fileName,
                                           long long offset,
                                           long long length);
    static RawBufferNode newFileBufferNodeRaw(const char *fileName,
                                              long long offset,
                                              long long length);
#endif
    static BufferNodePtr newAsyncStreamBufferNode();

  protected:
    bool isDone_{false};
};

class InlineHeaderBodyNode final : public BufferNode
{
  public:
    InlineHeaderBodyNode(std::string_view header, std::shared_ptr<const void> owner,
                         std::string_view body)
        : owner_(std::move(owner)), body_(body)
    {
        assert(header.size() <= header_.size());
        headerSize_ = header.size();
        std::memcpy(header_.data(), header.data(), headerSize_);
    }
    void getData(const char *&data, size_t &len) override {
        if (headerOffset_ < headerSize_) {
            data = header_.data() + headerOffset_;
            len = headerSize_ - headerOffset_;
        } else { data = body_.data(); len = body_.size(); }
    }
    std::string_view nextData() const override {
        return headerOffset_ < headerSize_ ? body_ : std::string_view{};
    }
    void retrieve(size_t n) override {
        const auto h = std::min(n, headerSize_ - headerOffset_);
        headerOffset_ += h;
        body_.remove_prefix(n - h);
    }
    long long remainingBytes() const override {
        return static_cast<long long>(headerSize_ - headerOffset_ + body_.size());
    }
  private:
    std::array<char, 10> header_{};
    size_t headerSize_ = 0, headerOffset_ = 0;
    std::shared_ptr<const void> owner_;
    std::string_view body_;
};

// 池化裸指针 BufferNode 句柄：仅由当前连接 I/O 线程拥有，不再增加原子引用计数。
struct RawBufferNode
{
    BufferNode *ptr = nullptr;
    void (*recycle)(BufferNode *) noexcept = nullptr;

    RawBufferNode() = default;
    RawBufferNode(BufferNode *p, void (*r)(BufferNode *) noexcept) : ptr(p), recycle(r) {}
    RawBufferNode(RawBufferNode &&other) noexcept
        : ptr(std::exchange(other.ptr, nullptr)),
          recycle(std::exchange(other.recycle, nullptr))
    {
    }
    RawBufferNode &operator=(RawBufferNode &&other) noexcept
    {
        if (this != &other)
        {
            reset();
            ptr = std::exchange(other.ptr, nullptr);
            recycle = std::exchange(other.recycle, nullptr);
        }
        return *this;
    }
    RawBufferNode(const RawBufferNode &) = delete;
    RawBufferNode &operator=(const RawBufferNode &) = delete;
    ~RawBufferNode() { reset(); }

    void reset() noexcept
    {
        if (ptr && recycle)
            recycle(ptr);
        ptr = nullptr;
        recycle = nullptr;
    }
    BufferNode *get() const noexcept { return ptr; }
    BufferNode *operator->() const noexcept { return ptr; }
    BufferNode &operator*() const noexcept { return *ptr; }
    explicit operator bool() const noexcept { return ptr != nullptr; }
};

template <class T, class... Args>
RawBufferNode makeRawBufferNode(Args &&...args)
{
    T *node = make_segmented_raw<T>(std::forward<Args>(args)...);
    return RawBufferNode(node, [](BufferNode *base) noexcept {
        destroy_segmented_raw(static_cast<T *>(base));
    });
}

}  // namespace trantor