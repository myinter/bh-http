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
#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace trantor
{
class BufferNode;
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
    static BufferNodePtr newSharedBufferNode(std::shared_ptr<MsgBuffer> header,
                                             std::shared_ptr<const void> bodyOwner,
                                             std::string_view body);

    // Inline small-body node: header + <=64B body live in the pooled node itself,
    // avoiding a separate PooledString/heap allocation per small response.
    static constexpr std::size_t kInlineBodyCapacity = 64;
    static BufferNodePtr newInlineBufferNode(std::shared_ptr<MsgBuffer> header,
                                             std::string_view body);

    static BufferNodePtr newStreamBufferNode(StreamCallback &&cb);
#ifdef _WIN32
    static BufferNodePtr newFileBufferNode(const wchar_t *fileName,
                                           long long offset,
                                           long long length);
#else
    static BufferNodePtr newFileBufferNode(const char *fileName,
                                           long long offset,
                                           long long length);
#endif
    static BufferNodePtr newAsyncStreamBufferNode();

  protected:
    bool isDone_{false};
};

}  // namespace trantor