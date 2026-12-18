/**
 *
 *  MsgBuffer.cc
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

#include <trantor/utils/MsgBuffer.h>
#include <trantor/utils/Funcs.h>
#include <string.h>
#ifndef _WIN32
#include <sys/uio.h>
#include <netinet/in.h>
#else
#include <WindowsSupport.h>
#include <winsock2.h>
#endif
#include <errno.h>
#include <assert.h>
#include <limits>

using namespace trantor;
namespace trantor
{
static constexpr size_t kBufferOffset{8};
}

MsgBuffer::MsgBuffer(size_t len)
    : head_(kBufferOffset), initCap_(len), buffer_(len + head_), tail_(head_)
{
}

MsgBuffer::MsgBuffer(MsgBuffer &&other) noexcept
    : head_(0), initCap_(other.initCap_), tail_(0)
{
    swap(other);
}

MsgBuffer &MsgBuffer::operator=(MsgBuffer &&other) noexcept
{
    if (this != &other)
    {
        MsgBuffer recycled(std::move(other));
        swap(recycled);
    }
    return *this;
}

void MsgBuffer::ensureWritableBytes(size_t len)
{
    if (writableBytes() >= len)
        return;
    if (buffer_.empty())
    {
        MsgBuffer fresh(std::max(initCap_, len));
        fresh.initCap_ = initCap_;
        swap(fresh);
        return;
    }
    if (head_ + writableBytes() >=
        (len + kBufferOffset))  // move readable bytes
    {
        std::memmove(begin() + kBufferOffset, peek(), readableBytes());
        tail_ = kBufferOffset + (tail_ - head_);
        head_ = kBufferOffset;
        return;
    }
    // create new buffer
    const size_t readable = readableBytes();
    if (len > std::numeric_limits<size_t>::max() - kBufferOffset - readable)
        throw std::bad_alloc();
    const size_t required = readable + len;
    const size_t doubled = buffer_.size() <= std::numeric_limits<size_t>::max() / 2
                               ? buffer_.size() * 2
                               : std::numeric_limits<size_t>::max();
    const size_t newLen = doubled > kBufferOffset + required ? doubled : required;
    MsgBuffer newbuffer(newLen);
    newbuffer.initCap_ = initCap_;
    newbuffer.append(*this);
    swap(newbuffer);
}
void MsgBuffer::swap(MsgBuffer &buf) noexcept
{
    std::swap(buffer_, buf.buffer_);
    std::swap(head_, buf.head_);
    std::swap(tail_, buf.tail_);
    std::swap(initCap_, buf.initCap_);
}
void MsgBuffer::append(const MsgBuffer &buf)
{
    if (buf.readableBytes() == 0)
        return;
    ensureWritableBytes(buf.readableBytes());
    memcpy(&buffer_[tail_], buf.peek(), buf.readableBytes());
    tail_ += buf.readableBytes();
}
void MsgBuffer::append(const char *buf, size_t len)
{
    if (len == 0)
        return;
    ensureWritableBytes(len);
    memcpy(&buffer_[tail_], buf, len);
    tail_ += len;
}
void MsgBuffer::appendInt16(const uint16_t s)
{
    uint16_t ss = htons(s);
    append(static_cast<const char *>((void *)&ss), 2);
}
void MsgBuffer::appendInt32(const uint32_t i)
{
    uint32_t ii = htonl(i);
    append(static_cast<const char *>((void *)&ii), 4);
}
void MsgBuffer::appendInt64(const uint64_t l)
{
    uint64_t ll = hton64(l);
    append(static_cast<const char *>((void *)&ll), 8);
}

void MsgBuffer::addInFrontInt16(const uint16_t s)
{
    uint16_t ss = htons(s);
    addInFront(static_cast<const char *>((void *)&ss), 2);
}
void MsgBuffer::addInFrontInt32(const uint32_t i)
{
    uint32_t ii = htonl(i);
    addInFront(static_cast<const char *>((void *)&ii), 4);
}
void MsgBuffer::addInFrontInt64(const uint64_t l)
{
    uint64_t ll = hton64(l);
    addInFront(static_cast<const char *>((void *)&ll), 8);
}

uint16_t MsgBuffer::peekInt16() const
{
    assert(readableBytes() >= 2);
    uint16_t rs = 0;
    std::memcpy(&rs, peek(), sizeof(rs));
    return ntohs(rs);
}
uint32_t MsgBuffer::peekInt32() const
{
    assert(readableBytes() >= 4);
    uint32_t rl = 0;
    std::memcpy(&rl, peek(), sizeof(rl));
    return ntohl(rl);
}
uint64_t MsgBuffer::peekInt64() const
{
    assert(readableBytes() >= 8);
    uint64_t rll = 0;
    std::memcpy(&rll, peek(), sizeof(rll));
    return ntoh64(rll);
}

void MsgBuffer::retrieve(size_t len)
{
    if (len >= readableBytes())
    {
        retrieveAll();
        return;
    }
    head_ += len;
}
void MsgBuffer::retrieveAll()
{
    if (buffer_.size() > initCap_ + kBufferOffset &&
        buffer_.size() - kBufferOffset - initCap_ > initCap_)
    {
        // Return the oversized block to the pool. When allocation fails the
        // current buffer can still be reset and reused.
        try
        {
            MsgBuffer fresh(initCap_);
            swap(fresh);
        }
        catch (const std::bad_alloc &)
        {
        }
    }
    tail_ = head_ = buffer_.empty() ? 0 : kBufferOffset;
}
ssize_t MsgBuffer::readFd(int fd, int *retErrno, size_t *offeredBytes, size_t maxBytes)
{
    // 直接把数据读进 MsgBuffer 自身的连续空间，不再先读到 8 KiB 栈缓冲再 append：
    // 既消除溢出部分的二次拷贝，也避免普通请求每次都要先分配一块临时缓冲区的思路。
    // 在剩余预算内预留 kMinReadSize，连接读缓冲的初始容量与此保持一致，
    // 普通大小的请求不会触发扩容；超过 retain 阈值的缓冲会在 retrieveAll 时回收到池中。
    static constexpr size_t kMinReadSize = 16 * 1024;
    if (maxBytes == 0)
    {
        if (offeredBytes)
            *offeredBytes = 0;
        return 0;
    }
    ensureWritableBytes(std::min(kMinReadSize, maxBytes));
    const size_t writable = std::min(writableBytes(), maxBytes);
    // iovec 长度字段在部分平台是 int，这里做上界裁剪，避免超大缓冲区截断。
    const size_t requested =
        std::min(writable, static_cast<size_t>(std::numeric_limits<int>::max()));
    if (offeredBytes != nullptr)
    {
        *offeredBytes = requested;
    }
    struct iovec vec[1];
    vec[0].iov_base = begin() + tail_;
    vec[0].iov_len = static_cast<int>(requested);
    ssize_t n = ::readv(fd, vec, 1);
    if (n < 0)
    {
        *retErrno = errno;
    }
    else
    {
        tail_ += static_cast<size_t>(n);
    }
    return n;
}

std::string MsgBuffer::read(size_t len)
{
    if (len > readableBytes())
        len = readableBytes();
    std::string ret(peek(), len);
    retrieve(len);
    return ret;
}
uint8_t MsgBuffer::readInt8()
{
    uint8_t ret = peekInt8();
    retrieve(1);
    return ret;
}
uint16_t MsgBuffer::readInt16()
{
    uint16_t ret = peekInt16();
    retrieve(2);
    return ret;
}
uint32_t MsgBuffer::readInt32()
{
    uint32_t ret = peekInt32();
    retrieve(4);
    return ret;
}
uint64_t MsgBuffer::readInt64()
{
    uint64_t ret = peekInt64();
    retrieve(8);
    return ret;
}

void MsgBuffer::addInFront(const char *buf, size_t len)
{
    if (len == 0)
        return;
    if (head_ >= len)
    {
        memcpy(begin() + head_ - len, buf, len);
        head_ -= len;
        return;
    }
    if (len <= writableBytes())
    {
        std::memmove(begin() + head_ + len, peek(), readableBytes());
        memcpy(begin() + head_, buf, len);
        tail_ += len;
        return;
    }
    size_t newLen;
    if (len + readableBytes() < initCap_)
        newLen = initCap_;
    else
        newLen = len + readableBytes();
    MsgBuffer newBuf(newLen);
    newBuf.initCap_ = initCap_;
    newBuf.append(buf, len);
    newBuf.append(*this);
    swap(newBuf);
}
