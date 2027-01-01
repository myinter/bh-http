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
#include <trantor/net/inner/IoDiagnostics.h>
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

namespace
{
// Connection settings and capacity_ include the prefix. initCap_ and the
// constructor argument count only writable bytes.
constexpr size_t kRetainMinPayload = 512 - MsgBuffer::kBufferOffset;
constexpr size_t kRetainBytes = 64 * 1024;
constexpr size_t kRetainPayload = kRetainBytes - MsgBuffer::kBufferOffset;
}  // namespace

MsgBuffer::MsgBuffer(size_t len, LazyInit)
    : head_(0),
      initCap_(len),
      tail_(0)
{
}

void MsgBuffer::releaseStorage() noexcept
{
    storage_ = BlockMemPool::ByteBlock{};
    data_ = nullptr;
    capacity_ = 0;
    head_ = 0;
    tail_ = 0;
}

void MsgBuffer::allocateStorage(size_t bytes)
{
    storage_ = BlockMemPool::global().allocate(bytes);
    data_ = reinterpret_cast<char *>(storage_.data());
    capacity_ = bytes;
    TRANTOR_IO_ADD(allocations, 1);
    TRANTOR_IO_ADD(allocatedBytes, bytes);
    TRANTOR_IO_CAPACITY(bytes);
}

MsgBuffer::MsgBuffer(size_t len)
    : head_(kBufferOffset),
      initCap_(len),
      tail_(kBufferOffset)
{
    // Preserve the non-null buffer guarantee of the old std::vector storage for
    // even zero-initial-capacity buffers, while avoiding an allocation when a
    // moved-from buffer is reconstructed lazily.
    allocateStorage(std::max<size_t>(len + kBufferOffset, kBufferOffset));
}

MsgBuffer::MsgBuffer(const MsgBuffer &other)
    : head_(other.head_),
      initCap_(other.initCap_),
      tail_(other.tail_)
{
    if (other.capacity_ != 0)
    {
        allocateStorage(other.capacity_);
        if (other.data_ != nullptr)
        {
            // Preserve all bytes before the write index, including prepend
            // headroom and consumed bytes. Unwritten capacity is not data.
            std::memcpy(data_, other.data_, other.tail_);
            TRANTOR_IO_ADD(copiedBytes, other.tail_);
        }
    }
}

MsgBuffer &MsgBuffer::operator=(const MsgBuffer &other)
{
    if (this != &other)
    {
        MsgBuffer copy(other);
        swap(copy);
    }
    return *this;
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
    if (capacity_ == 0)
    {
        MsgBuffer fresh(std::max(initCap_, len));
        fresh.initCap_ = initCap_;
        swap(fresh);
        return;
    }
    if (head_ + writableBytes() >=
        (len + kBufferOffset))  // move readable bytes
    {
        TRANTOR_IO_ADD(compactions, 1);
        TRANTOR_IO_ADD(copiedBytes, readableBytes());
        std::memmove(begin() + kBufferOffset, peek(), readableBytes());
        tail_ = kBufferOffset + (tail_ - head_);
        head_ = kBufferOffset;
        return;
    }
    // create new buffer
    TRANTOR_IO_ADD(growths, 1);
    TRANTOR_IO_ADD(copiedBytes, readableBytes());
    const size_t readable = readableBytes();
    if (len > std::numeric_limits<size_t>::max() - kBufferOffset - readable)
        throw std::bad_alloc();
    const size_t required = readable + len;
    const size_t doubled = capacity_ <= std::numeric_limits<size_t>::max() / 2
                               ? capacity_ * 2
                               : std::numeric_limits<size_t>::max();
    size_t newLen = doubled > kBufferOffset + required ? doubled : required;
    // Geometric growth alone must not push a fitting burst above the
    // retention limit. Larger requests still grow without this cap.
    if (initCap_ >= kRetainMinPayload && required <= kRetainPayload)
        newLen = std::min(newLen, kRetainPayload);
    MsgBuffer newbuffer(newLen);
    newbuffer.initCap_ = initCap_;
    newbuffer.append(*this);
    swap(newbuffer);
}

void MsgBuffer::reserveWritableBytes(size_t len)
{
    if (writableBytes() >= len) return;
    if (capacity_ && len <= std::numeric_limits<size_t>::max() - kBufferOffset &&
        head_ + writableBytes() >= len + kBufferOffset)
    {
        ensureWritableBytes(len);  // Compact without growing.
        return;
    }
    const size_t readable = readableBytes();
    if (len > std::numeric_limits<size_t>::max() - kBufferOffset - readable)
        throw std::bad_alloc();
    MsgBuffer fresh(readable + len);
    fresh.initCap_ = initCap_;
    if (readable) fresh.append(peek(), readable);
    TRANTOR_IO_ADD(growths, 1);
    TRANTOR_IO_ADD(copiedBytes, readable);
    swap(fresh);
}
void MsgBuffer::swap(MsgBuffer &buf) noexcept
{
    std::swap(storage_, buf.storage_);
    std::swap(data_, buf.data_);
    std::swap(capacity_, buf.capacity_);
    std::swap(head_, buf.head_);
    std::swap(tail_, buf.tail_);
    std::swap(initCap_, buf.initCap_);
}
void MsgBuffer::append(const MsgBuffer &buf)
{
    if (buf.readableBytes() == 0)
        return;
    ensureWritableBytes(buf.readableBytes());
    memcpy(begin() + tail_, buf.peek(), buf.readableBytes());
    tail_ += buf.readableBytes();
}
void MsgBuffer::append(const char *buf, size_t len)
{
    if (len == 0)
        return;
    ensureWritableBytes(len);
    memcpy(begin() + tail_, buf, len);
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
void MsgBuffer::shrinkOversized()
{
    const size_t baseThreshold = initCap_ * 2 + kBufferOffset;
    const size_t shrinkThreshold = initCap_ >= kRetainMinPayload
                                       ? std::max(baseThreshold, kRetainBytes)
                                       : baseThreshold;
    if (capacity_ > shrinkThreshold)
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
}
ssize_t MsgBuffer::readIntoPreparedBuffer(int fd, size_t maxBytes,
                                            size_t *offered, int *error)
{
    // This entry point never allocates, compacts, or consumes existing input.
    if (!isPreparedForRead() || !maxBytes)
    {
        *offered = 0;
        return 0;
    }
    return readIntoPreparedBufferUnchecked(fd, maxBytes, offered, error);
}

ssize_t MsgBuffer::readIntoPreparedBufferUnchecked(int fd, size_t maxBytes,
                                                   size_t *offered, int *error)
{
    assert(isPreparedForRead() && maxBytes > 0);
    const size_t count = std::min({writableBytes(), maxBytes,
                                   static_cast<size_t>(std::numeric_limits<int>::max())});
    *offered = count;
#ifdef _WIN32
    const int n = ::recv(fd, begin() + tail_,
                         static_cast<int>(count), 0);
    if (n < 0) *error = ::WSAGetLastError();
#else
    const ssize_t n = ::read(fd, begin() + tail_, count);
    if (n < 0) *error = errno;
#endif
    TRANTOR_IO_READ(n, count, n < 0 ? *error : 0);
    if (n > 0) tail_ += static_cast<size_t>(n);
    return n;
}

ssize_t MsgBuffer::readFd(int fd, int *retErrno, size_t *offeredBytes, size_t maxBytes,
                          size_t firstPayloadCapacity)
{
    // 直接把数据读进 MsgBuffer 自身的连续空间，不再先读到 8 KiB 栈缓冲再 append：
    // 既消除溢出部分的二次拷贝，也避免普通请求每次都要先分配一块临时缓冲区的思路。
    // 预留容量跟随构造时配置的初始容量（initCap_）：普通请求一次 read 读完，
    // 大请求自动扩容，超过滞回阈值（或小缓冲两倍容量）的缓冲在 retrieveAll 时回收。
    const size_t minReadSize =
        initCap_ > 0 ? initCap_ : (MsgBuffer::kDefaultInitialReadBufferBytes - kBufferOffset);
    if (maxBytes == 0)
    {
        if (offeredBytes)
            *offeredBytes = 0;
        return 0;
    }
    [[maybe_unused]] const bool firstRead = capacity_ == 0;
    if (capacity_ == 0)
    {
        // 首次读取先使用 128B 小块（120B 可写）：常规小请求（如 60~100B 的
        // HTTP GET/POST）无需为每条空闲长连接常驻配置的 512B/1KB 初始块；
        // 半包或更大请求在下次读取时按初始容量一次扩容，之后按滞回阈值保留。
        const size_t configuredTotal =
            (initCap_ > 0 ? initCap_ : (MsgBuffer::kDefaultInitialReadBufferBytes - kBufferOffset)) +
            kBufferOffset;
        size_t firstTotal = std::min(configuredTotal, MsgBuffer::kFirstReadCapacity);
        if (firstPayloadCapacity > 0)
        {
            // 有持续读满历史的连接直接按目标容量首读，避免先小块再溢出拷贝/扩容。
            const size_t hintTotal =
                std::min(firstPayloadCapacity, kRetainPayload) + kBufferOffset;
            firstTotal = std::max(firstTotal, hintTotal);
        }
        allocateStorage(firstTotal);
        head_ = kBufferOffset;
        tail_ = kBufferOffset;
    }
    else if (readableBytes() > 0)
    {
        // 已读到半包数据时按配置初始容量准备好剩余空间，避免大请求被小块反复切碎。
        ensureWritableBytes(std::min(minReadSize, maxBytes));
    }
    if (writableBytes() == 0)
    {
        // 满缓冲仍需要继续读（例如前面恰好读完头部、正文尚未到达）。
        ensureWritableBytes(std::min(minReadSize, maxBytes));
    }
    const size_t writable = std::min(writableBytes(), maxBytes);
    // iovec 长度字段在部分平台是 int，这里做上界裁剪，避免超大缓冲区截断。
    const size_t requested =
        std::min(writable, static_cast<size_t>(std::numeric_limits<int>::max()));
#ifndef _WIN32
    // A small buffer can receive a larger first packet in one syscall.
    // The overflow belongs to this thread only until it is copied below.
    if (firstRead && requested <= kFirstReadCapacity - kBufferOffset &&
        requested < maxBytes)
    {
        static thread_local char overflow[16 * 1024];
        const size_t extra = std::min(sizeof(overflow), maxBytes - requested);
        struct iovec vec[2] = {{begin() + tail_, requested}, {overflow, extra}};
        if (offeredBytes) *offeredBytes = requested + extra;
        const ssize_t n = ::readv(fd, vec, 2);
        TRANTOR_IO_READ(n, requested + extra, errno);
        if (n < 0)
        {
            *retErrno = errno;
            return n;
        }
        const size_t count = static_cast<size_t>(n);
        tail_ += std::min(count, requested);
        if (count > requested)
        {
            const size_t copied = count - requested;
            ensureWritableBytes(copied);
            std::memcpy(begin() + tail_, overflow, copied);
            TRANTOR_IO_ADD(copiedBytes, copied);
            tail_ += copied;
        }
        return n;
    }
#endif
    if (offeredBytes != nullptr)
    {
        *offeredBytes = requested;
    }
    char *dst = begin() + tail_;
#ifdef _WIN32
    ssize_t n = ::recv(fd, dst, static_cast<int>(requested), 0);
    if (n == SOCKET_ERROR)
        errno = ::WSAGetLastError();
#else
    ssize_t n = ::read(fd, dst, requested);
#endif
    TRANTOR_IO_READ(n, requested, errno);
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
