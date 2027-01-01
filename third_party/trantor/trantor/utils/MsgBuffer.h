/**
 *
 *  @file MsgBuffer.h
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
#include <trantor/exports.h>
#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <string>
#include <algorithm>
#include <stdio.h>
#include <assert.h>
#include <string.h>
#include <cstdint>
#if defined(_WIN32) && !defined(_SSIZE_T_DEFINED)
using ssize_t = std::intptr_t;
#endif

#define TRANTOR_BUFFER_DEFAULT_LENGTH 2048

namespace trantor
{

/**
 * @brief This class represents a memory buffer used for sending and receiving
 * data.
 *
 */
class TRANTOR_EXPORT MsgBuffer
{
  public:
    // Reserved headroom in front of readable bytes (kept equal to the historical
    // 8-byte prefix so addInFront() can prepend small HTTP/WebSocket headers).
    static constexpr size_t kBufferOffset = 8;
    // 连接接收缓冲默认初始容量（含 kBufferOffset）与最小可配置容量。
    static constexpr size_t kDefaultInitialReadBufferBytes = 1024;
    static constexpr size_t kMinInitialReadBufferBytes = 64;
    // 首次读取使用的线程本地小块容量（含 kBufferOffset），小请求单次读完且无需常驻大块。
    static constexpr size_t kFirstReadCapacity = 128;

    /**
     * @brief Construct a new message buffer instance.
     *
     * @param len The initial size of the buffer.
     */
    explicit MsgBuffer(size_t len = TRANTOR_BUFFER_DEFAULT_LENGTH);
    // 延迟分配构造：只记录初始容量，首次写入或 readFd 时才向块池申请存储。
    struct LazyInit
    {
    };
    MsgBuffer(size_t len, LazyInit);
    MsgBuffer(const MsgBuffer &other);
    MsgBuffer &operator=(const MsgBuffer &other);
    MsgBuffer(MsgBuffer &&other) noexcept;
    MsgBuffer &operator=(MsgBuffer &&other) noexcept;
    ~MsgBuffer() = default;

    /**
     * @brief Get the beginning of the buffer.
     *
     * @return const char*
     */
    const char *peek() const
    {
        return begin() + head_;
    }

    /**
     * @brief Get the end of the buffer where new data can be written.
     *
     * @return const char*
     */
    const char *beginWrite() const
    {
        return begin() + tail_;
    }
    char *beginWrite()
    {
        return begin() + tail_;
    }

    /**
     * @brief Get a byte value from the buffer.
     *
     * @return uint8_t
     */
    uint8_t peekInt8() const
    {
        assert(readableBytes() >= 1);
        return *(static_cast<const uint8_t *>((void *)peek()));
    }

    /**
     * @brief Get a unsigned short value from the buffer.
     *
     * @return uint16_t
     */
    uint16_t peekInt16() const;

    /**
     * @brief Get a unsigned int value from the buffer.
     *
     * @return uint32_t
     */
    uint32_t peekInt32() const;

    /**
     * @brief Get a unsigned int64 value from the buffer.
     *
     * @return uint64_t
     */
    uint64_t peekInt64() const;

    /**
     * @brief Get and remove some bytes from the buffer.
     *
     * @param len
     * @return std::string
     */
    std::string read(size_t len);

    /**
     * @brief Get the remove a byte value from the buffer.
     *
     * @return uint8_t
     */
    uint8_t readInt8();

    /**
     * @brief Get and remove a unsigned short value from the buffer.
     *
     * @return uint16_t
     */
    uint16_t readInt16();

    /**
     * @brief Get and remove a unsigned int value from the buffer.
     *
     * @return uint32_t
     */
    uint32_t readInt32();

    /**
     * @brief Get and remove a unsigned int64 value from the buffer.
     *
     * @return uint64_t
     */
    uint64_t readInt64();

    /**
     * @brief swap the buffer with another.
     *
     * @param buf
     */
    void swap(MsgBuffer &buf) noexcept;

    /**
     * @brief Return the size of the data in the buffer.
     *
     * @return size_t
     */
    size_t readableBytes() const
    {
        return tail_ - head_;
    }

    /**
     * @brief Return the size of the empty part in the buffer
     *
     * @return size_t
     */
    // Only for an already allocated, empty receive buffer. A zero return means
    // no syscall was made; callers must use readFd() for allocation or growth.
    bool isPreparedForRead() const noexcept
    {
        return capacity_ != 0 && head_ == tail_ && tail_ < capacity_;
    }
    ssize_t readIntoPreparedBuffer(int fd, size_t maxBytes, size_t *offered, int *error);
    ssize_t readIntoPreparedBufferUnchecked(int fd, size_t maxBytes, size_t *offered, int *error);
    size_t writableBytes() const
    {
        return capacity_ - tail_;
    }

    /**
     * @brief Append new data to the buffer.
     *
     */
    void append(const MsgBuffer &buf);
    template <int N>
    void append(const char (&buf)[N])
    {
        assert(strnlen(buf, N) == N - 1);
        append(buf, N - 1);
    }
    void append(const char *buf, size_t len);
    void append(const std::string &buf)
    {
        append(buf.c_str(), buf.length());
    }

    /**
     * @brief Append a byte value to the end of the buffer.
     *
     * @param b
     */
    void appendInt8(const uint8_t b)
    {
        append(static_cast<const char *>((void *)&b), 1);
    }

    /**
     * @brief Append a unsigned short value to the end of the buffer.
     *
     * @param s
     */
    void appendInt16(const uint16_t s);

    /**
     * @brief Append a unsigned int value to the end of the buffer.
     *
     * @param i
     */
    void appendInt32(const uint32_t i);

    /**
     * @brief Append a unsigned int64 value to the end of the buffer.
     *
     * @param l
     */
    void appendInt64(const uint64_t l);

    /**
     * @brief Put new data to the beginning of the buffer.
     *
     * @param buf
     * @param len
     */
    void addInFront(const char *buf, size_t len);

    /**
     * @brief Put a byte value to the beginning of the buffer.
     *
     * @param b
     */
    void addInFrontInt8(const uint8_t b)
    {
        addInFront(static_cast<const char *>((void *)&b), 1);
    }

    /**
     * @brief Put a unsigned short value to the beginning of the buffer.
     *
     * @param s
     */
    void addInFrontInt16(const uint16_t s);

    /**
     * @brief Put a unsigned int value to the beginning of the buffer.
     *
     * @param i
     */
    void addInFrontInt32(const uint32_t i);

    /**
     * @brief Put a unsigned int64 value to the beginning of the buffer.
     *
     * @param l
     */
    void addInFrontInt64(const uint64_t l);

    /**
     * @brief Remove all data in the buffer.
     *
     */
    void retrieveAll()
    {
        // Most buffers are already within the retention threshold.
        // Mirror shrinkOversized()'s 64 KiB hysteresis inline so warm buffers
        // between 1 KiB and 64 KiB do not pay a cross-TU call on every reset.
        const size_t baseThreshold = initCap_ * 2 + kBufferOffset;
        const size_t shrinkThreshold =
            initCap_ >= 512 - kBufferOffset
                ? std::max<size_t>(baseThreshold, 64 * 1024)
                : baseThreshold;
        if (capacity_ > shrinkThreshold)
            shrinkOversized();
        tail_ = head_ = capacity_ == 0 ? 0 : kBufferOffset;
    }
    // 将底层块归还内存池并恢复为未分配状态（保留 initCap_ 供下次按需重建）。
    void releaseStorage() noexcept;

    /**
     * @brief Remove some bytes in the buffer.
     *
     * @param len
     */
    void retrieve(size_t len);

    /**
     * @brief Read data from a file descriptor and put it into the buffer.˝
     *
     * @param fd The file descriptor. It is usually a socket.
     * @param retErrno The error code when reading.
     * @param maxBytes Upper bound for this read. Zero skips the read.
     * @param offeredBytes Optional output: number of bytes requested by this
     * read. When fewer bytes were returned, the caller can stop reading for
     * this event-loop turn without probing EAGAIN.
     * @return ssize_t The number of bytes read from the file descriptor. -1 is
     * returned when an error occurs.
     */
    ssize_t readFd(int fd, int *retErrno, size_t *offeredBytes = nullptr,
                   size_t maxBytes = static_cast<size_t>(-1),
                   size_t firstPayloadCapacity = 0);

    /**
     * @brief Remove the data before a certain position from the buffer.
     *
     * @param end The position.
     */
    void retrieveUntil(const char *end)
    {
        assert(peek() <= end);
        assert(end <= beginWrite());
        retrieve(end - peek());
    }

    /**
     * @brief Find the position of the buffer where the CRLF is found.
     *
     * @return const char*
     */
    const char *findCRLF() const
    {
        constexpr char CRLF[]{"\r\n"};
        const char *crlf = std::search(peek(), beginWrite(), CRLF, CRLF + 2);
        return crlf == beginWrite() ? NULL : crlf;
    }

    /**
     * @brief Make sure the buffer has enough spaces to write data.
     *
     * @param len
     */
    void ensureWritableBytes(size_t len);
    // Reserve exactly the requested space when growth is necessary.
    void reserveWritableBytes(size_t len);

    // Leave private space before a fresh large read. Never shift live data.
    void reserveEmptyPrefix(size_t prefix) noexcept
    {
        if (head_ == tail_ && prefix <= capacity_ && prefix >= kBufferOffset)
            head_ = tail_ = prefix;
    }

    // Only consumed bytes are writable here. The readable body stays immutable.
    char *prefixStorage(size_t len) noexcept
    {
        return data_ && len <= head_ ? data_ + head_ - len : nullptr;
    }

    /**
     * @brief Move the write pointer forward when the new data has been written
     * to the buffer.
     *
     * @param len
     */
    void hasWritten(size_t len)
    {
        assert(len <= writableBytes());
        tail_ += len;
    }

    /**
     * @brief Move the write pointer backward to remove data in the end of the
     * buffer.
     *
     * @param offset
     */
    void unwrite(size_t offset)
    {
        assert(readableBytes() >= offset);
        tail_ -= offset;
    }

    /**
     * @brief Access a byte in the buffer.
     *
     * @param offset
     * @return const char&
     */
    const char &operator[](size_t offset) const
    {
        assert(readableBytes() >= offset);
        return peek()[offset];
    }
    char &operator[](size_t offset)
    {
        assert(readableBytes() >= offset);
        return begin()[head_ + offset];
    }

  private:
    // Backing storage comes from the shared BlockMemPool (power-of-two size classes,
    // sharded global pool) instead of std::vector's malloc/free. Block handles are 16B
    // and reference-counted inside the pool segment, so MsgBuffer keeps move pointer
    // stability while eliminating per-buffer heap allocation.
    friend class TcpConnectionImpl;
    void allocateStorage(size_t bytes);
    void shrinkOversized();
    size_t head_ = 0;
    size_t initCap_ = 0;
    size_t tail_ = 0;
    size_t capacity_ = 0;
    char *data_ = nullptr;
    BlockMemPool::ByteBlock storage_;
    const char *begin() const
    {
        return data_;
    }
    char *begin()
    {
        return data_;
    }
};

inline void swap(MsgBuffer &one, MsgBuffer &two) noexcept
{
    one.swap(two);
}
}  // namespace trantor

namespace std
{
template <>
inline void swap(trantor::MsgBuffer &one, trantor::MsgBuffer &two) noexcept
{
    one.swap(two);
}
}  // namespace std
