#include "IoUringContext.h"
#include "../TcpConnectionImpl.h"
#include <trantor/net/inner/IoDiagnostics.h>

namespace trantor
{
void TcpConnectionImpl::attachIoUring()
{
    if (auto *context = loop_->tryIoUring())
        uring_ = context->attach(socket_.fd(), this,
            [](void *owner, IoUringSlot::Event event, int result,
               BlockMemPool::ByteBlock *block) {
                auto &conn = *static_cast<TcpConnectionImpl *>(owner);
                if (conn.disconnected()) return;
                switch (event)
                {
                    case IoUringSlot::Event::Received:
                        conn.receiveIoUring(result, block);
                        break;
                    case IoUringSlot::Event::Resume:
                        if (conn.ioChannel_.isReading())
                            conn.receiveIoUring(0, nullptr, true);
                        break;
                    case IoUringSlot::Event::Sent:
                        if (result <= 0) return conn.handleClose();
                        conn.bytesSent_ += result;
                        conn.releaseQueuedBytes(result);
                        if (!conn.uring_) return;
                        if (conn.uring_->sending())
                        {
                            conn.extendLife();
                            return;
                        }
                        conn.writeCallback(true);
                        break;
                    case IoUringSlot::Event::Writable:
                        conn.writeCallback();
                        break;
                    default: break;
                }
            });
}

bool TcpConnectionImpl::queueIoUring(std::string_view first, std::string_view second)
{
    if (!reserveQueuedBytes(first.size() + second.size())) return false;
    uring_->send(first, second);
    ioChannel_.enableWriting();
    return true;
}

void TcpConnectionImpl::receiveIoUring(int n, BlockMemPool::ByteBlock *block, bool resume)
{
    if (n < 0 || (n > 0 && !block)) return handleClose();
    if (!resume && n == 0) uringFin_ = true;
    if (n > 0)
    {
        bytesReceived_ += n;
        extendLife();
    }
    if (tlsProvider() || isEncryptionPending())
    {
        if (n > 0)
        {
            readBuffer_.append(reinterpret_cast<char *>(block->bytes()) + MsgBuffer::kBufferOffset, n);
            if (tlsProvider()) dispatchTlsRead(&readBuffer_);
        }
        if (uringFin_ && !disconnected())
        {
            if (!peerCloseDeferred_ && !outputPending()) return handleClose();
            peerReadClosed_ = true;
            ioChannel_.disableReading();
            if (outputPending() && !ioChannel_.isWriting()) ioChannel_.enableWriting();
        }
        return;
    }
    // A pause may race with CQEs already posted by multishot receive.
    // Retain those bytes in order until an explicit resume notification.
    const bool paused = !ioChannel_.isReading();
    const bool borrow = n > 0 && !paused && !readBuffer_.readableBytes() &&
                        hasBorrowedReceive();
    MsgBuffer saved(readBuffer_.initCap_, MsgBuffer::LazyInit{});
    if (borrow)
    {
        TRANTOR_IO_ADD(uringBorrowed, 1);
        saved.swap(readBuffer_);
        readBuffer_.storage_ = std::move(*block);
        readBuffer_.data_ = reinterpret_cast<char *>(readBuffer_.storage_.data());
        readBuffer_.capacity_ = readBuffer_.storage_.size();
        readBuffer_.head_ = MsgBuffer::kBufferOffset;
        readBuffer_.tail_ = MsgBuffer::kBufferOffset + n;
    }
    else if (n > 0)
        readBuffer_.append(reinterpret_cast<char *>(block->bytes()) + MsgBuffer::kBufferOffset, n);
    if (paused)
    {
        if (n > 0) uringDeferred_ = true;
        return;
    }
    if (n > 0 || uringDeferred_)
    {
        uringDeferred_ = false;
        if (hasBorrowedReceive()) invokeBorrowedReceive(*this, &readBuffer_);
        else invokeRecvMsgCallback(shared_from_this(), &readBuffer_);
    }
    if (borrow)
    {
        saved.swap(readBuffer_);
        if (saved.readableBytes() && !disconnected())
            readBuffer_.append(saved.peek(), saved.readableBytes());
        if (saved.storage_.size() == IoUringSlot::receiveBlockBytes())
            *block = std::move(saved.storage_);
    }
    if (uringFin_ && !disconnected() && ioChannel_.isReading())
    {
        if (!peerCloseDeferred_ && !outputPending()) return handleClose();
        peerReadClosed_ = true;
        ioChannel_.disableReading();
    }
}
}
