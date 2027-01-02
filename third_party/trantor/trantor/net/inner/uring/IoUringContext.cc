#include "IoUringContext.h"
#include "../TcpConnectionImpl.h"
#include <trantor/net/inner/IoDiagnostics.h>
#include <liburing.h>
#include <sys/socket.h>
#include <unistd.h>
#include <poll.h>
#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <memory>
#include <system_error>
#include <vector>
#include <utility>
#include <sys/uio.h>

namespace trantor
{
namespace
{
constexpr unsigned count = 2048, bytes = BH_TRANTOR_URING_RECV_BYTES;
constexpr unsigned prefix = MsgBuffer::kBufferOffset, group = 1;
// Leave room for alignment in the pool's power-of-two size class.
constexpr unsigned batch = 256, slabSize = 255;
enum Tag : uint64_t { Ignore, Epoll, Receive, Send, Writable, Resume, Close, Delay };
static_assert(alignof(IoUringSlot) >= 8);
uint64_t key(IoUringSlot *slot, Tag tag)
{
    return reinterpret_cast<uint64_t>(slot) | tag;
}
// The kernel may retain the timespec until it consumes the SQE.
__kernel_timespec acceptRetry{0, 100000000};
struct Completion
{
    uint64_t tag;
    int result;
    unsigned flags;
};
}

size_t IoUringSlot::receiveBlockBytes() noexcept { return bytes; }

// Slab objects may move, but their pooled storage and all kernel-visible
// addresses remain stable until the context is destroyed.
template <typename T, unsigned N>
struct PoolSlab
{
    BlockMemPool::ByteBlock storage = BlockMemPool::global().allocateAligned(
        sizeof(T) * N, alignof(T));
    T *slots = reinterpret_cast<T *>(storage.bytes());
    PoolSlab()
    {
        for (unsigned i = 0; i < N; ++i) new (slots + i) T;
    }
    PoolSlab(PoolSlab &&other) noexcept
        : storage(std::move(other.storage)), slots(std::exchange(other.slots, nullptr)) {}
    PoolSlab(const PoolSlab &) = delete;
    ~PoolSlab()
    {
        if (slots)
            for (unsigned i = 0; i < N; ++i) slots[i].~T();
    }
};

struct IoUringSendState
{
    IoUringSendState *next{};
    BlockMemPool::ByteBlock storage;
    std::shared_ptr<const void> owner;
    const char *first{};
    size_t firstSize{}, offset{}, total{};
    std::string_view body;
    iovec vectors[2]{};
    msghdr message{};
    IoUringSendState()
    {
        // Slab objects stay at stable addresses for the lifetime of the ring.
        message.msg_iov = vectors;
        message.msg_iovlen = 2;
    }
    IoUringSendState(const IoUringSendState &) = delete;
    IoUringSendState &operator=(const IoUringSendState &) = delete;

    // Contents are written before use. Avoid clearing this on every send.
    static constexpr size_t inlineCapacity = 256;
    std::array<char, inlineCapacity> inlineBytes;

    void reset()
    {
        storage = {};
        owner.reset();
        first = nullptr;
        firstSize = offset = total = 0;
        body = {};
    }
};

struct IoUringState
{
    static constexpr unsigned sendSlabSize = 32;
    static constexpr size_t overflowCapacity = 8192;
    using Input = std::array<BlockMemPool::ByteBlock, count>;
    io_uring ring{};
    io_uring_buf_ring *buffers{};
    std::unique_ptr<Input> input;
    std::vector<PoolSlab<IoUringSlot, slabSize>> slabs;
    std::vector<PoolSlab<IoUringSendState, sendSlabSize>> sendSlabs;
    IoUringSendState *freeSend{};
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
    size_t sendsInUse{};
#endif
    IoUringSlot *free{}, *deferred{};
    int epollFd{};
    bool initialized{}, watching{}, stopping{}, receiveFailed{}, multiPoll{true}, skipSuccess{};
    unsigned active{}, closing{}, ready{}, cursor{}, recycled{};
    std::array<Completion, batch> events{};
    BlockMemPool::ByteBlock overflowStorage;
    size_t overflowHead{}, overflowCount{};

    Completion *overflow()
    {
        return reinterpret_cast<Completion *>(overflowStorage.bytes());
    }

    IoUringSendState *takeSend()
    {
        if (!freeSend)
        {
            sendSlabs.emplace_back();
            TRANTOR_IO_MAX(uringSendSlabPeak, sendSlabs.size());
            auto *slots = sendSlabs.back().slots;
            for (unsigned i = 0; i < sendSlabSize; ++i)
            {
                slots[i].next = freeSend;
                freeSend = slots + i;
            }
        }
        auto *result = freeSend;
        freeSend = result->next;
        result->next = nullptr;
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
        ++sendsInUse;
        TRANTOR_IO_MAX(uringSendPeak, sendsInUse);
#endif
        return result;
    }

    void releaseSend(IoUringSendState *send)
    {
#ifdef BH_TRANTOR_IO_DIAGNOSTICS
        assert(sendsInUse);
        --sendsInUse;
#endif
        send->reset();
        send->next = freeSend;
        freeSend = send;
    }

    // A full CQ can make submit return EBUSY while an SQE is needed
    // inside a callback. Save completions without reentering application code.
    bool collectForSubmit()
    {
        io_uring_cqe *cqes[batch];
        const unsigned n = io_uring_peek_batch_cqe(&ring, cqes, batch);
        if (!n || overflowCount + n > overflowCapacity) return false;
        if (!overflowStorage)
        {
            overflowStorage = BlockMemPool::global().allocateAligned(
                sizeof(Completion) * overflowCapacity, alignof(Completion));
            for (size_t i = 0; i < overflowCapacity; ++i) new (overflow() + i) Completion;
        }
        for (unsigned i = 0; i < n; ++i)
            overflow()[(overflowHead + overflowCount + i) % overflowCapacity] =
                {cqes[i]->user_data, cqes[i]->res, cqes[i]->flags};
        overflowCount += n;
        io_uring_cq_advance(&ring, n);
        return true;
    }

    io_uring_sqe *prepare(uint64_t tag)
    {
        auto *sqe = io_uring_get_sqe(&ring);
        unsigned stalled = 0;
        while (!sqe)
        {
            int n = io_uring_submit(&ring);
            if (n == -EBUSY && collectForSubmit())
            {
                stalled = 0;
                sqe = io_uring_get_sqe(&ring);
                continue;
            }
            if (n < 0 && n != -EINTR && n != -EBUSY)
                throw std::system_error(-n, std::generic_category(), "io_uring_submit");
            if (n > 0) stalled = 0;
            else if (++stalled == 8)
                throw std::system_error(EBUSY, std::generic_category(), "io_uring submission stalled");
            sqe = io_uring_get_sqe(&ring);
        }
        io_uring_sqe_set_data64(sqe, tag);
        return sqe;
    }

    void cancel(uint64_t tag)
    {
        auto *sqe = prepare(Ignore);
        io_uring_prep_cancel64(sqe, tag, 0);
        if (skipSuccess) sqe->flags |= IOSQE_CQE_SKIP_SUCCESS;
    }

    void publishBuffers() noexcept
    {
        if (recycled)
        {
            io_uring_buf_ring_advance(buffers, recycled);
            recycled = 0;
        }
    }

    void recycle(unsigned id)
    {
        auto &block = (*input)[id];
        // A borrowed receive may transfer the block to the application.
        if (!block)
        {
            TRANTOR_IO_ADD(uringBorrowedNotReturned, 1);
            block = BlockMemPool::global().allocate(bytes);
        }
        io_uring_buf_ring_add(buffers, block.bytes() + prefix, bytes - prefix,
                             id, count - 1, recycled++);
    }

    // Probe flags on a small temporary ring. Listener-only loops do not
    // retain a receive pool or register a full buffer ring.
    bool probeReceive()
    {
        int error = 0;
        auto *probeBuffers = io_uring_setup_buf_ring(&ring, 2, group, 0, &error);
        if (!probeBuffers) return false;
        auto block = BlockMemPool::global().allocate(bytes);
        io_uring_buf_ring_add(probeBuffers, block.bytes() + prefix, bytes - prefix, 0, 1, 0);
        io_uring_buf_ring_advance(probeBuffers, 1);
        int pair[2];
        if (socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair))
        {
            io_uring_free_buf_ring(&ring, probeBuffers, 2, group);
            return false;
        }
        const bool written = ::send(pair[0], "x", 1, MSG_NOSIGNAL) == 1;
        ::close(pair[0]);
        bool received = false;
        if (written)
        {
            auto *sqe = prepare(Ignore);
            io_uring_prep_recv_multishot(sqe, pair[1], nullptr, 0, 0);
            sqe->flags |= IOSQE_BUFFER_SELECT;
            sqe->buf_group = group;
            bool more;
            do
            {
                io_uring_cqe *cqe = nullptr;
                __kernel_timespec limit{0, 100000000};
                int rc = io_uring_submit_and_wait_timeout(&ring, &cqe, 1, &limit, nullptr);
                if (rc < 0 || !cqe) { received = false; break; }
                more = cqe->flags & IORING_CQE_F_MORE;
                if (cqe->flags & IORING_CQE_F_BUFFER)
                    received = cqe->res == 1 && block.bytes()[prefix] == 'x';
                io_uring_cqe_seen(&ring, cqe);
            } while (more);
        }
        ::close(pair[1]);
        io_uring_free_buf_ring(&ring, probeBuffers, 2, group);
        return received;
    }

    bool initReceive()
    {
        if (buffers) return true;
        if (receiveFailed) return false;
        receiveFailed = true;
        auto next = std::make_unique<Input>();
        // Allocate before registration so allocation failure cannot leave a
        // partially populated ring visible to the kernel.
        for (auto &block : *next) block = BlockMemPool::global().allocate(bytes);
        int error = 0;
        buffers = io_uring_setup_buf_ring(&ring, count, group, 0, &error);
        if (!buffers) return false;
        input = std::move(next);
        for (unsigned i = 0; i < count; ++i) recycle(i);
        publishBuffers();
        receiveFailed = false;
        return true;
    }

    bool init(int fd)
    {
        epollFd = fd;
        io_uring_params params{};
        params.flags = IORING_SETUP_CQSIZE | IORING_SETUP_SINGLE_ISSUER |
                       IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_SUBMIT_ALL;
        params.cq_entries = 8192;
        if (io_uring_queue_init_params(4096, &ring, &params) < 0) return false;
        initialized = true;
        if (!(params.features & IORING_FEAT_EXT_ARG) ||
            !(params.features & IORING_FEAT_NODROP)) return false;
        skipSuccess = params.features & IORING_FEAT_CQE_SKIP;
        auto *probe = io_uring_get_probe_ring(&ring);
        if (!probe) return false;
        bool supported = true;
        for (int op : {IORING_OP_ACCEPT, IORING_OP_RECV, IORING_OP_SEND, IORING_OP_SENDMSG,
                       IORING_OP_ASYNC_CANCEL, IORING_OP_CLOSE, IORING_OP_POLL_ADD,
                       IORING_OP_TIMEOUT})
            supported &= io_uring_opcode_supported(probe, op);
        io_uring_free_probe(probe);
        return supported && probeReceive();
    }

    IoUringSlot *takeSlot()
    {
        if (!free)
        {
            slabs.emplace_back();
            auto *slots = slabs.back().slots;
            for (unsigned i = 0; i < slabSize; ++i)
            {
                slots[i].next_ = free;
                free = slots + i;
            }
        }
        auto *slot = free;
        free = slot->next_;
        return slot;
    }

    void defer(IoUringSlot *slot)
    {
        if (slot->deferred_) return;
        slot->deferred_ = true;
        slot->deferredNext_ = deferred;
        deferred = slot;
    }

    void undefer(IoUringSlot *slot)
    {
        if (!slot->deferred_) return;
        auto **p = &deferred;
        while (*p && *p != slot) p = &(*p)->deferredNext_;
        if (*p) *p = slot->deferredNext_;
        slot->deferredNext_ = nullptr;
        slot->deferred_ = false;
    }

    void resumeDeferred()
    {
        while (deferred)
        {
            auto *slot = deferred;
            deferred = slot->deferredNext_;
            slot->deferredNext_ = nullptr;
            slot->deferred_ = false;
            slot->drive();
        }
    }

    void abandonTargets() noexcept
    {
        for (auto &slab : slabs)
            for (unsigned i = 0; i < slabSize; ++i)
                if (slab.slots[i].target_)
                {
                    slab.slots[i].target_ = nullptr;
                    slab.slots[i].fd_ = -1;
                }
    }
};

IoUringContext::IoUringContext() : state_(new State) {}
std::unique_ptr<IoUringContext> IoUringContext::create(int fd)
{
    try
    {
        std::unique_ptr<IoUringContext> context(new IoUringContext);
        if (context->state_->init(fd)) return context;
    }
    catch (const std::bad_alloc &) {}
    catch (const std::system_error &) {}
    return {};
}

IoUringSlot *IoUringContext::attach(int fd, void *target,
                                    IoUringSlot::Callback callback, bool listener)
{
    if (!state_) return nullptr;
    auto &s = *state_;
    if (s.stopping) return nullptr;
    try
    {
        if (!listener && !s.initReceive()) return nullptr;
        auto *slot = s.takeSlot();
        ++s.active;
        *slot = {};
        slot->state_ = &s;
        slot->target_ = target;
        slot->callback_ = callback;
        slot->fd_ = fd;
        slot->listener_ = listener;
        return slot;
    }
    catch (const std::bad_alloc &) { return nullptr; }
}

void IoUringSlot::update(bool read, bool write)
{
    if (!target_) return;
    auto &s = *state_;
    if (read && !reading_ && !listener_ && !resuming_ && resumeNeeded_)
    {
        resumeNeeded_ = false;
        resuming_ = true;
        io_uring_prep_nop(s.prepare(key(this, Resume)));
    }
    reading_ = read;
    writing_ = write;
    drive();
}

bool IoUringSlot::detach()
{
    if (!target_) return false;
    target_ = nullptr;
    reading_ = writing_ = false;
    auto &s = *state_;
    s.undefer(this);
    if (transmitting_) s.cancel(key(this, Send));
    if (polling_) s.cancel(key(this, Writable));
    drive();
    return true;
}

void IoUringSlot::send(std::string_view first, std::string_view second)
{
    assert(!sending() && (!first.empty() || !second.empty()));
    auto &s = *state_;
    const auto size = first.size() + second.size();
    BlockMemPool::ByteBlock storage;
    if (size > IoUringSendState::inlineCapacity)
        storage = BlockMemPool::threadLocal().allocate(size);
    auto *out = s.takeSend();
    if (storage)
    {
        out->storage = std::move(storage);
        out->first = reinterpret_cast<const char *>(out->storage.bytes());
    }
    else out->first = out->inlineBytes.data();
    auto *dest = const_cast<char *>(out->first);
    if (!first.empty()) std::memcpy(dest, first.data(), first.size());
    if (!second.empty()) std::memcpy(dest + first.size(), second.data(), second.size());
    out->firstSize = out->total = size;
    send_ = out;
    drive();
}

void IoUringSlot::send(BlockMemPool::ByteBlock &&block, size_t offset, size_t length)
{
    assert(!sending() && length && offset <= block.size() && length <= block.size() - offset);
    auto *out = state_->takeSend();
    out->storage = std::move(block);
    out->first = reinterpret_cast<const char *>(out->storage.bytes()) + offset;
    out->firstSize = out->total = length;
    send_ = out;
    drive();
}

void IoUringSlot::send(std::string_view header, std::shared_ptr<const void> owner,
                        std::string_view body)
{
    assert(!sending() && owner && (!header.empty() || !body.empty()));
    BlockMemPool::ByteBlock storage;
    if (header.size() > IoUringSendState::inlineCapacity)
        storage = BlockMemPool::threadLocal().allocate(header.size());
    auto *out = state_->takeSend();
    if (storage)
    {
        out->storage = std::move(storage);
        std::memcpy(out->storage.bytes(), header.data(), header.size());
        out->first = reinterpret_cast<const char *>(out->storage.bytes());
    }
    else
    {
        if (!header.empty()) std::memcpy(out->inlineBytes.data(), header.data(), header.size());
        out->first = out->inlineBytes.data();
    }
    out->firstSize = header.size();
    out->body = body;
    out->owner = std::move(owner);
    out->total = header.size() + body.size();
    send_ = out;
    drive();
}

// The header's existing allocation can be transferred without copying.
void IoUringSlot::send(BlockMemPool::ByteBlock &&block, size_t offset, size_t length,
                        std::shared_ptr<const void> owner, std::string_view body)
{
    assert(!sending() && owner && !body.empty());
    assert(!length || (offset <= block.size() && length <= block.size() - offset));
    auto *out = state_->takeSend();
    out->storage = std::move(block);
    if (length) out->first = reinterpret_cast<const char *>(out->storage.bytes()) + offset;
    out->firstSize = length;
    out->body = body;
    out->owner = std::move(owner);
    out->total = length + body.size();
    send_ = out;
    drive();
}

void IoUringSlot::drive()
{
    // Calls from application callbacks may need a second pass after dispatch
    // clears dispatching_, even if this pass cannot submit a new operation.
    if (dispatching_) dispatchDirty_ = true;
    auto &s = *state_;
    if (!reading_ && receiving_ && !cancelling_)
    {
        cancelling_ = true;
        s.cancel(key(this, Receive));
    }
    if (!target_)
    {
        if (dispatching_ || receiving_ || transmitting_ || polling_ || resuming_ || acceptDelay_) return;
        if (fd_ >= 0)
        {
            io_uring_prep_close(s.prepare(Close), fd_);
            ++s.closing;
        }
        --s.active;
        if (send_)
        {
            s.releaseSend(send_);
            send_ = nullptr;
        }
        state_ = nullptr;
        next_ = s.free;
        s.free = this;
        return;
    }
    if (reading_ && !receiving_ && !resuming_ && !dispatching_ && !deferred_ && !acceptDelay_)
    {
        auto *sqe = s.prepare(key(this, Receive));
        if (listener_)
        {
            constexpr int flags = SOCK_NONBLOCK | SOCK_CLOEXEC;
            if (singleAccept_) io_uring_prep_accept(sqe, fd_, nullptr, nullptr, flags);
            else io_uring_prep_multishot_accept(sqe, fd_, nullptr, nullptr, flags);
        }
        else
        {
            io_uring_prep_recv_multishot(sqe, fd_, nullptr, 0, 0);
            sqe->flags |= IOSQE_BUFFER_SELECT;
            sqe->buf_group = group;
        }
        started_ = receiving_ = true;
    }
    if (transmitting_ || polling_ || dispatching_) return;
    if (sendWait_ || (!sending() && writing_))
    {
        io_uring_prep_poll_add(s.prepare(key(this, Writable)), fd_, POLLOUT);
        polling_ = true;
    }
    else if (sending())
    {
        auto &out = *send_;
        const bool headerRemaining = out.offset < out.firstSize;
        const size_t bodyOffset = out.offset > out.firstSize ? out.offset - out.firstSize : 0;
        auto *sqe = s.prepare(key(this, Send));
        if (headerRemaining && bodyOffset < out.body.size())
        {
            out.vectors[0] = {const_cast<char *>(out.first + out.offset),
                              out.firstSize - out.offset};
            out.vectors[1] = {const_cast<char *>(out.body.data() + bodyOffset),
                              out.body.size() - bodyOffset};
            io_uring_prep_sendmsg(sqe, fd_, &out.message, MSG_NOSIGNAL);
        }
        else
        {
            const char *data = headerRemaining ? out.first + out.offset : out.body.data() + bodyOffset;
            const size_t length = headerRemaining ? out.firstSize - out.offset : out.body.size() - bodyOffset;
            assert(length);
            io_uring_prep_send(sqe, fd_, data, std::min<size_t>(length, UINT32_MAX), MSG_NOSIGNAL);
        }
        transmitting_ = true;
    }
}

bool IoUringContext::hasPending() const
{
    const auto &s = *state_;
    return s.cursor < s.ready || s.overflowCount != 0 ||
           (s.initialized && io_uring_cq_ready(&s.ring) > 0);
}

unsigned IoUringContext::readyCount() const
{
    const auto &s = *state_;
    return s.ready - s.cursor;
}

bool IoUringContext::wait(int64_t ns)
{
    auto &s = *state_;
    if (!s.initialized) return true;
    // A callback exception can leave a copied batch to be drained.
    if (s.cursor < s.ready)
    {
        for (unsigned i = s.cursor; i < s.ready; ++i)
            if (s.events[i].tag == Epoll) return true;
        return false;
    }
    if (!s.watching && !s.stopping)
    {
        auto *sqe = s.prepare(Epoll);
        if (s.multiPoll) io_uring_prep_poll_multishot(sqe, s.epollFd, POLLIN);
        else io_uring_prep_poll_add(sqe, s.epollFd, POLLIN);
        s.watching = true;
    }
    io_uring_cqe *first{};
    int rc;
    if (ns == 0 || s.overflowCount != 0)
        rc = io_uring_submit_and_get_events(&s.ring);
    else
    {
        __kernel_timespec timeout{ns > 0 ? ns / 1000000000 : 0,
                                  ns > 0 ? ns % 1000000000 : 0};
        rc = io_uring_submit_and_wait_timeout(&s.ring, &first, 1,
                                               ns < 0 ? nullptr : &timeout, nullptr);
    }
    if (rc < 0 && rc != -ETIME && rc != -EINTR && rc != -EAGAIN && rc != -EBUSY)
        throw std::system_error(-rc, std::generic_category(), "io_uring_enter");
    if (s.overflowCount != 0)
    {
        s.cursor = 0;
        s.ready = static_cast<unsigned>(std::min<size_t>(batch, s.overflowCount));
        bool epoll = false;
        for (unsigned i = 0; i < s.ready; ++i)
        {
            s.events[i] = s.overflow()[s.overflowHead];
            s.overflowHead = (s.overflowHead + 1) % State::overflowCapacity;
            --s.overflowCount;
            epoll |= s.events[i].tag == Epoll && s.events[i].result > 0;
        }
        return epoll;
    }
    io_uring_cqe *events[batch];
    const unsigned n = io_uring_peek_batch_cqe(&s.ring, events, batch);
    s.cursor = 0;
    s.ready = n;
    bool epoll = false;
    for (unsigned i = 0; i < n; ++i)
    {
        s.events[i] = {events[i]->user_data, events[i]->res, events[i]->flags};
        epoll |= events[i]->user_data == Epoll && events[i]->res > 0;
    }
    // CQEs may be overwritten as soon as the head is advanced.
    io_uring_cq_advance(&s.ring, n);
    return epoll;
}

void IoUringContext::dispatch()
{
    auto &s = *state_;
    if (!s.initialized) return;
    struct BufferGuard
    {
        State &s;
        ~BufferGuard() { s.publishBuffers(); }
    } guard{s};
    while (s.cursor < s.ready)
    {
#if BH_TRANTOR_URING_PREFETCH_DISTANCE > 0 && (defined(__GNUC__) || defined(__clang__))
        constexpr unsigned distance = BH_TRANTOR_URING_PREFETCH_DISTANCE;
        if (s.cursor + distance < s.ready)
        {
            const auto &next = s.events[s.cursor + distance];
            if (next.tag > Delay)
            {
                auto *slot = reinterpret_cast<IoUringSlot *>(next.tag & ~uint64_t{7});
                __builtin_prefetch(slot, 0, 1);
                if (slot->state_ && slot->target_ && !slot->listener_)
                    TcpConnectionImpl::prefetchHot(slot->target_);
            }
            if ((next.flags & IORING_CQE_F_BUFFER) && s.input)
            {
                const auto id = next.flags >> IORING_CQE_BUFFER_SHIFT;
                if (id < count) __builtin_prefetch((*s.input)[id].bytes(), 0, 1);
            }
        }
#endif
        const auto event = s.events[s.cursor++];
        complete(event.tag, event.result, event.flags);
    }
    const bool returned = s.recycled != 0;
    s.publishBuffers();
    if (s.deferred && (returned || (s.overflowCount == 0 &&
                                   !io_uring_cq_ready(&s.ring))))
        s.resumeDeferred();
}

void IoUringContext::complete(uint64_t tag, int result, unsigned flags)
{
    auto &s = *state_;
    if (tag == Ignore) return;
    if (tag == Close) { --s.closing; return; }
    if (tag == Epoll)
    {
        if (!(flags & IORING_CQE_F_MORE)) s.watching = false;
        if (result == -EINVAL) s.multiPoll = false;
        return;
    }
    auto *slot = reinterpret_cast<IoUringSlot *>(tag & ~uint64_t{7});
    using Event = IoUringSlot::Event;
    auto notify = [&](Event event, BlockMemPool::ByteBlock *block = nullptr) {
        if (slot->target_ && !s.stopping)
            slot->callback_(slot->target_, event, result, block);
    };
    // Never throw from a destructor while an application callback is
    // unwinding. Shutdown will drive any detached slots left in that case.
    struct DispatchGuard
    {
        IoUringSlot *slot;
        bool needed = true;
        int exceptions = std::uncaught_exceptions();
        ~DispatchGuard() noexcept(false)
        {
            const bool drive = needed || slot->dispatchDirty_;
            slot->dispatching_ = false;
            slot->dispatchDirty_ = false;
            if (std::uncaught_exceptions() != exceptions) return;
            if (drive)
            {
                TRANTOR_IO_ADD(uringGuardDrives, 1);
                slot->drive();
            }
            else TRANTOR_IO_ADD(uringGuardSkipped, 1);
        }
    } guard{slot};
    slot->dispatching_ = true;
    slot->dispatchDirty_ = false;
    switch (tag & 7)
    {
        case Receive:
        {
            bool more = flags & IORING_CQE_F_MORE;
            slot->receiving_ = more;
            // A live multishot needs no rearm. Callback calls to update,
            // send or detach mark the guard dirty through drive().
            guard.needed = !more || !slot->reading_ || !slot->target_;
            if (!more) slot->cancelling_ = false;
            if (slot->listener_)
            {
                if (result >= 0)
                {
                    if (slot->target_ && !s.stopping) notify(Event::Accepted);
                    else ::close(result);
                }
                else if (result == -EINVAL && !slot->singleAccept_) slot->singleAccept_ = true;
                else if (result != -ECANCELED && slot->target_ && !s.stopping)
                {
                    slot->acceptDelay_ = true;
                    io_uring_prep_timeout(s.prepare(key(slot, Delay)), &acceptRetry, 0, 0);
                    notify(Event::AcceptError);
                }
            }
            else
            {
                const unsigned id = flags >> IORING_CQE_BUFFER_SHIFT;
                const bool selected = flags & IORING_CQE_F_BUFFER;
                if (selected) TRANTOR_IO_ADD(uringReceiveBuffers, 1);
                try
                {
                    if (result == -ENOBUFS && !more && slot->target_)
                        s.defer(slot);
                    else if (result != -ECANCELED && result != -EAGAIN &&
                             result != -EINTR && result != -ENOBUFS)
                    {
                        if (!slot->reading_ && result >= 0) slot->resumeNeeded_ = true;
                        notify(Event::Received, selected ? &(*s.input)[id] : nullptr);
                    }
                }
                catch (...)
                {
                    if (selected) s.recycle(id);
                    throw;
                }
                if (selected) s.recycle(id);
            }
            break;
        }
        case Send:
            slot->transmitting_ = false;
            if (result > 0)
            {
                auto *out = slot->send_;
                assert(out && static_cast<size_t>(result) <= out->total - out->offset);
                out->offset += static_cast<size_t>(result);
                if (out->offset == out->total)
                {
                    slot->send_ = nullptr;
                    s.releaseSend(out);
                }
                notify(Event::Sent);
            }
            else if (result == -EAGAIN) slot->sendWait_ = true;
            else if (result != -EINTR)
            {
                // Close is deferred by the connection owner. Drop the send
                // before notifying it so the dispatch guard cannot resubmit.
                slot->writing_ = false;
                if (auto *out = std::exchange(slot->send_, nullptr)) s.releaseSend(out);
                notify(Event::Sent);
            }
            break;
        case Writable:
            slot->polling_ = false;
            if (slot->sendWait_)
            {
                slot->sendWait_ = false;
                if (result < 0 && result != -ECANCELED)
                {
                    slot->writing_ = false;
                    if (auto *out = std::exchange(slot->send_, nullptr)) s.releaseSend(out);
                    notify(Event::Sent);
                }
            }
            else if (slot->writing_) notify(Event::Writable);
            break;
        case Resume:
            slot->resuming_ = false;
            notify(Event::Resume);
            break;
        case Delay:
            slot->acceptDelay_ = false;
            break;
    }
}

IoUringContext::~IoUringContext() { shutdown(); }

// SINGLE_ISSUER must drain on the loop thread before the loop is joined.
void IoUringContext::shutdown() try
{
    if (!state_) return;
    auto &s = *state_;
    if (!s.initialized) return;
    s.stopping = true;
    for (auto &slab : s.slabs)
        for (unsigned i = 0; i < slabSize; ++i)
        {
            auto &slot = slab.slots[i];
            if (!slot.state_) continue;
            if (slot.target_)
            {
                // Attached sockets remain owned by their Socket wrappers.
                slot.fd_ = -1;
                slot.detach();
            }
            else slot.drive();
        }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (s.active || s.closing)
    {
        if (std::chrono::steady_clock::now() >= deadline)
        {
            // The kernel may still reference buffers. Preserve the ring and
            // its storage until process exit instead of freeing live memory.
            std::fputs("io_uring shutdown timed out; retaining in-flight storage\n", stderr);
            (void)state_.release();
            return;
        }
        wait(100000000);
        dispatch();
    }
    if (s.buffers) io_uring_free_buf_ring(&s.ring, s.buffers, count, group);
    io_uring_queue_exit(&s.ring);
    s.initialized = false;
}
catch (...)
{
    std::fputs("io_uring shutdown failed; retaining in-flight storage\n", stderr);
    if (state_) state_->abandonTargets();
    (void)state_.release();
}
}
