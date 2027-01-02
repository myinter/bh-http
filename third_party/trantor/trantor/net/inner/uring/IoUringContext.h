#pragma once

#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <cstdint>
#include <memory>
#include <string_view>

namespace trantor
{
// Owner-thread only. A slot outlives its target until the last CQE of each
// direction. Neither the kernel nor an outstanding cancel holds a Channel*.
class IoUringContext;
struct IoUringState;
struct IoUringSendState;
class alignas(64) IoUringSlot
{
  public:
    enum class Event { Accepted, AcceptError, Received, Sent, Writable, Resume };
    using Callback = void (*)(void *, Event, int, BlockMemPool::ByteBlock *);
    void update(bool read, bool write);
    bool detach();
    void send(std::string_view first, std::string_view second);
    void send(BlockMemPool::ByteBlock &&block, size_t offset, size_t length);
    void send(BlockMemPool::ByteBlock &&block, size_t offset, size_t length,
              std::shared_ptr<const void> owner, std::string_view body);
    void send(std::string_view header, std::shared_ptr<const void> owner,
              std::string_view body);
    bool sending() const { return send_ != nullptr; }
    static constexpr size_t maxSend = 16384;
    static size_t receiveBlockBytes() noexcept;

  private:
    friend class IoUringContext;
    friend struct IoUringState;
    IoUringState *state_{};
    IoUringSendState *send_{};
    IoUringSlot *next_{};
    IoUringSlot *deferredNext_{};
    void *target_{};
    Callback callback_{};
    int fd_{-1};
    uint16_t listener_ : 1 {}, reading_ : 1 {}, writing_ : 1 {}, receiving_ : 1 {}, cancelling_ : 1 {};
    uint16_t transmitting_ : 1 {}, polling_ : 1 {}, resuming_ : 1 {}, singleAccept_ : 1 {}, dispatching_ : 1 {}, started_ : 1 {};
    uint16_t deferred_ : 1 {}, acceptDelay_ : 1 {}, sendWait_ : 1 {}, resumeNeeded_ : 1 {}, dispatchDirty_ : 1 {};
    void drive();
};

static_assert(sizeof(IoUringSlot) <= 64, "io_uring slots must fit in one cache line");

class IoUringContext
{
  public:
    static std::unique_ptr<IoUringContext> create(int epollFd);
    ~IoUringContext();
    IoUringSlot *attach(int fd, void *target, IoUringSlot::Callback callback,
                        bool listener = false);
    bool wait(int64_t timeoutNs);
    bool hasPending() const;
    unsigned readyCount() const;
    void dispatch();
    void shutdown();

  private:
    friend class IoUringSlot;
    using State = IoUringState;
    std::unique_ptr<State> state_;
    IoUringContext();
    void complete(uint64_t tag, int result, unsigned flags);
};
}
