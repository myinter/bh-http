#pragma once

#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>

#include <utility>

namespace trantor
{
namespace sync
{
class ReadGuard
{
  public:
    explicit ReadGuard(RWSmartLock &lock) : lock_(lock) { lock_.readLock(); }
    ~ReadGuard() { lock_.readUnlock(); }
    ReadGuard(const ReadGuard &) = delete;
    ReadGuard &operator=(const ReadGuard &) = delete;

  private:
    RWSmartLock &lock_;
};

class WriteGuard
{
  public:
    explicit WriteGuard(RWSmartLock &lock) : lock_(lock) { lock_.writeLock(); }
    ~WriteGuard() { lock_.writeUnlock(); }
    WriteGuard(const WriteGuard &) = delete;
    WriteGuard &operator=(const WriteGuard &) = delete;

  private:
    RWSmartLock &lock_;
};

// Coroutine locks have already been acquired by the time await_resume runs.
template <typename Lock>
class AdoptedLock
{
  public:
    explicit AdoptedLock(Lock &lock) noexcept : lock_(&lock) {}
    ~AdoptedLock() { if (held_) unlock(); }
    AdoptedLock(const AdoptedLock &) = delete;
    AdoptedLock &operator=(const AdoptedLock &) = delete;
    AdoptedLock(AdoptedLock &&other) noexcept
        : lock_(std::exchange(other.lock_, nullptr)),
          held_(std::exchange(other.held_, false))
    {
    }
    AdoptedLock &operator=(AdoptedLock &&other) noexcept
    {
        if (this != &other)
        {
            if (held_) unlock();
            lock_ = std::exchange(other.lock_, nullptr);
            held_ = std::exchange(other.held_, false);
        }
        return *this;
    }

    bool owns_lock() const noexcept { return held_; }
    explicit operator bool() const noexcept { return owns_lock(); }
    Lock *mutex() const noexcept { return lock_; }
    Lock *release() noexcept
    {
        held_ = false;
        return std::exchange(lock_, nullptr);
    }
    void unlock() noexcept
    {
        lock_->unlock();
        held_ = false;
    }

  private:
    Lock *lock_;
    bool held_{true};
};
}  // namespace sync
}  // namespace trantor
