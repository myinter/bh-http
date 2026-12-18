#pragma once

#include "bh_net/Runtime.hpp"
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace bh_net {

enum class ClientError : std::uint8_t {
    Ok = 0,
    ConnectFailed,
    Timeout,
    ConnectionClosed,
    ProtocolError,
    InvalidArgument,
    Overloaded,
    Cancelled
};

template <typename T>
struct ClientResult {
    ClientError error = ClientError::Ok;
    T value{};

    explicit operator bool() const noexcept { return error == ClientError::Ok; }
    static ClientResult ok(T val) { return ClientResult{ClientError::Ok, std::move(val)}; }
    static ClientResult fail(ClientError err) { return ClientResult{err, T{}}; }
};

template <>
struct ClientResult<void> {
    ClientError error = ClientError::Ok;

    explicit operator bool() const noexcept { return error == ClientError::Ok; }
    static ClientResult ok() noexcept { return ClientResult{ClientError::Ok}; }
    static ClientResult fail(ClientError err) noexcept { return ClientResult{err}; }
};

// Shared single-shot completion state bridging a trantor I/O thread and a suspended C++20 coroutine.
// 跨线程单次完成态：桥接 trantor I/O 线程与挂起的 C++20 协程；若协程来自 CoroutinePool，自动回池恢复。
template <typename T>
class ClientOpState : public std::enable_shared_from_this<ClientOpState<T>> {
public:
    using Result = ClientResult<T>;

    bool tryComplete(Result res) {
        std::coroutine_handle<> toResume;
        EventLoop* originLoop = nullptr;
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (completed_) return false;
            completed_ = true;
            result_ = std::move(res);
            toResume = std::exchange(waiter_, {});
            originLoop = originLoop_;
        }
        if (toResume) {
            if (originLoop) {
                originLoop->resume(Task::Handle::from_address(toResume.address()));
            } else {
                toResume.resume();
            }
        }
        return true;
    }

    bool isCompleted() const {
        std::lock_guard<std::mutex> lock(mu_);
        return completed_;
    }

    // Returns true if suspended (not yet completed); false if already completed synchronously.
    bool suspend(std::coroutine_handle<> h, EventLoop* originLoop) {
        std::lock_guard<std::mutex> lock(mu_);
        if (completed_) return false;
        waiter_ = h;
        originLoop_ = originLoop;
        return true;
    }

    Result takeResult() {
        std::lock_guard<std::mutex> lock(mu_);
        return std::move(result_);
    }

private:
    mutable std::mutex mu_;
    bool completed_ = false;
    Result result_{};
    std::coroutine_handle<> waiter_{};
    EventLoop* originLoop_ = nullptr;
};

// C++20 coroutine awaitable returned by async TcpClient / UdpClient / HttpClient operations.
// 异步客户端操作的 C++20 协程可等待对象：自动捕获当前 CoroutinePool::EventLoop，I/O 完成后回池唤醒。
template <typename T>
class ClientAwaitable {
public:
    using StatePtr = std::shared_ptr<ClientOpState<T>>;

    explicit ClientAwaitable(StatePtr state, std::function<void(StatePtr)> starter = nullptr)
        : state_(std::move(state)), starter_(std::move(starter)) {}

    bool await_ready() const noexcept {
        return !starter_ && state_ && state_->isCompleted();
    }

    bool await_suspend(std::coroutine_handle<> h) {
        if (starter_) {
            auto fn = std::move(starter_);
            fn(state_);
        }
        EventLoop* origin = EventLoop::current();
        return state_->suspend(h, origin);
    }

    ClientResult<T> await_resume() { return state_->takeResult(); }

private:
    StatePtr state_;
    std::function<void(StatePtr)> starter_;
};

// Lightweight thread pool for offloading blocking I/O (SQLite, disk files, PBKDF2)
// so coroutine EventLoop worker threads yield immediately via co_await.
class BlockingPool {
public:
    explicit BlockingPool(unsigned threads = 4) {
        const unsigned count = threads > 0 ? threads : 1u;
        workers_.reserve(count);
        for (unsigned i = 0; i < count; ++i) {
            workers_.emplace_back([this] { run(); });
        }
    }

    ~BlockingPool() { stop(); }
    BlockingPool(const BlockingPool&) = delete;
    BlockingPool& operator=(const BlockingPool&) = delete;

    template <typename Fn>
    bool enqueue(Fn&& fn) {
        {
            SmartLock::Guard guard(lock_);
            if (stopping_) return false;
            queue_.emplace_back(std::forward<Fn>(fn));
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
        }
        wakeEpoch_.notify_one();
        return true;
    }

    void stop() noexcept {
        {
            SmartLock::Guard guard(lock_);
            if (stopping_) return;
            stopping_ = true;
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
        }
        wakeEpoch_.notify_all();
        for (auto& w : workers_) {
            if (w.joinable()) w.join();
        }
    }

private:
    void run() noexcept {
        for (;;) {
            std::function<void()> job;
            {
                SmartLock::Guard guard(lock_);
                if (queue_.empty()) {
                    if (stopping_) return;
                    const auto observed = wakeEpoch_.load(std::memory_order_relaxed);
                    guard.unlock();
                    wakeEpoch_.wait(observed, std::memory_order_relaxed);
                    continue;
                }
                job = std::move(queue_.front());
                queue_.pop_front();
            }
            if (job) {
                try {
                    job();
                } catch (...) {
                }
            }
        }
    }

    SmartLock lock_;
    std::atomic<std::uint64_t> wakeEpoch_{0};
    std::deque<std::function<void()>> queue_;
    bool stopping_ = false;
    std::vector<std::thread> workers_;
};

// Offload a blocking callable onto a BlockingPool (or any pool with enqueue()),
// suspending the calling coroutine so its EventLoop thread immediately runs other coroutines.
template <typename Pool, typename Fn>
auto offload(Pool& pool, Fn&& fn) {
    using R = std::invoke_result_t<std::decay_t<Fn>>;
    auto state = make_segmented_shared<ClientOpState<R>>();
    auto task = std::forward<Fn>(fn);
    return ClientAwaitable<R>(
        state,
        [&pool, task = std::move(task)](std::shared_ptr<ClientOpState<R>> st) mutable {
            const bool accepted = pool.enqueue([st, task = std::move(task)]() mutable {
                try {
                    if constexpr (std::is_void_v<R>) {
                        task();
                        st->tryComplete(ClientResult<void>::ok());
                    } else {
                        st->tryComplete(ClientResult<R>::ok(task()));
                    }
                } catch (...) {
                    st->tryComplete(ClientResult<R>::fail(ClientError::ProtocolError));
                }
            });
            if (!accepted) {
                st->tryComplete(ClientResult<R>::fail(ClientError::Overloaded));
            }
        });
}

}  // namespace bh_net
