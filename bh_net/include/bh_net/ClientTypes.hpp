#pragma once

#include "bh_net/Runtime.hpp"

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>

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
        EventLoop* origin = EventLoop::current();
        if (!state_->suspend(h, origin)) {
            return false;
        }
        if (starter_) {
            auto fn = std::move(starter_);
            fn(state_);
        }
        return true;
    }

    ClientResult<T> await_resume() { return state_->takeResult(); }

private:
    StatePtr state_;
    std::function<void(StatePtr)> starter_;
};

}  // namespace bh_net
