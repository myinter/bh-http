/**
 *
 *  @file EventLoopThread.h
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

#include <trantor/net/EventLoop.h>
#include <trantor/utils/NonCopyable.h>
#include <trantor/utils/SmartSync.h>
#include <trantor/exports.h>
#include <thread>
#include <memory>
#include <functional>
#include <exception>

namespace trantor
{
/**
 * @brief This class represents an event loop thread.
 *
 */
class TRANTOR_EXPORT EventLoopThread : NonCopyable
{
  public:
    using ThreadInitCallback = std::function<void()>;

    explicit EventLoopThread(const std::string &threadName = "EventLoopThread",
                             ThreadInitCallback initCallback = nullptr);
    ~EventLoopThread();

    /**
     * @brief Wait for the event loop to exit.
     * @note This method blocks the current thread until the event loop exits.
     */
    void wait();

    /// Request shutdown after run(). Keep the loop alive through wakeup():
    /// its owner thread may exit immediately after observing the quit flag.
    void quit() const
    {
        if (auto loop = loop_.lock())
            loop->quit();
    }

    /**
     * @brief Get the pointer of the event loop of the thread.
     *
     * @return Borrowed pointer. Use quit() for cross-thread shutdown.
     */
    EventLoop *getLoop() const
    {
        return loop_.lock().get();
    }

    /**
     * @brief Run the event loop of the thread. This method doesn't block the
     * current thread.
     *
     */
    void run();

  private:
    // With C++20, use std::atomic<std::shared_ptr<EventLoop>>
    std::weak_ptr<EventLoop> loop_;
    std::shared_ptr<EventLoop> loopPointer_;

    std::string loopThreadName_;
    ThreadInitCallback initCallback_;
    std::exception_ptr initException_;
    void loopFuncs();
    sync::Event loopPointerReady_;
    sync::Event runRequested_;
    sync::Event loopStarted_;
    SmartLock runLock_;
    bool runSignaled_{false};
    std::thread thread_;
};

}  // namespace trantor
