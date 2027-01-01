/**
 *
 *  @file EventLoopThread.cc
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

#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <trantor/net/EventLoopThread.h>
#include <trantor/utils/Logger.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif

using namespace trantor;
EventLoopThread::EventLoopThread(const std::string &threadName,
                                 ThreadInitCallback initCallback)
    : loopThreadName_(threadName),
      initCallback_(std::move(initCallback)),
      thread_([this]() { loopFuncs(); })
{
    loopPointerReady_.wait();
    if (initException_)
    {
        if (thread_.joinable())
            thread_.join();
        std::rethrow_exception(initException_);
    }
    // Convert shared_ptr to weak_ptr
    loop_ = loopPointer_;
    loopPointer_.reset();
}

EventLoopThread::~EventLoopThread()
{
    run();
    auto loop = loop_.lock();
    if (loop)
    {
        loop->quit();
    }
    if (thread_.joinable())
    {
        if (std::this_thread::get_id() == thread_.get_id())
        {
            thread_.detach();
            return;
        }
        thread_.join();
    }
}

void EventLoopThread::wait()
{
    thread_.join();
}

void EventLoopThread::loopFuncs()
{
#ifdef __linux__
    ::prctl(PR_SET_NAME, loopThreadName_.c_str());
#endif
    if (initCallback_)
    {
        try
        {
            initCallback_();
        }
        catch (...)
        {
            initException_ = std::current_exception();
            loopPointerReady_.set();
            return;
        }
    }
    thread_local static std::shared_ptr<EventLoop> loop =
        make_segmented_shared<EventLoop>();
    loop->queueInLoop([this]() { loopStarted_.set(); });
    loopPointer_ = loop;
    loopPointerReady_.set();
    runRequested_.wait();
    loop->loop();
}

void EventLoopThread::run()
{
    bool signalRun = false;
    {
        SmartLock::Guard guard(runLock_);
        if (!runSignaled_)
        {
            runSignaled_ = true;
            signalRun = true;
        }
    }
    if (signalRun)
    {
        runRequested_.set();
    }
    // Make sure the event loop loops before returning.
    loopStarted_.wait();
}
