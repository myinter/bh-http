/**
 *
 *  ConcurrentTaskQueue.cc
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

#include <trantor/utils/SmartSync.h>
#include <trantor/utils/ConcurrentTaskQueue.h>
#include <trantor/utils/Logger.h>
#include <assert.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
using namespace trantor;
ConcurrentTaskQueue::ConcurrentTaskQueue(size_t threadNum,
                                         const std::string &name)
    : queueCount_(threadNum), queueName_(name), stop_(false)
{
    assert(threadNum > 0);
    for (unsigned int i = 0; i < queueCount_; ++i)
    {
        threads_.push_back(
            std::thread(std::bind(&ConcurrentTaskQueue::queueFunc, this, i)));
    }
}
void ConcurrentTaskQueue::runTaskInQueue(const std::function<void()> &task)
{
    LOG_TRACE << "copy task into queue";
    SmartLock::Guard lock(taskMutex_);
    taskQueue_.push(task);
    wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
    lock.unlock();
    wakeEpoch_.notify_one();
}
void ConcurrentTaskQueue::runTaskInQueue(std::function<void()> &&task)
{
    LOG_TRACE << "move task into queue";
    SmartLock::Guard lock(taskMutex_);
    taskQueue_.push(std::move(task));
    wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
    lock.unlock();
    wakeEpoch_.notify_one();
}
void ConcurrentTaskQueue::queueFunc(int queueNum)
{
    char tmpName[32];
    snprintf(tmpName, sizeof(tmpName), "%s%d", queueName_.c_str(), queueNum);
#ifdef __linux__
    ::prctl(PR_SET_NAME, tmpName);
#endif
    while (!stop_)
    {
        std::function<void()> r;
        {
            SmartLock::Guard lock(taskMutex_);
            if (stop_)
                return;
            if (taskQueue_.empty())
            {
                const auto observed = wakeEpoch_.load(std::memory_order_relaxed);
                lock.unlock();
                wakeEpoch_.wait(observed, std::memory_order_relaxed);
                continue;
            }
            LOG_TRACE << "got a new task!";
            r = std::move(taskQueue_.front());
            taskQueue_.pop();
        }
        r();
    }
}

size_t ConcurrentTaskQueue::getTaskCount()
{
    SmartLock::Guard guard(taskMutex_);
    return taskQueue_.size();
}

void ConcurrentTaskQueue::stop()
{
    {
        SmartLock::Guard lock(taskMutex_);
        if (stop_)
            return;
        stop_ = true;
        wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
    }
    wakeEpoch_.notify_all();
    for (auto &t : threads_)
        t.join();
}
ConcurrentTaskQueue::~ConcurrentTaskQueue()
{
    stop();
}
