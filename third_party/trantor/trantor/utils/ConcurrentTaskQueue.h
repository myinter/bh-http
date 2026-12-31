/**
 *
 *  @file ConcurrentTaskQueue.h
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
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/HPContainer/PooledDeque.hpp>
#include <trantor/utils/PooledFunc.h>


#include <trantor/utils/SmartSync.h>
#include <trantor/utils/TaskQueue.h>
#include <trantor/exports.h>
#include <atomic>
#include <list>
#include <memory>
#include <queue>
#include <string>
#include <thread>
#include <vector>

namespace trantor
{
/**
 * @brief This class implements a task queue running in parallel. Basically this
 * can be called a threads pool.
 *
 */
class TRANTOR_EXPORT ConcurrentTaskQueue : public TaskQueue
{
  public:
    /**
     * @brief Construct a new concurrent task queue instance.
     *
     * @param threadNum The number of threads in the queue.
     * @param name The name of the queue.
     */
    ConcurrentTaskQueue(size_t threadNum, const std::string &name);

    /**
     * @brief Run a task in the queue.
     *
     * @param task
     */
    virtual void runTaskInQueue(const std::function<void()> &task);
    virtual void runTaskInQueue(std::function<void()> &&task);
    void runPooledTask(PooledFunc task);

    /**
     * @brief Get the name of the queue.
     *
     * @return std::string
     */
    virtual std::string getName() const
    {
        return queueName_;
    };

    /**
     * @brief Get the number of tasks to be executed in the queue.
     *
     * @return size_t
     */
    size_t getTaskCount();

    /**
     * @brief Stop all threads in the queue.
     *
     */
    void stop();

    ~ConcurrentTaskQueue();

  private:
    size_t queueCount_;
    std::string queueName_;

    PooledDeque<PooledFunc> taskQueue_;
    PooledVector<std::thread> threads_{BlockMemPool::global()};

    SmartLock taskMutex_;
    std::atomic<unsigned long long> wakeEpoch_{0};
    std::atomic_bool stop_;
    void queueFunc(int queueNum);
};

}  // namespace trantor
