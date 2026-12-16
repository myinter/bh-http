#include <trantor/utils/SerialTaskQueue.h>
#include <trantor/utils/SmartSync.h>
#include <iostream>
#include <atomic>
#ifndef _WIN32
#include <unistd.h>
#endif

int main()
{
    std::atomic<uint64_t> counter;
    counter = 0;
    trantor::sync::Event done;
    trantor::SerialTaskQueue queue("");
    queue.runTaskInQueue([&counter, &done, &queue]() {
        for (int i = 0; i < 10000; ++i)
        {
            queue.runTaskInQueue([&counter, &done]() {
                ++counter;
                if (counter.load() == 110000)
                    done.set();
            });
        }
    });
    for (int i = 0; i < 10; ++i)
    {
        std::thread([&counter, &queue, &done]() {
            for (int i = 0; i < 10000; ++i)
            {
                queue.runTaskInQueue([&counter, &done]() {
                    ++counter;
                    if (counter.load() == 110000)
                        done.set();
                });
            }
        }).detach();
    }

    done.wait();
    std::cout << "counter=" << counter.load() << std::endl;
}