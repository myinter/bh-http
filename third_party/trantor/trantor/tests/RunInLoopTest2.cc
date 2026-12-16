#include <trantor/net/EventLoopThread.h>
#include <trantor/utils/SmartSync.h>
#include <iostream>
#include <atomic>
#ifndef _WIN32
#include <unistd.h>
#endif

int main()
{
    // Local variable to be used within the loopThread
    uint64_t counter = 0;
    trantor::sync::Event done;
    trantor::EventLoopThread loopThread;

    auto loop = loopThread.getLoop();
    loop->runInLoop([&counter, &done, loop]() {
        for (int i = 0; i < 10000; ++i)
        {
            loop->queueInLoop([&counter, &done]() {
                ++counter;
                if (counter == 110000)
                    done.set();
            });
        }
    });
    for (int i = 0; i < 10; ++i)
    {
        std::thread([&counter, loop, &done]() {
            for (int i = 0; i < 10000; ++i)
            {
                loop->runInLoop([&counter, &done]() {
                    ++counter;
                    if (counter == 110000)
                        done.set();
                });
            }
        }).detach();
    }
    loopThread.run();
    done.wait();
    std::cout << "counter=" << counter << std::endl;
}
