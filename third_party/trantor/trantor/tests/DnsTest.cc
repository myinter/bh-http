#include <trantor/net/Resolver.h>
#include <iostream>

void dns(const std::shared_ptr<trantor::Resolver>& resolver)
{
    const auto now = trantor::Date::now();
    for (const auto* hostname : {"www.baidu.com", "www.google.com",
                                 "www.sina.com", "www.xjfisfjaskfeiakdjfg.com",
                                 "localhost"})
    {
        resolver->resolve(hostname, [now, hostname](const trantor::Resolver::PooledResults& addresses) {
            const auto elapsed = trantor::Date::now().microSecondsSinceEpoch() -
                                 now.microSecondsSinceEpoch();
            if (addresses.empty())
                std::cout << hostname << ": no addresses" << std::endl;
            for (const auto& address : addresses)
                std::cout << hostname << ": " << address.toIp() << " "
                          << elapsed / 1000 << "ms" << std::endl;
        });
    }
}

int main()
{
    trantor::EventLoop loop;
    auto resolver = trantor::Resolver::newResolver(&loop);
    dns(resolver);
    loop.runAfter(1.0, [resolver]() { dns(resolver); });
    loop.loop();
}
