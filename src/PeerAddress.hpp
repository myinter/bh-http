#pragma once

#include <BHCppHPToolKit/HPContainer/PooledString.hpp>
#include <trantor/net/InetAddress.h>
#include <array>

namespace bh_http::detail {

inline PooledString peerIp(const trantor::InetAddress& address, BlockMemPool& pool) {
    std::array<char, INET6_ADDRSTRLEN> text{};
    const auto* socket = address.getSockAddr();
    if (address.family() == AF_INET) {
        const auto* ipv4 = reinterpret_cast<const sockaddr_in*>(socket);
        ::inet_ntop(AF_INET, &ipv4->sin_addr, text.data(), text.size());
    } else if (address.family() == AF_INET6) {
        const auto* ipv6 = reinterpret_cast<const sockaddr_in6*>(socket);
        ::inet_ntop(AF_INET6, &ipv6->sin6_addr, text.data(), text.size());
    }
    return PooledString(text.data(), pool);
}

}  // namespace bh_http::detail
