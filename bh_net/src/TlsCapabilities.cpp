#include <bh_net/TlsCapabilities.hpp>
#ifdef __linux__
#include <linux/ethtool.h>
#include <linux/rtnetlink.h>
#include <linux/sockios.h>
#include <net/if.h>
#include <netinet/in.h>
#include <sys/ioctl.h>
#include <unistd.h>
#include "KtlsMissCache.hpp"
#include <memory>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>

namespace {
struct Socket {
    int fd;
    ~Socket() { if (fd >= 0) ::close(fd); }
};

// Resolve each flow independently. A wildcard listener can serve several NICs.
unsigned route(int fd) {
    sockaddr_storage local{}, peer{};
    socklen_t len = sizeof(local);
    if (getsockname(fd, reinterpret_cast<sockaddr*>(&local), &len)) return 0;
    len = sizeof(peer);
    if (getpeername(fd, reinterpret_cast<sockaddr*>(&peer), &len) ||
        local.ss_family != peer.ss_family) return 0;
    struct Request {
        nlmsghdr hdr;
        rtmsg route;
        unsigned char attrs[256];
    } req{};
    req.hdr.nlmsg_len = NLMSG_LENGTH(sizeof(rtmsg));
    req.hdr.nlmsg_type = RTM_GETROUTE;
    req.hdr.nlmsg_flags = NLM_F_REQUEST;
    auto add = [&](int type, const void *data, size_t size) {
        auto *a = reinterpret_cast<rtattr*>(reinterpret_cast<char*>(&req) + NLMSG_ALIGN(req.hdr.nlmsg_len));
        a->rta_type = type;
        a->rta_len = RTA_LENGTH(size);
        memcpy(RTA_DATA(a), data, size);
        req.hdr.nlmsg_len += RTA_SPACE(size);
    };
    auto endpoints = [&](int family, const auto &src, const auto &dst, uint16_t sp, uint16_t dp) {
        req.route.rtm_family = family;
        req.route.rtm_src_len = req.route.rtm_dst_len = sizeof(src)*8;
        add(RTA_SRC, &src, sizeof(src));
        add(RTA_DST, &dst, sizeof(dst));
        unsigned char proto = IPPROTO_TCP;
        add(RTA_IP_PROTO, &proto, sizeof(proto));
        add(RTA_SPORT, &sp, sizeof(sp));
        add(RTA_DPORT, &dp, sizeof(dp));
    };
    if (local.ss_family == AF_INET) {
        auto &s = reinterpret_cast<sockaddr_in&>(local), &d = reinterpret_cast<sockaddr_in&>(peer);
        endpoints(AF_INET, s.sin_addr, d.sin_addr, s.sin_port, d.sin_port);
    } else if (local.ss_family == AF_INET6) {
        auto &s = reinterpret_cast<sockaddr_in6&>(local), &d = reinterpret_cast<sockaddr_in6&>(peer);
        if (IN6_IS_ADDR_V4MAPPED(&s.sin6_addr) && IN6_IS_ADDR_V4MAPPED(&d.sin6_addr)) {
            in_addr a{}, b{};
            memcpy(&a, s.sin6_addr.s6_addr+12, 4);
            memcpy(&b, d.sin6_addr.s6_addr+12, 4);
            endpoints(AF_INET, a, b, s.sin6_port, d.sin6_port);
        } else {
            endpoints(AF_INET6, s.sin6_addr, d.sin6_addr, s.sin6_port, d.sin6_port);
            if (d.sin6_scope_id) add(RTA_OIF, &d.sin6_scope_id, sizeof(unsigned));
        }
    } else return 0;
    unsigned mark = 0;
    len = sizeof(mark);
    if (getsockopt(fd, SOL_SOCKET, SO_MARK, &mark, &len) || len != sizeof(mark)) return 0;
    if (mark)
        add(RTA_MARK, &mark, sizeof(mark));
    char device[IF_NAMESIZE]{};
    len = sizeof(device);
    if (getsockopt(fd, SOL_SOCKET, SO_BINDTODEVICE, device, &len)) return 0;
    if (len) {
        unsigned index = if_nametoindex(device);
        if (!index) return 0;
        add(RTA_OIF, &index, sizeof(index));
    }
    Socket nl{socket(AF_NETLINK, SOCK_RAW|SOCK_CLOEXEC|SOCK_NONBLOCK, NETLINK_ROUTE)};
    sockaddr_nl kernel{};
    kernel.nl_family = AF_NETLINK;
    if (nl.fd < 0 || sendto(nl.fd, &req, req.hdr.nlmsg_len, 0,
        reinterpret_cast<sockaddr*>(&kernel), sizeof(kernel)) < 0) return 0;
    alignas(nlmsghdr) char reply[8192];
    int n = recv(nl.fd, reply, sizeof(reply), 0);
    auto *h = reinterpret_cast<nlmsghdr*>(reply);
    if (n < int(NLMSG_LENGTH(sizeof(rtmsg))) || h->nlmsg_len > static_cast<unsigned>(n) ||
        h->nlmsg_type != RTM_NEWROUTE || h->nlmsg_len < NLMSG_LENGTH(sizeof(rtmsg))) return 0;
    auto *r = static_cast<rtmsg*>(NLMSG_DATA(h));
    if (r->rtm_type != RTN_UNICAST) return 0;
    int left = RTM_PAYLOAD(h);
    for (auto *a = RTM_RTA(r); RTA_OK(a,left); a = RTA_NEXT(a,left)) {
        if (a->rta_type == RTA_OIF && RTA_PAYLOAD(a) == sizeof(unsigned)) {
            unsigned index;
            memcpy(&index, RTA_DATA(a), sizeof(index));
            return index;
        }
    }
    return 0;
}
}
namespace bh_net {
TlsDeviceCapabilities TlsCapabilities::detectInterface(std::string_view name) {
    TlsDeviceCapabilities out;
    if (name.empty() || name.size() >= IF_NAMESIZE || name.find('\0') != name.npos) return out;
    out.interfaceName = name;
    Socket sock{socket(AF_INET, SOCK_DGRAM|SOCK_CLOEXEC, 0)};
    ifreq req{};
    memcpy(req.ifr_name, name.data(), name.size());
    auto query = [&](void *data) {
        req.ifr_data = static_cast<char*>(data);
        return ioctl(sock.fd, SIOCETHTOOL, &req) == 0;
    };
    alignas(ethtool_sset_info) unsigned char buf[sizeof(ethtool_sset_info)+4]{};
    auto *info = reinterpret_cast<ethtool_sset_info*>(buf);
    info->cmd = ETHTOOL_GSSET_INFO;
    info->sset_mask = 1ULL << ETH_SS_FEATURES;
    if (!query(info) || !info->sset_mask) return out;
    unsigned count = info->data[0], blocks = (count+31)/32;
    if (!count || count > 4096) return out;
    // Kernel buffers require the alignment of their header types.
    static_assert(alignof(ethtool_gstrings) <= alignof(std::uint32_t));
    static_assert(alignof(ethtool_gfeatures) <= alignof(std::uint32_t));
    const auto words = [](std::size_t bytes) { return (bytes + sizeof(std::uint32_t) - 1) / sizeof(std::uint32_t); };
    PooledVector<std::uint32_t> names(BlockMemPool::threadLocal(), words(sizeof(ethtool_gstrings)+count*ETH_GSTRING_LEN));
    auto *strings = reinterpret_cast<ethtool_gstrings*>(names.data());
    strings->cmd = ETHTOOL_GSTRINGS;
    strings->string_set = ETH_SS_FEATURES;
    strings->len = count;
    PooledVector<std::uint32_t> flags(BlockMemPool::threadLocal(), words(sizeof(ethtool_gfeatures)+blocks*sizeof(ethtool_get_features_block)));
    auto *features = reinterpret_cast<ethtool_gfeatures*>(flags.data());
    features->cmd = ETHTOOL_GFEATURES;
    features->size = blocks;
    if (!query(strings) || strings->len != count || !query(features) || features->size != blocks) return out;
    out.known = true;
    for (unsigned i=0; i<count; ++i) {
        auto *p = reinterpret_cast<char*>(strings->data+i*ETH_GSTRING_LEN);
        std::string_view key(p, strnlen(p,ETH_GSTRING_LEN));
        auto &b = features->features[i/32];
        unsigned mask = 1u << (i%32);
        if (key == "tls-hw-tx-offload") {
            out.txSupported = (b.available | b.active) & mask;
            out.txEnabled = b.active & mask;
        } else if (key == "tls-hw-rx-offload") {
            out.rxSupported = (b.available | b.active) & mask;
            out.rxEnabled = b.active & mask;
        }
    }
    return out;
}

static TlsDeviceCapabilities inspectRoute(int fd, unsigned index) {
    if (!index) return {};
    // A positive cached result could survive a feature toggle or ifindex
    // reuse. Query the selected device at handshake time and recheck the
    // route before allowing offload. No work on subsequent HTTP requests.
    char name[IF_NAMESIZE];
    if (!if_indextoname(index, name)) return {};
    auto caps = TlsCapabilities::detectInterface(name);
    if (caps.hardwareEnabled() && (if_nametoindex(name) != index || route(fd) != index))
        return {};
    return caps;
}

TlsDeviceCapabilities TlsCapabilities::detectSocket(int fd) {
    return inspectRoute(fd, route(fd));
}

// Run only after a confirmed miss, at most once per two seconds per loop.
// Do not turn a many-interface host into an unbounded series of ioctls.
static bool noEligibleDevice(unsigned checked) {
    std::unique_ptr<struct if_nameindex, decltype(&if_freenameindex)>
        list(if_nameindex(), if_freenameindex);
    if (!list) return false;
    unsigned inspected = 0;
    for (auto *it = list.get(); it->if_index; ++it) {
        if (it->if_index == checked) continue;
        if (++inspected > 8) return false;
        const auto caps = TlsCapabilities::detectInterface(it->if_name);
        if (!caps.known || caps.eligibleForKtls()) return false;
    }
    return true;
}

bool TlsCapabilities::shouldRequestKtls(int fd) {
    static thread_local detail::KtlsMissCache cache;
    return cache.decide(std::chrono::steady_clock::now(),
                        [fd] { return route(fd); },
                        [fd](unsigned index) { return inspectRoute(fd, index); },
                        noEligibleDevice);
}
}
#else
namespace bh_net {
TlsDeviceCapabilities TlsCapabilities::detectInterface(std::string_view) { return {}; }
TlsDeviceCapabilities TlsCapabilities::detectSocket(int) { return {}; }
bool TlsCapabilities::shouldRequestKtls(int) { return false; }
}
#endif
