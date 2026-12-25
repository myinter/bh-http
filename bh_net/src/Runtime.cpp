#include "bh_net/Runtime.hpp"

#include <cerrno>
#include <set>
#include <system_error>

namespace bh_net {
namespace detail {
unsigned runtimeAbiVersion() noexcept { return 1; }

std::vector<CPUCoreInfo> restrictTopology(std::span<const CPUCoreInfo> hardware,
                                          std::span<const unsigned> allowed) {
    if (allowed.empty()) throw std::runtime_error("Empty CPU affinity mask");
    std::set<unsigned> remaining(allowed.begin(), allowed.end());
    std::vector<CPUCoreInfo> result;
    result.reserve(remaining.size());
    using Core = std::pair<unsigned, unsigned>;
    std::set<Core> primaries;
    for (const auto& cpu : hardware) {
        if (!remaining.erase(cpu.index)) continue;
        result.push_back(cpu);
        if (cpu.type != CPUCoreType::HyperThread)
            primaries.emplace(cpu.clusterId, cpu.physicalCoreId);
    }
    if (!remaining.empty())
        throw std::runtime_error("Missing topology for allowed CPU " + std::to_string(*remaining.begin()));
    // A cpuset may expose only SMT siblings. Keep their physical identity,
    // promoting exactly one of them when the usual primary is unavailable.
    for (auto& cpu : result) {
        if (cpu.type == CPUCoreType::HyperThread &&
            primaries.emplace(cpu.clusterId, cpu.physicalCoreId).second)
            cpu.type = CPUCoreType::Unknown;
    }
    return result;
}

#ifdef __linux__
namespace {
struct FreeCpuSet {
    void operator()(cpu_set_t* mask) const noexcept { CPU_FREE(mask); }
};

struct CpuMask {
    std::size_t bytes;
    std::unique_ptr<cpu_set_t, FreeCpuSet> bits;

    explicit CpuMask(std::size_t capacity)
        : bytes(CPU_ALLOC_SIZE(capacity)), bits(CPU_ALLOC(capacity)) {
        if (!bits) throw std::bad_alloc();
        CPU_ZERO_S(bytes, bits.get());
    }
};

CpuMask readMask() {
    // The kernel sizes this mask for possible CPUs, even when taskset
    // or a container permits just one of them.
    for (std::size_t capacity = CPU_SETSIZE;; capacity *= 2) {
        CpuMask mask(capacity);
        if (::sched_getaffinity(0, mask.bytes, mask.bits.get()) == 0) return mask;
        const int error = errno;
        if (error != EINVAL || capacity > static_cast<std::size_t>(std::numeric_limits<int>::max()) / 2)
            throw std::system_error(error, std::generic_category(), "sched_getaffinity");
    }
}
}  // namespace

std::vector<unsigned> linuxAllowedCpuIds() {
    const auto mask = readMask();
    std::vector<unsigned> ids;
    for (std::size_t i = 0; i < mask.bytes * 8; ++i)
        if (CPU_ISSET_S(i, mask.bytes, mask.bits.get())) ids.push_back(static_cast<unsigned>(i));
    return ids;
}

void pinLinuxThread(unsigned target) {
    auto mask = readMask();
    if (target >= mask.bytes * 8) throw std::runtime_error("CPU ID exceeds kernel affinity mask");
    CPU_ZERO_S(mask.bytes, mask.bits.get());
    CPU_SET_S(target, mask.bytes, mask.bits.get());
    if (::sched_setaffinity(0, mask.bytes, mask.bits.get()) != 0)
        throw std::system_error(errno, std::generic_category(), "sched_setaffinity");
    const auto actual = readMask();
    if (CPU_COUNT_S(actual.bytes, actual.bits.get()) != 1 ||
        !CPU_ISSET_S(target, actual.bytes, actual.bits.get()) ||
        ::sched_getcpu() != static_cast<int>(target))
        throw std::runtime_error("Effective CPU mask does not match requested CPU " + std::to_string(target));
}
#endif

}  // namespace detail
}  // namespace bh_net
