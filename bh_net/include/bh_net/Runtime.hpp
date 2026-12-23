#pragma once

#ifndef BH_DISABLE_GLOBAL_QUEUES
#define BH_DISABLE_GLOBAL_QUEUES
#endif
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <BHCppHPToolKit/Memory/SegmentedObjectPool.hpp>
#include <BHCppHPToolKit/MultiPlatforms/PlatformThread.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <algorithm>
#include <atomic>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <iostream>
#include <memory>
#include <span>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#if defined(__linux__)
#include <sched.h>
#elif defined(_WIN32)
#include <windows.h>
#endif

namespace bh_net {

// Thread role passed to ThreadAffinitySelector so developers can pin specific subsystems to specific CPU cores.
// 线程职责枚举：供 ThreadAffinitySelector 回调识别不同子系统线程，便于自定义绑核策略。
enum class ThreadRole : std::uint8_t {
    MainAccept = 0,  // Main event loop (accept / timers / HTTP/3 QUIC) | 主事件循环（Accept / 定时器 / HTTP/3）
    HttpIo,          // HTTP/1.1, HTTP/2 & WebSocket I/O loop          | HTTP/1.1、HTTP/2 与 WebSocket I/O 线程
    Worker,          // General fallback CoroutinePool worker          | 通用兜底业务协程工作线程
    HttpWorker,      // Dedicated HTTP/1.1+2+3 business worker         | HTTP 专用业务协程工作线程
    WebSocketWorker, // Dedicated WebSocket business worker            | WebSocket 专用业务协程工作线程
    TcpWorker,       // Dedicated Raw TCP business worker              | Raw TCP 专用业务协程工作线程
    UdpWorker,       // Dedicated Raw UDP business worker              | Raw UDP 专用业务协程工作线程
    TcpIo,           // Raw TCP listener I/O loop                      | Raw TCP 独立监听 I/O 线程
    UdpIo,           // Raw UDP listener I/O loop                      | Raw UDP 独立监听 I/O 线程
    BlockingIo       // Dedicated coroutine blocking-I/O helper thread | 协程阻塞 I/O 专用后台线程
};

inline const char* threadRoleName(ThreadRole role) noexcept {
    switch (role) {
        case ThreadRole::MainAccept: return "MainAccept";
        case ThreadRole::HttpIo: return "HttpIo";
        case ThreadRole::Worker: return "Worker";
        case ThreadRole::HttpWorker: return "HttpWorker";
        case ThreadRole::WebSocketWorker: return "WebSocketWorker";
        case ThreadRole::TcpWorker: return "TcpWorker";
        case ThreadRole::UdpWorker: return "UdpWorker";
        case ThreadRole::TcpIo: return "TcpIo";
        case ThreadRole::UdpIo: return "UdpIo";
        case ThreadRole::BlockingIo: return "BlockingIo";
    }
    return "Worker";
}

// Worker dispatch locality policy used when I/O threads submit work to a CoroutinePool.
// I/O 线程向 CoroutinePool 派发任务时的亲和性策略（默认同 Cluster/CCD 优先，再回退同 NUMA、最后全局）。
enum class DispatchLocality : std::uint8_t {
    ClusterPreferred = 0, // Same Cluster(CCD) -> Same NUMA node -> Global overflow (default)
    NumaPreferred = 1,    // Same NUMA node -> Global overflow
    RoundRobin = 2        // Pure global round-robin
};

struct WorkerLoopTopology {
    std::size_t workerIndex = 0;
    int cpuId = -1;
    unsigned clusterId = 0;
    unsigned numaNode = 0;
};

// Optional custom worker dispatch selector: return target workerIndex (< workers.size()),
// or return workers.size() to fall back to the built-in DispatchLocality strategy.
// 可选自定义派发回调：返回目标 workerIndex（< workers.size()）；返回 workers.size() 表示回退内置本地性策略。
using WorkerDispatchSelector = std::function<std::size_t(
    unsigned callerClusterId,
    unsigned callerNumaNode,
    std::span<const WorkerLoopTopology> workers)>;

// Reuse CPUCoreType & CPUCoreInfo directly from BHCppHPToolKit (PlatformThread.hpp).
// 直接复用 BHCppHPToolKit 的 CPUCoreType 与 CPUCoreInfo（不再重复定义）。
using CPUCoreType = multi_platforms::CPUCoreType;
using CPUCoreInfo = multi_platforms::CPUCoreInfo;

struct ThreadAffinityInfo {
    ThreadRole role = ThreadRole::Worker;
    unsigned roleIndex = 0;       // 0-based index within the same role | 同角色内序号（从 0 开始）
    unsigned roleTotal = 1;       // Total threads of this role         | 同角色总线程数
    unsigned totalCpuCount = 1;   // Logical CPU count on this host     | 当前主机逻辑核心总数
    int currentCpu = -1;          // Current OS CPU ID (-1 if unknown)  | 当前所在核心 ID（平台不支持时为 -1）
    std::string_view name;        // Human-readable tag, e.g. Worker#0  | 可读标签，如 "HttpIo#0"、"Worker#2"
};

// Return >= 0 to pin this thread to that logical CPU core; return < 0 to let the OS schedule it freely.
// 返回 >= 0 表示将当前线程绑定到对应逻辑核心；返回 < 0 表示不绑核，交由操作系统自由调度。
using ThreadAffinitySelector =
    std::function<int(const ThreadAffinityInfo& thread, std::span<const CPUCoreInfo> cpus)>;

// Built-in default topology-aware CPU affinity policy used when pinThreadsToCpu=true and no custom selector is set.
// 内置默认绑核策略（当 pinThreadsToCpu=true 且未指定自定义 threadAffinitySelector 时启用）：
// 1. 多 Cluster(CCD) 或单 Cluster >= 6 物理核时启用 Cluster/CCD 拓扑感知策略：
//    - 每个 Cluster 第 0 颗物理核独占给 I/O 线程（其 SMT 虚拟核保持空载，不分配给 Worker）；
//    - 单 Cluster >= 6 物理核时，第 1 颗物理核及 SMT（1C2T）划给 BlockingIo 后台线程；
//    - 其余物理核及对应 SMT 虚拟核按 Cluster 分布给各 Worker 线程；
//    - 3~5 物理核/Cluster 时自适应降级（保留 I/O 独占核 + SMT 空载，BlockingIo 复用尾核）；
// 2. 小核数单 Cluster 设备回退大小核优先策略。
// Topology-derived thread sizing and core-assignment plan.
// 依据 CPU 拓扑自动推导的线程数量与绑核规划（支持多 CCD 及单 Cluster 超多核自动切分）：
// - 单 Cluster 物理核数较多时，按约 1 个 I/O 线程对应 6~8 个 Worker 物理核切分为多个子域；
// - 每个子域第 0 颗物理核独占给 I/O 线程（其 SMT 虚拟核保持空载）；
// - 每个子域第 1 颗物理核及 SMT（1C2T）划给 BlockingIo 后台线程（Worker 多时酌情增加至每核 3~4 线程）；
// - 其余物理核及对应 SMT 虚拟核分配给 Worker 线程。
struct TopologyThreadPlan {
    unsigned ioThreads = 1;
    unsigned workers = 1;
    unsigned blockingIoThreads = 2;
    std::vector<unsigned> ioCpus;
    std::vector<unsigned> blockingCpus;
    std::vector<unsigned> workerCpus;
    std::vector<unsigned> littleCpus;
    bool clusterAware = false;
};

inline TopologyThreadPlan buildTopologyThreadPlan(std::span<const CPUCoreInfo> cpus,
                                                  unsigned workerCoresPerIo = 0) noexcept {
    TopologyThreadPlan plan;
    if (cpus.empty()) return plan;

    struct PhysicalCoreGroup {
        unsigned physicalId = 0;
        CPUCoreType primaryType = CPUCoreType::Unknown;
        unsigned primaryCpu = 0;
        bool hasPrimary = false;
        std::vector<unsigned> smtCpus;
    };
    struct ClusterGroup {
        unsigned clusterId = 0;
        std::vector<PhysicalCoreGroup> cores;
    };

    std::vector<ClusterGroup> clusters;
    for (const auto& c : cpus) {
        auto cit = std::find_if(clusters.begin(), clusters.end(),
                                [&](const ClusterGroup& g) { return g.clusterId == c.clusterId; });
        if (cit == clusters.end()) {
            clusters.push_back(ClusterGroup{c.clusterId, {}});
            cit = std::prev(clusters.end());
        }
        auto pit = std::find_if(cit->cores.begin(), cit->cores.end(),
                                [&](const PhysicalCoreGroup& p) { return p.physicalId == c.physicalCoreId; });
        if (pit == cit->cores.end()) {
            cit->cores.push_back(PhysicalCoreGroup{c.physicalCoreId, c.type, c.index, false, {}});
            pit = std::prev(cit->cores.end());
        }
        if (c.type != CPUCoreType::HyperThread && !pit->hasPrimary) {
            pit->primaryCpu = c.index;
            pit->primaryType = c.type;
            pit->hasPrimary = true;
        } else {
            pit->smtCpus.push_back(c.index);
        }
    }
    for (auto& cluster : clusters) {
        for (auto& core : cluster.cores) {
            if (!core.hasPrimary && !core.smtCpus.empty()) {
                core.primaryCpu = core.smtCpus.front();
                core.smtCpus.erase(core.smtCpus.begin());
                core.hasPrimary = true;
            }
        }
    }

    std::size_t maxPhysPerCluster = 0;
    for (const auto& cl : clusters) {
        maxPhysPerCluster = std::max(maxPhysPerCluster, cl.cores.size());
    }

    const bool useClusterLayout =
        (clusters.size() > 1 && maxPhysPerCluster >= 3) || maxPhysPerCluster >= 6;
    plan.clusterAware = useClusterLayout;

    if (!useClusterLayout) {
        for (const auto& c : cpus) {
            if (c.type == CPUCoreType::HyperThread) continue;
            if (c.type == CPUCoreType::Little) {
                plan.littleCpus.push_back(c.index);
            } else {
                plan.workerCpus.push_back(c.index);
            }
        }
        if (plan.workerCpus.empty()) plan.workerCpus = plan.littleCpus;
        if (plan.workerCpus.empty()) {
            for (const auto& c : cpus) plan.workerCpus.push_back(c.index);
        }
        plan.ioCpus = plan.workerCpus;
        plan.blockingCpus = plan.workerCpus;
        plan.ioThreads = std::max<unsigned>(1u, static_cast<unsigned>(cpus.size()));
        plan.workers = std::max<unsigned>(1u, static_cast<unsigned>(cpus.size()));
        plan.blockingIoThreads = std::max<unsigned>(2u, std::min<unsigned>(4u, plan.workers));
        return plan;
    }

    // Target ~6..8 worker physical cores per I/O thread (+ 1 I/O core = ~7..9 cores/slice).
    // Reserve at most 1 physical core (1C2T) per cluster for BlockingIo (4-8 helper threads).
    const std::size_t targetIoSpan = workerCoresPerIo > 0
        ? (static_cast<std::size_t>(workerCoresPerIo) + 1u)
        : 7u;
    std::size_t blockingPhysCores = 0;

    for (const auto& cl : clusters) {
        if (cl.cores.empty()) continue;
        for (const auto& core : cl.cores) {
            if (core.primaryType == CPUCoreType::Little) {
                plan.littleCpus.push_back(core.primaryCpu);
            }
        }
        const std::size_t physCount = cl.cores.size();
        if (physCount <= 2) {
            plan.ioCpus.push_back(cl.cores[0].primaryCpu);
            for (const auto& core : cl.cores) {
                plan.workerCpus.push_back(core.primaryCpu);
                for (unsigned smt : core.smtCpus) plan.workerCpus.push_back(smt);
            }
            plan.blockingCpus.push_back(cl.cores.back().smtCpus.empty()
                                            ? cl.cores.back().primaryCpu
                                            : cl.cores.back().smtCpus.front());
            ++blockingPhysCores;
            continue;
        }

        if (physCount < 6) {
            plan.ioCpus.push_back(cl.cores[0].primaryCpu);
            const auto& tail = cl.cores.back();
            plan.blockingCpus.push_back(tail.smtCpus.empty() ? tail.primaryCpu : tail.smtCpus.front());
            ++blockingPhysCores;
            for (std::size_t i = 1; i < physCount; ++i) {
                plan.workerCpus.push_back(cl.cores[i].primaryCpu);
                for (unsigned smt : cl.cores[i].smtCpus) plan.workerCpus.push_back(smt);
            }
            continue;
        }

        // >= 6 physical cores in this cluster:
        // - Core 1 (+ SMT siblings): at most 1 dedicated physical core (1C2T) per cluster for BlockingIo.
        // - Remaining (physCount - 1) physical cores are partitioned into I/O slices so each I/O thread
        //   serves ~6..8 worker physical cores (with each I/O core's SMT siblings kept idle).
        plan.blockingCpus.push_back(cl.cores[1].primaryCpu);
        for (unsigned smt : cl.cores[1].smtCpus) {
            plan.blockingCpus.push_back(smt);
        }
        ++blockingPhysCores;

        std::vector<std::size_t> remaining;
        remaining.reserve(physCount - 1u);
        remaining.push_back(0);
        for (std::size_t i = 2; i < physCount; ++i) remaining.push_back(i);

        const std::size_t remCount = remaining.size();
        const std::size_t groups = std::max<std::size_t>(
            1u, (remCount + targetIoSpan / 2u) / targetIoSpan);
        const std::size_t baseSize = remCount / groups;
        const std::size_t extra = remCount % groups;
        std::size_t cursor = 0;
        for (std::size_t g = 0; g < groups; ++g) {
            const std::size_t groupSize = baseSize + (g < extra ? 1u : 0u);
            const std::size_t begin = cursor;
            const std::size_t end = cursor + groupSize;
            cursor = end;

            // First core of this slice: dedicated I/O thread (SMT siblings intentionally left idle).
            plan.ioCpus.push_back(cl.cores[remaining[begin]].primaryCpu);

            // Remaining cores of this slice (+ SMT siblings): Workers.
            for (std::size_t i = begin + 1; i < end; ++i) {
                const auto& core = cl.cores[remaining[i]];
                plan.workerCpus.push_back(core.primaryCpu);
                for (unsigned smt : core.smtCpus) plan.workerCpus.push_back(smt);
            }
        }
    }

    plan.ioThreads = std::max<unsigned>(1u, static_cast<unsigned>(plan.ioCpus.size()));
    plan.workers = std::max<unsigned>(1u, static_cast<unsigned>(plan.workerCpus.size()));
    const std::size_t bCores = std::max<std::size_t>(1u, blockingPhysCores);
    // 4..8 BlockingIo threads per dedicated physical core (1C2T), scaling with worker count.
    const std::size_t workersPerBlockingCore = plan.workers / bCores;
    const std::size_t threadsPerBlockingCore =
        workersPerBlockingCore >= 32u ? 8u : (workersPerBlockingCore >= 20u ? 6u : 4u);
    plan.blockingIoThreads = std::max<unsigned>(
        4u, static_cast<unsigned>(bCores * threadsPerBlockingCore));
    return plan;
}

inline int defaultThreadAffinity(const ThreadAffinityInfo& info,
                                 std::span<const CPUCoreInfo> cpus,
                                 unsigned workerCoresPerIo = 0) noexcept {
    if (cpus.empty()) return -1;
    const auto plan = buildTopologyThreadPlan(cpus, workerCoresPerIo);

    if (plan.clusterAware) {
        if (info.role == ThreadRole::MainAccept) {
            if (!plan.littleCpus.empty()) return static_cast<int>(plan.littleCpus[0]);
            if (!plan.ioCpus.empty()) return static_cast<int>(plan.ioCpus[0]);
        }
        if (info.role == ThreadRole::HttpIo || info.role == ThreadRole::TcpIo ||
            info.role == ThreadRole::UdpIo) {
            if (!plan.ioCpus.empty()) {
                return static_cast<int>(plan.ioCpus[info.roleIndex % plan.ioCpus.size()]);
            }
        }
        if (info.role == ThreadRole::BlockingIo) {
            if (!plan.blockingCpus.empty()) {
                return static_cast<int>(plan.blockingCpus[info.roleIndex % plan.blockingCpus.size()]);
            }
        }
        if (!plan.workerCpus.empty()) {
            return static_cast<int>(plan.workerCpus[info.roleIndex % plan.workerCpus.size()]);
        }
    }

    if (info.role == ThreadRole::MainAccept && !plan.littleCpus.empty()) {
        return static_cast<int>(plan.littleCpus[0]);
    }
    const auto& pool = !plan.workerCpus.empty() ? plan.workerCpus : plan.littleCpus;
    if (pool.empty()) {
        return static_cast<int>(cpus[info.roleIndex % cpus.size()].index);
    }
    const unsigned roleOffset = static_cast<unsigned>(info.role);
    return static_cast<int>(pool[(roleOffset + info.roleIndex) % pool.size()]);
}

inline int currentCpuId() noexcept {
    return multi_platforms::getCurrentCPUIndex();
}

class EventLoop;

// Coroutine task owned and resumed exclusively on its assigned EventLoop thread.
class Task {
public:
    struct promise_type {
        std::exception_ptr error;

        static void* operator new(std::size_t size) {
            return ::operator new(size);
        }

        static void operator delete(void* ptr, std::size_t) noexcept {
            ::operator delete(ptr);
        }

        Task get_return_object() noexcept {
            return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { error = std::current_exception(); }
    };

    using Handle = std::coroutine_handle<promise_type>;

    explicit Task(Handle handle) : handle_(handle) {}
    Task(Task&& other) noexcept : handle_(std::exchange(other.handle_, {})) {}
    Task& operator=(Task&&) = delete;
    Task(const Task&) = delete;

    ~Task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    bool valid() const noexcept { return static_cast<bool>(handle_); }
    Handle release() noexcept { return std::exchange(handle_, {}); }

private:
    Handle handle_;
};

// Single-threaded bounded coroutine event loop with optional CPU affinity pinning.
class EventLoop {
public:
    EventLoop(unsigned cpu, std::size_t maxPending = 4096, bool pinToCpu = true,
              ThreadAffinitySelector selector = nullptr,
              unsigned roleIndex = 0, unsigned roleTotal = 1, unsigned totalCpus = 1,
              ThreadRole role = ThreadRole::Worker,
              unsigned workerCoresPerIo = 0)
        : maxPending_(maxPending),
          queue_(BlockMemPool::global(), maxPending) {
        const auto& topo = multi_platforms::getCPUCoreInfos();
        int targetCpu = -1;
        if (selector) {
            const std::string label = std::string(threadRoleName(role)) + "#" + std::to_string(roleIndex);
            ThreadAffinityInfo info{role, roleIndex, roleTotal, totalCpus,
                                    currentCpuId(), label};
            targetCpu = selector(info, topo);
        } else if (pinToCpu) {
            const std::string label = std::string(threadRoleName(role)) + "#" + std::to_string(roleIndex);
            ThreadAffinityInfo info{role, roleIndex, roleTotal, totalCpus,
                                    currentCpuId(), label};
            targetCpu = defaultThreadAffinity(info, topo, workerCoresPerIo);
            if (targetCpu < 0) targetCpu = static_cast<int>(cpu);
        }
        boundCpu_ = targetCpu;
        if (targetCpu >= 0) {
            boundClusterId_ = multi_platforms::getCPUClusterId(static_cast<unsigned>(targetCpu));
            boundNumaNode_ = multi_platforms::getCPUNumaNode(static_cast<unsigned>(targetCpu));
        }
        worker_ = std::thread([this, targetCpu] {
            if (targetCpu >= 0) {
                multi_platforms::bindCurrentThreadToCPU(static_cast<unsigned>(targetCpu));
            }
            run();
        });
    }

    int boundCpu() const noexcept { return boundCpu_; }
    unsigned boundClusterId() const noexcept { return boundClusterId_; }
    unsigned boundNumaNode() const noexcept { return boundNumaNode_; }

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;
    ~EventLoop() { stop(); }

    // Fast lock-free pre-check to reject overload before allocating a coroutine frame.
    bool hasCapacity() const noexcept {
        return acceptingAtomic_.load(std::memory_order_relaxed) &&
               pendingAtomic_.load(std::memory_order_relaxed) < maxPending_;
    }

    bool dispatch(Task task) { return tryDispatch(task); }

    bool tryDispatch(Task& task) {
        SmartLock::Guard lock(queueLock_);
        if (!task.valid() || !accepting_ || queue_.empty() || pending_ >= queue_.size()) {
            return false;
        }
        const bool needWake = waiting_;
        enqueue(task.release());
        ++pending_;
        pendingAtomic_.store(pending_, std::memory_order_relaxed);
        if (needWake) {
            waiting_ = false;
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
            lock.unlock();
            wakeEpoch_.notify_one();
        }
        return true;
    }

    // Reserve capacity before invoking factory() to avoid allocating coroutine frames on overload.
    template <typename TaskFactory>
    bool tryDispatchLazy(TaskFactory&& factory) {
        if (!hasCapacity()) {
            return false;
        }
        Task task = factory();
        return tryDispatch(task);
    }

    struct Yield {
        EventLoop& loop;
        bool await_ready() const noexcept { return false; }
        void await_suspend(Task::Handle handle) {
            if (!loop.onThread()) {
                throw std::logic_error("Task cannot yield to another EventLoop");
            }
            loop.requeue(handle);
        }
        void await_resume() const noexcept {}
    };

    Yield yield() noexcept { return Yield{*this}; }
    bool onThread() const noexcept { return current_ == this; }
    static EventLoop* current() noexcept { return current_; }

    // Resume a suspended Task belonging to this EventLoop from any I/O thread.
    // 从任意 I/O 线程唤醒归属于本 EventLoop 的已挂起协程（不重复增加 pending_ 计数）。
    void resume(Task::Handle h) {
        if (!h) return;
        SmartLock::Guard lock(queueLock_);
        const bool needWake = waiting_;
        if (!queue_.empty() && queued_ < queue_.size()) {
            enqueue(h);
        } else {
            // Never silently drop a pending coroutine handle (prevents frame leak and stop() hang).
            overflow_.push_back(h);
        }
        if (needWake) {
            waiting_ = false;
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
            lock.unlock();
            wakeEpoch_.notify_one();
        }
    }

    void stop() noexcept {
        {
            SmartLock::Guard lock(queueLock_);
            accepting_ = false;
            acceptingAtomic_.store(false, std::memory_order_relaxed);
            wakeEpoch_.fetch_add(1, std::memory_order_relaxed);
        }
        wakeEpoch_.notify_one();
        if (worker_.joinable() && !onThread()) {
            worker_.join();
        }
    }

private:
    void requeue(Task::Handle h) {
        SmartLock::Guard lock(queueLock_);
        if (!queue_.empty() && queued_ < queue_.size()) {
            enqueue(h);
        } else {
            overflow_.push_back(h);
        }
    }

    void enqueue(Task::Handle handle) noexcept {
        queue_[(head_ + queued_) % queue_.size()] = handle;
        ++queued_;
    }

    void run() noexcept {
        current_ = this;
        constexpr std::size_t kBatchMax = 32;
        Task::Handle batch[kBatchMax];
        std::size_t completed = 0;
        for (;;) {
            std::size_t count = 0;
            {
                SmartLock::Guard lock(queueLock_);
                waiting_ = false;
                if (completed > 0) {
                    pending_ -= completed;
                    pendingAtomic_.store(pending_, std::memory_order_relaxed);
                    completed = 0;
                }
                if (queued_ == 0 && overflow_.empty()) {
                    if (!accepting_ && pending_ == 0) {
                        return;
                    }
                    waiting_ = true;
                    const auto observed = wakeEpoch_.load(std::memory_order_relaxed);
                    lock.unlock();
                    wakeEpoch_.wait(observed, std::memory_order_relaxed);
                    continue;
                }
                const std::size_t qsize = queue_.size();
                const std::size_t take = std::min(queued_, kBatchMax);
                for (std::size_t i = 0; i < take; ++i) {
                    batch[i] = std::exchange(queue_[head_], Task::Handle{});
                    if (++head_ == qsize) head_ = 0;
                }
                queued_ -= take;
                count = take;
                while (count < kBatchMax && !overflow_.empty()) {
                    batch[count++] = overflow_.back();
                    overflow_.pop_back();
                }
            }

            for (std::size_t i = 0; i < count; ++i) {
                Task::Handle h = batch[i];
                h.resume();
                if (h.done()) {
                    if (h.promise().error) {
                        try {
                            std::rethrow_exception(h.promise().error);
                        } catch (const std::exception& e) {
                            std::cerr << "bh_net::Task: " << e.what() << '\n';
                        } catch (...) {
                            std::cerr << "bh_net::Task: unknown exception\n";
                        }
                    }
                    h.destroy();
                    ++completed;
                }
            }
        }
    }

    const std::size_t maxPending_;
    alignas(64) std::atomic<std::size_t> pendingAtomic_{0};
    std::atomic<bool> acceptingAtomic_{true};
    alignas(64) SmartLock queueLock_;
    std::atomic<std::uint64_t> wakeEpoch_{0};
    PooledVector<Task::Handle> queue_;
    std::vector<Task::Handle> overflow_;
    std::size_t head_ = 0;
    std::size_t queued_ = 0;
    bool accepting_ = true;
    bool waiting_ = false;
    std::size_t pending_ = 0;
    int boundCpu_ = -1;
    unsigned boundClusterId_ = 0;
    unsigned boundNumaNode_ = 0;
    inline static thread_local EventLoop* current_ = nullptr;
    std::thread worker_;
};

template <typename Fn>
inline Task makeTask(Fn job) {
    job();
    co_return;
}

// Round-robin / topology-aware bounded coroutine worker pool with overload pre-check and CPU pinning.
class CoroutinePool {
public:
    CoroutinePool(unsigned workerCount, std::size_t maxPending = 4,
                  bool pinToCpu = true, unsigned firstCpu = 0,
                  ThreadAffinitySelector selector = nullptr,
                  ThreadRole role = ThreadRole::Worker,
                  DispatchLocality locality = DispatchLocality::ClusterPreferred,
                  WorkerDispatchSelector dispatchSelector = nullptr,
                  unsigned workerCoresPerIo = 0)
        : locality_(locality),
          dispatchSelector_(std::move(dispatchSelector)) {
        const unsigned count = std::max(1u, workerCount);
        const unsigned cpus = availableCpuCount();
        loops_.reserve(count);
        workerTopologies_.reserve(count);
        for (unsigned index = 0; index < count; ++index) {
            const unsigned cpu = (firstCpu + index) % cpus;
            loops_.push_back(std::make_unique<EventLoop>(
                cpu, maxPending, pinToCpu, selector, index, count, cpus, role, workerCoresPerIo));
            const auto& loop = *loops_.back();
            const unsigned cid = loop.boundClusterId();
            const unsigned nid = loop.boundNumaNode();
            workerTopologies_.push_back(WorkerLoopTopology{index, loop.boundCpu(), cid, nid});
            if (cid >= workersByCluster_.size()) workersByCluster_.resize(cid + 1);
            workersByCluster_[cid].push_back(index);
            if (nid >= workersByNuma_.size()) workersByNuma_.resize(nid + 1);
            workersByNuma_[nid].push_back(index);
        }
    }

    DispatchLocality dispatchLocality() const noexcept { return locality_; }
    void setDispatchLocality(DispatchLocality locality) noexcept { locality_ = locality; }
    void setWorkerDispatchSelector(WorkerDispatchSelector selector) {
        dispatchSelector_ = std::move(selector);
    }
    std::span<const WorkerLoopTopology> workerTopologies() const noexcept {
        return workerTopologies_;
    }

    // Dispatch to a deterministic worker shard (e.g. conn->id()) to preserve per-connection FIFO order.
    // 按固定分片键（如连接 ID）派发到同一 Worker 线程，保证单连接消息严格 FIFO 保序。
    bool dispatchTo(std::uint64_t shardKey, Task task) {
        if (loops_.empty()) return false;
        return loops_[static_cast<std::size_t>(shardKey % loops_.size())]->tryDispatch(task);
    }

    static unsigned availableCpuCount() noexcept {
        return std::max(1u, multi_platforms::getCPUCount());
    }

    static bool configureHugePages(std::string_view mode) {
        if (mode.empty() || mode == "off") return true;
        if (mode == "2M") return BlockMemPool::enableHugePages(BlockMemPool::HugePageSize::MiB2);
        if (mode == "1G") return BlockMemPool::enableHugePages(BlockMemPool::HugePageSize::GiB1);
        throw std::invalid_argument("Huge pages mode must be off, 2M or 1G");
    }

    bool hasCapacity() const noexcept {
        for (const auto& loop : loops_) {
            if (loop->hasCapacity()) return true;
        }
        return false;
    }

    // Rejects overload before invoking factory() — zero coroutine frame allocation on 503.
    // Prefers workers in the caller's Cluster(CCD), then same NUMA node, then global overflow.
    template <typename TaskFactory>
    bool dispatchLazy(TaskFactory&& factory) {
        const auto start = next_.fetch_add(1, std::memory_order_relaxed);
        const auto count = loops_.size();
        const std::size_t candidate = selectCandidateWorker(start);
        if (candidate == count) {
            return false;
        }
        Task task = factory();
        if (loops_[candidate]->tryDispatch(task)) {
            return true;
        }
        // Fallback retry: same cluster -> same NUMA -> global.
        return tryDispatchWithLocality(task, start, candidate);
    }

    template <typename Fn,
              std::enable_if_t<!std::is_same_v<std::decay_t<Fn>, Task> &&
                                   !std::is_same_v<std::decay_t<Fn>, std::function<void()>>,
                               int> = 0>
    bool dispatch(Fn&& job) {
        return dispatchLazy([job = std::forward<Fn>(job)]() mutable {
            return makeTask(std::move(job));
        });
    }

    bool dispatch(std::function<void()> job) {
        return dispatchLazy([job = std::move(job)]() mutable {
            return makeTask(std::move(job));
        });
    }

    bool dispatch(Task task) {
        const auto start = next_.fetch_add(1, std::memory_order_relaxed);
        return tryDispatchWithLocality(task, start, loops_.size());
    }

    void stop() noexcept {
        for (auto& loop : loops_) {
            loop->stop();
        }
    }

    bool onWorkerThread() const noexcept {
        for (const auto& loop : loops_) if (loop->onThread()) return true;
        return false;
    }

    std::size_t workerCount() const noexcept { return loops_.size(); }

private:
    std::size_t pickInBucket(const std::vector<std::size_t>& bucket, std::size_t start) const noexcept {
        const std::size_t n = bucket.size();
        for (std::size_t i = 0; i < n; ++i) {
            const std::size_t slot = bucket[(start + i) % n];
            if (loops_[slot]->hasCapacity()) return slot;
        }
        return loops_.size();
    }

    bool tryInBucket(const std::vector<std::size_t>& bucket, std::size_t start,
                     Task& task, std::size_t skipSlot) {
        const std::size_t n = bucket.size();
        for (std::size_t i = 0; i < n; ++i) {
            const std::size_t slot = bucket[(start + i) % n];
            if (slot == skipSlot) continue;
            if (loops_[slot]->tryDispatch(task)) return true;
        }
        return false;
    }

    std::size_t selectCandidateWorker(std::size_t start) const {
        const std::size_t count = loops_.size();
        if (count == 0) return 0;

        if (dispatchSelector_) {
            const unsigned callerCluster = multi_platforms::getCurrentCPUClusterId();
            const unsigned callerNuma = multi_platforms::getCurrentCPUNumaNode();
            const std::size_t chosen = dispatchSelector_(callerCluster, callerNuma, workerTopologies_);
            if (chosen < count && loops_[chosen]->hasCapacity()) {
                return chosen;
            }
        }

        if (locality_ == DispatchLocality::ClusterPreferred) {
            const unsigned callerCluster = multi_platforms::getCurrentCPUClusterId();
            if (callerCluster < workersByCluster_.size() && !workersByCluster_[callerCluster].empty()) {
                const std::size_t slot = pickInBucket(workersByCluster_[callerCluster], start);
                if (slot < count) return slot;
            }
        }
        if (locality_ == DispatchLocality::ClusterPreferred ||
            locality_ == DispatchLocality::NumaPreferred) {
            const unsigned callerNuma = multi_platforms::getCurrentCPUNumaNode();
            if (callerNuma < workersByNuma_.size() && !workersByNuma_[callerNuma].empty()) {
                const std::size_t slot = pickInBucket(workersByNuma_[callerNuma], start);
                if (slot < count) return slot;
            }
        }

        for (std::size_t index = 0; index < count; ++index) {
            const auto slot = (start + index) % count;
            if (loops_[slot]->hasCapacity()) return slot;
        }
        return count;
    }

    bool tryDispatchWithLocality(Task& task, std::size_t start, std::size_t skipSlot) {
        const std::size_t count = loops_.size();
        if (count == 0) return false;

        if (dispatchSelector_) {
            const unsigned callerCluster = multi_platforms::getCurrentCPUClusterId();
            const unsigned callerNuma = multi_platforms::getCurrentCPUNumaNode();
            const std::size_t chosen = dispatchSelector_(callerCluster, callerNuma, workerTopologies_);
            if (chosen < count && chosen != skipSlot && loops_[chosen]->tryDispatch(task)) {
                return true;
            }
        }

        if (locality_ == DispatchLocality::ClusterPreferred) {
            const unsigned callerCluster = multi_platforms::getCurrentCPUClusterId();
            if (callerCluster < workersByCluster_.size() && !workersByCluster_[callerCluster].empty()) {
                if (tryInBucket(workersByCluster_[callerCluster], start, task, skipSlot)) return true;
            }
        }
        if (locality_ == DispatchLocality::ClusterPreferred ||
            locality_ == DispatchLocality::NumaPreferred) {
            const unsigned callerNuma = multi_platforms::getCurrentCPUNumaNode();
            if (callerNuma < workersByNuma_.size() && !workersByNuma_[callerNuma].empty()) {
                if (tryInBucket(workersByNuma_[callerNuma], start, task, skipSlot)) return true;
            }
        }

        for (std::size_t index = 0; index < count; ++index) {
            const auto slot = (start + index) % count;
            if (slot == skipSlot) continue;
            if (loops_[slot]->tryDispatch(task)) return true;
        }
        return false;
    }

    std::vector<std::unique_ptr<EventLoop>> loops_;
    std::vector<WorkerLoopTopology> workerTopologies_;
    std::vector<std::vector<std::size_t>> workersByCluster_;
    std::vector<std::vector<std::size_t>> workersByNuma_;
    DispatchLocality locality_ = DispatchLocality::ClusterPreferred;
    WorkerDispatchSelector dispatchSelector_;
    std::atomic<std::size_t> next_{0};
};

}  // namespace bh_net
