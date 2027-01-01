#pragma once

#ifndef BH_DISABLE_GLOBAL_QUEUES
#define BH_DISABLE_GLOBAL_QUEUES
#endif
#include <BHCppHPToolKit/MultiThreadAndMutex/BHLocks.hpp>
#include <BHCppHPToolKit/HPContainer/PooledVector.hpp>
#include <BHCppHPToolKit/HPContainer/PooledArray.hpp>
#include <BHCppHPToolKit/Memory/BlockMemPool.hpp>
#include <BHCppHPToolKit/Memory/PoolThreadContext.hpp>
#include <BHCppHPToolKit/Memory/SegmentedShared.hpp>
#include <BHCppHPToolKit/MultiPlatforms/PlatformThread.hpp>
#include <BHCppHPToolKit/MultiThreadAndMutex/BHSync.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <deque>
#include <limits>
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
#include <sys/resource.h>
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
#include <sys/resource.h>
#elif defined(_WIN32)
#include <windows.h>
#endif

// Default short idle spin iterations before a worker parks. ARM64's YIELD hint is
// much weaker than x86 PAUSE, so use a larger iteration budget on ARM.
#if defined(__aarch64__) || defined(__arm__) || defined(_M_ARM64) || defined(_M_ARM)
#define BH_WORKER_IDLE_SPIN_DEFAULT 300u
#else
#define BH_WORKER_IDLE_SPIN_DEFAULT 120u
#endif

namespace bh_net
{

    // Thread role passed to ThreadAffinitySelector so developers can pin specific subsystems to specific CPU cores.
    // 线程职责枚举：供 ThreadAffinitySelector 回调识别不同子系统线程，便于自定义绑核策略。
    enum class ThreadRole : std::uint8_t
    {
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

    inline const char *threadRoleName(ThreadRole role) noexcept
    {
        switch (role)
        {
        case ThreadRole::MainAccept:
            return "MainAccept";
        case ThreadRole::HttpIo:
            return "HttpIo";
        case ThreadRole::Worker:
            return "Worker";
        case ThreadRole::HttpWorker:
            return "HttpWorker";
        case ThreadRole::WebSocketWorker:
            return "WebSocketWorker";
        case ThreadRole::TcpWorker:
            return "TcpWorker";
        case ThreadRole::UdpWorker:
            return "UdpWorker";
        case ThreadRole::TcpIo:
            return "TcpIo";
        case ThreadRole::UdpIo:
            return "UdpIo";
        case ThreadRole::BlockingIo:
            return "BlockingIo";
        }
        return "Worker";
    }

    // Per-thread scheduling policy applied after CPU pinning for worker threads.
    // Inherit leaves the OS default untouched; Batch/Idle map to Linux SCHED_BATCH/SCHED_IDLE.
    enum class WorkerSchedPolicy : std::uint8_t
    {
        Inherit = 0,
        Other,
        Batch,
        Idle
    };

    struct WorkerStartInfo
    {
        ThreadRole role = ThreadRole::Worker;
        unsigned roleIndex = 0;
        unsigned roleTotal = 1;
        int cpuId = -1;
    };

    using WorkerStartCallback = std::function<void(const WorkerStartInfo &)>;

    inline bool isValidNiceValue(int niceValue) noexcept
    {
        return niceValue >= -20 && niceValue <= 19;
    }

    // Timer coalescing tick (200us): deadlines are rounded up to this grid so timers
    // arriving in the same window share one wakeup. Actual delay is >= requested
    // and at most +tick, avoiding per-deadline wakeups under high timer rates.
    inline constexpr std::chrono::microseconds kTimerCoalesceTick{200};

    inline std::chrono::steady_clock::time_point coalesceTimerDeadline(
        std::chrono::steady_clock::time_point deadline,
        std::chrono::steady_clock::time_point base,
        std::chrono::steady_clock::time_point now) noexcept
    {
        if (deadline <= now)
            return now;
        using namespace std::chrono;
        const auto tickNs = duration_cast<nanoseconds>(kTimerCoalesceTick).count();
        const auto rel = duration_cast<nanoseconds>(deadline - base).count();
        const auto rem = rel % tickNs;
        const auto aligned = rem == 0 ? rel : rel + (tickNs - rem);
        return base + nanoseconds(aligned);
    }

    // Apply a nice value to the calling thread (Linux/BSD/macOS) or map it onto
    // Windows thread priority. Must be called on the target thread after pinning.
    inline bool setCurrentThreadNice(int niceValue) noexcept
    {
        if (niceValue == 0)
            return true;
        if (!isValidNiceValue(niceValue))
            return false;
#if defined(_WIN32)
        int pri = THREAD_PRIORITY_NORMAL;
        if (niceValue <= -10)
            pri = THREAD_PRIORITY_HIGHEST;
        else if (niceValue < 0)
            pri = THREAD_PRIORITY_ABOVE_NORMAL;
        else if (niceValue >= 10)
            pri = THREAD_PRIORITY_LOWEST;
        else
            pri = THREAD_PRIORITY_BELOW_NORMAL;
        return SetThreadPriority(GetCurrentThread(), pri) != 0;
#elif defined(__linux__) || defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
        return ::setpriority(PRIO_PROCESS, 0, niceValue) == 0;
#else
        return false;
#endif
    }

    // Apply a scheduling policy to the calling thread. Only Linux implements
    // Batch/Idle; other platforms accept Inherit/Other as no-ops.
    inline bool applyCurrentThreadSchedPolicy(WorkerSchedPolicy policy) noexcept
    {
        if (policy == WorkerSchedPolicy::Inherit)
            return true;
#if defined(__linux__)
        sched_param param{};
        int linuxPolicy = SCHED_OTHER;
        switch (policy)
        {
        case WorkerSchedPolicy::Other:
            linuxPolicy = SCHED_OTHER;
            break;
        case WorkerSchedPolicy::Batch:
            linuxPolicy = SCHED_BATCH;
            break;
        case WorkerSchedPolicy::Idle:
            linuxPolicy = SCHED_IDLE;
            break;
        default:
            return false;
        }
        return ::sched_setscheduler(0, linuxPolicy, &param) == 0;
#else
        return policy == WorkerSchedPolicy::Other;
#endif
    }

    // Server dispatch is always cluster-local, including sharded and retry paths.
    enum class DispatchLocality : std::uint8_t
    {
        ClusterStrict,
        ClusterPreferred = ClusterStrict, // old spelling, now strict
        NumaPreferred,
        RoundRobin // rejected by CoroutinePool
    };

    struct WorkerLoopTopology
    {
        std::size_t workerIndex = 0;
        int cpuId = -1;
        unsigned clusterId = 0;
        unsigned numaNode = 0;
        bool isHyperThread = false;
    };

    struct WorkerTieredBucket
    {
        PooledVector<std::size_t> primary{BlockMemPool::global()}, smt{BlockMemPool::global()};
        // Separate cache lines and cursors avoid coupling between busy clusters.
        struct alignas(64) Cursor
        {
            std::atomic<std::size_t> value{0};
        };
        SegmentedUniquePtr<Cursor> cursor = make_segmented_unique<Cursor>();

        std::size_t shard(std::uint64_t key, std::size_t invalid) const noexcept
        {
            const auto n = primary.size() + smt.size();
            if (!n)
                return invalid;
            auto pos = key % n;
            return pos < primary.size() ? primary[pos] : smt[pos - primary.size()];
        }
    };

    struct WorkerDispatchTable
    {
        PooledVector<WorkerTieredBucket> byCluster{BlockMemPool::global()};

        void add(const WorkerLoopTopology &info)
        {
            if (info.clusterId >= byCluster.size())
                byCluster.resize(info.clusterId + 1);
            auto &b = byCluster[info.clusterId];
            (info.isHyperThread ? b.smt : b.primary).push_back(info.workerIndex);
        }

        const WorkerTieredBucket *local(unsigned cluster) const noexcept
        {
            return cluster < byCluster.size() ? &byCluster[cluster] : nullptr;
        }

        template <typename AcceptFn>
        std::size_t select(DispatchLocality, unsigned cluster, unsigned /*numa*/,
                           std::size_t start, std::size_t skip, std::size_t invalid,
                           AcceptFn &&accept) const
        {
            const auto *b = local(cluster);
            if (!b)
                return invalid;
            for (const auto *list : {&b->primary, &b->smt})
            {
                for (std::size_t i = 0; i < list->size(); ++i)
                {
                    const auto slot = (*list)[(start + i) % list->size()];
                    if (slot != skip && accept(slot))
                        return slot;
                }
            }
            return invalid;
        }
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

    struct ThreadAffinityInfo
    {
        ThreadRole role = ThreadRole::Worker;
        unsigned roleIndex = 0;     // 0-based index within the same role | 同角色内序号（从 0 开始）
        unsigned roleTotal = 1;     // Total threads of this role         | 同角色总线程数
        unsigned totalCpuCount = 1; // Allowed logical CPU count         | 启动时允许使用的逻辑核数
        int currentCpu = -1;        // Current OS CPU ID (-1 if unknown)  | 当前所在核心 ID（平台不支持时为 -1）
        std::string_view name;      // Human-readable tag, e.g. Worker#0  | 可读标签，如 "HttpIo#0"、"Worker#2"
    };

    // Pinned pools require an allowed logical CPU ID. Portable pools require a negative result.
    using ThreadAffinitySelector =
        std::function<int(const ThreadAffinityInfo &thread, std::span<const CPUCoreInfo> cpus)>;

    namespace detail
    {
        // CPU IDs remain OS IDs. The filtered vector is never indexed by a CPU ID.
        std::vector<CPUCoreInfo> restrictTopology(std::span<const CPUCoreInfo> hardware,
                                                  std::span<const unsigned> allowed);
#ifdef __linux__
        std::vector<unsigned> linuxAllowedCpuIds();
        void pinLinuxThread(unsigned target);
#endif
    } // namespace detail

    // Freeze the launcher's budget before starting workers. Do not derive a
    // server-wide budget from a child which already has a single-CPU mask.
    inline const std::vector<CPUCoreInfo> &availableCpus()
    {
        static const auto allowed = []
        {
#if defined(__linux__)
            const auto ids = detail::linuxAllowedCpuIds();
            return detail::restrictTopology(multi_platforms::getCPUCoreInfos(), ids);
#elif defined(_WIN32)
            DWORD_PTR mask, system;
            if (!GetProcessAffinityMask(GetCurrentProcess(), &mask, &system))
                throw std::runtime_error("Cannot read process CPU mask");
            const auto &hardware = multi_platforms::getCPUCoreInfos();
            PooledVector<unsigned> ids{BlockMemPool::threadLocal()};
            for (const auto &c : hardware)
                if (c.index < sizeof(mask) * 8 && (mask & (DWORD_PTR{1} << c.index)))
                    ids.push_back(c.index);
            return detail::restrictTopology(hardware, ids);
#else
            auto cpus = multi_platforms::getCPUCoreInfos();
            if (cpus.empty())
                throw std::runtime_error("Empty CPU affinity mask");
            return cpus;
#endif
        }();
        return allowed;
    }

    inline const CPUCoreInfo &allowedCpu(int id)
    {
        for (const auto &c : availableCpus())
            if (id >= 0 && c.index == static_cast<unsigned>(id))
                return c;
        throw std::invalid_argument("Thread requested an unavailable CPU: " + std::to_string(id));
    }

    inline int currentCpuId() noexcept { return multi_platforms::getCurrentCPUIndex(); }

    inline void requireHardAffinity()
    {
#if !defined(__linux__) && !defined(_WIN32)
        throw std::runtime_error("Hard CPU affinity unsupported on this platform");
#elif defined(_WIN32)
        if (GetActiveProcessorGroupCount() > 1)
            throw std::runtime_error("Multiple Windows CPU groups require group-aware binding");
#endif
    }

    inline void pinCurrentThread(int target)
    {
        requireHardAffinity();
        const auto &cpu = allowedCpu(target);
#if defined(__linux__)
        detail::pinLinuxThread(cpu.index);
#else
        if (!multi_platforms::bindCurrentThreadToCPU(cpu.index) || currentCpuId() != target)
            throw std::runtime_error("Failed to bind thread to CPU " + std::to_string(target));
#endif
        if (!bh_pool::registerBoundPoolThread(cpu.index, availableCpus()))
            throw std::runtime_error("Failed to register bound pool thread");
    }

    struct TopologyThreadPlan
    {
        unsigned ioThreads = 1, workers = 1, blockingIoThreads = 2;
        std::vector<unsigned> ioCpus, blockingCpus, workerCpus, littleCpus;
        bool clusterAware = false;

        int target(ThreadRole role, unsigned index) const noexcept
        {
            const auto *ids = &workerCpus;
            if (role == ThreadRole::BlockingIo)
                ids = &blockingCpus;
            else if (role == ThreadRole::MainAccept || role == ThreadRole::HttpIo ||
                     role == ThreadRole::TcpIo || role == ThreadRole::UdpIo)
                ids = &ioCpus;
            return ids->empty() ? -1 : static_cast<int>((*ids)[index % ids->size()]);
        }
    };

    // Limit active domains before sizing any pool. Every prefix covering all
    // domains includes one Worker sharing the BlockingIo physical core per domain.
    inline TopologyThreadPlan buildTopologyThreadPlan(std::span<const CPUCoreInfo> cpus,
                                                      unsigned workerCoresPerIo = 0,
                                                      unsigned maxClusters = 0)
    {
        struct Core
        {
            unsigned id, primary;
            bool hasPrimary;
            PooledVector<unsigned> siblings{BlockMemPool::threadLocal()};
        };
        struct Domain
        {
            unsigned id;
            PooledVector<Core> cores{BlockMemPool::threadLocal()};
            PooledVector<unsigned> io{BlockMemPool::threadLocal()}, primary{BlockMemPool::threadLocal()}, smt{BlockMemPool::threadLocal()};
        };
        TopologyThreadPlan plan;
        if (cpus.empty())
            return plan;
        PooledVector<Domain> domains{BlockMemPool::threadLocal()};
        for (const auto &c : cpus)
        {
            auto d = std::find_if(domains.begin(), domains.end(),
                                  [&](const auto &v)
                                  { return v.id == c.clusterId; });
            if (d == domains.end())
            {
                if (maxClusters && domains.size() >= maxClusters)
                    continue;
                domains.push_back({c.clusterId});
                d = std::prev(domains.end());
            }
            if (c.type == CPUCoreType::Little)
                plan.littleCpus.push_back(c.index);
            auto it = std::find_if(d->cores.begin(), d->cores.end(),
                                   [&](const auto &v)
                                   { return v.id == c.physicalCoreId; });
            const bool primary = c.type != CPUCoreType::HyperThread;
            if (it == d->cores.end())
                d->cores.push_back({c.physicalCoreId, c.index, primary});
            else if (primary && !it->hasPrimary)
            {
                it->siblings.push_back(it->primary);
                it->primary = c.index;
                it->hasPrimary = true;
            }
            else
                it->siblings.push_back(c.index);
        }
        plan.clusterAware = true;
        const std::size_t span = workerCoresPerIo ? std::min<std::size_t>(workerCoresPerIo, cpus.size()) + 1 : 7;
        for (auto &d : domains)
        {
            auto &cores = d.cores;
            // Reserve one SMT sibling for blocking jobs. Without SMT both
            // roles share the same logical CPU, including one-core cpusets.
            const std::size_t paired = cores.size() > 1 ? 1 : 0;
            auto &b = cores[paired];
            plan.blockingCpus.push_back(b.siblings.empty() ? b.primary : b.siblings.front());
            d.primary.push_back(b.primary);
            for (std::size_t i = 1; i < b.siblings.size(); ++i)
                d.smt.push_back(b.siblings[i]);
            if (cores.size() == 1)
            {
                d.io.push_back(b.primary);
                continue;
            }
            // Split the remaining cores into evenly sized I/O slices.
            const auto rem = cores.size() - 1;
            const auto groups = std::max<std::size_t>(1, (rem + span / 2) / span);
            for (std::size_t i = 0, next = 0, g = 0; i < rem; ++i)
            {
                const auto &c = cores[i ? i + 1 : 0];
                if (i == next)
                {
                    d.io.push_back(c.primary);
                    next += rem / groups + (g++ < rem % groups);
                }
                else
                {
                    d.primary.push_back(c.primary);
                    for (auto sibling : c.siblings)
                        d.smt.push_back(sibling);
                }
            }
        }

        auto interleave = [&](auto member, auto &out)
        {
            for (std::size_t i = 0;; ++i)
            {
                const auto before = out.size();
                for (const auto &d : domains)
                {
                    const auto &ids = d.*member;
                    if (i < ids.size())
                        out.push_back(ids[i]);
                }
                if (out.size() == before)
                    break;
            }
        };
        interleave(&Domain::io, plan.ioCpus);
        interleave(&Domain::primary, plan.workerCpus);
        interleave(&Domain::smt, plan.workerCpus);
        plan.ioThreads = static_cast<unsigned>(plan.ioCpus.size());
        plan.workers = static_cast<unsigned>(plan.workerCpus.size());
        const auto perDomain = plan.workers / domains.size();
        plan.blockingIoThreads = static_cast<unsigned>(domains.size()) *
                                 (perDomain >= 24 ? 4 : perDomain >= 16 ? 3
                                                                        : 2);
        return plan;
    }

    inline int defaultThreadAffinity(const ThreadAffinityInfo &info,
                                     std::span<const CPUCoreInfo> cpus,
                                     unsigned workerCoresPerIo = 0)
    {
        return buildTopologyThreadPlan(cpus, workerCoresPerIo).target(info.role, info.roleIndex);
    }

    class EventLoop;

    namespace detail
    {
        // Pre-face header for pooled coroutine frames: the frame body itself stays
        // 16-byte aligned right after the header.
        struct alignas(16) TaskFrameHeader
        {
            BlockMemPool::ByteBlock block;
            std::uint32_t magic = 0;
        };
        inline constexpr std::uint32_t kTaskFrameMagic = 0x54464D31u;

        // Dedicated pool for small coroutine frames (frames <= kTaskFrameSmallMax).
        // A 64 KiB segment target keeps the bucket segment size consistent across
        // 4 KiB and 16 KiB page kernels; larger frames stay on the shared global pool
        // so rarely used large frame sizes do not reserve dedicated segments.
        inline constexpr std::size_t kTaskFrameSmallMax = 1024;
        inline BlockMemPool &taskFramePool()
        {
            static auto *const pool = []
            {
                const std::size_t pageSize = BlockMemPool::global().pageSize();
                const std::size_t pages = std::max<std::size_t>(1, (64 * 1024) / pageSize);
                return new BlockMemPool(64, 1024, pages, true);
            }();
            return *pool;
        }
    } // namespace detail

    // Coroutine task owned and resumed exclusively on its assigned EventLoop thread.
    class Task
    {
    public:
        struct promise_type
        {
            std::exception_ptr error;
            std::shared_ptr<void> failureOwner;
            void (*failureHandler)(void *) noexcept = nullptr;
            // Intrusive membership links owned by a host coroutine executor (for
            // example IoCoroutineLoop); avoids per-request hash-set allocations.
            void *externalOwner = nullptr;
            void *externalPrev = nullptr;
            void *externalNext = nullptr;

            static void *operator new(std::size_t size)
            {
                const std::size_t total = size + sizeof(detail::TaskFrameHeader);
                // Small coroutine frames use a dedicated pool; large frames fall
                // back to the global pool. Block handles keep cross-thread release
                // valid because the referenced Segment tracks atomic refcounts.
                BlockMemPool::ByteBlock block = total <= detail::kTaskFrameSmallMax
                                                    ? detail::taskFramePool().allocate(total)
                                                    : BlockMemPool::global().allocate(total);
                auto *header = reinterpret_cast<detail::TaskFrameHeader *>(block.data());
                new (header) detail::TaskFrameHeader{std::move(block), detail::kTaskFrameMagic};
                return static_cast<void *>(header + 1);
            }

            static void operator delete(void *ptr) noexcept
            {
                if (!ptr)
                    return;
                auto *header = reinterpret_cast<detail::TaskFrameHeader *>(ptr) - 1;
                auto block = std::move(header->block);
                header->~TaskFrameHeader();
            }

            static void operator delete(void *ptr, std::size_t) noexcept
            {
                promise_type::operator delete(ptr);
            }

            Task get_return_object() noexcept
            {
                return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
            }
            std::suspend_always initial_suspend() noexcept { return {}; }
            std::suspend_always final_suspend() noexcept { return {}; }
            void return_void() noexcept {}
            void unhandled_exception() noexcept
            {
                error = std::current_exception();
                if (failureHandler)
                    failureHandler(failureOwner.get());
            }
        };

        using Handle = std::coroutine_handle<promise_type>;

        explicit Task(Handle handle) : handle_(handle) {}
        Task(Task &&other) noexcept : handle_(std::exchange(other.handle_, {})) {}
        Task &operator=(Task &&) = delete;
        Task(const Task &) = delete;

        ~Task()
        {
            if (handle_)
            {
                handle_.destroy();
            }
        }

        bool valid() const noexcept { return static_cast<bool>(handle_); }
        void onFailure(std::shared_ptr<void> owner, void (*handler)(void *) noexcept) noexcept
        {
            handle_.promise().failureOwner = std::move(owner);
            handle_.promise().failureHandler = handler;
        }
        Handle release() noexcept { return std::exchange(handle_, {}); }

    private:
        friend class EventLoop;
        Handle handle_;
    };

    namespace detail
    {
        // 非 Worker 线程（例如 trantor I/O loop）上的协程执行上下文：
        // 由宿主（Server）注册，bh_net 的 awaitable 通过它把恢复/定时投递回原循环线程，
        // 从而保持协程的线程亲和性而无需让 bh_net 直接依赖 trantor。
        // Coroutine execution context installed by the host on non-Worker threads (for
        // example a trantor I/O loop). Awaitables post resumption/timers back through these
        // hooks so coroutine thread affinity is preserved without a trantor dependency.
        struct CoroutineContext
        {
            void *owner = nullptr;
            bool (*start)(void *owner, Task::Handle handle) noexcept = nullptr;
            void (*resume)(void *owner, Task::Handle handle) noexcept = nullptr;
            void (*timer)(void *owner, Task::Handle handle,
                          std::chrono::steady_clock::time_point deadline) noexcept = nullptr;
        };

        inline thread_local CoroutineContext *currentCoroutineContext = nullptr;

        class CoroutineContextScope
        {
        public:
            explicit CoroutineContextScope(CoroutineContext *context) noexcept
                : previous_(currentCoroutineContext)
            {
                currentCoroutineContext = context;
            }
            ~CoroutineContextScope() { currentCoroutineContext = previous_; }
            CoroutineContextScope(const CoroutineContextScope &) = delete;
            CoroutineContextScope &operator=(const CoroutineContextScope &) = delete;

        private:
            CoroutineContext *previous_;
        };

        inline bool canStartCoroutineOnCurrentContext() noexcept
        {
            auto *ctx = currentCoroutineContext;
            return ctx != nullptr && ctx->start != nullptr;
        }

        // Transfer ownership of `task` to the current host context. Returns false when no
        // context is installed or when the host rejects the task (e.g. backpressure/stopping).
        inline bool startCoroutineOnCurrentContext(Task &task) noexcept
        {
            auto *ctx = currentCoroutineContext;
            if (!ctx || !ctx->start || !task.valid())
                return false;
            auto handle = task.release();
            if (!ctx->start(ctx->owner, handle))
            {
                handle.destroy();
                return false;
            }
            return true;
        }
    } // namespace detail

    // Single-threaded bounded coroutine event loop with optional CPU affinity pinning.
    class EventLoop
    {
    public:
        static constexpr unsigned kDefaultIdleSpinCount = BH_WORKER_IDLE_SPIN_DEFAULT;

        EventLoop(unsigned cpu, std::size_t maxPending = 4096, bool pinToCpu = true,
                  ThreadAffinitySelector selector = nullptr,
                  unsigned roleIndex = 0, unsigned roleTotal = 1, unsigned totalCpus = 1,
                  ThreadRole role = ThreadRole::Worker,
                  unsigned workerCoresPerIo = 0,
                  unsigned idleSpinCount = kDefaultIdleSpinCount,
                  int niceValue = 0,
                  WorkerSchedPolicy schedPolicy = WorkerSchedPolicy::Inherit,
                  WorkerStartCallback startHook = nullptr)
            : maxPending_(maxPending),
              idleSpinCount_(idleSpinCount),
              niceValue_(niceValue),
              schedPolicy_(schedPolicy),
              startHook_(std::move(startHook)),
              role_(role),
              roleIndex_(roleIndex),
              roleTotal_(roleTotal)
        {
            if (!isValidNiceValue(niceValue_))
                throw std::invalid_argument("Thread nice value must be in [-20, 19]");
            timerBase_ = std::chrono::steady_clock::now();
            ringCapacity_ = nextRingCapacity(maxPending);
            ringMask_ = ringCapacity_ - 1;
            ring_ = PooledArray<RingSlot>(BlockMemPool::global(), ringCapacity_);
            for (std::size_t i = 0; i < ringCapacity_; ++i)
            {
                ring_[i].sequence.store(i, std::memory_order_relaxed);
            }
            const auto &topo = availableCpus();
            totalCpus = static_cast<unsigned>(topo.size());
            int targetCpu = -1;
            if (selector || pinToCpu)
            {
                const std::string label = std::string(threadRoleName(role)) + "#" + std::to_string(roleIndex);
                ThreadAffinityInfo info{role, roleIndex, roleTotal, totalCpus, currentCpuId(), label};
                targetCpu = selector ? selector(info, topo) : defaultThreadAffinity(info, topo, workerCoresPerIo);
            }
            (void)cpu;
            if (pinToCpu || targetCpu >= 0)
            {
                const auto &c = allowedCpu(targetCpu);
                boundCpu_ = targetCpu;
                boundClusterId_ = c.clusterId;
                boundNumaNode_ = c.numaNode;
                boundIsHyperThread_ = c.type == CPUCoreType::HyperThread;
            }
            std::promise<void> ready;
            auto started = ready.get_future();
            worker_ = std::thread([this, signal = std::move(ready)]() mutable
                                  {
            try {
                if (boundCpu_ >= 0) pinCurrentThread(boundCpu_);
                if (!applyCurrentThreadSchedPolicy(schedPolicy_))
                    throw std::runtime_error("Failed to apply worker scheduling policy");
                if (!setCurrentThreadNice(niceValue_))
                    throw std::runtime_error("Failed to apply worker nice value");
                if (startHook_) {
                    startHook_(WorkerStartInfo{role_, roleIndex_, roleTotal_, boundCpu_});
                }
            } catch (...) {
                signal.set_exception(std::current_exception());
                return;
            }
            signal.set_value();
            run(); });
            try
            {
                started.get();
            }
            catch (...)
            {
                worker_.join();
                throw;
            }
        }

        int boundCpu() const noexcept { return boundCpu_; }
        unsigned boundClusterId() const noexcept { return boundClusterId_; }
        unsigned boundNumaNode() const noexcept { return boundNumaNode_; }
        bool boundIsHyperThread() const noexcept { return boundIsHyperThread_; }

        EventLoop(const EventLoop &) = delete;
        EventLoop &operator=(const EventLoop &) = delete;
        ~EventLoop() { stop(); }

        bool hasCapacity() const noexcept
        {
            return acceptingAtomic_.load(std::memory_order_relaxed) &&
                   pendingAtomic_.load(std::memory_order_relaxed) < maxPending_;
        }

        bool dispatch(Task task) { return tryDispatch(task); }

        std::size_t runnable() const noexcept
        {
            return static_cast<std::size_t>(loadAtomic_.load(std::memory_order_relaxed));
        }

        bool tryDispatch(Task &task, bool closing = false)
        {
            if (!task.valid() || !acceptingAtomic_.load(std::memory_order_acquire))
                return false;
            // Reserve capacity first, then re-check stop: if stop races after the
            // reservation, pending keeps the worker alive until this task is drained.
            if (closing)
            {
                pendingAtomic_.fetch_add(1, std::memory_order_acq_rel);
            }
            else
            {
                std::size_t p = pendingAtomic_.load(std::memory_order_relaxed);
                for (;;)
                {
                    if (p >= maxPending_)
                        return false;
                    if (pendingAtomic_.compare_exchange_weak(
                            p, p + 1, std::memory_order_acq_rel, std::memory_order_relaxed))
                        break;
                }
            }
            if (!acceptingAtomic_.load(std::memory_order_acquire))
            {
                pendingAtomic_.fetch_sub(1, std::memory_order_acq_rel);
                // A stop() may have already checked pending before our rollback;
                // wake the worker so it can re-check the exit condition.
                wakeEpoch_.fetch_add(1, std::memory_order_seq_cst);
                notifyWorker();
                return false;
            }
            const Task::Handle handle = task.handle_;
            enqueueHandle(handle);
            task.release();
            return true;
        }

        template <typename TaskFactory>
        bool tryDispatchLazy(TaskFactory &&factory)
        {
            if (!hasCapacity())
                return false;
            Task task = factory();
            return tryDispatch(task);
        }

        struct Yield
        {
            EventLoop &loop;
            bool await_ready() const noexcept { return false; }
            void await_suspend(Task::Handle handle)
            {
                if (!loop.onThread())
                    throw std::logic_error("Task cannot yield to another EventLoop");
                loop.requeue(handle);
            }
            void await_resume() const noexcept {}
        };

        Yield yield() noexcept { return Yield{*this}; }
        bool onThread() const noexcept { return current_ == this; }
        static EventLoop *current() noexcept { return current_; }

        void addTimer(Task::Handle handle, std::chrono::steady_clock::time_point deadline)
        {
            if (!handle)
                return;
            deadline = coalesceTimerDeadline(deadline, timerBase_, std::chrono::steady_clock::now());
            bool needWake = false;
            {
                SmartLock::Guard lock(queueLock_);
                timerPushLocked(TimerEntry{deadline, handle});
                if (waiting_.load(std::memory_order_seq_cst) &&
                    waiting_.exchange(false, std::memory_order_seq_cst))
                {
                    wakeEpoch_.fetch_add(1, std::memory_order_seq_cst);
                    needWake = true;
                }
            }
            if (needWake)
                notifyWorker();
        }

        void resume(Task::Handle h)
        {
            if (!h)
                return;
            enqueueHandle(h);
        }

        void stop() noexcept
        {
            {
                SmartLock::Guard lock(queueLock_);
                accepting_ = false;
                acceptingAtomic_.store(false, std::memory_order_release);
                while (!timers_.empty())
                    pushLocked(timerPopLocked().handle);
                waiting_.store(false, std::memory_order_seq_cst);
                wakeEpoch_.fetch_add(1, std::memory_order_seq_cst);
            }
            notifyWorker();
            if (worker_.joinable() && !onThread())
                worker_.join();
        }

    private:
        struct RingSlot
        {
            RingSlot() noexcept : sequence(0) {}
            std::atomic<std::uint64_t> sequence;
            Task::Handle handle{};
        };

        static std::size_t nextRingCapacity(std::size_t maxPending) noexcept
        {
            std::size_t cap = 64;
            const std::size_t want = maxPending + 1;
            while (cap < want)
            {
                if (cap > (std::numeric_limits<std::size_t>::max() >> 1))
                    return want + 1;
                cap <<= 1;
            }
            return cap;
        }

        bool tryPushRing(Task::Handle handle) noexcept
        {
            std::size_t pos = enqueuePos_.load(std::memory_order_relaxed);
            for (;;)
            {
                RingSlot &slot = ring_[pos & ringMask_];
                const std::uint64_t seq = slot.sequence.load(std::memory_order_acquire);
                const std::intptr_t diff = static_cast<std::intptr_t>(seq) - static_cast<std::intptr_t>(pos);
                if (diff == 0)
                {
                    if (enqueuePos_.compare_exchange_weak(
                            pos, pos + 1, std::memory_order_acq_rel, std::memory_order_relaxed))
                    {
                        slot.handle = handle;
                        slot.sequence.store(static_cast<std::uint64_t>(pos + 1), std::memory_order_release);
                        return true;
                    }
                }
                else if (diff < 0)
                {
                    return false; // ring full
                }
                else
                {
                    pos = enqueuePos_.load(std::memory_order_relaxed);
                }
            }
        }

        Task::Handle tryPopRing() noexcept
        {
            RingSlot &slot = ring_[dequeuePos_.load(std::memory_order_relaxed) & ringMask_];
            const std::uint64_t seq = slot.sequence.load(std::memory_order_acquire);
            if (seq != dequeueSeqExpected())
                return {};
            Task::Handle handle = slot.handle;
            const std::size_t pos = dequeuePos_.load(std::memory_order_relaxed);
            dequeuePos_.store(pos + 1, std::memory_order_relaxed);
            slot.sequence.store(static_cast<std::uint64_t>(pos + ringCapacity_), std::memory_order_release);
            return handle;
        }

        std::uint64_t dequeueSeqExpected() const noexcept
        {
            return static_cast<std::uint64_t>(dequeuePos_.load(std::memory_order_relaxed)) + 1;
        }

        bool ringHasPending() const noexcept
        {
            return enqueuePos_.load(std::memory_order_acquire) !=
                   dequeuePos_.load(std::memory_order_relaxed);
        }

        std::size_t ringApproxQueued() const noexcept
        {
            return enqueuePos_.load(std::memory_order_relaxed) -
                   dequeuePos_.load(std::memory_order_relaxed);
        }

        void pushLocked(Task::Handle handle)
        {
            if (overflowCount_ != 0 || overflowFlag_.load(std::memory_order_relaxed) || !tryPushRing(handle))
            {
                overflow_.push_back(handle);
                ++overflowCount_;
                overflowFlag_.store(true, std::memory_order_release);
            }
        }

        void enqueueHandle(Task::Handle handle)
        {
            bool queued = false;
            if (!overflowFlag_.load(std::memory_order_acquire))
                queued = tryPushRing(handle);
            if (!queued)
            {
                SmartLock::Guard lock(queueLock_);
                pushLocked(handle);
            }
            if (!hasWork_.load(std::memory_order_relaxed))
            {
                hasWork_.store(true, std::memory_order_seq_cst);
            }
            if (waiting_.load(std::memory_order_seq_cst) &&
                waiting_.exchange(false, std::memory_order_seq_cst))
            {
                wakeEpoch_.fetch_add(1, std::memory_order_seq_cst);
                notifyWorker();
            }
        }

        void requeue(Task::Handle h)
        {
            enqueueHandle(h);
        }

        void notifyWorker() noexcept
        {
            // SmartCondition 自带原子 epoch，无需外部互斥锁，避免唤醒路径锁争用。
            waitCv_.notify_one();
        }

        struct TimerEntry
        {
            std::chrono::steady_clock::time_point deadline;
            Task::Handle handle;
        };

        void timerPushLocked(const TimerEntry &entry)
        {
            timers_.push_back(entry);
            std::size_t i = timers_.size() - 1;
            while (i > 0)
            {
                const std::size_t parent = (i - 1) / 2;
                if (!(timers_[i].deadline < timers_[parent].deadline))
                    break;
                std::swap(timers_[i], timers_[parent]);
                i = parent;
            }
        }

        TimerEntry timerPopLocked()
        {
            TimerEntry top = timers_[0];
            const TimerEntry last = timers_.back();
            timers_.pop_back();
            if (!timers_.empty())
            {
                timers_[0] = last;
                std::size_t i = 0;
                const std::size_t n = timers_.size();
                for (;;)
                {
                    const std::size_t left = i * 2 + 1;
                    if (left >= n)
                        break;
                    const std::size_t right = left + 1;
                    std::size_t smallest = left;
                    if (right < n && timers_[right].deadline < timers_[left].deadline)
                        smallest = right;
                    if (!(timers_[smallest].deadline < timers_[i].deadline))
                        break;
                    std::swap(timers_[i], timers_[smallest]);
                    i = smallest;
                }
            }
            return top;
        }

        void processExpiredTimersLocked(std::chrono::steady_clock::time_point now)
        {
            while (!timers_.empty() && timers_[0].deadline <= now)
            {
                const TimerEntry entry = timerPopLocked();
                pushLocked(entry.handle);
            }
        }

        void waitForWork(std::uint64_t observed, bool hasDeadline,
                         std::chrono::steady_clock::time_point deadline) noexcept
        {
            const auto ready = [&]
            {
                return wakeEpoch_.load(std::memory_order_seq_cst) != observed;
            };
            if (hasDeadline)
                waitCv_.wait_until(deadline, ready);
            else
                waitCv_.wait(ready);
        }

        static inline void idlePause() noexcept
        {
#if defined(__x86_64__) || defined(__i386__) || defined(_M_X64) || defined(_M_IX86)
#if defined(_MSC_VER)
            YieldProcessor();
#else
            __builtin_ia32_pause();
#endif
#elif defined(__aarch64__) && (defined(__GNUC__) || defined(__clang__))
            asm volatile("yield" ::: "memory");
#else
            std::this_thread::yield();
#endif
        }

        void run() noexcept
        {
            current_ = this;
            constexpr std::size_t kBatchMax = 32;
            Task::Handle batch[kBatchMax];
            std::size_t completed = 0;
            using Clock = std::chrono::steady_clock;
            for (;;)
            {
                std::size_t count = 0;
                bool waitHasDeadline = false;
                Clock::time_point waitDeadline{};
                std::uint64_t observedEpoch = 0;
                {
                    SmartLock::Guard lock(queueLock_);
                    waiting_.store(false, std::memory_order_seq_cst);
                    if (completed > 0)
                    {
                        pendingAtomic_.fetch_sub(completed, std::memory_order_acq_rel);
                        completed = 0;
                    }
                    processExpiredTimersLocked(Clock::now());
                    while (count < kBatchMax)
                    {
                        Task::Handle h = tryPopRing();
                        if (!h)
                            break;
                        batch[count++] = h;
                    }
                    while (count < kBatchMax && overflowCount_ != 0)
                    {
                        batch[count++] = overflow_[overflowHead_++];
                        if (--overflowCount_ == 0)
                        {
                            overflow_.clear();
                            overflowHead_ = 0;
                            overflowFlag_.store(false, std::memory_order_release);
                        }
                        else if (overflowHead_ >= 64 && overflowHead_ >= overflowCount_)
                        {
                            for (std::size_t i = 0; i < overflowCount_; ++i)
                                overflow_[i] = overflow_[overflowHead_ + i];
                            while (overflow_.size() > overflowCount_)
                                overflow_.pop_back();
                            overflowHead_ = 0;
                        }
                    }
                    if (count > 0)
                    {
                        const std::size_t readyWork = ringApproxQueued() + count + overflowCount_;
                        loadAtomic_.store(
                            static_cast<std::uint32_t>(
                                std::min<std::size_t>(readyWork, std::numeric_limits<std::uint32_t>::max())),
                            std::memory_order_relaxed);
                    }
                    else
                    {
                        loadAtomic_.store(0, std::memory_order_relaxed);
                        hasWork_.store(false, std::memory_order_relaxed);
                        if (!accepting_ && pendingAtomic_.load(std::memory_order_acquire) == 0)
                            return;
                        const unsigned spins = accepting_ ? idleSpinCount_ : 0;
                        if (spins > 0)
                        {
                            lock.unlock();
                            bool foundWork = false;
                            // 默认按 idleSpinCount_ 做固定次数的轻量自旋，不读取时钟；
                            // 仅在显式启用时钟预算时（编译期定义 BH_NET_IDLE_SPIN_TIME_BUDGET_NS>0）
                            // 才使用墙钟预算，并放大了时钟采样间隔。
                            // Default: fixed lightweight pause count, no clock reads. An opt-in
                            // wall-clock budget is only used when BH_NET_IDLE_SPIN_TIME_BUDGET_NS > 0.
#if defined(BH_NET_IDLE_SPIN_TIME_BUDGET_NS) && (BH_NET_IDLE_SPIN_TIME_BUDGET_NS > 0)
                            constexpr auto kSpinBudget =
                                std::chrono::nanoseconds(BH_NET_IDLE_SPIN_TIME_BUDGET_NS);
                            constexpr unsigned kMaxSpinIters = 4096;
                            const auto spinStart = Clock::now();
                            for (unsigned i = 1; i <= kMaxSpinIters; ++i)
                            {
                                if (hasWork_.load(std::memory_order_acquire))
                                {
                                    foundWork = true;
                                    break;
                                }
                                idlePause();
                                if ((i & 63u) == 0 && (Clock::now() - spinStart) >= kSpinBudget)
                                    break;
                            }
#else
                            for (unsigned i = 0; i < spins; ++i)
                            {
                                if (hasWork_.load(std::memory_order_acquire))
                                {
                                    foundWork = true;
                                    break;
                                }
                                idlePause();
                            }
#endif
                            if (foundWork)
                                continue;
                            SmartLock::Guard relock(queueLock_);
                            processExpiredTimersLocked(Clock::now());
                            if (overflowCount_ != 0 || ringHasPending())
                                continue;
                            if (!accepting_ && pendingAtomic_.load(std::memory_order_acquire) == 0)
                                return;
                            hasWork_.store(false, std::memory_order_relaxed);
                            // Snapshot epoch BEFORE announcing waiting, then re-check
                            // the lock-free ring: a producer that enqueues after the
                            // re-check must observe waiting_ and bump the epoch.
                            observedEpoch = wakeEpoch_.load(std::memory_order_seq_cst);
                            waiting_.store(true, std::memory_order_seq_cst);
                            if (overflowCount_ != 0 || ringHasPending())
                            {
                                waiting_.store(false, std::memory_order_seq_cst);
                                continue;
                            }
                            waitHasDeadline = !timers_.empty();
                            if (waitHasDeadline)
                                waitDeadline = timers_[0].deadline;
                            relock.unlock();
                            waitForWork(observedEpoch, waitHasDeadline, waitDeadline);
                            continue;
                        }
                        hasWork_.store(false, std::memory_order_relaxed);
                        observedEpoch = wakeEpoch_.load(std::memory_order_seq_cst);
                        waiting_.store(true, std::memory_order_seq_cst);
                        if (overflowCount_ != 0 || ringHasPending())
                        {
                            waiting_.store(false, std::memory_order_seq_cst);
                            continue;
                        }
                        waitHasDeadline = !timers_.empty();
                        if (waitHasDeadline)
                            waitDeadline = timers_[0].deadline;
                        lock.unlock();
                        waitForWork(observedEpoch, waitHasDeadline, waitDeadline);
                        continue;
                    }
                }

                for (std::size_t i = 0; i < count; ++i)
                {
                    Task::Handle h = batch[i];
                    h.resume();
                    if (h.done())
                    {
                        if (h.promise().error)
                        {
                            try
                            {
                                std::rethrow_exception(h.promise().error);
                            }
                            catch (const std::exception &e)
                            {
                                std::cerr << "bh_net::Task: " << e.what() << '\n';
                            }
                            catch (...)
                            {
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
        std::size_t ringCapacity_ = 0;
        std::size_t ringMask_ = 0;
        PooledArray<RingSlot> ring_;
        alignas(64) std::atomic<std::size_t> enqueuePos_{0};
        alignas(64) std::atomic<std::size_t> dequeuePos_{0};
        alignas(64) std::atomic<std::size_t> pendingAtomic_{0};
        std::atomic<bool> acceptingAtomic_{true};
        alignas(64) SmartLock queueLock_{false, 20};
        alignas(64) std::atomic<std::uint32_t> loadAtomic_{0};
        alignas(64) std::atomic<bool> hasWork_{false};
        alignas(64) std::atomic<bool> waiting_{false};
        std::atomic<bool> overflowFlag_{false};
        std::atomic<std::uint64_t> wakeEpoch_{0};
        SmartCondition waitCv_;
        PooledVector<TimerEntry> timers_{BlockMemPool::global()};
        PooledVector<Task::Handle> overflow_{BlockMemPool::global()};
        std::size_t overflowHead_ = 0;
        std::uint32_t overflowCount_ = 0;
        bool accepting_ = true;
        std::uint32_t idleSpinCount_ = kDefaultIdleSpinCount;
        int boundCpu_ = -1;
        unsigned boundClusterId_ = 0;
        unsigned boundNumaNode_ = 0;
        bool boundIsHyperThread_ = false;
        int niceValue_ = 0;
        std::chrono::steady_clock::time_point timerBase_{};
        WorkerSchedPolicy schedPolicy_ = WorkerSchedPolicy::Inherit;
        WorkerStartCallback startHook_;
        ThreadRole role_ = ThreadRole::Worker;
        unsigned roleIndex_ = 0;
        unsigned roleTotal_ = 1;
        inline static thread_local EventLoop *current_ = nullptr;
        std::thread worker_;
    };

    // Coroutine timer awaitable: co_await bh_net::sleepFor(10ms) inside a Worker
    // EventLoop coroutine. Timers live on the owning worker's heap; each worker
    // wakes only at its own nearest deadline.
    class SleepAwaitable
    {
    public:
        SleepAwaitable(EventLoop *loop, std::chrono::steady_clock::duration duration) noexcept
            : loop_(loop), duration_(duration) {}

        bool await_ready() const noexcept
        {
            return duration_ <= std::chrono::steady_clock::duration::zero();
        }

        void await_suspend(Task::Handle handle)
        {
            EventLoop *loop = loop_ ? loop_ : EventLoop::current();
            const auto deadline = std::chrono::steady_clock::now() + duration_;
            if (loop)
            {
                loop->addTimer(handle, deadline);
                return;
            }
            auto *ctx = detail::currentCoroutineContext;
            if (ctx && ctx->timer)
            {
                ctx->timer(ctx->owner, handle, deadline);
                return;
            }
            throw std::logic_error("sleepFor requires a Worker EventLoop or I/O coroutine context");
        }

        void await_resume() const noexcept {}

    private:
        EventLoop *loop_;
        std::chrono::steady_clock::duration duration_;
    };

    template <typename Rep, typename Period>
    inline SleepAwaitable sleepFor(EventLoop &loop, std::chrono::duration<Rep, Period> duration)
    {
        return SleepAwaitable(&loop, std::chrono::duration_cast<std::chrono::steady_clock::duration>(duration));
    }

    template <typename Rep, typename Period>
    inline SleepAwaitable sleepFor(std::chrono::duration<Rep, Period> duration)
    {
        return SleepAwaitable(nullptr, std::chrono::duration_cast<std::chrono::steady_clock::duration>(duration));
    }

    template <typename Fn>
    inline Task makeTask(Fn job)
    {
        job();
        co_return;
    }

    // Round-robin / topology-aware bounded coroutine worker pool with overload pre-check and CPU pinning.
    class CoroutinePool
    {
    public:
        CoroutinePool(unsigned workerCount, std::size_t maxPending = 4,
                      bool pinToCpu = true, unsigned firstCpu = 0,
                      ThreadAffinitySelector selector = nullptr,
                      ThreadRole role = ThreadRole::Worker,
                      DispatchLocality locality = DispatchLocality::ClusterStrict,
                      WorkerDispatchSelector dispatchSelector = nullptr,
                      unsigned workerCoresPerIo = 0,
                      unsigned idleSpinCount = EventLoop::kDefaultIdleSpinCount,
                      int niceValue = 0,
                      WorkerSchedPolicy schedPolicy = WorkerSchedPolicy::Inherit,
                      WorkerStartCallback startHook = nullptr)
            : pinned_(pinToCpu),
              dispatchSelector_(std::move(dispatchSelector))
        {
            setDispatchLocality(locality);
            const unsigned count = std::max(1u, workerCount);
            const unsigned cpus = availableCpuCount();
            loops_.reserve(count);
            workerTopologies_.reserve(count);
            for (unsigned index = 0; index < count; ++index)
            {
                const unsigned cpu = availableCpus()[(firstCpu + index) % cpus].index;
                loops_.push_back(make_segmented_unique<EventLoop>(
                    cpu, maxPending, pinToCpu, selector, index, count, cpus, role, workerCoresPerIo,
                    idleSpinCount, niceValue, schedPolicy, startHook));
                const auto &loop = *loops_.back();
                const WorkerLoopTopology topo{
                    index, loop.boundCpu(), loop.boundClusterId(), loop.boundNumaNode(), loop.boundIsHyperThread()};
                workerTopologies_.push_back(topo);
                if ((loop.boundCpu() >= 0) != pinned_)
                    throw std::invalid_argument("Cannot mix pinned and unpinned workers");
                dispatchTable_.add(topo);
            }
        }

        DispatchLocality dispatchLocality() const noexcept { return DispatchLocality::ClusterStrict; }
        void setDispatchLocality(DispatchLocality locality)
        {
            if (locality != DispatchLocality::ClusterStrict)
                throw std::invalid_argument("Cross-cluster dispatch disabled");
        }
        bool covers(unsigned id) const noexcept
        {
            const auto *b = dispatchTable_.local(id);
            return b && (!b->primary.empty() || !b->smt.empty());
        }
        void setWorkerDispatchSelector(WorkerDispatchSelector selector)
        {
            dispatchSelector_ = std::move(selector);
        }
        std::span<const WorkerLoopTopology> workerTopologies() const noexcept
        {
            return {workerTopologies_.data(), workerTopologies_.size()};
        }

        // Dispatch to a deterministic worker shard (e.g. conn->id()) to preserve per-connection FIFO order.
        // 按固定分片键（如连接 ID）派发到同一 Worker 线程，保证单连接消息严格 FIFO 保序。
        bool dispatchTo(std::uint64_t shardKey, Task task, bool closing = false)
        {
            const auto *bucket = dispatchTable_.local(callerCluster());
            if (!bucket)
                return false;
            const auto slot = bucket->shard(shardKey, loops_.size());
            return slot < loops_.size() && loops_[slot]->tryDispatch(task, closing);
        }

        static unsigned availableCpuCount()
        {
            return static_cast<unsigned>(availableCpus().size());
        }

        static bool configureHugePages(std::string_view mode)
        {
            if (mode.empty() || mode == "off")
                return true;
            if (mode == "2M")
                return BlockMemPool::enableHugePages(BlockMemPool::HugePageSize::MiB2);
            if (mode == "1G")
                return BlockMemPool::enableHugePages(BlockMemPool::HugePageSize::GiB1);
            throw std::invalid_argument("Huge pages mode must be off, 2M or 1G");
        }

        bool hasCapacity() const noexcept
        {
            const auto cluster = callerCluster();
            return dispatchTable_.select(DispatchLocality::ClusterStrict, cluster, 0, 0,
                                         loops_.size(), loops_.size(), [&](auto i)
                                         { return loops_[i]->hasCapacity(); }) < loops_.size();
        }

        // Capture the source once. Neither a custom callback nor a lost admission
        // race may redirect a request outside its originating cluster.
        template <typename TaskFactory>
        bool dispatchLazy(TaskFactory &&factory)
        {
            const auto cluster = callerCluster();
            const auto *bucket = dispatchTable_.local(cluster);
            if (!bucket)
                return false;
            const auto start = bucket->cursor->value.fetch_add(1, std::memory_order_relaxed);
            const auto candidate = selectCandidateWorker(*bucket, cluster, start);
            if (candidate == loops_.size())
                return false;
            Task task = factory();
            if (loops_[candidate]->tryDispatch(task))
                return true;
            return dispatchTable_.select(DispatchLocality::ClusterStrict, cluster, 0, start,
                                         candidate, loops_.size(), [&](auto slot)
                                         { return loops_[slot]->tryDispatch(task); }) < loops_.size();
        }

        template <typename Fn,
                  std::enable_if_t<!std::is_same_v<std::decay_t<Fn>, Task> &&
                                       !std::is_same_v<std::decay_t<Fn>, std::function<void()>>,
                                   int> = 0>
        bool dispatch(Fn &&job)
        {
            return dispatchLazy([job = std::forward<Fn>(job)]() mutable
                                { return makeTask(std::move(job)); });
        }

        bool dispatch(std::function<void()> job)
        {
            return dispatchLazy([job = std::move(job)]() mutable
                                { return makeTask(std::move(job)); });
        }

        bool dispatch(Task task)
        {
            return dispatchLazy([&]
                                { return std::move(task); });
        }

        void stop() noexcept
        {
            for (auto &loop : loops_)
            {
                loop->stop();
            }
        }

        bool onWorkerThread() const noexcept
        {
            for (const auto &loop : loops_)
                if (loop->onThread())
                    return true;
            return false;
        }

        std::size_t workerCount() const noexcept { return loops_.size(); }

    private:
        unsigned callerCluster() const noexcept
        {
            if (!pinned_)
                return 0; // Explicit portable/test mode uses one logical domain.
            const auto cpu = currentCpuId();
            const auto *info = cpu < 0 ? nullptr : multi_platforms::getCPUCoreInfo(static_cast<unsigned>(cpu));
            return info ? info->clusterId : std::numeric_limits<unsigned>::max();
        }

        std::size_t selectCandidateWorker(const WorkerTieredBucket &bucket, unsigned cluster,
                                          std::size_t start) const
        {
            const auto none = loops_.size();
            if (dispatchSelector_)
            {
                const auto chosen = dispatchSelector_(cluster, pinned_ ? multi_platforms::getCurrentCPUNumaNode() : 0,
                                                      {workerTopologies_.data(), workerTopologies_.size()});
                if (chosen < none && workerTopologies_[chosen].clusterId == cluster &&
                    loops_[chosen]->hasCapacity())
                    return chosen;
            }
            // A suspended coroutine counts toward capacity but consumes no CPU.
            // Prefer idle primaries, then compare ready work before queueing.
            std::size_t best = none, load = std::numeric_limits<std::size_t>::max();
            for (const auto *list : {&bucket.primary, &bucket.smt})
            {
                for (std::size_t i = 0; i < list->size(); ++i)
                {
                    const auto slot = (*list)[(start + i) % list->size()];
                    if (!loops_[slot]->hasCapacity())
                        continue;
                    const auto ready = loops_[slot]->runnable();
                    if (!ready)
                        return slot;
                    if (ready < load)
                    {
                        best = slot;
                        load = ready;
                    }
                }
                if (load <= 1)
                    return best;
            }
            return best;
        }

        PooledVector<SegmentedUniquePtr<EventLoop>> loops_{BlockMemPool::global()};
        PooledVector<WorkerLoopTopology> workerTopologies_{BlockMemPool::global()};
        WorkerDispatchTable dispatchTable_;
        bool pinned_;
        WorkerDispatchSelector dispatchSelector_;
    };

} // namespace bh_net
