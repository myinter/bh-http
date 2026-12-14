# bh-http vs Hical vs Rust Axum 服务端性能压测与特性对比报告

本文档提供 **bh-http (C++20)**、**Hical (C++20/26)** 与 **Rust Axum (0.8 + Tokio)** 的核心架构特性对比、统一口径的端到端 HTTP/1.1 Keep-Alive 压测代码（含服务端与零依赖 C++20 压测客户端），以及基准测试数据记录模板。

---

## 1. 三个框架核心特性对比

| 对比维度                 | bh-http (C++20)                                                                                                                                                     | Hical (C++20/26)                                                                                        | Rust Axum (0.8 + Tokio)                                                                                  |
| :----------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :------------------------------------------------------------------------------------------------------ | :------------------------------------------------------------------------------------------------------- |
| **核心定位**       | 全链路池化、硬件感知优化、多协议融合的全栈服务端底座（Web / 网关 / IM / 游戏服）                                                                                    | 面向海量长连接的极简现代 C++ HTTP 框架                                                                  | 内存安全、生态完备的通用生产级 Web / 微服务框架                                                          |
| **协议与传输层**   | 一套路由原生覆盖 **HTTP/1.1 / 2 / 3 (QUIC)**；单 `Server` 融合 WS、Raw TCP（多种 Codec）、Raw UDP；内置全套 `co_await` 异步客户端                         | 主打 HTTP 与高并发长连接；周边多协议与客户端生态较窄                                                    | 主打 HTTP/1.1 / 2 与 WS；HTTP/3（`quinn`/`h3`）、Raw TCP/UDP 与房间广播需自行组合 crate              |
| **内存与池化机制** | **全链路深度池化**：2 的幂分桶 `BlockMemPool`、Linux HugeTLB（2M/1G 大页）、分段对象池、Header 连续 Arena + 扁平数组（超限回退 HashMap）、64 分片零拷贝广播 | 三层 PMR 内存池（全局 / 线程 / 请求级）；空闲连接不持有读缓冲（按需借还），主打百万级长连接极低内存底噪 | 依赖全局分配器（可替换 jemalloc/mimalloc）与 `Bytes` 引用计数；跨库共享自定义 Arena 或大页池较难       |
| **并发与调度模型** | 定制 `trantor` I/O 线程 + 有界 `CoroutinePool` 工作线程；支持 `Dispatch::Inline`（I/O 线程零切换）与 `Dispatch::Worker` 混用                                | Boost.Asio 全链路无栈协程 + 纯同步快路径（`dispatchSync`）+ 集中式 `IdleScanner`                    | Tokio 多线程 work-stealing 调度器；I/O 与业务逻辑在同一线程池内协作调度                                  |
| **硬件底层压榨**   | 运行时动态分派 AVX-512/AVX2/SSE2/NEON、基于 CPU 大小核拓扑（Big/Medium/Little/HT）的精细绑核、POSIX `writev` / `sendfile`                                       | 偏重编译期优化（如 `CompileTimeChain`）、可选 C++26 反射注解与内存布局控制                            | 依赖 LLVM 自动向量化与标准库抽象，默认较少暴露异构核绑核与大页管理                                       |
| **安全与工程生态** | 需开发者严守借用视图生命周期（如跨回调拷贝 `string_view`）；vcpkg 单目标 `bh::http` 接入，当前处于 `0.1.x` 快速演进期                                         | 依赖 Boost.Asio，同样存在 C++ 内存安全心智负担                                                          | **编译期内存安全**：所有权与借用检查消除 UAF 与数据竞争；Cargo + Tower + Serde + SQLx 生态极其成熟 |

---

## 2. 压测环境与口径对齐

### 2.1 硬件与构建环境

| 配置项                | 基线参考环境                                                       |
| :-------------------- | :----------------------------------------------------------------- |
| **CPU**         | **Intel Xeon 6** 分配 4核（Granite Rapids，性能核 P-core） |
| **操作系统**    | Alibaba Linux 4                                                    |
| **C++ 编译器**  | gcc-toolset-14（`Release -O3`）                                  |
| **Rust 工具链** | `rustc` stable（`--release`, `lto="thin"`）                  |

> 注：5.1 中 bh-http 的基线数据来自  ；本表的 4 核 Xeon 环境用于跨框架估算，两者不可直接横向比较。

### 2.2 统一压测口径

* **请求负载**：HTTP/1.1 Keep-Alive `GET /api/bench`，携带 9 条常见请求头（包含 `X-Request-Id`）。
* **业务动作**：读取 `x-request-id` 请求头（防止编译器优化消除），返回预编码的共享只读 JSON 响应体（零重复序列化、零字节拷贝）。
* **并发模型**：默认 4 条长连接 × 5,000 次串行请求（共 20,000 次，预热 500 次/连接）；建议追加 64 / 128 并发连接测试以压满多核 CPU。
* **测试目标**：

  * **目标 A：2 个工作线程下的性能水平**。"工作线程"在三个框架里的含义不同：
    * bh-http `Inline`（`ioThreads=2`）：2 个全能线程，I/O、解析、handler、写回在同一线程内联完成，没有独立业务线程；
    * bh-http `Worker`（`ioThreads=2` + `workers=2`）：2 个 I/O 线程 + **2 个专用业务线程**，这是唯一"2 个业务线程 + 独立 I/O"的配置；
    * Hical / Axum 2 线程：2 个全能线程，无 I/O / 业务分离，与 bh-http `Inline` 近似同构。
  * **目标 B：I/O 与业务线程分离的影响**。最干净的对照是**固定总线程数为 4**：
    * bh-http `Inline` + `ioThreads=4`：4 个全能线程；
    * bh-http `Worker` + `ioThreads=2` + `workers=2`：2 个 I/O 线程 + 2 个业务线程，共 4 线程；
    * 两者总线程数相同，唯一变量是"是否把 I/O 与业务分开"，差值即为分离的净影响（投递开销 + 并行收益）；
    * Hical / Axum 只能构造"N 个全能线程"，无法构造分离模型，因此只能作为"未分离"的外部参照，不能用来评价分离本身。

| 配置                                     | 总线程 | 拓扑                                 | 用途                                       |
| :--------------------------------------- | :----- | :----------------------------------- | :----------------------------------------- |
| bh-http `Inline`，`ioThreads=2`      | 2      | 2 个全能线程                         | 目标 A 的未分离基线                        |
| bh-http `Worker`，`2 I/O + 2 worker` | 4      | 2 I/O + 2 业务                       | 目标 A 的"2 业务线程"配置；目标 B 的分离组 |
| bh-http `Inline`，`ioThreads=4`      | 4      | 4 个全能线程                         | 目标 B 的未分离对照组（需补测）            |
| Hical `sync` ，2 线程                  | 2      | 2 个全能线程                         | 未分离外部参照                             |
| Hical 2工作线程模拟I/O线程+2异步工作线程 | 4      | 2 工作线程模拟I/O <br />2个 工作线程 | 对比I/O 和 工作线程分离的情况下的性能      |
| Axum 2 线程                              | 2      | 2 个全能线程                         | 未分离外部参照                             |
| Axum 4 线程                              | 4      | 4 个全能线程                         | 4 全能线程外部参照，不等于 Worker 拓扑     |

> 注意：目标 B 的结论只能来自 bh-http 内部的 `Inline 4` 与 `Worker 2+2` 两点对比；Hical / Axum 的 4 线程行不能当作"分离组"。在 4 连接、空 handler 下业务线程几乎空闲，分离只会体现投递开销；收益要等业务线程真正忙碌（重 handler）或连接数上来后才会出现。

* **运行组合**：
  * `./bh_server inline 2`、`./bh_server inline 4`、`./bh_server worker 2 2`；
  * `./hical_server sync 2`、`./hical_server async 2`、`./hical_server sync 4`、`./hical_server async 4`；
  * `./axum-bench 2`、`./axum-bench 4`。
* bh-http 框架进程未开启 huge page 内存分配方式。

---

## 3. 三个框架服务端测试代码

### 3.1 `bh-http` (C++20)

**`bh_server.cpp`**

```cpp
#include <bh_http/Server.hpp>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>

int main(int argc, char** argv) {
    // 用法: ./bh_server [inline|worker] [ioThreads] [workers]
    //   inline: ioThreads 个全能线程（handler 在 I/O 线程内联执行）
    //   worker: ioThreads 个 I/O 线程 + workers 个业务线程
    std::string mode = (argc > 1) ? argv[1] : "inline";
    bool useWorker = (mode == "worker");
    int ioThreads = (argc > 2) ? std::atoi(argv[2]) : 2;
    int workers = (argc > 3) ? std::atoi(argv[3]) : 2;

    bh_http::ServerConfig cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 8080;
    cfg.ioThreads = ioThreads;
    cfg.workers = workers;

    bh_http::Server server(cfg);

    // 预构造共享只读 JSON 响应体
    auto sharedBody = std::make_shared<const std::string>(
        R"({"ok":true,"framework":"bh-http","message":"benchmark"})");

    auto handler = [sharedBody](const bh_http::Request& req) -> bh_http::Response {
        auto reqId = req.header("x-request-id");
        volatile std::size_t sink = reqId.size();
        (void)sink;

        bh_http::Response res(bh_http::Status::Ok);
        res.setContentType("application/json");
        res.setSharedBody(sharedBody);
        return res;
    };

    server.get("/api/bench", handler,
               useWorker ? bh_http::Dispatch::Worker : bh_http::Dispatch::Inline);

    std::cout << "bh-http listening on 127.0.0.1:8080 mode="
              << (useWorker ? "Worker" : "Inline")
              << " ioThreads=" << ioThreads;
    if (useWorker) {
        std::cout << " workers=" << workers;
    }
    std::cout << '\n';
    return server.run();
}
```

**`CMakeLists.txt`**

```cmake
cmake_minimum_required(VERSION 3.20)
project(bh_bench_server LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 20)

find_package(bh-http CONFIG REQUIRED)
add_executable(bh_server bh_server.cpp)
target_link_libraries(bh_server PRIVATE bh::http)
```

---

### 3.2 `Hical` (C++20)

**`hical_server.cpp`**

```cpp
#include "core/HttpServer.h"
#include <boost/asio/awaitable.hpp>
#include <cstdlib>
#include <iostream>
#include <string>

using namespace hical;

// 预编码共享 JSON 响应体，避免每次请求重复序列化
static const std::string kSharedJson =
    R"({"ok":true,"framework":"hical","message":"benchmark"})";

int main(int argc, char** argv) {
    // 用法: ./hical_server [sync|async] [threads]
    // 两个参数正交：
    //   - mode:    sync（同步快路径 dispatchSync）或 async（Boost.Asio co_await 协程路径）
    //   - threads: Asio io_context 线程数（全能线程，无 I/O/业务分离，默认 2）
    std::string mode = (argc > 1) ? argv[1] : "sync";
    int threads = (argc > 2) ? std::atoi(argv[2]) : 2;
    unsigned short port = 8080;

    if (mode != "sync" && mode != "async") {
        std::cerr << "Usage: " << argv[0] << " [sync|async] [threads]\n";
        return 1;
    }

    HttpServer server(port, threads);

    // 两种模式均注册在统一的 /api/bench，与压测客户端保持一致
    if (mode == "sync") {
        server.router().get("/api/bench", [](const HttpRequest& req) -> HttpResponse {
            auto reqId = req.header("x-request-id");
            volatile std::size_t sink = reqId.size();
            (void)sink;

            HttpResponse res = HttpResponse::ok(kSharedJson);
            res.setHeader("Content-Type", "application/json");
            return res;
        });
    } else {
        server.router().get(
            "/api/bench",
            [](const HttpRequest& req) -> boost::asio::awaitable<HttpResponse> {
                auto reqId = req.header("x-request-id");
                volatile std::size_t sink = reqId.size();
                (void)sink;

                HttpResponse res = HttpResponse::ok(kSharedJson);
                res.setHeader("Content-Type", "application/json");
                co_return res;
            });
    }

    std::cout << "Hical listening on 127.0.0.1:" << port
              << " mode=" << mode << " threads=" << threads << '\n';
    server.start();
    return 0;
}
```

**`CMakeLists.txt`**

```cmake
cmake_minimum_required(VERSION 3.20)
project(hical_bench_server LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(hical CONFIG REQUIRED)
add_executable(hical_server hical_server.cpp)
target_link_libraries(hical_server PRIVATE hical::hical_core)
```

---

### 3.3 `Rust Axum` (0.89 + Tokio)

**`Cargo.toml`**

```toml
[package]
name = "axum-bench"
version = "0.1.0"
edition = "2024"
rust-version = "1.85"

[dependencies]
axum = "0.8.9"
bytes = "1.12.1"
tokio = { version = "1.54.1", features = ["rt-multi-thread", "net"] }

[profile.release]
lto = "thin"
codegen-units = 1
opt-level = 3
```

**`src/main.rs`**

```rust
use axum::{
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::IntoResponse,
    routing::get,
    Router,
};
use bytes::Bytes;
use std::hint::black_box;
use tokio::net::TcpListener;

// 静态零拷贝共享 JSON 响应体（Bytes::clone 为 O(1) 引用，无堆分配）
static SHARED_JSON: Bytes =
    Bytes::from_static(br#"{"ok":true,"framework":"axum","message":"benchmark"}"#);

async fn bench_handler(headers: HeaderMap) -> impl IntoResponse {
    let req_id = headers.get("x-request-id");
    black_box(req_id);

    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        SHARED_JSON.clone(),
    )
}

fn main() {
    // 用法: cargo run --release -- [threads]
    // threads 是 Tokio 全能 worker 数（无独立 I/O 线程）
    // 2 近似对标 bh-http Inline 2 线程；4 的总线程数同 Worker 2+2，但无分离，不能替代分离组
    let threads: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(4);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()
        .expect("failed to build tokio runtime");

    rt.block_on(async move {
        let app = Router::new().route("/api/bench", get(bench_handler));
        let listener = TcpListener::bind("127.0.0.1:8080")
            .await
            .expect("failed to bind 127.0.0.1:8080");

        println!("Axum listening on 127.0.0.1:8080 with {threads} worker threads");
        axum::serve(listener, app).await.unwrap();
    });
}
```

---

## 4. 统一压力施加代码（C++20 原生回环客户端）

零第三方依赖，兼容 macOS 与 Linux，内置 `TCP_NODELAY`、预热阶段与多线程同步起跑屏障。

**`bench_client.cpp`**

```cpp
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

constexpr std::string_view kRawReq =
    "GET /api/bench HTTP/1.1\r\n"
    "Host: 127.0.0.1:8080\r\n"
    "User-Agent: bench-client/1.0\r\n"
    "Accept: application/json\r\n"
    "Accept-Encoding: gzip, deflate\r\n"
    "Accept-Language: en-US,en;q=0.9\r\n"
    "Connection: keep-alive\r\n"
    "Origin: http://127.0.0.1:8080\r\n"
    "Cookie: sid=bench-session-token-123456\r\n"
    "X-Request-Id: req-9f8e7d6c5b4a\r\n"
    "\r\n";

int connect_tcp(const std::string& host, uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        throw std::runtime_error("socket() failed: " + std::string(std::strerror(errno)));
    }

    int flag = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        ::close(fd);
        throw std::runtime_error("invalid IPv4 address: " + host);
    }

    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(fd);
        throw std::runtime_error("connect() failed: " + std::string(std::strerror(errno)));
    }
    return fd;
}

void send_all(int fd, std::string_view data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error("send() failed: " + std::string(std::strerror(errno)));
        }
        sent += static_cast<std::size_t>(n);
    }
}

bool starts_with_icase(std::string_view str, std::string_view prefix) {
    if (str.size() < prefix.size()) return false;
    for (std::size_t i = 0; i < prefix.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(str[i])) !=
            std::tolower(static_cast<unsigned char>(prefix[i]))) {
            return false;
        }
    }
    return true;
}

std::size_t parse_content_length(std::string_view header_block) {
    std::size_t pos = 0;
    while (pos < header_block.size()) {
        std::size_t eol = header_block.find("\r\n", pos);
        std::string_view line = (eol == std::string_view::npos)
                                    ? header_block.substr(pos)
                                    : header_block.substr(pos, eol - pos);
        if (starts_with_icase(line, "content-length:")) {
            std::string_view val = line.substr(15);
            while (!val.empty() && (val.front() == ' ' || val.front() == '\t')) {
                val.remove_prefix(1);
            }
            std::size_t len = 0;
            for (char c : val) {
                if (c < '0' || c > '9') break;
                len = len * 10 + static_cast<std::size_t>(c - '0');
            }
            return len;
        }
        if (eol == std::string_view::npos) break;
        pos = eol + 2;
    }
    return 0;
}

void round_trip(int fd, std::vector<char>& buf) {
    send_all(fd, kRawReq);

    std::size_t total = 0;
    std::size_t header_end = std::string_view::npos;
    std::size_t expected_total = 0;

    while (true) {
        if (total == buf.size()) {
            throw std::runtime_error("response exceeded 64 KiB buffer");
        }
        ssize_t n = ::recv(fd, buf.data() + total, buf.size() - total, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error("recv() failed: " + std::string(std::strerror(errno)));
        }
        if (n == 0) {
            throw std::runtime_error("peer closed connection unexpectedly");
        }
        total += static_cast<std::size_t>(n);

        if (header_end == std::string_view::npos) {
            std::string_view view(buf.data(), total);
            header_end = view.find("\r\n\r\n");
            if (header_end != std::string_view::npos) {
                std::size_t cl = parse_content_length(view.substr(0, header_end));
                expected_total = header_end + 4 + cl;
            }
        }
        if (header_end != std::string_view::npos && total >= expected_total) {
            break;
        }
    }
}

}  // namespace

int main(int argc, char** argv) {
    std::signal(SIGPIPE, SIG_IGN);

    // 用法: ./bench_client [host] [port] [conns] [reqs_per_conn] [warmup]
    std::string host = (argc > 1) ? argv[1] : "127.0.0.1";
    uint16_t port = (argc > 2) ? static_cast<uint16_t>(std::atoi(argv[2])) : 8080;
    std::size_t conns = (argc > 3) ? static_cast<std::size_t>(std::stoul(argv[3])) : 4;
    std::size_t reqs_per_conn = (argc > 4) ? static_cast<std::size_t>(std::stoul(argv[4])) : 5000;
    std::size_t warmup_per_conn = (argc > 5) ? static_cast<std::size_t>(std::stoul(argv[5])) : 500;

    std::vector<std::vector<uint64_t>> per_thread_lat(conns);
    std::atomic<std::size_t> ready_count{0};
    std::atomic<bool> start_flag{false};
    std::atomic<bool> failed{false};

    std::vector<std::thread> workers;
    workers.reserve(conns);

    for (std::size_t i = 0; i < conns; ++i) {
        workers.emplace_back([&, i] {
            try {
                int fd = connect_tcp(host, port);
                std::vector<char> buf(64 * 1024);

                for (std::size_t w = 0; w < warmup_per_conn; ++w) {
                    round_trip(fd, buf);
                }

                per_thread_lat[i].reserve(reqs_per_conn);
                ready_count.fetch_add(1, std::memory_order_release);
                while (!start_flag.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }

                for (std::size_t r = 0; r < reqs_per_conn; ++r) {
                    auto t0 = std::chrono::steady_clock::now();
                    round_trip(fd, buf);
                    auto t1 = std::chrono::steady_clock::now();
                    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count();
                    per_thread_lat[i].push_back(static_cast<uint64_t>(ns));
                }

                ::close(fd);
            } catch (const std::exception& e) {
                failed.store(true, std::memory_order_relaxed);
                std::cerr << "[Worker " << i << "] Error: " << e.what() << '\n';
            }
        });
    }

    while (ready_count.load(std::memory_order_acquire) < conns &&
           !failed.load(std::memory_order_relaxed)) {
        std::this_thread::yield();
    }

    auto wall_start = std::chrono::steady_clock::now();
    start_flag.store(true, std::memory_order_release);

    for (auto& t : workers) {
        t.join();
    }
    auto wall_end = std::chrono::steady_clock::now();

    if (failed.load()) {
        return 1;
    }

    std::vector<uint64_t> all_lat;
    all_lat.reserve(conns * reqs_per_conn);
    for (const auto& v : per_thread_lat) {
        all_lat.insert(all_lat.end(), v.begin(), v.end());
    }
    std::sort(all_lat.begin(), all_lat.end());

    const double elapsed_sec =
        std::chrono::duration<double>(wall_end - wall_start).count();
    const std::size_t total = all_lat.size();
    const double qps = static_cast<double>(total) / elapsed_sec;
    const double p50_us = static_cast<double>(all_lat[total / 2]) / 1000.0;
    const double p99_us = static_cast<double>(all_lat[(total * 99) / 100]) / 1000.0;
    const double p999_us = static_cast<double>(all_lat[(total * 999) / 1000]) / 1000.0;

    std::cout << std::fixed << std::setprecision(3)
              << "Target: " << host << ":" << port
              << " (" << conns << " conns x " << reqs_per_conn << " reqs, warmup="
              << warmup_per_conn << ")\n"
              << "Total:  " << total << " reqs in " << elapsed_sec << " s\n"
              << std::setprecision(0)
              << "QPS:    " << qps << " req/s | "
              << std::setprecision(1)
              << "P50: " << p50_us << " us | "
              << "P99: " << p99_us << " us | "
              << "P99.9: " << p999_us << " us\n";
    return 0;
}
```

### 编译与运行命令

```sh
# 编译
g++ -O3 -std=c++20 -march=native -DNDEBUG -pthread bench_client.cpp -o bench_client

# 运行（默认：127.0.0.1:8080，4 并发连接 × 5,000 次请求，预热 500 次）
./bench_client

# 自定义高并发压测示例（64 并发连接 × 10,000 次请求，预热 1,000 次）
./bench_client 127.0.0.1 8080 64 10000 1000
```

---

## 5. 请求处理延迟基准测试数据记录

### 5.1 场景 A：4 连接 × 5,000 请求，持续 0.17秒

在无 Pipelining 的串行 Keep-Alive 模型下，吞吐受单次往返延迟（RTT）制约：

$$
\text{QPS} \approx \frac{\text{并发连接数}}{\text{平均单请求 RTT}}
$$

> 4 条连接、无 pipelining 时，每条连接同时只有 1 个在途请求，在途请求数上限为 4，因此 `QPS ≈ 4 / 平均 RTT`。QPS 列与延迟列描述的是同一件事；在平均 RTT ≥ P50 的正常右偏分布下，任一行都应满足 `QPS ≤ 4 / P50`。这张表适合回答"单请求固定开销是多少"，不适合回答"多核容量是多少"——后者需要 64 / 128 连接或更重的 handler，且 Hical 的 sync / async 应在相同线程数下对照（见 2.2）。

> **备注**
>
> * Hical 两行同时改变了路径（`dispatchSync` / `co_await`）和线程数（2 / 4），49,894 与 56,943 的差距不能直接归因于"协程更慢"。本测试的协程 handler 不挂起（直接 `co_return`），协程路径只体现帧分配与调度开销；要比较路径，应在相同线程数下对照。
> * Axum 两行只改变 worker 数。4 连接下线程数接近无关变量，2T 与 4T 的差异应在噪声级别；若出现显著差异，优先检查客户端与服务端是否在同一 4 核上抢核、以及测量窗口是否过短（当前默认约 0.2 s）。
> * 要回答"I/O 与业务线程分离的影响"，需补 `bh_server inline 4` 一行，并与 `bh_server worker 2 2`（同为 4 线程）对照；Hical / Axum 的 4 线程行不能替代该对照（见 2.2 目标 B）。

| 框架与模式                                                                                 | 吞吐（QPS）             | P50 延迟                       | P99 延迟                        |
| :----------------------------------------------------------------------------------------- | :---------------------- | :----------------------------- | :------------------------------ |
| **`bh-http`（PooledString 线性 header + `Dispatch::Inline`，2 线程）**           | **118,547 req/s** | **29.6 $\mu\text{s}$** | **77.2 $\mu\text{s}$**  |
| **`bh-http`（`PooledHashMap`  表示 header + `Dispatch::Inline`，2 线程）**    | **80,327 req/s**  | **39.3 $\mu\text{s}$** | **155.2 $\mu\text{s}$** |
| **`bh-http`（PooledString 线性 header + `Dispatch::Worker`，2 I/O + 2 worker）** | **79,700 req/s**  | **45.2 $\mu\text{s}$** | **108.8 $\mu\text{s}$** |
| **Hical（同步快路径 `dispatchSync`，2 线程）**                                     | 56943 req/s            | 48.7 $\mu\text{s}$          | 111.2 $\mu\text{s}$          |
| **Hical（协程路径 `co_await`，4 线程）**                                           | 49894 req/s             | 53.8 $\mu\text{s}$          | 162.7 $\mu\text{s}$           |
| **Rust Axum（Tokio 2 线程）**                                                        | 67627 req/s            | 49.2 $\mu\text{s}$          | 102.6 $\mu\text{s}$           |
| **Rust Axum（Tokio 4 线程）**                                                        | 71224 req/s            | 46.1 $\mu\text{s}$          | 98.3  $\mu\text{s}$         |
