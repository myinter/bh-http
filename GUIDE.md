# bh-http 开发指南

**Developer guide**

[返回快速开始](README.md)

[Back to the quick start](README.md)

**一个处理函数服务 HTTP/1.1、HTTP/2 和 HTTP/3。** 在同一个 C++20 服务中注册 HTTP 路由、WebSocket、TCP 和 UDP。框架负责 TLS 协商、流调度与回包。

**One handler for HTTP/1.1, HTTP/2 and HTTP/3.** Register HTTP routes, WebSocket, TCP and UDP on one C++20 server. The framework handles TLS negotiation, stream dispatch and response delivery.

[依赖](#dependencies) · [安装](#install) · [示例](#example) · [协议](#protocols) · [开发指南](#development)

[Dependencies](#dependencies) · [Install](#install) · [Example](#example) · [Protocols](#protocols) · [Development](#development)

<a id="dependencies"></a>

## 必需依赖

**Required dependencies**

**bh-http 依赖 [BHCppHPToolKit](https://github.com/myinter/BHCppHPToolKit)。** 在 [bh-http 的端口清单](ports/bh-http/vcpkg.json) 中，`dependencies` 的第一项是 `bhcpphptoolkit`。下方摘录列出运行库依赖，省略了构建工具。

**bh-http requires [BHCppHPToolKit](https://github.com/myinter/BHCppHPToolKit).** The first entry in the [port manifest](ports/bh-http/vcpkg.json) is `bhcpphptoolkit`. This excerpt omits the build tools.

```json
{
  "name": "bh-http",
  "dependencies": [
    "bhcpphptoolkit",
    "openssl"
  ]
}
```

**应用端**只使用 HTTP 或 Socket API 时，在自己的 `vcpkg.json` 中写 `"bh-http"` 即可。请保留 [ports/bh-http](ports/bh-http/) 和 [ports/bhcpphptoolkit](ports/bhcpphptoolkit/) 两个目录。vcpkg 自动安装工具库 0.2.0，[CMake](CMakeLists.txt) 通过 `bh::http` 公开传递 `BHCppHPToolKit::BHCppHPToolKit`。[安装包配置](cmake/bh-httpConfig.cmake.in) 也会查找该依赖。

**Applications** using only HTTP or socket APIs need just `"bh-http"` in their own `vcpkg.json`. Keep both [ports/bh-http](ports/bh-http/) and [ports/bhcpphptoolkit](ports/bhcpphptoolkit/). vcpkg installs toolkit 0.2.0 automatically. [CMake](CMakeLists.txt) propagates `BHCppHPToolKit::BHCppHPToolKit` through `bh::http`, and the [installed package configuration](cmake/bh-httpConfig.cmake.in) resolves the dependency.

<a id="install"></a>

## 使用 vcpkg 安装

**Installing with vcpkg Overlay Ports**

[bh-net](bh_net/) 和[定制 trantor](third_party/trantor/) 均编入同一个静态库。只链接 `bh::http`。保留 `bh_net` 命名空间供 Socket API 使用。不要同时链接系统 trantor，二者共享符号名。

The static archive contains bh-net and the patched trantor. Link only `bh::http`. Socket APIs keep the `bh_net` namespace. Avoid linking a second trantor because the two implementations share symbol names.

需要 CMake 3.20+、C/C++20 编译器、Git 和已引导的 vcpkg。以下命令使用 POSIX shell，`VCPKG_ROOT` 指向 vcpkg 根目录。主分支的 `ports/` 可以单独复制到项目中，保留两个子目录。

Use CMake 3.20+, C and C++20 compilers, Git and a bootstrapped vcpkg. These POSIX commands assume `VCPKG_ROOT` points to its root. You can copy just the main branch’s `ports/` directory into your project. Keep both subdirectories.

### 清单模式

**Manifest mode**

```sh
git clone --depth 1 https://github.com/myinter/bh-http.git
cd bh-http
cmake -S examples/hello -B out/hello -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
  -DVCPKG_OVERLAY_PORTS="$PWD/ports"
cmake --build out/hello --config Release -j 4
./out/hello/hello
```

多配置生成器的程序位于 `out/hello/Release/`。自己的工程只需复制 [hello](examples/hello/) 的三个文件，保持 overlay 路径指向本仓库。清单文件 `vcpkg.json` 如下。

Multi-config generators put the executable under `out/hello/Release/`. Copy the three demo files to start a project and keep the overlay pointing at this checkout. Use this manifest.

```json
{ "dependencies": ["bh-http"] }
```

两个 overlay 端口分别下载 bh-http 0.1.6 和 BHCppHPToolKit 0.2.0，并校验 SHA512。OpenSSL 和默认 JSON 依赖来自内置注册表。如果应用直接调用工具库 API，建议在应用清单中显式列出两个库。

The overlay ports download bh-http 0.1.6 and BHCppHPToolKit 0.2.0 and verify their SHA512 hashes. OpenSSL and the default JSON dependencies come from the built-in registry. If your application calls toolkit APIs directly, declare both libraries explicitly.

```json
{ "dependencies": ["bh-http", "bhcpphptoolkit"] }
```

### 经典模式

**Classic mode**

在 bh-http 根目录运行。切换模式时使用新构建目录。标签 v0.1.6 中的端口从相邻源码构建，使用该标签时保留完整仓库。

Run at the bh-http root. Use a separate build directory for classic mode. The port in tag v0.1.6 builds from its adjacent sources. Keep that checkout intact when using the tag.

```sh
"$VCPKG_ROOT/vcpkg" install bh-http --classic --overlay-ports="$PWD/ports"
cmake -S examples/hello -B out/classic -DVCPKG_MANIFEST_MODE=OFF \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake"
cmake --build out/classic --config Release
```

<a id="example"></a>

## 最小服务

**Minimal server**

`CMakeLists.txt`

```cmake
cmake_minimum_required(VERSION 3.20)
project(hello LANGUAGES C CXX)
find_package(bh-http CONFIG REQUIRED)
add_executable(hello main.cpp)
target_link_libraries(hello PRIVATE bh::http)
```

`main.cpp`

```cpp
#include <bh_http/Server.hpp>
#include <string>

int main() {
    bh_http::ServerConfig cfg;
    cfg.host = "127.0.0.1";
    cfg.port = 8080;
    cfg.ioThreads = 1;
    cfg.workers = 2;

    bh_http::Server server(cfg);
    server.get("/hello/:name", [](const bh_http::Request& req) {
        auto name = req.params().get("name");
        return bh_http::Response::text(bh_http::Status::Ok,
                                       "Hello, " + std::string(name) + "!");
    });
#ifdef BH_HTTP_ENABLE_JSON
    server.post("/echo", [](const bh_http::Request& req) {
        auto doc = req.parseJson();
        if (!doc) {
            return bh_http::Response::text(bh_http::Status::BadRequest, "Invalid JSON");
        }
        return bh_http::Response::json(bh_http::Status::Ok, yyjson_doc_get_root(doc.get()));
    });
#endif
    return server.run();
}
```

### 验证

**Verify**

等待服务启动后，在另一个终端执行。按 Ctrl+C 停止示例。

Once the server is listening, run these in another terminal. Press Ctrl+C to stop the demo.

```sh
curl -fsS http://127.0.0.1:8080/hello/Ada
# Hello, Ada!

curl -fsS http://127.0.0.1:8080/echo \
  -H 'Content-Type: application/json' -d '{"ok":true}'
# {"ok":true}
```

默认启用 JSON。向 `/echo` 提交格式错误的 JSON 会得到 HTTP 400。关闭 JSON 后，此示例只注册 GET 路由。

JSON is enabled by default. Invalid JSON sent to `/echo` returns HTTP 400. With JSON disabled the example registers only the GET route.

<a id="protocols"></a>

## 协议与构建选项

**Protocols and build options**

| 功能 | CMake 默认值 | 运行时 |
| --- | --- | --- |
| HTTP/1.1 | 内置 | `127.0.0.1:8080` |
| JSON | `BH_HTTP_ENABLE_JSON=ON` | 内置定制 yyjson，兼容 JsonCpp |
| HTTP/2 | `BH_HTTP_ENABLE_H2=OFF` | `cfg.enableHttp2 = true`，TLS ALPN `h2` |
| HTTP/3 | `BH_HTTP_ENABLE_H3=OFF` | `cfg.enableHttp3 = true`，QUIC / TLS 1.3 / UDP |
| WebSocket | 内置 | HTTP/1.1 Upgrade，RFC 6455 |
| TCP / UDP | 内置 | `listenTcp()` / `listenUdp()` |

| Feature | CMake default | Runtime |
| --- | --- | --- |
| HTTP/1.1 | Built in | `127.0.0.1:8080` |
| JSON | `BH_HTTP_ENABLE_JSON=ON` | Bundled yyjson with JsonCpp compatibility |
| HTTP/2 | `BH_HTTP_ENABLE_H2=OFF` | `cfg.enableHttp2 = true`, TLS ALPN `h2` |
| HTTP/3 | `BH_HTTP_ENABLE_H3=OFF` | `cfg.enableHttp3 = true`, QUIC / TLS 1.3 / UDP |
| WebSocket | Built in | HTTP/1.1 Upgrade, RFC 6455 |
| TCP / UDP | Built in | `listenTcp()` / `listenUdp()` |

### TLS 与多协议

**TLS and multiple protocols**

H2 和 H3 可以分别启用。H2 需要 pkg-config 和 nghttp2 ≥ 1.61。H3 需要 pkg-config、OpenSSL ≥ 3.5、ngtcp2 ≥ 1.26（含 `libngtcp2_crypto_ossl`）和 nghttp3 ≥ 1.19。

H2 and H3 are independent features. Install pkg-config. H2 requires nghttp2 ≥ 1.61. H3 needs OpenSSL ≥ 3.5, ngtcp2 ≥ 1.26 with libngtcp2_crypto_ossl, and nghttp3 ≥ 1.19.

清单启用全部功能时使用下列文件，重新配置后再构建。经典模式可将包名改成 `'bh-http[json,http2,http3]'`。只需 HTTP/1.1 且不使用 JSON 时设 `"default-features": false` 并省略 features。

For all features use this manifest and reconfigure. In classic mode request `'bh-http[json,http2,http3]'`. For HTTP/1.1 without JSON set `"default-features": false` and omit features.

```json
{ "dependencies": [{ "name": "bh-http", "features": ["json", "http2", "http3"] }] }
```

在构造 `Server` **之前**加入以下配置，并按实际情况替换证书路径。

Add this **before** constructing `Server` and supply your own certificate paths.

```cpp
cfg.port = 8443;
cfg.tlsCertPath = "/path/to/fullchain.pem";
cfg.tlsKeyPath = "/path/to/privkey.pem";
cfg.enableHttp2 = true;
cfg.enableHttp3 = true;
```

```sh
curl --http2 https://localhost:8443/hello/Ada
curl --http3-only https://localhost:8443/hello/Ada
```

使用受信任的本地证书和支持对应协议的 curl。

Use a trusted localhost certificate and a curl build with the requested protocol.

- **端口** — 同一固定端口号上，TCP 提供 HTTPS，UDP 提供 QUIC。H1/H2 响应通过 `Alt-Svc` 通告 H3。反向代理需正确映射对外端口。

  **Ports** — TCP serves HTTPS and UDP serves QUIC on the same fixed port number. H1/H2 advertise H3 through `Alt-Svc`. Account for public port mappings at the reverse proxy.

- **IPv6** — 设置 `cfg.host = "::1"`，URL 写为 `https://[::1]:8443/hello/Ada`。

  Use `cfg.host = "::1"` for IPv6 loopback and bracket the address in the URL.

- **QUIC** — `allowQuicMigration` 默认开启。框架的 `earlyDataGetPaths` 默认为空。只可添加允许重放的公开 GET 路径。提前发送的非允许请求会收到 425。

  Client migration is enabled by default. The framework leaves `earlyDataGetPaths` empty. Allow only replay-safe public GET paths. Disallowed early requests receive 425. See [RFC 8470](https://www.rfc-editor.org/rfc/rfc8470.html).

<a id="development"></a>

## 开发指南

**Development**

| 任务 | API |
| --- | --- |
| 注册路由 | `get`, `post`, `put`, `delete_`, `options` |
| 路由组与中间件 | [`server.group()`, `server.use()`](include/bh_http/Router.hpp) |
| 读取参数 | [`req.params().get("id")`, `req.queryParam("q")`, `req.header("origin")`](include/bh_http/HttpTypes.hpp) |
| 返回数据 | `Response::text`, `Response::json`, `setBody`, `setSharedBody`, `sendFile` |
| 进程内路由测试 | `server.dispatchLocal(req)` |
| 生命周期 | `run()`, `start()`, `stop()`, `onShutdown()` |

| Task | API |
| --- | --- |
| Register routes | `get`, `post`, `put`, `delete_`, `options` |
| Groups and middleware | [`server.group()`, `server.use()`](include/bh_http/Router.hpp) |
| Read parameters | [`req.params().get("id")`, `req.queryParam("q")`, `req.header("origin")`](include/bh_http/HttpTypes.hpp) |
| Send a response | `Response::text`, `Response::json`, `setBody`, `setSharedBody`, `sendFile` |
| In-process routing tests | `server.dispatchLocal(req)` |
| Lifecycle | `run()`, `start()`, `stop()`, `onShutdown()` |

### 路由组与中间件

**Route groups and middleware**

在注册路由前添加中间件。调用 `next(req)` 继续处理，直接返回响应可提前结束请求。下例为响应添加标头，并注册 `GET /api/health`。

Register middleware before routes. Call `next(req)` to continue or return a response to short-circuit. This adds a header and registers `GET /api/health`.

```cpp
server.use([](bh_http::Request& req, bh_http::Next next) {
    auto response = next(req);
    response.addHeader("X-Service", "demo");
    return response;
});
auto api = server.group("/api");
api.get("/health", [](const bh_http::Request&) {
    return bh_http::Response::text(bh_http::Status::Ok, "ready");
});
```

### WebSocket、TCP 和 UDP

**WebSocket, TCP and UDP**

以下代码放在示例的 `server.run()` 之前，需启用 JSON。TCP 的每一帧由 4 字节大端长度和 JSON 正文组成。UDP 每个数据报一个文档。WebSocket 完整文本消息交给 `onJson`，二进制消息交给 `onMessage`。

Insert this before `server.run()` with JSON enabled. TCP frames use a four-byte big-endian length followed by JSON. UDP carries one document per datagram. WebSocket delivers complete text messages to `onJson` and binary messages to `onMessage`.

```cpp
auto echo = [](const bh_net::ChannelPtr& ch, bh_net::json::Document doc) {
    if (!doc) {
        ch->send(R"({"error":"Invalid JSON"})", false);
        return;
    }
    ch->sendJson(yyjson_doc_get_root(doc.get()));
};
server.ws("/ws/echo", {.onJson = echo});
server.listenTcp("127.0.0.1", 9001,
    std::make_shared<bh_net::LengthFieldCodec>(), {.onJson = echo});
server.listenUdp("127.0.0.1", 9002, {
    .onJson = [](bh_net::UdpEndpoint& udp, const bh_net::UdpPeer& peer,
                 bh_net::json::Document doc) {
        if (doc) udp.sendJson(peer, yyjson_doc_get_root(doc.get()));
    }
});
```

### 并发与资源

**Concurrency and limits**

- HTTP 路由默认使用 `Dispatch::Worker`，OPTIONS 默认使用 `Dispatch::Inline`。Inline 和 Socket 回调运行在 I/O 线程，避免阻塞操作。

  HTTP handlers default to `Dispatch::Worker`. OPTIONS defaults to `Dispatch::Inline`. Keep inline handlers and socket callbacks short because they run on I/O threads.

- 不要跨回调保存请求视图或 JSON 裸节点。异步任务需要复制请求数据或移动整个 JSON 文档。

  Request views and raw JSON nodes are borrowed. Copy request data or transfer the owning document before asynchronous work.

- H1 按请求顺序回包。H2/H3 按流独立完成，文件按窗口读取。[`IHttpStream`](include/bh_http/HttpStream.hpp) 的通用增量输出接口尚未实现。

  H1 preserves response order. H2/H3 complete streams independently and read files in windows. General incremental output on [`IHttpStream`](include/bh_http/HttpStream.hpp) is pending.

| ServerConfig | 默认值 | 范围 |
| --- | ---: | --- |
| `maxBodyBytes` | 2 MiB | 请求正文 |
| `maxWsMessageBytes` | 4 MiB | WebSocket 消息 |
| `maxPipelineDepth` | 32 | H1 单连接队列 |
| `maxQueuedResponseBytes` | 8 MiB | 单连接待发响应与文件窗口 |
| `maxBlockingQueuedJobs` / `maxBlockingQueuedBytes` | 1024 / 16 MiB | 每个本地阻塞队列的任务数与声明字节数 |
| `maxQuicConnections` | 512 | QUIC 监听器 |
| `drainTimeoutMs` | 2000 | 停机时网络排空等待 |

| ServerConfig | Default | Scope |
| --- | ---: | --- |
| `maxBodyBytes` | 2 MiB | Request body |
| `maxWsMessageBytes` | 4 MiB | WebSocket message |
| `maxPipelineDepth` | 32 | H1 queue per connection |
| `maxQueuedResponseBytes` | 8 MiB | Queued responses and file windows per connection |
| `maxBlockingQueuedJobs` / `maxBlockingQueuedBytes` | 1024 / 16 MiB | Jobs and declared bytes per local blocking queue |
| `maxQuicConnections` | 512 | QUIC listener |
| `drainTimeoutMs` | 2000 | Network drain on shutdown |

<a id="quic-stats"></a>

### QUIC 统计与回收

**QUIC counters and cleanup**

`server.quicStats()` 返回线程安全的近似快照。当前值为 `activeConnections`、`pendingHandshakes`、`memoryBytes`。累计值包括 `admitted`、`handshakesCompleted`、`handshakeTimeouts` 和 `randomFailures`。连接、握手、IP、内存和流限制分别记录在 `connectionRejects`、`pendingRejects`、`ipRejects`、`memoryRejects` 和 `streamRejects` 中。重传可能重复触发拒绝，内存拒绝按分配请求计数。连接迁移到新 IP 时重新检查配额。最后一个流引用释放后才归还对应预算。

`server.quicStats()` returns a thread-safe, approximate snapshot. Current gauges are `activeConnections`, `pendingHandshakes` and `memoryBytes`. Totals include `admitted`, `handshakesCompleted`, `handshakeTimeouts` and `randomFailures`. The rejection counters cover connection, pending handshake, IP, allocation and stream limits. Retransmissions can trigger repeated rejections. Memory rejections count failed reservations. Migration checks the new IP quota. A stream retains its budget until its last reference is released.

`memoryBytes` 记录协议预算的逻辑字节数；`protocolPoolBytes` 和 `protocolPoolPeakBytes` 分别记录协议分配当前及峰值池槽容量。池槽容量包含分配器的对齐与尺寸分级开销。

`memoryBytes` measures logical protocol budget usage. `protocolPoolBytes` and `protocolPoolPeakBytes` report current and peak pool slot capacity for protocol allocations, including allocator size class overhead.

### 验证 HTTP/3 资源限制

**Testing HTTP/3 resource limits**

独立构建时启用 `-DBH_HTTP_ENABLE_H3=ON -DBH_HTTP_BUILD_QUIC_TESTS=ON`。将 `BH_HTTP_TEST_PYTHON` 指向已安装 aioquic 的 Python 3.10+ 解释器，可运行监听器测试。该测试使用本地回环地址、临时证书和独立端口。

For standalone builds, enable `-DBH_HTTP_ENABLE_H3=ON -DBH_HTTP_BUILD_QUIC_TESTS=ON`. Set `BH_HTTP_TEST_PYTHON` to Python 3.10+ with aioquic installed to run the listener test. It uses loopback, temporary certificates and an ephemeral port.

```sh
ctest --test-dir build -R quic --output-on-failure
```

## 生命周期与许可

**Lifecycle and license**

`run()` 阻塞直到停止。嵌入其他应用时使用 `start()`，保持 Server 存活，在宿主退出前调用 `stop()`。使用 `onShutdown()` 注册清理逻辑。

`run()` blocks until shutdown. Embedded applications can call `start()`, keep the server alive and call `stop()` before host shutdown. Register cleanup with `onShutdown()`.

[MIT 许可证 © 2026 myinter](LICENSE) · [trantor 许可证](third_party/trantor/License)

[MIT © 2026 myinter](LICENSE) · [trantor license](third_party/trantor/License)
