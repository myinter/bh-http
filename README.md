# bh-http

轻量级 C++20 服务端框架。一套路由可同时服务 HTTP/1.1、HTTP/2 和 HTTP/3，业务处理函数无需判断协议版本。

A lightweight C++20 server framework. The same routes handle HTTP/1.1, HTTP/2 and HTTP/3 without version checks in application code.

- **多种连接共用一个服务。** 同一个 `Server` 可注册 HTTP、WebSocket、TCP 和 UDP，支持 JSON 消息。

  **One server for multiple transports.** Register HTTP, WebSocket, TCP and UDP handlers on one `Server` with JSON support.

- **控制并发和内存。** 分别配置 I/O 线程和工作线程，限制请求体大小和每条连接的待发送数据量。

  **Control concurrency and memory.** Size I/O and worker pools separately and cap request bodies and queued bytes per connection.

- **只链接一个目标。** bh-net 和定制 trantor 编入 `bh::http`。[端口清单](ports/bh-http/vcpkg.json) 已声明 [BHCppHPToolKit](https://github.com/myinter/BHCppHPToolKit)，vcpkg 自动安装。

  **Link one target.** `bh::http` includes bh-net and a patched trantor. The [port manifest](ports/bh-http/vcpkg.json) pulls in BHCppHPToolKit automatically.

[CMake 接入](#cmake) · [协议与 TLS](GUIDE.md#protocols) · [中间件与 Socket](GUIDE.md#development) · [JSON 示例](examples/hello/) · [MIT 许可](LICENSE) · [trantor 许可](third_party/trantor/License)

[CMake integration](#cmake) · [Protocols and TLS](GUIDE.md#protocols) · [Middleware and sockets](GUIDE.md#development) · [JSON example](examples/hello/) · [MIT license](LICENSE) · [trantor license](third_party/trantor/License)

## 路由与请求参数

**Routes and request parameters**

将下面的程序保存为 `main.cpp`。服务默认监听 `127.0.0.1:8080`。运行后执行 `curl http://127.0.0.1:8080/hello/Ada`，应返回 `Hello, Ada!`。

Save this program as `main.cpp`. It listens on `127.0.0.1:8080` by default. Run `curl http://127.0.0.1:8080/hello/Ada` to get `Hello, Ada!`.

```cpp
#include <bh_http/Server.hpp>
#include <iostream>
#include <memory>
#include <string>

int main() {
    bh_http::ServerConfig cfg;
    cfg.ioThreads = 1;
    cfg.workers = 2;
    bh_http::Server server(cfg);
    server.get("/hello/:name", [](const bh_http::Request& req) {
        auto name = req.params().get("name");
        return bh_http::Response::text(bh_http::Status::Ok,
                                       "Hello, " + std::string(name) + "!");
    });
    return server.run();
}
```

用 `req.params().get("name")` 读取路径参数，`req.queryParam("page", "1")` 读取查询参数，`req.header("content-type")` 读取小写键名对应的请求头，`req.body()` 读取正文。跨回调使用前先复制这些视图。

Read path parameters with `req.params().get("name")`, query values with `req.queryParam("page", "1")`, headers with lowercase keys such as `req.header("content-type")` and the body with `req.body()`. Copy borrowed views before retaining them beyond the callback.

以下路由和监听器在 `server.run()` 前注册。配置项在构造 `Server` 前设置。

Register routes and listeners before `server.run()`. Set configuration fields before constructing `Server`.

### 路由组、中间件与本地测试

**Route groups, middleware and local tests**

在注册路由前用 `use` 添加中间件。调用 `next(req)` 继续处理，直接返回响应可提前结束。`group` 为一组路由添加前缀。用 `dispatchLocal` 测试路由，无需发起网络请求。

Install middleware with `use` before registering routes. Call `next(req)` to continue or return a response to stop early. Use `group` to share a prefix and `dispatchLocal` to test routing without network traffic.

```cpp
server.use([](bh_http::Request& req, bh_http::Next next) {
    auto res = next(req);
    res.addHeader("X-Service", "demo");
    return res;
});
auto api = server.group("/api");
api.get("/health", [](const bh_http::Request&) {
    return bh_http::Response::text(bh_http::Status::Ok, "ready");
});
bh_http::Request check(bh_http::Method::Get, "/api/health");
if (server.dispatchLocal(check).body() != "ready") return 1;
```

### JSON、响应与文件

**JSON, responses and files**

默认启用 JSON。下面的 `POST /echo` 用 yyjson 解析并回显正文，解析失败时返回 400。`put`、`delete_`、`options` 使用相同的处理函数签名。

JSON is enabled by default. This `POST /echo` handler parses the body with yyjson and echoes it, returning 400 on invalid input. Use the same handler signature for `put`, `delete_` and `options`.

```cpp
server.post("/echo", [](const bh_http::Request& req) {
    auto doc = req.parseJson();
    if (!doc)
        return bh_http::Response::text(bh_http::Status::BadRequest, "Invalid JSON");
    return bh_http::Response::json(bh_http::Status::Ok, yyjson_doc_get_root(doc.get()));
});
```

```sh
curl -H 'Content-Type: application/json' -d '{"ok":true}' http://127.0.0.1:8080/echo
```

构造 `bh_http::Response res` 后，可用 `res.setBody(text)` 复制正文、`res.setPooledBody(std::move(body))` 转移池化字符串，或用 `res.setSharedBody(shared)` 共享只读正文。文件响应使用 `res.sendFile(path, size, offset)`，路径由服务端确定。HTTP/2 和 HTTP/3 目前需将文件内容读入响应预算内的内存。

For a `bh_http::Response res`, copy text with `res.setBody(text)`, move a pooled string with `res.setPooledBody(std::move(body))` or share an immutable body with `res.setSharedBody(shared)`. Use `res.sendFile(path, size, offset)` with a server-selected path. HTTP/2 and HTTP/3 currently buffer file contents within the response budget.

响应元数据可用 `res.setContentType("text/plain")`、`res.setCacheControl("no-store")` 和 `res.setCookie(cookie)` 设置。通过 `req.header("cookie")` 读取原始 Cookie 请求头。

Use `res.setContentType("text/plain")`, `res.setCacheControl("no-store")` and `res.setCookie(cookie)` for response metadata. Read the raw Cookie header with `req.header("cookie")`.

## WebSocket、TCP 和 UDP

**WebSocket, TCP and UDP**

WebSocket 文本消息和 TCP 帧可以共用下面的 JSON 回调。TCP 每帧以四字节大端长度开头。UDP 每个数据报携带一个 JSON 文档。

WebSocket text messages and TCP frames can share this JSON callback. Prefix each TCP frame with a four-byte big-endian length. Send one JSON document per UDP datagram.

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

处理原始数据时，分别使用 `onMessage`、`onPacket` 和 `onDatagram`。TCP 可改用 `DelimiterCodec` 按分隔符拆包，或用 `RawStreamCodec` 自行处理字节流边界。

For raw data, use `onMessage`, `onPacket` and `onDatagram` respectively. TCP also supports `DelimiterCodec` for delimited records and `RawStreamCodec` for application-defined framing.

### 连接与房间

**Connections and rooms**

用 `server.hub()` 管理连接。下面演示加入房间、广播文本和离开房间。认证成功后还可用 `bindUser(userId, ch)` 绑定用户，再用 `sendToUser(userId, payload, false)` 单播文本。`false` 表示文本帧。

Manage connections through `server.hub()`. This example joins a room, broadcasts text and leaves on disconnect. After authentication, call `bindUser(userId, ch)` and then `sendToUser(userId, payload, false)` for direct messages. The final `false` selects text frames.

```cpp
server.ws("/room", {
    .onOpen = [&server](const bh_net::ChannelPtr& ch, const bh_http::Request&) {
        server.hub().joinRoom("lobby", ch);
        auto msg = bh_net::ConnectionHub::makeSharedPayload("welcome");
        server.hub().broadcastRoom("lobby", msg, false);
    },
    .onClose = [&server](const bh_net::ChannelPtr& ch) {
        server.hub().leaveRoom("lobby", ch->id());
    }
});
```

通过 `ch->setHighWaterMark(bytes, callback)` 监测待发送字节数。回调收到积压量时可暂停生产消息。主动离开房间用 `leaveRoom(roomId, ch->id())`，解除用户绑定用 `unbindUser(userId, ch->id())`。

Use `ch->setHighWaterMark(bytes, callback)` to monitor pending output. Pause message production when the callback reports a backlog. Use `leaveRoom(roomId, ch->id())` to leave a room and `unbindUser(userId, ch->id())` to detach a user.

## TLS、HTTP/2 与 HTTP/3

**TLS, HTTP/2 and HTTP/3**

默认使用 HTTP/1.1。要复用已有路由，在文末清单中启用协议功能，并在构造 `Server` 前添加以下配置。HTTPS 使用 TCP，QUIC 使用同一端口号的 UDP。IPv6 本机监听可将 `cfg.host` 设为 `"::1"`。

HTTP/1.1 is the default. Enable the desired features in the manifest at the end and set these fields before constructing `Server`. Existing handlers work across versions. HTTPS uses TCP and QUIC uses UDP on the same port number. Use `cfg.host = "::1"` for IPv6 loopback.

```cpp
cfg.port = 8443;
cfg.tlsCertPath = "/path/to/fullchain.pem";
cfg.tlsKeyPath = "/path/to/privkey.pem";
cfg.enableHttp2 = true;
cfg.enableHttp3 = true;
cfg.allowQuicMigration = true;
```

连接迁移默认开启。0-RTT 默认关闭。仅对允许重放的公开 GET 路径设置 `cfg.earlyDataGetPaths = {"/api/health"}`。不符合条件的早期请求返回 425。

Connection migration is on by default. 0-RTT is off by default. Set `cfg.earlyDataGetPaths = {"/api/health"}` only for public, replay-safe GET routes. Ineligible early requests receive 425.

### QUIC 资源限制与统计

**QUIC resource limits and counters**

在构造 `Server` 前通过 `cfg` 调整下列默认值。总连接数包含未完成握手。共享预算覆盖 ngtcp2、nghttp3 的协议分配及框架记录的请求和响应数据，不包含 OpenSSL 和应用的全部内存。单 IP 上限设为 0 可关闭，使用共享出口时需按实际情况调整。

Set these defaults on `cfg` before constructing `Server`. The total includes handshakes. The shared budget covers ngtcp2 and nghttp3 allocations and accounted request and response data. OpenSSL and application allocations can consume additional memory. Tune the per-IP cap for shared addresses or set it to zero to disable it.

```cpp
cfg.maxQuicConnections = 512;
cfg.maxPendingQuicHandshakes = 128;
cfg.quicHandshakeTimeoutMs = 5000;
cfg.maxQuicConnectionsPerIp = 32;
cfg.maxQuicStreamsPerConnection = 128;
cfg.maxQuicMemoryBytes = 256 * 1024 * 1024;
```

通过 `server.quicStats()` 读取当前连接数、握手数、预算占用和累计拒绝次数。详见[统计说明](GUIDE.md#quic-stats)。

Call `server.quicStats()` for connection, handshake, memory and rejection counters. See the [counter reference](GUIDE.md#quic-stats).

## 并发、定时器与停机

**Concurrency, timers and shutdown**

`ioThreads` 控制网络线程，`workers` 控制业务线程，`coroutinesPerWorker` 限制每个工作线程的协程数。通过 `maxBodyBytes` 和 `maxQueuedResponseBytes` 限制请求正文与单连接待发数据。普通路由默认使用 `Dispatch::Worker`。`Dispatch::Inline`、Socket 和定时器回调应避免阻塞。

Use `ioThreads` for network threads, `workers` for application threads and `coroutinesPerWorker` for per-worker concurrency. Limit request bodies and queued bytes per connection with `maxBodyBytes` and `maxQueuedResponseBytes`. Most routes default to `Dispatch::Worker`. Keep `Dispatch::Inline` handlers, socket callbacks and timers nonblocking.

```cpp
server.scheduleAfter(1.0, [] { std::clog << "one second elapsed\n"; });
server.scheduleEvery(60.0, [] { std::clog << "heartbeat\n"; });
server.onShutdown([] { std::clog << "shutting down\n"; });
```

`run()` 阻塞直到服务停止。嵌入其他程序时改用 `start()`，保持实例存活，在宿主退出前调用 `stop()`。`drainTimeoutMs` 控制停机时等待网络排空的时长。

`run()` blocks until shutdown. For an embedded server, call `start()`, keep the instance alive and call `stop()` before the host exits. Set `drainTimeoutMs` to bound the network drain period.

<a id="cmake"></a>

## 在 CMake 中引入

**CMake integration**

0.1.5 支持 HTTP/3 客户端。安装时启用 `http3` 特性，在协程中使用 HTTPS 地址。默认校验证书，每个请求建立独立 QUIC 连接，失败时不会自动降级。也可在 `Auto` 模式设置 `enableHttp3 = true`。

Version 0.1.5 adds HTTP/3 client support. Enable the `http3` feature and use an HTTPS URL inside a coroutine. Each request opens a separate QUIC connection with certificate verification enabled by default and no automatic fallback. In `Auto` mode, set `enableHttp3 = true` to opt in.

```cpp
#include <bh_http/HttpClient.hpp>

// 在协程内使用现有 I/O 循环。Use an existing I/O loop inside a coroutine.
bh_http::HttpClientConfig cfg;
cfg.version = bh_http::HttpVersion::Http3;
bh_http::HttpClient client(loop, cfg);
auto reply = co_await client.get("https://example.com/");
```

0.1.4 新增 HTTP、WebSocket、TCP 和 UDP 客户端，扩展池化与 SIMD，并可通过 `ServerConfig::threadAffinitySelector` 按线程角色选择 CPU。绑核效果取决于平台。JSON 功能只依赖 yyjson。请重新编译应用。

Version 0.1.4 adds HTTP, WebSocket, TCP and UDP clients, expands pooling and SIMD, and exposes per-role CPU selection through `ServerConfig::threadAffinitySelector`. Affinity depends on platform support. JSON support now requires only yyjson. Rebuild your application.

0.1.3 优化了请求头存储、路由、SIMD 扫描及 WebSocket 处理。升级后请使用匹配的头文件重新编译应用。三个 HTTP 版本均可使用 `ServerConfig::forceHeaderMap = true` 强制启用哈希表。

Version 0.1.3 optimizes header storage, routing, SIMD scanning and WebSocket processing. Rebuild applications with matching headers. Set `ServerConfig::forceHeaderMap = true` to use a hash map for all three HTTP versions.

0.1.2 修复了 HTTP/1.1、HTTP/2 和 HTTP/3 中注册取消回调与断连并发发生时的数据竞争。请更新两个 overlay 目录并重新编译应用。`ServerConfig` 自 0.1.1 起增加了字段，旧头文件与新静态库不能混用。

Version 0.1.2 fixes a race between cancellation callback registration and disconnects in HTTP/1.1, HTTP/2 and HTTP/3. Refresh the overlay directories and rebuild your application. The `ServerConfig` layout introduced in 0.1.1 requires matching headers and binaries.

将第一个示例保存为 `main.cpp`，在同一目录创建下面两个文件。需要 CMake 3.20+、C++20 编译器和已初始化的 vcpkg。将 `VCPKG_ROOT` 指向 vcpkg 根目录。

Save the first example as `main.cpp` and create these two files beside it. Use CMake 3.20+, a C++20 compiler and a bootstrapped vcpkg. Set `VCPKG_ROOT` to its root directory.

在 `vcpkg.json` 中只声明 `bh-http` 即可。保留 `ports/bh-http` 和 `ports/bhcpphptoolkit` 两个端口，vcpkg 会自动安装工具库和默认 JSON 依赖。

List only `bh-http` in `vcpkg.json`. Keep both `ports/bh-http` and `ports/bhcpphptoolkit` so vcpkg can resolve the toolkit and default JSON dependencies.

`vcpkg.json`

```json
{ "dependencies": ["bh-http"] }
```

如需同时启用 HTTP/2 和 HTTP/3，安装 pkg-config，并将上面的清单替换为以下内容。

To enable HTTP/2 and HTTP/3 together, install pkg-config and replace the manifest above with this one.

```json
{ "dependencies": [{ "name": "bh-http", "features": ["json", "http2", "http3"] }] }
```

`CMakeLists.txt`

```cmake
cmake_minimum_required(VERSION 3.20)
project(demo LANGUAGES CXX)
find_package(bh-http CONFIG REQUIRED)
add_executable(demo main.cpp)
target_link_libraries(demo PRIVATE bh::http)
```

在项目根目录执行以下命令。多配置生成器的可执行文件位于 `build/Release/`。

Run these commands from the project root. Multi-config generators place the executable in `build/Release/`.

```sh
git clone --depth 1 https://github.com/myinter/bh-http.git
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
  -DVCPKG_OVERLAY_PORTS="$PWD/bh-http/ports"
cmake --build build --config Release
./build/demo
```


## 性能基准（Performance Benchmarks）

以下为 Apple M1（8 核 ARM64，NEON，Apple Clang 21.0.0，`Release -O3`）下运行 `bh-bench` 的实测数据。

These reference results were measured with `bh-bench` on an Apple M1 (8 cores, ARM64 NEON, Apple Clang 21.0.0, Release -O3). Throughput varies by hardware and workload.

| 测试项 / Benchmark | 实测结果 / Result |
| --- | --- |
| **SIMD `findCRLF`**（4 KiB headers，NEON） | **20.61 GB/s**（vs `memchr` **1.14×**） |
| **SIMD `xorMask4`**（64 KiB WebSocket frame，NEON） | **47.68 GB/s**（vs scalar **18.97×**） |
| **`HttpParser`**（HTTP/1.1 GET, 12 headers） | **380.9 K req/s**（2.63 µs/req，182.8 MB/s） |
| **`Router::match()`**（static / single / multiple parameters） | **23.6 M / 19.8 M / 11.2 M ops/s**（42.3 / 50.6 / 89.5 ns/op） |
| **`CoroutinePool`**（4 Worker，200K tasks） | **3.90 M tasks/s**（256.3 ns/task） |
| **`ConnectionHub`**（broadcast to 1,000 recipients） | **49.14 M deliveries/s**（20.35 µs/次） |
| **HTTP/1.1 Keep-Alive loopback**（4 connections，Inline / Worker） | **59.7 K / 62.7 K req/s**（P50 **40.8 / 56.6 µs**） |
