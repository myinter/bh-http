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

### 写入式 Inline 路由

同步路由可以直接填充响应。无中间件且连接可直接写入时，框架复用 I/O 线程上的响应槽；Worker、中间件和排队路径仍通过普通响应适配器执行。

```cpp
server.get("/health", [](const bh_http::Request&, bh_http::Response& res) {
    res.setContentType(bh_http::Response::ContentTypeKind::TextUtf8);
    res.setBody("ok");
}, bh_http::Dispatch::Inline);
```

写入式重载默认使用 `Dispatch::Inline`，原来返回 `Response` 的重载保持原有默认值。回调返回后不得保存请求、响应或其视图的引用。响应槽在每次调用结束后清理；正文保留上限为 8 KiB，响应头数组保留上限为 8 项。请求半包或需要跨线程时会转入独立句柄。

Build with `BH_HTTP_REQUEST_POOL_STATS=ON` and `BH_HTTP_RESPONSE_REUSE_STATS=ON` to count request promotions, response metadata creation and body growth. Instrumentation affects timing; use a build with both options off for throughput comparisons.

### 路由组、中间件与本地测试

**Route groups, middleware and local tests**

在注册路由前用 `use` 添加中间件。调用 `next(req)` 继续处理，直接返回响应可提前结束。`group` 为一组路由添加前缀。用 `dispatchLocal` 测试路由，无需发起网络请求。

Install middleware with `use` before registering routes. Call `next(req)` to continue or return a response to stop early. Use `group` to share a prefix and `dispatchLocal` to test routing without network traffic.

Async routes also run synchronous middleware. The middleware stack uses a separate bounded BlockingIo pool while the handler runs on its selected executor. Its stream supports one complete response; incremental output through this bridge is unsupported.

异步路由也执行同步中间件。中间件栈使用独立的有界 BlockingIo 池，处理函数仍在选定的执行器运行。该适配流支持一次完整响应，暂不支持增量输出。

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

本源码树将定制 yyjson 编入 `bh::http`。启用 JSON 时可直接包含 `<yyjson.h>`，无需安装 yyjson。`Server::start()` 预选字符串解析和写入路径，提前调用时由首次使用线程安全地初始化。可用 `bh_yyjson_simd_backend()` 查询。长字符串可批量校验 ASCII、常见三字节中文和以 F0 开头的四字节 Emoji，AVX-512 路径在 128 字节以下使用 AVX2。短键优先内联处理，常用单字符转义可连续编解码。其余序列由原逻辑处理。

This source tree bundles yyjson in `bh::http`. With JSON enabled, include `<yyjson.h>` directly. Server startup or earlier first use selects the ASCII, CJK and F0-prefixed emoji scanner for reading and writing once (AVX-512, AVX2, SSE2, NEON or scalar). Query it with `bh_yyjson_simd_backend()`. Short keys use inline checks. Common escapes are handled in runs. AVX-512 requires 128 bytes, with AVX2 used for shorter eligible strings.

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

构造 `bh_http::Response res` 后，可用 `res.setBody(text)` 复制正文、`res.setPooledBody(std::move(body))` 转移池化字符串，或用 `res.setSharedBody(shared)` 共享只读正文。文件响应使用 `res.sendFile(path, size, offset)`，路径由服务端确定。HTTP/2 和 HTTP/3 按窗口读取文件，窗口受响应预算约束。再次设置正文会替换文件来源。

For a `bh_http::Response res`, copy text with `res.setBody(text)`, move a pooled string with `res.setPooledBody(std::move(body))` or share an immutable body with `res.setSharedBody(shared)`. Use `res.sendFile(path, size, offset)` with a server-selected path. HTTP/2 and HTTP/3 read file windows within the response budget. Setting a body replaces the file source.

JSON 序列化支持零拷贝移交池化缓冲：`bh_net::json::Encoded` 通过 `PooledString` 感知的 yyjson 分配器直接写入 `PooledString`（默认全局池），再用 `res.setJsonBody(std::move(encoded))` 无拷贝移入 `Response`（`Response::json(status, value)` 同样走此路径）。响应体之后直接被压缩中间件读取并写入新的 `PooledString`，链路中不再存在临时序列化缓冲与二次拷贝。

JSON encoding supports zero-copy pooled buffers: `bh_net::json::Encoded` writes through a `PooledString`-aware yyjson allocator directly into a `PooledString` (global pool by default), and `res.setJsonBody(std::move(encoded))` adopts it without copying (`Response::json(status, value)` uses the same path). Compression middleware then reads that body and writes the compressed `PooledString` directly, removing the intermediate serialization buffer and extra copy.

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

### TCP 的 TLS 缓冲与请求体复用

**TLS buffers over TCP and request body ownership**

默认的 `ServerConfig::tlsBackend = bh_net::TlsBackend::Auto` 在 Linux 上按已接受连接的本地和对端地址、端口选择路由。每个 I/O 线程仅缓存 2 秒的关闭决定，未发现可卸载网卡时可跳过路由查询。启用前始终实时查询 ethtool 并复核路由。仅当 TX 和 RX 都支持且已启用硬件 TLS 时，通过 OpenSSL Socket BIO 尝试 kTLS。Linux 仍可按方向选择软件 kTLS，探测结果不代表实际卸载。设置 `tlsEnableKtls = false` 完全禁用尝试。可用 `bh_net::TlsCapabilities::detectInterface("eth0")` 或 `detectSocket(acceptedFd)` 查询，`known == false` 表示未知。

POSIX 静态证书服务端默认优先 picotls TLS 1.3（libcrypto），TLS 1.2 在同端口回退 OpenSSL。显式指定 TLS 1.3 套件、动态证书、客户端认证、Windows 或关闭 `BH_NET_ENABLE_PICOTLS` 时使用 OpenSSL。客户端、STARTTLS 和 QUIC 保持原路径。选择 `TlsBackend::PicoTLS` 跳过 kTLS，保留兼容回退。选择 `TlsBackend::OpenSSL` 强制 OpenSSL，做纯用户态对照时同时设置 `tlsEnableKtls = false`。

Auto probes the accepted Linux TCP flow and requests kTLS only for an interface with confirmed active TLS offload in both directions. Kernel software fallback is possible. Static POSIX listeners otherwise prefer picotls TLS 1.3 with OpenSSL compatibility fallback. Set `tlsEnableKtls = false` to disable kernel TLS and `tlsBackend = bh_net::TlsBackend::OpenSSL` to select OpenSSL explicitly.

TLS HTTP/1 的 JSON 响应在同步发送完成或未写完的部分已由连接接管后，可向当前线程归还一个全局池分配的缓冲块，最多保留 64 KiB。后续 HTTP JSON 序列化独占取用，只复用容量，每次都重新编码。picotls 的短请求在已有空闲连续缓冲区时使用单次 read，分片及扩容仍走原路径。

同步 TLS HTTP/1 回显若持有本次解析分离的完整正文，优先把响应头写入正文之前的私有空间。正文始终只读。其他已有所有者的简单响应在总长不超过 16 KiB 时，复用线程内暂存区合并发送。更大的正文继续使用共享节点，JSON 的预留头部路径优先。

TLS HTTP/1 同步请求会把独占的明文正文块归还给原连接。仅处理至少 4 KiB、可放入 16 KiB 缓冲且后面没有流水线数据的定长正文。若处理结束仍有响应或其他线程持有正文，沿用原有共享所有权。默认的 OpenSSL 记录释放策略不会逐请求清空这个明文块。正数空闲超时在安全释放记录缓冲后也会释放空明文块。

A synchronous TLS echo can prepend its header in private space before the exact detached view. The shared body stays read-only. For synchronous TLS HTTP/1 requests, the last body owner can return the plaintext block to its connection. Pipelined trailing data and outstanding references prevent recycling. A positive idle timeout also releases empty plaintext storage after OpenSSL buffers are safely released.

TCP 的 `initialReadBufferBytes` 包含 8 字节前缀。首次读取先申请 128 字节小块（120 字节可写），足以单次读完常见小请求且不必为每条空闲长连接预留完整初始块；遇到半包或更大请求时再按初始容量扩容。配置至少 512 字节时，清空后可复用总容量不超过 16 KiB 的扩容块。分段增长时，若数据和前缀仍能放入 16 KiB，就限制扩容预留，避免因倍增跨过回收线。较大初始容量仍保留原有的两倍容量规则。小于 512 字节时沿用小缓冲回收策略。Socket BIO 直连的 TLS 明文缓冲独立从 2 KiB 开始，按需分配。

TCP `initialReadBufferBytes` includes an 8-byte prefix. The first read starts from a 128-byte block (120 writable bytes), growing to the configured initial capacity only when a partial or larger request needs it. Starting at 512 bytes, buffers retain up to 16 KiB including the prefix, or more for large initial capacities. Growth avoids crossing that boundary solely for spare capacity. Direct socket BIO connections use a separate lazy 2 KiB TLS plaintext buffer.

同一 I/O 线程上启用延时回收的直连 TLS 连接达到 64 条时，按最多 64 条合并检查。活跃连接只标记活动，低于阈值后在下次检查恢复独立计时。持续高连接数时仍回收真正空闲的缓冲，通常在一到两个空闲周期内完成，未收齐的记录和待写数据除外。

At 64 direct TLS connections with delayed reclamation on one I/O thread, checks run in groups of up to 64. Active connections mark activity and return to individual deadlines on the next check after fan-out drops. Idle buffers remain eligible even under sustained load, normally after one to two idle intervals.

`ServerConfig::tlsBufferIdleSeconds` 控制 OpenSSL 记录缓冲。默认值为 `3` 秒。`0` 开启 `SSL_MODE_RELEASE_BUFFERS`。设为 `-1` 让活跃和空闲连接都保留缓冲，设为正数（例如 `3`）允许活跃连接复用，并在连续空闲指定秒数后尝试释放。尚有不完整记录或密文待写时跳过释放。该参数独立于 `idleTimeoutSeconds`，不改变 QUIC。释放给分配器后 RSS 可能维持原值。

`ServerConfig::tlsBufferIdleSeconds` controls OpenSSL record buffers. The default is `3` seconds. Setting `0` enables `SSL_MODE_RELEASE_BUFFERS`. Use `-1` to retain buffers or a positive value such as `3` to reuse them until the connection has been idle for that many seconds. Partial records and queued ciphertext can delay reclamation. This setting is independent of the connection timeout and does not affect QUIC.

`res.setOwnedBody(req.shareBody())` 可将解析器独占的大正文传给响应。正文有稳定所有者时复用该所有者，短正文、分块正文、无所有者视图及修改后的正文使用全局池快照。手动构建 HTTP JSON 时传入 `bh_net::json::Encoded::Layout::Http` 预留响应头，或直接使用 `Response::json`。

Use `res.setOwnedBody(req.shareBody())` to echo a request. A detached parser buffer is shared. Other bodies are snapshotted into the global pool. For HTTP JSON use `Response::json` or select `bh_net::json::Encoded::Layout::Http` explicitly to reserve header space.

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

`ioThreads` 控制网络线程，`workers` 控制业务线程，`coroutinesPerWorker` 限制每个工作线程的协程数。`workerNice` / `ioNice` 在绑核后通过 `setpriority` 调整 Worker/I/O 线程优先级（0 不改动），`workerSchedPolicy` 支持 `Inherit/Other/Batch/Idle`（Linux 映射 `SCHED_OTHER/SCHED_BATCH/SCHED_IDLE`），`workerStartHook` 在每个 Worker 线程完成绑核与调度设置后、进入事件循环前回调 `WorkerStartInfo{role, roleIndex, roleTotal, cpuId}`。Linux 的自动卸载策略见上文。`tlsEnableSessionTickets` 控制静态证书服务端的无状态会话票据。通过 `maxBodyBytes` 和 `maxQueuedResponseBytes` 限制请求正文与单连接待发数据。普通路由默认使用 `Dispatch::Worker`。`Dispatch::Inline`、Socket 和定时器回调应避免阻塞。异步路由（`getAsync` / `postAsync` 等）可通过第三个参数传入 `Dispatch::Inline` 直接在所属 I/O 线程上运行协程：`co_await bh_net::sleepFor(duration)` 使用每个 I/O loop 的本地协程定时器堆（共享一个 trantor 定时器），`co_await offload(...)` 与异步客户端完成后续体会投递回原 I/O 线程；未指定时仍默认进入 Worker 池。所有协程定时器 deadline 按 200µs tick 向上合并（同一 tick 内的定时器共享一次唤醒，实际延迟不少于请求值、最多 +0.2ms），I/O loop 的活跃协程使用 Task promise 内嵌侵入式链表记账，避免每请求哈希节点分配。

Use `ioThreads` for network threads, `workers` for application threads and `coroutinesPerWorker` for per-worker concurrency. Limit request bodies and queued bytes per connection with `maxBodyBytes` and `maxQueuedResponseBytes`. Most routes default to `Dispatch::Worker`. Keep `Dispatch::Inline` handlers, socket callbacks and timers nonblocking. Async routes (`getAsync`, `postAsync`, ...) accept `Dispatch::Inline` as an optional argument to run the coroutine on the owning I/O loop: `co_await bh_net::sleepFor(duration)` uses a per-I/O-loop coroutine timer heap backed by a single trantor timer, and `co_await offload(...)` / async client continuations post back to the same I/O thread. The default remains the Worker pool.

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

0.1.6 支持 HTTP/2 和 HTTP/3 多路复用。安装时启用 `http3` 特性，使用 HTTPS 地址并复用同一个 `HttpClient`，同一主机和端口的请求就能共享 QUIC 会话。默认校验证书。强制 HTTP/3 时不降级。

Version 0.1.6 supports HTTP/2 and HTTP/3 multiplexing. Enable the `http3` feature and reuse one `HttpClient` for HTTPS requests to the same host and port to share a QUIC session. Certificate verification is on by default. Strict HTTP/3 mode never falls back.

在 `Auto` 模式开启 `enableHttp3` 后，连接失败时可回退到 TCP。提交到 QUIC 流后，仅 GET 和 HEAD 允许回退。超时、取消或响应体超限时不会重试。

In `Auto` mode with `enableHttp3`, connection failures can trigger TCP fallback. After submission to a QUIC stream, only GET and HEAD are eligible. Timeouts, cancellations and oversized responses do not trigger retries.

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

### 通过 CMake 源码目录 / `FetchContent` 直接接入

**Direct CMake Integration (`add_subdirectory` / `FetchContent`)**

如果项目不使用 vcpkg overlay，也可以将 `bh-http` 作为子目录或通过 `FetchContent` 引入，按需开启协议选项并链接唯一目标 `bh::http`（需已安装 OpenSSL、BHCppHPToolKit，以及按需安装 libnghttp2 / libngtcp2 / libnghttp3）。

If you prefer not to use vcpkg overlay ports, include `bh-http` via `add_subdirectory` or `FetchContent`, toggle the desired feature options, and link against the single target `bh::http` (requires OpenSSL, BHCppHPToolKit, and optional libnghttp2 / libngtcp2 / libnghttp3).

```cmake
cmake_minimum_required(VERSION 3.20)
project(demo LANGUAGES C CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 可选特性开关 / Optional feature flags
set(BH_HTTP_ENABLE_JSON ON CACHE BOOL "" FORCE)   # Enable yyjson support | 启用 yyjson
set(BH_HTTP_ENABLE_H2   OFF CACHE BOOL "" FORCE)  # Enable HTTP/2 (nghttp2) | 启用 HTTP/2
set(BH_HTTP_ENABLE_H3   OFF CACHE BOOL "" FORCE)  # Enable HTTP/3 (ngtcp2+nghttp3+OpenSSL 3.5+) | 启用 HTTP/3

# 方式 A：本地子目录（如 git submodule） / Option A: local subdirectory
add_subdirectory(third_party/bh-http)

# 方式 B：FetchContent 自动拉取 / Option B: FetchContent
# include(FetchContent)
# FetchContent_Declare(bh_http
#   GIT_REPOSITORY https://github.com/myinter/bh-http.git
#   GIT_TAG main
#   GIT_SHALLOW TRUE
# )
# FetchContent_MakeAvailable(bh_http)

add_executable(demo main.cpp)
target_link_libraries(demo PRIVATE bh::http)
```

| CMake 选项 / Option     | 默认值 / Default | 说明 / Description                                                                   |
| :---------------------- | :--------------: | :----------------------------------------------------------------------------------- |
| `BH_HTTP_ENABLE_JSON` |      `ON`      | 启用内置 yyjson / Enable bundled yyjson                         |
| `BH_HTTP_ENABLE_H2`   |     `OFF`     | 启用 HTTP/2（需 `libnghttp2 >= 1.61`）/ Enable HTTP/2 via `nghttp2`              |
| `BH_HTTP_ENABLE_H3`   |     `OFF`     | 启用 HTTP/3 QUIC（需 OpenSSL 3.5+、`ngtcp2`、`nghttp3`）/ Enable HTTP/3 via QUIC |

---

## 按协议隔离的 Worker 协程池与 CPU 绑核（Per-Role Worker Pools & CPU Affinity）

每个协议可另设工作池，线程数为 0 时复用通用池。默认 `ClusterStrict` 只允许同一 Cluster 的 Worker 接收任务。配置的最小非零线程数限制活跃 Cluster 数。自定义绑核必须选择可用 CPU，所有活动池均需覆盖每个活跃 Cluster，每个 BlockingIo 所在的物理核必须有通用 Worker。自定义派发不能越过本地边界。旧的 `ClusterPreferred` 名称沿用严格语义，`NumaPreferred` 和 `RoundRobin` 会在配置时被拒绝。

`Dispatch::Worker` 下，WebSocket 和 TCP 的打开、普通消息、JSON 和关闭回调按连接 ID 分配到本地固定 Worker。UDP 按监听端口、对端地址和端口（含 IPv6 scope）分片。满载时流连接关闭、UDP 丢包，均不换线程。`Dispatch::Inline` 保持在连接或监听套接字的 I/O 线程。底层编解码和高水位通知仍由 I/O 线程处理。

Pinned servers require verified CPU binding before accepting traffic. On macOS, explicitly set `cfg.pinThreadsToCpu = false` for portable development. This uses one logical domain without physical isolation. A dedicated protocol pool must cover all active domains. Stream callbacks retain their local worker throughout the connection. UDP affinity is per endpoint and peer.

```cpp
bh_http::ServerConfig cfg;
cfg.ioThreads = 2;
cfg.workers = 2;
cfg.coroutinesPerWorker = 4;  // Default 4 coroutines per thread | 默认每线程 4 个协程

// Per-protocol dedicated worker pools: {threads, coroutinesPerThread}
// 按协议隔离的专用工作池：{线程数, 每线程协程数}（WebSocket/TCP 按连接 ID 固定分片保序）
cfg.httpPool = {2, 8};  // HttpWorker: 2 threads, 8 coroutines/thread
cfg.wsPool   = {2, 4};  // WebSocketWorker: 2 threads, 4 coroutines/thread
cfg.tcpPool  = {2, 4};  // TcpWorker: 2 threads, 4 coroutines/thread
cfg.udpPool  = {1, 4};  // UdpWorker: 1 thread, 4 coroutines/thread

bh_http::Server server(cfg);

// Enable dedicated Worker dispatch for WebSocket / TCP / UDP (default is Dispatch::Inline)
// 为 WebSocket / TCP / UDP 开启专用 Worker 池派发（默认为 Dispatch::Inline）
server.ws("/ws/chat", std::move(wsHandlers), bh_http::Dispatch::Worker);
server.listenTcp("0.0.0.0", 9001, codec, std::move(tcpHandlers), 1, bh_http::Dispatch::Worker);
server.listenUdp("0.0.0.0", 9002, std::move(udpHandlers), 65507, bh_http::Dispatch::Worker);
```

---

## HTTP/1 解析器正文流接口

直接使用 `HttpParser` 时，可在两次请求之间设置 `setBodyConsumer`。回调在解析线程收到已验证请求头和一段正文，返回 `true` 表示已消费；返回 `false` 时 `parseOne` 返回 `BodyBlocked` 且不消费这段数据。调用方应暂停接收，并在消费者可写时使用同一 `MsgBuffer` 再次解析。`Complete` 表示正文结束，且该请求的 `body()` 为空；回调中的视图仅在回调期间有效。正文长度限制对流模式同样生效。

HTTP/1 服务端使用 `parseOneOwned` 转移 `RequestPool::Handle`。句柄独占稳定地址的请求，析构时归还池；可以跨线程转移。`parseOne` 和 `parse` 仍返回按值请求。同步路由和 Worker 保持请求地址稳定；现有异步处理器的签名按值接收 `Request`，调用该接口时仍需移动一次。请求中的视图仅在对应请求或其独立正文所有者存活时有效。连接 IP 在首次需要时格式化并缓存，每个请求持有自己的副本。

Trantor 的 `getContextRaw` 仅供连接所属事件循环在上下文不会被替换或清除期间借用；跨线程或延迟任务使用 `getContext` 获取强引用。bh-http 在接收和写完成回调中记录借用深度。同步关闭会在最外层借用结束后清除上下文，避免额外的事件队列任务。

请求池的按值接口和句柄接口共享同一组缓存。性能统计通过 CMake 的 `BH_HTTP_REQUEST_POOL_STATS=ON` 启用，默认关闭。构建 `http-parser-bench` 后可运行 `http-parser-bench 10000 all`，也可指定 `parser-value`、`parser-owned`、`parser-owned-pipeline`、`parser-owned-worker`、`parser-owned-worker-multi`、`parser-owned-large-header`、`parser-owned-large-body` 或 `parser-owned-mixed`。多线程模式使用四组独立的解析线程和 Worker。统计包含请求槽获取、跨线程归还、全局获取争用和溢出销毁。驻留字节包含请求对象和字符串及正文容量，不包含哈希表和分配器开销。统计本身会影响性能，吞吐测量请同时使用关闭统计的构建。`http-pipeline-bench --mixed 2000` 测量普通连接在不同流水线负载下的延迟。

该接口目前只面向直接使用 HTTP/1 解析器的调用方，尚未接入 `Server` 路由或 HTTP/2、HTTP/3 接收端。

## 协程原生异步客户端（Coroutine-Native Async Clients）

`bh-http` 与 `bh-net` 内置全套非阻塞异步客户端，原生支持 C++20 `co_await`。在 `CoroutinePool` 业务协程中发起出站请求时，等待网络 I/O 会自动挂起协程、释放 Worker 线程，响应或超时到达后自动回池恢复执行。

`bh-http` and `bh-net` include a full suite of non-blocking C++20 coroutine clients (`co_await`). Issuing outbound requests from a `CoroutinePool` suspends the coroutine without blocking worker threads and resumes it automatically on completion or timeout.

| 客户端 / Client                        | 支持协议与特性 / Protocols & Features                                                | 连接复用 / Connection Reuse                                         |
| -------------------------------------- | ------------------------------------------------------------------------------------ | ------------------------------------------------------------------- |
| **`bh_http::HttpClient`**      | HTTP/1.1、HTTP/2（TLS ALPN）、HTTP/3（QUIC）、TLS 证书校验、`Auto` 失败自动降级    | H1 Keep-Alive 空闲池 · H2 多路复用会话池 · H3 QUIC 多路复用会话池 |
| **`bh_http::WebSocketClient`** | RFC 6455 `ws://` / `wss://`、分片重组、`Ping/Pong`、SIMD `xorMask4` 发包掩码 | 长连接全双工复用（`co_await recv()` / `onMessage()`）           |
| **`bh_net::TcpClient`**        | 复用 `ICodec`（默认 4 字节长度前缀 `LengthFieldCodec`）、TLS、推流与请求-响应    | 单连接长连复用                                                      |
| **`bh_net::UdpClient`**        | 非阻塞 UDP socket + `trantor::Channel`、`send()` 与 `co_await request()`       | 复用本地 UDP socket                                                 |

`TcpClient::request` 按发送顺序匹配响应，不支持带请求 ID 的乱序匹配。一次请求超时会关闭该连接，超时请求返回 `Timeout`，其他待处理请求返回 `ConnectionClosed`；需要继续请求时应创建新的客户端。`TcpClientConfig::maxPendingRequests` 和 `maxPendingRequestBytes` 分别限制已启动但尚未完成的请求数和正文总字节数，超限返回 `Overloaded`。`request` 支持 `string_view`、`PooledString&&` 和 `shared_ptr<const PooledString>`；跨线程的所有权应使用全局内存池。默认 Codec 可通过传输层分散发送长度头和共享正文，自定义 Codec 使用其 `encode` 方法。

### 1. 异步 HTTP/1.1 · HTTP/2 · HTTP/3 客户端（`bh_http::HttpClient`）

`maxConnectionsPerHost` includes connecting, active and idle TCP connections. When all slots are occupied, a new request returns `Overloaded`. HTTP/3 uses a separate QUIC session. `connectTimeout` limits connection establishment; zero disables the timer.

`maxConnectionsPerHost` 统计正在连接、使用中及空闲的 TCP 连接。槽位用尽时，新请求返回 `Overloaded`。HTTP/3 使用独立的 QUIC 会话。`connectTimeout` 限制建连时间，设为零可关闭计时器。

```cpp
#include <bh_http/HttpClient.hpp>
#include <bh_net/Runtime.hpp>
#include <trantor/net/EventLoopThread.h>
#include <chrono>
#include <iostream>

// Run outbound HTTP/1.1, HTTP/2 and HTTP/3 requests inside a CoroutinePool task.
// 在 CoroutinePool 协程内发起异步 HTTP/1.1、HTTP/2 与 HTTP/3 请求。
bh_net::Task fetchWithHttpClient(trantor::EventLoop* ioLoop) {
    using namespace std::chrono_literals;

    bh_http::HttpClientConfig cfg;
    cfg.version = bh_http::HttpVersion::Auto;  // Auto-negotiate protocol | 自动协商协议版本
    cfg.enableHttp2 = true;                    // Enable HTTP/2 over TLS ALPN | 开启 TLS ALPN HTTP/2
    cfg.enableHttp3 = true;                    // Prefer HTTP/3 (QUIC); auto-fallback to H2/H1 on failure
                                               // 优先尝试 HTTP/3（QUIC），不可达时自动降级到 H2/H1
    cfg.verifyTls = true;                      // Verify server TLS certificates | 开启服务端证书校验
    cfg.maxConnectionsPerHost = 16;            // Per-host TCP connection cap | 单主机 TCP 连接上限

    // Share an existing EventLoop or EventLoopThreadPool (no extra threads needed).
    // 直接复用已有的 EventLoop 或 EventLoopThreadPool，无需额外起线程。
    bh_http::HttpClient client(ioLoop, cfg);

    // 1) Asynchronous GET (suspends coroutine while waiting for network I/O)
    // 1) 异步 GET 请求（等待网络 I/O 时自动挂起协程，不阻塞工作线程）
    auto getRes = co_await client.get("https://example.com/api/posts", 3000ms);
    if (getRes && getRes.value.status() == bh_http::Status::Ok) {
        std::cout << "GET body: " << getRes.value.body() << '\n';
    }

    // 2) Asynchronous POST with JSON payload (reuses pooled H1/H2/H3 connection)
    // 2) 异步 POST JSON 请求（自动复用已建立的 H1 Keep-Alive 或 H2/H3 多路复用连接）
    auto postRes = co_await client.post(
        "https://example.com/api/items",
        R"({"title":"bh-http","fast":true})",
        "application/json",
        3000ms);
    if (postRes) {
        std::cout << "POST status: " << static_cast<int>(postRes.value.status()) << '\n';
    }

    // 3) Force strict HTTP/3 (no fallback to H2/H1)
    // 3) 强制仅使用 HTTP/3（不降级）
    bh_http::HttpClientConfig h3OnlyCfg;
    h3OnlyCfg.version = bh_http::HttpVersion::Http3;
    bh_http::HttpClient h3Client(ioLoop, h3OnlyCfg);
    auto h3Res = co_await h3Client.get("https://example.com/health", 2000ms);
    if (h3Res) {
        std::cout << "H3 status: " << static_cast<int>(h3Res.value.status()) << '\n';
    }

    h3Client.close();
    client.close();
    co_return;
}
```

### 2. 异步 WebSocket · Raw TCP · Raw UDP 客户端

WebSocket 客户端优先交付给已等待的 `recv()`，其次交给 `onMessage`，否则按 FIFO 暂存。默认每连接最多暂存 1,024 条消息、8 MiB 正文，分别由 `WebSocketClientConfig::maxPendingMessages` 和 `maxPendingMessageBytes` 控制。零值表示相应预算为零。超过任一预算时拒绝本条并关闭连接，已排队消息仍可依次读出，排空后的 `recv()` 返回 `ClientError::Overloaded`。主动关闭或重新连接会清空原队列。应用需要连续无损交付时，请在生产端限制发送速率，并在重连后按业务序号恢复。

The WebSocket client delivers to waiting receivers first, then to the message callback. Otherwise it buffers up to 1,024 messages and 8 MiB of payload per connection by default. On overflow it rejects the incoming message and closes the session. Drain the FIFO before reconnecting to retrieve accepted messages followed by `ClientError::Overloaded`. Explicit close and reconnect discard the old queue.

```cpp
#include <bh_http/WebSocketClient.hpp>
#include <bh_net/TcpClient.hpp>
#include <bh_net/UdpClient.hpp>
#include <chrono>
#include <iostream>

// Coroutine example for WebSocket (ws/wss), framed TCP, and UDP clients.
// WebSocket（ws/wss）、定长分包 TCP 与 UDP 异步客户端协程范例。
bh_net::Task callRealtimeBackends(trantor::EventLoop* ioLoop) {
    using namespace std::chrono_literals;

    // ---- A. WebSocketClient (RFC 6455, SIMD xorMask4 client masking) ----
    // ---- A. WebSocket 客户端（支持 ws/wss，客户端发包掩码走 SIMD 加速）----
    bh_http::WebSocketClient ws(ioLoop);
    if (co_await ws.connect("ws://127.0.0.1:8080/ws/chat", 2000ms)) {
        ws.send("hello websocket", /*binary=*/false);  // Send text frame | 发送文本帧
        auto reply = co_await ws.recv(2000ms);         // Await next frame | 挂起等待回包
        if (reply) {
            std::cout << "WS reply: " << reply.value.payload.view() << '\n';
        }
        ws.close();
    }

    // ---- B. TcpClient (reuses LengthFieldCodec / DelimiterCodec / RawStreamCodec) ----
    // ---- B. Raw TCP 客户端（默认复用 4 字节长度前缀 LengthFieldCodec）----
    bh_net::TcpClientConfig tcpCfg;
    tcpCfg.host = "127.0.0.1";
    tcpCfg.port = 9001;
    tcpCfg.useTls = false;  // Set true for TLS over TCP | 设为 true 开启 TCP TLS

    bh_net::TcpClient tcp(ioLoop, tcpCfg, std::make_shared<bh_net::LengthFieldCodec>());
    if (co_await tcp.connect()) {
        auto tcpReply = co_await tcp.request("ping-tcp", 2000ms);
        if (tcpReply) {
            std::cout << "TCP reply: " << tcpReply.value.view() << '\n';
        }
        tcp.close();
    }

    // ---- C. UdpClient (non-blocking datagram request/response) ----
    // ---- C. Raw UDP 客户端（非阻塞数据报收发与超时控制）----
    bh_net::UdpClient udp(ioLoop, "127.0.0.1", 9002);
    auto udpReply = co_await udp.request("ping-udp", 1000ms);
    if (udpReply) {
        std::cout << "UDP reply: " << udpReply.value.view() << '\n';
    }
    udp.close();

    co_return;
}
```

---

## 性能基准对比（Performance Benchmarks）

以下为 **bh-http (C++20)**、**Hical (C++20)** 与 **Rust Axum (0.8.9 + Tokio)** 在统一压测口径下的端到端 HTTP/1.1 Keep-Alive 实测对比（4 并发长连接 × 5,000 次请求，携带 9 条常见请求头，读取 `X-Request-Id` 并返回共享只读 JSON 响应体；未开启 HugePage）。完整压测代码与口径说明见 [bh_http_hical_rust_axum.md](bh_http_hical_rust_axum.md)。

End-to-end HTTP/1.1 Keep-Alive benchmark comparing **bh-http (C++20)**, **Hical (C++20)**, and **Rust Axum (0.8.9 + Tokio)** under identical workload conditions (4 concurrent persistent connections × 5,000 requests, 9 common request headers, reading `X-Request-Id` and returning a shared read-only JSON body; HugePages disabled). See [bh_http_hical_rust_axum.md](bh_http_hical_rust_axum.md) for full server/client source code and methodology.

- **参考环境 / Environment**：Intel Xeon 6（4 P-cores, Granite Rapids）· Alibaba Linux 4 · GCC 14 (`Release -O3`) · `rustc` stable (`--release`, `lto="thin"`)

| 框架与模式 / Framework & Mode                                                                           | 吞吐量 / Throughput (QPS) | P50 延迟 / P50 Latency | P99 延迟 / P99 Latency |
| :------------------------------------------------------------------------------------------------------ | :-----------------------: | :--------------------: | :--------------------: |
| **`bh-http`**（扁平 Arena Header+Query + `Dispatch::Inline`，2T / Flat Arena + Inline, 2T）\* |  **125,447 req/s**  |   **25.9 µs**   |   **90.9 µs**   |
| **`bh-http`**（`PooledHashMap` Header + `Dispatch::Inline`，2T / HashMap + Inline, 2T）\*   |  **103,191 req/s**  |   **32.4 µs**   |  **107.8 µs**  |
| **`bh-http`**（扁平 Arena Header+Query + `Dispatch::Worker`，2 I/O + 2 Worker）\*             |  **79,645 req/s**  |   **45.2 µs**   |  **110.2 µs**  |
| **Rust Axum**（Tokio 4 线程 / Tokio 4T）                                                          |       71,224 req/s       |        46.1 µs        |        98.3 µs        |
| **Rust Axum**（Tokio 2 线程 / Tokio 2T）                                                          |       67,627 req/s       |        49.2 µs        |       102.6 µs       |
| **Hical**（同步快路径 `dispatchSync`，2 线程 / Sync fast path, 2T）                             |       56,943 req/s       |        48.7 µs        |       111.2 µs       |
| **Hical**（协程路径 `co_await`，4 线程 / Coroutine path, 4T）                                   |       49,894 req/s       |        53.8 µs        |       162.7 µs       |

**Production Build Tips: LTO & PGO（发布构建默认开启 / enabled by default）**

发布构建（非 Debug 配置）默认开启 **LTO（链接时优化）** 与 **PGO（基于剖析的优化）**，无需修改业务代码即可进一步压榨性能：

For non-Debug release builds, **LTO (Link-Time Optimization)** and **PGO (Profile-Guided Optimization)** are enabled by default:

- **LTO（`-flto` / `-flto=thin`）**：打通 `bh::http`、内置 `trantor` 与业务代码之间的跨文件内联与死代码消除，通常带来 **+3% ~ 8%** 吞吐增益，几乎无维护成本。`BH_HTTP_ENABLE_LTO=ON`（默认；vcpkg 端口通过默认特性 `lto` 同样开启）。
- **PGO（`-fprofile-generate` → 真实流量压测 → `-fprofile-use`）**：基于线上真实热点优化分支预测与指令缓存（I-Cache）布局，在路由匹配、协程调度与端到端长连接场景下通常可进一步带来 **+5% ~ 15%** 的吞吐提升及显著的 P99 延迟下降。`BH_HTTP_ENABLE_PGO=ON`（默认）；当未找到 profile 时配置阶段给出提示并回退为 LTO-only。
- **完整 PGO+LTO 发布构建**：直接使用仓库脚本（默认训练负载为 `bh-bench`，可追加 CMake 目标）：
  ```bash
  scripts/build-release-pgo.sh              # 输出 build/release-pgo/
  JOBS=6 EXTRA_CMAKE_ARGS="-DBH_HTTP_ENABLE_WEB_EXT=ON" scripts/build-release-pgo.sh bh-bench framework-test web-ext-bench
  ```
  脚本执行“Release 插桩构建 → 训练运行 → `llvm-profdata merge`（GCC 使用 `.gcda` 目录）→ Release LTO+PGO 构建”，默认训练 `bh-bench` 与 `framework-test`（检测到 `web-ext-bench` 时一并训练），产物默认位于 `build/release-pgo/`，profile 位于 `build/pgo-profile/`。也可使用 CMake preset：`cmake --preset release`（LTO+PGO）或 `cmake --preset release-tuned`（另加 `-march=x86-64-v3`）。
- **可选项**：`-DBH_HTTP_PGO_PROFILE=<file>` 指定已训练的 profile；`-DBH_HTTP_PGO_GENERATE=ON` 手动构建插桩版本；`-DBH_HTTP_ENABLE_X86_64_V3=ON` 在 x86_64 release 启用 `-march=x86-64-v3`（默认关闭以保持可移植二进制；vcpkg 对应特性为 `tuned`）。启用 `BH_HTTP_ENABLE_WEB_EXT=ON` 时脚本会自动附加 `web-ext-bench` 训练目标，使 PGO 覆盖 gzip 压缩路径；vcpkg 安装默认只开启 LTO，需要 PGO 时请使用 `scripts/build-release-pgo.sh` 产出 tuned 构建。
- **实践建议 / Note**：PGO 采样务必使用**贴近线上真实分布的流量**（避免混跑非真实路径导致分支画像失真）；训练 profile 与编译器版本/源码版本绑定，升级编译器或大改源码后请重新运行脚本。profile 内容摘要会写入编译参数并登记 configure 依赖，重新生成 profile 后下一次构建会自动全量重编译，避免 ThinLTO `ProfileSummary` 冲突。
  - Always collect PGO profiles using **production-representative traffic**. PGO profiles are tied to the compiler and source revision; re-run the script after major compiler or source changes.

---

## 相比 Cinatra 的架构与性能优势（Advantages vs. Cinatra）

Cinatra 凭借纯头文件内联与 Asio `SO_REUSEPORT` 在 HttpArena HTTP/1.1 榜单上表现出色；而 **`bh-http`** 面向超多核服务器、多协议与长稳态低尾延迟场景，在底层架构上具备以下 7 项核心优势：

Cinatra achieves top HTTP/1.1 micro-benchmark scores on HttpArena via header-only inlining and Asio `SO_REUSEPORT`. Built for many-core servers, multi-protocol workloads, and predictable tail latency, **`bh-http`** provides 7 key architectural and performance advantages:

1. **硬件拓扑感知绑核与同 Cluster 派发**
   - 同一 Cluster 内独立安排 I/O、Worker 与阻塞队列。BlockingIo 和 Worker 共用物理核，具备 SMT 时优先使用不同的逻辑线程。本地容量耗尽时执行过载处理。
   - Each cluster owns its worker dispatch cursor and blocking queue. Every blocking core also runs a Worker, sharing a logical CPU when SMT is unavailable. Overload stays local.

2. **多 NUMA 自动本地物理内存分配（零 `libnuma` 依赖）**
   - `BlockMemPool` 与 `SegmentedObjectPool` 在多 NUMA 服务器上**默认自动开启 `NumaPolicy::Preferred`**（Linux 直接通过 `SYS_getcpu` + `mmap` + `SYS_mbind`，Windows 通过 `VirtualAllocExNuma`），按 NUMA 节点隔离分片与大页 Arena，显著减少多路 EPYC / Xeon / ARM 服务器上的跨节点远程内存访问；单 NUMA/UMA 平台自动 `Off`、零额外开销。Cinatra 依赖系统默认堆分配器，无内置 NUMA 亲和分配。
   - **Automatic NUMA-local physical memory allocation (no `libnuma`)**: Both `BlockMemPool` and `SegmentedObjectPool` automatically enable `NumaPolicy::Preferred` on multi-NUMA servers (Linux `SYS_getcpu` + `mmap` + `SYS_mbind`; Windows `VirtualAllocExNuma`), isolating shards and huge-page arenas per NUMA node while staying zero-overhead `Off` on UMA hosts. Cinatra relies on the system heap without built-in NUMA awareness.

3. **全链路静态内存池 + 按类型 HugeTLB 大页 + 主动回收**
   - 组合 **双 Flat Arena**（常规 Header/Query 零哈希连续存储）+ **Tagged-Pointer SSO/SBO** + **`BlockMemPool`**（动态分片、无锁位图分配与无锁释放）+ **`SegmentedObjectPool`**（128B 两缓存行瘦身、竞争驱动懒加载分片、L3 TLS 批量栈），支持按对象类型独立选择 **2 MiB / 1 GiB `MAP_HUGETLB`** 大页与两层水位/冷却主动回收，长稳态下 TLB miss 与 P99/P999 抖动控制显著优于默认堆分配器。
   - **Full-path static pooling, per-type HugeTLB & active reclamation**: Combines dual Flat Arenas, tagged-pointer SSO/SBO, `BlockMemPool` (dynamic shards, lock-free bitmap/release), and `SegmentedObjectPool` (≤128B two-cache-line layout, contention-driven lazy sharding, L3 TLS batch cache), with per-type **2 MiB / 1 GiB `MAP_HUGETLB`** and two-tier watermark/cooldown reclamation to minimize TLB misses and P99/P999 jitter.

4. **每 I/O 线程独立 `SO_REUSEPORT` Acceptor + `Dispatch::Inline` 零切换快路径**
   - 默认开启 `perIoThreadAcceptor = true`，每个 I/O 线程各自独立 `accept` 并在本线程直接完成 `read/write`（零跨线程建连分发）；配合 `Dispatch::Inline` 可将请求处理压缩在单线程内联闭环内，在全 I/O 线程模式下兼顾高并发短连接建连与极致 Keep-Alive 吞吐。
   - **Per-I/O-thread `SO_REUSEPORT` acceptors + `Dispatch::Inline` fast path**: Enabled by default (`perIoThreadAcceptor = true`), each I/O thread accepts and services connections locally with zero cross-thread handoff; combined with `Dispatch::Inline`, full-I/O deployments achieve both high short-connection accept rates and peak Keep-Alive throughput.

5. **硬件感知 SIMD 加速（HTTP 解析与 WebSocket 掩码）**
   - 自动探测并启用 AVX-512 / AVX2 / SSE2 / NEON 加速 `CRLF` 扫描、ASCII 小写化与 RFC 6455 WebSocket 4 字节掩码（吞吐可达 ~50 GB/s，相对标量提速 20×+），在多请求头解析与高并发 WebSocket 推送场景下优势明显。
   - **Hardware-aware SIMD acceleration (HTTP parsing & WebSocket masking)**: Auto-dispatches AVX-512 / AVX2 / SSE2 / NEON for `CRLF` scanning, ASCII lowercasing, and RFC 6455 WebSocket masking (~50 GB/s, >20× faster than scalar), accelerating header-heavy HTTP and high-throughput WebSocket workloads.

6. **全协议栈一体化（HTTP/1.1 + HTTP/2 + HTTP/3 QUIC + WebSocket + Raw TCP/UDP）**
   - Cinatra 聚焦 HTTP/1.1 与 WebSocket，不提供 HTTP/2 与 HTTP/3。`bh-http` 一套路由同时支持 **HTTP/1.1、HTTP/2（nghttp2）、HTTP/3 QUIC（ngtcp2 + nghttp3 + 0-RTT + 连接迁移）**，并内建 64 分片零拷贝广播 `ConnectionHub` 与 Raw TCP/UDP。
   - **Unified multi-protocol stack (HTTP/1.1, HTTP/2, HTTP/3 QUIC, WebSocket, TCP/UDP)**: Unlike Cinatra (HTTP/1.1 and WebSocket only), `bh-http` serves **HTTP/1.1, HTTP/2, and HTTP/3 (QUIC with 0-RTT & connection migration)** from the same routes, alongside a 64-shard zero-copy broadcast `ConnectionHub` and raw TCP/UDP.

7. **有界背压与阻塞 I/O 物理隔离（抗雪崩稳定性）**
   - `CoroutinePool::dispatchLazy()` 在队列满载时于协程帧分配前直接返回 503（零分配过载保护）；同时提供拓扑绑核的专属 `BlockingPool`（`server.blockingPool()` + `co_await offload(...)`），将 SQLite、文件或同步调用彻底隔离出事件循环，保障高负载下的服务可用性与低尾延迟。
   - **Bounded backpressure & isolated blocking I/O**: `CoroutinePool::dispatchLazy()` rejects overload before allocating coroutine frames (zero-allocation 503), while the topology-pinned `BlockingPool` (`server.blockingPool()` + `co_await offload(...)`) isolates SQLite, file, and synchronous calls away from event loops to protect tail latency under load.

### WebSocket 校验与性能测试

完整文本消息使用严格 UTF-8 校验。短帧解掩码同时检测 ASCII，分片继续使用增量状态机。客户端和服务端拒绝保留 opcode、非法分片顺序和非最短长度编码。无效文本仍以 1007 关闭。明文大帧可使用 gather 写入，TLS 保留连续缓冲以合并加密。

`batchWebSocketTlsReads` 可实验性地合并一次 TLS 读取中的发送，默认关闭。读取与明文回调基本一对一时无需开启。背压检查继续读取传输层的实时待写量，避免其他发送路径使缓存额度失效。

`BH_HTTP_WS_ECHO_HEADROOM=ON` 可启用短帧同步 Echo 的头部复用，默认关闭。可分别构建 `ws-frame-bench-headroom` 和 `ws-frame-bench-no-headroom` 对比，使用 `--copy-echo` 测试普通发送路径。

构建 `ws-frame-bench` 后可运行以下命令。默认矩阵覆盖类型、长度和批量大小。

```sh
cmake --build build --target ws-frame-bench
build/ws-frame-bench --type mixed --size 128 --batch 32 --frames 8192
build/ws-frame-bench --utf8 --frames 3000
build/ws-frame-bench --type json --size 32 --batch 512 --frames 8192 \
  --tls path/to/server.crt path/to/server.key --tls-batch 1
build/ws-frame-bench --type binary --size 65536 --batch 8 --frames 1024 --shared
build/ws-frame-bench --type mixed --size 128 --batch 32 --frames 8192 \
  --connections 4 --io-threads 2
```

使用 `-DBH_HTTP_WS_DIAGNOSTICS=ON` 构建可获取复制、池申请、批次 flush、背压查询、系统写入及 TLS 加密和记录计数。计数影响时序，吞吐请使用关闭诊断的构建。复制字节仅覆盖显式埋点，池申请统计覆盖仓库内置工具包。延迟从批次提交开始计算，包含批内排队。RSS 是整个基准进程的内存，峰值为进程累计高水位。
