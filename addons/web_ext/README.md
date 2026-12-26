# `bh-http-web-ext` 商业 Web 扩展组件使用指南

`bh-http-web-ext` 是 `bh-http` 的可选 Web 扩展包（默认 `BH_HTTP_ENABLE_WEB_EXT=OFF`），**不修改 `bh-http` 核心热路径源码**，不启用时对核心库零体积、零运行时开销。所有能力均以标准 `bh_http::Middleware`、`bh_http::Handler` 或独立解析函数形式提供，按需组合即可。

---

## 1. 启用、编译与测试

### 1.1 CMake 启用

```bash
cmake -S backend -B build/release-web-ext \
  -DCMAKE_BUILD_TYPE=Release \
  -DBH_HTTP_ENABLE_WEB_EXT=ON
cmake --build build/release-web-ext -j 4
```

如需同时开启可观测性组件：

```bash
cmake -S backend -B build/release-addons \
  -DCMAKE_BUILD_TYPE=Release \
  -DBH_HTTP_ENABLE_OBS=ON \
  -DBH_HTTP_ENABLE_WEB_EXT=ON
cmake --build build/release-addons --target obs-test web-ext-test -j 4
```

### 1.2 在应用中链接

`bh::http-web-ext` 已 `PUBLIC` 传递依赖 `bh::http`；实时 `gzip` 压缩后端在配置期按 **libdeflate → ISA-L → zlib** 自动选择（三者均为可选依赖，全部未找到时仍可正常编译，仅关闭实时 `gzip`，`hasGzipSupport() == false`）：

```cmake
target_link_libraries(my-server PRIVATE bh::http-web-ext)
```

| 后端 | 探测方式 | 说明 |
| --- | --- | --- |
| libdeflate | `find_package(libdeflate CONFIG)` / pkg-config `libdeflate` / 头文件+库 | 首选，整块压缩吞吐最高，线程局部复用 compressor |
| ISA-L | `find_package(unofficial-isal CONFIG)` / pkg-config `libisal` / 头文件+库 | 次选，Intel ISA-L `igzip_lib.h` |
| zlib | `find_package(ZLIB)` | 兜底，macOS SDK 自带 |

可用 `-DBH_WEB_EXT_GZIP_BACKEND=AUTO|libdeflate|isal|zlib|none` 强制指定后端（`none` 关闭实时 gzip；显式指定的后端未找到时配置阶段直接报错）。使用 vcpkg 时改用特性组合 `bh-http[web-ext,gzip-libdeflate]` 或 `bh-http[web-ext,gzip-isal]`。

> **可选依赖安装说明**：
> - **macOS**：zlib 由 Xcode SDK 自带；`brew install libdeflate`（或 vcpkg）
> - **Ubuntu / Debian**：`sudo apt install zlib1g-dev libdeflate-dev libisal-dev`
> - **CentOS / Alibaba Linux / RHEL**：`sudo dnf install zlib-devel libdeflate-devel isa-l-devel`
> - **Alpine**：`apk add zlib-dev libdeflate-dev`
> - **Windows（vcpkg）**：`vcpkg install zlib libdeflate isal`

### 1.3 运行单元测试与 gzip 基准

```bash
./build/release-web-ext/framework/bh_http/addons/web_ext/web-ext-test
# 16 KiB / 64 KiB JSON 的 gzipCompressInto 基准（打印当前后端与 avg/best µs）
./build/release-web-ext/framework/bh_http/addons/web_ext/web-ext-bench --rounds 3
```

---

## 2. 组件总览

| 头文件 | 核心类型 / 函数 | 功能说明 |
| --- | --- | --- |
| `bh_web_ext/RateLimiter.hpp` | `RateLimiter` / `RateLimitConfig` | 64 分片 `alignas(64)` 令牌桶限流（单 IP + 全局双层、有界淘汰、`429 Retry-After`） |
| `bh_web_ext/SecurityMiddleware.hpp` | `makeCorsMiddleware` / `makeSecurityHeadersMiddleware` / `makeTrustedProxyMiddleware` / `parseProxyProtocolV2` | 多 Origin CORS（含通配子域与预检）、安全响应头、可信代理 CIDR 防伪造真实 IP 解析、PROXY Protocol v2 解析 |
| `bh_web_ext/Compression.hpp` | `makeCompressionMiddleware` / `gzipCompress` / `acceptsGzip` | `gzip` 响应压缩中间件（libdeflate / ISA-L / zlib 后端、`q=0` 拒绝、字节阈值、MIME 白名单） |
| `bh_web_ext/StaticFiles.hpp` | `makeStaticFilesHandler` / `mimeTypeForPath` | 静态文件服务（防路径穿越/点文件、`ETag`/`304`、`Range`/`206`、预压缩 `.gz` 直出、零拷贝 `sendFile`） |
| `bh_web_ext/Multipart.hpp` | `parseMultipartFormData` / `extractMultipartBoundary` | 零拷贝 `multipart/form-data` 解析器（字段 + 文件、数量/大小上限） |
| `bh_web_ext/Sse.hpp` | `SseEvent` / `appendSseEvent` / `makeSseResponse` | WHATWG SSE（`text/event-stream`）事件格式化助手 |

---

## 3. 完整服务端接入范例

> **推荐中间件注册顺序**：  
> `可信代理真实 IP` → `限流` → `安全响应头` → `CORS` → `gzip 压缩`  
> （先还原真实 IP，后续限流与审计才能拿到准确的客户端地址。）

```cpp
#include "bh_http/Server.hpp"
#include "bh_web_ext/Compression.hpp"
#include "bh_web_ext/Multipart.hpp"
#include "bh_web_ext/RateLimiter.hpp"
#include "bh_web_ext/SecurityMiddleware.hpp"
#include "bh_web_ext/Sse.hpp"
#include "bh_web_ext/StaticFiles.hpp"

int main() {
    bh_http::ServerConfig serverCfg;
    serverCfg.host = "0.0.0.0";
    serverCfg.port = 8080;
    bh_http::Server server(serverCfg);

    // 1. 可信反向代理真实 IP 解析（仅当 socket 对端 IP 命中白名单时才信任 XFF / X-Real-IP）
    bh_web_ext::ProxyTrustConfig proxyCfg;
    proxyCfg.trustedCidrs = {"127.0.0.1/32", "10.0.0.0/8", "192.168.0.0/16"};
    server.use(bh_web_ext::makeTrustedProxyMiddleware(proxyCfg));

    // 2. 64 分片令牌桶限流（需保持 limiter 生命周期长于 server）
    bh_web_ext::RateLimitConfig rlCfg;
    rlCfg.perIpRps = 50.0;
    rlCfg.perIpBurst = 100.0;
    rlCfg.globalRps = 5000.0;
    rlCfg.globalBurst = 10000.0;
    rlCfg.maxTrackedIps = 65536;
    bh_web_ext::RateLimiter limiter(rlCfg);
    server.use(limiter.middleware());

    // 3. 安全响应头
    bh_web_ext::SecurityHeadersConfig secCfg;
    secCfg.hsts = "max-age=31536000; includeSubDomains";
    secCfg.contentSecurityPolicy = "default-src 'self'";
    server.use(bh_web_ext::makeSecurityHeadersMiddleware(secCfg));

    // 4. 多 Origin CORS（支持精确匹配与通配子域）
    bh_web_ext::CorsConfig corsCfg;
    corsCfg.allowedOrigins = {"https://blog.example.com", "https://*.app.example.com"};
    corsCfg.allowCredentials = true;
    server.use(bh_web_ext::makeCorsMiddleware(corsCfg));

    // 5. gzip 压缩中间件（大响应建议走 Dispatch::Worker，避免阻塞 I/O 线程）
    bh_web_ext::CompressionConfig gzCfg;
    gzCfg.minBytes = 1024;
    gzCfg.level = 5;
    server.use(bh_web_ext::makeCompressionMiddleware(gzCfg));

    // 6. 静态资源目录（支持 ETag/304、Range/206、预压缩 .gz 直出与防穿越）
    bh_web_ext::StaticFilesConfig staticCfg;
    staticCfg.rootDir = "./public";
    staticCfg.urlPrefix = "/static";
    staticCfg.cacheControl = "public, max-age=86400";
    server.get("/static/*", bh_web_ext::makeStaticFilesHandler(staticCfg));

    // 7. 文件上传（零拷贝 multipart/form-data 解析）
    server.post("/api/upload", [](const bh_http::Request& req) {
        bh_web_ext::MultipartLimits limits;
        limits.maxParts = 16;
        limits.maxPartBytes = 4 * 1024 * 1024;
        const auto form = bh_web_ext::parseMultipartFormData(req, limits);
        if (!form.ok) {
            return bh_http::Response::text(bh_http::Status::BadRequest, form.error);
        }
        const auto* file = form.find("file");
        if (!file || file->filename.empty()) {
            return bh_http::Response::text(bh_http::Status::BadRequest, "missing file");
        }
        return bh_http::Response::text(
            bh_http::Status::Ok, "received " + std::to_string(file->data.size()) + " bytes");
    });

    // 若依赖 CORS 中间件处理 OPTIONS 预检，需显式注册对应 OPTIONS 路由
    server.options("/api/upload", [](const bh_http::Request&) {
        return bh_http::Response(bh_http::Status::NoContent);
    });

    // 8. SSE 事件流格式响应示例
    server.get("/api/events", [](const bh_http::Request&) {
        std::string payload;
        bh_web_ext::appendSseEvent(payload, bh_web_ext::SseEvent{
            .event = "notice",
            .id = "1",
            .data = "hello\nworld",
            .retryMs = 3000
        });
        bh_web_ext::appendSseComment(payload, "keepalive");
        return bh_web_ext::makeSseResponse(payload);
    });

    return server.run();
}
```

---

## 4. 各模块关键说明与最佳实践

### 4.1 限流器（`RateLimiter`）
- **双层扣费顺序**：先检查并扣除**单 IP 令牌**，通过后再扣除**全局令牌**；若全局令牌不足，会**自动退回单 IP 令牌**，防止被限流的异常 IP 消耗全局配额。
- **有界内存**：达到 `maxTrackedIps`（均摊到 64 分片）或每 512 次操作会触发空闲桶淘汰（`idleEvictSeconds`）。
- **监控指标**：可通过 `limiter.trackedIps()` 与 `limiter.rejectedCount()` 读取实时状态并上报到 `bh-http-obs`。
- **禁用单层**：`perIpRps = 0` 关闭单 IP 限流，`globalRps = 0` 关闭全局限流。

### 4.2 CORS、安全头与真实 IP / PROXY v2
- **CORS**：
  - `allowAnyOrigin = true` 时输出 `*` 且自动不输出 `Access-Control-Allow-Credentials`。
  - 通配子域写法如 `https://*.app.example.com`（不会误匹配 `https://evil-app.example.com`）。
  - 因为 `bh_http::Router` 的中间件在路由匹配成功后执行，若不使用 `ServerConfig::allowedOrigin` 全局预检快路径，请为需要预检的接口注册 `server.options(...)`。
- **XFF 防伪造**：`resolveRealClientIp()` 严格从**右向左**遍历 `X-Forwarded-For`，跳过 `trustedCidrs` 中的代理 IP，取第一个**非可信**地址作为真实客户端 IP；若对端本身不在 `trustedCidrs` 中，则直接忽略 `X-Forwarded-For` 与 `X-Real-IP`。
- **PROXY Protocol v2**：在自定义四层网关读取新连接首包时，可直接调用：
  ```cpp
  const auto pp = bh_web_ext::parseProxyProtocolV2(recvBufView);
  if (pp.valid) {
      if (!pp.isLocal) {
          // 真实客户端地址：pp.srcIp, pp.srcPort
      }
      // 从缓冲区丢弃前 pp.consumedBytes 字节后再交给 HTTP 解析器
  }
  ```

### 4.3 `gzip` 压缩（`Compression`）
- 仅在同时满足以下条件时压缩：已编译任一 gzip 后端、请求非 `HEAD`、状态码非 `204/304`、非 `sendFile` 响应、未设置 `Content-Encoding`、`body.size() >= minBytes`、`Accept-Encoding` 允许 `gzip`（正确处理 `gzip;q=0`）、`Content-Type` 属于可压缩类型（排除图片/视频/`text/event-stream`），且**压缩后严格小于原文**。
- **后端与性能**：`gzipCompressInto()` 按线程复用压缩状态（libdeflate compressor / ISA-L level_buf / zlib `z_stream`），并把结果**直接写入 `PooledString`**，压缩后 `std::move` 进 `Response` 零拷贝返回。`level` 统一为 1..9，ISA-L 后端按 `0..3` 档位映射（默认 5 → 1）。高并发大响应压缩仍建议运行在 `Dispatch::Worker` 线程，避免占用 `Dispatch::Inline` 的 I/O 线程。

### 4.4 静态文件服务（`StaticFiles`）
- 使用 `std::filesystem::weakly_canonical` 校验最终路径必须位于 `rootDir` 内部，拒绝 `\0`、`\`、`..` 及（当 `blockDotfiles = true` 时）任何以 `.` 开头的路径段。
- 自动返回 `ETag`（支持 `If-None-Match` 命中返回 `304`）与 `Accept-Ranges: bytes`（支持单段 `Range: bytes=start-end` 返回 `206`，越界返回 `416`）。
- 开启 `enablePrecompressedGzip = true` 时，若客户端接受 `gzip` 且未带 `Range`，存在同名 `.gz` 文件会直接通过零拷贝 `sendFile` 返回，省去实时压缩 CPU。

### 4.5 `multipart/form-data` 解析（`Multipart`）
- 返回的 `MultipartPart::name`、`filename`、`contentType`、`data` 均为指向 `req.body()` 的**零拷贝 `std::string_view`**，确保使用期间 `req` 保持存活。
- 默认限制 `maxParts = 64`、`maxPartBytes = 8 MiB`，防止恶意超大表单攻击。

### 4.6 SSE（`Sse`）
- `appendSseEvent()` 会自动将含 `\n` / `\r\n` 的 `data` 拆分为多行 `data:` 帧，并支持 `event`、`id`、`retry` 与心跳注释 `: ping\n\n`。
- 当前 `makeSseResponse()` 生成标准 `text/event-stream; charset=utf-8`（附带 `Cache-Control: no-cache`、`X-Accel-Buffering: no`）缓冲响应；真正的长连接逐块实时推送将在核心层补齐 `writeChunk()` / `onDrain()` 流式写接口后进一步封装 `SseWriter`。
