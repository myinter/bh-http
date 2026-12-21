# `bh-http-obs` 接入 Prometheus 参考范例

`bh-http-obs` 是 `bh-http` 的可选可观测性扩展组件，采用 **每线程无锁 TLS 指标槽位 + 每线程 SPSC 异步日志缓冲 + 独立后台线程** 设计，业务热路径记录单次指标约 **2 ns**、写入异步日志约 **24 ns**（Apple M1 `Release -O3`），不开启 `BH_HTTP_ENABLE_OBS` 时对 `bh-http` 核心零体积、零开销。

---

## 1. 启用并链接 `bh-http-obs`

在 CMake 构建时打开开关 `BH_HTTP_ENABLE_OBS`（默认 `OFF`）：

```bash
cmake -S backend -B build/release-obs \
  -DCMAKE_BUILD_TYPE=Release \
  -DBH_HTTP_ENABLE_OBS=ON
cmake --build build/release-obs -j 4
```

在你的应用 `CMakeLists.txt` 中链接 `bh::http-obs`（已 `PUBLIC` 传递依赖 `bh::http`）：

```cmake
target_link_libraries(my-server PRIVATE bh::http-obs)
```

---

## 2. C++ 服务端完整接入示例

```cpp
#include "bh_http/Server.hpp"
#include "bh_obs/Observability.hpp"

#include <chrono>
#include <thread>

int main() {
    // 1. 配置可观测性（Metrics + 异步结构化 JSON 日志）
    bh_obs::ObservabilityConfig obsCfg;
    obsCfg.log.ringCapacity = 4096;          // 每线程 SPSC 环容量（4096 * 128B = 512 KiB）
    obsCfg.log.flushIntervalMs = 10;         // 后台线程刷盘周期
    obsCfg.log.minLevel = bh_obs::LogLevel::Info;
    obsCfg.log.filePath = "logs/server.jsonl";  // 可选：追加写入 JSONL 文件
    obsCfg.log.writeStdout = false;          // 生产环境建议关闭 stdout
    obsCfg.slowRequestThresholdUs = 50000;   // 超过 50ms 自动记录 WARN 日志
    obsCfg.logServerErrors = true;           // 5xx 响应自动记录 ERROR 日志
    obsCfg.includePoolStats = true;          // 同时导出 BlockMemPool::global() 统计指标

    bh_obs::Observability obs(obsCfg);
    obs.start();

    // 2. 启动 bh-http 服务并挂载中间件与运维端点
    bh_http::ServerConfig serverCfg;
    serverCfg.host = "0.0.0.0";
    serverCfg.port = 8080;
    bh_http::Server server(serverCfg);

    // 零锁 TLS 指标统计 + 慢请求/5xx 自动记录 + W3C traceparent 解析
    server.use(obs.middleware());

    // 挂载 Prometheus 抓取端点与 K8s 探针（均走 Dispatch::Inline）
    obs.mountMetrics(server, "/metrics");
    obs.mountHealth(server, "/livez", "/readyz");

    // 业务路由示例
    server.get("/api/ping", [](const bh_http::Request&) {
        return bh_http::Response::text(bh_http::Status::Ok, "pong");
    }, bh_http::Dispatch::Inline);

    server.get("/api/slow", [&obs](const bh_http::Request& req) {
        const auto tp = bh_obs::Observability::parseTraceparent(req.header("traceparent"));
        std::this_thread::sleep_for(std::chrono::milliseconds(60));
        obs.log(bh_obs::LogLevel::Info, "handled /api/slow", tp.traceId, tp.spanId);
        return bh_http::Response::text(bh_http::Status::Ok, "done");
    });

    // 优雅停机前标记未就绪并排空日志
    server.onShutdown([&obs] {
        obs.setReady(false);
        obs.stop();
    });

    const int rc = server.run();
    obs.stop();  // 幂等，确保所有已入队日志在进程退出前落盘
    return rc;
}
```

> 提示：如果在自定义连接/过载路径中希望统计连接数或 503 拒绝数，可在对应回调中调用 `obs.recordConnOpen()`、`obs.recordConnClose()`、`obs.recordRejected503()`。

---

## 3. 暴露的 Prometheus 指标清单

| 指标名 | 类型 | 标签 | 说明 |
| --- | --- | --- | --- |
| `bh_http_requests_total` | `counter` | — | HTTP 请求总数 |
| `bh_http_requests_status_total` | `counter` | `class="1xx\|2xx\|3xx\|4xx\|5xx"` | 按状态码大类统计的请求数 |
| `bh_http_rejected_503_total` | `counter` | — | 503 过载拒绝总数 |
| `bh_http_request_bytes_total` | `counter` | — | 累计请求体字节数 |
| `bh_http_response_bytes_total` | `counter` | — | 累计响应体字节数 |
| `bh_http_connections_active` | `gauge` | — | 当前活跃连接数（`opens - closes`） |
| `bh_http_request_duration_seconds` | `histogram` | `le="..."` | 请求耗时对数直方图（8µs ~ 131ms 及 `+Inf`） |
| `bh_obs_logs_written_total` | `counter` | — | 后台线程已落盘的异步日志条数 |
| `bh_obs_logs_dropped_total` | `counter` | — | 因背压丢弃的异步日志条数 |
| `bh_pool_reserved_bytes` | `gauge` | — | `BlockMemPool::global()` 已向 OS 申请的字节数 |
| `bh_pool_live_objects` | `gauge` | — | `BlockMemPool::global()` 当前存活块数量 |
| `bh_pool_reclaimed_segments_total` | `counter` | — | `BlockMemPool::global()` 累计已归还 OS 的段数 |

`/metrics` 响应示例（`Content-Type: text/plain; version=0.0.4; charset=utf-8`）：

```text
# TYPE bh_http_requests_total counter
bh_http_requests_total 40000
# TYPE bh_http_requests_status_total counter
bh_http_requests_status_total{class="1xx"} 0
bh_http_requests_status_total{class="2xx"} 34000
bh_http_requests_status_total{class="3xx"} 0
bh_http_requests_status_total{class="4xx"} 2000
bh_http_requests_status_total{class="5xx"} 4000
# TYPE bh_http_rejected_503_total counter
bh_http_rejected_503_total 4000
# TYPE bh_http_request_bytes_total counter
bh_http_request_bytes_total 400000
# TYPE bh_http_response_bytes_total counter
bh_http_response_bytes_total 800000
# TYPE bh_http_connections_active gauge
bh_http_connections_active 0
# TYPE bh_http_request_duration_seconds histogram
bh_http_request_duration_seconds_bucket{le="0.000008"} 0
bh_http_request_duration_seconds_bucket{le="0.000016"} 0
bh_http_request_duration_seconds_bucket{le="0.000032"} 40000
...
bh_http_request_duration_seconds_bucket{le="+Inf"} 40000
bh_http_request_duration_seconds_sum 0.800000000
bh_http_request_duration_seconds_count 40000
# TYPE bh_obs_logs_written_total counter
bh_obs_logs_written_total 12
# TYPE bh_obs_logs_dropped_total counter
bh_obs_logs_dropped_total 0
# TYPE bh_pool_reserved_bytes gauge
bh_pool_reserved_bytes 65536
# TYPE bh_pool_live_objects gauge
bh_pool_live_objects 4
# TYPE bh_pool_reclaimed_segments_total counter
bh_pool_reclaimed_segments_total 0
```

---

## 4. 获取统计数据与拉取 / 收集日志

### 4.1 获取统计数据的两种方式

1. **HTTP 方式（给 Prometheus / 监控系统拉取）**  
   通过 `obs.mountMetrics(server, "/metrics")` 暴露只读端点（走 `Dispatch::Inline`）：
   ```bash
   curl -s http://127.0.0.1:8080/metrics
   ```
   返回 `text/plain; version=0.0.4; charset=utf-8`，直接兼容 Prometheus / VictoriaMetrics / Grafana Agent。

2. **进程内编程方式（给管理台、定时上报或调试使用）**  
   直接调用 `obs.snapshot()` 或 `obs.renderPrometheus()`（无锁读取各线程 `TlsMetricsSlot` 聚合结果）：
   ```cpp
   bh_obs::MetricsSnapshot snap = obs.snapshot();
   std::cout << "total=" << snap.requestsTotal
             << " active=" << snap.activeConnections()
             << " rejected503=" << snap.rejected503
             << " logsWritten=" << snap.logsWritten
             << " logsDropped=" << snap.logsDropped
             << " poolBytes=" << snap.poolReservedBytes << '\n';

   // 如需手动生成 Prometheus 文本
   std::string promText = obs.renderPrometheus();
   ```

---

### 4.2 拉取 / 收集异步日志的三种方式

`bh-http-obs` 的日志由业务线程写入**每线程 SPSC 无锁缓冲**，再由独立后台线程批量格式化为 **JSONL**（每行一条 JSON 对象）输出。支持三种输出方式（可同时开启）：

| 方式 | 配置字段 | 适用场景 |
| --- | --- | --- |
| **JSONL 文件追加** | `obsCfg.log.filePath = "logs/server.jsonl"` | 生产环境（配合 Promtail / Filebeat / Fluent Bit 采集） |
| **标准输出 stdout** | `obsCfg.log.writeStdout = true` | Docker / Kubernetes 容器采集 |
| **自定义回调 `LogSink`** | `obsCfg.log.sink = [](std::string_view batch) { ... }` | 接入已有日志库、远程上报或单元测试 |

每条 JSONL 日志格式如下：

```json
{"ts":1766305320123456789,"lvl":"ERROR","tid":123456,"trace":"a3ce929d0e0e4736","span":"00f067aa0ba902b7","msg":"500 /api/err (612us)"}
```

- 超出 `92` 字节的消息会自动截断并附带 `"trunc":true` 字段。
- 平时可用 `tail -f logs/server.jsonl` 或 `jq` 实时查看：
  ```bash
  tail -f logs/server.jsonl | jq -c 'select(.lvl == "ERROR" or .lvl == "WARN")'
  ```
- 需要手动立即刷出当前已入队日志时，可调用 `obs.logger().flushNow()`；进程停机调用 `obs.stop()` 时会自动循环排空全部剩余日志。
- 若希望通过 HTTP 接口在线查看最近日志或指标，可在内网管理端口自行挂载只读路由，或者直接交给 **Promtail → Loki / Filebeat → Elasticsearch** 采集 `logs/server.jsonl`。

---

## 5. Prometheus 抓取配置（`prometheus.yml`）

```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

scrape_configs:
  - job_name: "bh-http-service"
    metrics_path: "/metrics"
    scrape_timeout: 5s
    static_configs:
      - targets:
          - "10.0.0.10:8080"
          - "10.0.0.11:8080"
        labels:
          env: "prod"
          service: "api-gateway"
```

启动验证：

```bash
curl -s http://127.0.0.1:8080/metrics | head -n 25
```

---

## 6. 常用 PromQL 查询与告警规则

### 6.1 Grafana 面板常用 PromQL

- **总 QPS**：
  ```promql
  sum(rate(bh_http_requests_total{service="api-gateway"}[1m]))
  ```
- **5xx 错误率**：
  ```promql
  sum(rate(bh_http_requests_status_total{class="5xx"}[5m]))
    / clamp_min(sum(rate(bh_http_requests_total[5m])), 1)
  ```
- **P50 / P95 / P99 请求延迟（秒）**：
  ```promql
  histogram_quantile(0.50, sum by (le) (rate(bh_http_request_duration_seconds_bucket[1m])))
  histogram_quantile(0.95, sum by (le) (rate(bh_http_request_duration_seconds_bucket[1m])))
  histogram_quantile(0.99, sum by (le) (rate(bh_http_request_duration_seconds_bucket[1m])))
  ```
- **平均响应耗时（微秒）**：
  ```promql
  rate(bh_http_request_duration_seconds_sum[1m])
    / clamp_min(rate(bh_http_request_duration_seconds_count[1m]), 1e-9) * 1e6
  ```
- **异步日志丢弃速率**：
  ```promql
  rate(bh_obs_logs_dropped_total[1m])
  ```
- **全局内存池保留字节数（MB）**：
  ```promql
  bh_pool_reserved_bytes / 1048576
  ```

### 6.2 Prometheus 告警规则示例（`alerts.yml`）

```yaml
groups:
  - name: bh-http-alerts
    rules:
      - alert: BhHttpHigh5xxRate
        expr: |
          sum(rate(bh_http_requests_status_total{class="5xx"}[5m]))
          / clamp_min(sum(rate(bh_http_requests_total[5m])), 1) > 0.01
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "bh-http 5xx 错误率超过 1%"

      - alert: BhHttpHighP99Latency
        expr: |
          histogram_quantile(0.99, sum by (le) (rate(bh_http_request_duration_seconds_bucket[5m]))) > 0.05
        for: 3m
        labels:
          severity: warning
        annotations:
          summary: "bh-http P99 延迟超过 50ms"

      - alert: BhObsLogsDropping
        expr: rate(bh_obs_logs_dropped_total[5m]) > 0
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "异步日志缓冲区出现丢弃，请调大 ringCapacity 或检查磁盘写入"
```

---

## 7. 生产部署建议

1. **隔离 `/metrics` 暴露面**：`/metrics` 仅对内网 Prometheus 网段开放（可通过 Nginx/Envoy 路由规则或内网防火墙限制，不要直接暴露到公网）。
2. **合理设置日志水位**：默认 `ringCapacity = 2048`（256 KiB/线程），`DEBUG/INFO` 在 75% 水位开始丢弃，为 `WARN/ERROR` 预留 25% 余量；日志量大的业务建议调至 `4096` 或 `8192`。
3. **配合 `traceparent` 串联链路**：客户端或上游网关传入 W3C `traceparent` 时，`obs.middleware()` 会零分配提取 `traceId` / `spanId` 并自动写入慢请求与 5xx 的 JSON 日志字段，方便与 Loki / ELK / Jaeger 关联检索。
4. **注意 `bh_pool_reserved_bytes` 语义**：该指标反映的是 `BlockMemPool::global()` 已向操作系统申请的段总字节数（并非当前业务对象净占用）；若不需要监控内存池，可将 `obsCfg.includePoolStats = false`。
