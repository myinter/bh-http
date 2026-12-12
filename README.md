# bh-http

轻量级 C++20 服务端框架。一套路由可同时服务 HTTP/1.1、HTTP/2 和 HTTP/3，业务处理函数无需判断协议版本。

A lightweight C++20 server framework. The same routes handle HTTP/1.1, HTTP/2 and HTTP/3 without version checks in application code.

- **多种连接共用一个服务。** 同一个 `Server` 可注册 HTTP、WebSocket、TCP 和 UDP，支持 JSON 消息。

  **One server for multiple transports.** Register HTTP, WebSocket, TCP and UDP handlers on one `Server` with JSON support.

- **控制并发和内存。** 分别配置 I/O 线程和工作线程，限制请求体大小和每条连接的待发送数据量。

  **Control concurrency and memory.** Size I/O and worker pools separately and cap request bodies and queued bytes per connection.

- **只链接一个目标。** bh-net 和定制 trantor 编入 `bh::http`。[端口清单](ports/bh-http/vcpkg.json) 已声明 [BHCppHPToolKit](https://github.com/myinter/BHCppHPToolKit)，vcpkg 自动安装。

  **Link one target.** `bh::http` includes bh-net and a patched trantor. The [port manifest](ports/bh-http/vcpkg.json) pulls in BHCppHPToolKit automatically.

## 快速开始

**Quick start**

需要 CMake 3.20+、C++20 编译器和已初始化的 vcpkg。将 `VCPKG_ROOT` 指向 vcpkg 根目录。在空目录中保存以下三个文件。

Use CMake 3.20+, a C++20 compiler and a bootstrapped vcpkg. Set `VCPKG_ROOT` to its root and save these three files in an empty directory.

`vcpkg.json`

```json
{ "dependencies": ["bh-http"] }
```

`CMakeLists.txt`

```cmake
cmake_minimum_required(VERSION 3.20)
project(demo LANGUAGES CXX)
find_package(bh-http CONFIG REQUIRED)
add_executable(demo main.cpp)
target_link_libraries(demo PRIVATE bh::http)
```

`main.cpp`

```cpp
#include <bh_http/Server.hpp>
#include <string>

int main() {
    bh_http::Server server;
    server.get("/hello/:name", [](const bh_http::Request& req) {
        auto name = req.params().get("name");
        return bh_http::Response::text(bh_http::Status::Ok,
                                       "Hello, " + std::string(name) + "!");
    });
    return server.run();
}
```

## 通过 vcpkg Overlay Ports 构建

**Build with vcpkg Overlay Ports**

```sh
git clone --depth 1 https://github.com/myinter/bh-http.git
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE="$VCPKG_ROOT/scripts/buildsystems/vcpkg.cmake" \
  -DVCPKG_OVERLAY_PORTS="$PWD/bh-http/ports"
cmake --build build --config Release
./build/demo
```

另开终端运行 `curl http://127.0.0.1:8080/hello/Ada`，应返回 `Hello, Ada!`。默认启用 HTTP/1.1 和 JSON。HTTP/2、HTTP/3 需启用对应的 vcpkg 功能并配置 TLS。

In another terminal, run `curl http://127.0.0.1:8080/hello/Ada` to get `Hello, Ada!`. HTTP/1.1 and JSON are enabled by default. HTTP/2 and HTTP/3 require their vcpkg features and TLS configuration.

[协议与 TLS](GUIDE.md#protocols) · [中间件与 Socket](GUIDE.md#development) · [JSON 示例](examples/hello/) · [MIT 许可](LICENSE) · [trantor 许可](third_party/trantor/License)

[Protocols and TLS](GUIDE.md#protocols) · [Middleware and sockets](GUIDE.md#development) · [JSON example](examples/hello/) · [MIT license](LICENSE) · [trantor license](third_party/trantor/License)
