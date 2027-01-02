cmake_minimum_required(VERSION 3.20)
project(bh-http VERSION 0.1.63 LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

# 发布构建默认优化：LTO + PGO / Release optimization defaults.
include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/BhHttpOptimizations.cmake)

option(BH_HTTP_ENABLE_JSON "Enable JSON support (yyjson)" ON)
option(BH_HTTP_ENABLE_H2 "Enable HTTP/2 over TLS using nghttp2" OFF)
option(BH_HTTP_ENABLE_H3 "Enable HTTP/3 over QUIC using ngtcp2 + nghttp3 + OpenSSL 3.5+" OFF)
option(BH_HTTP_ENABLE_CARES "Enable the c-ares DNS resolver" OFF)
option(BH_HTTP_ENABLE_OBS "Build optional bh-http-obs observability addon" OFF)
option(BH_HTTP_ENABLE_WEB_EXT "Build optional bh-http-web-ext commercial web addon" OFF)
option(BH_NET_ENABLE_CLUSTER "Build optional bh-net-cluster distributed RPC/routing addon" OFF)
option(BH_HTTP_WS_DIAGNOSTICS "Instrument WebSocket and transport traffic for benchmarks" OFF)
option(BH_HTTP_WS_ECHO_HEADROOM "Reuse short WebSocket receive headroom for synchronous echoes" OFF)
option(BH_HTTP_REQUEST_POOL_STATS "Instrument request pool operations for benchmarks" OFF)
option(BH_HTTP_RESPONSE_REUSE_STATS "Instrument response metadata creation and body growth" OFF)

find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
if(NOT TARGET BHCppHPToolKit::BHCppHPToolKit)
  find_package(BHCppHPToolKit 0.2.55 CONFIG REQUIRED)
endif()
function(bh_add_transport)
  set(BH_HTTP_EMBEDDED_TRANTOR ON)
  set(BUILD_SHARED_LIBS OFF)
  set(BUILD_TESTING OFF)
  set(BUILD_C-ARES ${BH_HTTP_ENABLE_CARES})
  set(USE_SPDLOG OFF)
  add_subdirectory(third_party/trantor)
  if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(bh_http_transport PRIVATE -Wno-error=unused-result)
  endif()
endfunction()
bh_add_transport()

target_sources(bh_http_transport PRIVATE bh_net/src/TlsCapabilities.cpp)
target_include_directories(bh_http_transport PRIVATE bh_net/include)
option(BH_NET_ENABLE_PICOTLS "Enable picotls for server-side TLS 1.3" ON)
if(BH_NET_ENABLE_PICOTLS AND NOT WIN32 AND OPENSSL_VERSION VERSION_GREATER_EQUAL "1.1.1")
  set(pico_sources third_party/picotls/lib/picotls.c third_party/picotls/lib/openssl.c
      third_party/picotls/lib/hpke.c third_party/picotls/lib/pembase64.c)
  target_sources(bh_http_transport PRIVATE ${pico_sources})
  target_sources(bh_http_transport PRIVATE src/PicotlsLock.cpp)
  set_source_files_properties(${pico_sources} TARGET_DIRECTORY bh_http_transport PROPERTIES COMPILE_OPTIONS "-w")
  target_include_directories(bh_http_transport SYSTEM PRIVATE third_party/picotls/include)
  target_compile_definitions(bh_http_transport PRIVATE BH_NET_PICOTLS)
endif()

if(BH_HTTP_ENABLE_H2)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(NGHTTP2 REQUIRED IMPORTED_TARGET libnghttp2>=1.61)
endif()

if(BH_HTTP_ENABLE_H3)
  find_package(OpenSSL 3.5 REQUIRED)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(QUIC REQUIRED IMPORTED_TARGET libngtcp2_crypto_ossl>=1.26.0 libngtcp2>=1.26.0 libnghttp3>=1.19.0)
endif()

add_library(bh-http STATIC
  bh_net/src/Runtime.cpp
  bh_net/src/TcpClient.cpp
  bh_net/src/TcpEndpoint.cpp
  bh_net/src/UdpClient.cpp
  bh_net/src/UdpEndpoint.cpp
  src/HttpClient.cpp
  src/HttpParser.cpp
  src/Router.cpp
  src/WebSocket.cpp
  src/WebSocketUtf8.cpp
  src/WebSocketClient.cpp
  src/Server.cpp
)
add_library(bh::http ALIAS bh-http)
target_compile_features(bh-http PUBLIC cxx_std_20)
if(BH_HTTP_WS_ECHO_HEADROOM)
  target_compile_definitions(bh-http PRIVATE BH_HTTP_WS_ECHO_HEADROOM=1)
endif()
if(BH_HTTP_WS_DIAGNOSTICS)
  target_compile_definitions(bh_http_transport PRIVATE BH_HTTP_WS_DIAGNOSTICS=1)
  target_compile_definitions(bh-http PUBLIC BH_HTTP_WS_DIAGNOSTICS=1)
endif()
option(BH_TRANTOR_PURE_READ_DISPATCH "Experiment with exact POLLIN raw dispatch" ON)
if(BH_TRANTOR_PURE_READ_DISPATCH)
  target_compile_definitions(bh_http_transport PRIVATE BH_TRANTOR_PURE_READ_DISPATCH=1)
endif()
set(BH_TRANTOR_BENCH_READY_LIMIT "256" CACHE STRING "Linux experiment epoll batch limit")
set_property(CACHE BH_TRANTOR_BENCH_READY_LIMIT PROPERTY STRINGS 16 32 64 128 256)
if(NOT BH_TRANTOR_BENCH_READY_LIMIT MATCHES "^(16|32|64|128|256)$")
  message(FATAL_ERROR "Invalid BH_TRANTOR_BENCH_READY_LIMIT")
endif()
if(NOT BH_TRANTOR_BENCH_READY_LIMIT STREQUAL "256")
  if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "BH_TRANTOR_BENCH_READY_LIMIT requires Linux")
  endif()
  target_compile_definitions(bh_http_transport PRIVATE
    BH_TRANTOR_BENCH_READY_LIMIT=${BH_TRANTOR_BENCH_READY_LIMIT})
endif()

set(_bh_default_direct_epoll OFF)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  set(_bh_default_direct_epoll ON)
endif()
option(BH_TRANTOR_DIRECT_EPOLL "Dispatch Linux epoll results without a ready list" ${_bh_default_direct_epoll})
set(BH_TRANTOR_PREFETCH_DISTANCE "0" CACHE STRING "Linux direct epoll prefetch distance: 0,1,2,4,8")
set_property(CACHE BH_TRANTOR_PREFETCH_DISTANCE PROPERTY STRINGS 0 1 2 4 8)
if(NOT BH_TRANTOR_PREFETCH_DISTANCE MATCHES "^(0|1|2|4|8)$")
  message(FATAL_ERROR "Invalid BH_TRANTOR_PREFETCH_DISTANCE")
endif()
if(BH_TRANTOR_DIRECT_EPOLL)
  if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "BH_TRANTOR_DIRECT_EPOLL requires Linux")
  endif()
  target_compile_definitions(bh_http_transport PRIVATE BH_TRANTOR_DIRECT_EPOLL=1
    BH_TRANTOR_PREFETCH_DISTANCE=${BH_TRANTOR_PREFETCH_DISTANCE})
endif()

# Keep these switches local to the affected sources for paired benchmarks.
option(BH_TRANTOR_PLAIN_DIRECT_WRITE "Bypass TLS dispatch for plaintext writes" ON)
if(NOT BH_TRANTOR_PLAIN_DIRECT_WRITE)
  set_property(SOURCE third_party/trantor/trantor/net/inner/TcpConnectionImpl.cc
    APPEND PROPERTY COMPILE_DEFINITIONS BH_TRANTOR_LEGACY_WRITE_DISPATCH=1)
endif()
option(BH_HTTP_CHECKED_SEND "Use the checked send path for HTTP and WebSocket" ON)
if(NOT BH_HTTP_CHECKED_SEND)
  set_property(SOURCE src/Server.cpp src/WebSocket.cpp
    APPEND PROPERTY COMPILE_DEFINITIONS BH_HTTP_LEGACY_SEND_CHECKS=1)
endif()

option(BH_TRANTOR_ADAPTIVE_READY "Build experimental Linux epoll batch controller" OFF)
if(BH_TRANTOR_ADAPTIVE_READY)
  if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "BH_TRANTOR_ADAPTIVE_READY requires Linux epoll")
  endif()
  # Both public layouts must agree for build-tree and installed consumers.
  target_compile_definitions(bh_http_transport PUBLIC BH_TRANTOR_ADAPTIVE_READY=1)
  target_compile_definitions(bh-http PUBLIC BH_TRANTOR_ADAPTIVE_READY=1)
endif()
if(BH_HTTP_RESPONSE_REUSE_STATS)
  target_compile_definitions(bh-http PUBLIC BH_HTTP_RESPONSE_REUSE_STATS=1)
endif()
if(BH_HTTP_REQUEST_POOL_STATS)
  # Request's layout includes a diagnostic owner marker in this build.
  target_compile_definitions(bh-http PUBLIC BH_HTTP_REQUEST_POOL_STATS=1)
endif()
target_include_directories(bh-http PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/bh_net/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}/bh-http/vendor>
)
# Object library members are archived directly in bh-http.
target_link_libraries(bh-http PUBLIC
  $<BUILD_INTERFACE:bh_http_transport>
  BHCppHPToolKit::BHCppHPToolKit Threads::Threads OpenSSL::SSL OpenSSL::Crypto
)
if(BH_TRANTOR_IO_DIAGNOSTICS)
  # Installed consumers also compile EventLoop's diagnostic layout.
  target_compile_definitions(bh-http PUBLIC BH_TRANTOR_IO_DIAGNOSTICS=1)
endif()
if(BH_TRANTOR_ENABLE_IO_URING AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
  target_compile_definitions(bh-http PUBLIC BH_TRANTOR_IO_URING=1)
  target_link_libraries(bh-http PUBLIC $<BUILD_INTERFACE:PkgConfig::LIBURING> $<INSTALL_INTERFACE:uring>)
endif()
if(BH_HTTP_ENABLE_CARES)
  target_link_libraries(bh-http PRIVATE $<INSTALL_INTERFACE:c-ares_lib>)
  if(APPLE)
    target_link_libraries(bh-http PRIVATE $<INSTALL_INTERFACE:resolv>)
  endif()
endif()
if(WIN32)
  target_link_libraries(bh-http PUBLIC ws2_32 rpcrt4 crypt32 secur32 iphlpapi)
elseif(CMAKE_SYSTEM_NAME STREQUAL "SunOS")
  target_link_libraries(bh-http PUBLIC socket)
endif()
get_target_property(transport_libs bh_http_transport LINK_LIBRARIES)
if("atomic" IN_LIST transport_libs)
  target_link_libraries(bh-http PUBLIC atomic)
endif()
if(MSVC)
  target_compile_options(bh-http PRIVATE /utf-8 /permissive-)
  target_compile_definitions(bh-http PRIVATE _WIN32_WINNT=0x0A00 NOMINMAX WIN32_LEAN_AND_MEAN)
endif()

if(BH_HTTP_ENABLE_JSON)
  target_compile_definitions(bh-http PUBLIC BH_HTTP_ENABLE_JSON=1)
  target_sources(bh-http PRIVATE third_party/yyjson/src/yyjson.c
                                 third_party/yyjson/src/JsonSimd.cpp)
  target_compile_features(bh-http PRIVATE c_std_99)
  target_include_directories(bh-http PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/third_party/yyjson/src>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}/bh-http/vendor/yyjson>)
  if(NOT BH_HTTP_IN_TREE)
    install(FILES third_party/yyjson/src/yyjson.h
            DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/bh-http/vendor/yyjson)
    install(FILES third_party/yyjson/LICENSE DESTINATION ${CMAKE_INSTALL_DATADIR}/bh-http
            RENAME yyjson-LICENSE)
  endif()
endif()

if(BH_HTTP_ENABLE_H2)
  target_sources(bh-http PRIVATE src/Http2Session.cpp)
  target_link_libraries(bh-http PRIVATE PkgConfig::NGHTTP2)
  target_compile_definitions(bh-http PRIVATE BH_HTTP_ENABLE_H2=1)
endif()

if(BH_HTTP_ENABLE_H3)
  target_sources(bh-http PRIVATE src/Http3Server.cpp src/Http3Client.cpp)
  target_link_libraries(bh-http PRIVATE PkgConfig::QUIC)
  target_compile_definitions(bh-http PRIVATE BH_HTTP_ENABLE_H3=1)
endif()

option(BH_HTTP_BUILD_IO_BENCHMARKS "Build Linux TCP I/O comparison tools" OFF)
if(BH_HTTP_BUILD_IO_BENCHMARKS AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
  add_executable(trantor-tcp-bench tests/trantor_tcp_bench.cpp)
  target_link_libraries(trantor-tcp-bench PRIVATE bh-http)
  if(BH_TRANTOR_IO_DIAGNOSTICS)
    target_compile_definitions(trantor-tcp-bench PRIVATE BH_TRANTOR_IO_DIAGNOSTICS=1)
  endif()
endif()

option(BH_HTTP_BUILD_TESTS "Build protocol-independent stream tests" OFF)
if(BH_HTTP_BUILD_TESTS OR (BH_HTTP_IN_TREE AND BUILD_TESTING))
  enable_testing()
  if(BH_HTTP_ENABLE_JSON)
    add_executable(bh-json-simd-test tests/json_simd.cpp)
    target_link_libraries(bh-json-simd-test PRIVATE bh-http)
    add_test(NAME bh-json-simd COMMAND bh-json-simd-test)
  endif()
  if(APPLE OR CMAKE_SYSTEM_NAME STREQUAL "Linux")
    if(BH_TRANTOR_ENABLE_IO_URING AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
      add_executable(uring-transport-test tests/uring_transport.cpp)
      target_link_libraries(uring-transport-test PRIVATE bh-http)
      add_test(NAME uring-transport COMMAND uring-transport-test)
      set_tests_properties(uring-transport PROPERTIES TIMEOUT 30 SKIP_RETURN_CODE 77)
      add_executable(uring-pressure-test tests/uring_pressure.cpp)
      target_link_libraries(uring-pressure-test PRIVATE bh-http)
      add_test(NAME uring-pressure COMMAND uring-pressure-test)
      set_tests_properties(uring-pressure PROPERTIES TIMEOUT 90 SKIP_RETURN_CODE 77)
    endif()
    add_executable(trantor-io-test tests/trantor_io.cpp)
    target_link_libraries(trantor-io-test PRIVATE bh-http)
    add_test(NAME trantor-io COMMAND trantor-io-test)
    set_tests_properties(trantor-io PROPERTIES TIMEOUT 15)
    add_executable(reuseport-listen-test tests/reuseport_listen.cpp)
    target_link_libraries(reuseport-listen-test PRIVATE bh-http)
    add_test(NAME reuseport-listen COMMAND reuseport-listen-test)
    set_tests_properties(reuseport-listen PROPERTIES TIMEOUT 15)
    add_executable(tls-fairness-test tests/tls_fairness.cpp)
    target_link_libraries(tls-fairness-test PRIVATE bh-http OpenSSL::SSL OpenSSL::Crypto)
    target_compile_definitions(tls-fairness-test PRIVATE
      BH_TEST_CERT_DIR="${CMAKE_CURRENT_SOURCE_DIR}/third_party/trantor/trantor/tests")
    add_test(NAME tls-fairness COMMAND tls-fairness-test)
    set_tests_properties(tls-fairness PROPERTIES TIMEOUT 30)
  endif()
  add_executable(http-fastpath-test tests/fastpath.cpp)
  target_include_directories(http-fastpath-test PRIVATE src)
  target_link_libraries(http-fastpath-test PRIVATE bh-http)
  add_test(NAME http-fastpath COMMAND http-fastpath-test)
  add_executable(stream-cancel-test tests/stream_cancel.cpp)
  target_include_directories(stream-cancel-test PRIVATE src)
  target_link_libraries(stream-cancel-test PRIVATE bh-http)
  add_test(NAME stream-cancel COMMAND stream-cancel-test)
  set_tests_properties(stream-cancel PROPERTIES TIMEOUT 30)
  if(WIN32)
    add_executable(http-file-windows tests/file_windows.cpp)
    target_include_directories(http-file-windows PRIVATE src)
    target_link_libraries(http-file-windows PRIVATE bh-http)
    add_test(NAME http-file-windows COMMAND http-file-windows)
  endif()
  add_executable(http-body-test tests/body.cpp)
  target_include_directories(http-body-test PRIVATE src)
  target_link_libraries(http-body-test PRIVATE bh-http)
  add_test(NAME http-body COMMAND http-body-test)
  set_tests_properties(http-body PROPERTIES TIMEOUT 15)
endif()

option(BH_HTTP_BUILD_QUIC_TESTS "Build HTTP/3 resource tests" OFF)
if(BH_HTTP_BUILD_QUIC_TESTS AND BH_HTTP_ENABLE_H3)
  enable_testing()
  add_executable(quic-limits-test tests/quic_limits.cpp)
  target_include_directories(quic-limits-test PRIVATE src)
  target_link_libraries(quic-limits-test PRIVATE bh-http PkgConfig::QUIC)
  add_test(NAME quic-limits COMMAND quic-limits-test)
  set_tests_properties(quic-limits PROPERTIES TIMEOUT 15)
  set(BH_HTTP_TEST_PYTHON "${CMAKE_BINARY_DIR}/h3-client/bin/python"
      CACHE FILEPATH "Optional Python interpreter with aioquic")
  if(EXISTS "${BH_HTTP_TEST_PYTHON}")
    add_test(NAME quic-listener
      COMMAND "${BH_HTTP_TEST_PYTHON}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/quic_listener.py"
              "$<TARGET_FILE:quic-limits-test>")
    set_tests_properties(quic-listener PROPERTIES TIMEOUT 25)
  endif()
endif()

if(BH_HTTP_ENABLE_OBS)
  add_subdirectory(addons/obs)
endif()

set(BH_HTTP_WEB_EXT_HAS_ZLIB OFF)
set(BH_HTTP_WEB_EXT_HAS_LIBDEFLATE OFF)
set(BH_HTTP_WEB_EXT_HAS_ISAL OFF)
if(BH_HTTP_ENABLE_WEB_EXT)
  add_subdirectory(addons/web_ext)
endif()

if(BH_NET_ENABLE_CLUSTER)
  add_subdirectory(addons/cluster)
endif()

if(BH_HTTP_IN_TREE)
  return()
endif()
if(BH_HTTP_ENABLE_CARES)
  install(FILES third_party/trantor/cmake_modules/Findc-ares.cmake
    DESTINATION ${CMAKE_INSTALL_DATADIR}/bh-http)
endif()
install(FILES LICENSE DESTINATION ${CMAKE_INSTALL_DATADIR}/bh-http)
set_target_properties(bh-http PROPERTIES EXPORT_NAME http)
install(TARGETS bh-http
  EXPORT bh-http-targets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
  LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
  RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
install(DIRECTORY bh_net/include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})

install(EXPORT bh-http-targets
  FILE bh-http-targets.cmake
  NAMESPACE bh::
  DESTINATION ${CMAKE_INSTALL_DATADIR}/bh-http
)

configure_package_config_file(
  cmake/bh-httpConfig.cmake.in
  ${CMAKE_CURRENT_BINARY_DIR}/bh-httpConfig.cmake
  INSTALL_DESTINATION ${CMAKE_INSTALL_DATADIR}/bh-http
)
write_basic_package_version_file(
  ${CMAKE_CURRENT_BINARY_DIR}/bh-httpConfigVersion.cmake
  VERSION ${PROJECT_VERSION}
  COMPATIBILITY SameMajorVersion
)
install(FILES
  ${CMAKE_CURRENT_BINARY_DIR}/bh-httpConfig.cmake
  ${CMAKE_CURRENT_BINARY_DIR}/bh-httpConfigVersion.cmake
  DESTINATION ${CMAKE_INSTALL_DATADIR}/bh-http
)

