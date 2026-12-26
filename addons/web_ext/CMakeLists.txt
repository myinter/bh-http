find_package(ZLIB)

# ---------------------------------------------------------------------------
# gzip 后端选择 / gzip backend selection
#
# BH_WEB_EXT_GZIP_BACKEND:
#   AUTO       - 依次探测 libdeflate -> ISA-L -> zlib，找到即用
#   libdeflate - 强制使用 libdeflate（未找到则配置失败）
#   isal       - 强制使用 Intel ISA-L（未找到则配置失败）
#   zlib       - 强制使用 zlib（未找到则配置失败）
#   none       - 关闭实时 gzip（hasGzipSupport() 返回 false）
#
# 每个后端均使用 thread_local 复用的压缩状态，并把结果直接写入调用方
# 提供的连续缓冲区（gzipCompressInto 直接写入 PooledString），避免临时
# std::string 拷贝。
# ---------------------------------------------------------------------------
set(BH_WEB_EXT_GZIP_BACKEND "AUTO" CACHE STRING
  "gzip backend for bh-http-web-ext: AUTO, libdeflate, isal, zlib or none")
set_property(CACHE BH_WEB_EXT_GZIP_BACKEND PROPERTY STRINGS AUTO libdeflate isal zlib none)
string(TOLOWER "${BH_WEB_EXT_GZIP_BACKEND}" _bh_gzip_requested)
if(NOT _bh_gzip_requested MATCHES "^(auto|libdeflate|isal|zlib|none)$")
  message(FATAL_ERROR
    "Unknown BH_WEB_EXT_GZIP_BACKEND='${BH_WEB_EXT_GZIP_BACKEND}' "
    "(expected AUTO, libdeflate, isal, zlib or none)")
endif()

set(_bh_gzip_backend "none")
set(_bh_gzip_target "")

# --- libdeflate -------------------------------------------------------------
if(_bh_gzip_requested STREQUAL "auto" OR _bh_gzip_requested STREQUAL "libdeflate")
  find_package(libdeflate CONFIG QUIET)
  if(TARGET libdeflate::libdeflate_static)
    set(_bh_libdeflate_link libdeflate::libdeflate_static)
  elseif(TARGET libdeflate::libdeflate_shared)
    set(_bh_libdeflate_link libdeflate::libdeflate_shared)
  else()
    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND)
      pkg_check_modules(BH_LIBDEFLATE QUIET IMPORTED_TARGET libdeflate)
      if(TARGET PkgConfig::BH_LIBDEFLATE)
        set(_bh_libdeflate_link PkgConfig::BH_LIBDEFLATE)
      endif()
    endif()
    if(NOT _bh_libdeflate_link)
      find_path(BH_LIBDEFLATE_INCLUDE_DIR libdeflate.h)
      find_library(BH_LIBDEFLATE_LIBRARY NAMES deflate libdeflate)
      if(BH_LIBDEFLATE_INCLUDE_DIR AND BH_LIBDEFLATE_LIBRARY)
        add_library(bh_web_ext_libdeflate_raw UNKNOWN IMPORTED)
        set_target_properties(bh_web_ext_libdeflate_raw PROPERTIES
          IMPORTED_LOCATION "${BH_LIBDEFLATE_LIBRARY}"
          INTERFACE_INCLUDE_DIRECTORIES "${BH_LIBDEFLATE_INCLUDE_DIR}")
        set(_bh_libdeflate_link bh_web_ext_libdeflate_raw)
      endif()
    endif()
  endif()
  if(_bh_libdeflate_link)
    # 统一包装为固定名称的 INTERFACE 目标，安装后的 config 文件只需重建同名目标。
    add_library(bh_web_ext_libdeflate INTERFACE IMPORTED)
    set_target_properties(bh_web_ext_libdeflate PROPERTIES
      INTERFACE_LINK_LIBRARIES "${_bh_libdeflate_link}")
    set(_bh_gzip_backend "libdeflate")
    set(_bh_gzip_target bh_web_ext_libdeflate)
  endif()
endif()

# --- Intel ISA-L ------------------------------------------------------------
if(_bh_gzip_backend STREQUAL "none" AND
   (_bh_gzip_requested STREQUAL "auto" OR _bh_gzip_requested STREQUAL "isal"))
  find_package(unofficial-isal CONFIG QUIET)
  if(TARGET unofficial::isal::isal)
    get_target_property(_bh_isal_inc unofficial::isal::isal INTERFACE_INCLUDE_DIRECTORIES)
  endif()
  find_path(BH_ISAL_INCLUDE_DIR igzip_lib.h
    HINTS ${_bh_isal_inc}
    PATH_SUFFIXES isal isa-l)
  if(NOT TARGET unofficial::isal::isal)
    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND)
      pkg_check_modules(BH_ISAL QUIET IMPORTED_TARGET libisal)
    endif()
    if(NOT TARGET PkgConfig::BH_ISAL)
      find_library(BH_ISAL_LIBRARY NAMES isal isa-l_static isa-l)
    endif()
  endif()
  if(TARGET unofficial::isal::isal)
    set(_bh_isal_link unofficial::isal::isal)
  elseif(TARGET PkgConfig::BH_ISAL)
    set(_bh_isal_link PkgConfig::BH_ISAL)
  elseif(BH_ISAL_LIBRARY)
    add_library(bh_web_ext_isal_raw UNKNOWN IMPORTED)
    set_target_properties(bh_web_ext_isal_raw PROPERTIES
      IMPORTED_LOCATION "${BH_ISAL_LIBRARY}")
    set(_bh_isal_link bh_web_ext_isal_raw)
  endif()
  if(_bh_isal_link AND BH_ISAL_INCLUDE_DIR)
    add_library(bh_web_ext_isal INTERFACE IMPORTED)
    set_target_properties(bh_web_ext_isal PROPERTIES
      INTERFACE_LINK_LIBRARIES "${_bh_isal_link}"
      INTERFACE_INCLUDE_DIRECTORIES "${BH_ISAL_INCLUDE_DIR}")
    set(_bh_gzip_backend "isal")
    set(_bh_gzip_target bh_web_ext_isal)
  endif()
endif()

# --- zlib fallback ----------------------------------------------------------
if(_bh_gzip_backend STREQUAL "none" AND
   (_bh_gzip_requested STREQUAL "auto" OR _bh_gzip_requested STREQUAL "zlib"))
  if(ZLIB_FOUND)
    set(_bh_gzip_backend "zlib")
    set(_bh_gzip_target ZLIB::ZLIB)
  endif()
endif()

if(NOT _bh_gzip_requested STREQUAL "auto" AND
   NOT _bh_gzip_requested STREQUAL "none" AND
   _bh_gzip_backend STREQUAL "none")
  message(FATAL_ERROR
    "BH_WEB_EXT_GZIP_BACKEND='${BH_WEB_EXT_GZIP_BACKEND}' was requested, "
    "but the ${_bh_gzip_requested} library was not found")
endif()

add_library(bh-http-web-ext STATIC
  src/WebExt.cpp
)
add_library(bh::http-web-ext ALIAS bh-http-web-ext)
target_compile_features(bh-http-web-ext PUBLIC cxx_std_20)
target_include_directories(bh-http-web-ext PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(bh-http-web-ext PUBLIC bh-http)

set(BH_HTTP_WEB_EXT_HAS_ZLIB OFF PARENT_SCOPE)
set(BH_HTTP_WEB_EXT_HAS_LIBDEFLATE OFF PARENT_SCOPE)
set(BH_HTTP_WEB_EXT_HAS_ISAL OFF PARENT_SCOPE)

if(NOT _bh_gzip_backend STREQUAL "none")
  target_compile_definitions(bh-http-web-ext PRIVATE BH_WEB_EXT_HAS_GZIP=1)
  target_link_libraries(bh-http-web-ext PRIVATE ${_bh_gzip_target})
  if(_bh_gzip_backend STREQUAL "libdeflate")
    target_compile_definitions(bh-http-web-ext PRIVATE BH_WEB_EXT_GZIP_LIBDEFLATE=1)
    set(BH_HTTP_WEB_EXT_HAS_LIBDEFLATE ON PARENT_SCOPE)
  elseif(_bh_gzip_backend STREQUAL "isal")
    target_compile_definitions(bh-http-web-ext PRIVATE BH_WEB_EXT_GZIP_ISAL=1)
    set(BH_HTTP_WEB_EXT_HAS_ISAL ON PARENT_SCOPE)
  else()
    target_compile_definitions(bh-http-web-ext PRIVATE BH_WEB_EXT_HAS_ZLIB=1)
    set(BH_HTTP_WEB_EXT_HAS_ZLIB ON PARENT_SCOPE)
  endif()
  message(STATUS "bh-http-web-ext: gzip backend = ${_bh_gzip_backend}")
else()
  message(STATUS "bh-http-web-ext: gzip disabled")
endif()

if(BH_HTTP_BUILD_TESTS OR (BH_HTTP_IN_TREE AND BUILD_TESTING))
  add_executable(web-ext-test tests/web_ext_test.cpp)
  target_link_libraries(web-ext-test PRIVATE bh-http-web-ext)
  if(ZLIB_FOUND)
    # 测试程序始终用 zlib 解压校验各后端输出（即使压缩后端不是 zlib）。
    target_compile_definitions(web-ext-test PRIVATE BH_WEB_EXT_HAS_ZLIB=1)
    target_link_libraries(web-ext-test PRIVATE ZLIB::ZLIB)
  endif()
  add_test(NAME web-ext-test COMMAND web-ext-test)
  set_tests_properties(web-ext-test PROPERTIES TIMEOUT 20)

  add_executable(web-ext-bench tests/web_ext_bench.cpp)
  target_link_libraries(web-ext-bench PRIVATE bh-http-web-ext)
endif()

if(NOT BH_HTTP_IN_TREE)
  set_target_properties(bh-http-web-ext PROPERTIES EXPORT_NAME http-web-ext)
  install(TARGETS bh-http-web-ext
    EXPORT bh-http-targets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
  )
  install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
endif()
