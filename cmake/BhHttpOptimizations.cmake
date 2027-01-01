# Release optimization defaults: LTO + PGO.
#
# 发布构建默认开启 LTO 与 PGO：
#   - BH_HTTP_ENABLE_LTO=ON（Release/RelWithDebInfo/MinSizeRel 生效）
#   - BH_HTTP_ENABLE_PGO=ON：存在 BH_HTTP_PGO_PROFILE（或默认 profile 目录）
#     时使用 -fprofile-use；未提供 profile 时仅给出提示并回退为 LTO-only，
#     因此普通 cmake 配置不会失败。可用 scripts/build-release-pgo.sh 完成
#     “插桩构建 -> 训练 -> 合并 profile -> 正式构建”的完整流程。
#   - BH_HTTP_PGO_GENERATE=ON 用于训练阶段的插桩构建。
#   - BH_HTTP_ENABLE_X86_64_V3=ON 可选启用 -march=x86-64-v3（仅 x86_64 release）。
include_guard(GLOBAL)

option(BH_HTTP_ENABLE_LTO
  "Enable LTO for non-Debug builds (default ON)" ON)
option(BH_HTTP_ENABLE_PGO
  "Enable PGO for non-Debug builds when a profile is available (default ON)" ON)
option(BH_HTTP_PGO_GENERATE
  "Build with PGO instrumentation to collect a profile" OFF)
option(BH_HTTP_ENABLE_X86_64_V3
  "Enable -march=x86-64-v3 for non-Debug x86_64 builds" OFF)
set(BH_HTTP_PGO_PROFILE "" CACHE FILEPATH
  "PGO profile: Clang .profdata file or GCC profile directory")
set(BH_HTTP_PGO_PROFILE_DIR "${CMAKE_BINARY_DIR}/pgo-profile" CACHE PATH
  "Directory used to collect PGO profiles")

if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  set(_bh_http_pgo_family "clang")
elseif(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
  set(_bh_http_pgo_family "gcc")
else()
  set(_bh_http_pgo_family "unsupported")
endif()

# --- LTO ---------------------------------------------------------------------
if(BH_HTTP_ENABLE_LTO AND NOT BH_HTTP_PGO_GENERATE)
  include(CheckIPOSupported)
  check_ipo_supported(RESULT _bh_http_ipo_result
                      OUTPUT _bh_http_ipo_output
                      LANGUAGES C CXX)
  if(_bh_http_ipo_result)
    foreach(_cfg RELEASE RELWITHDEBINFO MINSIZEREL)
      set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_${_cfg} ON)
    endforeach()
    message(STATUS "bh-http: LTO enabled for release builds")
  else()
    message(STATUS "bh-http: LTO unavailable: ${_bh_http_ipo_output}")
  endif()
endif()

# --- PGO ---------------------------------------------------------------------
if(_bh_http_pgo_family STREQUAL "unsupported")
  if(BH_HTTP_ENABLE_PGO OR BH_HTTP_PGO_GENERATE)
    message(STATUS "bh-http: PGO unsupported for compiler ${CMAKE_CXX_COMPILER_ID}")
  endif()
elseif(BH_HTTP_PGO_GENERATE)
  if(_bh_http_pgo_family STREQUAL "clang")
    add_compile_options("$<$<NOT:$<CONFIG:Debug>>:-fprofile-generate>")
    add_link_options("$<$<NOT:$<CONFIG:Debug>>:-fprofile-generate>")
  else()
    file(MAKE_DIRECTORY "${BH_HTTP_PGO_PROFILE_DIR}")
    add_compile_options("$<$<NOT:$<CONFIG:Debug>>:-fprofile-generate=${BH_HTTP_PGO_PROFILE_DIR}>")
    add_link_options("$<$<NOT:$<CONFIG:Debug>>:-fprofile-generate=${BH_HTTP_PGO_PROFILE_DIR}>")
  endif()
  message(STATUS "bh-http: PGO instrumentation enabled (profile dir: ${BH_HTTP_PGO_PROFILE_DIR})")
elseif(BH_HTTP_ENABLE_PGO)
  if(NOT BH_HTTP_PGO_PROFILE AND DEFINED ENV{BH_HTTP_PGO_PROFILE}
     AND NOT "$ENV{BH_HTTP_PGO_PROFILE}" STREQUAL "")
    set(BH_HTTP_PGO_PROFILE "$ENV{BH_HTTP_PGO_PROFILE}")
  endif()

  set(_bh_http_pgo_use "")
  if(_bh_http_pgo_family STREQUAL "clang")
    set(_bh_pgo_candidate "${BH_HTTP_PGO_PROFILE}")
    if(NOT _bh_pgo_candidate)
      set(_bh_pgo_candidate "${BH_HTTP_PGO_PROFILE_DIR}/merged.profdata")
    endif()
    if(EXISTS "${_bh_pgo_candidate}" AND NOT IS_DIRECTORY "${_bh_pgo_candidate}")
      set(_bh_http_pgo_use "${_bh_pgo_candidate}")
    endif()
  else()
    set(_bh_pgo_dir "${BH_HTTP_PGO_PROFILE}")
    if(NOT _bh_pgo_dir)
      set(_bh_pgo_dir "${BH_HTTP_PGO_PROFILE_DIR}")
    endif()
    if(EXISTS "${_bh_pgo_dir}" AND IS_DIRECTORY "${_bh_pgo_dir}")
      file(GLOB_RECURSE _bh_pgo_gcda "${_bh_pgo_dir}/*.gcda")
      if(_bh_pgo_gcda)
        set(_bh_http_pgo_use "${_bh_pgo_dir}")
      endif()
    endif()
  endif()

  if(_bh_http_pgo_use)
    if(_bh_http_pgo_family STREQUAL "clang")
      add_compile_options(
        "$<$<NOT:$<CONFIG:Debug>>:-fprofile-use=${_bh_http_pgo_use}>"
        # Stale-profile function hash mismatches are expected after source edits
        # until the profile is retrained; do not let them fail -Werror builds.
        "$<$<NOT:$<CONFIG:Debug>>:-Wno-backend-plugin>")
      set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${_bh_http_pgo_use}")
      file(SHA256 "${_bh_http_pgo_use}" _bh_pgo_digest_input)
    else()
      add_compile_options(
        "$<$<NOT:$<CONFIG:Debug>>:-fprofile-use=${_bh_http_pgo_use}>"
        "$<$<NOT:$<CONFIG:Debug>>:-fprofile-correction>")
      file(GLOB_RECURSE _bh_pgo_files "${_bh_http_pgo_use}/*.gcda")
      list(SORT _bh_pgo_files)
      set(_bh_pgo_digest_input "")
      foreach(_bh_pgo_file IN LISTS _bh_pgo_files)
        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${_bh_pgo_file}")
        file(SHA256 "${_bh_pgo_file}" _bh_pgo_file_hash)
        string(APPEND _bh_pgo_digest_input "${_bh_pgo_file}:${_bh_pgo_file_hash};")
      endforeach()
    endif()
    if(_bh_pgo_digest_input)
      string(SHA256 _bh_pgo_digest "${_bh_pgo_digest_input}")
      # The PGO profile is an implicit compiler input. Bake its content digest
      # into the command line so replacing/regenerating the profile forces every
      # TU to rebuild; otherwise incremental ThinLTO links stale objects
      # (compiled with an older profile) with new ones and aborts with
      # "ProfileSummary: IDs have conflicting values".
      add_compile_options("$<$<NOT:$<CONFIG:Debug>>:-DBH_HTTP_PGO_DIGEST=${_bh_pgo_digest}>")
    endif()
    message(STATUS "bh-http: PGO enabled (${_bh_http_pgo_use})")
  else()
    message(WARNING
      "bh-http: PGO requested (${_bh_http_pgo_family}) but no matching profile found "
      "(set BH_HTTP_PGO_PROFILE or run scripts/build-release-pgo.sh on this compiler); "
      "falling back to LTO-only without PGO")
  endif()
endif()

# --- Optional x86-64-v3 ------------------------------------------------------
if(BH_HTTP_ENABLE_X86_64_V3 AND
   CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
  add_compile_options("$<$<NOT:$<CONFIG:Debug>>:-march=x86-64-v3>")
  message(STATUS "bh-http: x86-64-v3 code generation enabled for non-Debug builds")
endif()
