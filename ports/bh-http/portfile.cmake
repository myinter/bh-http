vcpkg_from_git(
    OUT_SOURCE_PATH SOURCE_PATH
    URL "https://github.com/myinter/bh-http.git"
    REF "3b6fbb7a251723e413c6fe05237365db6a4f44b0"
    HEAD_REF main
)

set(VCPKG_LIBRARY_LINKAGE static)
vcpkg_check_features(OUT_FEATURE_OPTIONS FEATURE_OPTIONS
    FEATURES
        json    BH_HTTP_ENABLE_JSON
        http2   BH_HTTP_ENABLE_H2
        http3   BH_HTTP_ENABLE_H3
        obs     BH_HTTP_ENABLE_OBS
        web-ext BH_HTTP_ENABLE_WEB_EXT
        cluster BH_NET_ENABLE_CLUSTER
        lto     BH_HTTP_ENABLE_LTO
)

vcpkg_cmake_configure(
    SOURCE_PATH "${SOURCE_PATH}"
    OPTIONS
        ${FEATURE_OPTIONS}
)

vcpkg_cmake_install()
vcpkg_cmake_config_fixup(PACKAGE_NAME bh-http CONFIG_PATH share/bh-http)

file(REMOVE_RECURSE "${CURRENT_PACKAGES_DIR}/debug/include")
file(REMOVE_RECURSE "${CURRENT_PACKAGES_DIR}/debug/share")

file(INSTALL "${CMAKE_CURRENT_LIST_DIR}/usage" DESTINATION "${CURRENT_PACKAGES_DIR}/share/${PORT}")
file(REMOVE "${CURRENT_PACKAGES_DIR}/share/${PORT}/LICENSE")
vcpkg_install_copyright(FILE_LIST "${SOURCE_PATH}/LICENSE" "${SOURCE_PATH}/third_party/trantor/License")
