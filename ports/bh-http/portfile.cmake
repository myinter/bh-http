vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO myinter/bh-http
    REF "v${VERSION}"
    SHA512 0c372171f635c6f79f69e7ec3d2044fa6965533163ad85ec857f9d748e4562fe9fcd635758f23c724338230401b6fb741f23f56c0e3ea098a0172fab15da0ab7
    HEAD_REF main
)

set(VCPKG_LIBRARY_LINKAGE static)
vcpkg_check_features(OUT_FEATURE_OPTIONS FEATURE_OPTIONS
    FEATURES
        json  BH_HTTP_ENABLE_JSON
        http2 BH_HTTP_ENABLE_H2
        http3 BH_HTTP_ENABLE_H3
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
