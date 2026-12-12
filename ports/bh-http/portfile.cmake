vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO myinter/bh-http
    REF "v${VERSION}"
    SHA512 42693f734d3bac477038a0fdaa2bc1c46720cd202cfa59a0d67b73270780dbfde1f39d8eaba19c047d6d56f410d283701900037cea6586d455e6644826a315f6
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
