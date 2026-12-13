vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO myinter/bh-http
    REF "v${VERSION}"
    SHA512 1667ccff11663b2889ec02b2c33b145fe1751f473adc9d9fafac1d98dc2aea57011e2f42215c02b28f5ac414091119248254f4d997be448580455ea5280cae1d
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
