vcpkg_from_github(
    OUT_SOURCE_PATH SOURCE_PATH
    REPO myinter/BHCppHPToolKit
    REF "v${VERSION}"
    SHA512 b6c5f0a94501f3692b6cdb54e74c2b12fd275a60d6225cafbefe40e91bf1b5dc23adb5d5f2ff31fbdfda8431ce78d0da8841abaa9ff4af7833b9c0dd88f3c3a5
    HEAD_REF main
)

vcpkg_cmake_configure(SOURCE_PATH "${SOURCE_PATH}")
vcpkg_cmake_install()
vcpkg_cmake_config_fixup(CONFIG_PATH lib/cmake/BHCppHPToolKit)
file(REMOVE_RECURSE "${CURRENT_PACKAGES_DIR}/debug" "${CURRENT_PACKAGES_DIR}/lib")
vcpkg_install_copyright(FILE_LIST "${SOURCE_PATH}/LICENSE")
file(INSTALL "${CMAKE_CURRENT_LIST_DIR}/usage" DESTINATION "${CURRENT_PACKAGES_DIR}/share/${PORT}")
