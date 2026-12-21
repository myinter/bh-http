find_package(ZLIB)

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

if(ZLIB_FOUND)
  target_compile_definitions(bh-http-web-ext PRIVATE BH_WEB_EXT_HAS_ZLIB=1)
  target_link_libraries(bh-http-web-ext PRIVATE ZLIB::ZLIB)
  set(BH_HTTP_WEB_EXT_HAS_ZLIB ON PARENT_SCOPE)
else()
  set(BH_HTTP_WEB_EXT_HAS_ZLIB OFF PARENT_SCOPE)
endif()

if(BH_HTTP_BUILD_TESTS OR (BH_HTTP_IN_TREE AND BUILD_TESTING))
  add_executable(web-ext-test tests/web_ext_test.cpp)
  target_link_libraries(web-ext-test PRIVATE bh-http-web-ext)
  if(ZLIB_FOUND)
    target_compile_definitions(web-ext-test PRIVATE BH_WEB_EXT_HAS_ZLIB=1)
    target_link_libraries(web-ext-test PRIVATE ZLIB::ZLIB)
  endif()
  add_test(NAME web-ext-test COMMAND web-ext-test)
  set_tests_properties(web-ext-test PROPERTIES TIMEOUT 20)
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
