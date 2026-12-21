add_library(bh-http-obs STATIC
  src/Observability.cpp
)
add_library(bh::http-obs ALIAS bh-http-obs)
target_compile_features(bh-http-obs PUBLIC cxx_std_20)
target_include_directories(bh-http-obs PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(bh-http-obs PUBLIC bh-http)

if(BH_HTTP_BUILD_TESTS OR (BH_HTTP_IN_TREE AND BUILD_TESTING))
  add_executable(obs-test tests/obs_test.cpp)
  target_link_libraries(obs-test PRIVATE bh-http-obs)
  add_test(NAME obs-test COMMAND obs-test)
  set_tests_properties(obs-test PROPERTIES TIMEOUT 20)
endif()

if(NOT BH_HTTP_IN_TREE)
  set_target_properties(bh-http-obs PROPERTIES EXPORT_NAME http-obs)
  install(TARGETS bh-http-obs
    EXPORT bh-http-targets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
  )
  install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
endif()
