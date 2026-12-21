add_library(bh-net-cluster STATIC
  src/Cluster.cpp
)
add_library(bh::net-cluster ALIAS bh-net-cluster)
target_compile_features(bh-net-cluster PUBLIC cxx_std_20)
target_include_directories(bh-net-cluster PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(bh-net-cluster PUBLIC bh-http)

if(BH_HTTP_BUILD_TESTS OR (BH_HTTP_IN_TREE AND BUILD_TESTING))
  add_executable(cluster-test tests/cluster_test.cpp)
  target_link_libraries(cluster-test PRIVATE bh-net-cluster)
  add_test(NAME cluster-test COMMAND cluster-test)
  set_tests_properties(cluster-test PROPERTIES TIMEOUT 20)
endif()

if(NOT BH_HTTP_IN_TREE)
  set_target_properties(bh-net-cluster PROPERTIES EXPORT_NAME net-cluster)
  install(TARGETS bh-net-cluster
    EXPORT bh-http-targets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
  )
  install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
endif()
