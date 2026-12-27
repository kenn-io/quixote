find_package(ArrowAcero CONFIG REQUIRED)
find_package(ArrowCompute CONFIG REQUIRED)
find_package(Parquet CONFIG REQUIRED)
add_executable(query_probe query_probe.cc query_cancellation.cc)
if(APPLE)
  target_link_libraries(query_probe PRIVATE proc)
endif()
add_executable(group_probe group_probe.cc)
add_executable(write_probe write_probe.cc)
target_link_libraries(write_probe PRIVATE Quixote::parquet Quixote::arrow Quixote::tbb
  Parquet::parquet_shared ${CMAKE_DL_LIBS})
target_include_directories(group_probe PRIVATE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(group_probe PRIVATE Quixote::arrow Quixote::tbb
  ArrowAcero::arrow_acero_shared ArrowCompute::arrow_compute_shared ${CMAKE_DL_LIBS})
target_include_directories(query_probe PRIVATE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(query_probe PRIVATE Quixote::parquet Quixote::arrow Quixote::tbb
  ArrowAcero::arrow_acero_shared ArrowCompute::arrow_compute_shared
  Parquet::parquet_shared ${CMAKE_DL_LIBS})
if(BUILD_TESTING)
  find_package(Python REQUIRED COMPONENTS Interpreter)
  add_test(NAME query_probe COMMAND ${Python_EXECUTABLE}
    ${CMAKE_CURRENT_SOURCE_DIR}/test_query_probe.py $<TARGET_FILE:query_probe>
    ${PROJECT_SOURCE_DIR}/tests/consumer/numeric.parquet)
  set_tests_properties(query_probe PROPERTIES LABELS benchmark TIMEOUT 30)
  add_test(NAME query_trace_analysis COMMAND ${Python_EXECUTABLE}
    ${CMAKE_CURRENT_SOURCE_DIR}/test_analysis.py)
  set_tests_properties(query_trace_analysis PROPERTIES LABELS benchmark TIMEOUT 10)
  add_test(NAME group_probe COMMAND ${Python_EXECUTABLE}
    ${CMAKE_CURRENT_SOURCE_DIR}/test_group_probe.py $<TARGET_FILE:group_probe>)
  set_tests_properties(group_probe PROPERTIES LABELS benchmark TIMEOUT 30)
  add_test(NAME write_probe COMMAND ${Python_EXECUTABLE}
    ${CMAKE_CURRENT_SOURCE_DIR}/test_write_probe.py $<TARGET_FILE:write_probe>)
  set_tests_properties(write_probe PROPERTIES LABELS benchmark TIMEOUT 30)
endif()
