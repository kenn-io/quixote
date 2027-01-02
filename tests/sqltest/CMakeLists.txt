add_library(sqltest_parts STATIC "${PROJECT_SOURCE_DIR}/src/command/cells.cc" cells.cc core.cc format.cc program.cc run.cc running.cc show.cc)
target_include_directories(sqltest_parts PUBLIC . "${PROJECT_SOURCE_DIR}/src" "${PROJECT_SOURCE_DIR}/tests/support")
target_link_libraries(sqltest_parts PUBLIC Quixote::interchange ${CMAKE_DL_LIBS})
if(QUIXOTE_BUILD_PARQUET)
  target_link_libraries(sqltest_parts PRIVATE Quixote::parquet)
  target_compile_definitions(sqltest_parts PRIVATE QUIXOTE_SQLTEST_PARQUET=1)
endif()
add_executable(sqltest main.cc)
target_link_libraries(sqltest PRIVATE sqltest_parts)
set_target_properties(sqltest PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
# The same program under another name, for the tests with both modes, which take as long as all others together. So the time limit that
# tests/qualification/standalone.toml has for the tests of one program is enough with the address sanitizer too.
add_executable(sqltest_stress_memory main.cc)
target_link_libraries(sqltest_stress_memory PRIVATE sqltest_parts)
set_target_properties(sqltest_stress_memory PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
add_executable(sqltest_test sqltest_test.cc)
target_link_libraries(sqltest_test PRIVATE sqltest_parts)
target_compile_definitions(sqltest_test PRIVATE QUIXOTE_SQL_TESTS="${PROJECT_SOURCE_DIR}/tests/sql")
add_test(NAME sqltest COMMAND sqltest_test)
set_tests_properties(sqltest PROPERTIES LABELS core TIMEOUT 60 PROCESSORS 4)

# All of tests/sql once more, and each query begins with so little memory that many have to begin again. See src/small_start.h.
add_test(NAME sql_small_start COMMAND sqltest -j 4 --small-start 64 tests/sql WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}")
set_tests_properties(sql_small_start PROPERTIES LABELS sql TIMEOUT 60 PROCESSORS 4)

# Each file of tests/sql is four tests: sql/NAME, sql_stress/NAME, sql_memory/NAME, and sql_stress_memory/NAME for both. One of
# tests/sancho is sancho/NAME and so on. A new file needs nothing here.
file(GLOB_RECURSE test_files RELATIVE "${PROJECT_SOURCE_DIR}/tests" CONFIGURE_DEPENDS
  "${PROJECT_SOURCE_DIR}/tests/sql/*" "${PROJECT_SOURCE_DIR}/tests/sancho/*")
list(REMOVE_ITEM test_files sql/README.md)
foreach(file IN LISTS test_files)
  if(NOT file MATCHES "^([a-z]+)/(.*)\\.test$")
    message(FATAL_ERROR "tests/${file} would never run: the name of a test ends in .test")
  endif()
  set(language "${CMAKE_MATCH_1}")
  set(name "${CMAKE_MATCH_2}")
  add_test(NAME "${language}/${name}" COMMAND sqltest "tests/${file}" WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}")
  add_test(NAME "${language}_stress/${name}" COMMAND sqltest --stress "tests/${file}" WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}")
  add_test(NAME "${language}_memory/${name}" COMMAND sqltest --little-memory "tests/${file}" WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}")
  add_test(NAME "${language}_stress_memory/${name}" COMMAND sqltest_stress_memory --stress --little-memory "tests/${file}" WORKING_DIRECTORY "${PROJECT_SOURCE_DIR}")
  set(tests "${language}/${name}" "${language}_stress/${name}" "${language}_memory/${name}" "${language}_stress_memory/${name}")
  set_tests_properties(${tests} PROPERTIES LABELS sql TIMEOUT 60 PROCESSORS 2)
  if(NOT WIN32)
    # Then the program still says which test hangs.
    set_tests_properties(${tests} PROPERTIES
      TIMEOUT_SIGNAL_NAME SIGTERM TIMEOUT_SIGNAL_GRACE_PERIOD 5)
  endif()
endforeach()
