# SPDX-License-Identifier: MIT
# Optional Lance component. quixote_lance is plain C++ and links nothing of Lance. It loads libquixote_lance when a
# program opens the first table. That library is Rust (rust/quixote_lance), and its Cargo.toml and Cargo.lock pin Lance.
# It is shared because a program can link the runtime of Rust only once, and Vortex has it too. See docs/development.md.

if(NOT ((CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64|aarch64|arm64)$")
        OR (APPLE AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(arm64|aarch64)$")))
  message(FATAL_ERROR "QUIXOTE_BUILD_LANCE supports Linux and macOS arm64 only")
endif()

set(QUIXOTE_LANCE_LIBRARY "" CACHE FILEPATH "A finished libquixote_lance of this source, instead of a build with cargo")
set(_quixote_lance_file "${CMAKE_SHARED_LIBRARY_PREFIX}quixote_lance${CMAKE_SHARED_LIBRARY_SUFFIX}")
if(QUIXOTE_LANCE_LIBRARY)
  if(NOT EXISTS "${QUIXOTE_LANCE_LIBRARY}")
    message(FATAL_ERROR "QUIXOTE_LANCE_LIBRARY does not exist: ${QUIXOTE_LANCE_LIBRARY}")
  endif()
  set(_quixote_lance_library "${QUIXOTE_LANCE_LIBRARY}")
  add_custom_target(quixote_lance_library)
else()
  find_program(QUIXOTE_LANCE_CARGO cargo DOC "cargo of the Rust version in rust/quixote_lance/rust-toolchain.toml")
  if(NOT QUIXOTE_LANCE_CARGO)
    message(FATAL_ERROR "QUIXOTE_BUILD_LANCE needs cargo. Set QUIXOTE_LANCE_CARGO, or QUIXOTE_LANCE_LIBRARY to a finished library")
  endif()
  set(_quixote_lance_target "${CMAKE_BINARY_DIR}/lance-target")
  set(_quixote_lance_library "${_quixote_lance_target}/release/${_quixote_lance_file}")
  # Cargo finds out itself what has changed. The rustc beside a given cargo belongs to it.
  get_filename_component(_quixote_lance_bin "${QUIXOTE_LANCE_CARGO}" DIRECTORY)
  add_custom_target(quixote_lance_library
    COMMAND ${CMAKE_COMMAND} -E env --modify "PATH=path_list_prepend:${_quixote_lance_bin}"
      "${QUIXOTE_LANCE_CARGO}" build --release --locked --lib --target-dir "${_quixote_lance_target}"
    WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/rust/quixote_lance"
    BYPRODUCTS "${_quixote_lance_library}"
    COMMENT "Building ${_quixote_lance_file} with cargo" USES_TERMINAL VERBATIM)
endif()

add_library(quixote_lance STATIC src/lance/library.cc src/lance/table.cc src/lance/scan_plan.cc)
add_library(Quixote::lance ALIAS quixote_lance)
set_target_properties(quixote_lance PROPERTIES EXPORT_NAME lance POSITION_INDEPENDENT_CODE ON)
target_include_directories(quixote_lance PRIVATE src third_party/nanoarrow/include)
target_compile_definitions(quixote_lance PRIVATE NANOARROW_DLL=)
target_link_libraries(quixote_lance PUBLIC Quixote::core PRIVATE Quixote::interchange ${CMAKE_DL_LIBS})
add_dependencies(quixote_lance quixote_lance_library)

if(BUILD_TESTING)
  add_executable(lance_scan_test tests/native/lance_scan_test.cc)
  target_include_directories(lance_scan_test PRIVATE src tests/support third_party/nanoarrow/include)
  target_compile_definitions(lance_scan_test PRIVATE NANOARROW_DLL=)
  target_link_libraries(lance_scan_test PRIVATE quixote_lance Quixote::interchange)
  add_test(NAME lance_scan COMMAND lance_scan_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/lance)
  set_tests_properties(lance_scan PROPERTIES LABELS lance TIMEOUT 120
    ENVIRONMENT "QUIXOTE_LANCE_LIBRARY=${_quixote_lance_library}")
endif()

install(TARGETS quixote_lance EXPORT QuixoteLanceTargets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR} COMPONENT Development)
install(PROGRAMS "${_quixote_lance_library}" DESTINATION ${CMAKE_INSTALL_LIBDIR} COMPONENT Development)
install(EXPORT QuixoteLanceTargets NAMESPACE Quixote::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/Quixote COMPONENT Development)
