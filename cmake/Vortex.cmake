# SPDX-License-Identifier: MIT
# Optional Vortex component. Builds Vortex's C FFI from a local checkout of one
# pinned release with a workspace-owned Rust toolchain; see docs/development.md.

set(QUIXOTE_VORTEX_VERSION 0.93.0)
set(QUIXOTE_VORTEX_COMMIT c1439e69bf833fc702a60335ed674a1674ca358d)
set(QUIXOTE_VORTEX_HEADER_SHA256 5fd19522da501bcfb0050670ad22eaa8a839f1c0a2c81806f8b44f4812687f93)
set(QUIXOTE_VORTEX_RUST 1.99.1)

if(NOT ((CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$")
        OR (APPLE AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(arm64|aarch64)$")))
  message(FATAL_ERROR "QUIXOTE_BUILD_VORTEX supports Linux x86-64 and macOS arm64 only")
endif()

set(QUIXOTE_VORTEX_SOURCE "" CACHE PATH "Checkout of Vortex ${QUIXOTE_VORTEX_VERSION}")
if(NOT EXISTS "${QUIXOTE_VORTEX_SOURCE}/vortex-ffi/CMakeLists.txt")
  message(FATAL_ERROR "QUIXOTE_VORTEX_SOURCE must name a Vortex ${QUIXOTE_VORTEX_VERSION} checkout "
    "(see docs/development.md); got '${QUIXOTE_VORTEX_SOURCE}'")
endif()
find_package(Git REQUIRED)
execute_process(COMMAND "${GIT_EXECUTABLE}" -C "${QUIXOTE_VORTEX_SOURCE}" rev-parse HEAD
  OUTPUT_VARIABLE _quixote_vortex_head OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
if(NOT _quixote_vortex_head STREQUAL QUIXOTE_VORTEX_COMMIT)
  message(FATAL_ERROR "Vortex checkout ${QUIXOTE_VORTEX_SOURCE} is at ${_quixote_vortex_head}; "
    "Quixote requires ${QUIXOTE_VORTEX_VERSION} (${QUIXOTE_VORTEX_COMMIT})")
endif()
file(SHA256 "${QUIXOTE_VORTEX_SOURCE}/vortex-ffi/cinclude/vortex.h" _quixote_vortex_header)
if(NOT _quixote_vortex_header STREQUAL QUIXOTE_VORTEX_HEADER_SHA256)
  message(FATAL_ERROR "vortex.h in ${QUIXOTE_VORTEX_SOURCE} does not match Vortex ${QUIXOTE_VORTEX_VERSION}")
endif()

# Call the pinned toolchain's binaries directly: the rustup proxy would install
# toolchains into the user's home directory. Cargo's registry cache stays local too.
get_filename_component(_quixote_vortex_deps "${QUIXOTE_VORTEX_SOURCE}" DIRECTORY)
set(QUIXOTE_VORTEX_RUSTUP_HOME "${_quixote_vortex_deps}/rustup" CACHE PATH "RUSTUP_HOME holding Rust ${QUIXOTE_VORTEX_RUST}")
set(QUIXOTE_VORTEX_CARGO_HOME "${_quixote_vortex_deps}/cargo" CACHE PATH "CARGO_HOME for Vortex's dependency downloads")
if(APPLE)
  set(_quixote_rust_host aarch64-apple-darwin)
else()
  set(_quixote_rust_host x86_64-unknown-linux-gnu)
endif()
set(_quixote_rust_bin "${QUIXOTE_VORTEX_RUSTUP_HOME}/toolchains/${QUIXOTE_VORTEX_RUST}-${_quixote_rust_host}/bin")
if(NOT EXISTS "${_quixote_rust_bin}/cargo" OR NOT EXISTS "${_quixote_rust_bin}/rustc")
  message(FATAL_ERROR "Rust ${QUIXOTE_VORTEX_RUST} is not installed under ${QUIXOTE_VORTEX_RUSTUP_HOME} "
    "(see docs/development.md)")
endif()
set(_quixote_cargo_wrapper "${CMAKE_BINARY_DIR}/vortex-tools/cargo")
file(CONFIGURE OUTPUT "${_quixote_cargo_wrapper}" CONTENT
"#!/bin/sh
export CARGO_HOME='${QUIXOTE_VORTEX_CARGO_HOME}'
exec '${_quixote_rust_bin}/cargo' \"$@\"
" @ONLY)
file(CHMOD "${_quixote_cargo_wrapper}" PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE GROUP_READ GROUP_EXECUTE)
set(VORTEX_CARGO_EXECUTABLE "${_quixote_cargo_wrapper}" CACHE FILEPATH "Cargo for the Vortex FFI build" FORCE)
set(VORTEX_RUSTC_EXECUTABLE "${_quixote_rust_bin}/rustc" CACHE FILEPATH "rustc for the Vortex FFI build" FORCE)
set(VORTEX_CARGO_PROFILE release CACHE STRING "" FORCE)
set(VORTEX_WARNINGS_AS_ERRORS OFF CACHE BOOL "" FORCE)
set(VORTEX_BUILD_TESTS OFF CACHE BOOL "" FORCE)
# Full Rust debug information made each linked test about 700 MB. Profiling
# configurations can raise this cache value explicitly.
set(VORTEX_DEBUG_INFO 0 CACHE STRING "Debug information for Vortex: 0, 1 or 2")
set(VORTEX_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(_quixote_saved_shared ${BUILD_SHARED_LIBS})
set(BUILD_SHARED_LIBS OFF)
add_subdirectory("${QUIXOTE_VORTEX_SOURCE}/vortex-ffi" "${CMAKE_BINARY_DIR}/vortex-ffi" EXCLUDE_FROM_ALL SYSTEM)
set(BUILD_SHARED_LIBS ${_quixote_saved_shared})

add_library(quixote_vortex STATIC src/vortex/ffi.cc src/vortex/arrow_filter.cc src/vortex/source.cc src/vortex/file_sink.cc
  src/vortex/scan_plan.cc src/vortex/deferred_payload.cc src/vortex/pushdown.cc src/vortex/publish.cc src/vortex/write.cc)
add_library(Quixote::vortex ALIAS quixote_vortex)
set_target_properties(quixote_vortex PROPERTIES EXPORT_NAME vortex POSITION_INDEPENDENT_CODE ON)
target_include_directories(quixote_vortex PRIVATE src third_party/nanoarrow/include)
target_link_libraries(quixote_vortex PUBLIC Quixote::core PRIVATE Quixote::interchange Vortex::ffi_static)

if(BUILD_TESTING)
  add_executable(vortex_ffi_test tests/native/vortex_ffi_test.cc)
  target_include_directories(vortex_ffi_test PRIVATE src tests/support)
  target_link_libraries(vortex_ffi_test PRIVATE quixote_vortex Vortex::ffi_static)
  add_test(NAME vortex_ffi COMMAND vortex_ffi_test)
  set_tests_properties(vortex_ffi PROPERTIES LABELS vortex TIMEOUT 30)
  add_executable(vortex_wrapper_test tests/native/vortex_wrapper_test.cc)
  target_include_directories(vortex_wrapper_test PRIVATE src tests/support third_party/nanoarrow/include)
  target_link_libraries(vortex_wrapper_test PRIVATE quixote_vortex Quixote::interchange Vortex::ffi_static)
  add_test(NAME vortex_wrapper COMMAND vortex_wrapper_test ${CMAKE_CURRENT_SOURCE_DIR}/tests/fixtures/vortex)
  set_tests_properties(vortex_wrapper PROPERTIES LABELS vortex TIMEOUT 60)
  add_executable(vortex_scan_test tests/native/vortex_scan_test.cc)
  target_include_directories(vortex_scan_test PRIVATE src tests/support third_party/nanoarrow/include)
  target_link_libraries(vortex_scan_test PRIVATE quixote_vortex Quixote::interchange Vortex::ffi_static)
  add_test(NAME vortex_scan COMMAND vortex_scan_test)
  set_tests_properties(vortex_scan PROPERTIES LABELS vortex TIMEOUT 120)
  add_executable(vortex_write_test tests/native/vortex_write_test.cc)
  target_include_directories(vortex_write_test PRIVATE src tests/support third_party/nanoarrow/include)
  target_link_libraries(vortex_write_test PRIVATE quixote_vortex Quixote::interchange Vortex::ffi_static)
  if(TARGET quixote_parquet)
    target_link_libraries(vortex_write_test PRIVATE Quixote::parquet)
    target_compile_definitions(vortex_write_test PRIVATE QUIXOTE_TEST_PARQUET=1)
  endif()
  add_test(NAME vortex_write COMMAND vortex_write_test)
  set_tests_properties(vortex_write PROPERTIES LABELS vortex TIMEOUT 120)
  add_executable(vortex_sql_test tests/native/vortex_sql_test.cc)
  target_include_directories(vortex_sql_test PRIVATE src tests/support third_party/nanoarrow/include)
  target_link_libraries(vortex_sql_test PRIVATE quixote_vortex Quixote::interchange Vortex::ffi_static)
  add_test(NAME vortex_sql COMMAND vortex_sql_test)
  set_tests_properties(vortex_sql PROPERTIES LABELS vortex TIMEOUT 60)
endif()

# Installed SDK: the component archive, the Rust FFI archive under a Quixote name,
# and a small file that recreates the FFI's imported target for consumers.
get_target_property(_quixote_vortex_ffi vortex_ffi_static IMPORTED_LOCATION)
get_target_property(_quixote_vortex_ffi_links_raw vortex_ffi_static INTERFACE_LINK_LIBRARIES)
# Frameworks resolve on the consumer's SDK, not at this build's absolute paths.
set(_quixote_vortex_ffi_links)
foreach(_link IN LISTS _quixote_vortex_ffi_links_raw)
  if(_link MATCHES "/([^/]+)\\.framework$")
    list(APPEND _quixote_vortex_ffi_links "$<LINK_LIBRARY:FRAMEWORK,${CMAKE_MATCH_1}>")
  else()
    list(APPEND _quixote_vortex_ffi_links "${_link}")
  endif()
endforeach()
# The package directory sits CMAKE_INSTALL_LIBDIR/cmake/Quixote below the prefix.
file(RELATIVE_PATH _quixote_vortex_up "/prefix/${CMAKE_INSTALL_LIBDIR}/cmake/Quixote" "/prefix")
set(_quixote_vortex_deps "${CMAKE_CURRENT_BINARY_DIR}/QuixoteVortexDependencies.cmake")
file(CONFIGURE OUTPUT "${_quixote_vortex_deps}" CONTENT [=[
# Generated: the Vortex FFI archive that Quixote::vortex links (Vortex @QUIXOTE_VORTEX_VERSION@).
if(NOT TARGET vortex_ffi_static)
  include(CMakeFindDependencyMacro)
  find_dependency(Threads)
  get_filename_component(_quixote_vortex_prefix "${CMAKE_CURRENT_LIST_DIR}/@_quixote_vortex_up@" ABSOLUTE)
  add_library(vortex_ffi_static STATIC IMPORTED)
  set_target_properties(vortex_ffi_static PROPERTIES
    IMPORTED_LOCATION "${_quixote_vortex_prefix}/@CMAKE_INSTALL_LIBDIR@/libquixote_vortex_ffi.a"
    INTERFACE_LINK_LIBRARIES "@_quixote_vortex_ffi_links@")
endif()
]=] @ONLY)
install(TARGETS quixote_vortex EXPORT QuixoteVortexTargets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR} COMPONENT Development)
install(FILES "${_quixote_vortex_ffi}" DESTINATION ${CMAKE_INSTALL_LIBDIR}
  RENAME libquixote_vortex_ffi.a COMPONENT Development)
install(FILES "${_quixote_vortex_deps}" DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/Quixote COMPONENT Development)
install(EXPORT QuixoteVortexTargets NAMESPACE Quixote::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/Quixote COMPONENT Development)
install(FILES "${QUIXOTE_VORTEX_SOURCE}/LICENSE" DESTINATION ${CMAKE_INSTALL_DATADIR}/quixote/licenses
  RENAME vortex-LICENSE.txt COMPONENT Development)
