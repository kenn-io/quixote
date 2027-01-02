# The project has no C++ modules; GCC's scan flags bypass ccache.
if(NOT DEFINED CMAKE_CXX_SCAN_FOR_MODULES)
  set(CMAKE_CXX_SCAN_FOR_MODULES OFF)
endif()

option(QUIXOTE_DEVELOPER_MODE "Check local build storage before development builds" OFF)

# Cache compilation without changing optimization flags or debug paths.
find_program(QUIXOTE_CCACHE NAMES ccache)
if(QUIXOTE_CCACHE)
  set(quixote_ccache_max_size 8GiB)
  if(NOT "$ENV{CCACHE_MAXSIZE}" STREQUAL "")  # What the launcher says below counts more than the environment.
    set(quixote_ccache_max_size "$ENV{CCACHE_MAXSIZE}")
  elseif("$ENV{GITHUB_ACTIONS}" STREQUAL "true")
    set(quixote_ccache_max_size 2GiB)
  endif()
  set(quixote_ccache_launcher
    "${QUIXOTE_CCACHE}"
    "max_size=${quixote_ccache_max_size}"
    "compiler_check=content")
  if(QUIXOTE_DEVELOPER_MODE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang" AND
     NOT CMAKE_CXX_COMPILER_FRONTEND_VARIANT STREQUAL "MSVC")
    add_compile_options("-fdebug-prefix-map=${CMAKE_CURRENT_SOURCE_DIR}=.")
    list(APPEND quixote_ccache_launcher
      "hash_dir=false"
      "base_dir=${CMAKE_CURRENT_SOURCE_DIR}")
  endif()
  foreach(language C CXX)
    if(NOT DEFINED CMAKE_${language}_COMPILER_LAUNCHER)
      set(CMAKE_${language}_COMPILER_LAUNCHER "${quixote_ccache_launcher}")
    endif()
  endforeach()
endif()
if(QUIXOTE_DEVELOPER_MODE)
  if(NOT QUIXOTE_CCACHE)
    message(FATAL_ERROR "Development builds require ccache; see docs/development.md")
  endif()
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND
     CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang" AND
     NOT DEFINED CMAKE_LINKER_TYPE)
    find_program(QUIXOTE_MOLD NAMES ld.mold REQUIRED)
    cmake_path(GET QUIXOTE_MOLD PARENT_PATH quixote_mold_directory)
    add_link_options("-B${quixote_mold_directory}" "-fuse-ld=mold")
  endif()
  # Every test program would hold a copy of the debug sections of all libraries, 130 to 200 MB each. The object files
  # keep them. The sanitizer preset is a Debug build and needs line numbers in its reports.
  option(QUIXOTE_LINK_DEBUG_INFO "Keep debug sections in the programs of development builds on Linux" OFF)
  if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang" AND NOT QUIXOTE_LINK_DEBUG_INFO)
    set(quixote_is_program "$<STREQUAL:$<TARGET_PROPERTY:TYPE>,EXECUTABLE>")
    add_link_options("$<$<AND:$<CONFIG:RelWithDebInfo>,${quixote_is_program}>:-Wl,--strip-debug>")
  endif()
  find_program(QUIXOTE_UV NAMES uv REQUIRED)
  set(QUIXOTE_WORKSPACE_ROOT "${CMAKE_CURRENT_SOURCE_DIR}" CACHE PATH
    "Checkout containing the shared build directory")
  set(QUIXOTE_WORKSPACE_BUILD_DIRECTORY "${QUIXOTE_WORKSPACE_ROOT}/build" CACHE PATH
    "Shared directory covered by the build budget")
  set(workspace_check "${QUIXOTE_UV}" run --directory "${QUIXOTE_WORKSPACE_ROOT}"
    --no-sync python "${CMAKE_CURRENT_SOURCE_DIR}/scripts/workspace.py"
    check --root "${QUIXOTE_WORKSPACE_ROOT}"
    --build-directory "${QUIXOTE_WORKSPACE_BUILD_DIRECTORY}")
  execute_process(COMMAND ${workspace_check}
    COMMAND_ERROR_IS_FATAL ANY)
  add_custom_target(quixote_workspace_check
    COMMAND ${workspace_check} VERBATIM)

  function(quixote_guard_build_targets directory)
    get_property(targets DIRECTORY "${directory}" PROPERTY BUILDSYSTEM_TARGETS)
    foreach(target IN LISTS targets)
      if(NOT target STREQUAL "quixote_workspace_check")
        add_dependencies(${target} quixote_workspace_check)
      endif()
    endforeach()
    get_property(subdirectories DIRECTORY "${directory}" PROPERTY SUBDIRECTORIES)
    foreach(subdirectory IN LISTS subdirectories)
      quixote_guard_build_targets("${subdirectory}")
    endforeach()
  endfunction()
endif()
