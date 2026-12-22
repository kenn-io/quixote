# Private, pinned decoder. No package discovery or build-time downloads.
set(quixote_brotli_root "${CMAKE_CURRENT_SOURCE_DIR}/third_party/brotli/c")
set(quixote_brotli_names "${CMAKE_CURRENT_SOURCE_DIR}/src/parquet/brotli_names.h")
file(GLOB quixote_brotli_sources CONFIGURE_DEPENDS
  "${quixote_brotli_root}/common/*.c"
  "${quixote_brotli_root}/dec/*.c")
add_library(quixote_brotli STATIC ${quixote_brotli_sources})
add_library(Quixote::brotli_private ALIAS quixote_brotli)
set_target_properties(quixote_brotli PROPERTIES
  EXPORT_NAME brotli_private C_VISIBILITY_PRESET hidden)
target_include_directories(quixote_brotli PUBLIC "$<BUILD_INTERFACE:${quixote_brotli_root}/include>")
# Hidden symbols still take part in a static link. Renaming them keeps this
# decoder apart from any Brotli library that the application links.
if(CMAKE_C_COMPILER_FRONTEND_VARIANT STREQUAL "MSVC")
  target_compile_options(quixote_brotli PRIVATE "/FI${quixote_brotli_names}")
else()
  target_compile_options(quixote_brotli PRIVATE -include "${quixote_brotli_names}")
endif()
