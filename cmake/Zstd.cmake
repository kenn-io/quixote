# Private, pinned codec. No package discovery or build-time downloads.
set(quixote_zstd_root "${CMAKE_CURRENT_SOURCE_DIR}/third_party/zstd/lib")
file(GLOB quixote_zstd_sources CONFIGURE_DEPENDS
  "${quixote_zstd_root}/common/*.c"
  "${quixote_zstd_root}/compress/*.c"
  "${quixote_zstd_root}/decompress/*.c")
# Our own file includes this one and says where its functions begin.
list(REMOVE_ITEM quixote_zstd_sources "${quixote_zstd_root}/decompress/zstd_decompress_block.c")
list(APPEND quixote_zstd_sources "${CMAKE_CURRENT_SOURCE_DIR}/src/parquet/zstd_decompress_block.c")
# zstd's x86-64 assembly is ELF/Mach-O only; zstd also disables it on Windows.
if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|amd64)$" AND
   CMAKE_C_COMPILER_ID MATCHES "GNU|Clang" AND NOT WIN32)
  # Use the selected C compiler driver for preprocessed assembly.
  set(CMAKE_ASM_COMPILER "${CMAKE_C_COMPILER}")
  enable_language(ASM)
  set(quixote_zstd_assembly "${quixote_zstd_root}/decompress/huf_decompress_amd64.S")
  list(APPEND quixote_zstd_sources "${quixote_zstd_assembly}")
endif()
add_library(quixote_zstd STATIC ${quixote_zstd_sources})
add_library(Quixote::zstd_private ALIAS quixote_zstd)
set_target_properties(quixote_zstd PROPERTIES
  EXPORT_NAME zstd_private C_VISIBILITY_PRESET hidden)
target_include_directories(quixote_zstd PUBLIC "$<BUILD_INTERFACE:${quixote_zstd_root}>")
target_compile_definitions(quixote_zstd PRIVATE
  ZSTD_TRACE=0 ZSTD_LEGACY_SUPPORT=0 XXH_NAMESPACE=ZSTD_
  "ZSTDLIB_VISIBLE=__attribute__((visibility(\"hidden\")))"
  "ZSTDERRORLIB_VISIBLE=__attribute__((visibility(\"hidden\")))"
  "ZSTDLIB_STATIC_API=__attribute__((visibility(\"hidden\")))")
if(NOT quixote_zstd_assembly)
  target_compile_definitions(quixote_zstd PRIVATE ZSTD_DISABLE_ASM)
endif()
