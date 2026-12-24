// Zstd's block decoder, with its BMI2 functions at the start of a page. Reading Parquet files spends most of
// its time in a loop of 1 KB there. AMD Zen 5 processors run it about 3% slower if the boundary between two
// pages of code falls inside, and any change to the code before it in the library can cause that.
#include "common/compiler.h"
#ifndef BMI2_TARGET_ATTRIBUTE
#error "zstd marks its BMI2 functions in another way now. Align ZSTD_decompressSequences_bmi2 to a page again."
#endif
#undef BMI2_TARGET_ATTRIBUTE
#define BMI2_TARGET_ATTRIBUTE TARGET_ATTRIBUTE("lzcnt,bmi,bmi2") __attribute__((aligned(4096)))
#include "decompress/zstd_decompress_block.c"
