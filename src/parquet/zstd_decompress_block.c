// Zstd's block decoder, with two changes for its speed that need no change of zstd's sources.
//
// Its BMI2 functions begin at the start of a page. Reading Parquet files spends most of
// its time in a loop of 1 KB there. AMD Zen 5 processors run it about 3% slower if the boundary between two
// pages of code falls inside, and any change to the code before it in the library can cause that.
#include "common/compiler.h"
#ifndef BMI2_TARGET_ATTRIBUTE
#error "zstd marks its BMI2 functions in another way now. Align ZSTD_decompressSequences_bmi2 to a page again."
#endif
#undef BMI2_TARGET_ATTRIBUTE
#define BMI2_TARGET_ATTRIBUTE TARGET_ATTRIBUTE("lzcnt,bmi,bmi2") __attribute__((aligned(4096)))

// On arm64, Clang computes the length of a match and of the literals both with and without additional bits, and then
// selects one. So each step waits for the one before. A jump does not wait, because the processor predicts it well. The
// empty statement keeps the jump.
#if defined(__clang__) && defined(__aarch64__)
#include "common/bitstream.h"
static inline BitContainerType ReadBitsAfterJump(BIT_DStream_t* stream, unsigned bits) {
  __asm__ volatile("");
  return BIT_readBitsFast(stream, bits);
}
#define BIT_readBitsFast ReadBitsAfterJump
#endif

#include "decompress/zstd_decompress_block.c"
