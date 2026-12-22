// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>

namespace quixote::detail::parquet_scan {
// Kernels behind DeltaDecoder. Word is uint32_t or uint64_t and arithmetic wraps.

// Unpack groups of eight values, width bits each, from a byte-aligned start. A
// width may exceed the word by the bits that wrapping drops. The kernel may
// read up to readable bytes, which is at least groups * width.
template<class Word>
void UnpackDeltasAvx2(const uint8_t* packed, size_t readable, Word* out, size_t groups, unsigned width) noexcept;
// Replace packed deltas with the values they encode. Returns the last value.
template<class Word>
Word AddDeltasAvx2(Word* values, size_t count, Word minimum, Word last) noexcept;
}  // namespace quixote::detail::parquet_scan
