// SPDX-License-Identifier: MIT
#include "string_ops.h"
#include "string_search_block.h"
#include <bit>
#include <immintrin.h>

namespace quixote::detail {
size_t CountUtf8StartsAvx2(std::string_view text) {
  if (text.size() < 32) return CountUtf8StartsScalar(text);
  // Continuation bytes are the signed bytes below -64. For the last
  // partial block, load up to the end and mask off bytes already counted.
  auto continuations = [](const char* data) {
    const auto bytes = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data));
    return static_cast<unsigned>(_mm256_movemask_epi8(_mm256_cmpgt_epi8(_mm256_set1_epi8(-64), bytes)));
  };
  size_t count = text.size();
  size_t i = 0;
  for (; text.size() - i >= 32; i += 32)
    count -= std::popcount(continuations(text.data() + i));
  if (i < text.size()) {
    const auto tail = continuations(text.data() + text.size() - 32);
    count -= std::popcount(tail >> (32 - (text.size() - i)));
  }
  return count;
}

size_t FindByteAvx2(std::string_view text, char byte) {
  const auto needle = _mm256_set1_epi8(byte);
  size_t i = 0;
  for (; text.size() - i >= 32; i += 32) {
    const auto block = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(text.data() + i));
    const auto mask = static_cast<unsigned>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(needle, block)));
    if (mask) return i + std::countr_zero(mask);
  }
  return i + FindByteScalar(text.substr(i), byte);
}

size_t FindLiteralAvx2(std::string_view text, std::string_view needle) {
  if (needle.empty()) return 0;
  if (text.size() < needle.size()) return text.npos;
  const auto starts = text.size() - needle.size() + 1;
  const auto first = _mm256_set1_epi8(needle.front());
  const auto last = _mm256_set1_epi8(needle.back());
  const auto mask = [&](const char* a, const char* b) {
    const auto x = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(a));
    const auto y = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(b));
    const auto hits = _mm256_and_si256(_mm256_cmpeq_epi8(x, first), _mm256_cmpeq_epi8(y, last));
    return static_cast<unsigned>(_mm256_movemask_epi8(hits));
  };
  if (starts < 64) return FindLiteralBlocks<32>(text, needle, mask);
  return FindLiteralBlocks<64>(text, needle, [&](const char* a, const char* b) {
    return mask(a, b) | (uint64_t{mask(a + 32, b + 32)} << 32);
  });
}

size_t FindLiteralIgnoreCaseAvx2(std::string_view text, std::string_view needle) {
  if (needle.empty()) return 0;
  if (text.size() < needle.size()) return text.npos;
  const auto starts = text.size() - needle.size() + 1;
  const auto first = _mm256_set1_epi8(needle.front()), first_case = _mm256_set1_epi8(CaseBit(needle.front()));
  const auto last = _mm256_set1_epi8(needle.back()), last_case = _mm256_set1_epi8(CaseBit(needle.back()));
  const auto mask = [&](const char* a, const char* b) {
    const auto x = _mm256_or_si256(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(a)), first_case);
    const auto y = _mm256_or_si256(_mm256_loadu_si256(reinterpret_cast<const __m256i*>(b)), last_case);
    const auto hits = _mm256_and_si256(_mm256_cmpeq_epi8(x, first), _mm256_cmpeq_epi8(y, last));
    return static_cast<unsigned>(_mm256_movemask_epi8(hits));
  };
  if (starts < 32) {
    return FindLiteralBlocks<16, true>(text, needle, [&](const char* a, const char* b) {
      const auto x = _mm_or_si128(_mm_loadu_si128(reinterpret_cast<const __m128i*>(a)),
                                  _mm256_castsi256_si128(first_case));
      const auto y = _mm_or_si128(_mm_loadu_si128(reinterpret_cast<const __m128i*>(b)),
                                  _mm256_castsi256_si128(last_case));
      const auto hits = _mm_and_si128(_mm_cmpeq_epi8(x, _mm256_castsi256_si128(first)),
                                      _mm_cmpeq_epi8(y, _mm256_castsi256_si128(last)));
      return static_cast<unsigned>(_mm_movemask_epi8(hits));
    });
  }
  if (starts < 64) return FindLiteralBlocks<32, true>(text, needle, mask);
  return FindLiteralBlocks<64, true>(text, needle, [&](const char* a, const char* b) {
    return mask(a, b) | (uint64_t{mask(a + 32, b + 32)} << 32);
  });
}
}
