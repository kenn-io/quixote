// SPDX-License-Identifier: MIT
#include "delta_unpack.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <immintrin.h>
#include <utility>

namespace quixote::detail::parquet_scan {
namespace {
__m256i Load(const void* p) { return _mm256_loadu_si256(static_cast<const __m256i*>(p)); }
void Store(void* p, __m256i v) { _mm256_storeu_si256(static_cast<__m256i*>(p), v); }

// Lane values starting at First, each spread over Lane bytes. The two halves of
// the vector load separate 16-byte windows that stay inside the group, except
// that a group shorter than 16 bytes has a single window at its start.
template<unsigned Width, unsigned Lane, unsigned First>
struct Spread {
  static constexpr unsigned lanes = 32 / Lane;
  static constexpr std::array<unsigned, 2> windows = [] {
    std::array<unsigned, 2> result{};
    for (unsigned half = 0; half < 2; ++half)
      result[half] = std::min((First + half * lanes / 2) * Width / 8, Width < 16 ? 0 : Width - 16);
    return result;
  }();
  static constexpr auto shuffle = [] {
    std::array<uint8_t, 32> result;
    result.fill(0xff);  // Selects zero.
    for (unsigned lane = 0; lane < lanes; ++lane) {
      const unsigned bit = (First + lane) * Width;
      for (unsigned i = 0; i < (bit % 8 + Width + 7) / 8; ++i)
        result[lane * Lane + i] = bit / 8 + i - windows[lane / (lanes / 2)];
    }
    return result;
  }();
  using Shift = std::conditional_t<Lane == 4, uint32_t, uint64_t>;
  static constexpr auto shifts = [] {
    std::array<Shift, lanes> result;
    for (unsigned lane = 0; lane < lanes; ++lane) result[lane] = (First + lane) * Width % 8;
    return result;
  }();

  template<class LoadWindow>
  static __m256i Unpack(const uint8_t* group, LoadWindow load) {
    const auto low = load(group + windows[0]);
    const auto high = windows[0] == windows[1] ? low : load(group + windows[1]);
    const auto bytes = _mm256_shuffle_epi8(_mm256_set_m128i(high, low), Load(shuffle.data()));
    if constexpr (Lane == 4)
      return _mm256_and_si256(_mm256_srlv_epi32(bytes, Load(shifts.data())), _mm256_set1_epi32((1 << Width) - 1));
    else
      return _mm256_and_si256(_mm256_srlv_epi64(bytes, Load(shifts.data())), _mm256_set1_epi64x((1LL << Width) - 1));
  }
};

template<unsigned Width, class Word, class LoadWindow>
void UnpackGroup(const uint8_t* group, Word* out, LoadWindow load) {
  if constexpr (sizeof(Word) == 4 && Width <= 25) {
    Store(out, Spread<Width, 4, 0>::Unpack(group, load));
  } else {
    const auto first = Spread<Width, 8, 0>::Unpack(group, load);
    const auto second = Spread<Width, 8, 4>::Unpack(group, load);
    if constexpr (sizeof(Word) == 8) {
      Store(out, first);
      Store(out + 4, second);
    } else {
      const auto words = _mm256_shuffle_ps(_mm256_castsi256_ps(first), _mm256_castsi256_ps(second), 0x88);
      Store(out, _mm256_permute4x64_epi64(_mm256_castps_si256(words), 0xd8));
    }
  }
}

template<unsigned Width, class Word>
void Unpack(const uint8_t* packed, size_t readable, Word* out, size_t groups) {
  size_t wide = groups;
  if constexpr (Width < 16) wide = readable < 16 ? 0 : std::min(groups, (readable - 16) / Width + 1);
  size_t i = 0;
  for (; i < wide; ++i)
    UnpackGroup<Width>(packed + i * Width, out + i * 8, [](const uint8_t* p) {
      return _mm_loadu_si128(reinterpret_cast<const __m128i*>(p));
    });
  // Fewer than 16 readable bytes remain, so copy exactly one group at a time.
  for (; i < groups; ++i)
    UnpackGroup<Width>(packed + i * Width, out + i * 8, [](const uint8_t* p) {
      __m128i window{};
      std::memcpy(&window, p, std::min(Width, 16u));
      return window;
    });
}

// Seven bit offsets plus the value must fit a 64-bit lane.
constexpr unsigned kMaxWidth = 57;
template<class Word, size_t... I>
constexpr auto Unpackers(std::index_sequence<I...>) {
  return std::array{&Unpack<I + 1, Word>...};
}
}

template<class Word>
void UnpackDeltasAvx2(const uint8_t* packed, size_t readable, Word* out, size_t groups, unsigned width) noexcept {
  static constexpr unsigned widths = sizeof(Word) == 4 ? 33 : kMaxWidth;
  static constexpr auto unpackers = Unpackers<Word>(std::make_index_sequence<widths>{});
  unpackers[width - 1](packed, readable, out, groups);
}

template<class Word>
Word AddDeltasAvx2(Word* values, size_t count, Word minimum, Word last) noexcept {
  size_t i = 0;
  if constexpr (sizeof(Word) == 4) {
    const auto base = _mm256_set1_epi32(minimum);
    auto carry = _mm256_set1_epi32(last);
    for (; i + 8 <= count; i += 8) {
      auto sums = _mm256_add_epi32(Load(values + i), base);
      sums = _mm256_add_epi32(sums, _mm256_slli_si256(sums, 4));
      sums = _mm256_add_epi32(sums, _mm256_slli_si256(sums, 8));
      // Add the low half's total to the high half.
      sums = _mm256_add_epi32(sums, _mm256_shuffle_epi32(_mm256_permute2x128_si256(sums, sums, 0x08), 0xff));
      Store(values + i, _mm256_add_epi32(sums, carry));
      carry = _mm256_add_epi32(carry, _mm256_permutevar8x32_epi32(sums, _mm256_set1_epi32(7)));
    }
  } else {
    const auto base = _mm256_set1_epi64x(minimum);
    auto carry = _mm256_set1_epi64x(last);
    for (; i + 4 <= count; i += 4) {
      auto sums = _mm256_add_epi64(Load(values + i), base);
      sums = _mm256_add_epi64(sums, _mm256_slli_si256(sums, 8));
      sums = _mm256_add_epi64(sums, _mm256_shuffle_epi32(_mm256_permute2x128_si256(sums, sums, 0x08), 0xee));
      Store(values + i, _mm256_add_epi64(sums, carry));
      carry = _mm256_add_epi64(carry, _mm256_permute4x64_epi64(sums, 0xff));
    }
  }
  if (i) last = values[i - 1];
  for (; i < count; ++i) values[i] = last += minimum + values[i];
  return last;
}

template void UnpackDeltasAvx2(const uint8_t*, size_t, uint32_t*, size_t, unsigned) noexcept;
template void UnpackDeltasAvx2(const uint8_t*, size_t, uint64_t*, size_t, unsigned) noexcept;
template uint32_t AddDeltasAvx2(uint32_t*, size_t, uint32_t, uint32_t) noexcept;
template uint64_t AddDeltasAvx2(uint64_t*, size_t, uint64_t, uint64_t) noexcept;
}  // namespace quixote::detail::parquet_scan
