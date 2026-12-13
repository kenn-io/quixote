// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <cstdint>
#include <cstring>

namespace quixote::detail::parquet_scan {
// Shuffle the bytes of eight packed indices into eight little-endian words.
// 0xff selects zero in both AVX2 PSHUFB and ARM64 TBL.
template<unsigned Width, unsigned UpperOffset = 0>
struct PackedIndexLanes {
  static constexpr auto bytes = [] {
    std::array<uint8_t, 32> result;
    result.fill(0xff);
    for (unsigned lane = 0; lane < 8; ++lane) {
      const auto bit = lane * Width;
      for (unsigned j = 0; j < ((bit % 8 + Width + 7) / 8); ++j)
        result[4 * lane + j] = bit / 8 + j - (lane < 4 ? 0 : UpperOffset);
    }
    return result;
  }();
  static constexpr auto shifts = [] {
    std::array<int32_t, 8> result{};
    for (unsigned i = 0; i < 8; ++i) result[i] = (Width * i) % 8;
    return result;
  }();
  template<class Vector>
  static Vector Load(const uint8_t* input, std::size_t groups_remaining) {
    Vector data{};
    if (groups_remaining * Width >= sizeof(data)) std::memcpy(&data, input, sizeof(data));
    else std::memcpy(&data, input, Width);
    return data;
  }
};
}
