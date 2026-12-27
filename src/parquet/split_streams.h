// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace quixote::detail::parquet_scan {
// BYTE_STREAM_SPLIT stores byte 0 of every value, then byte 1 of every value,
// and so on. Put the bytes of each value together again.
inline void JoinStreams(const uint8_t* split, size_t count, size_t width, std::byte* out) {
  size_t i = 0;
#if __has_builtin(__builtin_shufflevector) && !defined(QUIXOTE_MASKS_PORTABLE)  // not in GCC 11
  // Interleaving stream k with stream k + width / 2 log2(width) times yields
  // whole values in order. The compiler picks SSE2 or NEON instructions.
  auto join = [&]<size_t Width>() {
    using Bytes [[gnu::vector_size(16)]] = uint8_t;
    for (; i + 16 <= count; i += 16) {
      std::array<Bytes, Width> streams, next;
      for (size_t lane = 0; lane < Width; ++lane) std::memcpy(&streams[lane], split + lane * count + i, 16);
      for (size_t step = 1; step < Width; step *= 2) {
        for (size_t lane = 0; lane < Width / 2; ++lane) {
          const auto a = streams[lane], b = streams[lane + Width / 2];
          next[2 * lane] = __builtin_shufflevector(a, b, 0, 16, 1, 17, 2, 18, 3, 19, 4, 20, 5, 21, 6, 22, 7, 23);
          next[2 * lane + 1] = __builtin_shufflevector(a, b, 8, 24, 9, 25, 10, 26, 11, 27, 12, 28, 13, 29, 14, 30, 15, 31);
        }
        streams = next;
      }
      std::memcpy(out + i * Width, streams.data(), 16 * Width);
    }
  };
  if (width == 4) join.template operator()<4>();
  else if (width == 8) join.template operator()<8>();
  else if (width == 16) join.template operator()<16>();
#endif
  for (; i < count; ++i)
    for (size_t lane = 0; lane < width; ++lane) out[i * width + lane] = std::byte(split[lane * count + i]);
}
}  // namespace quixote::detail::parquet_scan
