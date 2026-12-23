// SPDX-License-Identifier: MIT
#include "check.h"
#include "parquet/split_streams.h"
#include <memory>

using quixote::detail::parquet_scan::JoinStreams;

int main() {
  // Three float32 values from the format's own example table.
  const uint8_t example[]{0xaa, 0x00, 0xa3, 0xbb, 0x11, 0xb4, 0xcc, 0x22, 0xc5, 0xdd, 0x33, 0xd6};
  const uint8_t joined[]{0xaa, 0xbb, 0xcc, 0xdd, 0x00, 0x11, 0x22, 0x33, 0xa3, 0xb4, 0xc5, 0xd6};
  std::byte out[12];
  JoinStreams(example, 3, 4, out);
  CHECK(std::memcmp(out, joined, sizeof(joined)) == 0);

  // Bytes differ between neighboring values and lanes. Decimals can have any
  // width to 16. Exact heap blocks expose reads and writes past either end to
  // AddressSanitizer.
  for (size_t width = 1; width <= 16; ++width) {
    for (size_t count : {0, 1, 15, 16, 17, 31, 32, 33, 100}) {
      auto split = std::make_unique<uint8_t[]>(count * width);
      auto values = std::make_unique<std::byte[]>(count * width);
      auto tag = [](size_t value, size_t lane) { return uint8_t(value * 7 + lane * 101); };
      for (size_t lane = 0; lane < width; ++lane)
        for (size_t i = 0; i < count; ++i) split[lane * count + i] = tag(i, lane);
      JoinStreams(split.get(), count, width, values.get());
      for (size_t i = 0; i < count; ++i)
        for (size_t lane = 0; lane < width; ++lane) CHECK(uint8_t(values[i * width + lane]) == tag(i, lane));
    }
  }
}
