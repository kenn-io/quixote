// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <span>

namespace quixote::detail::parquet_scan {
// DELTA_BINARY_PACKED for INT32/INT64. Input and miniblock widths are views into
// the column's retained page. No input-sized scratch or worker-owned state.
class DeltaDecoder {
 public:
  void Reset(std::span<const uint8_t> data, unsigned width, uint32_t maximum_values);
  void Read(std::span<int32_t> out);
  void Read(std::span<int64_t> out);
  void Skip(uint32_t count);
  std::span<const uint8_t> tail() const { return input_; }
  // The bytes after the last value. Walks and validates the miniblock headers.
  // Call it between Reset and the first Read or Skip.
  std::span<const uint8_t> End() const;
  uint32_t remaining() const { return remaining_; }
 private:
  uint64_t Varint(unsigned bits);
  void NextMiniBlock();
  template<class Word> void Unpack(Word* out, uint32_t count);
  template<class Word> void Read(Word* out, uint32_t count);
  template<class Word> void Skip(uint32_t count);
  std::span<const uint8_t> input_, widths_, packed_;
  uint64_t last_ = 0, minimum_ = 0;
  uint32_t remaining_ = 0, mini_count_ = 0, mini_values_ = 0;
  uint32_t mini_index_ = 0, mini_remaining_ = 0;
  unsigned width_ = 0, packed_width_ = 0;
  bool first_ = false;
};
}  // namespace quixote::detail::parquet_scan
