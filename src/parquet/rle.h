// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>

namespace quixote::detail::parquet_scan {
// Store a repeated value in whole blocks. GCC compiles std::fill to one store
// per value at -O2, which made long runs of a narrow column cost more than
// reading them.
template <class T>
void FillRun(T* out, size_t count, T value) noexcept {
  constexpr size_t lanes = 32 / sizeof(T);
  size_t i = 0;
  if (count >= lanes) {
    std::array<T, lanes> block;
    for (auto& lane : block) lane = value;
    for (; i + lanes <= count; i += lanes) std::memcpy(out + i, block.data(), sizeof(block));
  }
  for (; i < count; ++i) out[i] = value;
}
bool DictionaryIdsValid(std::span<const uint32_t> ids, uint32_t size) noexcept;

// Parquet hybrid RLE, with non-owning input retained by the column's page lease.
class RleDecoder {
 public:
  void Reset(std::span<const uint8_t> data, unsigned width);
  void Read(std::span<uint32_t> out);
  void Read(std::span<int16_t> out);
  void Skip(uint32_t count);
  // Only a final bit-packed group may pad the logical value count.
  bool finished() const { return input_.empty() && (!remaining_ || (packed_ && remaining_ < 8)); }
  // DuckDB pads the last packed run of levels to a 256-value block.
  // No encoded run may follow this padding.
  bool FinishedLevels() const { return finished() || (input_.empty() && packed_ && remaining_ < 256); }
  unsigned width() const { return width_; }
  // Consume a whole block only if one repeated value covers it.
  std::optional<uint32_t> ReadRepeated(uint32_t count);
  bool ConsumeRepeated(uint32_t value, uint32_t count);
 private:
  void NextRun();
  void LastOfShortRun();
  template<class T> void Decode(std::span<T> out);
  std::span<const uint8_t> input_;
  const uint8_t* packed_ = nullptr;
  std::array<uint32_t, 8> tail_{};
  uint32_t remaining_ = 0, repeated_ = 0;
  unsigned width_ = 0, tail_begin_ = 0, tail_end_ = 0;
  bool short_ = false;  // What is left of the input belongs to the packed run before it, and is less than a group.
};

// The definition levels of a page of a column with one value in each row. The value is there at the highest level. At a lower
// one it is NULL, or a struct around it is, which makes no difference to who reads the column alone.
class DefinitionLevels {
 public:
  // `highest` is not zero.
  void Reset(std::span<const uint8_t> data, int16_t highest);
  // The same for the levels of old writers, which have no runs. Each takes BitsOf(highest) bits, from the highest bit of a byte on.
  void ResetPacked(std::span<const uint8_t> data, int16_t highest);
  static unsigned BitsOf(int16_t highest);
  // Goes on by so many rows if one run says that all of them have a value.
  bool SkipValues(uint32_t rows) { return !packed_.data() && levels_.ConsumeRepeated(highest_, rows); }
  // The same if none of them has one.
  bool SkipNulls(uint32_t rows) { return !packed_.data() && levels_.ConsumeRepeated(0, rows); }
  // Writes 1 for a value and 0 for a NULL. Returns the number of values.
  uint32_t Read(std::span<int16_t> out);
 private:
  RleDecoder levels_;
  std::span<const uint8_t> packed_;
  uint64_t bit_ = 0;  // The next one of `packed_`.
  uint32_t highest_ = 1;
};
}  // namespace quixote::detail::parquet_scan
