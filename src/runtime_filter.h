// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <cstddef>
#include <cstring>
#include <memory_resource>
#include <optional>
#include <span>
#include <vector>

namespace quixote {
class Type;
}
namespace quixote::detail {
struct Column;
// How a column stores the keys that a filter tests or that the integer tables of a join look up. Only types whose values all fit into
// 64 bits have lanes: integers, dates, times and DECIMAL with up to 18 digits. So a small key never looks like a larger one of the
// other side. A UBIGINT from 2^63 on is a negative number there, on both sides, and so are the bounds of a file.
struct KeyLanes {
  uint8_t width;  // in bytes: 1, 2, 4 or 8
  bool has_sign;
  uint8_t gap = 0;  // Bytes between two keys. A DECIMAL has 16 bytes, and the first half is the key.
  static std::optional<KeyLanes> Of(const Type& type);
  // The same for one column of the type. A scan can hand over a DECIMAL with fewer bytes.
  KeyLanes In(const Column& column) const;
  size_t step() const { return width + gap; }
  int64_t Load(const std::byte* value) const;
};

// Immutable after publication through the join build gate. Exact signed bounds
// surround an exact bitmap, a folded bitmap or a two-bit blocked Bloom filter.
class RuntimeFilter {
 public:
  RuntimeFilter(int64_t low, int64_t high, size_t rows, size_t max_bytes,
                std::pmr::memory_resource*, bool prefer_exact = false, bool defer_zero = false);
  // Ordered probe samples size a streaming build's approximate map.
  // Keys outside the sample can still be inserted and found.
  RuntimeFilter(std::span<const int64_t> probe_sample, size_t rows, size_t max_bytes,
                std::pmr::memory_resource*);
  RuntimeFilter(const RuntimeFilter&) = delete;
  RuntimeFilter& operator=(const RuntimeFilter&) = delete;
  ~RuntimeFilter() { ReleaseWords(); }
  static uint64_t ExactWords(int64_t low, int64_t high) { return (uint64_t(high) - uint64_t(low)) / 64 + 1; }
  // Whether an exact map of `words` is worth its memory for `rows` keys. Small
  // maps fit in L1. Avoid a large sparse map for a few keys.
  static bool WorthExact(uint64_t words, size_t rows) { return words <= 4096 || words <= rows / 2 + 1; }
  // All scan filters of a join together stay within a share of the working
  // budget. An exact bitmap rejects every row without a match, so it may take
  // more than a filter that lets some of them through.
  static uint64_t ExactShare(uint64_t limit) { return limit / 32; }
  // The bytes for one of a join's `filters` scan filters. Let large builds use
  // an exact bitmap when its cost is proportional to the number of keys.
  static uint64_t Capacity(size_t rows, int64_t low, int64_t high, bool prefer_exact, size_t filters, uint64_t limit);
  void ClearRange(size_t begin, size_t end);
  void Insert(int64_t key);
  // Exact maps count newly inserted keys in [low, high]. A caller using
  // sampled bounds must check that count before publishing the map.
  uint64_t InsertRangeAtomic(std::span<const int64_t> keys);
  void AddDistinct(uint64_t count) { distinct_ += count; }
  static constexpr size_t kMaxPruningKeys = 64;
  void SetPruningKeys(std::span<const int64_t> complete_keys);
  bool MayMatchRange(int64_t first, int64_t last) const;
  bool Contains(int64_t key) const;
  // `width` is 4 or 8, and the values have a sign.
  uint64_t Mask(const std::byte* values, unsigned width, unsigned count) const;
  // For at most 64 values of any kind.
  uint64_t Mask(const std::byte* values, KeyLanes lanes, unsigned count) const;
  bool empty() const { return low > high; }
  bool sparse_exact() const { return dense_ && distinct_ <= (uint64_t(high) - uint64_t(low)) / 8; }
  void KeepBoundsIfNearlyFull() {
    if (!dense_) return;
    const auto span = uint64_t(high) - uint64_t(low) + 1;
    if (span - distinct_ > span / 8) return;
    ReleaseWords();
    dense_ = false;
  }
  bool same_members(const RuntimeFilter& other) const {
    return dense_ && other.dense_ && low == other.low && high == other.high &&
        word_count_ == other.word_count_ &&
        (!word_count_ || std::memcmp(words_, other.words_, word_count_ * sizeof(uint64_t)) == 0);
  }
  bool dense() const { return dense_; }
  uint64_t distinct_keys() const { return distinct_; }  // Exact bitmap builds only.
  bool bitmap() const { return dense_ || folded_; }
  unsigned fold_shift() const { return fold_shift_; }
  // Low six bits of the golden-ratio multiplier. Successive segments test
  // different bits in the same word when keys have a common alignment.
  static constexpr uint32_t kFoldStride = 21;
  bool covers(int64_t first, int64_t last) const;
  const int64_t low, high;
  std::span<const uint64_t> words() const { return {words_, word_count_}; }
  // Selects a word. An exact map has as many words as its key range needs, so
  // its lookups must first drop keys outside [low, high]. Other maps have a
  // power of two and take any key.
  uint64_t index_mask() const { return index_mask_; }
 private:
  RuntimeFilter(int64_t, int64_t, size_t rows, size_t max_bytes, std::pmr::memory_resource*,
                bool prefer_exact, bool defer_zero, std::span<const int64_t> probe_sample);
  void AllocateWords(size_t count, bool defer_zero);
  void ReleaseWords() noexcept {
    if (words_) resource_->deallocate(words_, word_count_ * sizeof(uint64_t), alignof(uint64_t));
    words_ = nullptr;
    word_count_ = 0;
  }
  std::pmr::memory_resource* resource_;
  uint64_t* words_ = nullptr;
  size_t word_count_ = 0;
  uint64_t index_mask_ = 0;
  std::pmr::vector<int64_t> pruning_keys_;
  uint64_t distinct_ = 0;
  uint8_t fold_shift_ = 0;
  bool dense_ = false, folded_ = false;
};

uint64_t RuntimeMaskAvx2(const RuntimeFilter&, const std::byte*, unsigned, unsigned);
uint64_t RuntimeMaskScalar(const RuntimeFilter&, const std::byte*, unsigned, unsigned);
}  // namespace quixote::detail
