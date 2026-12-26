// SPDX-License-Identifier: MIT
#include "write_dictionary.h"
#include "text_hash.h"
#include <array>

namespace quixote::detail::parquet_write {
namespace {
constexpr auto kPresent = [] {
  std::array<uint8_t, WriteDictionary::kBatch> present{};
  present.fill(1);
  return present;
}();

// The table of so many values is in the cache.
constexpr size_t kCached = 1 << 15;

// The table takes the block from the highest bits and seven more after them.
uint32_t HashWord(int64_t word) {
  const auto bits = static_cast<uint64_t>(word);
  return static_cast<uint32_t>(((bits ^ bits >> 32) * UINT64_C(0x9e3779b97f4a7c15)) >> 32);
}

// The values of a batch and those that the dictionary has already. The table calls back with both.
template <class Key>
struct Input {
  std::span<const Key> keys;
  std::pmr::vector<Key>& known;

  static void Compare(int count, const uint16_t* selection, const uint32_t* numbers, uint32_t* mismatches,
                      uint16_t* mismatch, void* context) {
    const auto& input = *static_cast<const Input*>(context);
    uint32_t different = 0;
    for (int i = 0; i < count; ++i) {
      const uint16_t row = selection ? selection[i] : i;
      if (input.known[numbers[row]] != input.keys[row]) mismatch[different++] = row;
    }
    *mismatches = different;
  }
  static void Append(int count, const uint16_t* selection, void* context) {
    auto& input = *static_cast<Input*>(context);
    for (int i = 0; i < count; ++i) input.known.push_back(input.keys[selection[i]]);
  }
};
template <class Key> const SwissTable::EqualImpl kCompare = Input<Key>::Compare;
template <class Key> const SwissTable::AppendImpl kAppend = Input<Key>::Append;
}  // namespace

void WriteDictionary::Expect(Int128 low, Int128 high, size_t lane) {
  constexpr size_t kMost = 1 << 15;
  if (high - low >= Int128{kMost}) return;
  near_.resize(static_cast<size_t>(high - low) + 1);
  low_ = static_cast<uint64_t>(low);
  bits_ = lane == 4 ? UINT32_MAX : UINT64_MAX;
}

bool WriteDictionary::Number(std::span<const int64_t> words, bool add, uint32_t* numbers) {
  if (near_.empty()) return Look(words, add, numbers);
  std::array<uint16_t, kBatch> rows;
  std::array<int64_t, kBatch> others;
  std::array<uint32_t, kBatch> found;
  size_t count = 0;
  for (size_t i = 0; i < words.size(); ++i) {
    const auto place = Place(words[i]);
    numbers[i] = place < near_.size() ? near_[place] - 1 : UINT32_MAX;
    rows[count] = i;
    count += numbers[i] == UINT32_MAX;
  }
  if (!count) return true;
  for (size_t i = 0; i < count; ++i) others[i] = words[rows[i]];
  if (!Look(std::span(others).first(count), add, found.data())) return false;
  for (size_t i = 0; i < count; ++i) {
    numbers[rows[i]] = found[i];
    const auto place = Place(others[i]);
    if (place < near_.size()) near_[place] = found[i] + 1;
  }
  return true;
}

bool WriteDictionary::Look(std::span<const int64_t> words, bool add, uint32_t* numbers) {
  std::array<uint32_t, kBatch> hashes;
  std::array<uint16_t, kBatch> missing;
  std::array<uint8_t, kBatch> slots;
  for (size_t i = 0; i < words.size(); ++i) hashes[i] = HashWord(words[i]);
  const int count = static_cast<int>(words.size());
  if (size() > kCached) table_.prefetch_blocks(count, hashes.data());
  const auto unknown = table_.find_one_batch(count, hashes.data(), words.data(), kPresent.data(), words_.data(),
                                             present_.data(), slots.data(), numbers, missing.data());
  if (!unknown) return true;
  if (!add) return false;
  Input<int64_t> input{words, words_};
  table_.map_new_keys(unknown, missing.data(), hashes.data(), slots.data(), numbers, &temporary_, kCompare<int64_t>,
                      kAppend<int64_t>, &input);
  present_.resize(words_.size(), 1);
  return true;
}

bool WriteDictionary::Number(std::span<const std::string_view> texts, bool add, uint32_t* numbers) {
  std::array<uint32_t, kBatch> hashes;
  std::array<uint16_t, kBatch> missing;
  std::array<uint8_t, kBatch / 8> matches;
  std::array<uint8_t, kBatch> slots;
  for (size_t i = 0; i < texts.size(); ++i) hashes[i] = static_cast<uint32_t>(HashText64(texts[i]));
  const int count = static_cast<int>(texts.size());
  if (size() > kCached) table_.prefetch_blocks(count, hashes.data());
  Input<std::string_view> input{texts, texts_};
  table_.early_filter(count, hashes.data(), matches.data(), slots.data());
  table_.find(count, hashes.data(), matches.data(), slots.data(), numbers, &temporary_, kCompare<std::string_view>, &input);
  int unknown = 0;
  swiss_util::bit_util::bits_to_indexes(0, count, matches.data(), &unknown, missing.data());
  if (!unknown) return true;
  if (!add) return false;
  const auto known = texts_.size();
  table_.map_new_keys(unknown, missing.data(), hashes.data(), slots.data(), numbers, &temporary_,
                      kCompare<std::string_view>, kAppend<std::string_view>, &input);
  for (size_t i = known; i < texts_.size(); ++i) text_bytes_ += texts_[i].size();
  return true;
}
}  // namespace quixote::detail::parquet_write
