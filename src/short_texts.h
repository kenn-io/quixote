// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <memory_resource>
#include <string_view>
#include <utility>
#include <vector>

namespace quixote::detail {
// A text of up to 16 bytes as two words, with zeros behind it. Together with the size, they are equal for equal texts only.
struct ShortText {
  static constexpr size_t kMost = 16;
  uint64_t low = 0, high = 0;
  static ShortText Read(std::string_view text) noexcept {
    ShortText words;
    if (!text.empty()) std::memcpy(&words, text.data(), text.size());
    return words;
  }
  // The same without a branch for the size, which is often hard to foresee. Reads 16 bytes, which the caller has to have.
  static ShortText ReadAll(const char* at, size_t size) noexcept {
    ShortText words;
    std::memcpy(&words, at, kMost);
    words.low &= kMasks[size].low;
    words.high &= kMasks[size].high;
    return words;
  }

 private:
  struct Mask { uint64_t low, high; };
  static constexpr std::array<Mask, kMost + 1> kMasks = [] {
    std::array<Mask, kMost + 1> masks{};
    for (size_t size = 0; size <= kMost; ++size)
      masks[size] = {size < 8 ? (uint64_t{1} << (8 * size)) - 1 : ~uint64_t{0},
                     size < 8 ? 0 : size < 16 ? (uint64_t{1} << (8 * (size - 8))) - 1 : ~uint64_t{0}};
    return masks;
  }();
};

// Remembers the IDs that a string pool has given to some short texts. A grouping by a few of them asks for the same ones again and
// again, and here it needs neither a hash of the text nor its entry in the pool for that.
class ShortTexts {
  struct Entry {
    ShortText text;
    uint32_t size = 0, id = 0;  // from one
  };

 public:
  // Of the small table and of the large one. The small one stays in the first cache of a core, and the large one in the second.
  static constexpr size_t kPlaces = 2048, kMostPlaces = 16384;
  static constexpr size_t Bytes(size_t places) { return places * sizeof(Entry); }
  explicit ShortTexts(std::pmr::memory_resource* resource) : entries_(resource) {}
  size_t places() const noexcept { return entries_.size(); }
  // An empty table. `places` is a power of two.
  void Make(size_t places) {
    std::pmr::vector<Entry>(places, entries_.get_allocator()).swap(entries_);
    shift_ = 64 - std::countr_zero(places);
  }
  // The ID from one, or zero if the text is not known here.
  uint32_t Find(const ShortText& text, size_t size) const noexcept {
    const auto place = Place(text, size);
    const auto* const entries = entries_.data();
    const auto at = [&](size_t i) { return ((entries[i].text.low ^ text.low) | (entries[i].text.high ^ text.high) | (entries[i].size ^ size)) == 0; };
    if (at(place)) return entries[place].id;
    return at(place ^ 1) ? entries[place ^ 1].id : 0;
  }
  void Add(const ShortText& text, size_t size, int64_t id) noexcept {
    if (id >= UINT32_MAX - 1) return;
    auto place = Place(text, size);
    if (entries_[place].id && !entries_[place ^ 1].id) place ^= 1;
    entries_[place] = {text, static_cast<uint32_t>(size), static_cast<uint32_t>(id + 1)};
  }
  // For a function that the caller cannot tell whether to look here. It holds for the next batch only.
  void Offer(bool offered) noexcept { offered_ = offered; }
  bool TakeOffer() noexcept { return std::exchange(offered_, false); }
  // A grouping by long or by many different texts finds few of its rows here. Then it tries only some batches.
  bool Rests() noexcept { return rest_ && rest_--; }
  // Whether the larger table would have room for all texts, where so few of these rows were found that the small one does not pay. If one
  // of twelve rows has a text that came before among the first 1,024 ones, there are about 5,000 different texts. Later, the small table
  // is full, and a third of the rows tells the same. With more texts the large table would still find some, but be slower than the pool.
  bool WantsMore(size_t rows, size_t found) const noexcept { return places() < kMostPlaces && (judged_ ? 3 : 12) * found >= rows; }
  void Judge(size_t rows, size_t found) noexcept {
    judged_ = true;
    if (2 * found >= rows) pause_ = 1;
    else rest_ = pause_ = std::min(2 * pause_, 64u);
  }

 private:
  size_t Place(const ShortText& text, size_t size) const noexcept {
    return (text.low * UINT64_C(0x9e3779b97f4a7c15) + (text.high ^ size) * UINT64_C(0xe7037ed1a0b428db)) >> shift_;
  }
  std::pmr::vector<Entry> entries_;
  int shift_ = 0;
  uint32_t rest_ = 0, pause_ = 1;
  bool offered_ = false, judged_ = false;
};
}  // namespace quixote::detail
