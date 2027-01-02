// SPDX-License-Identifier: MIT
#include "grouping.h"
#include "collected.h"
#include "distinct_group.h"
#include "group_keys.h"
#include "made_once.h"
#include "text_hash.h"
#include "group_probe.h"
#include "simd_filter.h"
#include "string_ops_view.h"
#include "kernels_visit.h"
#include "simd_filter.h"
#include "vendor/arrow/bit_util.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <numeric>
#include <ranges>
#include <utility>

namespace quixote::detail {
GroupState::GroupState(std::pmr::memory_resource* resource, const BoundPlan& plan,
                       std::pmr::memory_resource* key_storage)
    : scratch(resource),
      strings(key_storage, resource),
      aggregate_storage(key_storage),
      kept_strings(key_storage),
      plan(plan),
      resource_(resource),
      key_count_(plan.keys.size()),
      aggregate_count_(plan.values.size()),
      keys_(resource),
      valid_(resource),
      accumulators_(resource),
      hashes_(resource),
      slots_(resource), distinct_bits_(resource), dense_counts_(resource), count_carries_(resource), packed_rows_(resource), ranges_(resource), intern_cache_(resource), sampled_(resource), append_text_(resource), text_added_(resource),
      decimal_indices_(resource),
      decimal_sums_(resource) {
  const auto& aggregates = plan.values;
  for (const auto& expr : aggregates) decimal_count_ += WideAggregate(*expr);
  if (decimal_count_) {
    decimal_indices_.assign(aggregates.size(), SIZE_MAX);
    std::size_t index = 0;
    for (std::size_t c = 0; c < aggregates.size(); ++c)
      if (WideAggregate(*aggregates[c])) decimal_indices_[c] = index++;
  }
}

namespace {
// Leave the suffix a full 32-bit lane. The preceding fields are often
// dictionary IDs or small integer categories. The general merge handles
// outliers, signed values and larger dictionaries.
unsigned PackedLaneBits(size_t width, size_t column) {
  if (column + 1 == width) return 32;
  return 32 / (width - 1) + (column < 32 % (width - 1));
}
struct PackedLayout {
  explicit PackedLayout(size_t width) {
    unsigned shift = 0;
    for (size_t c = width; c-- > 0;) {
      shifts[c] = shift;
      bits[c] = PackedLaneBits(width, c);
      masks[c] = (uint64_t{1} << bits[c]) - 1;
      shift += bits[c];
    }
  }
  void Decode(uint64_t word, std::span<int64_t> keys, std::span<uint8_t> valid) const {
    for (size_t c = 0; c < keys.size(); ++c) {
      const auto lane = (word >> shifts[c]) & masks[c];
      valid[c] = lane != masks[c];
      keys[c] = valid[c] ? lane : 0;
    }
  }
  std::array<unsigned, 4> shifts{}, bits{};
  std::array<uint64_t, 4> masks{};
};

struct IntegerKeyLanes {
  const std::byte* data;
  const uint8_t* validity;
  uint64_t offset;
  size_t width;

  template <typename T>
  int64_t Read(size_t row) const {
    T value;
    std::memcpy(&value, data + (offset + row) * sizeof(T), sizeof(T));
    return value;
  }

  void Load(size_t first, size_t count, Selection selection, int64_t* keys, uint8_t* valid) const {
    if (!selection && !validity && width == 8) {
      std::memcpy(keys, data + (offset + first) * 8, count * 8);
      std::fill_n(valid, count, 1);
      return;
    }
    for (size_t i = 0; i < count; ++i) {
      const auto row = offset + (selection ? (*selection)[first + i] : first + i);
      valid[i] = !validity || bits::GetBit(validity, row);
      if (!valid[i]) keys[i] = 0;
      else if (width == 8) std::memcpy(keys + i, data + row * 8, 8);
      else {
        int32_t value;
        std::memcpy(&value, data + row * 4, 4);
        keys[i] = value;
      }
    }
  }
};

// Work on a small tile of physical columns. A join often repeats a string
// for several adjacent matches; its interned ID is reusable within the tile.
struct ProbeTuple {
  uint32_t operator()(GroupState& group, std::span<const int64_t> key,
                      std::span<const uint8_t> valid, uint64_t hash) const {
    return group.FindOrInsert(key, valid, hash);
  }
};
template <size_t N, bool DeferDistinct = false, typename MapTuple = ProbeTuple>
bool MapColumnTuple(GroupState& group, std::span<const Column> input, uint64_t begin,
                    uint64_t count, Selection selection, size_t row_limit = 0, MapTuple map = {}) {
  const auto& exprs = group.plan.keys;
  for (const auto& key : exprs) {
    if (key->op != Op::Column || (!key->type.has_byte_offsets() && key->type != Type::Int32 &&
        key->type != Type::Int64 && key->type != Type::Date32)) return false;
  }
  constexpr size_t tile = DeferDistinct ? 256 : 64, look = 1024;
  const PackedLayout layout(N);
  const size_t rows = selection ? selection->size() : count;
  // What is known of the short texts of each key, as long as most rows are found there.
  std::array<ShortTexts*, N> short_texts{};
  std::array<size_t, N> found{};
  for (size_t c = 0; c < std::min(N, group.scratch.short_texts.size()); ++c)
    if (auto& known = group.scratch.short_texts[c]; known.TakeOffer()) short_texts[c] = &known;
  for (size_t first = 0; first < rows; first += tile) {
    const auto n = std::min(rows - first, tile);
    std::array<int64_t, N> keys[tile];
    std::array<uint8_t, N> valid[tile];
    uint64_t hashes[tile]{}, packed[tile]{};
    bool fits = true;
    for (size_t c = 0; c < N; ++c) {
      const auto& column = input[exprs[c]->column];
      const auto type = exprs[c]->type;
      const auto* bitmap = reinterpret_cast<const uint8_t*>(column.validity.data());
      const IntegerKeyLanes lanes{column.values.data(), bitmap, begin + column.offset,
                                  type == Type::Int64 ? 8u : 4u};
      const auto row = [&](size_t i) { return selection ? (*selection)[first + i] : first + i; };
      const auto add = [&](size_t i, bool present, int64_t value) {
        keys[i][c] = value;
        valid[i][c] = present;
        if constexpr (DeferDistinct) {
          fits &= !present || uint64_t(value) < layout.masks[c];
          packed[i] = (packed[i] << layout.bits[c]) | (present ? uint64_t(value) : layout.masks[c]);
        } else hashes[i] = HashGroupKey(hashes[i], value, present);
      };
      const auto* const dictionary = Dictionary(column);
      if (auto* const known = dictionary ? group.scratch.KnownEntries(c, column) : nullptr) {
        const StringColumnView texts(*dictionary);
        for (size_t i = 0; i < n; ++i) {
          const auto at = lanes.offset + row(i);
          if (column.validity.size() && !bits::GetBit(bitmap, at)) {
            add(i, false, 0);
            continue;
          }
          uint32_t entry;
          std::memcpy(&entry, lanes.data + at * sizeof(entry), sizeof(entry));
          auto& id = known->ids[entry];
          if (!id) id = static_cast<uint32_t>(group.InternKey(*texts.Get(entry)) + 1);
          add(i, true, int64_t{id} - 1);
        }
        continue;
      }
      const StringColumnView strings(column);
      StringValue previous;
      int64_t previous_id = 0;
      const auto intern = [&](const StringValue& text) {
        if (text != previous) {
          previous_id = group.InternKey(*text);
          previous = text;
        }
        return previous_id;
      };
      if (auto*& known = short_texts[c]) {
        for (size_t i = 0; i < n; ++i) {
          const auto text = strings.Get(begin + row(i));
          if (!text) {
            ++found[c];
            add(i, false, 0);
            continue;
          }
          if (text->size() > ShortText::kMost) {
            add(i, true, intern(text));
            continue;
          }
          const auto words = strings.HasBytes(*text, ShortText::kMost) ? ShortText::ReadAll(text->data(), text->size()) : ShortText::Read(*text);
          auto id = int64_t{known->Find(words, text->size())} - 1;
          found[c] += id >= 0;
          if (id < 0) {
            id = intern(text);
            known->Add(words, text->size(), id);
          }
          add(i, true, id);
        }
        if (const auto seen = first + n; seen == rows || (seen == look && 2 * found[c] < look)) {
          known->Judge(seen, found[c]);
          known = nullptr;
        }
        continue;
      }
      for (size_t i = 0; i < n; ++i) {
        const auto r = row(i);
        bool present;
        int64_t value = 0;
        if (type.has_byte_offsets()) {
          const auto text = strings.Get(begin + r);
          present = text.has_value();
          if (present) value = intern(text);
        } else {
          present = !column.validity.size() || bits::GetBit(bitmap, lanes.offset + r);
          if (present) value = lanes.width == 8 ? lanes.Read<int64_t>(r) : lanes.Read<int32_t>(r);
        }
        add(i, present, value);
      }
    }
    size_t i = 0;
    if constexpr (DeferDistinct) {
      // Probe a sample in every tile so a duplicate-heavy tail returns to
      // local deduplication even when the batch starts with unique keys.
      auto hash_row = [&](size_t r) {
        uint64_t hash = 0;
        for (size_t c = 0; c < N; ++c) hash = HashGroupKey(hash, keys[r][c], valid[r][c]);
        return hash;
      };
      if (fits && group.size() + n <= row_limit && group.RepeatsTexts()) {
        const auto before = group.size();
        // A join may produce several adjacent copies of each distinct tuple.
        // Sample four runs so their lengths do not bias the decision to defer.
        for (size_t runs = 0; i < n && runs < 4; ++runs) {
          group.FindOrInsert(keys[i], valid[i], hash_row(i));
          const auto word = packed[i++];
          while (i < n && packed[i] == word) ++i;
        }
        if (group.size() - before >= 3) {
          const auto end = std::unique(packed + i, packed + n);
          group.AppendPacked({packed + i, end});
          continue;
        }
      }
      for (; i < n; ++i) {
        if (fits && i && packed[i] == packed[i - 1]) continue;
        group.FindOrInsert(keys[i], valid[i], hash_row(i));
      }
    } else {
      for (; i < n; ++i) group.scratch.ids[first + i] = map(group, keys[i], valid[i], hashes[i]);
    }
  }
  return true;
}
}  // namespace

// A fused prefix count eliminates duplicate full tuples in the destination
// partition. Where most sampled tuples are new, retain the rest of the tile
// as packed words. Bound deferred rows by the context memory allowance.
bool GroupState::BufferDistinct(std::span<const Column> input, uint64_t begin, uint64_t count,
                                Selection selection, size_t row_limit) {
  if (!RepeatsTexts()) return false;
  if (key_count_ == 2 && plan.keys.front()->type.has_byte_offsets())
    return MapColumnTuple<2, true>(*this, input, begin, count, selection, row_limit);
  if (key_count_ == 3) return MapColumnTuple<3, true>(*this, input, begin, count, selection, row_limit);
  if (key_count_ == 4) return MapColumnTuple<4, true>(*this, input, begin, count, selection, row_limit);
  return false;
}

namespace {
template<class Emit>
void VisitDistinct(std::span<const uint64_t> words, int64_t base, Emit emit) {
  for (auto word : words) {
    while (word) {
      emit(static_cast<int64_t>(uint64_t(base) + std::countr_zero(word)));
      word &= word - 1;
    }
    base = static_cast<int64_t>(uint64_t(base) + 64);
  }
}
}  // namespace

void GroupState::ExpandBlock(size_t index) {
  auto& repeats = dense_counts_[index];
  CountBlock counts(kBlockKeys, resource_);
  const auto bits = std::span(distinct_bits_).subspan(index * kDenseBlockWords, kDenseBlockWords);
  VisitDistinct(bits, 0, [&](size_t key) { counts[key] = 1; });
  for (auto key : repeats) ++counts[key];
  counts.swap(repeats);
}

// A spill or a late out-of-range key may read a block before it was merged.
// Only present keys reach Get, so the first contribution is implicit.
uint64_t GroupState::CountReader::Get(size_t offset) {
  if (group.dense_counts_.size() == 1)
    return group.WithCarries(offset, group.dense_counts_.front()[offset]);
  const auto index = offset / kBlockKeys;
  const auto& block = group.dense_counts_[index];
  if (block.size() == kBlockKeys) return group.WithCarries(offset, block[offset % kBlockKeys]);
  if (block.empty()) return 1;
  if (index != cached) {
    counts.assign(kBlockKeys, 1);
    for (auto key : block) ++counts[key];
    cached = index;
  }
  return counts[offset % kBlockKeys];
}

namespace {
constexpr size_t kKeySample = 1024;
// How many different keys there are at least where these come from, if all of them are equally frequent. If two of 1,024
// are equal by chance, there are about half a million. The repeats are few, so chance counts for much, and this takes
// more of them than it finds. If some keys are more frequent, there are more than this says, and the groups will show it.
[[gnu::noinline]] uint64_t ExpectedKeys(std::span<const int64_t> sample) {
  std::array<int64_t, 2 * kKeySample> slots;
  std::array<bool, 2 * kKeySample> used{};
  uint64_t repeats = 0;
  for (const auto key : sample) {
    size_t slot = uint64_t(key) * 0x9e3779b97f4a7c15 >> 53;
    while (used[slot] && slots[slot] != key) slot = (slot + 1) % slots.size();
    repeats += used[slot];
    used[slot] = true;
    slots[slot] = key;
  }
  const uint64_t rows = sample.size();
  const auto likely = static_cast<uint64_t>(static_cast<double>(repeats) + 2 * std::sqrt(static_cast<double>(repeats)) + 1);
  return std::max(rows - repeats, repeats * 4 < rows ? rows * rows / (2 * likely) : 0);
}
}  // namespace

// Whether 16 bits are enough for the count of each group of the hash table but NULL. A larger count would take memory
// beyond the arrays, which AccumulateDense does not count.
bool GroupState::FitsCounters() const {
  for (size_t id = 0; id < accumulators_.size(); ++id)
    if (valid_[id] && accumulators_[id].count > UINT16_MAX) return false;
  return true;
}

void GroupState::StartDense(size_t words, bool blocks) {
  refused_rows_ = 0;
  distinct_bits_.resize(words);
  if (aggregate_count_) {
    if (blocks) dense_counts_.resize(words / kDenseBlockWords);
    else dense_counts_.emplace_back(words * 64);
  }
  if (keys_.empty()) return;
  AddToDense(*this);
  scratch.small_keys.Forget();
  std::pmr::vector<int64_t>(resource_).swap(keys_);
  std::pmr::vector<uint8_t>(resource_).swap(valid_);
  std::pmr::vector<Accumulator>(resource_).swap(accumulators_);
  std::pmr::vector<GroupHash>(resource_).swap(hashes_);
  std::pmr::vector<uint32_t>(resource_).swap(slots_);
}

void GroupState::WidenDense(int64_t base, size_t words, bool blocks) {
  assert(base <= distinct_base_ && words > distinct_bits_.size());
  const size_t shift = uint64_t(distinct_base_) - uint64_t(base);
  // Without the memory for all of it, nothing changes.
  std::pmr::vector<uint64_t> wide(words, resource_);
  std::pmr::vector<CountBlock> counts(resource_);
  std::pmr::map<size_t, uint64_t> carries(resource_);
  if (aggregate_count_ && !blocks) {
    counts.emplace_back(words * 64);
    std::ranges::copy(dense_counts_.front(), counts.front().begin() + shift);
  } else if (aggregate_count_) {
    counts.resize(words / kDenseBlockWords);
    if (dense_counts_.size() > 1) {
      assert(shift % kBlockKeys == 0);
      std::ranges::move(dense_counts_, counts.begin() + shift / kBlockKeys);
    } else {
      // One array for a small range, which can lie across two blocks.
      const std::span from(dense_counts_.front());
      for (size_t i = 0; i < from.size();) {
        const auto at = (shift + i) % kBlockKeys, n = std::min(from.size() - i, kBlockKeys - at);
        auto& block = counts[(shift + i) / kBlockKeys];
        block.resize(kBlockKeys);
        std::ranges::copy(from.subspan(i, n), block.begin() + at);
        i += n;
      }
    }
  }
  std::ranges::copy(distinct_bits_, wide.begin() + shift / 64);
  wide.swap(distinct_bits_);
  counts.swap(dense_counts_);
  if (shift) {
    while (!count_carries_.empty()) {
      auto entry = count_carries_.extract(count_carries_.begin());
      entry.key() += shift;
      carries.insert(std::move(entry));
    }
    carries.swap(count_carries_);
  }
  distinct_base_ = base;
}

bool GroupState::FitsDense(const GroupState& hashed) const {
  assert(!distinct_bits_.empty() && hashed.packed_rows_.empty() && !hashed.appended_);
  if (!hashed.distinct_bits_.empty()) return false;
  for (size_t id = 0; id < hashed.keys_.size(); ++id) {
    const auto key = hashed.keys_[id];
    if (hashed.valid_[id] && (key < distinct_base_ || (uint64_t(key) - uint64_t(distinct_base_)) / 64 >= distinct_bits_.size()))
      return false;
  }
  return true;
}

void GroupState::AddToDense(const GroupState& hashed) {
  const bool blocks = dense_counts_.size() > 1;
  for (size_t id = 0; id < hashed.keys_.size(); ++id) {
    if (!hashed.valid_[id]) {
      null_group_ = true;
      if (aggregate_count_) null_count_ += hashed.accumulators_[id].count;
      continue;
    }
    const auto offset = uint64_t(hashed.keys_[id]) - uint64_t(distinct_base_);
    auto& word = distinct_bits_[offset / 64];
    const auto bit = uint64_t{1} << (offset % 64);
    const bool present = word & bit;
    if (aggregate_count_) {
      const uint64_t rows = hashed.accumulators_[id].count;
      const auto index = blocks ? offset / kBlockKeys : 0;
      auto& block = dense_counts_[index];
      // As in AccumulateDense, the bit counts as the first row of a new group, and the block lists the others. Counters
      // for the whole block would take 128 KiB for one group. Only a new group without a row and a full list need them.
      if (blocks && block.size() != kBlockKeys && (rows || present) &&
          rows - !present <= kBlockKeys / 4 - block.size()) {
        block.insert(block.end(), rows - !present, static_cast<uint16_t>(offset));
      } else {
        // Before the bit is set, which would count as a row.
        if (blocks && block.size() != kBlockKeys) ExpandBlock(index);
        auto& low = block[blocks ? offset % kBlockKeys : offset];
        const uint64_t count = low + rows;
        low = static_cast<uint16_t>(count);
        if (count >> 16) count_carries_[offset] += count >> 16 << 16;
      }
    }
    distinct_count_ += !present;
    word |= bit;
  }
}

// Starts the arrays for a batch whose keys lie between `low` and `high`, or widens them, if they are worth their memory.
// `read` gives its first keys. This context will read about `all_rows`. Not inlined, because so much code beside the loop
// over all rows changes how that is compiled.
template <class Read>
[[gnu::noinline]] bool GroupState::ChooseDense(int64_t low, int64_t high, size_t rows, uint64_t all_rows, uint64_t byte_limit,
                                               size_t contexts, Read read) {
  uint64_t groups = size(), needed = 0;
  const auto extend = [&](int64_t key) {
    low = std::min(low, key);
    high = std::max(high, key);
  };
  const auto refuse = [&](uint64_t until) {
    refused_rows_ = rows;
    refused_groups_ = until;
    refused_low_ = low;
    refused_high_ = high;
    return false;
  };
  // The arrays have a bit for each key in the range, and two bytes if they count, whether it comes or not. So there must
  // be enough groups for the range, already or by what the first rows show. For a small range they take half a MiB at
  // most and are fast with few groups too. With many contexts the counters come in blocks, as they are needed.
  const bool blocks = contexts > 16;
  const bool started = !distinct_bits_.empty();
  // The arrays take time for each possible key, to clear and to merge them, and a hash table takes time for each row. So a
  // context must read a row for so many possible keys: fewer if each of them has a counter from the start, and with more
  // contexts, whose arrays all merge, and more if it has only a bit. That also bounds the memory, to about 400 bytes for
  // each row. The groups so far are rows too.
  const uint64_t keys_per_row = aggregate_count_ && !blocks ? 32 + 64 / std::max<size_t>(1, contexts) : 1024;
  const auto enough = [&] {
    constexpr uint64_t kSmallRange = uint64_t{1} << 18;
    const uint64_t range = uint64_t(high) - uint64_t(low);
    needed = range / (!aggregate_count_ ? 4096 : blocks ? 1024 : 512);
    // Arrays that have started show their groups, so they get no trust in what is to come. A hash table takes less
    // memory than wider counters for few groups.
    if (started) needed *= aggregate_count_ ? 8 : 1;
    if (range < kSmallRange) return true;
    std::array<int64_t, kKeySample> sample;
    const auto first = std::span(sample).first(std::min(rows, kKeySample));
    read(first);
    // The rows to come count only if they fill the range. The first keys span nearly all of it if their order is random. If
    // they do not, as with keys that come in turn, later rows widen the range, and the next batch can give the arrays up.
    const auto [least_key, most_key] = std::ranges::minmax(first);
    const bool fills = started || rows < 2 * kKeySample || uint64_t(most_key) - uint64_t(least_key) >= range / 2;
    if (const auto least = (range - kSmallRange) / keys_per_row; least > std::max<uint64_t>({rows, fills ? all_rows : 0, size()})) {
      needed = std::max(needed, least);
      return false;
    }
    if (needed < groups) return true;
    if (started) return false;
    groups = std::max(groups, std::min(ExpectedKeys(first), std::max<uint64_t>(rows, all_rows)));
    return needed < groups;
  };
  if (refused_rows_) {
    extend(refused_low_);
    extend(refused_high_);
  }
  if (started) {
    const uint64_t last = distinct_bits_.size() * 64 - 1;
    // Arrays at the end of all integers stay as they are.
    if (last > uint64_t(INT64_MAX) - uint64_t(distinct_base_)) return false;
    extend(distinct_base_);
    extend(static_cast<int64_t>(uint64_t(distinct_base_) + last));
  }
  // The keys of the hash table are only read if the arrays have a chance without them.
  if (!enough()) return refuse(needed);
  for (size_t id = 0; id < keys_.size(); ++id) if (valid_[id]) extend(keys_[id]);
  if (!enough()) return refuse(needed);
  if (size() && !FitsCounters()) {
    refused_rows_ = 0;
    return false;
  }
  auto base = low & ~int64_t{4095};
  const auto words_from = [&] { return std::bit_ceil((uint64_t(high) - uint64_t(base)) / 64 + 1); };
  auto words = words_from();
  // The arrays can become wider. Then whole blocks move, and the arrays of all contexts still have the same first key.
  if (words > kDenseBlockWords) {
    base = low & ~int64_t{kBlockKeys - 1};
    words = words_from();
  }
  if (words > byte_limit / (8 + (aggregate_count_ ? 64 * sizeof(uint16_t) : 0))) return refuse(2 * std::max(size(), rows));
  if (low >= 0 && uint64_t(high) / 64 < words) base = 0;
  // With fewer contexts each sees more repeats, often enough to
  // expand every block. Keep direct counters for those scans.
  const bool lists = blocks && words > kDenseBlockWords;
  if (started) {
    WidenDense(base, words, lists);
  } else {
    distinct_base_ = base;
    StartDense(words, lists);
  }
  return true;
}

// Budget for a membership bit and, for COUNT, a full counter per key even
// when the context can start with just the membership bitmap.
bool GroupState::AccumulateDense(std::span<const Column> input, uint64_t begin, uint64_t count,
                                 Selection selection, uint64_t byte_limit, size_t contexts, uint64_t input_rows,
                                 std::optional<uint64_t> wider_limit) {
  if (key_count_ != 1 || aggregate_count_ > 1) return false;
  auto rows = selection ? selection->size() : count;
  // The arrays were refused, for the few groups in the range of their keys or for want of memory. So the first batches
  // started a hash table. Enough groups or a batch twice as large decide again. To move a group takes less time than it
  // took to find it.
  if (size() && distinct_bits_.empty() && !HasOnlyNull() &&
      (!refused_rows_ || (size() <= refused_groups_ && rows / 2 <= refused_rows_)))
    return false;
  const auto& expr = *plan.keys[0];
  if (expr.op != Op::Column || (expr.type != Type::Int32 && expr.type != Type::Date32 &&
      expr.type != Type::Int64)) return false;
  const auto& key = input[expr.column];
  const Column* operand = nullptr;
  if (aggregate_count_) {
    const auto& agg = *plan.values[0];
    if (agg.op == Op::Count && agg.left->op == Op::Column) operand = &input[agg.left->column];
    else if (agg.op != Op::CountRows) return false;
  }
  if (!rows) return true;
  // The rows without a key are one group, which is counted here. The arrays get the others.
  uint64_t null_rows = 0, null_count = 0;
  if (key.validity.size()) {
    const auto has = [](const Column& column, uint64_t at) {
      return !column.validity.size() || bits::GetBit(reinterpret_cast<const uint8_t*>(column.validity.data()), column.offset + at);
    };
    auto& with_key = scratch.rows_with_key;
    with_key.resize(rows);
    size_t found = 0;
    if (selection) {
      for (const auto row : *selection) {
        with_key[found] = row;
        found += has(key, begin + row);
      }
    } else {
      const auto* valid = reinterpret_cast<const uint8_t*>(key.validity.data());
      found = CompactMasks(count, reinterpret_cast<std::byte*>(with_key.data()), [&](uint64_t row, unsigned n) {
        return ValidityMask(valid, key.offset + begin + row, n) & (UINT64_MAX >> (64 - n));
      });
    }
    null_rows = null_count = rows - found;
    if (null_rows && !found && distinct_bits_.empty()) return false;
    if (null_rows && operand && operand->validity.size()) {
      null_count = 0;
      const auto add = [&](size_t row) { null_count += !has(key, begin + row) && has(*operand, begin + row); };
      if (selection) std::ranges::for_each(*selection, add);
      else for (size_t row = 0; row < count; ++row) add(row);
    }
    if (null_rows) {
      with_key.resize(found);
      selection = with_key;
      rows = found;
    }
  }
  const IntegerKeyLanes lanes{key.values.data(), nullptr, key.offset + begin, 0};
  auto map = [&]<class T, bool selected>() {
    auto row = [&](size_t i) { if constexpr (selected) return size_t((*selection)[i]); else return i; };
    auto low = lanes.Read<T>(row(0)), high = low;
    for (size_t i = 1; i < rows; ++i) {
      const auto value = lanes.Read<T>(row(i));
      low = std::min(low, value);
      high = std::max(high, value);
    }
    // If as many of the later rows are selected as here.
    const bool started = !distinct_bits_.empty();
    if (!started || low < distinct_base_ || (uint64_t(high) - uint64_t(distinct_base_)) / 64 >= distinct_bits_.size()) {
      // Keys that only grow need no arrays: each context appends its own.
      const auto key_at = [&](size_t i) { return lanes.Read<T>(row(i)); };
      if (started && low >= distinct_base_ && std::ranges::is_sorted(std::views::iota(size_t{0}, size_t(rows)), {}, key_at))
        return false;
      if (started) byte_limit = wider_limit.value_or(byte_limit);
      if (!ChooseDense(low, high, rows, input_rows / count * rows, byte_limit, contexts, [&](std::span<int64_t> to) {
            for (size_t i = 0; i < to.size(); ++i) to[i] = lanes.Read<T>(row(i));
          })) {
        // Arrays that are too narrow become a hash table, for good.
        if (started) refused_rows_ = 0;
        return false;
      }
    }
    const auto* validity = operand && operand->validity.size()
        ? reinterpret_cast<const uint8_t*>(operand->validity.data()) : nullptr;
    auto* const counters = dense_counts_.size() == 1 ? dense_counts_.front().data() : nullptr;
    enum class Layout { Keys, Flat, Blocks };
    auto insert = [&]<Layout layout, bool nullable>() {
      for (size_t i = 0; i < rows; ++i) {
        if constexpr (layout == Layout::Flat) {
          // The flat arrays can exceed the last-level cache even with a
          // few contexts. The range check above covers the prefetched row.
          constexpr size_t ahead = 32;
          if (distinct_bits_.size() > kDenseBlockWords && i + ahead < rows) {
            const auto next = uint64_t(lanes.Read<T>(row(i + ahead))) - uint64_t(distinct_base_);
            __builtin_prefetch(counters + next, 1, 1);
            __builtin_prefetch(distinct_bits_.data() + next / 64, 1, 1);
          }
        }
        const auto r = row(i);
        const auto offset = uint64_t(lanes.Read<T>(r)) - uint64_t(distinct_base_);
        auto& word = distinct_bits_[offset / 64];
        const auto bit = uint64_t{1} << (offset % 64);
        const bool present = word & bit;
        const bool valid = !nullable || bits::GetBit(validity, operand->offset + begin + r);
        if constexpr (layout == Layout::Blocks) {
          const auto index = offset / kBlockKeys;
          auto& block = dense_counts_[index];
          // Expand before recording a new null-only group: its bit must
          // not contribute one. Bound the list well below a counter wrap.
          if (block.size() != kBlockKeys && ((!present && !valid) || block.size() == kBlockKeys / 4))
            ExpandBlock(index);
          if (valid && block.size() == kBlockKeys) {
            if (++block[offset % kBlockKeys] == 0) count_carries_[offset] += uint64_t{1} << 16;
          } else if (valid && present) {
            // Reserve a page on the first repeat to avoid a series of
            // small allocations in every active block.
            if (block.empty()) block.reserve(4096 / sizeof(uint16_t));
            block.push_back(static_cast<uint16_t>(offset));
          }
        } else if constexpr (layout == Layout::Flat) {
          if (valid && ++counters[offset] == 0) count_carries_[offset] += uint64_t{1} << 16;
        }
        distinct_count_ += !present;
        word |= bit;
      }
    };
    if (!aggregate_count_) insert.template operator()<Layout::Keys, false>();
    else if (counters) {
      if (validity) insert.template operator()<Layout::Flat, true>();
      else insert.template operator()<Layout::Flat, false>();
    } else {
      if (validity) insert.template operator()<Layout::Blocks, true>();
      else insert.template operator()<Layout::Blocks, false>();
    }
    return true;
  };
  auto visit = [&]<class T>() {
    return selection ? map.template operator()<T, true>() : map.template operator()<T, false>();
  };
  if (rows && !(expr.type == Type::Int64 ? visit.template operator()<int64_t>() : visit.template operator()<int32_t>()))
    return false;
  if (null_rows) {
    null_group_ = true;
    null_count_ += null_count;
  }
  return true;
}

// Keep a bounded cache of dictionary IDs. Verify the bytes on every hit:
// different values can select the same slot and the caller owns the input.
int64_t GroupState::InternKey(std::string_view text) {
  const auto hash = HashText(text);
  if (!intern_cache_.empty()) {
    const auto& entry = intern_cache_[hash & (intern_cache_.size() - 1)];
    if (entry.id && entry.length == text.size()) {
      // Short keys fit beside the ID, avoiding two dependent loads through
      // the pool's reverse index on a hit. Always compare the complete key.
      const auto cached = text.size() <= sizeof(entry.bytes)
          ? std::string_view(entry.bytes, entry.length) : strings.Get(entry.id - 1);
      if (cached == text) return entry.id - 1;
    }
  }
  const auto id = strings.Intern(text, hash);
  if (id >= 16 && size_t(id) >= intern_cache_.size() / 2 && intern_cache_.size() < 131072)
    intern_cache_.resize(std::max<size_t>(64, intern_cache_.size() * 2));
  if (!intern_cache_.empty() && id < UINT32_MAX && text.size() <= UINT32_MAX) {
    auto& entry = intern_cache_[hash & (intern_cache_.size() - 1)];
    entry.id = static_cast<uint32_t>(id + 1);
    entry.length = static_cast<uint32_t>(text.size());
    if (!text.empty() && text.size() <= sizeof(entry.bytes))
      std::memcpy(entry.bytes, text.data(), text.size());
  }
  return id;
}

bool GroupState::MapFixedKeys(std::span<const Column> input, uint64_t begin, uint64_t count,
                              Selection selection) {
  if (key_count_ == 3 || key_count_ == 4) {
    const auto before = size();
    auto map = [&](auto probe) {
      return key_count_ == 3 ? MapColumnTuple<3>(*this, input, begin, count, selection, 0, probe) :
                               MapColumnTuple<4>(*this, input, begin, count, selection, 0, probe);
    };
    const auto& prefix = *plan.keys.front();
    const auto rows = selection ? selection->size() : count;
    // A stream of tiny independent morsels would spend more on descriptors
    // than it saves in probes. Release them and keep using the normal index.
    if (ranges_.size() > 16 + before / 64)
      std::pmr::vector<KeyRange>(resource_).swap(ranges_);
    const bool mixed = (!before || !ranges_.empty()) && prefix.op == Op::Column &&
        (prefix.type == Type::Int32 || prefix.type == Type::Date32 || prefix.type == Type::Int64) &&
        std::ranges::any_of(plan.keys, [](const auto& k) { return k->type.has_byte_offsets(); });
    // A sorted morsel can append groups without building a hash table when
    // its interior misses all previous ranges. At a shared endpoint, also
    // check the other morsel's suffixes. A disorderly batch builds the usual
    // lookup from canonical hashes already stored alongside the groups.
    if (mixed && slots_.empty() && rows && !input[prefix.column].validity.size()) {
      const auto& col = input[prefix.column];
      const IntegerKeyLanes lanes{col.values.data(), reinterpret_cast<const uint8_t*>(col.validity.data()),
                                  col.offset + begin, prefix.type == Type::Int64 ? 8u : 4u};
      auto row_at = [&](size_t i) { return selection ? size_t((*selection)[i]) : i; };
      auto read = [&](size_t r) { return lanes.width == 8 ? lanes.Read<int64_t>(r) : lanes.Read<int32_t>(r); };
      const int64_t low = read(row_at(0)), high = read(row_at(rows - 1));
      // Ranges are sorted by both endpoints. Single-prefix batches can
      // sit between two wider ranges or add suffixes to an existing point.
      auto first = std::lower_bound(ranges_.begin(), ranges_.end(), low,
          [](const KeyRange& r, int64_t key) { return r.high < key; });
      auto next = first;
      std::array<uint32_t, 64> neighbors;
      size_t neighbor_count = 0;
      bool ordered = low <= high && ranges_.end() - first <= 64;
      for (auto it = first; ordered && it != ranges_.end() && it->low <= high; ++it) {
        const auto point = std::max(low, it->low);
        if (point != std::min(high, it->high) || (point != low && point != high) ||
            (point != it->low && point != it->high)) {
          ordered = false;
          break;
        }
        if (std::pair(it->low, it->high) <= std::pair(low, high)) next = std::next(it);
        size_t id = point == it->low ? it->begin : it->end;
        for (size_t n = 0; n < it->end - it->begin; ++n) {
          const size_t row = point == it->low ? id++ : --id;
          if (Key(row)[0] != point) break;
          if (neighbor_count == neighbors.size()) { ordered = false; break; }
          neighbors[neighbor_count++] = static_cast<uint32_t>(row);
        }
      }
      int64_t previous = low;
      size_t repeat = 0;
      for (size_t i = 0; ordered && i < rows; ++i) {
        const auto r = row_at(i);
        const auto value = read(r);
        repeat = value == previous ? repeat + 1 : 1;
        ordered = value >= previous && repeat <= 32;
        previous = value;
      }
      if (ordered) {
        auto append = [&](GroupState&, auto key, auto valid, uint64_t hash) -> uint32_t {
          auto matches = [&](size_t id) {
            return hashes_[id] == hash && std::ranges::equal(key, Key(id)) && std::ranges::equal(valid, Valid(id));
          };
          for (size_t i = size(); i > before && Key(i - 1)[0] == key[0]; --i)
            if (matches(i - 1)) return static_cast<uint32_t>(i - 1);
          if (neighbor_count && (key[0] == low || key[0] == high))
            for (size_t i = 0; i < neighbor_count; ++i)
              if (matches(neighbors[i])) return neighbors[i];
          return Append(key, valid, hash);
        };
        if (!map(append)) return false;
        if (before < size()) ranges_.insert(next, {low, high, before, size()});
        return true;
      }
    }
    const bool mapped = map(ProbeTuple{});
    if (mapped && mixed && before < size()) {
      // The hash path still inserts dense groups in first-seen order.
      // A descending prefix invalidates the ordered publication shortcut.
      for (size_t i = before + 1; i < size(); ++i) {
        if (Key(i)[0] < Key(i - 1)[0]) {
          std::pmr::vector<KeyRange>(resource_).swap(ranges_);
          return true;
        }
      }
      ranges_.push_back({Key(before)[0], Key(size() - 1)[0], before, size()});
    }
    return mapped;
  }
  if (key_count_ > 2) return false;
  std::array<IntegerKeyLanes, 2> lanes;
  for (size_t c = 0; c < key_count_; ++c) {
    const auto& key = *plan.keys[c];
    if (key.op != Op::Column ||
        (key.type != Type::Int32 && key.type != Type::Int64 && key.type != Type::Date32))
      return false;
    const auto& col = input[key.column];
    lanes[c] = {col.values.data(), col.validity.size() ?
        reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr, begin + col.offset,
        key.type == Type::Int64 ? 8u : 4u};
  }
  MaterializeDistinct();
  ExpandOrderedSums();
  // Append a sorted prefix without building a lookup table. A later unsorted
  // batch builds the ordinary index from the retained canonical hashes.
  if (key_count_ == 1 && slots_.empty() && !selection && !lanes[0].validity) {
    auto append_ordered = [&]<typename T>() {
      bool ordered = true;
      for (size_t row = 0; row < count; ++row) {
        const auto value = lanes[0].Read<T>(row);
        if (!keys_.empty() && value < keys_.back()) {
          ordered = false;
          break;
        }
        if (keys_.empty() || value != keys_.back()) {
          if (keys_.size() == UINT32_MAX)
            throw EngineError(ErrorCode::ResourceLimit, "too many groups");
          keys_.push_back(value);
          hashes_.push_back(HashNumericGroupKey(value, true));
        }
        scratch.ids[row] = static_cast<uint32_t>(keys_.size() - 1);
      }
      valid_.resize(size(), 1);
      accumulators_.resize(CheckedSize(size(), aggregate_count_));
      decimal_sums_.resize(CheckedSize(size(), decimal_count_));
      return ordered;
    };
    if (lanes[0].width == 8 ? append_ordered.template operator()<int64_t>()
                            : append_ordered.template operator()<int32_t>()) return true;
  }
  constexpr size_t tile = 128;
  int64_t values[2][tile];
  uint8_t valid[2][tile];
  uint32_t hashes[2][tile];
  const size_t rows = selection ? selection->size() : count;
  for (size_t first = 0; first < rows; first += tile) {
    const size_t n = std::min(tile, rows - first);
    for (size_t c = 0; c < key_count_; ++c) {
      lanes[c].Load(first, n, selection, values[c], valid[c]);
      HashGroupKeys(values[c], n, hashes[c]);
    }
    if (key_count_ == 2) {
      for (size_t i = 0; i < n; ++i) {
        const auto a = hashes[0][i];
        hashes[0][i] = a ^ (hashes[1][i] + 0x9e3779b9u + (a << 6) + (a >> 2));
      }
    }
    // Grow() moves slots, but never changes an existing dense payload ID.
    uint32_t candidates[tile]{};
    if (!slots_.empty()) {
      std::copy_n(hashes[0], n, candidates);
      ProbeGroupSlots(slots_.data(), static_cast<uint32_t>(slots_.size() - 1), candidates, n);
      // Fetch scattered keys while the rest of the minibatch is still independent.
      if (key_count_ == 1 && keys_.size() >= 32768) {
        for (size_t i = 0; i < n; ++i) {
          if (!candidates[i]) continue;
          const size_t id = candidates[i] - 1;
          __builtin_prefetch(keys_.data() + id, 0, 1);
          __builtin_prefetch(valid_.data() + id, 0, 1);
        }
      }
    }
    if (key_count_ == 1) {
      for (size_t i = 0; i < n; ++i) {
        const auto id = candidates[i] - 1;
        if (i && values[0][i] == values[0][i - 1] && valid[0][i] == valid[0][i - 1])
          scratch.ids[first + i] = scratch.ids[first + i - 1];
        else if (candidates[i] && keys_[id] == values[0][i] && valid_[id] == valid[0][i])
          scratch.ids[first + i] = id;
        else
          scratch.ids[first + i] = FindOrInsert({values[0] + i, 1}, {valid[0] + i, 1}, hashes[0][i]);
      }
    } else {
      for (size_t i = 0; i < n; ++i) {
        const auto id = candidates[i] - 1;
        const auto offset = size_t(id) * 2;
        if (i && values[0][i] == values[0][i - 1] && values[1][i] == values[1][i - 1] &&
            valid[0][i] == valid[0][i - 1] && valid[1][i] == valid[1][i - 1]) {
          scratch.ids[first + i] = scratch.ids[first + i - 1];
        } else if (candidates[i] && keys_[offset] == values[0][i] && keys_[offset + 1] == values[1][i] &&
            valid_[offset] == valid[0][i] && valid_[offset + 1] == valid[1][i]) {
          scratch.ids[first + i] = id;
        } else {
          const int64_t tuple[]{values[0][i], values[1][i]};
          const uint8_t presence[]{valid[0][i], valid[1][i]};
          scratch.ids[first + i] = FindOrInsert(tuple, presence, hashes[0][i]);
        }
      }
    }
  }
  return true;
}

bool GroupState::MapBytePairs(std::span<const Column> input, uint64_t begin, uint64_t count,
                              Selection selection) {
  for (const auto& key : plan.keys)
    if (key->op != Op::Column || !key->type.has_byte_offsets()) return false;
  const auto& a = input[plan.keys[0]->column];
  const auto& b = input[plan.keys[1]->column];
  if (a.offset_width == 8 || b.offset_width == 8 || a.validity.size() || b.validity.size()) return false;

  const auto* adata = a.values.data();
  const auto* bdata = b.values.data();
  const auto* aoffsets = a.offsets.data() + 4 * (a.offset + begin);
  const auto* boffsets = b.offsets.data() + 4 * (b.offset + begin);
  struct Entry { unsigned tag; uint32_t id; };
  std::array<Entry, 64> cache{};
  const auto rows = selection ? selection->size() : count;
  for (size_t r = 0; r < rows; ++r) {
    const auto i = selection ? (*selection)[r] : r;
    int32_t ao[2], bo[2];
    std::memcpy(ao, aoffsets + 4 * i, sizeof(ao));
    std::memcpy(bo, boffsets + 4 * i, sizeof(bo));
    if (ao[1] - ao[0] != 1 || bo[1] - bo[0] != 1) return false;
    const auto x = unsigned(adata[ao[0]]), y = unsigned(bdata[bo[0]]);
    const unsigned tag = 1 + (x << 8) + y;
    auto& entry = cache[(x * 31 + y) % cache.size()];
    if (entry.tag != tag) {
      int64_t keys[]{strings.Intern({reinterpret_cast<const char*>(adata + ao[0]), 1}),
                     strings.Intern({reinterpret_cast<const char*>(bdata + bo[0]), 1})};
      constexpr uint8_t valid[]{1, 1};
      const auto hash = HashGroupKey(HashGroupKey(0, keys[0], true), keys[1], true);
      entry = {tag, FindOrInsert(keys, valid, hash)};
    }
    scratch.ids[r] = entry.id;
  }
  return true;
}

// Packed lanes keep the prefix in the high bits. Reserve the largest
// lane value for null. Intern IDs must be translated into this partition's
// pool before comparing words from different source contexts.
bool GroupState::PackDistinct(const GroupState& source, std::span<const uint32_t> rows,
                              std::pmr::vector<uint64_t>& tuples) {
  const PackedLayout layout(key_count_);
  std::array<size_t, 4> text_columns;
  size_t text_count = 0;
  uint64_t text_mask = 0;
  for (size_t c = 0; c < key_count_; ++c) {
    if (InternedGroupKey(plan.keys[c]->type)) {
      text_columns[text_count++] = c;
      text_mask |= layout.masks[c] << layout.shifts[c];
    }
  }
  std::array<int64_t, 256> translated;
  translated.fill(-1);
  uint64_t previous = 0, mapped = 0;
  bool have_previous = false;
  for (auto id : rows) {
    uint64_t word = 0;
    if (id >= source.hashes_.size()) {
      word = source.packed_rows_[id - source.hashes_.size()];
    } else {
      const auto keys = source.Key(id);
      const auto valid = source.Valid(id);
      for (size_t c = 0; c < key_count_; ++c) {
        const auto mask = layout.masks[c];
        if (valid[c] && uint64_t(keys[c]) >= mask) return false;
        word |= (valid[c] ? uint64_t(keys[c]) : mask) << layout.shifts[c];
      }
    }
    // Joined rows often have equal text and different integer suffixes.
    const auto text = word & text_mask;
    if (!have_previous || previous != text) {
      mapped = 0;
      for (size_t i = 0; i < text_count; ++i) {
        const auto c = text_columns[i];
        const auto mask = layout.masks[c];
        auto lane = (text >> layout.shifts[c]) & mask;
        if (lane != mask) {
          if (lane < translated.size()) {
            auto& dest = translated[lane];
            if (dest < 0) dest = strings.Intern(source.strings, lane);
            lane = dest;
          } else {
            lane = strings.Intern(source.strings, lane);
          }
          if (lane >= mask) return false;
        }
        mapped |= lane << layout.shifts[c];
      }
      have_previous = true;
      previous = text;
    }
    tuples.push_back((word & ~text_mask) | mapped);
  }
  return true;
}

void GroupState::CountPackedPrefixes(std::span<uint64_t> tuples, size_t tuple_width) {
  const PackedLayout layout(tuple_width);
  const unsigned suffix_bits = layout.shifts[key_count_ - 1];
  const auto counted = CountedKey(plan);
  const auto counts = [&](uint64_t word) -> uint64_t {
    return counted == SIZE_MAX || ((word >> layout.shifts[counted]) & layout.masks[counted]) != layout.masks[counted];
  };
  // Large partitions fit in cache. A stable byte pass can skip every lane
  // shared by the whole partition. The final span may point at either buffer.
  std::pmr::vector<uint64_t> scratch(resource_);
  if (tuples.size() < 4096) {
    std::sort(tuples.begin(), tuples.end());
  } else {
    uint64_t varying = 0;
    for (const auto word : tuples) varying |= word ^ tuples.front();
    if (varying) scratch.resize(tuples.size());
    std::span<uint64_t> output(scratch);
    for (unsigned shift = 0; varying; shift += 8, varying >>= 8) {
      if (!(varying & 255)) continue;
      std::array<uint32_t, 256> offsets{};
      for (const auto word : tuples) ++offsets[(word >> shift) & 255];
      uint32_t next = 0;
      for (auto& offset : offsets) {
        const auto count = offset;
        offset = next;
        next += count;
      }
      for (const auto word : tuples) output[offsets[(word >> shift) & 255]++] = word;
      std::swap(tuples, output);
    }
  }
  for (size_t i = 0; i < tuples.size();) {
    const auto prefix = tuples[i] >> suffix_bits;
    uint64_t count = counts(tuples[i]);
    while (++i < tuples.size() && (tuples[i] >> suffix_bits) == prefix)
      count += tuples[i] != tuples[i - 1] && counts(tuples[i]);
    // Each run is a new group, and this partition is ready to publish.
    // Append the dense payload directly without constructing a lookup index.
    uint64_t hash = 0;
    for (size_t c = 0; c < key_count_; ++c) {
      const auto mask = layout.masks[c];
      const auto lane = (prefix >> (layout.shifts[c] - suffix_bits)) & mask;
      const bool valid = lane != mask;
      const int64_t key = valid ? static_cast<int64_t>(lane) : 0;
      keys_.push_back(key);
      valid_.push_back(valid);
      hash = HashGroupKey(hash, key, valid);
    }
    hashes_.push_back(hash);
    accumulators_.push_back({.count = count});
  }
}

int64_t GroupState::FindOrAdd(const GroupState& other, size_t id) {
  const auto valid = other.Valid(id);
  scratch.keys.assign(other.Key(id).begin(), other.Key(id).end());
  uint64_t hash = 0;
  for (size_t c = 0; c < key_count_; ++c) {
    auto& key = scratch.keys[c];
    if (valid[c] && InternedGroupKey(plan.keys[c]->type)) key = other.KeyDictionary(c) ? strings.Intern(other.KeyText(c, key)) : strings.Intern(other.strings, static_cast<size_t>(key));
    hash = HashGroupKey(hash, key, valid[c]);
  }
  return FindOrInsert(scratch.keys, valid, hash);
}

void GroupState::TakeTexts(GroupState& other) {
  strings = std::move(other.strings);
  if (!other.HasKeyDictionaries()) return;
  key_dictionaries_ = other.key_dictionaries_;
  key_dictionaries_.resize(std::min(key_dictionaries_.size(), key_count_));
}

void GroupState::CountPrefixes(const GroupState& distinct, size_t begin, size_t end) {
  const auto counted = CountedKey(plan);
  for (size_t id = begin; id < end; ++id) {
    const auto keys = distinct.Key(id).first(key_count_);
    const auto valid = distinct.Valid(id).first(key_count_);
    uint64_t hash = 0;
    for (size_t c = 0; c < key_count_; ++c) hash = HashGroupKey(hash, keys[c], valid[c]);
    accumulators_[FindOrInsert(keys, valid, hash)].count += counted == SIZE_MAX || distinct.Valid(id)[counted];
  }
}

// Chao's estimate from the prefixes seen once and twice. A few prefixes with
// many tuples do not change it, unlike the share of tuples that repeat one.
uint64_t GroupState::EstimatePrefixes() const {
  uint64_t once = 0, twice = 0;
  for (const auto& counted : accumulators_) {
    once += counted.count <= 1;
    twice += counted.count == 2;
  }
  return size() + once * once / (2 * std::max<uint64_t>(1, twice));
}

// All rows from this source range have arrived. Monotonic compact keys make
// its interior final. Keep both boundaries for keys split across row groups.
void GroupState::PruneOrderedRange(size_t begin, const SumFilter& filter) {
  if (!compact_sums_ || keys_.size() <= begin + 2) return;
  size_t out = begin + 1;
  for (size_t i = out; i < keys_.size(); ++i) {
    if (i + 1 != keys_.size() && !filter.Accepts(OrderedSum(i))) continue;
    keys_[out] = keys_[i];
    accumulators_[out++] = accumulators_[i];
  }
  keys_.resize(out);
  accumulators_.resize(out);
}

void GroupState::ExpandOrderedSums() {
  if (compact_sums_ && before_expanding) (*before_expanding)();
  if (!compact_sums_) return;
  valid_.resize(keys_.size(), 1);
  hashes_.reserve(keys_.size());
  decimal_sums_.resize(keys_.size());
  for (size_t id = 0; id < keys_.size(); ++id) {
    hashes_.push_back(HashNumericGroupKey(keys_[id], true));
    decimal_sums_[id].Add(OrderedSum(id));
    accumulators_[id].sum = 0;
  }
  compact_sums_ = false;
}

bool GroupState::AccumulateNarrowSum(std::span<const Column> input, uint64_t begin, uint64_t count,
                                     bool filtered) {
  if (aggregate_count_ != 1 || key_count_ != 1) return false;
  const auto& sum = *plan.values.front();
  if (sum.op != Op::Sum || sum.type.id() != TypeId::Decimal128 || sum.exact_sum || sum.left->op != Op::Column) return false;
  const auto& col = input[sum.left->column];
  if ((col.value_width != 4 && col.value_width != 8) || col.validity.size()) return false;
  // Non-null sorted runs can keep the signed sum in the unused integer
  // accumulator lane. A disordered key or wider total resumes the wide path
  // at the first unconsumed row.
  const auto& key = *plan.keys.front();
  if (filtered && (compact_sums_ || size() == 0) && key.op == Op::Column &&
      (key.type == Type::Int32 || key.type == Type::Int64) && !input[key.column].validity.size()) {
    const auto& k = input[key.column];
    const IntegerKeyLanes keys{k.values.data(), nullptr, k.offset + begin, 0};
    const IntegerKeyLanes values{col.values.data(), nullptr, col.offset + begin, 0};
    auto add_ordered = [&]<class K, class V>() {
      size_t i = 0;
      while (i < count) {
        const auto value = keys.Read<K>(i);
        if (!keys_.empty() && value < keys_.back()) break;
        const bool extend = !keys_.empty() && value == keys_.back();
        const auto start = i;
        Int128 total = extend ? OrderedSum(keys_.size() - 1) : 0;
        do { total += values.Read<V>(i++); } while (i < count && keys.Read<K>(i) == value);
        if (total < INT64_MIN || total > INT64_MAX) return start;
        if (!extend) {
          if (keys_.size() == UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "too many groups");
          keys_.push_back(value);
          accumulators_.emplace_back();
        }
        auto& acc = accumulators_.back();
        if (i - start > UINT64_MAX - acc.count)
          throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
        acc.count += i - start;
        acc.sum = static_cast<uint64_t>(total);
        compact_sums_ = true;
      }
      return i;
    };
    auto consume = [&]<class K>() {
      return col.value_width == 8 ? add_ordered.template operator()<K, int64_t>()
                                  : add_ordered.template operator()<K, int32_t>();
    };
    const auto done = key.type == Type::Int64 ? consume.template operator()<int64_t>()
                                               : consume.template operator()<int32_t>();
    if (done == count) return true;
    begin += done;
    count -= done;
  }
  scratch.ids.resize(count);
  if (!MapFixedKeys(input, begin, count, {})) return false;
  if (!count) return true;
  // A morsel of signed 32/64-bit lanes fits in a signed 128-bit partial.
  const IntegerKeyLanes lanes{col.values.data(), nullptr, col.offset + begin, col.value_width};
  auto add_runs = [&]<typename T>() {
    size_t row = 0;
    while (row < count) {
      const auto id = scratch.ids[row];
      const size_t start = row;
      Int128 partial = 0;
      do { partial += lanes.Read<T>(row++); } while (row < count && scratch.ids[row] == id);
      auto& n = accumulators_[id].count;
      if (row - start > UINT64_MAX - n) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
      n += row - start;
      decimal_sums_[id].Add(partial);
    }
  };
  if (col.value_width == 8) add_runs.template operator()<int64_t>();
  else add_runs.template operator()<int32_t>();
  return true;
}

void GroupState::MergeDistinctWords(const GroupState& other, size_t begin, size_t count) {
  DenseCarries carries(count_carries_.get_allocator().resource());
  const auto added = MergeDistinctRange(other, begin, count, carries);
  FinishDistinctRange(added, carries);
}

void GroupState::MergeCountBlock(const GroupState& other, size_t begin, size_t words, DenseCarries& carries) {
  // A gap in a sparse domain needs neither counters nor a merge pass.
  const auto from = begin - WordsBefore(other);
  const auto bits = std::span(other.distinct_bits_).subspan(from, words);
  if (std::ranges::none_of(bits, [](uint64_t word) { return word != 0; })) return;
  const auto index = begin / kDenseBlockWords;
  const auto first = begin * 64;
  const auto local = first % kBlockKeys;
  const auto n = words * 64;
  auto& target = dense_counts_[dense_counts_.size() == 1 ? 0 : index];
  if (dense_counts_.size() > 1 && target.size() != kBlockKeys) ExpandBlock(index);
  auto* out = target.data() + (dense_counts_.size() == 1 ? first : local);
  const auto& blocks = other.dense_counts_;
  const auto& source = blocks[blocks.size() == 1 ? 0 : from / kDenseBlockWords];
  if (blocks.size() > 1 && source.size() != kBlockKeys) {
    auto increment = [&](size_t i) {
      if (++out[i] == 0) carries.emplace_back(first + i, uint64_t{1} << 16);
    };
    VisitDistinct(bits, 0, increment);
    for (size_t key : source)
      if (key >= local && key < local + n) increment(key - local);
    return;
  }
  const auto* in = source.data() + (blocks.size() == 1 ? from * 64 : local);
  bool carried = false;
  for (size_t i = 0; i < n; ++i) {
    const auto addend = in[i];
    out[i] += addend;
    carried |= out[i] < addend;
  }
  // Collect sparse high parts separately so the common loop can vectorize.
  if (carried)
    for (size_t i = 0; i < n; ++i)
      if (out[i] < in[i]) carries.emplace_back(first + i, uint64_t{1} << 16);
}

size_t GroupState::MergeDistinctRange(const GroupState& other, size_t begin, size_t count, DenseCarries& carries) {
  if (!begin && count && other.null_group_) {
    null_group_ = true;
    null_count_ += other.null_count_;
  }
  const auto before = WordsBefore(other);
  const auto end = std::min(begin + count, before + other.distinct_bits_.size());
  begin = std::max(begin, before);
  if (begin >= end) return 0;
  if (!dense_counts_.empty()) {
    for (size_t w = begin; w < end;) {
      const auto words = std::min(end - w, kDenseBlockWords - w % kDenseBlockWords);
      MergeCountBlock(other, w, words, carries);
      w += words;
    }
    for (auto it = other.count_carries_.lower_bound((begin - before) * 64);
         it != other.count_carries_.end() && it->first < (end - before) * 64; ++it)
      carries.emplace_back(it->first + before * 64, it->second);
  }
  size_t added = 0;
  for (size_t w = begin; w < end; ++w) {
    const auto word = other.distinct_bits_[w - before];
    added += std::popcount(word & ~distinct_bits_[w]);
    distinct_bits_[w] |= word;
  }
  return added;
}

void GroupState::FinishDistinctRange(size_t added, const DenseCarries& carries) {
  distinct_count_ += added;
  for (const auto& [offset, amount] : carries) count_carries_[offset] += amount;
}

void GroupState::PutAside(GroupState& empty) {
  if (compact_sums_) {
    empty.keys_.swap(keys_);
    empty.accumulators_.swap(accumulators_);
    std::swap(empty.compact_sums_, compact_sums_);
    return;
  }
  empty.distinct_bits_.swap(distinct_bits_);
  empty.dense_counts_.swap(dense_counts_);
  empty.count_carries_.swap(count_carries_);
  empty.distinct_base_ = distinct_base_;
  empty.distinct_count_ = std::exchange(distinct_count_, 0);
  empty.null_group_ = std::exchange(null_group_, false);
  empty.null_count_ = std::exchange(null_count_, 0);
}

void GroupState::MaterializeDistinct() {
  if (distinct_bits_.empty()) return;
  const auto groups = size();
  // Without the memory for all of it, nothing changes.
  valid_.reserve(groups);
  keys_.reserve(groups);
  hashes_.reserve(groups);
  if (!dense_counts_.empty()) accumulators_.reserve(groups);
  // Without a lookup they would pass for keys in order, and NULL is not in any.
  std::pmr::vector<uint32_t> slots(null_group_ ? std::bit_ceil(2 * (groups + 1)) : 0, resource_);
  CountReader reader(*this);
  reader.Reserve();
  VisitDistinct(distinct_bits_, distinct_base_, [&](int64_t value) {
    keys_.push_back(value);
    hashes_.push_back(HashNumericGroupKey(value, true));
    if (!dense_counts_.empty())
      accumulators_.push_back({.count = reader.Get(uint64_t(value) - uint64_t(distinct_base_))});
  });
  std::pmr::vector<CountBlock>(resource_).swap(dense_counts_);
  count_carries_.clear();
  valid_.resize(distinct_count_, 1);
  if (null_group_) {
    keys_.push_back(0);
    valid_.push_back(0);
    hashes_.push_back(HashNumericGroupKey(0, false));
    if (aggregate_count_) accumulators_.push_back({.count = null_count_});
    Index(slots);
    slots.swap(slots_);
  }
  std::pmr::vector<uint64_t>(resource_).swap(distinct_bits_);
  distinct_count_ = null_count_ = 0;
  null_group_ = false;
}

size_t GroupState::DistinctRows(size_t begin, size_t words) const {
  size_t rows = 0;
  for (auto word : std::span(distinct_bits_).subspan(begin, words)) rows += std::popcount(word);
  return rows + (!begin && words && null_group_);
}

Batch GroupState::EmitDistinct(const std::shared_ptr<QueryBudget>& budget, size_t begin, size_t count,
                               std::optional<size_t> counted) const {
  const auto words = std::span(distinct_bits_).subspan(begin, count);
  const size_t rows = counted ? *counted : DistinctRows(begin, count);
  const size_t width = plan.keys.front()->type == Type::Int64 ? 8 : 4;
  auto values = MutableBuffer::Allocate(budget, rows * width);
  MutableBuffer counts;
  if (aggregate_count_) counts = MutableBuffer::Allocate(budget, rows * sizeof(uint64_t));
  size_t offset = 0, index = 0;
  MutableBuffer validity;
  if (null_group_ && !begin && count) {
    validity = MutableBuffer::Allocate(budget, (rows + 7) / 8);
    std::memset(validity.data(), 0xff, validity.size());
    validity.data()[0] = std::byte{0xfe};
    std::memset(values.data(), 0, width);
    if (aggregate_count_) std::memcpy(counts.data(), &null_count_, sizeof(null_count_));
    offset = width;
    index = 1;
  }
  CountReader reader(*this);
  VisitDistinct(words, static_cast<int64_t>(uint64_t(distinct_base_) + begin * 64), [&](int64_t value) {
    if (width == 8) std::memcpy(values.data() + offset, &value, 8);
    else {
      const auto narrow = static_cast<int32_t>(value);
      std::memcpy(values.data() + offset, &narrow, 4);
    }
    if (aggregate_count_) {
      const auto n = reader.Get(uint64_t(value) - uint64_t(distinct_base_));
      std::memcpy(counts.data() + index++ * sizeof(n), &n, sizeof(n));
    }
    offset += width;
  });
  Column columns[2]{{std::move(values).Freeze(), validity.size() ? std::move(validity).Freeze() : Buffer{}}, {}};
  if (aggregate_count_) columns[1].values = std::move(counts).Freeze();
  return MakeBatch(budget, plan.schema, rows, {columns, 1 + aggregate_count_});
}

void GroupState::Index(std::pmr::vector<uint32_t>& slots) const {
  for (size_t id = 0; id < hashes_.size(); ++id) {
    auto slot = hashes_[id] & (slots.size() - 1);
    while (slots[slot]) slot = (slot + 1) & (slots.size() - 1);
    slots[slot] = static_cast<uint32_t>(id + 1);
  }
}

void GroupState::Grow() {
  // Without a table there is nothing to tell appended groups from the rest.
  if (slots_.empty()) unindexed_ = 0;
  const auto indexed = hashes_.size() - unindexed_;
  auto capacity = slots_.empty() ? 32 : CheckedSize(slots_.size(), 2);
  while (indexed + 1 > capacity / 2) capacity = CheckedSize(capacity, 2);
  std::pmr::vector<uint32_t> slots(capacity, resource_);
  auto reindex = [&](size_t id) {
    auto slot = hashes_[id] & (capacity - 1);
    while (slots[slot]) slot = (slot + 1) & (capacity - 1);
    slots[slot] = static_cast<uint32_t>(id + 1);
  };
  if (unindexed_) {
    for (const auto slot : slots_) if (slot) reindex(slot - 1);
  } else {
    Index(slots);
  }
  slots_.swap(slots);
}

size_t GroupState::StoredNumbers() const {
  return std::ranges::count_if(plan.values, [](const auto& e) { return IsVariance(e->op) || NarrowAverage(*e); });
}

size_t GroupState::StoredTexts() const {
  return std::ranges::count_if(plan.values, [](const auto& e) { return e->type.has_byte_offsets(); });
}

std::optional<GroupState::CollectedRoom> GroupState::RoomForCollected(uint64_t next_bytes, size_t rows) const {
  const auto& values = aggregate_storage.strings;
  if (values.size() > (size_t{1} << 18)) return {};
  // A batch can fill most strings if it goes to those that have the least room left for what they hold.
  constexpr uint64_t kShares = 64;
  std::array<uint64_t, kShares + 1> held{}, left{};
  CollectedRoom room;
  for (const auto& string : values) {
    const uint64_t capacity = string.capacity(), free = capacity - string.size();
    const auto share = free * kShares / capacity;
    const bool small = capacity < GroupKeyStorage::kLarge;
    held[share] += small ? 2 * capacity : capacity;
    left[share] += free;
    room.largest = std::max(room.largest, capacity);
    room.merged += string.size() * (small ? 4 : 2);
  }
  // A string can double several times in one batch. In the end it takes less than twice what it holds, so it grows by what it took
  // and twice its part of the batch. A small one leaves as much again behind.
  room.more = 4 * next_bytes + GrowthBytes(rows).value_or(0);
  for (uint64_t share = 0; share <= kShares; ++share) {
    if (left[share] > next_bytes) {
      room.more += share ? std::min(held[share], 2 * next_bytes * kShares / share) : held[share];
      break;
    }
    room.more += held[share];
    next_bytes -= left[share];
  }
  return room;
}

std::optional<size_t> GroupState::GrowthBytes(size_t rows) const {
  if (DistinctWords() || !packed_rows_.empty() || compact_sums_ || !ranges_.empty()) return {};
  size_t bytes = 0;
  const auto add = [&](const auto& array, size_t more) {
    const auto need = array.size() + more;
    if (need <= array.capacity()) return;
    const auto [last, before] = GrowVector(array.capacity(), need);
    bytes += (last + before - array.capacity()) * sizeof(array[0]);
  };
  add(keys_, rows * key_count_);
  add(valid_, rows * key_count_);
  add(hashes_, rows);
  add(accumulators_, rows * aggregate_count_);
  add(decimal_sums_, rows * decimal_count_);
  add(aggregate_storage.numbers, rows * StoredNumbers());
  add(aggregate_storage.strings, rows * StoredTexts());
  if (size() + rows > slots_.size() / 2) bytes += 6 * (size() + rows) * sizeof(slots_[0]);
  size_t texts = 0;
  for (size_t c = 0; c < key_count_; ++c)
    if (InternedGroupKey(plan.keys[c]->type) && !KeyDictionary(c)) ++texts;
  return texts ? bytes + strings.GrowthBytes(rows * texts) : bytes;
}

ArrayGrowth GroupState::GrowthOfPartition(size_t rows, bool tight) const {
  ArrayGrowth growth;
  growth.Add(keys_, rows * key_count_, tight);
  growth.Add(valid_, rows * key_count_, tight);
  growth.Add(accumulators_, rows * aggregate_count_, tight);
  growth.Add(decimal_sums_, rows * decimal_count_, tight);
  growth.Add(aggregate_storage.numbers, rows * StoredNumbers(), false);
  growth.Add(aggregate_storage.strings, rows * StoredTexts(), false);
  size_t texts = 0;
  for (size_t c = 0; c < key_count_; ++c)
    if (InternedGroupKey(plan.keys[c]->type) && !KeyDictionary(c)) ++texts;
  if (texts) growth.more += strings.GrowthBytes(rows * texts);
  return growth;
}

void GroupState::AllowAppending() {
  size_t texts = 0;
  for (const auto& key : plan.keys) {
    if (!InternedGroupKey(key->type)) continue;
    if (key->op != Op::Column || !key->type.has_byte_offsets()) return;
    ++texts;
  }
  append_text_.assign(texts, 0);
  text_added_.assign(texts, 0);
}

std::string_view GroupState::KeyText(size_t c, int64_t lane) const {
  if (const auto* dict = KeyDictionary(c)) return *StringColumnView(*dict).Get(static_cast<uint32_t>(lane));
  return strings.Get(lane);
}

uint64_t GroupState::KeyTextHash(size_t c, int64_t lane) const {
  if (const auto* dict = KeyDictionary(c)) return HashText(*StringColumnView(*dict).Get(static_cast<uint32_t>(lane)));
  return strings.HashOf(lane);
}

void GroupState::AppendCountedGroup(int64_t key, bool valid, uint64_t count) {
  partition_indexed_ = true;
  keys_.push_back(valid ? key : 0);
  valid_.push_back(valid ? 1 : 0);
  accumulators_.resize(accumulators_.size() + aggregate_count_, {.count = count});
}

uint64_t GroupState::KeyHash(size_t id) const {
  const auto key = Key(id);
  const auto valid = Valid(id);
  uint64_t hash = 0;
  for (size_t c = 0; c < key_count_; ++c) {
    const bool text = valid[c] && plan.keys[c]->type.has_byte_offsets();
    hash = HashGroupKey(hash, text ? static_cast<int64_t>(KeyTextHash(c, key[c])) : key[c], valid[c]);
  }
  return hash;
}

void GroupState::ObserveLookups(std::span<const uint32_t> ids, size_t groups, size_t pooled) {
  // A pool this small stays in cache, and every pool starts with new strings
  // only. A state with key ranges came from sorted input, whose ranges merge
  // without a lookup; appending would give that up.
  constexpr size_t kLargePool = 16384;
  if (append_text_.empty() || !merge_certain_ || !ranges_.empty() || strings.size() < kLargePool) return;
  const auto known = sampled_.size();
  sampled_.resize(size());
  for (size_t id = known; id < size(); ++id) sampled_[id] = Sampled(KeyHash(id));
  size_t runs = 0, sampled = 0;
  for (size_t i = 0; i < ids.size(); ++i) {
    const bool run = i == 0 || ids[i] != ids[i - 1];
    runs += run;
    sampled += run && sampled_[ids[i]];
  }
  // Count the strings that are new, not the groups that carry one: a few
  // new values of a column can arrive on every new group. Groups are stored
  // in row order and a column's strings get rising IDs in that order, so a
  // string is new where its ID passes every earlier group's.
  std::array<uint32_t, 64> added{};
  std::array<int64_t, 64> newest;
  newest.fill(static_cast<int64_t>(pooled) - 1);
  const auto texts = std::min(append_text_.size(), added.size());
  for (size_t id = groups; id < size(); ++id) {
    const auto key = Key(id);
    const auto valid = Valid(id);
    for (size_t c = 0, t = 0; c < key_count_ && t < texts; ++c) {
      if (!plan.keys[c]->type.has_byte_offsets()) continue;
      if (valid[c] && key[c] > newest[t]) {
        newest[t] = key[c];
        added[t] += sampled_[id];
      }
      ++t;
    }
  }
  ObserveSample(runs, sampled, std::span(added).first(texts));
}

// A column starts to append when three of four sampled runs brought it a new
// string, and returns to lookups when fewer than half do.
void GroupState::ObserveSample(size_t runs, size_t sampled, std::span<const uint32_t> added) {
  constexpr uint32_t kSampledRuns = 64, kStarvedRuns = 2048;
  window_runs_ += static_cast<uint32_t>(runs);
  sample_runs_ += static_cast<uint32_t>(sampled);
  for (size_t t = 0; t < added.size(); ++t) text_added_[t] += added[t];
  if (sample_runs_ < kSampledRuns) {
    // One run in sixteen has a sampled key. At under half that share, most
    // rows carry a few keys outside the sample, and nothing would show that
    // those rows repeat: each would be appended again, without end. Only
    // lookups remove them. The few sampled runs counted so far say nothing
    // about such an input either, so they are dropped in both modes.
    if (window_runs_ >= kStarvedRuns) {
      std::ranges::fill(append_text_, 0);
      std::ranges::fill(text_added_, 0);
      appending_ = false;
      sample_runs_ = window_runs_ = 0;
    }
    return;
  }
  appending_ = false;
  for (size_t t = 0; t < append_text_.size(); ++t) {
    append_text_[t] = append_text_[t] ? text_added_[t] * 2 >= sample_runs_ : text_added_[t] * 4 >= sample_runs_ * 3;
    appending_ |= append_text_[t] != 0;
    text_added_[t] = 0;
  }
  sample_runs_ = window_runs_ = 0;
}

uint32_t GroupState::FindInterned(std::span<const int64_t> key, std::span<const uint8_t> valid, uint64_t hash,
                                  bool sampled) {
  const auto before = size();
  const auto id = FindOrInsert(key, valid, hash);
  if (size() != before) sampled_.push_back(sampled);
  return id;
}

uint32_t GroupState::AppendGroup(std::span<const int64_t> key, std::span<const uint8_t> valid, uint64_t hash) {
  if (slots_.empty()) Grow();
  const auto id = Append(key, valid, hash);
  sampled_.push_back(0);
  ++unindexed_;
  appended_ = true;
  return id;
}

uint32_t GroupState::Insert(std::span<const int64_t> key, std::span<const uint8_t> valid,
                           uint64_t hash, std::size_t slot) {
  if (size() == std::numeric_limits<uint32_t>::max())
    throw EngineError(ErrorCode::ResourceLimit, "too many groups");
  if ((hashes_.size() - unindexed_ + 1) * 2 > slots_.size()) {
    Grow();
    slot = hash & (slots_.size() - 1);
    while (slots_[slot]) slot = (slot + 1) & (slots_.size() - 1);
  }
  const auto id = Append(key, valid, hash);
  slots_[slot] = id + 1;
  return id;
}

uint32_t GroupState::Append(std::span<const int64_t> key, std::span<const uint8_t> valid, uint64_t hash) {
  if (hashes_.size() == UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "too many groups");
  const auto id = static_cast<uint32_t>(hashes_.size());
  keys_.insert(keys_.end(), key.begin(), key.end());
  valid_.insert(valid_.end(), valid.begin(), valid.end());
  if (aggregate_count_) accumulators_.resize(CheckedSize(std::size_t(id) + 1, aggregate_count_));
  if (decimal_count_) decimal_sums_.resize(CheckedSize(std::size_t(id) + 1, decimal_count_));
  hashes_.push_back(hash);
  return id;
}

// Decimal SUM and AVG keep exactly the same wide sum and non-null count.
bool GroupState::ReuseDecimalColumn(const BoundPlan& accumulating, size_t aggregate) {
  const auto& input = *accumulating.values[aggregate]->left;
  if (input.op != Op::Column) return false;
  for (size_t c = 0; c < aggregate; ++c) {
    const auto& other = *accumulating.values[c];
    if ((other.op != Op::Sum && other.op != Op::Avg) ||
        other.left->op != Op::Column || other.left->column != input.column) continue;
    for (size_t group = 0; group < size(); ++group) {
      auto* accum = accumulators_.data() + group * aggregate_count_;
      accum[aggregate] = accum[c];
      Decimal(group, aggregate) = Decimal(group, c);
    }
    return true;
  }
  return false;
}

void GroupState::AddDecimals(size_t aggregate, const Vector& v, std::span<const uint32_t> ids) {
  const auto aggregates = plan.values.size();
  if (v.kind == Vector::Decimal32 || v.kind == Vector::Decimal64 || v.kind == Vector::Decimal128) {
    std::array<Int128, small_groups> sums{};
    std::array<unsigned, small_groups> counts{};
    auto accumulate = [&]<class T, bool nullable>() {
      const auto* data = v.values + v.offset * sizeof(T);
      for (size_t i = 0; i < ids.size(); ++i) {
        if constexpr (nullable)
          if (!bits::GetBit(v.validity, v.offset + i)) continue;
        const auto id = ids[i];
        T value;
        std::memcpy(&value, data + i * sizeof(T), sizeof(T));
        if constexpr (sizeof(T) == sizeof(Int128)) {
          // A partial can overflow even when later rows cancel it. Move its
          // exact previous value into the wide accumulator and start again.
          Int128 next;
          if (__builtin_add_overflow(sums[id], value, &next)) {
            Decimal(id, aggregate).Add(sums[id]);
            next = value;
          }
          sums[id] = next;
        } else {
          // A 512-row block of signed 32/64-bit lanes fits in 128 bits.
          sums[id] += value;
        }
        ++counts[id];
      }
    };
    auto visit = [&]<class T, bool nullable>() {
      if constexpr (sizeof(T) <= 8) {
        // A block has at most 512 rows. Ten low bits hold its count,
        // leaving a signed 54-bit sum. Check the actual 64-bit inputs
        // before publishing anything; large values use the wide loop below.
        if (ids.size() <= 512) {
          std::array<std::array<uint64_t, small_groups>, 4> partials{};
          std::array<uint64_t, 512 / 64> valid;
          if constexpr (nullable)
            for (size_t i = 0; i < ids.size(); i += 64)
              valid[i / 64] = ValidityMask(v.validity, v.offset + i, static_cast<unsigned>(std::min<size_t>(64, ids.size() - i)));
          const auto* data = v.values + v.offset * sizeof(T);
          uint64_t range = 0;
          auto add = [&](size_t i, size_t stripe) {
            T value;
            std::memcpy(&value, data + i * sizeof(T), sizeof(T));
            const auto bits = static_cast<uint64_t>(value);
            // All ones, or zero for a NULL, which adds nothing then. Any number can stand in its place.
            uint64_t kept = UINT64_MAX;
            if constexpr (nullable) kept = -(valid[i / 64] >> (i % 64) & 1);
            if constexpr (sizeof(T) == 8) range |= (bits + (uint64_t{1} << 44)) & kept;
            partials[stripe][ids[i]] += ((bits << 10) | 1) & kept;
          };
          size_t i = 0;
          for (; i + 4 <= ids.size(); i += 4) {
            add(i, 0);
            add(i + 1, 1);
            add(i + 2, 2);
            add(i + 3, 3);
          }
          for (; i < ids.size(); ++i) add(i, 0);
          // Values in [-2^44, 2^44) produce sums in [-2^53, 2^53).
          if (range < (uint64_t{1} << 45)) {
            for (size_t id = 0; id < size(); ++id) {
              uint64_t packed = 0;
              for (const auto& stripe : partials) packed += stripe[id];
              sums[id] = std::bit_cast<int64_t>(packed) >> 10;
              counts[id] = packed & 1023;
            }
            return;
          }
        }
      }
      accumulate.template operator()<T, nullable>();
    };
    auto visit_lanes = [&]<bool nullable>() {
      if (v.kind == Vector::Decimal128) visit.template operator()<Int128, nullable>();
      else if (v.kind == Vector::Decimal64) visit.template operator()<int64_t, nullable>();
      else visit.template operator()<int32_t, nullable>();
    };
    if (v.validity) visit_lanes.template operator()<true>();
    else visit_lanes.template operator()<false>();
    for (size_t id = 0; id < size(); ++id) {
      auto& count = accumulators_[id * aggregates + aggregate].count;
      if (counts[id] > UINT64_MAX - count) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
      count += counts[id];
      Decimal(id, aggregate).Add(sums[id]);
    }
    return;
  }
  for (size_t i = 0; i < ids.size(); ++i) {
    if (v.validity && !bits::GetBit(v.validity, v.offset + i)) continue;
    if (!++accumulators_[size_t(ids[i]) * aggregates + aggregate].count)
      throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
    Decimal(ids[i], aggregate).Add(ReadLane(v, i));
  }
}

// COUNT(x) of distinct tuples skips those with a null in place of x. COUNT(*)
// takes them all.
size_t CountedKey(const BoundPlan& count) {
  const auto& value = *count.values.front();
  return value.op == Op::Count ? value.left->column : SIZE_MAX;
}

// Strings hash by their text, so that contexts with other intern IDs agree.
uint32_t GroupState::PartitionHash(std::span<const int64_t> keys, std::span<const uint8_t> valid) const {
  uint32_t hash = 0;
  for (size_t c = 0; c < keys.size(); ++c) {
    const auto part = InternedGroupKey(plan.keys[c]->type) && valid[c] ? static_cast<uint32_t>(KeyTextHash(c, keys[c]))
                                                                      : HashNumericGroupKey(keys[c], valid[c]);
    hash ^= part + 0x9e3779b9u + (hash << 6) + (hash >> 2);
  }
  return hash;
}

void GroupState::SamplePrefixes(size_t prefix, size_t step, std::pmr::vector<uint32_t>& hashes) const {
  for (size_t i = 0; i < size(); i += step) {
    if (i >= hashes_.size()) {
      std::array<int64_t, 4> keys;
      std::array<uint8_t, 4> valid;
      PackedLayout(key_count_).Decode(packed_rows_[i - hashes_.size()], std::span(keys).first(prefix),
                                      std::span(valid).first(prefix));
      hashes.push_back(PartitionHash(std::span(keys).first(prefix), std::span(valid).first(prefix)));
      continue;
    }
    hashes.push_back(PartitionHash(Key(i).first(prefix), Valid(i).first(prefix)));
  }
}

void GroupState::Partition(std::size_t begin, std::size_t count, Buckets& buckets, size_t prefix,
                           std::span<const uint32_t> heavy) const {
  const bool strings_in_key = std::ranges::any_of(plan.keys,
      [](const auto& key) { return InternedGroupKey(key->type); });
  const auto width = prefix ? prefix : key_count_;
  // Size each touched bucket once from the mean occupancy before appending
  // its first row. A bucket that grows step by step makes one budgeted
  // allocation per step, in every context, for every destination. A prefix
  // count can have hundreds of destinations and gets no margin.
  auto bucket_for = [&](uint32_t hash) -> auto& {
    auto& bucket = buckets[hash % buckets.size()];
    if (bucket.empty()) {
      const auto mean = size() / buckets.size();
      bucket.reserve(prefix ? mean : mean + mean / 4);
    }
    return bucket;
  };
  const auto end = std::min(begin + count, hashes_.size());
  for (size_t i = begin; i < end; ++i) {
    auto hash = static_cast<uint32_t>(hashes_[i]);
    if (strings_in_key || prefix) {
      hash = PartitionHash(Key(i).first(width), Valid(i).first(width));
      if (std::ranges::binary_search(heavy, hash)) {
        bucket_for(PartitionHash(Key(i), Valid(i))).push_back(static_cast<uint32_t>(i));
        continue;
      }
    } else if (key_count_ == 1) {
      // Keep nearby integer keys together for ordered inputs such as lineitem.
      hash = HashNumericGroupKey(Key(i)[0] >> 8, true);
    }
    auto& bucket = bucket_for(hash);
    bucket.push_back(static_cast<uint32_t>(i));
    // Joined rows can have the same prefix and different distinct suffixes.
    // Source-local intern IDs are sufficient for this adjacent equality check.
    if (prefix) {
      const auto key = Key(i).first(prefix);
      const auto valid = Valid(i).first(prefix);
      while (i + 1 < end &&
             std::equal(key.begin(), key.end(), Key(i + 1).begin()) &&
             std::equal(valid.begin(), valid.end(), Valid(i + 1).begin()))
        bucket.push_back(static_cast<uint32_t>(++i));
    }
  }
  if (begin + count > hashes_.size()) {
    const PackedLayout layout(key_count_);
    const unsigned suffix = prefix ? layout.shifts[prefix - 1] : 0;
    std::array<int64_t, 4> keys;
    std::array<uint8_t, 4> valid;
    for (size_t i = std::max(begin, hashes_.size()); i < begin + count;) {
      const auto word = packed_rows_[i - hashes_.size()];
      layout.Decode(word, std::span(keys).first(key_count_), std::span(valid).first(key_count_));
      if (!prefix) {
        // The hash that the same tuple has where it is not packed.
        uint64_t whole = 0;
        if (strings_in_key) whole = PartitionHash(std::span(keys).first(key_count_), std::span(valid).first(key_count_));
        else for (size_t c = 0; c < key_count_; ++c) whole = HashGroupKey(whole, keys[c], valid[c]);
        bucket_for(static_cast<uint32_t>(whole)).push_back(static_cast<uint32_t>(i++));
        continue;
      }
      const auto hash = PartitionHash(std::span(keys).first(prefix), std::span(valid).first(prefix));
      if (std::ranges::binary_search(heavy, hash)) {
        bucket_for(PartitionHash(std::span(keys).first(key_count_), std::span(valid).first(key_count_)))
            .push_back(static_cast<uint32_t>(i++));
        continue;
      }
      auto& bucket = bucket_for(hash);
      do { bucket.push_back(static_cast<uint32_t>(i++)); }
      while (i < begin + count && (packed_rows_[i - hashes_.size()] >> suffix) == (word >> suffix));
    }
  }
}

void GroupState::Merge(const GroupState& other, std::size_t begin, std::size_t count,
                       std::span<const uint32_t> selected) {
  if (!count) return;
  MaterializeDistinct();
  const bool remap = std::any_of(plan.keys.begin(), plan.keys.end(),
                                 [](const auto& key) { return InternedGroupKey(key->type); });
  // Probe several incoming numeric groups together. A payload ID remains
  // valid if an insertion grows the slot array before the tile is consumed.
  if (key_count_ == 1 && !remap && count >= 64 && other.hashes_.size() == other.size()) {
    std::array<uint32_t, 64> candidates;
    for (size_t first = 0; first < count; first += candidates.size()) {
      const auto n = std::min(count - first, candidates.size());
      auto source = [&](size_t j) { return selected.empty() ? begin + first + j : size_t(selected[first + j]); };
      if (slots_.empty()) {
        std::fill_n(candidates.data(), n, 0);
      } else {
        for (size_t j = 0; j < n; ++j) candidates[j] = static_cast<uint32_t>(other.hashes_[source(j)]);
        ProbeGroupSlots(slots_.data(), static_cast<uint32_t>(slots_.size() - 1), candidates.data(), n);
      }
      for (size_t j = 0; j < n; ++j) {
        const auto i = source(j);
        const auto id = candidates[j] - 1;
        const auto group = candidates[j] && keys_[id] == other.keys_[i] && valid_[id] == other.valid_[i]
            ? id : FindOrInsert(other.Key(i), other.Valid(i), other.hashes_[i]);
        MergeRow(group, other, i);
      }
    }
    return;
  }
  // Low-cardinality UTF-8 keys repeatedly visit the same source intern IDs.
  // Cache the translation only for this source and destination.
  std::array<int64_t, 256> translated;
  if (remap) translated.fill(-1);
  auto remap_strings = [&](std::span<int64_t> key, std::span<const uint8_t> valid) {
    GroupHash hash = 0;
    for (size_t c = 0; c < key_count_; ++c) {
      if (valid[c] && InternedGroupKey(plan.keys[c]->type)) {
        if (KeyDictionary(c) && KeyDictionary(c) == other.KeyDictionary(c)) {
          // Both states share canonical codes for the same dictionary.
        } else if (KeyDictionary(c)) {
          throw EngineError(ErrorCode::Internal, "cannot merge incompatible text key into dictionary-coded group state");
        } else if (other.KeyDictionary(c)) {
          key[c] = strings.Intern(other.KeyText(c, key[c]));
        } else {
          const auto local = static_cast<size_t>(key[c]);
          if (local >= translated.size()) key[c] = strings.Intern(other.strings, local);
          else {
            auto& mapped = translated[local];
            if (mapped < 0) mapped = strings.Intern(other.strings, local);
            key[c] = mapped;
          }
        }
      }
      hash = HashGroupKey(hash, key[c], valid[c]);
    }
    return hash;
  };
  // Starts the loads that interning the string keys of a later row will wait
  // for: first the source pool's entries, then, once those have arrived, the
  // strings' bytes and their slots in this pool.
  constexpr size_t kEntriesAhead = 16, kStringsAhead = 8;
  const auto prefetch = [&](size_t row, bool entries) {
    if (row >= count) return;
    const size_t i = selected.empty() ? begin + row : selected[row];
    if (i >= other.hashes_.size()) return;
    const auto key = other.Key(i);
    const auto valid = other.Valid(i);
    for (size_t c = 0; c < key_count_; ++c) {
      if (!valid[c] || !InternedGroupKey(plan.keys[c]->type) || other.KeyDictionary(c)) continue;
      if (entries) other.strings.PrefetchEntry(static_cast<size_t>(key[c]));
      else strings.PrefetchIntern(other.strings, static_cast<size_t>(key[c]));
    }
  };
  for (std::size_t row = 0; row < count; ++row) {
    const size_t i = selected.empty() ? begin + row : selected[row];
    if (remap) {
      prefetch(row + kEntriesAhead, true);
      prefetch(row + kStringsAhead, false);
    }
    std::array<int64_t, 4> decoded;
    std::array<uint8_t, 4> presence;
    std::span<const int64_t> key;
    std::span<const uint8_t> valid;
    uint64_t hash;
    if (i >= other.hashes_.size()) {
      auto k = std::span(decoded).first(key_count_);
      auto v = std::span(presence).first(key_count_);
      PackedLayout(key_count_).Decode(other.packed_rows_[i - other.hashes_.size()], k, v);
      hash = remap_strings(k, v);
      key = k;
      valid = v;
    } else {
      key = other.Key(i);
      valid = other.Valid(i);
      hash = other.hashes_[i];
      if (remap) {
        scratch.keys.assign(key.begin(), key.end());
        hash = remap_strings(scratch.keys, valid);
        key = scratch.keys;
      }
    }
    const auto id = FindOrInsert(key, valid, hash);
    MergeRow(id, other, i);
  }
}

void GroupState::MapGroups(const GroupState& other, std::span<const uint32_t> rows, std::span<uint32_t> ids) {
  if (size() != hashes_.size() || other.size() != other.hashes_.size())
    throw EngineError(ErrorCode::Internal, "cannot map packed groups");
  // The number of an interned key belongs to the pool of its state.
  const bool translate = std::ranges::any_of(plan.keys, [](const auto& key) { return InternedGroupKey(key->type); });
  std::pmr::vector<int64_t> key(key_count_, resource_);
  for (size_t r = 0; r < rows.size(); ++r) {
    const auto valid = other.Valid(rows[r]);
    if (!translate) {
      ids[r] = FindOrInsert(other.Key(rows[r]), valid, other.hashes_[rows[r]]);
      continue;
    }
    std::ranges::copy(other.Key(rows[r]), key.begin());
    GroupHash hash = 0;
    for (size_t c = 0; c < key_count_; ++c) {
      if (valid[c] && InternedGroupKey(plan.keys[c]->type)) {
        if (KeyDictionary(c) && KeyDictionary(c) == other.KeyDictionary(c)) {
          // Both states share canonical codes for the same dictionary.
        } else if (KeyDictionary(c)) {
          throw EngineError(ErrorCode::Internal, "cannot map incompatible text key into dictionary-coded group state");
        } else {
          key[c] = other.KeyDictionary(c)
              ? strings.Intern(other.KeyText(c, key[c]))
              : strings.Intern(other.strings, static_cast<size_t>(key[c]));
        }
      }
      hash = HashGroupKey(hash, key[c], valid[c]);
    }
    ids[r] = FindOrInsert(key, valid, hash);
  }
}

namespace {
// A string append can copy both operands. A group crossing another boundary also
// carries the bytes it received at the last one. Account for all of them before
// changing any state so a refusal can fall back to the parallel merge.
bool CanMergeOrderedQuantiles(std::span<const GroupContext> groups, std::span<const GroupSlice> slices,
                              size_t quantiles, uint64_t limit) {
  WorkingBound bytes(limit);
  const auto& values = groups.front().state->plan.values;
  for (size_t c = 0; c < values.size(); ++c) {
    if (values[c]->op != Op::Collect) continue;
    uint64_t carried = 0;
    for (size_t i = 1; i < slices.size(); ++i) {
      const auto& prev = slices[i - 1];
      const auto& next = slices[i];
      const auto& a = *groups[prev.source].state;
      const auto& b = *groups[next.source].state;
      if (a.Key(prev.end - 1)[0] != b.Key(next.begin)[0]) {
        carried = 0;
        continue;
      }
      if (prev.end - prev.begin > 1) carried = 0;
      const auto& from = a.accumulators()[(prev.end - 1) * values.size() + c];
      if (from.count) carried += a.aggregate_storage.strings[from.sum].size();
      if (!carried) continue;
      bytes.Add(carried);
      const auto& to = b.accumulators()[next.begin * values.size() + c];
      const auto& strings = b.aggregate_storage.strings;
      if (to.count) bytes.Add(strings[to.sum].size());
      // An all-null partial needs a slot. Allow one per column and boundary
      // so the merge never relocates the whole string vector under the lock.
      else if ((strings.capacity() - strings.size()) / quantiles < slices.size() - 1) return false;
      if (bytes.bytes() >= limit) return false;
    }
  }
  return true;
}
}  // namespace

bool MergeOrderedGroups(std::span<GroupContext> groups, size_t max_slices, uint64_t max_copy_bytes,
                        std::pmr::vector<GroupSlice>& slices) {
  slices.clear();
  if (groups.empty()) return true;
  size_t quantiles = 0;
  for (const auto& expr : groups.front().state->plan.values) {
    if (!ExtendedAggregate(*expr)) continue;
    if (expr->op != Op::Collect || expr->left->type.is_nested() || expr->left->type.has_byte_offsets()) return false;
    ++quantiles;
  }
  for (const auto& group : groups)
    if (group.state->OrderedKeys().size() != group.state->size()) return false;
  auto* resource = slices.get_allocator().resource();
  struct Cursor { size_t source, begin; int64_t key; };
  std::pmr::vector<Cursor> cursors(resource);
  for (size_t i = 0; i < groups.size(); ++i) {
    const auto keys = groups[i].state->OrderedKeys();
    if (!keys.empty()) cursors.push_back({i, 0, keys.front()});
  }
  const auto later = [](const Cursor& a, const Cursor& b) { return a.key > b.key; };
  std::make_heap(cursors.begin(), cursors.end(), later);
  while (!cursors.empty()) {
    if (slices.size() == max_slices) return false;
    std::pop_heap(cursors.begin(), cursors.end(), later);
    const auto cursor = cursors.back();
    cursors.pop_back();
    const auto keys = groups[cursor.source].state->OrderedKeys();
    const size_t end = cursors.empty() ? keys.size() :
        std::upper_bound(keys.begin() + cursor.begin, keys.end(), cursors.front().key) - keys.begin();
    slices.push_back({cursor.source, cursor.begin, end});
    if (end < keys.size()) {
      cursors.push_back({cursor.source, end, keys[end]});
      std::push_heap(cursors.begin(), cursors.end(), later);
    }
  }
  if (quantiles && !CanMergeOrderedQuantiles(groups, slices, quantiles, max_copy_bytes)) return false;
  // Adjacent slices can share exactly their boundary key. Fold left to
  // right so a key split across three or more contexts is emitted once.
  for (size_t i = 1; i < slices.size(); ++i) {
    auto& prev = slices[i - 1];
    const auto& next = slices[i];
    auto& a = *groups[prev.source].state;
    auto& b = *groups[next.source].state;
    if (a.Key(prev.end - 1)[0] == b.Key(next.begin)[0])
      b.MergeRow(next.begin, a, --prev.end);
  }
  std::erase_if(slices, [](const auto& slice) { return slice.begin == slice.end; });
  return true;
}

void GroupState::MergeRow(size_t id, const GroupState& other, size_t i) {
  if (compact_sums_ && other.compact_sums_) {
    auto& target = accumulators_[id];
    if (other.accumulators_[i].count > UINT64_MAX - target.count)
      throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
    int64_t sum;
    if (!__builtin_add_overflow(OrderedSum(id), other.OrderedSum(i), &sum)) {
      target.sum = static_cast<uint64_t>(sum);
      target.count += other.accumulators_[i].count;
      return;
    }
  }
  ExpandOrderedSums();
  if (other.compact_sums_) {
    auto& n = accumulators_[id].count;
    if (other.accumulators_[i].count > UINT64_MAX - n)
      throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
    n += other.accumulators_[i].count;
    Decimal(id, 0).Add(other.OrderedSum(i));
    return;
  }
  for (std::size_t c = 0; c < aggregate_count_; ++c) {
    auto& target = accumulators_[std::size_t(id) * aggregate_count_ + c];
    const auto& source = other.accumulators_[i * aggregate_count_ + c];
    const auto& expr = *plan.values[c];
    if (ExtendedAggregate(expr)) {
      MergeExtended(expr, target, WideAggregate(expr) ? &Decimal(id, c) : nullptr, aggregate_storage, source,
                    WideAggregate(expr) ? &other.Decimal(i, c) : nullptr, other.aggregate_storage, &kept_strings);
      continue;
    }
    if (expr.exact_sum) {
      MergeExact(target, source);
      continue;
    }
    target.sum += source.sum;
    if (decimal_count_ && decimal_indices_[c] != SIZE_MAX) {
      if (source.count > UINT64_MAX - target.count)
        throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
      Decimal(id, c).Merge(other.Decimal(i, c));
    }
    target.count += source.count;
  }
}

// Frames contain canonical key bytes followed by unfinalized accumulators. A
// length prefix separates the key so repartition never needs to interpret the
// payload. Intern IDs and extrema indices are meaningful only in their arena.
namespace {
// A null destination measures the record before its final buffer is allocated.
struct Record {
  std::byte* data;
  uint8_t offset_width;
  size_t size = 0;

  void Append(std::span<const std::byte> bytes) {
    if (data && !bytes.empty()) std::memcpy(data + size, bytes.data(), bytes.size());
    size += bytes.size();
  }
  template<class T> void Put(const T& value) { Append(std::as_bytes(std::span(&value, 1))); }
  void PutInteger(bool valid, int64_t value) {
    if (!valid) Put(uint8_t{0});
    else if (std::in_range<int32_t>(value)) {
      Put(uint8_t{1});
      Put(static_cast<int32_t>(value));
    } else {
      Put(uint8_t{2});
      Put(value);
    }
  }
  void PutText(std::string_view text) {
    if (offset_width == 8) Put(static_cast<uint64_t>(text.size()));
    else Put(static_cast<uint32_t>(text.size()));
    Append(std::as_bytes(std::span(text)));
  }
};
[[noreturn]] void ShortRecord() {
  throw EngineError(ErrorCode::IO, "short grouped spill record");
}
template<class T> T Take(std::string_view& record) {
  if (record.size() < sizeof(T)) [[unlikely]] ShortRecord();
  T value;
  std::memcpy(&value, record.data(), sizeof(T));
  record.remove_prefix(sizeof(T));
  return value;
}
std::string_view TakeText(std::string_view& record, uint8_t width) {
  const auto n = width == 8 ? Take<uint64_t>(record) : Take<uint32_t>(record);
  if (n > record.size()) throw EngineError(ErrorCode::IO, "short grouped spill field");
  const auto result = record.substr(0, n);
  record.remove_prefix(n);
  return result;
}

// A group with few input rows usually needs only a small count and a
// signed total per reduction. The key is unchanged, so short and full
// records partition together. Every full accumulator takes at least 16
// bytes, so the payload length unambiguously identifies the short form.
size_t ShortPartialBytes(const BoundPlan& plan) {
  size_t bytes = 0;
  for (const auto& expr : plan.values) {
    if (expr->op == Op::Count || expr->op == Op::CountRows) {
      bytes += sizeof(uint32_t);
    } else if ((expr->op == Op::Sum || expr->op == Op::Avg) && !expr->left->type.is_floating()) {
      bytes += sizeof(uint32_t) + sizeof(int32_t);
    } else {
      return 0;
    }
  }
  return bytes;
}

// Try the whole payload. If any lane is too large the caller writes the
// longer form from the same position, overwriting any fields already put.
bool PutShortPartial(Record& record, const GroupState& group, size_t row, std::span<const Accumulator> accs) {
  auto out = record;
  for (size_t c = 0; c < accs.size(); ++c) {
    const auto& acc = accs[c];
    const auto& expr = *group.plan.values[c];
    if (expr.exact_sum) {
      const auto value = static_cast<int32_t>(acc.sum);
      if (ExactTotal(acc) != value) return false;
      out.Put(static_cast<uint32_t>(acc.count & 1));
      out.Put(value);
      continue;
    }
    if (acc.count > UINT32_MAX) return false;
    out.Put(static_cast<uint32_t>(acc.count));
    if (expr.op == Op::Count || expr.op == Op::CountRows) continue;
    bool wide = WideAggregate(expr);
    if (group.compact_sums()) wide = false;
    if (wide) {
      const auto& sum = group.Decimal(row, c);
      const auto value = static_cast<int32_t>(sum.low);
      if (sum.low != static_cast<UInt128>(value) || sum.high != (value < 0 ? ~UInt128{0} : 0)) return false;
      out.Put(value);
    } else {
      const auto value = static_cast<int32_t>(acc.sum);
      if (acc.sum != static_cast<uint64_t>(value)) return false;
      out.Put(value);
    }
  }
  record = out;
  return true;
}

void PutPartial(Record& record, const GroupState& group, size_t row, bool try_short, Accumulator dense = {}) {
  const auto n = group.plan.values.size();
  if (!n) return;
  // A dense bitmap supplies its single count without an accumulator array.
  const auto accs = group.accumulators().empty() ? std::span<const Accumulator>(&dense, 1)
                                                 : group.accumulators().subspan(row * n, n);
  if (try_short && PutShortPartial(record, group, row, accs)) return;
  for (size_t c = 0; c < accs.size(); ++c) {
    const auto& acc = accs[c];
    const auto& expr = *group.plan.values[c];
    record.Put(acc);
    if (IsVariance(expr.op) && acc.count) record.Put(group.aggregate_storage.numbers[acc.sum].moments);
    if (acc.count > kInlineAverageRows && NarrowAverage(expr))
      record.Put(group.aggregate_storage.numbers[acc.sum].total);
    if ((expr.type.has_byte_offsets() || expr.type.is_nested()) && acc.count)
      record.PutText(group.aggregate_storage.strings[acc.sum]);
    if (WideAggregate(expr)) {
      if (group.compact_sums()) {
        DecimalSum sum;
        sum.Add(group.OrderedSum(row));
        record.Put(sum);
        continue;
      }
      record.Put(group.Decimal(row, c));
    }
  }
}

// Preserve an odd payload length even for byte operands. Both partial
// encodings occupy a multiple of four bytes.
size_t OperandBytes(Type type) {
  return std::max<size_t>(2, type.integer_bits() / 8);
}

size_t SingleRowBytes(const BoundPlan& plan) {
  if (!NumericPartitions::Supports(plan)) return 0;
  size_t n = 1;
  for (const auto& expr : plan.values)
    if (expr->op == Op::Sum || expr->op == Op::Avg) n += OperandBytes(expr->left->type);
  return n;
}

size_t NumericFrameBytes(const BoundPlan& plan, size_t rows) {
  // PutInteger always fits a signed 32-bit key or a smaller integer
  // in five bytes. A UInt32 can need the full signed 64-bit encoding.
  size_t key_bytes = 4;
  for (const auto& key : plan.keys)
    key_bytes += key->type.integer_bits() == 64 || key->type == Type::UInt32 ? 9 : 5;
  // Even a short frame must admit one full partial from an initial table.
  size_t full = key_bytes + plan.values.size() * sizeof(Accumulator);
  for (const auto& expr : plan.values) {
    if (WideAggregate(*expr)) full += sizeof(DecimalSum);
    if (NarrowAverage(*expr)) full += sizeof(Int128);
  }
  const auto bytes = std::max(full, rows * (key_bytes + SingleRowBytes(plan)));
  return (bytes + 3) & ~size_t{3};  // the int32 offsets follow the records
}

Int128 TakeOperand(std::string_view& record, Type type) {
  if (type == Type::UInt64) return Take<uint64_t>(record);
  if (type == Type::Int64) return Take<int64_t>(record);
  if (type == Type::UInt32) return Take<uint32_t>(record);
  if (type == Type::Int32) return Take<int32_t>(record);
  if (type.is_unsigned_integer()) return Take<uint16_t>(record);
  return Take<int16_t>(record);
}

template<bool single = false>
void MergeShortPartial(GroupState& group, size_t id, std::string_view record) {
  const auto& values = group.plan.values;
  auto accs = group.accumulators().subspan(id * values.size(), values.size());
  const auto counts = single ? Take<uint8_t>(record) : 0;
  for (size_t c = 0; c < values.size(); ++c) {
    auto& acc = accs[c];
    const auto count = single ? (counts >> c) & 1u : Take<uint32_t>(record);
    const auto& expr = *values[c];
    if (expr.op == Op::Sum || expr.op == Op::Avg) {
      const auto value = single ? TakeOperand(record, expr.left->type) : Take<int32_t>(record);
      if (WideAggregate(expr)) {
        if (expr.op == Op::Sum && count > UINT64_MAX - acc.count)
          throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
        group.Decimal(id, c).Add(value);
      } else if (expr.op == Op::Avg) {
        AddNarrowAverage(acc, group.aggregate_storage, expr.left->type, value, count);
        continue;
      } else if (expr.exact_sum) {
        AddExact(acc, value, count != 0);
        continue;
      } else {
        acc.sum += static_cast<uint64_t>(value);
      }
    }
    acc.count += count;
  }
}
}  // namespace

NumericPartitionTestHooks& NumericPartitionHooks() {
  static NumericPartitionTestHooks hooks;
  return hooks;
}

std::atomic<uint64_t>& LargestTextBatch() {
  static std::atomic<uint64_t> bytes{uint64_t{6} << 30};
  return bytes;
}

std::atomic<size_t>& ParallelSpillFrames() {
  static std::atomic<size_t> frames{0};
  return frames;
}

PrepareMergeTestHooks& PrepareMergeHooks() {
  static PrepareMergeTestHooks hooks;
  return hooks;
}

std::function<void()>& AfterCollecting() {
  static std::function<void()> hook;
  return hook;
}

bool NumericPartitions::Supports(const BoundPlan& plan) {
  if (plan.keys.empty() || plan.keys.size() > max_keys || plan.values.size() > max_values ||
      !ShortPartialBytes(plan)) return false;
  auto integer = [](const auto& column) { return column->op == Op::Column && column->type.integer_bits(); };
  return std::ranges::all_of(plan.keys, integer) && std::ranges::all_of(plan.values, [&](const auto& expr) {
    return expr->op == Op::CountRows || integer(expr->left);
  });
}

NumericPartitions::NumericPartitions(std::pmr::memory_resource* resource, std::shared_ptr<QueryBudget> budget,
                                     const BoundPlan& plan, size_t count)
    : partitions(resource), budget_(std::move(budget)), plan_(plan),
      max_rows_([] {
        const size_t override_rows = NumericPartitionHooks().max_rows.load(std::memory_order_relaxed);
        return override_rows ? override_rows : default_max_rows;
      }()),
      capacity_(NumericFrameBytes(plan, max_rows_)) {
  if (!count || !Supports(plan)) throw EngineError(ErrorCode::Internal, "invalid numeric partition layout");
  partitions.reserve(count);
  for (size_t i = 0; i < count; ++i) partitions.emplace_back(resource);
}

void NumericPartitions::Seal(Partition& part) {
  if (!part.rows) return;
  const auto storage = std::move(part.storage).Freeze();
  Column column{storage.Slice(0, part.bytes), {}, 0, 0, storage.Slice(capacity_, (part.rows + 1) * sizeof(int32_t))};
  part.frames.push_back(MakeSinkBatch(budget_, GroupState::SpillSchema(plan_), part.rows, {&column, 1}));
  part.data = nullptr;
  part.bytes = part.rows = 0;
}

void NumericPartitions::Add(std::string_view key, std::span<const std::byte> record) {
  // Match PartitionPartials at level zero, including null and narrow keys.
  auto& part = partitions[HashText(key) % partitions.size()];
  if (record.size() > capacity_) throw EngineError(ErrorCode::Internal, "oversized numeric partial");
  if (part.bytes + record.size() > capacity_ || part.rows == max_rows_) Seal(part);
  if (!part.rows) {
    part.storage = MutableBuffer::Allocate(budget_, FrameBytes());
    part.data = part.storage.data();
  }
  auto* data = part.data;
  auto* offsets = reinterpret_cast<int32_t*>(data + capacity_);
  if (!part.rows) offsets[0] = 0;
  std::memcpy(data + part.bytes, record.data(), record.size());
  part.bytes += record.size();
  offsets[++part.rows] = static_cast<int32_t>(part.bytes);
}

void NumericPartitions::Append(const Batch& partials) {
  const StringColumnView records(Columns(partials)[0]);
  for (size_t i = 0; i < partials.num_rows(); ++i) {
    auto record = records.Get(i).value();
    const auto bytes = std::as_bytes(std::span(record));
    Add(TakeText(record, 4), bytes);
  }
}

void NumericPartitions::Append(std::span<const Column> input, uint64_t begin, uint64_t count, Selection selection) {
  const size_t rows = selection ? selection->size() : count;
  if (!rows) return;
  std::array<Vector, max_keys> keys;
  std::array<Vector, max_values> values;
  std::array<size_t, max_values> widths{};
  auto column = [&](const BoundExpr& expr) { return ColumnVector(expr.type, input[expr.column], begin); };
  for (size_t c = 0; c < plan_.keys.size(); ++c) keys[c] = column(*plan_.keys[c]);
  for (size_t c = 0; c < plan_.values.size(); ++c) {
    const auto& expr = *plan_.values[c];
    if (expr.op == Op::CountRows) continue;
    values[c] = column(*expr.left);
    if (expr.op != Op::Count) widths[c] = OperandBytes(expr.left->type);
  }

  // One bit per reduction is its non-null count. Sums are just the
  // original operands, sign- or zero-extended to at least two bytes.
  std::byte bytes[4 + max_keys * 9 + 1 + max_values * 8];
  for (size_t i = 0; i < rows; ++i) {
    const auto row = selection ? (*selection)[i] : i;
    Record record{bytes, 4, 4};
    for (size_t c = 0; c < plan_.keys.size(); ++c) {
      const bool valid = IsValid(keys[c], row);
      record.PutInteger(valid, valid ? static_cast<int64_t>(ReadLane(keys[c], row)) : 0);
    }
    const auto length = static_cast<uint32_t>(record.size - 4);
    std::memcpy(bytes, &length, 4);
    uint8_t counts = 0;
    const auto mask = record.size++;
    for (size_t c = 0; c < plan_.values.size(); ++c) {
      const bool valid = IsValid(values[c], row);
      counts |= uint8_t(valid) << c;
      const auto width = widths[c];
      if (!width) continue;
      const auto value = valid ? ReadLane(values[c], row) : 0;
      if (width == 8) record.Put(static_cast<uint64_t>(value));
      else if (width == 4) record.Put(static_cast<uint32_t>(value));
      else record.Put(static_cast<uint16_t>(value));
    }
    bytes[mask] = std::byte{counts};
    Add({reinterpret_cast<const char*>(bytes + 4), length}, {bytes, record.size});
  }
}

uint64_t NumericPartitions::GrowthBytes(uint64_t rows) const {
  // A partition takes a new frame with the first row that the last one has no place for. Most take one if the rows go to
  // those with the least room.
  std::array<uint32_t, 128> room;
  assert(partitions.size() <= room.size());
  const auto end = std::ranges::transform(partitions, room.begin(), [&](const auto& part) {
    return part.rows ? static_cast<uint32_t>(max_rows_ - part.rows) : 0;
  }).out;
  std::sort(room.begin(), end);
  uint64_t frames = 0;
  for (auto left = room.begin(); left != end && *left < rows; ++left, ++frames) rows -= *left + 1;
  frames += (rows + max_rows_ - 1) / max_rows_;
  return frames * FrameBytes();
}

void NumericPartitions::Finish() {
  for (auto& part : partitions) Seal(part);
}

const Schema& GroupState::SpillSchema(const BoundPlan& plan) {
  const auto large = [](const auto& e) {
    return e->type.offset_width() == 8 || e->type.is_nested() ||
           (IsDistinctAggregate(e->op) && e->left->type.offset_width() == 8);
  };
  if (std::ranges::any_of(plan.keys, large) || std::ranges::any_of(plan.values, large))
    return MadeOnce([] { return Schema{{{"partial", Type::LargeBinary(), false, {}}}, {}}; });
  return MadeOnce([] { return Schema{{{"partial", Type::Binary(), false, {}}}, {}}; });
}

size_t GroupState::SpillExtent() const {
  if (!distinct_bits_.empty()) return distinct_bits_.size() * 64 + null_group_;
  return size();
}

Batch GroupState::EncodePartials(const std::shared_ptr<QueryBudget>& budget, const Schema& frame_schema, size_t& position,
                                 size_t max_rows, size_t byte_target, size_t prefix) const {
  CountReader reader(*this);
  const auto short_bytes = ShortPartialBytes(plan);
  const auto width = frame_schema.fields.front().type.offset_width();
  auto encode = [&](size_t row, std::byte* destination) -> size_t {
    Record record{destination, width};
    std::span<const int64_t> keys;
    std::span<const uint8_t> valid;
    Accumulator dense;
    std::array<int64_t, 4> decoded;
    std::array<uint8_t, 4> presence;
    if (!distinct_bits_.empty()) {
      const bool is_null = row == distinct_bits_.size() * 64;
      if (!is_null && !(distinct_bits_[row / 64] & (uint64_t{1} << (row % 64)))) return 0;
      decoded[0] = is_null ? 0 : static_cast<int64_t>(uint64_t(distinct_base_) + row);
      presence[0] = !is_null;
      keys = std::span(decoded).first(1);
      valid = std::span(presence).first(1);
      if (!dense_counts_.empty()) dense.count = is_null ? null_count_ : reader.Get(row);
    } else if (compact_sums_) {
      keys = Key(row);
    } else if (!partition_indexed_ && row >= hashes_.size()) {
      auto k = std::span(decoded).first(key_count_);
      auto v = std::span(presence).first(key_count_);
      PackedLayout(key_count_).Decode(packed_rows_[row - hashes_.size()], k, v);
      keys = k;
      valid = v;
    } else
    {
      keys = Key(row);
      valid = Valid(row);
    }
    if (width == 8) record.Put(uint64_t{0});
    else record.Put(uint32_t{0});
    for (size_t c = 0; c < (prefix ? prefix : key_count_); ++c) {
      const bool present = valid.empty() || valid[c];
      if (present && InternedGroupKey(plan.keys[c]->type)) {
        record.Put(uint8_t{1});
        record.PutText(KeyText(c, keys[c]));
      } else record.PutInteger(present, keys[c]);
    }
    if (destination) {
      Record header{destination, width};
      if (width == 8) header.Put(static_cast<uint64_t>(record.size - width));
      else header.Put(static_cast<uint32_t>(record.size - width));
    }
    PutPartial(record, *this, row, short_bytes != 0, dense);
    return record.size;
  };

  // Give an oversized row its own frame. The partition writer can forward
  // it intact, keeping just the arena and the serialized payload live.
  auto frame = [&]<class Offset>() {
    std::pmr::vector<Offset> offsets(1, 0, resource_);
    const auto begin = position;
    const auto end = std::min(SpillExtent(), begin + max_rows);
    for (; position < end; ++position) {
      const auto bytes = encode(position, nullptr);
      if (!bytes) continue;
      const size_t used = offsets.back();
      if (used && (used >= byte_target || bytes > byte_target - used)) break;
      if (bytes > std::numeric_limits<Offset>::max() - used)
        throw EngineError(ErrorCode::ResourceLimit, "group spill record exceeds binary offset range");
      offsets.push_back(static_cast<Offset>(used + bytes));
    }
    auto data = MutableBuffer::Allocate(budget, offsets.back());
    if (data.size()) {
      auto* out = data.data();
      for (size_t row = begin; row < position; ++row) out += encode(row, out);
    }
    Column column{std::move(data).Freeze(), {}, 0, 0, Buffer::Copy(budget, std::as_bytes(std::span(offsets))), width};
    return MakeSinkBatch(budget, frame_schema, offsets.size() - 1, {&column, 1});
  };
  return width == 8 ? frame.template operator()<int64_t>() : frame.template operator()<int32_t>();
}

// Writes the partial of one group, or only counts its bytes without a destination.
size_t GroupState::EncodePartial(size_t row, std::byte* destination, uint8_t width, bool brief) const {
  Record record{destination, width};
  std::span<const int64_t> keys;
  std::span<const uint8_t> valid;
  std::array<int64_t, 4> decoded;
  std::array<uint8_t, 4> presence;
  if (compact_sums_) {
    keys = Key(row);
  } else if (!partition_indexed_ && row >= hashes_.size()) {
    auto k = std::span(decoded).first(key_count_);
    auto v = std::span(presence).first(key_count_);
    PackedLayout(key_count_).Decode(packed_rows_[row - hashes_.size()], k, v);
    keys = k;
    valid = v;
  } else
  {
    keys = Key(row);
    valid = Valid(row);
  }
  if (width == 8) record.Put(uint64_t{0});
  else record.Put(uint32_t{0});
  for (size_t c = 0; c < key_count_; ++c) {
    const bool present = valid.empty() || valid[c];
    if (present && InternedGroupKey(plan.keys[c]->type)) {
      record.Put(uint8_t{1});
      record.PutText(KeyText(c, keys[c]));
    } else record.PutInteger(present, keys[c]);
  }
  if (destination) {
    Record header{destination, width};
    if (width == 8) header.Put(static_cast<uint64_t>(record.size - width));
    else header.Put(static_cast<uint32_t>(record.size - width));
  }
  PutPartial(record, *this, row, brief);
  return record.size;
}

size_t GroupState::FitPartials(size_t begin, size_t end, size_t max_bytes) const {
  const auto width = SpillSchema(plan).fields.front().type.offset_width();
  const bool brief = ShortPartialBytes(plan) != 0;
  auto row = begin;
  for (size_t bytes = 0; row < end; ++row) {
    bytes += EncodePartial(row, nullptr, width, brief);
    if (bytes > max_bytes && row != begin) break;
  }
  return row;
}

Batch GroupState::EncodeSelectedPartials(const std::shared_ptr<QueryBudget>& budget, const Schema& frame_schema,
                                         std::span<const uint32_t> rows) const {
  const bool brief = ShortPartialBytes(plan) != 0;
  const auto width = frame_schema.fields.front().type.offset_width();
  auto frame = [&]<class Offset>() {
    auto offsets_buf = MutableBuffer::Allocate(budget, CheckedSize(rows.size() + 1, sizeof(Offset)));
    auto* offsets = reinterpret_cast<Offset*>(offsets_buf.data());
    offsets[0] = 0;
    size_t used = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
      const auto bytes = EncodePartial(rows[i], nullptr, width, brief);
      if (bytes > std::numeric_limits<Offset>::max() - used)
        throw EngineError(ErrorCode::ResourceLimit, "group partial record exceeds binary offset range");
      used += bytes;
      offsets[i + 1] = static_cast<Offset>(used);
    }
    auto data = MutableBuffer::Allocate(budget, used);
    if (data.size()) {
      auto* out = data.data();
      for (uint32_t row : rows) out += EncodePartial(row, out, width, brief);
    }
    Column column{std::move(data).Freeze(), {}, 0, 0, std::move(offsets_buf).Freeze(), width};
    return MakeSinkBatch(budget, frame_schema, rows.size(), {&column, 1});
  };
  return width == 8 ? frame.template operator()<int64_t>() : frame.template operator()<int32_t>();
}

void GroupState::ReadKeys(size_t id, std::span<int64_t> keys, std::span<uint8_t> valid) const {
  if (id >= hashes_.size()) return PackedLayout(key_count_).Decode(packed_rows_[id - hashes_.size()], keys, valid);
  std::ranges::copy(Key(id), keys.begin());
  std::ranges::copy(Valid(id), valid.begin());
}

uint64_t GroupState::RadixKeyHash(size_t id, size_t first_keys) const {
  std::array<int64_t, 4> decoded;
  std::array<uint8_t, 4> presence;
  std::span<const int64_t> key;
  std::span<const uint8_t> valid;
  if (!partition_indexed_ && !compact_sums_ && id >= hashes_.size()) {
    auto k = std::span(decoded).first(key_count_);
    auto v = std::span(presence).first(key_count_);
    PackedLayout(key_count_).Decode(packed_rows_[id - hashes_.size()], k, v);
    key = k;
    valid = v;
  } else
  {
    key = Key(id);
    if (!compact_sums_) valid = Valid(id);
  }
  uint64_t h = 0;
  for (size_t c = 0; c < std::min<size_t>(key_count_, first_keys); ++c) {
    const bool present = valid.empty() || valid[c] != 0;
    uint64_t lane = 0x9e3779b97f4a7c15ULL;
    if (present) {
      if (InternedGroupKey(plan.keys[c]->type) && !KeyDictionary(c)) lane = KeyTextHash(c, key[c]);
      else lane = RadixNumericLaneHash(key[c], true);
    }
    h = RadixStepHash(h, lane);
  }
  return MixRadixHash64(h);
}

uint64_t DifferentGroups(std::span<const GroupState* const> states, uint64_t room, std::pmr::memory_resource* resource,
                         const std::function<bool()>& stop) {
  uint64_t sum = 0, most = 0;
  for (const auto* state : states) sum += state->size(), most = std::max<uint64_t>(most, state->size());
  // There is room for twice as many keys as should come.
  const auto wanted = std::min<uint64_t>(1 << 18, room / (2 * sizeof(uint64_t)));
  if (wanted < 1024) return sum;
  std::pmr::vector<uint64_t> sample(resource);
  try {
    sample.reserve(std::min(sum, 2 * wanted));
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return sum;
  }
  const int shift = std::bit_width(sum / wanted);  // One key in so many powers of two.
  for (const auto* state : states) {
    for (size_t id = 0; id < state->size(); ++id) {
      if (id % 65536 == 0 && stop()) return sum;
      const auto hash = state->RadixKeyHash(id);  // The same in each state, also for texts and wide decimals.
      if (shift && hash >> (64 - shift)) continue;
      if (sample.size() == sample.capacity()) return sum;
      sample.push_back(hash);
    }
  }
  std::ranges::sort(sample);
  const auto found = static_cast<double>(std::ranges::unique(sample).begin() - sample.begin());
  // The error is that of a random count, and four times as much is as good as never exceeded.
  const auto high = shift ? (found + 4 * std::sqrt(found) + 16) * std::exp2(shift) : found;
  return std::clamp(static_cast<uint64_t>(high), most, sum);
}

void GroupState::MapKeysWithSwiss(SwissTable& table, swiss_util::TempVectorStack& temp,
                                  std::span<const int64_t> keys, std::span<const uint8_t> valid,
                                  std::span<const uint32_t> hashes, std::span<uint32_t> ids) {
  if (hashes.empty()) return;
  partition_indexed_ = true;
  struct Input {
    GroupState& groups;
    KeyRows rows;
  };
  static const SwissTable::EqualImpl equal = [](int count, const uint16_t* selected,
      const uint32_t* gids, uint32_t* mismatches, uint16_t* output, void* context) {
    const auto& [groups, rows] = *static_cast<const Input*>(context);
    // The table has identified the candidate groups. For a large key
    // array, start their scattered loads together before comparing rows.
    constexpr size_t kLargeKeyBytes = 128 << 10;
    if (count >= 32 && groups.key_count_ > 1 && groups.keys_.size() >= kLargeKeyBytes / sizeof(int64_t)) {
      for (int i = 0; i < count; ++i) {
        const auto offset = groups.key_count_ * gids[selected ? selected[i] : i];
        __builtin_prefetch(groups.keys_.data() + offset);
        __builtin_prefetch(groups.valid_.data() + offset);
      }
    }
    *mismatches = DifferentKeys(groups.key_count_, count, selected, gids, rows, {groups.keys_.data(), groups.valid_.data()}, output);
  };
  static const SwissTable::AppendImpl append = [](int count, const uint16_t* selected, void* context) {
    if (!count) return;
    auto& [groups, rows] = *static_cast<Input*>(context);
    const auto size = AppendKeys(groups.key_count_, count, selected, rows, groups.keys_, groups.valid_);
    groups.accumulators_.resize(CheckedSize(size, groups.aggregate_count_));
    if (groups.decimal_count_)
      groups.decimal_sums_.resize(CheckedSize(size, groups.decimal_count_));
  };

  for (size_t begin = 0; begin < hashes.size(); begin += SwissTable::kMiniBatchLength) {
    const auto count = std::min<size_t>(SwissTable::kMiniBatchLength, hashes.size() - begin);
    Input input{*this, {keys.data() + begin * key_count_, valid.data() + begin * key_count_}};
    const SwissTable::OneKey one{input.rows.keys, input.rows.valid, keys_.data(), valid_.data()};
    table.map(static_cast<int>(count), hashes.data() + begin, ids.data() + begin, &temp, equal, append, &input,
              key_count_ == 1 ? &one : nullptr);
  }
}

void GroupState::FindGroups(const SwissTable& table, swiss_util::TempVectorStack& temp, const GroupState& source,
                            std::span<const uint32_t> ids, std::span<const uint32_t> hashes, std::span<uint8_t> found) const {
  constexpr size_t kBatch = 256;
  struct Input {
    const GroupState& groups;
    KeyRows rows;
  };
  static const SwissTable::EqualImpl equal = [](int count, const uint16_t* selected, const uint32_t* gids, uint32_t* mismatches,
                                                uint16_t* output, void* context) {
    const auto& [groups, rows] = *static_cast<const Input*>(context);
    *mismatches = DifferentKeys(groups.key_count_, count, selected, gids, rows, {groups.keys_.data(), groups.valid_.data()}, output);
  };
  std::pmr::vector<int64_t> keys(kBatch * key_count_, resource_);
  std::pmr::vector<uint8_t> valid(kBatch * key_count_, resource_);
  // The number of the latest text of each key there and here. Many groups in a row share a text.
  std::pmr::vector<int64_t> theirs(key_count_, -1, resource_), ours(key_count_, -1, resource_);
  for (size_t first = 0; first < ids.size(); first += kBatch) {
    const auto count = static_cast<int>(std::min(kBatch, ids.size() - first));
    for (int i = 0; i < count; ++i) {
      const auto key = source.Key(ids[first + i]);
      std::ranges::copy(source.Valid(ids[first + i]), valid.begin() + i * static_cast<std::ptrdiff_t>(key_count_));
      for (size_t c = 0; c < key_count_; ++c) {
        auto lane = key[c];
        if (InternedGroupKey(plan.keys[c]->type) && !KeyDictionary(c) && source.Valid(ids[first + i])[c]) {
          if (theirs[c] != lane) ours[c] = strings.Find(source.strings.Get(lane), source.strings.HashOf(lane)), theirs[c] = lane;
          lane = ours[c];  // No key here has -1.
        }
        keys[i * key_count_ + c] = lane;
      }
    }
    std::array<uint8_t, kBatch / 8> matches;
    std::array<uint8_t, kBatch> slots;
    std::array<uint32_t, kBatch> groups;
    Input input{*this, {keys.data(), valid.data()}};
    table.prefetch_blocks(count, hashes.data() + first);
    table.early_filter(count, hashes.data() + first, matches.data(), slots.data());
    table.find(count, hashes.data() + first, matches.data(), slots.data(), groups.data(), &temp, equal, &input);
    for (int i = 0; i < count; ++i) found[ids[first + i]] = matches[i / 8] >> (i % 8) & 1;
  }
}

size_t GroupState::MoveGroups(std::span<const uint8_t> marked, size_t begin, size_t end, size_t kept) {
  assert(partition_indexed_ && !aggregate_count_ && marked.size() == size());
  for (size_t id = begin; id < end; ++id) {
    if (marked[id]) continue;
    if (kept != id) {
      std::ranges::copy(Key(id), keys_.begin() + static_cast<std::ptrdiff_t>(kept * key_count_));
      std::ranges::copy(Valid(id), valid_.begin() + static_cast<std::ptrdiff_t>(kept * key_count_));
    }
    ++kept;
  }
  return kept;
}

bool GroupState::DropGroups(size_t& next, size_t& kept, size_t most, const std::function<bool(size_t group)>& dropped) {
  const auto move = [&](auto& data, size_t width, size_t from) {
    if (width && from != kept) std::copy_n(data.data() + from * width, width, data.data() + kept * width);
  };
  for (const size_t end = next + std::min(size() - next, most); next < end; ++next) {
    if (dropped(next)) continue;
    move(keys_, key_count_, next);
    move(valid_, key_count_, next);
    move(accumulators_, aggregate_count_, next);
    move(decimal_sums_, decimal_count_, next);
    if (!hashes_.empty()) move(hashes_, 1, next);
    ++kept;
  }
  if (next < size()) return false;
  keys_.resize(kept * key_count_);
  valid_.resize(kept * key_count_);
  accumulators_.resize(kept * aggregate_count_);
  decimal_sums_.resize(kept * decimal_count_);
  if (!hashes_.empty()) hashes_.resize(kept);
  return true;
}

void GroupState::KeepFirst(size_t groups) {
  keys_.resize(groups * key_count_);
  valid_.resize(groups * key_count_);
}

void GroupState::MergePartialPayload(size_t id, std::string_view record, uint8_t width,
                                     size_t single_bytes, size_t short_bytes,
                                     std::optional<GroupState>& full) {
  if (single_bytes && record.size() == single_bytes) {
    MergeShortPartial<true>(*this, id, record);
    return;
  }
  if (short_bytes && record.size() == short_bytes) {
    MergeShortPartial(*this, id, record);
    return;
  }
  if (!full) {
    auto& state = full.emplace(resource_, plan, resource_);
    state.accumulators_.resize(aggregate_count_);
    state.decimal_sums_.resize(decimal_count_);
  }
  auto& partial = *full;
  partial.aggregate_storage.numbers.clear();
  for (size_t c = 0; c < aggregate_count_; ++c) {
    const auto& expr = *plan.values[c];
    auto& acc = partial.accumulators_[c];
    acc = Take<Accumulator>(record);
    if (acc.count > kInlineAverageRows && NarrowAverage(expr))
      acc.sum = partial.aggregate_storage.Keep({.total = Take<Int128>(record)});
    if (IsVariance(expr.op) && acc.count)
      acc.sum = partial.aggregate_storage.Keep({.moments = Take<Moments>(record)});
    if ((expr.type.has_byte_offsets() || expr.type.is_nested()) && acc.count) {
      auto& target = accumulators_[id * aggregate_count_ + c];
      auto bytes = TakeText(record, width);
      if (StoresBytes(expr.op)) {
        MergeCollected(expr, target, aggregate_storage, bytes, acc.count);
      } else if (expr.type.is_nested() && expr.op == Op::AnyValue) {
        if (!target.count) {
          target.sum = aggregate_storage.strings.size();
          aggregate_storage.strings.emplace_back(bytes);
        }
        target.count += acc.count;
      } else {
        AccumulateExtended(expr, Vector{.string_literal = bytes}, 0, target, nullptr, aggregate_storage,
                           &kept_strings);
        target.count += acc.count - 1;
      }
      acc.count = 0;
    }
    if (WideAggregate(expr)) partial.Decimal(0, c) = Take<DecimalSum>(record);
  }
  if (!record.empty()) throw EngineError(ErrorCode::IO, "invalid grouped spill record");
  MergeRow(id, partial, 0);
}

void GroupState::MergePartialsWithSwiss(const Batch& batch, SwissTable& table,
                                        swiss_util::TempVectorStack& temp) {
  const auto single_bytes = SingleRowBytes(plan);
  const auto short_bytes = ShortPartialBytes(plan);
  std::optional<GroupState> full;
  const auto width = Columns(batch)[0].offset_width;
  const StringColumnView records(Columns(batch)[0]);
  scratch.keys.resize(key_count_);
  scratch.valid.resize(key_count_);
  for (size_t r = 0; r < batch.num_rows(); ++r) {
    auto record = records.Get(r).value();
    auto key = TakeText(record, width);
    uint64_t h64 = 0;
    for (size_t c = 0; c < key_count_; ++c) {
      const auto tag = Take<uint8_t>(key);
      const bool valid = tag != 0;
      int64_t value = 0;
      uint64_t lane = 0x9e3779b97f4a7c15ULL;
      if (valid && InternedGroupKey(plan.keys[c]->type)) {
        if (tag != 1) throw EngineError(ErrorCode::IO, "invalid grouped spill string tag");
        const auto text = TakeText(key, width);
        lane = HashText(text);
        value = strings.Intern(text, lane);
      } else if (tag == 1) {
        value = Take<int32_t>(key);
        lane = RadixNumericLaneHash(value, true);
      } else if (tag == 2) {
        value = Take<int64_t>(key);
        lane = RadixNumericLaneHash(value, true);
      } else if (valid) {
        throw EngineError(ErrorCode::IO, "invalid grouped spill integer tag");
      }
      scratch.keys[c] = value;
      scratch.valid[c] = valid;
      h64 = RadixStepHash(h64, lane);
    }
    if (!key.empty()) throw EngineError(ErrorCode::IO, "invalid grouped spill record");
    const uint32_t h32 = static_cast<uint32_t>(MixRadixHash64(h64));
    uint32_t id = 0;
    MapKeysWithSwiss(table, temp, scratch.keys, scratch.valid, {&h32, 1}, {&id, 1});
    MergePartialPayload(id, record, width, single_bytes, short_bytes, full);
  }
}

void GroupState::MergePartialsTextKey(const Batch& batch, uint32_t& null_group) {
  const auto single_bytes = SingleRowBytes(plan);
  const auto short_bytes = ShortPartialBytes(plan);
  std::optional<GroupState> full;
  const auto width = Columns(batch)[0].offset_width;
  const StringColumnView records(Columns(batch)[0]);
  for (size_t r = 0; r < batch.num_rows(); ++r) {
    auto record = records.Get(r).value();
    auto key = TakeText(record, width);
    const auto tag = Take<uint8_t>(key);
    const bool valid = tag != 0;
    int64_t value = 0;
    if (valid) {
      if (tag != 1) throw EngineError(ErrorCode::IO, "invalid grouped spill string tag");
      const auto text = TakeText(key, width);
      value = strings.Intern(text, HashText(text));
    }
    if (!key.empty()) throw EngineError(ErrorCode::IO, "invalid grouped spill record");
    const uint32_t id = MapTextKey(null_group, value, valid);
    MergePartialPayload(id, record, width, single_bytes, short_bytes, full);
  }
}

void GroupState::PartitionPartials(const Batch& batch, unsigned level, Buckets& buckets) {
  std::pmr::string seeded(buckets.get_allocator().resource());
  const auto width = Columns(batch)[0].offset_width;
  const StringColumnView records(Columns(batch)[0]);
  for (size_t row = 0; row < batch.num_rows(); ++row) {
    auto record = records.Get(row).value();
    auto key = TakeText(record, width);
    if (level) {
      seeded.assign(reinterpret_cast<const char*>(&level), sizeof(level));
      seeded.append(key);
      key = seeded;
    }
    const auto hash = HashText(key);
    buckets[hash % buckets.size()].push_back(row);
  }
}

// A file has at most one group per partial. For numeric groups this bound
// includes every payload array, so a replay can avoid copying the growing
// table without spending more than its share of the replay window.
void GroupState::ReserveReplay(uint64_t rows, uint64_t bytes) {
  if (!rows || rows > UINT32_MAX || !ShortPartialBytes(plan) ||
      std::ranges::any_of(plan.keys, [](const auto& key) { return InternedGroupKey(key->type); })) return;
  const size_t row_bytes = key_count_ * (sizeof(int64_t) + sizeof(uint8_t)) +
      aggregate_count_ * sizeof(Accumulator) + decimal_count_ * sizeof(DecimalSum);
  const auto slots = std::bit_ceil(rows * 2);  // Grow keeps the table at most half full.
  if (slots > bytes / sizeof(uint32_t)) return;
  bytes -= slots * sizeof(uint32_t);
  if (rows > bytes / (row_bytes + sizeof(GroupHash))) return;
  slots_.resize(slots);
  hashes_.reserve(rows);
  keys_.reserve(rows * key_count_);
  valid_.reserve(rows * key_count_);
  accumulators_.reserve(rows * aggregate_count_);
  decimal_sums_.reserve(rows * decimal_count_);
}

void GroupState::Reserve(size_t groups) {
  keys_.reserve(groups * key_count_);
  valid_.reserve(groups * key_count_);
  accumulators_.reserve(groups * aggregate_count_);
  decimal_sums_.reserve(groups * decimal_count_);
}

void GroupState::ReserveMore(size_t groups) {
  const size_t need = size() + groups;
  if (need * key_count_ > keys_.capacity()) Reserve(std::max(need, size() + size() / 8));
}

size_t GroupState::KeyTextBytes() const {
  const auto count = std::min<size_t>(hashes_.size(), 16);
  size_t bytes = 0;
  for (size_t id = hashes_.size() - count; id < hashes_.size(); ++id)
    for (size_t c = 0; c < key_count_; ++c)
      if (Valid(id)[c] && plan.keys[c]->type.has_byte_offsets()) bytes += KeyText(c, Key(id)[c]).size();
  return count ? bytes / count : 0;
}

size_t GroupState::AverageKeyText() const {
  constexpr size_t kGroups = 1024;
  const size_t groups = hashes_.size(), step = std::max<size_t>(1, groups / kGroups);
  size_t bytes = 0, count = 0;
  for (size_t id = 0; id < groups; id += step, ++count)
    for (size_t c = 0; c < key_count_; ++c)
      if (Valid(id)[c] && plan.keys[c]->type.has_byte_offsets()) bytes += KeyText(c, Key(id)[c]).size();
  return count ? (bytes + count - 1) / count : 0;
}

uint64_t GroupState::FilledBytes() const {
  constexpr size_t kLookup = 8, kString = 24;  // A string has an entry in its pool, and a place in the lookup of that.
  return size() * (kLookup + key_count_ * (sizeof(int64_t) + 1) + aggregate_count_ * sizeof(Accumulator) + decimal_count_ * sizeof(DecimalSum)) +
      strings.size() * kString + strings.bytes();
}

size_t GroupState::ReservedBytes() const {
  return keys_.capacity() * sizeof(int64_t) + valid_.capacity() + accumulators_.capacity() * sizeof(Accumulator) +
      decimal_sums_.capacity() * sizeof(DecimalSum);
}

void GroupState::ReleaseTexts(size_t most_groups) {
  const auto pooled = [&](size_t c) { return InternedGroupKey(plan.keys[c]->type) && !KeyDictionary(c); };
  size_t texts = 0;
  for (size_t c = 0; c < key_count_; ++c) texts += size() * pooled(c);
  if (size() > most_groups || strings.size() / 2 <= texts) return;
  try {
    auto kept = strings.Empty();
    std::pmr::vector<int64_t> keys(keys_, resource_);
    for (size_t c = 0; c < key_count_; ++c)
      if (pooled(c))
        for (size_t id = 0; id < size(); ++id)
          if (Valid(id)[c]) keys[id * key_count_ + c] = kept.Intern(strings, static_cast<size_t>(Key(id)[c]));
    strings = std::move(kept);
    keys_ = std::move(keys);
  } catch (const EngineError& error) {
    // Without memory for a copy the texts stay as they are.
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
}

void GroupState::ShrinkToFit(size_t most_groups) {
  ReleaseTexts(most_groups);
  auto shrink = [](auto& data) {
    if (data.capacity() / 2 > data.size()) ShrinkIfPossible(data);
  };
  shrink(keys_);
  shrink(valid_);
  shrink(accumulators_);
  shrink(decimal_sums_);
  shrink(hashes_);
}

void GroupState::MergePartials(const Batch& batch) {
  const auto single_bytes = SingleRowBytes(plan);
  const auto short_bytes = ShortPartialBytes(plan);
  std::optional<GroupState> full;
  const auto width = Columns(batch)[0].offset_width;
  const StringColumnView records(Columns(batch)[0]);
  auto decode = [&](size_t r, std::span<int64_t> keys, std::span<uint8_t> valid, GroupHash& hash) {
    auto record = records.Get(r).value();
    auto key = TakeText(record, width);
    hash = 0;
    for (size_t c = 0; c < key_count_; ++c) {
      const auto tag = Take<uint8_t>(key);
      const bool present = tag != 0;
      int64_t value = 0;
      if (present && InternedGroupKey(plan.keys[c]->type)) {
        if (tag != 1) throw EngineError(ErrorCode::IO, "invalid grouped spill string tag");
        value = InternKey(TakeText(key, width));
      } else if (tag == 1) value = Take<int32_t>(key);
      else if (tag == 2) value = Take<int64_t>(key);
      else if (present) throw EngineError(ErrorCode::IO, "invalid grouped spill integer tag");
      keys[c] = value;
      valid[c] = present;
      hash = HashGroupKey(hash, value, present);
    }
    if (!key.empty()) throw EngineError(ErrorCode::IO, "invalid grouped spill record");
    return record;
  };
  // Prefetch the initial probes together. They are hints only: collisions,
  // duplicate keys in this tile and table growth still use the current slots.
  if (short_bytes && key_count_ <= 2 && !slots_.empty() &&
      std::ranges::none_of(plan.keys, [](const auto& k) { return InternedGroupKey(k->type); })) {
    constexpr size_t tile = 64;
    std::array<int64_t, 2> keys[tile];
    std::array<uint8_t, 2> valid[tile];
    GroupHash hashes[tile];
    std::string_view payloads[tile];
    for (size_t first = 0; first < batch.num_rows(); first += tile) {
      const size_t n = std::min<size_t>(tile, batch.num_rows() - first);
      for (size_t i = 0; i < n; ++i) {
        payloads[i] = decode(first + i, keys[i], valid[i], hashes[i]);
        __builtin_prefetch(&slots_[hashes[i] & (slots_.size() - 1)], 1, 1);
      }
      for (size_t i = 0; i < n; ++i) {
        const auto slot = slots_[hashes[i] & (slots_.size() - 1)];
        if (slot) {
          if (key_count_ == 1) __builtin_prefetch(&keys_[slot - 1], 0, 1);
          else __builtin_prefetch(&hashes_[slot - 1], 0, 1);
        }
      }
      for (size_t i = 0; i < n; ++i) {
        const auto id = FindOrInsert(std::span(keys[i]).first(key_count_),
                                     std::span(valid[i]).first(key_count_), hashes[i]);
        MergePartialPayload(id, payloads[i], width, single_bytes, short_bytes, full);
      }
    }
    return;
  }
  scratch.keys.resize(key_count_);
  scratch.valid.resize(key_count_);
  for (size_t r = 0; r < batch.num_rows(); ++r) {
    GroupHash hash;
    auto record = decode(r, scratch.keys, scratch.valid, hash);
    const auto id = FindOrInsert(scratch.keys, scratch.valid, hash);
    MergePartialPayload(id, record, width, single_bytes, short_bytes, full);
  }
}

uint64_t GroupState::HashKeys(std::span<const int64_t> keys, std::span<const uint8_t> valid) const {
  // As in MapFixedKeys, if that is where the rows of this table go.
  if (key_count_ <= 2 && std::ranges::all_of(plan.keys, [](const auto& key) {
        return key->op == Op::Column && (key->type == Type::Int32 || key->type == Type::Int64 || key->type == Type::Date32);
      })) {
    const auto first = HashNumericGroupKey(keys[0], valid[0] != 0);
    return key_count_ == 1 ? first : first ^ (HashNumericGroupKey(keys[1], valid[1] != 0) + 0x9e3779b9u + (first << 6) + (first >> 2));
  }
  uint64_t hash = 0;
  for (size_t c = 0; c < key_count_; ++c) hash = HashGroupKey(hash, keys[c], valid[c] != 0);
  return hash;
}

void GroupState::AddDistinct(const GroupDistinctSummary& summary, size_t begin, size_t end) {
  const auto& keys = summary.keys;
  const auto& valid = summary.valid;
  const auto& counts = summary.counts;
  const auto reductions = summary.reductions;
  if (counts.empty()) return;
  scratch.keys.resize(key_count_);
  scratch.valid.resize(key_count_);
  end = std::min(end, counts.size());
  for (size_t r = begin; r < end; ++r) {
    const size_t base = r * key_count_;
    for (size_t c = 0; c < key_count_; ++c) {
      const bool present = valid[base + c] != 0;
      int64_t value = 0;
      if (present) {
        if (InternedGroupKey(plan.keys[c]->type)) {
          const auto sv = summary.strings.Get(keys[base + c]);
          value = InternKey(sv);
        } else {
          value = keys[base + c];
        }
      }
      scratch.keys[c] = value;
      scratch.valid[c] = present;
    }
    const auto id = FindOrInsert(scratch.keys, scratch.valid, HashKeys(scratch.keys, scratch.valid));
    for (size_t j = 0; j < reductions.size(); ++j) {
      const auto& reduction = *reductions[j].reduction;
      const size_t slot = reductions[j].slot;
      auto& target = accumulators_[static_cast<size_t>(id) * aggregate_count_ + slot];
      if (reduction.op == Op::Count) {
        target.count += counts[r];
        continue;
      }
      const auto& partial = summary.accumulators[r * reductions.size() + j];
      const auto* wide = WideAggregate(reduction) ? &summary.decimals[r * reductions.size() + j] : nullptr;
      if (ExtendedAggregate(reduction)) {
        MergeExtended(reduction, target, wide ? &Decimal(id, slot) : nullptr, aggregate_storage, partial, wide,
                      aggregate_storage);
      } else if (wide) {
        if (partial.count > UINT64_MAX - target.count)
          throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
        target.count += partial.count;
        Decimal(id, slot).Merge(*wide);
      } else if (reduction.exact_sum) {
        MergeExact(target, partial);
      } else {
        target.count += partial.count;
        target.sum += partial.sum;
      }
    }
  }
}

bool GroupState::KeepTopK(const GroupTopK& top, size_t step_rows) {
  const size_t n = size();
  // Dense bitmaps and compact ordered sums publish through their own layouts.
  if (n <= top.rows || top_cursor_ >= n || valid_.size() != n * key_count_) return true;
  const bool key = top.column < key_count_;
  const size_t column = key ? top.column : top.column - key_count_;
  const auto& expr = *(key ? plan.keys[column] : plan.values[column]);
  const auto type = expr.type;
  const bool count = !key && (expr.op == Op::Count || expr.op == Op::CountRows);
  auto acc = [&](size_t i) -> const Accumulator& { return accumulators_[i * aggregate_count_ + column]; };
  auto valid = [&](size_t i) {
    return key ? valid_[i * key_count_ + column] != 0 : AggregateValid(expr.op, acc(i));
  };
  auto text = [&](size_t i) -> std::string_view {
    if (key) return KeyText(column, Key(i)[column]);
    return aggregate_storage.strings[acc(i).sum];
  };
  auto value = [&](size_t i) -> Int128 {
    if (key) {
      const auto lane = Key(i)[column];
      if (type.id() == TypeId::Decimal128 && InternedGroupKey(type)) {
        Int128 decimal;
        std::memcpy(&decimal, strings.Get(lane).data(), sizeof(decimal));
        return decimal;
      }
      if (type == Type::UInt64) return static_cast<uint64_t>(lane);
      return lane;
    }
    if (ExtendedAggregate(expr))
      return FinishExtended(expr, acc(i), WideAggregate(expr) ? &Decimal(i, column) : nullptr,
                            &aggregate_storage);
    if (type.id() == TypeId::Decimal128) return expr.exact_sum ? ExactTotal(acc(i)) : std::bit_cast<Int128>(Decimal(i, column).low);
    if (type == Type::UInt64) return acc(i).sum;
    return std::bit_cast<int64_t>(acc(i).sum);
  };
  auto better_count = [&](size_t i, size_t j) {
    const auto a = std::bit_cast<int64_t>(acc(i).count), b = std::bit_cast<int64_t>(acc(j).count);
    return top.descending ? a > b : a < b;
  };
  auto better = [&](size_t i, size_t j) {
    // Rank qualifying rows ahead of all others. If fewer than K qualify,
    // the original filter downstream still removes the extra rows.
    if (top.having) {
      auto passes = [&](size_t row) {
        return top.having.Accepts(std::bit_cast<int64_t>(
            accumulators_[row * aggregate_count_ + top.having.aggregate].count));
      };
      const bool a = passes(i), b = passes(j);
      if (!a || !b) return a;
    }
    if (count) return better_count(i, j);
    const bool a = valid(i), b = valid(j);
    if (a != b) return top.nulls_first ? !a : a;
    if (!a) return false;
    if (top.descending) std::swap(i, j);
    if (type.has_byte_offsets()) return text(i) < text(j);
    if (type.is_floating()) return FloatCompare(FloatValue(value(i), type), FloatValue(value(j), type)) < 0;
    return value(i) < value(j);
  };

  // For a single sort key the last K survivors form the tail of the next
  // step. With secondary keys keep the heap across steps instead, since the
  // number of groups tied with its root is unbounded.
  const size_t begin = top.keep_ties ? top_cursor_ : n - top.rows - std::min(step_rows, n - top.rows);
  const size_t end = top.keep_ties ? std::min(n, begin + step_rows + (begin ? 0 : top.rows)) : n;
  std::array<uint32_t, GroupTopK::max_rows> local;
  if (top.keep_ties && !begin && top_output_ == SIZE_MAX) scratch.ids.resize(top.rows);
  auto* ids = top.keep_ties ? scratch.ids.data() : local.data();
  auto* stop = ids + top.rows;
  if (top_output_ == SIZE_MAX) {
    // ReduceGroups checks every decimal or exact sum, including non-ordering columns.
    // Validate before discarding a row, even if HAVING would also reject it.
    for (size_t c = 0; c < aggregate_count_; ++c) {
      const auto& e = *plan.values[c];
      const auto limit = LimitOfTotal(e);
      if (limit == TotalLimit::Bits64)
        for (size_t i = begin; i < end; ++i)
          if (!FitsResult(accumulators_[i * aggregate_count_ + c], e.type)) ThrowSumOverflow(e.place);
      if (limit != TotalLimit::Digits38) continue;
      Int128 checked;
      for (size_t i = begin; i < end; ++i)
        if (!Decimal(i, c).Get(e.type, checked)) ThrowAt(e.place, ErrorCode::Invalid, "decimal sum overflow");
    }
    auto before = [&](size_t i, size_t j) {
      return better(i, j) || (!top.keep_ties && i < j && !better(j, i));
    };
    size_t start = begin;
    if (!top.keep_ties || !begin) {
      std::iota(ids, stop, begin);
      std::make_heap(ids, stop, before);
      start += top.rows;
    }
    auto scan = [&](auto ahead) {
      for (size_t i = start; i < end; ++i) {
        if (!ahead(i, ids[0])) continue;  // Later ties cannot improve the heap.
        std::pop_heap(ids, stop, before);
        ids[top.rows - 1] = static_cast<uint32_t>(i);
        std::push_heap(ids, stop, before);
      }
    };
    // A plain count is always valid and needs no aggregate finalization.
    if (count && !top.having) scan(better_count);
    else scan(better);
    if (top.keep_ties) {
      top_cursor_ = end;
      if (end != n) return false;
      top_cursor_ = top_output_ = 0;
      return false;
    }
    std::sort(ids, stop);
  }

  // Copy only towards lower IDs. Pooled strings and extended aggregate
  // payloads remain in place, referenced by the original IDs.
  auto move = [&](size_t from, size_t to) {
    if (from == to) return;
    auto copy = [&](auto& data, size_t width) {
      if (width) std::copy_n(data.data() + from * width, width, data.data() + to * width);
    };
    copy(keys_, key_count_);
    copy(valid_, key_count_);
    copy(accumulators_, aggregate_count_);
    copy(decimal_sums_, decimal_count_);
    if (!hashes_.empty()) hashes_[to] = hashes_[from];
  };
  size_t out = begin;
  if (top.keep_ties) {
    for (; top_cursor_ < end; ++top_cursor_) {
      if (better(ids[0], top_cursor_)) continue;
      move(top_cursor_, top_output_);
      if (ids[0] == top_cursor_) ids[0] = static_cast<uint32_t>(top_output_);
      ++top_output_;
    }
    if (end != n) return false;
    out = top_output_;
  } else {
    for (auto* it = ids; it != stop; ++it) move(*it, out++);
  }
  keys_.resize(out * key_count_);
  valid_.resize(out * key_count_);
  accumulators_.resize(out * aggregate_count_);
  decimal_sums_.resize(out * decimal_count_);
  if (!hashes_.empty()) hashes_.resize(out);
  return top.keep_ties || begin == 0;
}

void GroupState::DropLookup() {
  top_cursor_ = 0;
  top_output_ = SIZE_MAX;
  std::pmr::vector<uint32_t>(resource_).swap(slots_);
  unindexed_ = 0;
  std::pmr::vector<uint64_t>(resource_).swap(distinct_bits_);
  std::pmr::vector<KeyRange>(resource_).swap(ranges_);
  std::pmr::vector<InternEntry>(resource_).swap(intern_cache_);
  scratch = GroupScratch(resource_);
}

void GroupState::Reset() {
  appending_ = appended_ = false;
  std::pmr::vector<uint8_t>(resource_).swap(sampled_);
  std::ranges::fill(append_text_, 0);
  std::ranges::fill(text_added_, 0);
  sample_runs_ = window_runs_ = 0;
  strings = StringPool(resource_, resource_);
  aggregate_storage = AggregateStorage(resource_);
  kept_strings = KeptStrings(resource_);
  scratch.small_keys.Forget();
  std::pmr::vector<int64_t>(resource_).swap(keys_);
  std::pmr::vector<uint8_t>(resource_).swap(valid_);
  std::pmr::vector<Accumulator>(resource_).swap(accumulators_);
  std::pmr::vector<DecimalSum>(resource_).swap(decimal_sums_);
  std::pmr::vector<GroupHash>(resource_).swap(hashes_);
  std::pmr::vector<CountBlock>(resource_).swap(dense_counts_);
  count_carries_.clear();
  distinct_count_ = null_count_ = 0;
  null_group_ = false;
  refused_rows_ = 0;
  std::pmr::vector<uint64_t>(resource_).swap(packed_rows_);
  compact_sums_ = false;
  partition_indexed_ = false;
  key_dictionaries_.clear();
  DropLookup();
}

std::optional<SumFilter> SumFilter::Bind(const BoundPlan& group, const BoundPlan* next) {
  if (!next || next->predicates.size() != 1 || group.keys.size() != 1 ||
      (group.keys[0]->type != Type::Int32 && group.keys[0]->type != Type::Int64) ||
      group.values.size() != 1 || group.values[0]->op != Op::Sum ||
      group.values[0]->type.id() != TypeId::Decimal128 || group.values[0]->exact_sum) return {};
  const auto& pred = *next->predicates[0];
  if (!pred.left || !pred.right) return {};
  const bool swapped = pred.left->op == Op::Literal;
  const auto& key = swapped ? *pred.right : *pred.left;
  const auto& lit = swapped ? *pred.left : *pred.right;
  if (key.op != Op::Column || key.column != 1 || lit.op != Op::Literal ||
      lit.type.id() != TypeId::Decimal128) return {};
  // Bits 0, 1 and 2 accept a sum below, equal to or above the constant.
  unsigned outcomes;
  switch (pred.op) {
    case Op::Less: outcomes = swapped ? 4 : 1; break;
    case Op::LessEqual: outcomes = swapped ? 6 : 3; break;
    case Op::Equal: outcomes = 2; break;
    case Op::NotEqual: outcomes = 5; break;
    default: return {};
  }
  Int128 value = lit.decimal;
  const int delta = key.type.scale() - lit.type.scale();
  if (delta >= 0) {
    if (__builtin_mul_overflow(value, DecimalPower(delta), &value)) return {};
  } else {
    const auto divisor = DecimalPower(-delta);
    if (value % divisor) return {};
    value /= divisor;
  }
  return SumFilter{value, outcomes};
}

std::optional<Batch> SumFilter::Reduce(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
                                      const GroupState& group, size_t begin, size_t count) const {
  std::array<uint32_t, 128> selected;
  std::array<Int128, 128> sums;
  size_t matches = 0;
  const auto type = group.plan.values[0]->type;
  bool compact = false;
  compact = group.compact_sums();
  bool dense = false;
  for (size_t id = begin; id < begin + count; ++id) {
    if (!group.accumulators()[id].count) continue;
    Int128 value;
    if (compact) value = group.OrderedSum(id);
    else
    if (!group.Decimal(id, 0).Get(type, value))
      ThrowAt(group.plan.values[0]->place, ErrorCode::Invalid, "decimal sum overflow");
    if (!Accepts(value)) continue;
    if (matches == selected.size()) {
      if (!compact) return ReduceGroups(budget, resource, group.plan, group, begin, count);
      dense = true;
      matches = count;
      break;
    }
    sums[matches] = value;
    selected[matches++] = static_cast<uint32_t>(id);
  }
  if (!matches) return {};
  const auto& schema = group.plan.schema;
  const size_t width = schema.fields[0].type == Type::Int64 ? 8 : 4;
  auto keys = MutableBuffer::Allocate(budget, matches * width);
  auto totals = MutableBuffer::Allocate(budget, matches * sizeof(Int128));
  if (!dense) std::memcpy(totals.data(), sums.data(), totals.size());
  MutableBuffer validity;
  if (!compact && schema.fields[0].nullable) {
    validity = MutableBuffer::Allocate(budget, (matches + 7) / 8);
    std::memset(validity.data(), 0, validity.size());
  }
  for (size_t i = 0; i < matches; ++i) {
    const auto id = dense ? begin + i : selected[i];
    if (dense) {
      const Int128 value = group.OrderedSum(id);
      std::memcpy(totals.data() + i * sizeof(value), &value, sizeof(value));
    }
    const auto key = group.Key(id).front();
    if (width == 8) std::memcpy(keys.data() + i * 8, &key, 8);
    else {
      const auto narrow = static_cast<int32_t>(key);
      std::memcpy(keys.data() + i * 4, &narrow, 4);
    }
    if (validity.size())
      bits::SetBitTo(reinterpret_cast<uint8_t*>(validity.data()), i, group.Valid(id).front());
  }
  const Column columns[]{{std::move(keys).Freeze(), std::move(validity).Freeze()},
                         {std::move(totals).Freeze(), {}}};
  return MakeBatch(budget, schema, matches, columns);
}
}  // namespace quixote::detail
