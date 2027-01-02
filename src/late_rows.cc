// SPDX-License-Identifier: MIT
#include "late_rows.h"

#include "group_hash.h"

#include <algorithm>
#include <cstring>
#include <ranges>
#include <type_traits>

namespace quixote::detail {
namespace {
// One row in so many may be late, and a few more, or the first batches of a context would have to be in order.
constexpr uint64_t kOneIn = 32, kFew = 16;
// What share of the groups may move to the late ones, or of the keys may be in two batches. To merge all costs about as much as many more.
constexpr size_t kMovesOneIn = 16;
// A row that is at the wrong place can be at either end of a batch without a fall beside it. So the first and the last ones of a batch say
// nothing for sure, if it has enough others.
constexpr size_t kAtEnds = 4;
size_t AtEnds(size_t rows) { return std::min(kAtEnds, rows / 128); }

template<class Key>
int64_t Load(const std::byte* keys, uint64_t row) {
  Key key;
  std::memcpy(&key, keys + row * sizeof(key), sizeof(key));
  return key;
}
// Whether no key is less than the one before it. Nearly every batch over sorted keys is only looked at here, so it takes many keys at once: the
// difference of two keys has the sign of a fall. If one is so large that it has the wrong sign, that is found where the groups are made.
template<class Key>
bool InOrder(const std::byte* keys, uint64_t count) {
  constexpr uint64_t kAtOnce = 256;
  uint64_t r = 1;
  for (; r + kAtOnce <= count; r += kAtOnce) {
    Key signs = 0;
    const auto* const next = keys + r * sizeof(Key);
    for (uint64_t i = 0; i < kAtOnce; ++i) {
      using Bits = std::make_unsigned_t<Key>;
      Key a, b;
      std::memcpy(&a, next + (i - 1) * sizeof(Key), sizeof(Key));
      std::memcpy(&b, next + i * sizeof(Key), sizeof(Key));
      signs |= static_cast<Key>(static_cast<Bits>(b) - static_cast<Bits>(a));
    }
    if (signs < 0) return false;
  }
  for (; r < count; ++r) if (Load<Key>(keys, r) < Load<Key>(keys, r - 1)) return false;
  return true;
}
}  // namespace

bool LateRows::Takes(const BoundPlan& plan) {
  if (plan.keys.size() != 1 || plan.keys.front()->op != Op::Column) return false;
  const auto type = plan.keys.front()->type;
  return type == Type::Int32 || type == Type::Int64 || type == Type::Date32;
}

LateRows::LateRows(std::pmr::memory_resource* resource, const BoundPlan& plan, size_t contexts)
    : resource_(resource), plan_(plan), contexts_(resource), slices_(resource), slice_ends_(resource) {
  for (size_t i = 0; i < contexts; ++i) contexts_.emplace_back(resource);
}

GroupState& LateRows::Late(size_t context) {
  auto& late = contexts_[context].late;
  if (!late.state) late.Init(resource_, plan_);
  return *late.state;
}

bool LateRows::Any() const {
  return std::ranges::any_of(contexts_, [](const Own& own) { return own.late.state && own.late.state->size(); });
}

void LateRows::TakeIn(size_t context, GroupState& groups) {
  auto& late = contexts_[context].late;
  if (late.state && late.state->size()) {
    groups.ExpandOrderedSums();  // They are still in order if those of another context are not.
    groups.Merge(*late.state, 0, late.state->size());
  }
  late.Reset();
}

std::optional<LateRows::Parts> LateRows::Divide(size_t context, GroupState& groups, std::span<const Column> input, uint64_t begin, uint64_t count) {
  auto& own = contexts_[context];
  if (own.gave_up || !count) return {};
  const auto& key = *plan_.keys.front();
  const auto& column = input[key.column];
  groups.MaterializeDistinct();
  const auto keys = groups.OrderedKeys();
  if (column.validity.size() || keys.size() != groups.size()) {
    own.gave_up = true;
    return {};
  }
  const auto last = keys.empty() ? std::nullopt : std::optional(keys.back());
  if (!own.rows && last) own.earlier = {keys.front(), *last};
  const auto* values = column.values.data() + (column.offset + begin) * (key.type == Type::Int64 ? 8 : 4);
  return key.type == Type::Int64 ? Divide<int64_t>(own, values, last, count) : Divide<int32_t>(own, values, last, count);
}

template<class Key>
std::optional<LateRows::Parts> LateRows::Divide(Own& own, const std::byte* keys, std::optional<int64_t> last, uint64_t count) {
  const auto key = [&](uint64_t row) { return Load<Key>(keys, row); };
  own.rows += count;
  uint64_t falls = last && key(0) < *last;
  if (!falls && InOrder<Key>(keys, count)) {
    own.last = {key(AtEnds(count)), key(count - 1)};
    return {};
  }
  for (uint64_t r = 1; r < count; ++r) falls += key(r) < key(r - 1);
  // After each fall, or before it, at least one row is late.
  const auto allowed = own.rows / kOneIn + kFew;
  if (own.late_rows + falls > allowed) {
    own.gave_up = true;
    return {};
  }
  // The longest run of rows whose keys do not fall. For each length it keeps the run that ends with the smallest key: that key in `ends` and
  // its row in `tails`. Most rows go on with the longest one.
  own.ends.resize(std::max<size_t>(own.ends.size(), count));
  own.tails.resize(own.ends.size());
  own.before.resize(own.ends.size());
  auto* const ends = own.ends.data();
  auto* const tails = own.tails.data();
  auto* const before = own.before.data();
  size_t length = 0;
  for (uint32_t r = 0; r < count; ++r) {
    const auto k = key(r);
    if (last && k < *last) continue;
    size_t at = length;
    if (length && k < ends[length - 1]) at = static_cast<size_t>(std::upper_bound(ends, ends + length, k) - ends);
    before[r] = at ? tails[at - 1] : 0;
    ends[at] = k;
    tails[at] = r;
    length += at == length;
  }
  const auto kept = length - AtEnds(length);
  const auto late = count - kept;
  if (own.late_rows + late > allowed) {
    own.gave_up = true;
    return {};
  }
  own.late_rows += late;
  own.late_in_range |= late != 0;
  own.parts.clear();
  own.rows_late.clear();
  for (auto r = length ? tails[length - 1] : 0, n = static_cast<uint32_t>(length); n-- > 0; r = before[r]) tails[n] = r;
  uint32_t next = 0;
  for (size_t n = 0; n < kept;) {
    const auto first = tails[n];
    for (; next < first; ++next) own.rows_late.push_back(next);
    while (n < kept && tails[n] == next) ++n, ++next;
    own.parts.push_back({first, next - first});
  }
  for (; next < count; ++next) own.rows_late.push_back(next);
  if (kept) own.last = {key(tails[AtEnds(kept)]), key(tails[kept - 1])};
  return Parts{own.parts, own.rows_late};
}

void LateRows::Tell(size_t context) {
  auto& own = contexts_[context];
  for (auto* range : {&own.earlier, &own.last}) {
    if (!*range) continue;
    own.ranges.push_back(**range);
    range->reset();
    ++ranges_told_;
  }
}

bool LateRows::Overlap() {
  if (ranges_told_ < 2 * ranges_seen_ + 2) return false;
  ranges_seen_ = ranges_told_;
  std::pmr::vector<std::pair<int64_t, int64_t>> all(resource_);
  all.reserve(ranges_told_);
  for (const auto& own : contexts_) all.insert(all.end(), own.ranges.begin(), own.ranges.end());
  std::ranges::sort(all);
  // How much of the keys is in two batches, if they are spread evenly between the smallest and the largest one of each.
  double twice = 0, whole = 0;
  auto high = all.front().first;
  for (const auto& range : all) {
    whole += static_cast<double>(range.second) - static_cast<double>(range.first);
    twice += std::max(0.0, static_cast<double>(std::min(high, range.second)) - static_cast<double>(range.first));
    high = std::max(high, range.second);
  }
  return twice * kMovesOneIn > whole;
}

bool LateRows::FarFromOrder(std::span<const std::pair<int64_t, int64_t>> ranges, std::pmr::memory_resource* memory) {
  if (ranges.empty()) return false;
  auto [low, high] = ranges.front();
  for (const auto& range : ranges) low = std::min(low, range.first), high = std::max(high, range.second);
  const auto quarter = (static_cast<uint64_t>(high) - static_cast<uint64_t>(low)) / 4;
  // The longest run of ranges that hardly overlap. For each length it keeps the smallest end of such a run.
  std::pmr::vector<int64_t> ends(memory);
  size_t narrow = 0;
  for (const auto& range : ranges) {
    const auto width = static_cast<uint64_t>(range.second) - static_cast<uint64_t>(range.first);
    if (width > quarter) continue;
    ++narrow;
    const auto at = std::ranges::upper_bound(ends, range.first + static_cast<int64_t>(width / 8));
    if (at == ends.end()) ends.push_back(range.second);
    else *at = std::min(*at, range.second);
  }
  return kMovesOneIn * (narrow - ends.size()) > narrow;
}

bool LateRows::Begin(std::span<const GroupContext> groups) {
  struct Piece {
    int64_t low;
    size_t source, begin, end;
  };
  std::pmr::vector<Piece> pieces(resource_);
  size_t all = 0, moved = 0;
  for (size_t c = 0; c < contexts_.size(); ++c) contexts_[c].moved.clear();
  const auto move = [&](size_t source, size_t begin, size_t end) {
    if (begin == end) return;
    contexts_[source].moved.push_back({begin, end});
    moved += end - begin;
  };
  for (size_t c = 0; c < contexts_.size(); ++c) {
    const auto& state = *groups[c].state;
    const auto keys = state.OrderedKeys();
    if (keys.size() != state.size()) return false;
    all += keys.size();
    size_t at = 0;
    for (const auto& [low, high] : contexts_[c].ranges) {
      const auto begin = static_cast<size_t>(std::lower_bound(keys.begin() + static_cast<ptrdiff_t>(at), keys.end(), low) - keys.begin());
      const auto end = static_cast<size_t>(std::upper_bound(keys.begin() + static_cast<ptrdiff_t>(begin), keys.end(), high) - keys.begin());
      move(c, at, begin);
      if (begin < end) pieces.push_back({keys[begin], c, begin, end});
      at = end;
    }
    move(c, at, keys.size());
  }
  std::ranges::sort(pieces, {}, [](const Piece& piece) { return std::pair(piece.low, piece.source); });
  slices_.clear();
  slice_ends_.clear();
  for (auto& [low, source, begin, end] : pieces) {
    const auto keys = groups[source].state->OrderedKeys();
    if (!slices_.empty() && low <= slice_ends_.back()) {
      const auto both = static_cast<size_t>(std::upper_bound(keys.begin() + static_cast<ptrdiff_t>(begin), keys.begin() + static_cast<ptrdiff_t>(end), slice_ends_.back()) - keys.begin());
      move(source, begin, both);
      begin = both;
    }
    if (begin == end) continue;
    if (!slices_.empty() && slices_.back().source == source && slices_.back().end == begin) {
      slices_.back().end = end;
      slice_ends_.back() = keys[end - 1];
      continue;
    }
    slices_.push_back({source, begin, end});
    slice_ends_.push_back(keys[end - 1]);
  }
  if (slices_.empty() || (moved > all / kMovesOneIn && moved > kFew * pieces.size())) return false;
  phase_ = Phase::Find;
  next_ = done_ = 0;
  return true;
}

void LateRows::BeginTakingIn() {
  phase_ = Phase::TakeIn;
  next_ = done_ = 0;
}

std::optional<size_t> LateRows::Claim() {
  return next_ < contexts_.size() ? std::optional(next_++) : std::nullopt;
}

void LateRows::Work(size_t part, std::span<GroupContext> groups) {
  if (phase_ == Phase::Find) FindSlices(contexts_[part], *groups[part].state);
  else if (phase_ == Phase::Add) AddTo(part, *groups[part].state);
  else TakeIn(part, *groups[part].state);
}

bool LateRows::PartEnds() {
  if (++done_ < contexts_.size()) return false;
  next_ = done_ = 0;
  if (phase_ == Phase::Find) {
    phase_ = Phase::Add;
    return true;
  }
  phase_ = Phase::None;
  for (auto& own : contexts_) own.late.Reset();
  return true;
}

void LateRows::FindSlices(Own& own, const GroupState& groups) {
  if (!own.moved.empty() && !own.late.state) own.late.Init(resource_, plan_);
  if (!own.late.state) return;
  auto& late = *own.late.state;
  for (const auto& [begin, end] : own.moved) {
    if (!groups.compact_sums()) {
      late.Merge(groups, begin, end - begin);
      continue;
    }
    for (size_t id = begin; id < end; ++id) {
      constexpr uint8_t valid = 1;
      const auto key = groups.Key(id).front();
      late.MergeRow(late.FindOrInsert({&key, 1}, {&valid, 1}, HashNumericGroupKey(key, true)), groups, id);
    }
  }
  own.order.reserve(late.size());
  for (size_t id = 0; id < late.size(); ++id) own.order.push_back({late.Key(id).front(), static_cast<uint32_t>(id)});
  std::ranges::sort(own.order);
  own.owners.reserve(late.size());
  size_t slice = 0;
  for (const auto& [key, id] : own.order) {
    while (slice + 1 < slices_.size() && slice_ends_[slice] < key) ++slice;
    own.owners.push_back(static_cast<uint32_t>(slice));
  }
}

void LateRows::AddTo(size_t source, GroupState& groups) {
  const auto keys = groups.OrderedKeys();
  auto& left = contexts_[source].left;
  for (const auto& own : contexts_) {
    const auto at_slice = [&](size_t i) -> const GroupSlice& { return slices_[own.owners[i]]; };
    for (size_t i = 0; i < own.order.size();) {
      const auto& slice = at_slice(i);
      const auto owner = own.owners[i];
      if (slice.source != source) {
        ++i;
        continue;
      }
      for (auto at = keys.begin() + static_cast<ptrdiff_t>(slice.begin), end = keys.begin() + static_cast<ptrdiff_t>(slice.end); i < own.order.size() && own.owners[i] == owner; ++i) {
        const auto [key, id] = own.order[i];
        at = std::lower_bound(at, end, key);
        if (at != end && *at == key) {
          groups.MergeRow(static_cast<size_t>(at - keys.begin()), *own.late.state, id);
          continue;
        }
        if (!left.state) left.Init(resource_, plan_);
        left.state->Merge(*own.late.state, id, 1);
      }
    }
  }
}
}  // namespace quixote::detail
