// SPDX-License-Identifier: MIT
#include "radix_group.h"
#include "collected.h"
#include "kernels_visit.h"
#include "string_ops_view.h"
#include "text_hash.h"
#include "vendor/arrow/bit_util.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstring>
#include <numeric>
#include <tuple>

namespace quixote::detail {
namespace {

constexpr size_t kScatterTileRows = 1024;

// The first four bytes hold the SwissTable hash. When validity fits
// in two bytes, the last two bytes of the header can address chunk text.
constexpr size_t kTextOffset = 6;
static_assert(RadixGroupState::kChunkTextBytes <= UINT16_MAX + 1u);
static_assert(sizeof(RadixGroupLayout::StrRef) == sizeof(uint64_t));

// With one validity byte the next one is free. It counts the further input
// rows that a staged row stands for.
constexpr size_t kRepeatOffset = 5;
constexpr uint8_t kMaxRepeats = UINT8_MAX;

inline uint64_t LoadWord(const std::byte* p) noexcept {
  uint64_t word;
  std::memcpy(&word, p, sizeof(word));
  return word;
}

inline size_t AlignUp8(size_t n) noexcept { return (n + 7) & ~size_t{7}; }

// Calls `fn` with an integer of the type that a slot holds, so that a loop does not ask for each row.
template <class Fn>
void WithSlotType(uint8_t bytes, Fn fn) {
  if (bytes == 4) fn(int32_t{});
  else fn(int64_t{});
}
inline void StoreLane(std::byte* to, int64_t value, uint8_t bytes) noexcept {
  std::memcpy(to, &value, bytes == 4 ? 4 : 8);  // The low bytes come first.
}
template <class T>
inline T LoadSlot(const std::byte* from) noexcept {
  T value;
  std::memcpy(&value, from, sizeof(T));
  return value;
}
inline int64_t FetchLane(const std::byte* from, uint8_t bytes) noexcept {
  return bytes == 4 ? LoadSlot<int32_t>(from) : LoadSlot<int64_t>(from);
}
// The bytes of a slot for integers of a type: four if they all fit into so many bits with a sign.
inline uint8_t SlotBytes(const Type& type, int bits) noexcept {
  const bool is_unsigned = type == Type::UInt8 || type == Type::UInt16 || type == Type::UInt32 || type == Type::UInt64;
  const int own = type == Type::Date32 ? 32 : type.integer_bits() + is_unsigned;
  return own && own <= bits ? 4 : 8;
}

// Arrays of so many bytes do not fit the nearest cache. What a later row adds to is then loaded ahead of time.
constexpr size_t kLargeArrays = 128 << 10, kGroupAhead = 24;

// A staged row stands for at most 256 rows, which adds eight bits to a sum.
constexpr int kSummedBits = 32 - 8;

inline void SetValidBit(std::byte* row, size_t bit_index) noexcept {
  row[4 + (bit_index >> 3)] |= std::byte(1u << (bit_index & 7));
}

inline bool GetValidBit(const std::byte* row, size_t bit_index) noexcept {
  return (static_cast<uint8_t>(row[4 + (bit_index >> 3)]) >> (bit_index & 7)) & 1u;
}

// In a staged rank: the number that belongs to it is valid. Ranks themselves have a zero there.
constexpr UInt128 kKeptValid = 1;

// These aggregates take a condition, the value and ordering keys, or two numbers, as a struct.
inline size_t EncodedBytes(const Batch& partials) { return Columns(partials)[0].values.size(); }

inline bool StagesRowState(const BoundExpr& agg) { return StoresBytes(agg.op) && agg.left->type.is_nested(); }

}  // namespace

namespace {
// Whether LoadLanes has all of a value.
bool HasLane(const Type& type) {
  return (type.integer_bits() && type != Type::UInt64) || type.is_floating() || type.is_date() || type.has_unit();
}
}  // namespace

namespace {
// Reads the first `rows` values of a tile whose type has lanes.
void LoadTile(const Vector& v, Selection selection, size_t rows, std::span<int64_t> lanes) {
  LaneBlock block;
  for (size_t first = 0; first < rows; first += kLaneBlock) {
    const LaneRows from{first, std::min<uint64_t>(kLaneBlock, rows - first), selection ? selection->data() + first : nullptr};
    LoadLanes(v, from, block);
    std::copy_n(block.begin(), from.count, lanes.begin() + first);
  }
}
}  // namespace

bool RadixGroupLayout::Supports(const BoundPlan& plan) {
  if (plan.keys.empty()) return false;
  for (const auto& key : plan.keys) {
    if (key->type.is_nested()) return false;
  }
  for (const auto& agg : plan.values) {
    if (agg->type.is_nested()) return false;
    if (agg->left && agg->left->type.is_nested() && !StagesRowState(*agg) && agg->op != Op::KeepNumber) return false;
  }
  return true;
}

RadixGroupLayout RadixGroupLayout::Build(const BoundPlan& plan,
                                         std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries) {
  RadixGroupLayout layout;
  const size_t K = plan.keys.size();
  const size_t A = plan.values.size();
  layout.valid_bytes = (K + A + 7) / 8;

  // First what each slot holds, then where it lies.
  size_t texts = 0;
  layout.keys.reserve(K);
  for (size_t c = 0; c < K; ++c) {
    const auto& key = plan.keys[c];
    if (c < key_dictionaries.size() && key_dictionaries[c]) {
      layout.keys.push_back({KeyKind::DictCode, 4});
    } else if (key->type.has_byte_offsets()) {
      if (!texts++ && 4 + layout.valid_bytes <= kTextOffset) layout.hashed_text_key = layout.keys.size();
      layout.keys.push_back({KeyKind::Text, sizeof(StrRef)});
    } else if (key->type.id() == TypeId::Decimal128 && key->type.precision() > 18) {
      layout.keys.push_back({KeyKind::WideDecimal128, sizeof(Int128)});
    } else {
      layout.keys.push_back({KeyKind::Fixed64, SlotBytes(key->type, 32)});
    }
  }

  layout.aggs.reserve(A);
  layout.mergeable = layout.valid_bytes == 1;
  for (const auto& agg : plan.values) {
    if (agg->op == Op::CountRows) {
      layout.aggs.push_back({AggKind::CountRows, 0});
      continue;
    }
    if (agg->op == Op::Count) {
      layout.aggs.push_back({AggKind::Count, 0});
      continue;
    }
    const Type in_type = agg->left->type;
    const bool wide = (in_type.id() == TypeId::Decimal128 && in_type.precision() > 18) || in_type == Type::UInt64;
    if (agg->op == Op::Sum) {
      if (agg->type == Type::Float64 || in_type.is_floating()) {
        layout.aggs.push_back({AggKind::ExtendedScalar64, 8});
        layout.mergeable = false;
      } else if (agg->exact_sum) {
        const bool total = in_type.id() == TypeId::Decimal128;
        layout.aggs.push_back({AggKind::SumInt, total ? uint8_t{sizeof(Int128)} : uint8_t{8}, total});
        layout.aggs.back().exact = total ? 3 : in_type == Type::UInt64 ? 2 : 1;
        layout.checked_sums = true;
      } else if (agg->type.id() == TypeId::Decimal128) {
        layout.aggs.push_back(wide ? AggSlot{AggKind::SumDecimal128, sizeof(Int128), true} : AggSlot{AggKind::SumDecimal64, 8});
        layout.checked_sums = true;
      } else {
        layout.aggs.push_back({AggKind::SumInt, SlotBytes(in_type, kSummedBits)});
      }
    } else if (agg->op == Op::Avg) {
      if (NarrowAverage(*agg)) {
        layout.aggs.push_back({AggKind::AvgInt, SlotBytes(in_type, kSummedBits)});
      } else if (in_type.is_floating()) {
        layout.aggs.push_back({AggKind::ExtendedScalar64, 8});
        layout.mergeable = false;
      } else {
        layout.aggs.push_back(wide ? AggSlot{AggKind::AvgDecimal128, sizeof(Int128), true} : AggSlot{AggKind::AvgDecimal64, 8});
        layout.checked_sums = true;
      }
    } else {
      const bool extreme = agg->op == Op::Min || agg->op == Op::Max;
      if (in_type.has_byte_offsets() && extreme) {
        layout.extreme_texts.push_back({texts, K + layout.aggs.size(), agg->op == Op::Max});
      } else if (!(extreme && !StagesRowState(*agg))) {
        layout.mergeable = false;
      }
      if (agg->op == Op::KeepNumber) {
        const bool decimal = agg->type.id() == TypeId::Decimal128;
        layout.aggs.push_back({AggKind::KeptNumber, uint8_t(sizeof(UInt128) + (decimal ? sizeof(Int128) : 8)), decimal});
      } else if (in_type.has_byte_offsets() || StagesRowState(*agg)) {
        layout.aggs.push_back({in_type.has_byte_offsets() ? AggKind::ExtendedText : AggKind::RowState, sizeof(StrRef)});
        ++texts;
      } else if (in_type.id() == TypeId::Decimal128 || in_type == Type::UInt64) {
        layout.aggs.push_back({AggKind::ExtendedDecimal128, sizeof(Int128), true});
      } else {
        layout.aggs.push_back({AggKind::ExtendedScalar64, extreme ? SlotBytes(in_type, 32) : uint8_t{8}});
      }
    }
  }

  // The keys come first, in words that MergeStagedRow compares, with the narrow ones last. The narrow values follow, so
  // that they fill the word of the last key.
  const size_t keys_begin = AlignUp8(4 + layout.valid_bytes);
  size_t off = keys_begin;
  for (const bool narrow : {false, true})
    for (auto& key : layout.keys) if ((key.bytes == 4) == narrow) key.offset = std::exchange(off, off + key.bytes);
  layout.key_words = (off - keys_begin) / 8;
  layout.key_half = (off - keys_begin) % 8 != 0;
  for (const bool narrow : {true, false})
    for (auto& agg : layout.aggs) if ((agg.bytes == 4) == narrow) agg.offset = std::exchange(off, off + agg.bytes);
  layout.has_sums = false;
  for (size_t a = 0; a < A; ++a) {
    const auto& slot = layout.aggs[a];
    const auto& agg = *plan.values[a];
    if (slot.kind == AggKind::SumInt || slot.kind == AggKind::AvgInt ||
        slot.kind == AggKind::SumDecimal64 || slot.kind == AggKind::AvgDecimal64 ||
        slot.kind == AggKind::SumDecimal128 || slot.kind == AggKind::AvgDecimal128) {
      layout.has_sums = true;
    } else if ((agg.op == Op::Min || agg.op == Op::Max) &&
               (slot.kind == AggKind::ExtendedScalar64 || slot.kind == AggKind::ExtendedDecimal128)) {
      const Type in_type = agg.left->type;
      layout.extreme_numbers.push_back({slot.offset, K + a, slot.bytes, agg.op == Op::Max,
                                        slot.kind == AggKind::ExtendedDecimal128, in_type.is_floating(),
                                        in_type == Type::Float32});
    }
  }
  layout.row_stride = off;
  for (const auto& key : layout.keys) if (key.kind == KeyKind::Text) layout.text_offsets.push_back(key.offset);
  for (const auto& agg : layout.aggs)
    if (agg.kind == AggKind::ExtendedText || agg.kind == AggKind::RowState) layout.text_offsets.push_back(agg.offset);
  layout.foldable = layout.valid_bytes == 1;
  for (size_t a = 0; a < A; ++a) {
    const auto& agg = *plan.values[a];
    switch (layout.aggs[a].kind) {
      case AggKind::SumInt: layout.foldable &= !layout.aggs[a].input_wide128; break;
      case AggKind::CountRows: case AggKind::Count: case AggKind::AvgInt:
      case AggKind::SumDecimal64: case AggKind::AvgDecimal64: case AggKind::KeptNumber: break;
      // The rows of a float sum stay single: added up in another order, they can have other last digits.
      case AggKind::ExtendedScalar64:
        layout.foldable &= (agg.op == Op::Min || agg.op == Op::Max) && HasLane(agg.left->type);
        break;
      default: layout.foldable = false;
    }
  }
  const auto& number = *plan.keys.front();
  layout.counts_of_number = K == 1 && layout.mergeable && layout.keys.front().kind == KeyKind::Fixed64 && HasLane(number.type) &&
      !number.type.is_floating() && number.type.id() != TypeId::Decimal128 &&
      std::ranges::all_of(layout.aggs, [](const auto& agg) { return agg.kind == AggKind::CountRows; });
  layout.counts_of_text = K == 1 && layout.mergeable && layout.hashed_text_key == 0 && number.op == Op::Column &&
      std::ranges::all_of(layout.aggs, [](const auto& agg) { return agg.kind == AggKind::CountRows; });
  return layout;
}

PartitionTestHooks& PartitionHooks() {
  static PartitionTestHooks hooks;
  return hooks;
}

std::atomic<size_t>& PartitionedGroupingActivationGroups() {
  static std::atomic<size_t> groups{0};
  return groups;
}

std::atomic<size_t>& DirectDictMinEntries() {
  static std::atomic<size_t> entries{65536};
  return entries;
}

std::atomic<uint32_t>& DirectDictCounterBias() {
  static std::atomic<uint32_t> bias{0};
  return bias;
}

std::atomic<size_t>& DirectDictSpillSliceRows() {
  static std::atomic<size_t> rows{0};
  return rows;
}

double ExpectedKeys(double groups, double seen) {
  if (groups >= seen) return std::numeric_limits<double>::infinity();
  double low = groups, high = seen * seen;
  for (int i = 0; i < 50; ++i) {
    const auto keys = std::sqrt(low * high);
    (keys * -std::expm1(-seen / keys) < groups ? low : high) = keys;
  }
  return low;
}

double GroupsOfKeys(double keys, double rows) { return std::isinf(keys) ? rows : keys * -std::expm1(-rows / keys); }

double ExpectedGroups(double groups, double seen, double rows) { return GroupsOfKeys(ExpectedKeys(groups, seen), rows); }

void GroupCensus::Add(GroupContext& context) {
  const auto& state = *context.state;
  // All contexts write the shared bits, so each collects its own first.
  std::array<uint64_t, kWords> own{};
  for (size_t id = std::min(context.counted, state.size()); id < state.size(); ++id) {
    const auto hash = state.RadixKeyHash(id);
    if (hash % sampled_) continue;
    const auto bit = hash / sampled_ % kBits;
    own[bit / 64] |= uint64_t{1} << bit % 64;
  }
  if (context.counted < state.size())
    for (size_t w = 0; w < kWords; ++w)
      if (own[w] & ~bits_[w].load(std::memory_order_relaxed)) bits_[w].fetch_or(own[w], std::memory_order_relaxed);
  context.counted = state.size();
  read_rows_.fetch_add(std::exchange(context.read_rows, 0), std::memory_order_relaxed);
  rows_.fetch_add(std::exchange(context.kept_rows, 0), std::memory_order_release);
}

bool GroupCensus::ManyGroups(uint64_t input_rows, size_t contexts) const {
  const auto rows = double(rows_.load(std::memory_order_acquire));
  if (rows <= double(usual_)) return false;
  const auto read = double(read_rows_.load(std::memory_order_relaxed));
  const double context_rows = double(input_rows) * std::min(1.0, rows / read) / double(contexts);
  if (context_rows < double(kFewestContextRows)) return false;
  const double limit = std::clamp(context_rows / kFewestMeets, double(usual_), double(limit_));
  size_t set = 0;
  for (const auto& word : bits_) set += std::popcount(word.load(std::memory_order_relaxed));
  // If hashes set bits at random, G of them leave exp(-G / kBits) free.
  const double groups = -double(sampled_ * kBits) * std::log1p(-double(set) / kBits);
  // Three times the usual error of a sample of so many groups, and at least 3 percent.
  return groups > limit * (1 + std::max(1.0 / 32, 3 / std::sqrt(limit / double(sampled_))));
}

bool RadixGroupState::Eligible(const BoundPlan& plan, size_t contexts, bool has_prefix, bool has_sum_filter) {
  return contexts >= 2 && !has_prefix && !has_sum_filter && RadixGroupLayout::Supports(plan);
}

bool RadixGroupState::SupportsDirectDict(const BoundPlan& plan,
                                         std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries) {
  if (plan.keys.size() != 1 || key_dictionaries.size() != 1 || !key_dictionaries[0]) return false;
  if (plan.keys[0]->op != Op::Column) return false;
  const uint64_t len = key_dictionaries[0]->length;
  if (!len || len >= UINT32_MAX) return false;
  if (plan.values.empty()) return true;
  return plan.values.size() == 1 && plan.values[0]->op == Op::CountRows;
}

size_t RadixGroupState::MaxDirectFreeChunks(size_t parts, size_t max_queued_bytes) {
  const uint64_t per_part = static_cast<uint64_t>(kDirectChunkCodes) * sizeof(uint32_t);
  const uint64_t free_budget = max_queued_bytes / 4;
  return static_cast<size_t>(std::min<uint64_t>(4, free_budget / std::max<uint64_t>(1, parts * per_part)));
}

uint64_t RadixGroupState::DirectDictBytes(const BoundPlan& plan,
                                          std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries,
                                          size_t contexts, size_t partitions, size_t max_queued_bytes) {
  if (!SupportsDirectDict(plan, key_dictionaries)) return 0;
  const uint64_t len = key_dictionaries[0]->length;
  if (plan.values.empty()) return ((len + 63) / 64) * sizeof(uint64_t);
  const size_t parts = InitialPartitionCount(plan, key_dictionaries, partitions, true);
  const size_t max_free = MaxDirectFreeChunks(parts, max_queued_bytes);
  const uint64_t counters = len * sizeof(uint32_t);
  const uint64_t staging = static_cast<uint64_t>(contexts) * parts * kDirectChunkCodes * sizeof(uint32_t);
  const uint64_t recycled = static_cast<uint64_t>(parts) * max_free * kDirectChunkCodes * sizeof(uint32_t);
  const uint64_t headers = static_cast<uint64_t>(parts) * (16 + max_free + contexts) * sizeof(DirectChunk);
  const uint64_t low = static_cast<uint64_t>(contexts + 1) * kDirectLowCodes * sizeof(uint64_t);
  return counters + staging + recycled + headers + low;
}

uint64_t RadixGroupState::DirectFinalizeBytes(const GroupTopK* top_k) const {
  if (!direct_dict_mode_) return 0;
  if (direct_distinct_mode_) {
    uint64_t groups = direct_null_count_.load(std::memory_order_relaxed) ? 1 : 0;
    if (!groups) {
      for (const auto& w : workers_) {
        if (w.direct_null_count) { groups = 1; break; }
      }
    }
    for (const auto& w : direct_global_bits_)
      groups += static_cast<uint64_t>(std::popcount(w.load(std::memory_order_relaxed)));
    return groups * (sizeof(int64_t) + sizeof(uint8_t) + 16);
  }
  uint64_t unalloc = 0;
  uint64_t observed_groups = direct_null_count_.load(std::memory_order_relaxed) ? 1 : 0;
  if (!observed_groups) {
    for (const auto& w : workers_) {
      if (w.direct_null_count) { observed_groups = 1; break; }
    }
  }
  const uint32_t low_limit = std::min<uint32_t>(kDirectLowCodes, direct_dict_len_);
  for (uint32_t i = 0; i < low_limit; ++i) {
    bool seen = direct_low_counts_[i].load(std::memory_order_relaxed) != 0;
    if (!seen) {
      for (const auto& w : workers_) {
        if (!w.direct_low_counts.empty() && w.direct_low_counts[i] != 0) {
          seen = true;
          break;
        }
      }
    }
    observed_groups += seen;
  }
  for (size_t p = 0; p < num_partitions_; ++p) {
    const auto& part = partitions_[p];
    const uint32_t base = static_cast<uint32_t>(p) * direct_bucket_span_;
    const uint32_t local_len = static_cast<uint32_t>(std::min<uint64_t>(direct_bucket_span_, direct_dict_len_ - base));
    uint64_t pending_rows = part.queued_rows.load(std::memory_order_relaxed);
    for (const auto& w : workers_) {
      if (p < w.direct_staging.size()) pending_rows += w.direct_staging[p].count;
    }
    const bool has_32 = !part.direct_counts.empty();
    const bool has_64 = !part.direct_counts64.empty();
    if (!has_32 && !has_64) {
      if (!pending_rows) continue;
      unalloc += uint64_t{local_len} * sizeof(uint32_t);
      observed_groups += std::min<uint64_t>(local_len, pending_rows);
    } else {
      uint64_t drained = 0;
      const uint32_t start = (p == 0) ? low_limit : 0;
      if (has_64) {
        for (uint32_t i = start; i < local_len; ++i) drained += (part.direct_counts64[i] != 0);
      } else {
        for (uint32_t i = start; i < local_len; ++i) drained += (part.direct_counts[i] != direct_counter_bias_);
      }
      observed_groups += std::min<uint64_t>(local_len - start, drained + pending_rows);
    }
  }
  const bool bounded_topk = top_k != nullptr && !top_k->having && !top_k->keep_ties &&
      top_k->column == 1 && top_k->rows > 0 && top_k->rows <= GroupTopK::max_rows;
  const uint64_t max_groups = bounded_topk
      ? std::min<uint64_t>(observed_groups,
                           static_cast<uint64_t>(workers_.size()) * direct_bucket_span_ +
                               static_cast<uint64_t>(num_partitions_) * top_k->rows)
      : observed_groups;
  const uint64_t row_bytes = sizeof(int64_t) + sizeof(uint8_t) + sizeof(Accumulator) + 16;
  return PendingBytes() + unalloc + max_groups * row_bytes;
}

size_t RadixGroupState::InitialPartitionCount(const BoundPlan& plan,
                                              std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries,
                                              size_t partitions, bool allow_direct_dict) {
  if (!allow_direct_dict || !SupportsDirectDict(plan, key_dictionaries)) return partitions;
  const uint64_t len = key_dictionaries[0]->length;
  const size_t target_p = len >= 65536 ? 256 : std::min<size_t>(256, std::max<size_t>(partitions, 16));
  const uint64_t span = std::max<uint64_t>(kDirectLowCodes, std::bit_ceil((len + target_p - 1) / target_p));
  return static_cast<size_t>((len + span - 1) / span);
}

size_t RadixGroupState::TableLimit(const BoundPlan& plan, size_t contexts, size_t cache_bytes, uint64_t memory_limit) {
  // A hash, about three slots, and for each key a value and whether it is there. A text is somewhere else.
  size_t bytes = sizeof(GroupHash) + 3 * sizeof(uint32_t);
  for (const auto& key : plan.keys) bytes += sizeof(int64_t) + 1 + (InternedGroupKey(key->type) ? 32 : 0);
  for (const auto& value : plan.values) bytes += sizeof(Accumulator) + (WideAggregate(*value) ? sizeof(DecimalSum) : 0);
  const uint64_t fits = std::min<uint64_t>(cache_bytes, std::min(kMostTableBytes, memory_limit / 8) / contexts) / bytes;
  return std::max(UsualLimit(contexts), static_cast<size_t>(fits));
}

namespace {
// What the buffers of all contexts and the first lookups of the partitions take.
uint64_t FirstBytes(uint64_t contexts, uint64_t partitions, uint64_t chunk_rows, uint64_t row_bytes) {
  return contexts * partitions * chunk_rows * row_bytes + partitions * (32ULL << 10);
}
}  // namespace

std::optional<std::pair<size_t, size_t>> RadixGroupState::ChooseConfig(
    const BoundPlan& plan, size_t contexts, uint64_t headroom_bytes,
    std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries) {
  const auto layout = RadixGroupLayout::Build(plan, key_dictionaries);
  const size_t max_p = std::clamp<size_t>(std::bit_ceil(contexts * 8), 16, 128);
  for (size_t p = max_p; p >= 16; p >>= 1) {
    for (size_t chunk : {size_t{256}, size_t{128}, size_t{64}}) {
      if (headroom_bytes >= FirstBytes(contexts, p, chunk, layout.row_stride) * 4) return std::pair{p, chunk};
    }
  }
  return std::nullopt;
}

bool RadixGroupState::TablesNeedLess(const BoundPlan& plan, const GroupState& table, size_t contexts, std::pair<size_t, size_t> config,
                                     uint64_t groups, size_t group_bytes, uint64_t headroom_bytes) {
  const uint64_t texts = table.strings.size();
  if (!texts || texts > table.size() / 16) return false;
  const auto layout = RadixGroupLayout::Build(plan);
  const auto [partitions, chunk_rows] = config;
  const uint64_t chunks = contexts * partitions, text = table.KeyTextBytes();
  // The tables of the partitions grow by an eighth, see GroupState::ReserveMore. Each can have all texts. As many buffers
  // again as the contexts fill are in the queues, or wait to be filled another time.
  const uint64_t bytes = chunks * chunk_rows * layout.row_stride + partitions * (32ULL << 10) + groups * group_bytes / 8 * 9 +
      partitions * texts * text + 2 * chunks * std::clamp<uint64_t>(chunk_rows * text, 4096, kChunkTextBytes);
  // A table doubles when it is full.
  return bytes > headroom_bytes / 4 * 3 && bytes >= 2 * (groups * group_bytes + contexts * texts * text);
}

RadixGroupState::RadixGroupState(std::pmr::memory_resource* table_resource,
                                 std::pmr::memory_resource* targets_resource,
                                 std::shared_ptr<QueryBudget> budget,
                                 const BoundPlan& plan,
                                 size_t contexts,
                                 size_t partitions,
                                 size_t chunk_rows,
                                 size_t max_queued_bytes,
                                 size_t group_bytes,
                                 std::vector<std::shared_ptr<const NestedColumns>> key_dictionaries,
                                 bool allow_direct_dict)
    : table_resource_(table_resource),
      budget_(std::move(budget)),
      plan_(plan),
      key_dictionaries_(std::move(key_dictionaries)),
      has_dict_codes_(std::ranges::any_of(key_dictionaries_, [](const auto& d) { return d != nullptr; })),
      direct_dict_mode_(allow_direct_dict && SupportsDirectDict(plan, key_dictionaries_)),
      direct_distinct_mode_(direct_dict_mode_ && plan.values.empty()),
      direct_counter_bias_(direct_dict_mode_ && !direct_distinct_mode_
                               ? DirectDictCounterBias().load(std::memory_order_relaxed)
                               : 0),
      direct_low_counts_(direct_dict_mode_ && !direct_distinct_mode_ ? kDirectLowCodes : 0, table_resource),
      direct_global_bits_(direct_distinct_mode_ ? static_cast<size_t>((key_dictionaries_[0]->length + 63) / 64) : 0, table_resource),
      layout_(RadixGroupLayout::Build(plan, key_dictionaries_)),
      num_partitions_(InitialPartitionCount(plan, key_dictionaries_, partitions, allow_direct_dict)),
      part_shift_(direct_dict_mode_ ? 0 : 64 - static_cast<unsigned>(std::countr_zero(partitions))),
      chunk_rows_(chunk_rows),
      max_queued_bytes_(max_queued_bytes),
      max_queued_rows_(std::clamp<size_t>(
          4 * max_queued_bytes / std::max<size_t>(1, num_partitions_ * layout_.row_stride),
          4 * chunk_rows, kMaxQueuedRows)),
      group_bytes_(group_bytes),
      pass_bytes_(std::min<size_t>(kPassBytes, max_queued_bytes / std::max<size_t>(1, num_partitions_))),
      max_recycled_chunks_(std::clamp<size_t>(
          max_queued_bytes / std::max<size_t>(1, num_partitions_ * chunk_rows * layout_.row_stride * 2),
          1, kMaxRecycledChunks)),
      crowded_(table_resource),
      crowds_(table_resource),
      lookups_(table_resource),
      targets_(num_partitions_, targets_resource),
      partitions_(table_resource),
      workers_(table_resource) {
  assert(chunk_rows <= UINT16_MAX);  // The place of a row takes 16 bits in WorkerState::recent.
  if (has_dict_codes_) {
    key_canonical_.resize(key_dictionaries_.size(), nullptr);
    for (size_t c = 0; c < key_dictionaries_.size(); ++c) {
      if (const auto& d = key_dictionaries_[c]) {
        if (d->dictionary_identity && !d->dictionary_identity->unique &&
            !d->dictionary_identity->canonical.empty()) {
          key_canonical_[c] = d->dictionary_identity->canonical.data();
        }
      }
    }
  }
  if (direct_dict_mode_) {
    direct_dict_len_ = static_cast<uint32_t>(key_dictionaries_[0]->length);
    const size_t target_p = direct_dict_len_ >= 65536 ? 256 : std::min<size_t>(256, std::max<size_t>(partitions, 16));
    direct_bucket_span_ = std::max<uint32_t>(
        kDirectLowCodes, static_cast<uint32_t>(std::bit_ceil((uint64_t{direct_dict_len_} + target_p - 1) / target_p)));
    code_shift_ = static_cast<unsigned>(std::countr_zero(direct_bucket_span_));
    if (direct_distinct_mode_) {
      for (auto& w : direct_global_bits_) w.store(0, std::memory_order_relaxed);
    } else {
      max_direct_free_ = MaxDirectFreeChunks(num_partitions_, max_queued_bytes_);
      for (auto& c : direct_low_counts_) c.store(0, std::memory_order_relaxed);
    }
  }
  for (size_t p = 0; p < num_partitions_; ++p) {
    auto& part = partitions_.emplace_back(table_resource);
    if (direct_dict_mode_) {
      if (!direct_distinct_mode_) {
        part.direct_queue.reserve(8);
        part.direct_drain.reserve(8);
        if (max_direct_free_) part.direct_free.reserve(max_direct_free_);
      }
    } else {
      part.queue.reserve(max_recycled_chunks_);
      part.drain_chunks.reserve(max_recycled_chunks_);
      part.free_chunks.reserve(max_recycled_chunks_);
    }
  }
  for (size_t i = 0; i < contexts; ++i) {
    auto& w = workers_.emplace_back(table_resource);
    if (has_dict_codes_) w.local_flushed = true;
    if (direct_dict_mode_) {
      if (!direct_distinct_mode_) {
        w.direct_low_counts.assign(kDirectLowCodes, 0);
        w.direct_staging.reserve(num_partitions_);
        for (size_t p = 0; p < num_partitions_; ++p) w.direct_staging.emplace_back(table_resource);
      }
    } else {
      w.staging.reserve(num_partitions_);
      for (size_t p = 0; p < num_partitions_; ++p) w.staging.emplace_back(table_resource);
      w.own_part.assign(num_partitions_, 0);
    }
  }
}

bool RadixGroupState::FlushLocalGroupState(size_t worker, GroupContext& local_ctx, size_t max_rows,
                                           size_t max_bytes) {
  auto& w = workers_[worker];
  if (!local_ctx.state || local_ctx.state->size() == 0) {
    local_ctx.Reset();
    w.local_flushed = true;
    return true;
  }
  auto& state = *local_ctx.state;
  if (w.flush_pos == 0) {
    state.MaterializeDistinct();
    state.ExpandOrderedSums();
  }
  // Hash and encode one range of the groups a call, so that the hashing is
  // within the call's limit as well as the encoding.
  const size_t n = state.size();
  size_t end = n - w.flush_pos > max_rows ? w.flush_pos + max_rows : n;
  if (max_bytes != SIZE_MAX) end = state.FitPartials(w.flush_pos, end, max_bytes);
  if (w.flush_buckets.empty()) w.flush_buckets.resize(num_partitions_);
  for (size_t id = w.flush_pos; id < end; ++id) {
    w.flush_buckets[state.RadixKeyHash(id, dividing_keys_) >> part_shift_].push_back(static_cast<uint32_t>(id));
  }
  const auto& frame_schema = GroupState::SpillSchema(plan_);
  for (size_t p = 0; p < num_partitions_; ++p) {
    auto& ids = w.flush_buckets[p];
    if (ids.empty()) continue;
    PushPartials(p, state.EncodeSelectedPartials(budget_, frame_schema, ids));
    ids.clear();
  }
  w.flush_pos = end;
  if (end < n) return false;
  w.flush_pos = 0;
  GroupState::Buckets(table_resource_).swap(w.flush_buckets);
  local_ctx.Reset();
  w.local_flushed = true;
  return true;
}

void RadixGroupState::PushPartials(size_t p, Batch batch) {
  const auto bytes = EncodedBytes(batch), rows = size_t(batch.num_rows());
  auto& part = partitions_[p];
  std::lock_guard lock(part.mu);
  part.partial_batches.push_back(std::move(batch));
  partial_bytes_.fetch_add(bytes, std::memory_order_relaxed);
  part.queued_rows.fetch_add(rows, std::memory_order_relaxed);
}

std::optional<Batch> RadixGroupState::PopPartials(size_t p) {
  auto& part = partitions_[p];
  std::lock_guard lock(part.mu);
  if (part.partial_batches.empty()) return std::nullopt;
  Batch batch = std::move(part.partial_batches.back());
  part.partial_batches.pop_back();
  part.queued_rows.fetch_sub(batch.num_rows(), std::memory_order_relaxed);
  partial_bytes_.fetch_sub(EncodedBytes(batch), std::memory_order_relaxed);
  return batch;
}

void RadixGroupState::DrainPartials(size_t worker, size_t max_bytes) {
  size_t merged = 0;
  for (size_t i = 0; i < num_partitions_ && merged < max_bytes; ++i) {
    // Contexts start at different partitions, so that they seldom meet.
    const size_t p = (i + worker * num_partitions_ / workers_.size()) % num_partitions_;
    auto& part = partitions_[p];
    if (part.draining.exchange(true, std::memory_order_acquire)) continue;
    size_t rows = 0;
    while (merged < max_bytes) {
      auto batch = PopPartials(p);
      if (!batch) break;
      EnsurePartitionInitialized(p);
      const auto room = MakeRoom(p, batch->num_rows(), EncodedBytes(*batch));
      if (!room) {
        PushPartials(p, std::move(*batch));
        part.draining.store(false, std::memory_order_release);
        return;
      }
      MergePartitionPartials(p, *batch);
      merged += EncodedBytes(*batch);
      rows += batch->num_rows();
    }
    if (rows && p == kSampledPartition && deferring_.load(std::memory_order_relaxed)) SampleGroups(rows);
    part.draining.store(false, std::memory_order_release);
  }
}

uint64_t RadixGroupState::FreeBytes() const {
  return budget_->state()->Room();
}

std::optional<uint64_t> RadixGroupState::DeferredBytes(const BoundPlan& plan, uint64_t rows, size_t text) {
  const auto layout = RadixGroupLayout::Build(plan);
  // Rows with a text to reduce, such as the least one, have not been tried.
  if (std::ranges::any_of(layout.aggs, [](const auto& agg) { return agg.kind == RadixGroupLayout::AggKind::ExtendedText || agg.kind == RadixGroupLayout::AggKind::RowState; }))
    return std::nullopt;
  const uint64_t bytes = layout.row_stride + text;
  if (rows > UINT64_MAX / bytes) return std::nullopt;
  return rows * bytes;
}

// The rows of a partition that are not grouped yet, and their DataBytes: those in its queue, and those that the contexts still have.
// Only while no context adds any.
std::pair<uint64_t, uint64_t> RadixGroupState::WaitingRows(size_t p) const {
  uint64_t rows = partitions_[p].queued_rows.load(std::memory_order_relaxed), bytes = partitions_[p].waiting_bytes;
  for (const auto& w : workers_)
    for (const auto* chunks : {&w.staging, &w.blocks})
      if (p < chunks->size()) rows += (*chunks)[p].count, bytes += DataBytes((*chunks)[p]);
  return {rows, bytes};
}

uint64_t RadixGroupState::LargestPartition(size_t group_bytes) const {
  uint64_t most = 0;
  for (size_t p = 0; p < partitions_.size(); ++p) {
    const auto [rows, bytes] = WaitingRows(p);
    // The text goes to the table while its rows are still there.
    const uint64_t text = layout_.text_offsets.empty() ? 0 : bytes - std::min(bytes, rows * layout_.row_stride);
    most = std::max(most, rows * group_bytes + text);
  }
  return most;
}

uint64_t RadixGroupState::GroupsToCome(size_t group_bytes) const {
  uint64_t rows = 0, waiting = 0;
  for (size_t p = 0; p < partitions_.size(); ++p) {
    const auto [more_rows, bytes] = WaitingRows(p);
    rows += more_rows;
    waiting += bytes;
  }
  const uint64_t text = waiting - std::min(waiting, rows * layout_.row_stride), groups = NewGroups(rows) * group_bytes + text;
  return LargestPartition(group_bytes) * std::min(workers_.size(), num_partitions_) + groups - std::min(groups, waiting);
}

void RadixGroupState::Defer(std::optional<uint64_t> input_rows, uint64_t cheap_bytes, bool groups_stay) {
  expected_rows_ = input_rows;
  cheap_bytes_ = cheap_bytes;
  groups_stay_ = groups_stay;
  const size_t chunk_bytes = chunk_rows_ * layout_.row_stride;
  const uint64_t blocks = workers_.size() * num_partitions_;
  // With many contexts a block of the usual size could be larger than all rows that a context has for a partition. Not with texts,
  // because nobody knows yet how long they are.
  const bool known = input_rows && layout_.text_offsets.empty() && *input_rows < UINT64_MAX / layout_.row_stride;
  const uint64_t rows_bytes = known ? *input_rows * layout_.row_stride : UINT64_MAX;
  const size_t block_bytes = std::min({uint64_t{kBlockBytes + chunk_bytes - 1}, FreeBytes() / 8 / blocks, rows_bytes / blocks});
  block_bytes_ = chunk_bytes * std::max<size_t>(1, block_bytes / chunk_bytes);
  for (auto& w : workers_) {
    w.blocks.reserve(w.staging.size());  // The further partitions of DivideByPrefix get rows only if no more rows wait.
    while (w.blocks.size() < w.staging.size()) w.blocks.emplace_back(table_resource_);
  }
  partitions_[kSampledPartition].drains.store(true, std::memory_order_relaxed);
  deferring_.store(true, std::memory_order_relaxed);
}

namespace {
// In front of each chunk of a packed block.
struct PackedChunk {
  uint32_t rows, text_bytes;
  size_t size(size_t stride) const { return (sizeof(PackedChunk) + rows * stride + text_bytes + 7) / 8 * 8; }
};
}  // namespace

// The runtime keeps blocks of this size for the next query. Smaller pieces would go back to the system.
bool RadixGroupState::PackChunk(StagedChunk& block, StagedChunk& chunk, size_t p) {
  const size_t row_bytes = chunk.count * layout_.row_stride;
  auto& bytes = block.rows;
  if (layout_.text_offsets.empty()) {
    if (!block.count) bytes.reserve(block_bytes_);
    const size_t before = bytes.size();
    bytes.resize_uninitialized(before + row_bytes);
    std::memcpy(bytes.data() + before, chunk.rows.data(), row_bytes);
    block.count += std::exchange(chunk.count, 0);
    return bytes.size() >= block_bytes_;
  }
  if (asks_ && chunk.text.size() > longest_text_) long_text_.store(true, std::memory_order_relaxed);
  const PackedChunk head{chunk.count, static_cast<uint32_t>(chunk.text.size())};
  const size_t size = head.size(layout_.row_stride);
  if (bytes.size() + size > bytes.capacity()) {
    QueueBlock(block, p);
    bytes.reserve((block_bytes_ + size - 1) / size * size);  // The chunks of a partition are about equally large.
  }
  auto* const to = bytes.end();
  bytes.resize_uninitialized(bytes.size() + size);
  std::memcpy(to, &head, sizeof(head));
  std::memcpy(to + sizeof(head), chunk.rows.data(), row_bytes);
  std::memcpy(to + sizeof(head) + row_bytes, chunk.text.data(), chunk.text.size());
  block.packed = true;
  block.packed_text += chunk.text.size();
  block.count += std::exchange(chunk.count, 0);
  chunk.text.clear();
  return bytes.size() + size > bytes.capacity();
}

void RadixGroupState::DeferChunk(WorkerState& w, size_t p) {
  auto& block = w.blocks[p];
  if (!PackChunk(block, w.staging[p], p)) return;
  const size_t queued = QueueBlock(block, p);
  DrainPartitionTry(w, p);
  // Groups spread evenly over the partitions. So one that gets far more rows than the
  // sampled one, with those that its contexts still hold, may have groups with many rows.
  const size_t usual = sampled_input_rows_.load(std::memory_order_relaxed) + workers_.size() * chunk_rows_;
  // If one prefix has more rows than a context can group while the others group the rest, no more rows wait. Then the partition can
  // become crowded.
  if (wanted_ && queued > usual * std::max<size_t>(4, 2 * num_partitions_ / workers_.size())) deferring_.store(false, std::memory_order_relaxed);
  if (queued > 2 * std::max(usual, partitions_[p].checked_rows.load(std::memory_order_relaxed)))
    CheckPartition(p, queued);
}

// Groups the latest block of a partition whose rows wait. If its rows repeat groups, the
// partition drains from now on. Else its input only comes in another order than that
// of the sampled one, as the output of another partitioned grouping does.
void RadixGroupState::CheckPartition(size_t p, size_t queued) {
  auto& part = partitions_[p];
  if (part.draining.exchange(true, std::memory_order_acquire)) return;
  part.drains.store(true, std::memory_order_relaxed);
  const uint64_t rows_before = part.grouped_bytes, groups_before = part.added_bytes;
  // A pass takes whole blocks. Those of rows with text are small, and a context has joined the rows of each group in them.
  const size_t rows = DrainPartitionPass(p, layout_.text_offsets.empty() ? 1 : kFewestPassRows);
  if (!rows || TableBytes(part.added_bytes - groups_before) >= part.grouped_bytes - rows_before) {
    part.checked_rows.store(queued, std::memory_order_relaxed);
    part.drains.store(false, std::memory_order_relaxed);
  }
  part.draining.store(false, std::memory_order_release);
}

// Returns the rows that the partition has queued.
size_t RadixGroupState::QueueBlock(StagedChunk& block, size_t p) {
  auto& part = partitions_[p];
  const size_t rows = block.count;
  if (!rows) return part.queued_rows.load(std::memory_order_relaxed);
  block.queued_bytes = block.rows.capacity() + (!layout_.text_offsets.empty() ? block.text.capacity() + 1 : 0);
  queued_bytes_.fetch_add(block.queued_bytes, std::memory_order_relaxed);
  std::lock_guard lock(part.mu);
  part.waiting_bytes += DataBytes(block);
  part.queue.push_back(std::move(block));
  block = StagedChunk(table_resource_);
  return part.queued_rows.fetch_add(rows, std::memory_order_relaxed) + rows;
}

// Whether a pass over so many waiting rows is worth it. The table of a partition can be far larger than the cache. The
// more rows a pass has, the more of them find a part of it that an earlier row of the pass has read. That ends where
// the rows themselves, with their text, no longer fit the cache. It also ends where memory is short: at end of input
// every row that waits may start a group, and a grouping that has no memory for all of these goes to disk. Before that,
// tables that grow need the room. So together the rows and their groups may take an eighth of what is free now.
bool RadixGroupState::EnoughForAPass(size_t rows, size_t bytes) const {
  return rows >= kFewestPassRows &&
         (bytes >= pass_bytes_ || (rows * group_bytes_ + bytes) * num_partitions_ >= FreeBytes() / 8);
}

// Whether the waiting rows of a partition can stay until all contexts group what is left. At the end of input, the contexts
// that still read would otherwise group what all others have queued, and these have nothing to do meanwhile. As for a
// pass, the rows and their groups may take an eighth of the free memory.
bool RadixGroupState::CanWaitForTheEnd(size_t rows, size_t bytes, size_t queued_bytes) const {
  if (!input_ends_.load(std::memory_order_relaxed)) return false;
  const auto share = FreeBytes() / 8;
  return queued_bytes < share && (rows * group_bytes_ + bytes) * num_partitions_ < share;
}

void RadixGroupState::FlushChunkToPartition(WorkerState& w, size_t p) {
  auto& st = w.staging[p];
  if (!st.count) return;
  const bool deferring = deferring_.load(std::memory_order_relaxed);
  auto& part = partitions_[p];
  if (!w.blocks.empty()) {
    if (deferring && !part.drains.load(std::memory_order_relaxed)) return DeferChunk(w, p);
    QueueBlock(w.blocks[p], p);
  }
  StagedChunk full(table_resource_);
  std::swap(full.rows, st.rows);
  full.text.swap(st.text);
  full.count = st.count;
  st.count = 0;
  full.queued_bytes = full.rows.capacity() + (!layout_.text_offsets.empty() ? full.text.capacity() + 1 : 0);
  if (asks_ && full.text.size() > longest_text_) long_text_.store(true, std::memory_order_relaxed);
  const size_t added_rows = full.count;
  const size_t total_q = queued_bytes_.fetch_add(full.queued_bytes, std::memory_order_relaxed) + full.queued_bytes;
  size_t p_rows = 0, p_bytes = 0, arrived = 0;
  bool groups_wait = false;
  {
    std::lock_guard lock(part.mu);
    p_bytes = part.waiting_bytes += DataBytes(full);
    // Groups that a context handed over take more memory than in the table.
    groups_wait = !part.partial_batches.empty();
    part.queue.push_back(std::move(full));
    p_rows = part.queued_rows.fetch_add(added_rows, std::memory_order_relaxed) + added_rows;
    arrived = part.arrived_rows += added_rows;
    if (!part.free_chunks.empty()) {
      st = std::move(part.free_chunks.back());
      part.free_chunks.pop_back();
    }
  }
  if (!deferring && !groups_wait && CanWaitForTheEnd(p_rows, p_bytes, total_q)) return;
  const bool enough = deferring && p == kSampledPartition ? p_rows >= kSampleRows || p_bytes >= kSampleBytes
                                                          : EnoughForAPass(p_rows, groups_wait ? SIZE_MAX : p_bytes);
  if (enough || (!deferring && total_q >= max_queued_bytes_)) {
    // After rows were deferred, a long queue does not show that rows arrive too fast.
    // Then only the rows count that arrived during the pass of another context.
    DrainOrTakeBack(w, p, w.blocks.empty() ? p_rows >= max_queued_rows_ || total_q / 2 >= max_queued_bytes_
                                           : w.drain_rows && arrived >= max_queued_rows_);
    if (!deferring && queued_bytes_.load(std::memory_order_relaxed) >= max_queued_bytes_) {
      for (size_t off = 1; off < num_partitions_ && w.drain_rows; ++off) {
        const size_t q = (p + off) & (num_partitions_ - 1);
        if (partitions_[q].queued_rows.load(std::memory_order_relaxed) >= chunk_rows_) {
          DrainPartitionTry(w, q);
          if (queued_bytes_.load(std::memory_order_relaxed) * 2 < max_queued_bytes_) break;
        }
      }
    }
  }
}

// Rows reach a partition faster than one context at a time can group them
// when this context could not drain it and its queue is past the limit.
// Waiting for the drain would park this context, and queueing more would grow
// without bound. From here this context groups the partition's rows itself,
// as it did before the partitions existed.
void RadixGroupState::DrainOrTakeBack(WorkerState& w, size_t p, bool past_limit) {
  if (DrainPartitionTry(w, p) || !past_limit || Full() || has_dict_codes_) return;
  if (dividing_keys_ != SIZE_MAX && p < num_partitions_) crowded_[p].store(true, std::memory_order_relaxed);
  else w.own_part[p] = 1;
}

inline std::pair<size_t, size_t> RadixGroupState::HashedTextRange(const StagedRows& chunk, size_t place) const {
  const auto* row = chunk.rows + place * layout_.row_stride;
  uint16_t begin;
  std::memcpy(&begin, row + kTextOffset, sizeof(begin));
  // The next string starts in this row or the next one. A second field can
  // follow a key longer than the chunk target.
  if (layout_.text_offsets.size() > 1) [[likely]] {
    uint32_t end;
    std::memcpy(&end, row + layout_.text_offsets[1], sizeof(end));
    return {begin, end};
  }
  if (place + 1 == chunk.count) return {begin, chunk.text.size()};
  uint16_t end;
  std::memcpy(&end, row + layout_.row_stride + kTextOffset, sizeof(end));
  return {begin, end};
}

inline bool RadixGroupState::MergeStagedRow(StagedChunk& chunk, size_t place, const std::byte* src,
                                            std::string_view tile_text, const TileStr* texts) const {
  auto* row = chunk.rows.data() + place * layout_.row_stride;
  // The hash and the validity bits.
  if ((LoadWord(row) ^ LoadWord(src)) & ((uint64_t{1} << (8 * kRepeatOffset)) - 1)) return false;
  // Either may stand for a run already.
  const size_t repeats = size_t{static_cast<uint8_t>(row[kRepeatOffset])} + static_cast<uint8_t>(src[kRepeatOffset]) + 1;
  if (repeats > kMaxRepeats) return false;
  if (layout_.text_offsets.empty()) {
    for (size_t word = 1; word <= layout_.key_words; ++word)
      if (LoadWord(row + 8 * word) != LoadWord(src + 8 * word)) return false;
    const size_t rest = 8 * (layout_.key_words + 1);
    if (layout_.key_half && LoadSlot<int32_t>(row + rest) != LoadSlot<int32_t>(src + rest)) return false;
  } else if (!SameTextKey(chunk, place, src, tile_text, texts)) {
    return false;
  }
  // A staged text cannot change. If the new row has a smaller one for MIN, it gets a place of its own, and the next rows join there.
  for (const auto& extreme : layout_.extreme_texts) {
    if (!GetValidBit(row, extreme.bit)) [[unlikely]] continue;
    RadixGroupLayout::StrRef ref;
    std::memcpy(&ref, row + layout_.text_offsets[extreme.text], sizeof(ref));
    const std::string_view staged(chunk.text.data() + ref.offset, ref.length), next = texts[extreme.text].Resolve(tile_text);
    const auto* const first = extreme.largest ? &staged : &next;
    const auto* const second = extreme.largest ? &next : &staged;
    if (*first < *second) return false;
  }
  if (layout_.has_sums && !AddStagedSums(row, src)) return false;
  for (const auto& extreme : layout_.extreme_numbers) {
    if (!GetValidBit(row, extreme.bit)) [[unlikely]] continue;
    if (extreme.wide128) {
      Int128 staged, next;
      std::memcpy(&staged, row + extreme.offset, sizeof(staged));
      std::memcpy(&next, src + extreme.offset, sizeof(next));
      if (extreme.largest ? (next > staged) : (next < staged))
        std::memcpy(row + extreme.offset, &next, sizeof(next));
    } else {
      const int64_t staged = FetchLane(row + extreme.offset, extreme.bytes);
      const int64_t next = FetchLane(src + extreme.offset, extreme.bytes);
      const bool better = extreme.floating
          ? (FloatCompare(extreme.float32 ? static_cast<double>(Float32Value(next)) : std::bit_cast<double>(next),
                          extreme.float32 ? static_cast<double>(Float32Value(staged)) : std::bit_cast<double>(staged)) ==
             (extreme.largest ? 1 : -1))
          : (extreme.largest ? (next > staged) : (next < staged));
      if (better) StoreLane(row + extreme.offset, next, extreme.bytes);
    }
  }
  row[kRepeatOffset] = static_cast<std::byte>(repeats);
  return true;
}

bool RadixGroupState::SameTextKey(const StagedChunk& chunk, size_t place, const std::byte* src,
                                  std::string_view tile_text, const TileStr* texts) const {
  const auto* row = chunk.rows.data() + place * layout_.row_stride;
  size_t text = 0;
  for (size_t c = 0; c < layout_.keys.size(); ++c) {
    const auto& key = layout_.keys[c];
    if (key.kind != RadixGroupLayout::KeyKind::Text) [[unlikely]] {
      if (std::memcmp(row + key.offset, src + key.offset, key.bytes) != 0) return false;
      continue;
    }
    size_t begin, end;
    if (c == layout_.hashed_text_key) [[likely]] {
      if (LoadWord(row + key.offset) != LoadWord(src + key.offset)) return false;
      std::tie(begin, end) = HashedTextRange(chunk.view(), place);
    } else {
      RadixGroupLayout::StrRef ref;
      std::memcpy(&ref, row + key.offset, sizeof(ref));
      begin = ref.offset;
      end = begin + ref.length;
    }
    const auto& field = texts[text++];
    if (field.length != end - begin) return false;
    if (field.length && std::memcmp(chunk.text.data() + begin, field.Resolve(tile_text).data(), field.length) != 0)
      return false;
  }
  return true;
}

bool RadixGroupState::AddStagedSums(std::byte* row, const std::byte* src) const {
  auto add = [&]<class T>(size_t offset, bool commit) {
    T sum, value;
    std::memcpy(&sum, row + offset, sizeof(T));
    std::memcpy(&value, src + offset, sizeof(T));
    if (__builtin_add_overflow(sum, value, &sum)) return false;
    if (commit) std::memcpy(row + offset, &sum, sizeof(T));
    return true;
  };
  // Check every sum that can overflow before changing any. The 256 values of
  // other integer sums and averages have at most 32 bits each.
  for (const bool commit : {false, true}) {
    if (!commit && !layout_.checked_sums) continue;
    for (const auto& agg : layout_.aggs) {
      switch (agg.kind) {
        case RadixGroupLayout::AggKind::SumInt:
        case RadixGroupLayout::AggKind::AvgInt:
          if (agg.exact == 3) {
            if (!add.template operator()<Int128>(agg.offset, commit)) return false;
          } else if (!commit) {
            if (agg.exact == 1 && !add.template operator()<int64_t>(agg.offset, false)) return false;
            if (agg.exact == 2 && !add.template operator()<uint64_t>(agg.offset, false)) return false;
          } else {
            const uint64_t sum = static_cast<uint64_t>(FetchLane(row + agg.offset, agg.bytes)) + static_cast<uint64_t>(FetchLane(src + agg.offset, agg.bytes));
            StoreLane(row + agg.offset, static_cast<int64_t>(sum), agg.bytes);
          }
          break;
        case RadixGroupLayout::AggKind::SumDecimal64:
        case RadixGroupLayout::AggKind::AvgDecimal64:
          if (!add.template operator()<int64_t>(agg.offset, commit)) return false;
          break;
        case RadixGroupLayout::AggKind::SumDecimal128:
        case RadixGroupLayout::AggKind::AvgDecimal128:
          if (!add.template operator()<Int128>(agg.offset, commit)) return false;
          break;
        default:
          break;
      }
    }
  }
  return true;
}

size_t RadixGroupState::FoldRuns(WorkerState& w, KernelScratch& scratch, std::span<const Column> input,
                                 uint64_t begin, uint64_t count, Selection selection, size_t rows) try {
  using AggKind = RadixGroupLayout::AggKind;
  if (rows < 64) return 0;
  const size_t K = layout_.keys.size(), A = layout_.aggs.size(), stride = layout_.row_stride;
  const auto row_at = [&](size_t r) { return selection ? uint64_t{(*selection)[r]} : r; };
  auto& changed = w.tile_changed;
  changed.resize(rows);
  MarkKeyChanges(scratch, plan_.keys, input, begin, count, selection, changed);
  const auto too_short = [&] {
    if (RunGauge::Long(rows, std::ranges::count(changed, uint8_t{1}))) return false;
    w.run_gauge.Miss();
    return true;
  };
  if (too_short()) return 0;

  // A staged row says once for each aggregate whether it has a value, and has one count for all. So a run ends where
  // a value to count follows a NULL, or the other way round.
  const auto evaluate = [&](size_t a) {
    const auto& expr = *plan_.values[a]->left;
    if (expr.op == Op::Column) return ColumnVector(expr.type, input[expr.column], begin);
    scratch.next = 0;
    const auto v = Evaluate(scratch, expr, input, begin, count, selection);
    if (const auto err = FirstError(v, {}, count, selection, false)) ThrowFailure(scratch, expr, input, begin, count, *err);
    return v;
  };
  const auto counts = [&](size_t a) {
    return layout_.aggs[a].kind != AggKind::CountRows && layout_.aggs[a].kind != AggKind::KeptNumber &&
        layout_.aggs[a].kind != AggKind::ExtendedScalar64;
  };
  for (size_t a = 0; a < A; ++a) {
    if (!counts(a)) continue;
    const auto v = evaluate(a);
    if (v.validity) for (size_t r = 1; r < rows; ++r) changed[r] |= IsValid(v, row_at(r)) != IsValid(v, row_at(r - 1));
  }
  if (too_short()) return 0;
  w.run_gauge.Hit();
  w.run_starts.clear();
  w.run_rows.clear();
  for (size_t r = 0; r < rows; ++r) {
    if (!changed[r] && r - w.run_starts.back() <= kMaxRepeats) continue;
    w.run_starts.push_back(static_cast<uint32_t>(r));
    w.run_rows.push_back(static_cast<uint32_t>(row_at(r)));
  }
  const size_t runs = w.run_rows.size();
  w.run_starts.push_back(static_cast<uint32_t>(rows));
  const auto* starts = w.run_starts.data();
  auto* staged = w.tile_rows.data();
  std::memset(staged, 0, runs * stride);
  for (size_t i = 0; i < runs; ++i) staged[i * stride + kRepeatOffset] = static_cast<std::byte>(starts[i + 1] - starts[i] - 1);

  std::array<int64_t, kScatterTileRows> lanes;
  for (size_t a = 0; a < A; ++a) {
    const auto& slot = layout_.aggs[a];
    const auto& expr = *plan_.values[a];
    if (slot.kind == AggKind::CountRows) continue;
    const auto v = evaluate(a);
    auto* to = staged + slot.offset;
    const auto put = [&](size_t i, const auto& what) {
      SetValidBit(staged + i * stride, K + a);
      std::memcpy(to + i * stride, &what, sizeof(what));
    };
    if (slot.kind == AggKind::Count) {
      for (size_t i = 0; i < runs; ++i) if (IsValid(v, row_at(starts[i]))) SetValidBit(staged + i * stride, K + a);
      continue;
    }
    if (slot.kind == AggKind::KeptNumber) {
      const RankedNumbers numbers(expr, v);
      const size_t width = slot.input_wide128 ? sizeof(Int128) : sizeof(int64_t);
      for (size_t i = 0; i < runs; ++i) {
        RankedNumbers::Key key, next;
        uint64_t best = 0;
        bool any = false;
        for (size_t r = starts[i]; r < starts[i + 1]; ++r) {
          const uint64_t row = row_at(r);
          if (!numbers.Read(row, next) || (any && !numbers.Before(row, next, numbers.Rank(best, key)))) continue;
          key = next;
          best = row;
          any = true;
        }
        if (!any) continue;
        Int128 value;
        const bool valid = numbers.Value(best, value);
        put(i, numbers.Rank(best, key) | (valid ? kKeptValid : 0));
        std::memcpy(to + i * stride + sizeof(UInt128), &value, width);
      }
      continue;
    }
    const auto type = expr.left->type;
    if (type.id() == TypeId::Decimal128) {
      for (size_t r = 0; r < rows; ++r) lanes[r] = IsValid(v, row_at(r)) ? Lane64(ReadLane(v, row_at(r)), type) : 0;
    } else {
      LoadTile(v, selection, rows, lanes);
    }
    if (slot.kind == AggKind::ExtendedScalar64) {
      const auto fold = [&](auto better) {
        for (size_t i = 0; i < runs; ++i) {
          size_t r = starts[i];
          const size_t end = starts[i + 1];
          if (v.validity) while (r < end && !IsValid(v, row_at(r))) ++r;
          if (r == end) continue;
          auto best = lanes[r];
          if (!v.validity) for (++r; r < end; ++r) best = better(lanes[r], best) ? lanes[r] : best;
          else for (++r; r < end; ++r) if (IsValid(v, row_at(r)) && better(lanes[r], best)) best = lanes[r];
          SetValidBit(staged + i * stride, K + a);
          StoreLane(to + i * stride, best, slot.bytes);
        }
      };
      const bool minimum = expr.op == Op::Min;
      if (type.is_floating()) {
        fold([type, order = minimum ? -1 : 1](int64_t x, int64_t y) { return FloatCompare(FloatValue(x, type), FloatValue(y, type)) == order; });
      } else {
        fold([turn = minimum ? int64_t{0} : int64_t{-1}](int64_t x, int64_t y) { return (x ^ turn) < (y ^ turn); });
      }
      continue;
    }
    // The sum of a run that leaves the type is no error, as other rows can bring it back. Then all rows are staged one by one.
    const auto add_up = [&]<class T, bool checked>() {
      bool overflow = false;
      for (size_t i = 0; i < runs; ++i) {
        if (!IsValid(v, row_at(starts[i]))) continue;
        T sum = 0;
        for (size_t r = starts[i]; r < starts[i + 1]; ++r) {
          if constexpr (checked) overflow |= __builtin_add_overflow(sum, static_cast<T>(lanes[r]), &sum);
          else sum += static_cast<T>(lanes[r]);
        }
        SetValidBit(staged + i * stride, K + a);
        StoreLane(to + i * stride, static_cast<int64_t>(sum), slot.bytes);
      }
      return !overflow;
    };
    const bool fits = !layout_.checked_sums ? add_up.template operator()<uint64_t, false>()
        : slot.exact == 2 ? add_up.template operator()<uint64_t, true>() : add_up.template operator()<int64_t, true>();
    if (!fits) return 0;
  }
  return runs;
} catch (const EngineError& error) {
  if (error.code() == ErrorCode::Cancelled) throw;
  // The rows are staged one by one, which finds the same fault again.
  w.run_gauge.Miss();
  return 0;
}

// Hands over a tile of a grouping that only counts the rows of one whole number. A row needs so little work here that a loop
// for each step of it, as in ScatterBatch, takes most of the time. So this is one loop for all steps. It leaves the same rows
// in the partitions.
template <class T>
void RadixGroupState::ScatterNumber(WorkerState& w, const Vector& v, size_t rows, Selection selection, const auto& batch_row) {
  constexpr uint64_t kPresent = uint64_t{1} << 32, kRepeat = uint64_t{1} << (8 * kRepeatOffset);
  static_assert(kLaneBlock <= kMaxRepeats + 1);  // A run ends with its block, so its length fits.
  const size_t stride = layout_.row_stride, offset = layout_.keys.front().offset;
  LaneBlock lanes;
  for (size_t first = 0; first < rows; first += kLaneBlock) {
    const LaneRows block{first, std::min<uint64_t>(kLaneBlock, rows - first), selection ? selection->data() + first : nullptr};
    LoadLanes(v, block, lanes);
    const auto valid = [&](size_t i) { return !v.validity || IsValid(v, selection ? uint64_t{(*selection)[first + i]} : first + i); };
    for (size_t i = 0; i < block.count;) {
      const size_t begin = i;
      const bool present = valid(i);
      const T key = present ? static_cast<T>(lanes[i]) : T{0};
      while (++i < block.count && valid(i) == present && (!present || static_cast<T>(lanes[i]) == key)) {}
      const uint64_t hash = MixRadixHash64(RadixStepHash(0, RadixNumericLaneHash(key, present)));
      const size_t p = static_cast<uint8_t>(hash >> part_shift_);
      if (w.own_part[p]) [[unlikely]] {
        for (size_t r = begin; r < i; ++r) w.own_rows.push_back(batch_row(first + r));
        continue;
      }
      // The first word of the staged row: hash, validity, repeats.
      const uint64_t head = static_cast<uint32_t>(hash) | (present ? kPresent : 0) | (i - begin - 1) * kRepeat;
      const uint32_t tag = static_cast<uint32_t>(hash >> 32) & 0xffff0000u;
      uint32_t& entry = w.recent[(hash >> 20) & (kRecentSlots - 1)];
      auto& st = w.staging[p];
      const size_t place = entry & 0xffff;
      if (place && place <= st.count && (entry & 0xffff0000u) == tag) {
        auto* staged = st.rows.data() + (place - 1) * stride;
        const uint64_t there = LoadWord(staged);
        const size_t repeats = static_cast<uint8_t>(staged[kRepeatOffset]) + (i - begin);
        if (!((there ^ head) & (kRepeat - 1)) && LoadSlot<T>(staged + offset) == key && repeats <= kMaxRepeats) {
          staged[kRepeatOffset] = static_cast<std::byte>(repeats);
          continue;
        }
      }
      if (st.rows.empty()) st.rows.resize(chunk_rows_ * stride);
      auto* to = st.rows.data() + size_t{st.count} * stride;
      std::memcpy(to, &head, sizeof(head));
      std::memcpy(to + offset, &key, sizeof(key));
      if (++st.count == chunk_rows_) FlushChunkToPartition(w, p);
      else entry = tag | st.count;
    }
  }
}

// The same for one text that is a column.
void RadixGroupState::ScatterText(WorkerState& w, const Column& column, uint64_t begin, size_t rows, Selection selection, const auto& batch_row) {
  constexpr uint64_t kPresent = uint64_t{1} << 32, kRepeat = uint64_t{1} << (8 * kRepeatOffset);
  const size_t stride = layout_.row_stride, offset = layout_.keys.front().offset;
  const StringColumnView view(column);
  const auto get = [&](size_t r) { return view.Get(begin + (selection ? uint64_t{(*selection)[r]} : r)); };
  const uint64_t empty = HashText({});
  // Where equal numbers next to each other mean equal texts: the entries of a dictionary, or the ends of empty texts.
  const auto* dictionary = Dictionary(column);
  const std::byte* numbers = nullptr;
  if (!selection && !column.validity.size()) {
    if (dictionary) numbers = column.values.data() + (column.offset + begin) * sizeof(uint32_t);
    else if (column.offset_width == sizeof(uint32_t)) numbers = column.offsets.data() + (column.offset + begin + 1) * sizeof(uint32_t);
  }
  StringValue next = get(0);
  for (size_t r = 0; r < rows;) {
    const size_t first = r;
    const bool present = next.has_value();
    const std::string_view text = present ? *next : std::string_view();
    ++r;
    if (numbers && (dictionary || text.empty())) {
      const auto number = [&](size_t i) { return LoadSlot<uint32_t>(numbers + i * sizeof(uint32_t)); };
      const auto same = number(first);
      const size_t end = std::min(rows, first + kMaxRepeats + 1);
      while (r < end && number(r) == same) ++r;
    }
    for (; r < rows; ++r) {
      next = get(r);
      if (next.has_value() != present || r - first > kMaxRepeats) break;
      if (present && (next->size() != text.size() || (next->data() != text.data() && std::memcmp(next->data(), text.data(), text.size()) != 0))) break;
    }
    if (text.size() > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "string key exceeds 4 GiB");
    const uint64_t lane = !present ? 0 : text.empty() ? empty : HashText(text);
    const uint64_t hash = MixRadixHash64(RadixStepHash(0, present ? lane : 0x9e3779b97f4a7c15ULL));
    const size_t p = static_cast<uint8_t>(hash >> part_shift_);
    if (w.own_part[p]) [[unlikely]] {
      for (size_t i = first; i < r; ++i) w.own_rows.push_back(batch_row(i));
      continue;
    }
    // The first word of the staged row: hash, validity, repeats, and where its text starts.
    const uint64_t head = static_cast<uint32_t>(hash) | (present ? kPresent : 0) | (r - first - 1) * kRepeat;
    const uint32_t tag = static_cast<uint32_t>(hash >> 32) & 0xffff0000u;
    uint32_t& entry = w.recent[(hash >> 20) & (kRecentSlots - 1)];
    auto& st = w.staging[p];
    if (const size_t place = entry & 0xffff; place && place <= st.count && (entry & 0xffff0000u) == tag) {
      auto* staged = st.rows.data() + (place - 1) * stride;
      const size_t repeats = static_cast<uint8_t>(staged[kRepeatOffset]) + (r - first);
      if (!((LoadWord(staged) ^ head) & (kRepeat - 1)) && LoadWord(staged + offset) == lane && repeats <= kMaxRepeats) {
        const auto [from, to] = HashedTextRange(st.view(), place - 1);
        if (to - from == text.size() && (text.empty() || std::memcmp(st.text.data() + from, text.data(), text.size()) == 0)) {
          staged[kRepeatOffset] = static_cast<std::byte>(repeats);
          continue;
        }
      }
    }
    // Every text starts below 64 KiB, as in ScatterBatch.
    if (st.count && st.text.size() + text.size() >= kChunkTextBytes) FlushChunkToPartition(w, p);
    if (st.text.capacity() < 4096) st.text.reserve(4096);
    if (st.rows.empty()) st.rows.resize(chunk_rows_ * stride);
    auto* to = st.rows.data() + size_t{st.count} * stride;
    const uint64_t word = head | uint64_t{st.text.size()} << (8 * kTextOffset);
    std::memcpy(to, &word, sizeof(word));
    std::memcpy(to + offset, &lane, sizeof(lane));
    st.text.append(text);
    if (++st.count == chunk_rows_ || st.text.size() >= kChunkTextBytes) FlushChunkToPartition(w, p);
    else entry = tag | st.count;
  }
}

std::span<const uint32_t> RadixGroupState::ScatterBatch(size_t worker, KernelScratch& scratch,
                                                        std::span<const Column> input, uint64_t begin,
                                                        uint64_t count, Selection selection,
                                                        size_t drain_rows) {
  const size_t total_rows = selection ? selection->size() : static_cast<size_t>(count);
  if (deferring_.load(std::memory_order_relaxed)) input_rows_.fetch_add(count, std::memory_order_relaxed);
  if (!total_rows) return {};

  auto& w = workers_[worker];
  w.drain_rows = drain_rows;
  w.own_rows.clear();
  if (direct_dict_mode_) {
    ScatterDirectDict(w, input, begin, count, selection);
    return {};
  }
  const size_t K = layout_.keys.size();
  const size_t A = layout_.aggs.size();
  const size_t stride = layout_.row_stride;

  const size_t text_count = layout_.text_offsets.size();
  if (layout_.mergeable && w.recent.empty()) w.recent.assign(kRecentSlots, 0);

  // Keep tile buffers allocated once per worker (<= ~40 KiB, L1/L2 resident).
  const size_t tile_cap = std::min(total_rows, kScatterTileRows);
  if (w.tile_rows.size() < tile_cap * stride) w.tile_rows.resize(tile_cap * stride);
  if (w.tile_h64.size() < tile_cap) w.tile_h64.resize(tile_cap);
  if (w.tile_part.size() < tile_cap) w.tile_part.resize(tile_cap);
  if (w.tile_strs.size() < tile_cap * text_count)
    w.tile_strs.resize(tile_cap * text_count);
  auto& tile_strs = w.tile_strs;

  for (size_t tile_start = 0; tile_start < total_rows; tile_start += kScatterTileRows) {
    const size_t tile_n = std::min(kScatterTileRows, total_rows - tile_start);
    const uint64_t eval_begin = selection ? begin : begin + tile_start;
    const uint64_t eval_count = selection ? count : tile_n;
    Selection tile_sel;
    if (selection) tile_sel = selection->subspan(tile_start, tile_n);
    ReuseScope reuse(scratch, ReuseScope::Outputs(scratch), eval_begin, eval_count, tile_sel);
    auto row_at = [&](size_t r) -> uint64_t { return tile_sel ? (*tile_sel)[r] : r; };
    // The place in the batch of a row of the tile, as a selection gives it to the caller.
    auto batch_row = [&](size_t r) -> uint32_t {
      return selection ? (*selection)[tile_start + r] : static_cast<uint32_t>(tile_start + r);
    };

    const auto evaluate = [&](const BoundExpr& expr) {
      if (expr.op == Op::Column) return ColumnVector(expr.type, input[expr.column], eval_begin);
      scratch.next = 0;
      const auto v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
      if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
        ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
      return v;
    };
    if (layout_.counts_of_number) {
      const auto v = evaluate(*plan_.keys.front());
      WithSlotType(layout_.keys.front().bytes, [&](auto lane) { ScatterNumber<decltype(lane)>(w, v, tile_n, tile_sel, batch_row); });
      continue;
    }
    if (layout_.counts_of_text) {
      ScatterText(w, input[plan_.keys.front()->column], eval_begin, tile_n, tile_sel, batch_row);
      continue;
    }

    std::byte* rows_base = w.tile_rows.data();
    // From here on, `n` staged rows of the tile, each for the row `row_at` or for the run that starts there.
    const bool search = layout_.foldable && w.run_gauge.Look();
    const size_t runs = search ? FoldRuns(w, scratch, input, eval_begin, eval_count, tile_sel, tile_n) : 0;
    const size_t n = runs ? runs : tile_n;
    if (runs) tile_sel = Selection(std::span(w.run_rows).first(runs));
    else std::memset(rows_base, 0, n * stride);
    if (search) reuse.MoveTo(eval_begin, eval_count, tile_sel);  // The search has read the keys.
    uint64_t* h64 = w.tile_h64.data();
    std::memset(h64, 0, n * sizeof(uint64_t));
    if (text_count != 0) {
      w.tile_text_copy.clear();
      std::memset(tile_strs.data(), 0, n * text_count * sizeof(TileStr));
    }

    size_t text_slot_idx = 0;

    // 1. Evaluate keys and accumulate per-row 64-bit hashes.
    uint8_t* parts_out = w.tile_part.data();
    for (size_t c = 0; c < K; ++c) {
      if (c == dividing_keys_) for (size_t r = 0; r < n; ++r) parts_out[r] = static_cast<uint8_t>(MixRadixHash64(h64[r]) >> part_shift_);
      const auto& expr = *plan_.keys[c];
      const auto& slot = layout_.keys[c];
      if (slot.kind == RadixGroupLayout::KeyKind::DictCode) {
        const auto& col = input[expr.column];
        const auto* numbers = col.values.data() + (col.offset + eval_begin) * sizeof(uint32_t);
        const auto* validity = col.validity.size()
            ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
        const uint32_t* canon = key_canonical_[c];
        const auto col_base = col.offset + eval_begin;
        const auto read_code = [&](uint64_t ri) {
          uint32_t code;
          std::memcpy(&code, numbers + ri * sizeof(uint32_t), sizeof(uint32_t));
          return code;
        };
        const auto add = [&](size_t r, uint32_t code) {
          if (canon) code = canon[code];
          std::byte* dst = rows_base + r * stride;
          SetValidBit(dst, c);
          std::memcpy(dst + slot.offset, &code, sizeof(uint32_t));
          h64[r] = RadixStepHash(h64[r], RadixNumericLaneHash(static_cast<int64_t>(code), true));
        };
        if (!validity) {
          if (!tile_sel) {
            for (size_t r = 0; r < n; ++r) add(r, read_code(r));
          } else {
            for (size_t r = 0; r < n; ++r) add(r, read_code((*tile_sel)[r]));
          }
        } else {
          for (size_t r = 0; r < n; ++r) {
            const uint64_t ri = row_at(r);
            if (bits::GetBit(validity, col_base + ri)) add(r, read_code(ri));
            else h64[r] = RadixStepHash(h64[r], 0x9e3779b97f4a7c15ULL);
          }
        }
      } else if (slot.kind == RadixGroupLayout::KeyKind::Text) {
        const size_t ts = text_slot_idx++;
        const auto empty_hash = HashText({});
        if (expr.op == Op::Column) {
          const StringColumnView view(input[expr.column]);
          for (size_t r = 0; r < n; ++r) {
            const auto sv = view.Get(eval_begin + row_at(r));
            uint64_t lane = 0x9e3779b97f4a7c15ULL;
            if (sv) {
              SetValidBit(rows_base + r * stride, c);
              lane = sv->empty() ? empty_hash : HashText(*sv);
              if (layout_.hashed_text_key == c)
                std::memcpy(rows_base + r * stride + slot.offset, &lane, sizeof(lane));
              if (sv->size() > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "string key exceeds 4 GiB");
              tile_strs[r * text_count + ts] = {sv->data(), 0, static_cast<uint32_t>(sv->size())};
            }
            h64[r] = RadixStepHash(h64[r], lane);
          }
        } else {
          scratch.next = 0;
          const auto v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
          if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
            ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
          for (size_t r = 0; r < n; ++r) {
            const uint64_t ri = row_at(r);
            uint64_t lane = 0x9e3779b97f4a7c15ULL;
            if (IsValid(v, ri)) {
              const auto sv = *ReadString(v, ri);
              SetValidBit(rows_base + r * stride, c);
              lane = sv.empty() ? empty_hash : HashText(sv);
              if (layout_.hashed_text_key == c)
                std::memcpy(rows_base + r * stride + slot.offset, &lane, sizeof(lane));
              if (sv.size() > UINT32_MAX || w.tile_text_copy.size() > UINT32_MAX - sv.size())
                throw EngineError(ErrorCode::ResourceLimit, "string key exceeds tile arena");
              const uint32_t off = static_cast<uint32_t>(w.tile_text_copy.size());
              w.tile_text_copy.append(sv);
              tile_strs[r * text_count + ts] = {nullptr, off, static_cast<uint32_t>(sv.size())};
            }
            h64[r] = RadixStepHash(h64[r], lane);
          }
        }
      } else if (slot.kind == RadixGroupLayout::KeyKind::WideDecimal128) {
        scratch.next = 0;
        const auto v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
        if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
          ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
        for (size_t r = 0; r < n; ++r) {
          const uint64_t ri = row_at(r);
          uint64_t lane = 0x9e3779b97f4a7c15ULL;
          if (IsValid(v, ri)) {
            const Int128 dec = ReadLane(v, ri);
            std::byte* dst = rows_base + r * stride;
            SetValidBit(dst, c);
            std::memcpy(dst + slot.offset, &dec, sizeof(Int128));
            lane = HashText({reinterpret_cast<const char*>(&dec), sizeof(Int128)});
          }
          h64[r] = RadixStepHash(h64[r], lane);
        }
      } else {
        // Fixed64 key: fast direct ColumnVector path when expr is a plain non-floating non-decimal column.
        const bool is_float = expr.type.is_floating();
        const bool is_dec = expr.type.id() == TypeId::Decimal128;
        const auto v = evaluate(expr);
        if (!is_float && !is_dec && HasLane(expr.type)) {
          LoadTile(v, tile_sel, n, w.tile_lanes);
          WithSlotType(slot.bytes, [&](auto lane) {
            using T = decltype(lane);
            const auto add = [&, lanes = w.tile_lanes.data(), offset = slot.offset](size_t r) {
              const T val = static_cast<T>(lanes[r]);
              std::byte* dst = rows_base + r * stride;
              SetValidBit(dst, c);
              std::memcpy(dst + offset, &val, sizeof(T));
              h64[r] = RadixStepHash(h64[r], RadixNumericLaneHash(val, true));
            };
            if (!v.validity) for (size_t r = 0; r < n; ++r) add(r);
            else for (size_t r = 0; r < n; ++r) {
              if (IsValid(v, row_at(r))) add(r);
              else h64[r] = RadixStepHash(h64[r], 0x9e3779b97f4a7c15ULL);
            }
          });
        } else {
          for (size_t r = 0; r < n; ++r) {
            const uint64_t ri = row_at(r);
            uint64_t lane = 0x9e3779b97f4a7c15ULL;
            if (IsValid(v, ri)) {
              const Int128 raw = ReadLane(v, ri);
              const int64_t val = !is_float ? Lane64(raw, expr.type)
                                  : expr.type == Type::Float32 ? FloatKey(Float32Value(raw)) : FloatKey(FloatValue(raw, expr.type));
              std::byte* dst = rows_base + r * stride;
              SetValidBit(dst, c);
              std::memcpy(dst + slot.offset, &val, sizeof(int64_t));
              lane = RadixNumericLaneHash(val, true);
            }
            h64[r] = RadixStepHash(h64[r], lane);
          }
        }
      }
    }

    // Finalize hashes and write h32 + partition index.
    const bool by_prefix = dividing_keys_ < K;
    for (size_t r = 0; r < n; ++r) {
      const uint64_t h = MixRadixHash64(h64[r]);
      h64[r] = h;
      const uint32_t h32 = static_cast<uint32_t>(h);
      std::memcpy(rows_base + r * stride, &h32, sizeof(uint32_t));
      if (!by_prefix) parts_out[r] = static_cast<uint8_t>(h >> part_shift_);
    }

    // 2. Evaluate aggregate inputs into tile_rows (and tile_strs for string aggregates).
    for (size_t a = 0; a < A && !runs; ++a) {
      const auto& expr = *plan_.values[a];
      const auto& slot = layout_.aggs[a];
      if (slot.kind == RadixGroupLayout::AggKind::CountRows) continue;
      const size_t bit_idx = K + a;
      if (slot.kind == RadixGroupLayout::AggKind::ExtendedText) {
        const size_t ts = text_slot_idx++;
        if (expr.left->op == Op::Column) {
          const StringColumnView view(input[expr.left->column]);
          for (size_t r = 0; r < n; ++r) {
            if (const auto sv = view.Get(eval_begin + row_at(r))) {
              SetValidBit(rows_base + r * stride, bit_idx);
              if (sv->size() > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "string aggregate exceeds 4 GiB");
              tile_strs[r * text_count + ts] = {sv->data(), 0, static_cast<uint32_t>(sv->size())};
            }
          }
        } else {
          scratch.next = 0;
          const auto v = Evaluate(scratch, *expr.left, input, eval_begin, eval_count, tile_sel);
          if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
            ThrowFailure(scratch, *expr.left, input, eval_begin, eval_count, *err);
          for (size_t r = 0; r < n; ++r) {
            const uint64_t ri = row_at(r);
            if (IsValid(v, ri)) {
              const auto sv = *ReadString(v, ri);
              SetValidBit(rows_base + r * stride, bit_idx);
              if (sv.size() > UINT32_MAX || w.tile_text_copy.size() > UINT32_MAX - sv.size())
                throw EngineError(ErrorCode::ResourceLimit, "string aggregate exceeds tile arena");
              const uint32_t off = static_cast<uint32_t>(w.tile_text_copy.size());
              w.tile_text_copy.append(sv);
              tile_strs[r * text_count + ts] = {nullptr, off, static_cast<uint32_t>(sv.size())};
            }
          }
        }
        continue;
      }

      Vector v;
      if (expr.left->op == Op::Column) {
        v = ColumnVector(expr.left->type, input[expr.left->column], eval_begin);
      } else {
        scratch.next = 0;
        v = Evaluate(scratch, *expr.left, input, eval_begin, eval_count, tile_sel);
        if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
          ThrowFailure(scratch, *expr.left, input, eval_begin, eval_count, *err);
      }
      if (slot.kind == RadixGroupLayout::AggKind::KeptNumber) {
        const RankedNumbers numbers(expr, v);
        const size_t width = slot.input_wide128 ? sizeof(Int128) : sizeof(int64_t);
        for (size_t r = 0; r < n; ++r) {
          const uint64_t row = row_at(r);
          RankedNumbers::Key key;
          if (!numbers.Read(row, key)) continue;
          Int128 value;
          const bool valid = numbers.Value(row, value);
          std::byte* dst = rows_base + r * stride;
          SetValidBit(dst, bit_idx);
          const auto rank = numbers.Rank(row, key) | (valid ? kKeptValid : 0);
          std::memcpy(dst + slot.offset, &rank, sizeof(rank));
          std::memcpy(dst + slot.offset + sizeof(rank), &value, width);  // The low bytes come first.
        }
        continue;
      }
      if (slot.kind == RadixGroupLayout::AggKind::RowState) {
        const size_t ts = text_slot_idx++;
        for (size_t r = 0; r < n; ++r) {
          const uint64_t ri = row_at(r);
          if (!IsValid(v, ri) || !Collects(v, ri)) continue;
          const size_t off = w.tile_text_copy.size();
          AppendRowState(expr, v, ri, w.tile_text_copy);
          if (w.tile_text_copy.size() > UINT32_MAX)
            throw EngineError(ErrorCode::ResourceLimit, "aggregate values exceed tile arena");
          SetValidBit(rows_base + r * stride, bit_idx);
          tile_strs[r * text_count + ts] = {nullptr, static_cast<uint32_t>(off),
                                            static_cast<uint32_t>(w.tile_text_copy.size() - off)};
        }
        continue;
      }
      if (slot.kind == RadixGroupLayout::AggKind::Count) {
        if (!v.validity) {
          for (size_t r = 0; r < n; ++r) SetValidBit(rows_base + r * stride, bit_idx);
        } else {
          for (size_t r = 0; r < n; ++r) {
            if (IsValid(v, row_at(r))) SetValidBit(rows_base + r * stride, bit_idx);
          }
        }
        continue;
      }
      if (slot.input_wide128) {
        for (size_t r = 0; r < n; ++r) {
          const uint64_t ri = row_at(r);
          if (IsValid(v, ri)) {
            const Int128 val = ReadLane(v, ri);
            std::byte* dst = rows_base + r * stride;
            SetValidBit(dst, bit_idx);
            std::memcpy(dst + slot.offset, &val, sizeof(Int128));
          }
        }
      } else if (HasLane(expr.left->type)) {
        LoadTile(v, tile_sel, n, w.tile_lanes);
        WithSlotType(slot.bytes, [&](auto lane) {
          using T = decltype(lane);
          const auto add = [&, lanes = w.tile_lanes.data(), offset = slot.offset](size_t r) {
            const T val = static_cast<T>(lanes[r]);
            std::byte* dst = rows_base + r * stride;
            SetValidBit(dst, bit_idx);
            std::memcpy(dst + offset, &val, sizeof(T));
          };
          if (!v.validity) for (size_t r = 0; r < n; ++r) add(r);
          else for (size_t r = 0; r < n; ++r) if (IsValid(v, row_at(r))) add(r);
        });
      } else if (!v.validity && !tile_sel && v.kind == Vector::Decimal64) {
        const auto* src = v.values + v.offset * sizeof(int64_t);
        for (size_t r = 0; r < n; ++r) {
          std::byte* dst = rows_base + r * stride;
          SetValidBit(dst, bit_idx);
          std::memcpy(dst + slot.offset, src + r * sizeof(int64_t), sizeof(int64_t));
        }
      } else if (!v.validity && !tile_sel && v.kind == Vector::Decimal32) {
        const auto* src = v.values + v.offset * sizeof(int32_t);
        for (size_t r = 0; r < n; ++r) {
          int32_t v32;
          std::memcpy(&v32, src + r * sizeof(int32_t), sizeof(int32_t));
          const int64_t val = v32;
          std::byte* dst = rows_base + r * stride;
          SetValidBit(dst, bit_idx);
          std::memcpy(dst + slot.offset, &val, sizeof(int64_t));
        }
      } else {
        for (size_t r = 0; r < n; ++r) {
          const uint64_t ri = row_at(r);
          if (IsValid(v, ri)) {
            const int64_t val = Lane64(ReadLane(v, ri), expr.left->type);
            std::byte* dst = rows_base + r * stride;
            SetValidBit(dst, bit_idx);
            std::memcpy(dst + slot.offset, &val, sizeof(int64_t));
          }
        }
      }
    }

    // 3. Scatter tile rows into per-partition staging chunks. A row first
    // looks for its key among the rows there. If it finds none, `entry` is
    // where to note its own place.
    auto tag = [&](size_t r) { return static_cast<uint32_t>(h64[r] >> 32) & 0xffff0000u; };
    const bool look = layout_.mergeable && !w.tiles_without_look;
    size_t joined = 0;
    if (w.tiles_without_look) --w.tiles_without_look;
    auto merged = [&](size_t p, size_t r, uint32_t*& entry) {
      if (!look) return false;
      const auto* src = rows_base + r * stride;
      entry = &w.recent[((h64[r] >> 20) ^ (static_cast<size_t>(src[4]) * 0x9e5)) & (kRecentSlots - 1)];
      auto& st = w.staging[p];
      const size_t place = *entry & 0xffff;
      return place && place <= st.count && (*entry & 0xffff0000u) == tag(r) &&
             MergeStagedRow(st, place - 1, src, w.tile_text_copy, tile_strs.data() + r * text_count);
    };
    for (size_t r = 0; r < n; ++r) {
      size_t p = parts_out[r];
      if (by_prefix && crowded_[p].load(std::memory_order_relaxed)) [[unlikely]] p = FurtherPartition(h64[r]);
      if (w.own_part[p]) {
        for (size_t i = runs ? w.run_starts[r] : r, end = runs ? w.run_starts[r + 1] : r + 1; i < end; ++i)
          w.own_rows.push_back(batch_row(i));
        continue;
      }
      uint32_t* entry = nullptr;
      if (merged(p, r, entry)) {
        ++joined;
        continue;
      }
      auto& st = w.staging[p];
      const auto* texts = tile_strs.data() + r * text_count;
      if (text_count) {
        // Every string starts below 64 KiB. A longer string has a chunk
        // to itself, so its start still fits and its end is the chunk size.
        size_t row_text = 0;
        for (size_t ts = 0; ts < text_count; ++ts) row_text += texts[ts].length;
        if (row_text > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "row text exceeds 4 GiB staging limit");
        if (st.count && st.text.size() + row_text >= kChunkTextBytes) FlushChunkToPartition(w, p);
        if (st.text.capacity() < 4096) st.text.reserve(4096);
      }
      if (st.rows.empty()) st.rows.resize(chunk_rows_ * stride);
      auto* dst = st.rows.data() + static_cast<size_t>(st.count) * stride;
      std::memcpy(dst, rows_base + r * stride, stride);
      // Store the start of every field, including NULL. The next offset
      // also terminates the first key, whose slot holds its hash.
      for (size_t ts = 0; ts < text_count; ++ts) {
        if (ts == 0 && layout_.hashed_text_key != SIZE_MAX) {
          const auto offset = static_cast<uint16_t>(st.text.size());
          std::memcpy(dst + kTextOffset, &offset, sizeof(offset));
        } else {
          const RadixGroupLayout::StrRef ref{static_cast<uint32_t>(st.text.size()), texts[ts].length};
          std::memcpy(dst + layout_.text_offsets[ts], &ref, sizeof(ref));
        }
        if (texts[ts].length) st.text.append(texts[ts].Resolve(w.tile_text_copy));
      }
      ++st.count;
      if (st.count == chunk_rows_ || st.text.size() >= kChunkTextBytes) FlushChunkToPartition(w, p);
      else if (entry) *entry = tag(r) | st.count;
    }
    if (look && (!layout_.extreme_texts.empty() || !layout_.extreme_numbers.empty())) {
      w.look_backoff = joined >= n / 4 ? 0 : std::clamp<uint32_t>(2 * w.look_backoff, 1, 64);
      w.tiles_without_look = w.look_backoff;
    }
  }
  return w.own_rows;
}

void RadixGroupState::FinishWorkerFlush(size_t worker) {
  auto& w = workers_[worker];
  if (w.eof_flushed) return;
  w.eof_flushed = true;
  if (direct_dict_mode_) {
    if (w.direct_null_count) {
      direct_null_count_.fetch_add(w.direct_null_count, std::memory_order_relaxed);
      w.direct_null_count = 0;
    }
    if (direct_distinct_mode_) return;
    if (!w.direct_low_counts.empty()) {
      for (uint32_t i = 0; i < kDirectLowCodes; ++i) {
        if (const uint64_t c = w.direct_low_counts[i]) {
          direct_low_counts_[i].fetch_add(c, std::memory_order_relaxed);
          w.direct_low_counts[i] = 0;
        }
      }
      std::pmr::vector<uint64_t>(table_resource_).swap(w.direct_low_counts);
    }
    for (size_t p = 0; p < num_partitions_; ++p) {
      auto& st = w.direct_staging[p];
      if (st.count) {
        DirectChunk rem(table_resource_);
        rem.codes.swap(st.codes);
        rem.count = st.count;
        rem.queued_bytes = rem.codes.capacity() * sizeof(uint32_t);
        const size_t added_rows = rem.count;
        const size_t added_bytes = rem.queued_bytes;
        auto& part = partitions_[p];
        try {
          std::lock_guard lock(part.mu);
          part.direct_queue.push_back(std::move(rem));
          part.queued_rows.fetch_add(added_rows, std::memory_order_relaxed);
        } catch (...) {
          st.codes.swap(rem.codes);
          throw;
        }
        st.count = 0;
        queued_bytes_.fetch_add(added_bytes, std::memory_order_relaxed);
      } else if (!st.codes.empty()) {
        std::pmr::vector<uint32_t>(table_resource_).swap(st.codes);
      }
    }
    return;
  }
  for (size_t p = 0; p < w.blocks.size(); ++p) QueueBlock(w.blocks[p], p);
  std::pmr::vector<StagedChunk>(table_resource_).swap(w.blocks);
  for (size_t p = 0; p < w.staging.size(); ++p) {
    auto& st = w.staging[p];
    if (st.count) {
      StagedChunk rem(table_resource_);
      std::swap(rem.rows, st.rows);
      rem.text.swap(st.text);
      rem.count = st.count;
      st.count = 0;
      rem.queued_bytes = rem.rows.capacity() + (!layout_.text_offsets.empty() ? rem.text.capacity() + 1 : 0);
      queued_bytes_.fetch_add(rem.queued_bytes, std::memory_order_relaxed);
      auto& part = partitions_[p];
      std::lock_guard lock(part.mu);
      part.queue.push_back(std::move(rem));
      part.queued_rows.fetch_add(rem.count, std::memory_order_relaxed);
    } else {
      st.rows.Release();
      std::pmr::string(table_resource_).swap(st.text);
    }
  }
  std::pmr::vector<uint32_t>(table_resource_).swap(w.recent);
  std::pmr::vector<std::byte>(table_resource_).swap(w.tile_rows);
  std::pmr::vector<uint64_t>(table_resource_).swap(w.tile_h64);
  std::pmr::vector<uint8_t>(table_resource_).swap(w.tile_part);
  std::pmr::vector<TileStr>(table_resource_).swap(w.tile_strs);
  std::pmr::string(table_resource_).swap(w.tile_text_copy);
  std::pmr::vector<uint8_t>(table_resource_).swap(w.tile_changed);
  std::pmr::vector<uint32_t>(table_resource_).swap(w.run_starts);
  std::pmr::vector<uint32_t>(table_resource_).swap(w.run_rows);
  std::pmr::vector<uint32_t>(table_resource_).swap(w.own_rows);
  std::pmr::vector<uint8_t>(table_resource_).swap(w.own_part);
}

size_t RadixGroupState::PendingRows() const {
  size_t rows = 0;
  for (const auto& part : partitions_) rows += part.queued_rows.load(std::memory_order_relaxed);
  for (const auto& w : workers_) {
    for (const auto& st : w.staging) rows += st.count;
    for (const auto& st : w.blocks) rows += st.count;
    for (const auto& st : w.direct_staging) rows += st.count;
  }
  return rows;
}

size_t RadixGroupState::PendingBytes() const {
  size_t bytes = queued_bytes_.load(std::memory_order_relaxed);
  for (const auto& w : workers_) {
    for (const auto* chunks : {&w.staging, &w.blocks}) for (const auto& st : *chunks) bytes += DataBytes(st);
    for (const auto& st : w.direct_staging) bytes += static_cast<size_t>(st.count) * sizeof(uint32_t);
  }
  return bytes;
}

// Single-text-key partitions intern each non-null key exactly once. The
// first NULL leaves a gap in pool order. Both staged rows and worker
// partials reach this method in the order their keys were interned.
uint32_t GroupState::MapTextKey(uint32_t& null_group, int64_t key, uint8_t valid) {
  if (!valid && null_group == UINT32_MAX) null_group = static_cast<uint32_t>(keys_.size());
  const auto id = valid ? static_cast<uint32_t>(key) + (key >= null_group) : null_group;
  if (id < keys_.size()) return id;
  assert(id == keys_.size());
  partition_indexed_ = true;
  keys_.push_back(key);
  valid_.push_back(valid);
  if (aggregate_count_) accumulators_.resize(CheckedSize(keys_.size(), aggregate_count_));
  if (decimal_count_) decimal_sums_.resize(CheckedSize(keys_.size(), decimal_count_));
  return id;
}

void RadixGroupState::EnsurePartitionInitialized(size_t p) {
  auto& part = partitions_[p];
  // If there is no memory for one of these, all are made again the next time.
  if (!targets_[p].state) {
    targets_[p].Init(table_resource_, plan_);
    if (has_dict_codes_) {
      try {
        targets_[p].state->SetKeyDictionaries(key_dictionaries_);
      } catch (...) {
        targets_[p].Reset();
        throw;
      }
    }
  }
  if (part.swiss || (layout_.keys.size() == 1 && layout_.keys.front().kind == RadixGroupLayout::KeyKind::Text)) return;
  part.temp.emplace(table_resource_, 8 * SwissTable::kMiniBatchLength);
  part.swiss.emplace(table_resource_);
}

void RadixGroupState::MergePartitionPartials(size_t p, const Batch& batch) {
  auto& part = partitions_[p];
  auto& state = *targets_[p].state;
  if (!part.swiss) {
    // Decode single-text-key handover records directly into the partition's
    // string pool and accumulators without building a temporary GroupState.
    state.MergePartialsTextKey(batch, part.null_group);
    return;
  }
  state.MergePartialsWithSwiss(batch, *part.swiss, *part.temp);
}

template <class Take>
void RadixGroupState::EachChunk(const StagedChunk& block, Take take) const {
  if (!block.packed) return take(block.view());
  for (const auto* at = block.rows.begin(); at < block.rows.end();) {
    PackedChunk head;
    std::memcpy(&head, at, sizeof(head));
    const auto* rows = at + sizeof(head);
    take(StagedRows{rows, {reinterpret_cast<const char*>(rows + head.rows * layout_.row_stride), head.text_bytes}, head.rows});
    at += head.size(layout_.row_stride);
  }
}

void RadixGroupState::IngestStagedChunk(size_t p, const StagedChunk& chunk,
                                        std::pmr::vector<int64_t>& kbuf,
                                        std::pmr::vector<uint8_t>& vbuf,
                                        std::pmr::vector<uint32_t>& hbuf,
                                        std::pmr::vector<uint32_t>& gids) {
  EachChunk(chunk, [&](const StagedRows& rows) { IngestStagedRows(p, rows, kbuf, vbuf, hbuf, gids); });
}

void RadixGroupState::IngestStagedRows(size_t p, const StagedRows& chunk,
                                       std::pmr::vector<int64_t>& kbuf,
                                       std::pmr::vector<uint8_t>& vbuf,
                                       std::pmr::vector<uint32_t>& hbuf,
                                       std::pmr::vector<uint32_t>& gids) {
  const size_t n = chunk.count;
  if (!n) return;
  auto& part = partitions_[p];
  auto& state = *targets_[p].state;
  const size_t K = layout_.keys.size();
  const size_t A = layout_.aggs.size();
  const size_t stride = layout_.row_stride;
  const std::byte* rows = chunk.rows;

  kbuf.resize(n * K);
  vbuf.resize(n * K);
  hbuf.resize(n);
  gids.resize(n);

  const size_t text_key = layout_.hashed_text_key;
  auto text_hash = [&](size_t r) {
    uint64_t hash;
    std::memcpy(&hash, rows + r * stride + layout_.keys[text_key].offset, sizeof(hash));
    return hash;
  };
  // Start the slot loads together, then fetch likely entries and their
  // bytes. Group IDs aren't needed yet, so reuse their buffer for the
  // candidates. Intern always probes the current table and checks the key.
  if (text_key != SIZE_MAX) {
    const auto empty_hash = HashText({});
    for (size_t r = 0; r < n; ++r) {
      const auto hash = text_hash(r);
      if (hash != empty_hash) state.strings.PrefetchSlot(hash);
    }
    for (size_t r = 0; r < n; ++r) {
      const auto hash = text_hash(r);
      gids[r] = hash == empty_hash ? 0 : state.strings.PrefetchCandidate(hash);
    }
  }
  for (size_t r = 0; r < n; ++r) std::memcpy(&hbuf[r], rows + r * stride, sizeof(uint32_t));
  // One key at a time, so that a loop does not ask for its kind and width again for each row.
  for (size_t c = 0; c < K; ++c) {
    const auto& ks = layout_.keys[c];
    const auto each = [&, offset = ks.offset](auto read) {
      for (size_t r = 0; r < n; ++r) {
        const std::byte* src = rows + r * stride;
        const bool present = GetValidBit(src, c);
        vbuf[r * K + c] = present;
        kbuf[r * K + c] = present ? read(r, src + offset) : 0;
      }
    };
    if (ks.kind == RadixGroupLayout::KeyKind::DictCode) {
      each([](size_t, const std::byte* from) { return static_cast<int64_t>(LoadSlot<uint32_t>(from)); });
    } else if (ks.kind == RadixGroupLayout::KeyKind::Fixed64) {
      WithSlotType(ks.bytes, [&](auto lane) {
        each([](size_t, const std::byte* from) { return static_cast<int64_t>(LoadSlot<decltype(lane)>(from)); });
      });
    } else if (c == text_key) {
      int64_t empty_id = -1;
      each([&](size_t r, const std::byte*) -> int64_t {
        constexpr size_t kByteLookahead = 12;
        if (r + kByteLookahead < n) {
          if (const auto candidate = gids[r + kByteLookahead])
            __builtin_prefetch(state.strings.Get(candidate - 1).data(), 0, 1);
        }
        const auto [off, end] = HashedTextRange(chunk, r);
        const std::string_view sv(chunk.text.data() + off, end - off);
        if (!sv.empty()) return state.strings.Intern(sv, text_hash(r));
        // The offsets alone identify an empty string, and every one in this chunk has the same ID.
        if (empty_id < 0) empty_id = state.strings.Intern(sv, text_hash(r));
        return empty_id;
      });
    } else if (ks.kind == RadixGroupLayout::KeyKind::Text) {
      each([&](size_t, const std::byte* from) -> int64_t {
        RadixGroupLayout::StrRef ref;
        std::memcpy(&ref, from, sizeof(ref));
        // Each partition already has its own string pool. A second cache
        // can cost 4 MiB per partition even when most keys are new.
        return state.strings.Intern({chunk.text.data() + ref.offset, ref.length});
      });
    } else {
      each([&](size_t, const std::byte* from) -> int64_t {
        const std::string_view bytes(reinterpret_cast<const char*>(from), sizeof(Int128));
        return state.InternKey(bytes);
      });
    }
  }

  const size_t known = state.size();
  if (!part.swiss) {
    for (size_t r = 0; r < n; ++r)
      gids[r] = state.MapTextKey(part.null_group, kbuf[r], vbuf[r]);
  } else
  {
    state.MapKeysWithSwiss(*part.swiss, *part.temp, kbuf, vbuf, hbuf, gids);
  }

  // How many input rows a staged row stands for.
  const bool merged = layout_.mergeable || layout_.foldable;
  auto repeats = [=](size_t r) -> uint64_t {
    return merged ? 1 + static_cast<uint64_t>(rows[r * stride + kRepeatOffset]) : 1;
  };
  auto* accs = state.accumulators().data();
  // A group's part of each array is a load that misses the cache once there are many groups. Started for a later row, these
  // loads overlap. New groups were just written, so they are there already.
  const bool ahead = state.AccumulatorBytes() >= kLargeArrays && 2 * (state.size() - known) < n;
  const auto each_row = [&](size_t a, bool decimals, auto add) {
    if (!ahead) {
      for (size_t r = 0; r < n; ++r) add(r);
      return;
    }
    for (size_t r = 0; r < n; ++r) {
      if (r + kGroupAhead < n) {
        const uint32_t later = gids[r + kGroupAhead];
        __builtin_prefetch(accs + static_cast<size_t>(later) * A + a, 1);
        if (decimals) __builtin_prefetch(&state.Decimal(later, a), 1);
      }
      add(r);
    }
  };
  for (size_t a = 0; a < A; ++a) {
    const auto& as = layout_.aggs[a];
    const auto& expr = *plan_.values[a];
    const size_t bit_idx = K + a;
    if (expr.op == Op::Collect && (as.kind == RadixGroupLayout::AggKind::ExtendedScalar64 ||
                                   as.kind == RadixGroupLayout::AggKind::ExtendedDecimal128)) {
      // A staged lane starts with the bytes that a quantile needs. A small
      // decimal from Arrow still needs the same range check as a column.
      const auto& type = expr.left->type;
      const auto width = VisitCollectedType(type, [](auto v) { return sizeof(v); });
      const bool narrow = type.id() == TypeId::Decimal128 && width == sizeof(int64_t);
      const RowStates to{gids.data(), accs + a, A, nullptr, 0, state.aggregate_storage};
      CollectGroupedNumbers(to, n, width, [&](size_t r) -> const char* {
        const auto* src = rows + r * stride;
        if (!GetValidBit(src, bit_idx)) return nullptr;
        if (narrow) Lane64(LoadSlot<Int128>(src + as.offset), type);
        return reinterpret_cast<const char*>(src + as.offset);
      });
      continue;
    }
    switch (as.kind) {
      case RadixGroupLayout::AggKind::CountRows:
        each_row(a, false, [&](size_t r) { accs[static_cast<size_t>(gids[r]) * A + a].count += repeats(r); });
        break;
      case RadixGroupLayout::AggKind::Count:
        each_row(a, false, [&](size_t r) {
          if (GetValidBit(rows + r * stride, bit_idx)) accs[static_cast<size_t>(gids[r]) * A + a].count += repeats(r);
        });
        break;
      case RadixGroupLayout::AggKind::SumInt:
        if (as.exact == 3) {
          each_row(a, false, [&, offset = as.offset](size_t r) {
            const std::byte* src = rows + r * stride;
            if (GetValidBit(src, bit_idx)) AddExact(accs[static_cast<size_t>(gids[r]) * A + a], LoadSlot<Int128>(src + offset), true);
          });
          break;
        }
        if (as.exact) {
          each_row(a, false, [&, offset = as.offset, is_unsigned = as.exact == 2](size_t r) {
            const std::byte* src = rows + r * stride;
            if (GetValidBit(src, bit_idx)) AddExactLane(accs[static_cast<size_t>(gids[r]) * A + a], LoadSlot<int64_t>(src + offset), is_unsigned);
          });
          break;
        }
        WithSlotType(as.bytes, [&, offset = as.offset](auto lane) {
          each_row(a, false, [&](size_t r) {
            const std::byte* src = rows + r * stride;
            if (!GetValidBit(src, bit_idx)) return;
            const int64_t val = LoadSlot<decltype(lane)>(src + offset);
            auto& target = accs[static_cast<size_t>(gids[r]) * A + a];
            target.count += repeats(r);
            target.sum += static_cast<uint64_t>(val);
          });
        });
        break;
      case RadixGroupLayout::AggKind::AvgInt:
        WithSlotType(as.bytes, [&, offset = as.offset](auto lane) {
          each_row(a, false, [&](size_t r) {
            const std::byte* src = rows + r * stride;
            if (!GetValidBit(src, bit_idx)) return;
            const int64_t val = LoadSlot<decltype(lane)>(src + offset);
            auto& target = accs[static_cast<size_t>(gids[r]) * A + a];
            AddNarrowAverage(target, state.aggregate_storage, expr.left->type, val, repeats(r));
          });
        });
        break;
      case RadixGroupLayout::AggKind::SumDecimal64:
      case RadixGroupLayout::AggKind::AvgDecimal64: {
        bool overflow = false;
        each_row(a, true, [&](size_t r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) return;
          const int64_t val = LoadSlot<int64_t>(src + as.offset);
          const uint32_t gid = gids[r];
          auto& target = accs[static_cast<size_t>(gid) * A + a];
          const auto added = repeats(r);
          overflow |= added > UINT64_MAX - target.count;
          target.count += added;
          state.Decimal(gid, a).Add(Int128{val});
        });
        if (overflow) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
        break;
      }
      case RadixGroupLayout::AggKind::SumDecimal128:
      case RadixGroupLayout::AggKind::AvgDecimal128: {
        bool overflow = false;
        each_row(a, true, [&](size_t r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) return;
          Int128 val;
          std::memcpy(&val, src + as.offset, sizeof(Int128));
          const uint32_t gid = gids[r];
          auto& target = accs[static_cast<size_t>(gid) * A + a];
          const auto added = repeats(r);
          overflow |= added > UINT64_MAX - target.count;
          target.count += added;
          state.Decimal(gid, a).Add(val);
        });
        if (overflow) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
        break;
      }
      case RadixGroupLayout::AggKind::ExtendedScalar64:
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) continue;
          const int64_t val = FetchLane(src + as.offset, as.bytes);
          const uint32_t gid = gids[r];
          const Vector sv{.kind = Vector::Scalar, .scalar = val};
          AccumulateExtended(expr, sv, 0, accs[static_cast<size_t>(gid) * A + a],
                             WideAggregate(expr) ? &state.Decimal(gid, a) : nullptr,
                             state.aggregate_storage, &state.kept_strings);
        }
        break;
      case RadixGroupLayout::AggKind::ExtendedDecimal128:
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) continue;
          Int128 val;
          std::memcpy(&val, src + as.offset, sizeof(Int128));
          const uint32_t gid = gids[r];
          const Vector sv{.kind = Vector::DecimalScalar, .decimal = val};
          AccumulateExtended(expr, sv, 0, accs[static_cast<size_t>(gid) * A + a],
                             WideAggregate(expr) ? &state.Decimal(gid, a) : nullptr,
                             state.aggregate_storage, &state.kept_strings);
        }
        break;
      case RadixGroupLayout::AggKind::KeptNumber:
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) continue;
          UInt128 rank;
          std::memcpy(&rank, src + as.offset, sizeof(rank));
          RankedNumber next{rank & ~kKeptValid, 0, (rank & kKeptValid) != 0};
          if (as.input_wide128) {
            std::memcpy(&next.value, src + as.offset + sizeof(rank), sizeof(Int128));
          } else {
            int64_t value;
            std::memcpy(&value, src + as.offset + sizeof(rank), sizeof(value));
            next.value = expr.type == Type::UInt64 ? Int128{static_cast<uint64_t>(value)} : Int128{value};
          }
          KeepNumber(accs[static_cast<size_t>(gids[r]) * A + a], state.Decimal(gids[r], a), next);
        }
        break;
      case RadixGroupLayout::AggKind::RowState:
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          PrefetchStored(accs + a, A, state.aggregate_storage, gids, r);
          if (!GetValidBit(src, bit_idx)) continue;
          RadixGroupLayout::StrRef ref;
          std::memcpy(&ref, src + as.offset, sizeof(ref));
          MergeCollected(expr, accs[static_cast<size_t>(gids[r]) * A + a], state.aggregate_storage,
                         {chunk.text.data() + ref.offset, ref.length}, 1);
        }
        break;
      case RadixGroupLayout::AggKind::ExtendedText: {
        Vector sv{};
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) continue;
          RadixGroupLayout::StrRef ref;
          std::memcpy(&ref, src + as.offset, sizeof(ref));
          const uint32_t gid = gids[r];
          sv.string_literal = std::string_view(chunk.text.data() + ref.offset, ref.length);
          AccumulateExtended(expr, sv, 0, accs[static_cast<size_t>(gid) * A + a],
                             nullptr, state.aggregate_storage, &state.kept_strings);
        }
        break;
      }
    }
  }
}

// Arrays that double can take twice the memory that they need. A query whose groups
// fit without a wait must also fit after one. So if there is no room to double the
// tables of all partitions, they grow in smaller steps. The same holds if a grouping
// goes to disk that has no room.
RadixGroupState::Room RadixGroupState::MakeRoom(size_t p, size_t rows, size_t text_bytes) {
  auto& state = *targets_[p].state;
  auto& lookup = partitions_[p].swiss;
  // Small steps copy the arrays often, so the query asks for more memory before it takes them.
  const bool tight = (block_bytes_ || room_) && budget_->state()->StaysShort([&] { return GrowsTight(state, FreeBytes()); });
  if (lookup) lookup->share(FreeBytes(), num_partitions_);
  uint64_t bytes = 0;
  if (asks_) {
    const auto arrays = state.GrowthOfPartition(rows, tight);
    bytes = arrays.more + arrays.moved + text_bytes + (lookup ? lookup->GrowthBytes(rows) : 0);
  }
  auto room = Ask(bytes);
  if (room && tight) state.ReserveMore(rows);
  return room;
}

uint64_t RadixGroupState::BytesToFinish() const {
  const auto free = FreeBytes();
  uint64_t bytes = PendingBytes() + PartialBytes();
  if (direct_dict_mode_) {
    if (direct_distinct_mode_) return bytes;
    const uint64_t per_part = uint64_t{direct_bucket_span_} * sizeof(uint32_t);
    for (size_t p = 0; p < num_partitions_; ++p) {
      if (partitions_[p].direct_counts.empty() && partitions_[p].direct_counts64.empty())
        bytes += per_part;
    }
    return bytes;
  }
  std::vector<uint64_t> moved;
  for (size_t p = 0; p < targets_.size(); ++p) {
    size_t rows = partitions_[p].queued_rows.load(std::memory_order_relaxed);
    for (const auto& w : workers_) rows += w.staging[p].count + (p < w.blocks.size() ? w.blocks[p].count : 0);
    if (!rows || !targets_[p].state) {
      bytes += rows * group_bytes_;
      continue;
    }
    const auto& state = *targets_[p].state;
    const auto arrays = state.GrowthOfPartition(rows, GrowsTight(state, free));
    const auto& lookup = partitions_[p].swiss;
    bytes += arrays.more;
    moved.push_back(arrays.moved + (lookup ? lookup->GrowthBytes(rows) : 0));
  }
  // Each context groups one partition at a time.
  std::ranges::sort(moved, std::greater{});
  for (size_t i = 0; i < std::min(moved.size(), workers_.size()); ++i) bytes += moved[i];
  return bytes;
}

size_t RadixGroupState::DrainPartitionPass(size_t p, size_t max_rows) {
  auto& part = partitions_[p];
  auto& kbuf = part.drain_kbuf;
  auto& vbuf = part.drain_vbuf;
  auto& hbuf = part.drain_hbuf;
  auto& gids = part.drain_gids;
  auto& partials = part.drain_partials;
  auto& chunks = part.drain_chunks;

  if (Full()) return 0;
  partials.clear();
  chunks.clear();
  size_t rows = 0;
  {
    std::lock_guard lock(part.mu);
    // Deferred rows wait. The groups that contexts handed over do not: encoded, a
    // group takes more memory than in its table.
    const bool rows_wait = deferring_.load(std::memory_order_relaxed) && !part.drains.load(std::memory_order_relaxed);
    if (part.partial_batches.empty() && (part.queue.empty() || rows_wait)) return 0;
    part.arrived_rows = 0;
    const size_t queued = part.queued_rows.load(std::memory_order_relaxed);
    if (queued <= max_rows && !rows_wait) {
      partials.swap(part.partial_batches);
      chunks.swap(part.queue);
      part.queued_rows.store(0, std::memory_order_relaxed);
      part.waiting_bytes = 0;
      rows = queued;
    } else {
      // More is queued than this caller may group. Take whole batches and
      // chunks until the rows are enough, and leave the others for a later pass.
      auto take = [&](auto& from, auto& to, auto count) {
        while (rows < max_rows && !from.empty()) {
          rows += count(from.back());
          to.push_back(std::move(from.back()));
          from.pop_back();
        }
      };
      take(part.partial_batches, partials, [](const Batch& batch) { return size_t(batch.num_rows()); });
      if (!rows_wait) take(part.queue, chunks, [&](const StagedChunk& chunk) {
        part.waiting_bytes -= DataBytes(chunk);
        return size_t(chunk.count);
      });
      part.queued_rows.store(queued - std::min(queued, rows), std::memory_order_relaxed);
      assert(!part.queue.empty() || !part.waiting_bytes);
    }
  }
  size_t popped_bytes = 0;
  for (const auto& batch : partials) partial_bytes_.fetch_sub(EncodedBytes(batch), std::memory_order_relaxed);
  for (const auto& ch : chunks) popped_bytes += ch.queued_bytes;
  if (popped_bytes) queued_bytes_.fetch_sub(popped_bytes, std::memory_order_relaxed);

  EnsurePartitionInitialized(p);
  // Without room for the table to grow, what is left waits again, until it goes to disk.
  const auto put_back = [&](size_t next_partial, size_t next_chunk) {
    std::lock_guard lock(part.mu);
    size_t left = 0, bytes = 0;
    for (auto& batch : std::span(partials).subspan(next_partial)) {
      left += batch.num_rows();
      partial_bytes_.fetch_add(EncodedBytes(batch), std::memory_order_relaxed);
      part.partial_batches.push_back(std::move(batch));
    }
    for (auto& ch : std::span(chunks).subspan(next_chunk)) {
      left += ch.count;
      bytes += ch.queued_bytes;
      part.waiting_bytes += DataBytes(ch);
      part.queue.push_back(std::move(ch));
    }
    queued_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    part.queued_rows.fetch_add(left, std::memory_order_relaxed);
    partials.clear();
    chunks.clear();
    return rows - left;
  };
  for (size_t i = 0; i < partials.size(); ++i) {
    const auto room = MakeRoom(p, partials[i].num_rows(), EncodedBytes(partials[i]));
    if (!room) return put_back(i, 0);
    MergePartitionPartials(p, partials[i]);
  }
  partials.clear();
  const bool sample = p == kSampledPartition && deferring_.load(std::memory_order_relaxed);
  const uint64_t filled_before = targets_[p].state->FilledBytes();
  for (size_t i = 0; i < chunks.size(); ++i) {
    auto& ch = chunks[i];
    const auto room = MakeRoom(p, ch.count, ch.text_bytes());
    if (!room) return put_back(0, i);
    if (sample) sampled_input_rows_.fetch_add(ch.count, std::memory_order_relaxed);
    part.grouped_bytes += DataBytes(ch);
    IngestStagedChunk(p, ch, kbuf, vbuf, hbuf, gids);
    ch.count = 0;
    ch.queued_bytes = 0;
    ch.text.clear();
  }
  // Recycle chunks into the partition free list so workers avoid BudgetResource mutex traffic.
  // A block of deferred rows can be too small to fill again, or far larger than a chunk.
  if (!chunks.empty()) {
    std::lock_guard lock(part.mu);
    for (auto& ch : chunks) {
      if (part.free_chunks.size() < max_recycled_chunks_ && !ch.packed && ch.rows.size() == chunk_rows_ * layout_.row_stride &&
          ch.text.capacity() <= kChunkTextBytes * 2) {
        part.free_chunks.push_back(std::move(ch));
      }
    }
  }
  chunks.clear();
  part.added_bytes += targets_[p].state->FilledBytes() - filled_before;
  if (p == kSampledPartition && deferring_.load(std::memory_order_relaxed)) SampleGroups(rows);
  return rows;
}

void RadixGroupState::SampleGroups(size_t rows) {
  const auto& part = partitions_[kSampledPartition];
  sampled_rows_ += rows;
  if (sampled_rows_ < kSampleRows && part.grouped_bytes < kSampleBytes) return;
  const auto& groups = *targets_[kSampledPartition].state;
  groups_per_row_.store(double(groups.size()) / double(sampled_rows_), std::memory_order_relaxed);
  if (!part.grouped_bytes) return;
  // A row copies its text, so it takes longer to wait than to find its group in the table. Then only the groups that the rows have
  // added speak for that, and not those that the contexts had before. And the first look counts however late it comes: the first
  // batches of many contexts can be a quarter of a small input. Without a text it is faster to wait in both cases.
  const bool text = !layout_.text_offsets.empty(), first = text && !std::exchange(sample_decides_, true);
  const auto rows_so_far = input_rows_.load(std::memory_order_relaxed);
  // Texts can get longer than the first ones, so that there is no longer memory for all rows.
  const bool all_fit = expected_rows_ && rows_so_far <= *expected_rows_ && queued_bytes_.load(std::memory_order_relaxed) <= FreeBytes();
  if (all_fit && !first && rows_so_far > *expected_rows_ / 4) return;
  const uint64_t counted = text ? part.added_bytes : groups.FilledBytes();
  if (all_fit ? RowsTakeTooMuch(counted, rows_so_far) : counted < part.grouped_bytes) deferring_.store(false, std::memory_order_relaxed);
}

bool RadixGroupState::RowsTakeTooMuch(uint64_t group_bytes, uint64_t rows_so_far) const {
  const uint64_t row_bytes = partitions_[kSampledPartition].grouped_bytes;
  const double all = double(*expected_rows_) / double(std::max<uint64_t>(1, rows_so_far));
  // Neighbors with the same key have become one row, so the sample can show that fewer bytes wait than so many rows have. Not with
  // texts: to copy a long one takes longer than to find it in the table.
  const double most = double(*expected_rows_) * double(layout_.row_stride), likely = double(row_bytes) * double(num_partitions_) * all;
  if (layout_.text_offsets.empty() && std::min(most, likely) <= double(cheap_bytes_)) return false;
  if (TableBytes(group_bytes) < row_bytes) return true;
  // If all groups stay, this looks ahead to the end of the input, because later rows start fewer groups than the first ones. The
  // first eighth of it shows too little for that.
  if (!groups_stay_ || rows_so_far < *expected_rows_ / 8) return false;
  const auto& groups = *targets_[kSampledPartition].state;
  const double rows = double(sampled_rows_);
  const double to_come = ExpectedGroups(double(groups.size()), rows, rows * all) / double(std::max<size_t>(1, groups.size())) - 1;
  return double(TableBytes(group_bytes)) + double(TableBytes(groups.FilledBytes())) * to_come < double(row_bytes) * all;
}

// An eighth more than the sample has, because the partitions differ. A table that is too small still grows.
size_t RadixGroupState::NewGroups(size_t rows) const {
  const double share = groups_per_row_.load(std::memory_order_relaxed) * 9 / 8;
  return share < 1 ? static_cast<size_t>(double(rows) * share) : rows;
}

bool RadixGroupState::DrainPartitionTry(WorkerState& w, size_t p) {
  if (!w.drain_rows) return false;
  auto& part = partitions_[p];
  if (part.draining.exchange(true, std::memory_order_acquire)) return false;
  // A pass that throws stops between a group's key and its aggregate slots.
  // The claim is not released then: no context may read this partition again,
  // and the query fails with the error the pass raised.
  // A longer pass over deferred rows would keep the partition from the other
  // contexts for so long that they take it back.
  const size_t rows = DrainPartitionPass(p, std::min(w.drain_rows, kMaxQueuedRows));
  if (const size_t crowd = PartitionHooks().crowd_groups.load(std::memory_order_relaxed); crowd && p < crowded_.size() && targets_[p].state) [[unlikely]]
    if (targets_[p].state->size() >= crowd) crowded_[p].store(true, std::memory_order_relaxed);
  part.draining.store(false, std::memory_order_release);
  w.drain_rows -= std::min(w.drain_rows, rows);
  return true;
}

void RadixGroupState::DropPartitionLookup(size_t p) {
  auto& part = partitions_[p];
  if (part.swiss) {
    part.swiss->cleanup();
    part.swiss.reset();
  }
  part.temp.reset();
  part.null_group = UINT32_MAX;
  std::pmr::vector<StagedChunk>(table_resource_).swap(part.free_chunks);
  std::pmr::vector<DirectChunk>(table_resource_).swap(part.direct_free);
  std::pmr::vector<DirectChunk>(table_resource_).swap(part.direct_drain);
  std::pmr::vector<int64_t>(table_resource_).swap(part.drain_kbuf);
  std::pmr::vector<uint8_t>(table_resource_).swap(part.drain_vbuf);
  std::pmr::vector<uint32_t>(table_resource_).swap(part.drain_hbuf);
  std::pmr::vector<uint32_t>(table_resource_).swap(part.drain_gids);
  std::pmr::vector<Batch>(table_resource_).swap(part.drain_partials);
  std::pmr::vector<StagedChunk>(table_resource_).swap(part.drain_chunks);
  if (targets_[p].state) targets_[p].state->DropLookup();
}

void RadixGroupState::CountStagedRows(Partition& part, const StagedChunk& chunk) {
  constexpr size_t kAhead = 16;
  const size_t stride = layout_.row_stride, offset = layout_.keys.front().offset;
  const std::byte* rows = chunk.rows.data();
  auto& counts = *part.numbers;
  counts.Expect(chunk.count);
  WithSlotType(layout_.keys.front().bytes, [&](auto lane) {
    for (size_t r = 0; r < chunk.count; ++r) {
      const auto* row = rows + r * stride;
      if (r + kAhead < chunk.count) counts.Prefetch(LoadSlot<uint32_t>(row + kAhead * stride));
      const uint64_t count = uint64_t{static_cast<uint8_t>(row[kRepeatOffset])} + 1;
      if (GetValidBit(row, 0)) counts.Add(LoadSlot<uint32_t>(row), LoadSlot<decltype(lane)>(row + offset), count);
      else part.null_rows += count;
    }
  });
}

// Makes groups of the numbers, one bounded step a call, and returns whether that was the last one. If the query keeps only
// those with the most rows, the others need not become groups.
bool RadixGroupState::FinishCounts(size_t p, const GroupTopK* limit, size_t max_rows) {
  auto& part = partitions_[p];
  auto& counts = *part.numbers;
  auto& last = part.finish;
  // To read a slot takes far less than to group a row.
  const size_t slots = max_rows > SIZE_MAX / 16 ? SIZE_MAX : max_rows * 16;
  using Step = Partition::FinishStep;
  if (last.step == Step::Merge) {
    // What the contexts had grouped before there were partitions.
    const auto& before = *targets_[p].state;
    const size_t rows = std::min(max_rows, before.size() - last.at);
    counts.Expect(rows);
    for (const size_t end = last.at + rows; last.at < end; ++last.at) {
      const uint64_t count = layout_.aggs.empty() ? 1 : before.accumulators()[last.at * layout_.aggs.size()].count;
      const int64_t number = before.Key(last.at)[0];
      if (before.Valid(last.at)[0]) counts.Add(NumberCounts::Hash(number), number, count);
      else part.null_rows += count;
    }
    if (last.at < before.size()) return false;
    targets_[p].state.reset();
    targets_[p].Init(table_resource_, plan_);
    if (part.null_rows) targets_[p].state->AppendCountedGroup(0, false, part.null_rows);
    last.at = 0;
    last.step = Step::Count;
    return false;
  }
  if (last.step == Step::Count) {
    size_t kept = counts.size();
    if (limit && limit->column && limit->descending && !limit->having) {
      if (counts.CountNumbers(last.at, slots, last.by_count)) return false;
      // The least count that a kept group can have, and how many with that count are enough.
      last.least = last.by_count.size() - 1;
      for (kept = last.by_count[last.least]; last.least > 1 && kept < limit->rows; kept += last.by_count[last.least]) --last.least;
      // The counts in the last place differ, so all numbers there become groups.
      if (!limit->keep_ties && last.least < last.by_count.size() - 1 && kept > limit->rows) {
        last.enough = last.by_count[last.least] - (kept - limit->rows);
        kept = limit->rows;
      }
    }
    targets_[p].state->Reserve(kept + 1);
    last.at = 0;
    last.step = Step::Make;
    return false;
  }
  auto& state = *targets_[p].state;
  const bool more = counts.Each(last.at, slots, last.least, [&](int64_t number, uint64_t count) {
    if (count == last.least && !last.enough) return;
    last.enough -= count == last.least;
    state.AppendCountedGroup(number, true, count);
  });
  if (!more) part.numbers.reset();
  return !more;
}

bool RadixGroupState::DrainPartitionFinal(size_t p, size_t max_rows, const GroupTopK* limit) {
  auto& part = partitions_[p];
  if (direct_dict_mode_) {
    if (!direct_distinct_mode_) {
      bool has_queued = false;
      {
        std::lock_guard lock(part.mu);
        has_queued = !part.direct_queue.empty();
      }
      if (has_queued) EnsureDirectAllocated(p);
      size_t queued = part.queued_rows.load(std::memory_order_relaxed);
      for (size_t rows = 0; rows < max_rows;) {
        std::optional<DirectChunk> chunk;
        {
          std::lock_guard lock(part.mu);
          if (!part.direct_queue.empty()) {
            chunk.emplace(std::move(part.direct_queue.back()));
            part.direct_queue.pop_back();
          } else {
            part.queued_rows.store(0, std::memory_order_relaxed);
            break;
          }
        }
        const size_t before = chunk->count;
        queued -= std::min<size_t>(queued, before);
        part.queued_rows.store(queued, std::memory_order_relaxed);
        queued_bytes_.fetch_sub(chunk->queued_bytes, std::memory_order_relaxed);
        try {
          rows += IngestDirectCodes(p, *chunk, /*check_asks=*/false);
        } catch (...) {
          if (chunk->count) {
            const size_t left = chunk->count;
            const size_t left_bytes = chunk->queued_bytes;
            std::lock_guard lock(part.mu);
            part.direct_queue.push_back(std::move(*chunk));
            part.queued_rows.fetch_add(left, std::memory_order_relaxed);
            queued_bytes_.fetch_add(left_bytes, std::memory_order_relaxed);
          }
          throw;
        }
      }
      {
        std::lock_guard lock(part.mu);
        if (!part.direct_queue.empty()) return false;
        part.queued_rows.store(0, std::memory_order_relaxed);
      }
    }
    MaterializeDirectPartition(p);
  } else if (const bool prefixes = CanChoosePrefixes(p); prefixes || CanChoose(p, limit)) {
    using Step = Partition::Choice::Step;
    EnsurePartitionInitialized(p);
    try {
      if (!(prefixes ? GroupTheBestPrefixes(p, max_rows) : GroupTheBest(p, *limit, max_rows))) return false;
    } catch (const EngineError& error) {
      // The counts are only an aid. While they are made, no row becomes a group. Whatever the partition needs in any case is there.
      if (error.code() != ErrorCode::ResourceLimit || (part.choice && (part.choice->step == Step::MergePartials || part.choice->step > Step::Mark))) throw;
      part.choice.reset();
      part.no_choice = true;
      return false;
    }
  } else if (!DrainQueue(p, max_rows) || (part.numbers && !FinishCounts(p, limit, max_rows))) {
    return false;
  }
  DropPartitionLookup(p);
  return true;
}

void RadixGroupState::CopyRow(const StagedRows& from, size_t row, StagedChunk& to) const {
  const size_t stride = layout_.row_stride;
  to.rows.resize_uninitialized((to.count + 1) * stride);
  auto* dst = to.rows.data() + to.count++ * stride;
  std::memcpy(dst, from.rows + row * stride, stride);
  for (size_t ts = 0; ts < layout_.text_offsets.size(); ++ts) {
    if (ts == 0 && layout_.hashed_text_key != SIZE_MAX) {
      const auto [begin, end] = HashedTextRange(from, row);
      const auto offset = static_cast<uint16_t>(to.text.size());
      std::memcpy(dst + kTextOffset, &offset, sizeof(offset));
      to.text.append(from.text.substr(begin, end - begin));
    } else {
      RadixGroupLayout::StrRef ref;
      std::memcpy(&ref, dst + layout_.text_offsets[ts], sizeof(ref));
      const auto text = from.text.substr(ref.offset, ref.length);
      ref.offset = static_cast<uint32_t>(to.text.size());
      std::memcpy(dst + layout_.text_offsets[ts], &ref, sizeof(ref));
      to.text.append(text);
    }
  }
}

namespace {
UInt128 Magnitude(Int128 value) { return value < 0 ? -static_cast<UInt128>(value) : static_cast<UInt128>(value); }
}  // namespace

bool RadixGroupState::CanChoose(size_t p, const GroupTopK* limit) const {
  const auto& part = partitions_[p];
  const size_t keys = layout_.keys.size();
  return limit && limit->descending && !limit->having && limit->column >= keys && p != kSampledPartition && !part.no_choice &&
         !layout_.counts_of_number && deferring_.load(std::memory_order_relaxed) && plan_.values[limit->column - keys]->op == Op::CountRows &&
         // Nobody knows early whether a sum of wide decimals fits into 38 digits. For one of integers the counts look at the values.
         std::ranges::none_of(plan_.values, [](const auto& e) { return LimitOfTotal(*e) == TotalLimit::Digits38 && e->left->type.id() == TypeId::Decimal128 &&
                                                                       e->left->type.precision() > 18; }) &&
         (part.choice || vain_choices_.load(std::memory_order_relaxed) <= gainful_choices_.load(std::memory_order_relaxed)) &&
         !PartitionHooks().group_all.load(std::memory_order_relaxed);
}

bool RadixGroupState::BeginChoice(size_t p) {
  auto& part = partitions_[p];
  // Ask for all that can be there at once beside the rows. Without room for it, nothing may have changed yet: DrainQueue makes its
  // table as large as it has to be before the first group is in it. In the end each row may have to become a group while the
  // counts are there. When a table grows, the last one is there too: of the counts it is half as large, and the arrays of the
  // groups can be as large, also those of groups that are there already. As in Pipeline::WaitingGroupBytes a text has an entry in
  // a pool, and a place in its lookup, and a wide number is stored like a text.
  const size_t most = targets_[p].state->size() + part.queued_rows.load(std::memory_order_relaxed);
  size_t group = group_bytes_ / 2;
  for (const auto& key : layout_.keys) group += key.kind == RadixGroupLayout::KeyKind::Text ? 32 : key.kind == RadixGroupLayout::KeyKind::WideDecimal128 ? 48 : 0;
  uint64_t groups = most * group;
  for (const auto& block : part.queue) groups += block.text_bytes();
  for (const auto& batch : part.partial_batches) groups += EncodedBytes(batch);
  const uint64_t picked = chunk_rows_ * layout_.row_stride + (layout_.text_offsets.empty() ? 0 : kChunkTextBytes);
  const uint64_t needed = sizeof(Partition::Choice) + picked + HashCounts::Bytes(most) / 2 * 3 + 2 * groups;
  if (needed > FreeBytes() / std::min(workers_.size(), num_partitions_)) return false;
  const std::pmr::polymorphic_allocator<Partition::Choice> allocator(table_resource_);
  part.choice = std::allocate_shared<Partition::Choice>(allocator, table_resource_);
  return true;
}

bool RadixGroupState::MergeAllPartials(size_t p, size_t max_rows) {
  auto& part = partitions_[p];
  for (size_t rows = 0; !part.partial_batches.empty();) {
    if (rows >= max_rows) return false;
    const Batch batch = std::move(part.partial_batches.back());
    part.partial_batches.pop_back();
    partial_bytes_.fetch_sub(EncodedBytes(batch), std::memory_order_relaxed);
    part.queued_rows.fetch_sub(batch.num_rows(), std::memory_order_relaxed);
    MergePartitionPartials(p, batch);
    rows += batch.num_rows();
  }
  return true;
}

void RadixGroupState::DropQueue(size_t p) {
  auto& part = partitions_[p];
  uint64_t bytes = 0;
  for (const auto& block : part.queue) bytes += block.queued_bytes;
  queued_bytes_.fetch_sub(bytes, std::memory_order_relaxed);
  std::pmr::vector<StagedChunk>(table_resource_).swap(part.queue);
  part.queued_rows.store(0, std::memory_order_relaxed);
  part.choice.reset();
}

bool RadixGroupState::GroupTheBest(size_t p, const GroupTopK& limit, size_t max_rows) {
  auto& part = partitions_[p];
  using Step = Partition::Choice::Step;
  auto& state = *targets_[p].state;
  const size_t stride = layout_.row_stride;
  const uint32_t mask = PartitionHooks().choice_mask.load(std::memory_order_relaxed);
  const auto group_all = [&] {
    part.choice.reset();
    part.no_choice = true;
    return false;
  };
  if (!part.choice && !BeginChoice(p)) return group_all();
  auto& c = *part.choice;
  const size_t aggs = layout_.aggs.size(), count = limit.column - layout_.keys.size();
  // To look at a row or at a slot takes far less than to group a row.
  const size_t quick = max_rows > SIZE_MAX / 8 ? SIZE_MAX : max_rows * 8;
  const auto next = [&](Step step) {
    c.at = 0;
    c.step = step;
    return false;
  };
  const auto can_overflow = [&](size_t a) { return LimitOfTotal(*plan_.values[a]) == TotalLimit::Bits64; };
  const auto marked = [&](size_t id) { return c.counts->Marked(static_cast<uint32_t>(state.RadixKeyHash(id)) & mask); };
  if (c.step == Step::MergePartials) {
    if (!MergeAllPartials(p, max_rows)) return false;
    return next(Step::CountGroups);
  }
  if (c.step == Step::CountGroups) {
    if (!c.counts) c.counts.emplace(table_resource_, state.size() + NewGroups(part.queued_rows.load(std::memory_order_relaxed)));
    const size_t rows = std::min(max_rows, state.size() - c.at);
    c.counts->Expect(rows);
    for (const size_t end = c.at + rows; c.at < end; ++c.at) {
      const auto* group = state.accumulators().data() + c.at * aggs;
      c.counts->Add(static_cast<uint32_t>(state.RadixKeyHash(c.at)) & mask, group[count].count);
      c.rows += group[count].count;
      for (size_t a = 0; a < aggs; ++a)
        if (can_overflow(a)) c.largest_total = std::max(c.largest_total, Magnitude(ExactTotal(group[a])));
    }
    return c.at < state.size() ? false : next(Step::CountRows);
  }
  if (c.step == Step::CountRows) {
    const bool merged = layout_.mergeable || layout_.foldable;
    for (size_t rows = 0; c.at < part.queue.size() && rows < quick; rows += part.queue[c.at++].count) {
      c.counts->Expect(part.queue[c.at].count);
      EachChunk(part.queue[c.at], [&](const StagedRows& chunk) {
        constexpr size_t kAhead = 16;
        for (size_t r = 0; r < chunk.count; ++r) {
          const auto* row = chunk.rows + r * stride;
          if (r + kAhead < chunk.count) c.counts->Prefetch(LoadSlot<uint32_t>(row + kAhead * stride) & mask);
          const uint64_t stands_for = merged ? uint64_t{static_cast<uint8_t>(row[kRepeatOffset])} + 1 : 1;
          c.counts->Add(LoadSlot<uint32_t>(row) & mask, stands_for);
          c.rows += stands_for;
        }
        for (size_t a = 0; a < aggs; ++a) {
          if (!can_overflow(a)) continue;
          const auto& agg = layout_.aggs[a];
          const auto look = [&]<class T>(T) {
            UInt128 largest = 0;
            for (size_t r = 0; r < chunk.count; ++r) largest = std::max(largest, Magnitude(LoadSlot<T>(chunk.rows + r * stride + agg.offset)));
            c.largest_value = std::max(c.largest_value, largest);
          };
          if (agg.exact == 3) look(Int128{});
          else if (agg.exact == 2) look(uint64_t{});
          else look(int64_t{});
        }
      });
    }
    return c.at < part.queue.size() ? false : next(Step::CountHashes);
  }
  if (c.step == Step::CountHashes) {
    if (c.counts->CountHashes(c.at, quick, c.by_count)) return false;
    const uint32_t last = static_cast<uint32_t>(c.by_count.size()) - 1;
    double hashes = 0;
    uint64_t marked_rows = c.rows;
    for (uint32_t rows = 1; rows <= last; ++rows) {
      hashes += c.by_count[rows];
      if (rows < last) marked_rows -= uint64_t{rows} * c.by_count[rows];
    }
    // So many hashes are about to be shared by chance. They look more frequent than their keys are.
    const size_t shared = static_cast<size_t>(hashes * hashes / 0x1p33), wanted = limit.rows + 2 * shared;
    // As many of the most frequent hashes as are quick to group, but no more than are wanted if they have many of the rows.
    constexpr size_t kQuick = 1024;
    c.least = last;
    size_t chosen = c.by_count[last];
    const auto add = [&] {
      chosen += c.by_count[--c.least];
      marked_rows += uint64_t{c.least} * c.by_count[c.least];
    };
    while (c.least > 1 && chosen + c.by_count[c.least - 1] <= kQuick &&
           (chosen < wanted || marked_rows + uint64_t{c.least - 1} * c.by_count[c.least - 1] <= c.rows / 4)) add();
    if (chosen < wanted && c.least > 1) {
      // Very many have one row less. If only the count decides, any of them will do, and a few more make up for those that two
      // keys share.
      if (limit.keep_ties) add();
      else c.more = limit.rows + 64;
    }
    // Another partition can have enough groups that are as good.
    c.enough = best_count_.load(std::memory_order_relaxed);
    if (const uint64_t needed = c.enough + !limit.keep_ties; c.enough && needed > c.least - (c.more > 0)) {
      c.least = static_cast<uint32_t>(std::min<uint64_t>(needed, HashCounts::kMany));
      c.more = 0;
    } else if (marked_rows > c.rows / 2) {
      vain_choices_.fetch_add(1, std::memory_order_relaxed);
      return group_all();
    }
    // A key without a mark has fewer rows. So its sum can be at most so many times the largest value. That can leave 128 bits, too.
    constexpr UInt128 kMost = INT64_MAX;
    if (c.largest_total > kMost || (c.least > 1 && c.largest_value > (kMost - c.largest_total) / (c.least - 1))) return group_all();
    return next(Step::Mark);
  }
  if (c.step == Step::Mark) {
    const bool left = c.counts->Mark(c.at, quick, [&](uint32_t hash, uint32_t count) {
      if (count < c.least && (!c.more || count + 1 < c.least)) return false;
      if (count < c.least) --c.more;
      c.bits[hash / 64 % c.bits.size()] |= uint64_t{1} << hash % 64;
      return true;
    });
    return left ? false : next(Step::GroupMarked);
  }
  if (c.step == Step::GroupMarked || c.step == Step::GroupOthers) {
    const bool others = c.step == Step::GroupOthers;
    const auto group_picked = [&] {
      if (!c.picked.count) return;
      if (!others) PartitionHooks().chosen_rows.fetch_add(c.picked.count, std::memory_order_relaxed);
      IngestStagedChunk(p, c.picked, part.drain_kbuf, part.drain_vbuf, part.drain_hbuf, part.drain_gids);
      c.picked.count = 0;
      c.picked.text.clear();
    };
    for (size_t rows = 0; c.at < part.queue.size() && rows < (others ? max_rows : quick); rows += part.queue[c.at++].count) {
      EachChunk(part.queue[c.at], [&](const StagedRows& chunk) {
        for (size_t r = 0; r < chunk.count; ++r) {
          const auto hash = LoadSlot<uint32_t>(chunk.rows + r * stride) & mask;
          const bool chosen = (c.bits[hash / 64 % c.bits.size()] >> hash % 64 & 1) && c.counts->Marked(hash);
          if (chosen == others) continue;
          // The places of the texts have 32 bits.
          if (c.picked.text.size() + chunk.text.size() > UINT32_MAX) group_picked();
          CopyRow(chunk, r, c.picked);
          if (c.picked.count == chunk_rows_ || c.picked.text.size() >= kChunkTextBytes) group_picked();
        }
      });
    }
    group_picked();
    if (c.at < part.queue.size()) return false;
    if (!others) return next(Step::Check);
  }
  // The most rows that a key without a mark can have. Zero means that there is none.
  const uint64_t others = c.least - 1;
  if (c.step == Step::Check) {
    const auto best = std::span(c.best).first(limit.rows);
    for (const size_t end = std::min(state.size(), c.at + quick); c.at < end; ++c.at) {
      if (others && !marked(c.at)) continue;
      const uint64_t rows = state.accumulators()[c.at * aggs + count].count;
      if (c.found < best.size()) {
        best[c.found++] = rows;
        std::push_heap(best.begin(), best.begin() + c.found, std::greater{});
      } else if (rows > best[0]) {
        std::ranges::pop_heap(best, std::greater{});
        best.back() = rows;
        std::ranges::push_heap(best, std::greater{});
      }
    }
    if (c.at < state.size()) return false;
    const uint64_t worst = c.found == best.size() ? best[0] : 0, enough = std::max(worst, c.enough);
    if (others && (limit.keep_ties ? enough <= others : enough < others)) {
      PartitionHooks().second_rounds.fetch_add(1, std::memory_order_relaxed);
      vain_choices_.fetch_add(1, std::memory_order_relaxed);
      ReserveGroups(p, state.size() + NewGroups(part.queued_rows.load(std::memory_order_relaxed)));
      return next(Step::GroupOthers);
    }
    gainful_choices_.fetch_add(1, std::memory_order_relaxed);
    for (auto last = best_count_.load(std::memory_order_relaxed); worst > last && !best_count_.compare_exchange_weak(last, worst);) {}
    if (others) return next(Step::Drop);
  }
  // Not all rows of the other groups, which the contexts had made before, are in them.
  if (c.step == Step::Drop && !state.DropGroups(c.at, c.kept, quick, [&](size_t id) { return !marked(id); })) return false;
  DropQueue(p);
  return true;
}

bool RadixGroupState::CountTheBest(const BoundPlan& count, const GroupTopK& limit) {
  if (dividing_keys_ == SIZE_MAX) return false;
  wanted_count_ = &count;
  wanted_ = limit;
  return true;
}

bool RadixGroupState::CanChoosePrefixes(size_t p) const {
  const auto& part = partitions_[p];
  // Of a crowded partition, some tuples of a prefix are in the further ones.
  return wanted_ && p < num_partitions_ && !crowded_[p].load(std::memory_order_relaxed) && p != kSampledPartition && !part.no_choice && deferring_.load(std::memory_order_relaxed) &&
         (part.choice || vain_choices_.load(std::memory_order_relaxed) <= gainful_choices_.load(std::memory_order_relaxed)) &&
         !PartitionHooks().group_all.load(std::memory_order_relaxed);
}

uint64_t RadixGroupState::PrefixHash(const StagedRows& chunk, size_t row) const {
  const auto* const from = chunk.rows + row * layout_.row_stride;
  uint64_t hash = 0;
  for (size_t c = 0; c < dividing_keys_; ++c) {
    const auto& key = layout_.keys[c];
    uint64_t lane = 0x9e3779b97f4a7c15ULL;
    if (GetValidBit(from, c)) {
      if (c == layout_.hashed_text_key) {
        lane = LoadSlot<uint64_t>(from + key.offset);
      } else if (key.kind == RadixGroupLayout::KeyKind::Text) {
        const auto text = LoadSlot<RadixGroupLayout::StrRef>(from + key.offset);
        lane = HashText(chunk.text.substr(text.offset, text.length));
      } else if (key.kind == RadixGroupLayout::KeyKind::WideDecimal128) {
        lane = HashText({reinterpret_cast<const char*>(from + key.offset), sizeof(Int128)});
      } else if (key.kind == RadixGroupLayout::KeyKind::DictCode) {
        lane = RadixNumericLaneHash(LoadSlot<uint32_t>(from + key.offset), true);
      } else {
        lane = RadixNumericLaneHash(key.bytes == 4 ? LoadSlot<int32_t>(from + key.offset) : LoadSlot<int64_t>(from + key.offset), true);
      }
    }
    hash = RadixStepHash(hash, lane);
  }
  return MixRadixHash64(hash);
}

bool RadixGroupState::GroupTheBestPrefixes(size_t p, size_t max_rows) {
  auto& part = partitions_[p];
  using Step = Partition::Choice::Step;
  auto& state = *targets_[p].state;
  const auto& limit = *wanted_;
  const uint32_t mask = PartitionHooks().choice_mask.load(std::memory_order_relaxed);
  const auto group_all = [&] {
    part.choice.reset();
    part.no_choice = true;
    return false;
  };
  if (!part.choice && !BeginChoice(p)) return group_all();
  auto& c = *part.choice;
  const size_t quick = max_rows > SIZE_MAX / 8 ? SIZE_MAX : max_rows * 8;
  const auto next = [&](Step step) {
    c.at = 0;
    c.step = step;
    return false;
  };
  const auto hash_of = [&](const StagedRows& chunk, size_t row) { return static_cast<uint32_t>(PrefixHash(chunk, row)) & mask; };
  if (c.step == Step::MergePartials) {
    if (!MergeAllPartials(p, max_rows)) return false;
    return next(Step::CountGroups);
  }
  if (c.step == Step::CountGroups) {
    if (!c.counts) c.counts.emplace(table_resource_, state.size() + part.queued_rows.load(std::memory_order_relaxed) / 2);
    const size_t rows = std::min(max_rows, state.size() - c.at);
    c.counts->Expect(rows);
    for (const size_t end = c.at + rows; c.at < end; ++c.at) c.counts->Add(static_cast<uint32_t>(state.RadixKeyHash(c.at, dividing_keys_)) & mask, 1);
    c.rows += rows;
    return c.at < state.size() ? false : next(Step::CountRows);
  }
  if (c.step == Step::CountRows) {
    for (size_t rows = 0; c.at < part.queue.size() && rows < quick; rows += part.queue[c.at++].count) {
      c.counts->Expect(part.queue[c.at].count);
      EachChunk(part.queue[c.at], [&](const StagedRows& chunk) {
        std::array<uint32_t, 256> hashes;
        for (size_t first = 0; first < chunk.count; first += hashes.size()) {
          const auto some = std::min<size_t>(hashes.size(), chunk.count - first);
          for (size_t r = 0; r < some; ++r) c.counts->Prefetch(hashes[r] = hash_of(chunk, first + r));
          for (size_t r = 0; r < some; ++r) c.counts->Add(hashes[r], 1);
        }
        c.rows += chunk.count;
      });
    }
    return c.at < part.queue.size() ? false : next(Step::CountHashes);
  }
  if (c.step == Step::CountHashes) {
    if (c.counts->CountHashes(c.at, quick, c.by_count)) return false;
    const uint32_t last = static_cast<uint32_t>(c.by_count.size()) - 1;
    uint64_t marked_rows = c.rows;
    for (uint32_t rows = 1; rows < last; ++rows) marked_rows -= uint64_t{rows} * c.by_count[rows];
    // As many as are wanted, and more if these are quick to count and do not have most rows. The more there are, the less often is there
    // a second round.
    constexpr size_t kQuick = 1024;
    c.least = last;
    size_t chosen = c.by_count[last];
    while (c.least > 1 && (chosen < limit.rows || (chosen + c.by_count[c.least - 1] <= kQuick &&
                                                   marked_rows + uint64_t{c.least - 1} * c.by_count[c.least - 1] <= c.rows / 4))) {
      chosen += c.by_count[--c.least];
      marked_rows += uint64_t{c.least} * c.by_count[c.least];
    }
    const uint64_t enough = best_count_.load(std::memory_order_relaxed), needed = enough + !limit.keep_ties;
    if (enough && needed > c.least) {
      c.least = static_cast<uint32_t>(std::min<uint64_t>(needed, HashCounts::kMany));
    } else if (marked_rows > c.rows / 2) {
      vain_choices_.fetch_add(1, std::memory_order_relaxed);
      return group_all();
    }
    return next(Step::Mark);
  }
  if (c.step == Step::Mark) {
    const bool left = c.counts->Mark(c.at, quick, [&](uint32_t hash, uint32_t count) {
      if (count < c.least || count >= c.before) return false;
      c.bits[hash / 64 % c.bits.size()] |= uint64_t{1} << hash % 64;
      return true;
    });
    return left ? false : next(Step::GroupMarked);
  }
  if (c.step == Step::GroupMarked) {
    const auto group_picked = [&] {
      if (!c.picked.count) return;
      (c.before == UINT32_MAX ? PartitionHooks().chosen_rows : PartitionHooks().rows_again).fetch_add(c.picked.count, std::memory_order_relaxed);
      IngestStagedChunk(p, c.picked, part.drain_kbuf, part.drain_vbuf, part.drain_hbuf, part.drain_gids);
      c.picked.count = 0;
      c.picked.text.clear();
    };
    for (size_t rows = 0; c.at < part.queue.size() && rows < quick; rows += part.queue[c.at++].count) {
      EachChunk(part.queue[c.at], [&](const StagedRows& chunk) {
        for (size_t r = 0; r < chunk.count; ++r) {
          const auto hash = hash_of(chunk, r);
          if (!(c.bits[hash / 64 % c.bits.size()] >> hash % 64 & 1) || !c.counts->Marked(hash)) continue;
          if (c.picked.text.size() + chunk.text.size() > UINT32_MAX) group_picked();
          CopyRow(chunk, r, c.picked);
          if (c.picked.count == chunk_rows_ || c.picked.text.size() >= kChunkTextBytes) group_picked();
        }
      });
    }
    group_picked();
    if (c.at < part.queue.size()) return false;
    if (c.before == UINT32_MAX) return next(Step::Check);
  }
  if (c.step == Step::Check) {
    // A prefix that is not among the chosen ones can have tuples here too, from before the partitions. Its count is too low then, which
    // does no harm: the last of the best only seems to have fewer.
    const bool counted = CountTuples(p, *wanted_count_, max_rows);
    if (counted && part.counted < state.size()) return false;
    uint64_t worst = 0;
    if (counted && part.counts->size() >= limit.rows) {
      const auto best = std::span(c.best).first(limit.rows);
      for (const size_t end = std::min(part.counts->size(), quick < SIZE_MAX - c.at ? c.at + quick : SIZE_MAX); c.at < end; ++c.at) {
        const uint64_t tuples = part.counts->accumulators()[c.at].count;
        if (c.found < best.size()) {
          best[c.found++] = tuples;
          std::push_heap(best.begin(), best.begin() + static_cast<std::ptrdiff_t>(c.found), std::greater{});
        } else if (tuples > best[0]) {
          std::ranges::pop_heap(best, std::greater{});
          best.back() = tuples;
          std::ranges::push_heap(best, std::greater{});
        }
      }
      if (c.at < part.counts->size()) return false;
      worst = best[0];
    }
    for (auto last = best_count_.load(std::memory_order_relaxed); worst > last && !best_count_.compare_exchange_weak(last, worst);) {}
    const uint64_t enough = std::max(worst, best_count_.load(std::memory_order_relaxed));
    const auto needed = static_cast<uint32_t>(std::min<uint64_t>(enough ? enough + !limit.keep_ties : 1, c.least));
    uint64_t others = 0;
    for (uint32_t rows = std::max(1u, needed); rows < std::min<size_t>(c.least, c.by_count.size()); ++rows) others += uint64_t{rows} * c.by_count[rows];
    if (others) {
      PartitionHooks().second_rounds.fetch_add(1, std::memory_order_relaxed);
      (others > c.rows / 2 ? vain_choices_ : gainful_choices_).fetch_add(1, std::memory_order_relaxed);
      c.before = c.least;
      c.least = needed;
      c.bits.fill(0);
      ReserveGroups(p, state.size() + others);
      return next(Step::Mark);
    }
    gainful_choices_.fetch_add(1, std::memory_order_relaxed);
  }
  DropQueue(p);
  return true;
}

void RadixGroupState::ReserveGroups(size_t p, size_t groups) {
  auto& part = partitions_[p];
  targets_[p].state->Reserve(groups);
  if (!part.swiss) return;
  part.swiss->share(FreeBytes(), std::min(workers_.size(), num_partitions_));
  part.swiss->reserve(groups);
}

bool RadixGroupState::DrainQueue(size_t p, size_t max_rows) {
  auto& part = partitions_[p];
  size_t queued = part.queued_rows.load(std::memory_order_relaxed);
  for (size_t rows = 0; rows < max_rows;) {
    std::optional<Batch> partial;
    std::optional<StagedChunk> chunk;
    {
      std::lock_guard lock(part.mu);
      if (!part.partial_batches.empty()) {
        partial.emplace(std::move(part.partial_batches.back()));
        part.partial_batches.pop_back();
        partial_bytes_.fetch_sub(EncodedBytes(*partial), std::memory_order_relaxed);
      } else if (!part.queue.empty()) {
        chunk.emplace(std::move(part.queue.back()));
        part.queue.pop_back();
      } else {
        part.queued_rows.store(0, std::memory_order_relaxed);
        break;
      }
    }
    EnsurePartitionInitialized(p);
    const size_t added = partial ? size_t(partial->num_rows()) : size_t(chunk->count);
    // All rows of the partition are here, so the arrays and the lookup need not grow step by step.
    if (deferring_.load(std::memory_order_relaxed)) {
      // The groups that contexts handed over come first. The table of counts begins with the first rows after them.
      if ((chunk || !layout_.counts_of_number) && !std::exchange(part.sized, true)) {
        const size_t here = targets_[p].state->size(), groups = here + NewGroups(queued);
        const size_t tables = std::min(workers_.size(), num_partitions_);
        // Each row may bring a number of its own, and each number may become a group while the table is still there. When it
        // grows, the last one is there too, which is half as large.
        const size_t most = here + queued, group_bytes = sizeof(int64_t) + 1 + layout_.aggs.size() * sizeof(Accumulator);
        if (layout_.counts_of_number && here <= queued && most <= NumberCounts::kMostNumbers &&
            NumberCounts::Bytes(most) + std::max(NumberCounts::Bytes(most) / 2, most * group_bytes) <= FreeBytes() / tables) {
          part.numbers.emplace(table_resource_, groups);
        } else {
          ReserveGroups(p, groups);
        }
      }
    } else {
      [[maybe_unused]] const auto room = MakeRoom(p, added, 0);
      assert(room);  // Nobody asks any more.
    }
    queued -= std::min(queued, added);
    part.queued_rows.store(queued, std::memory_order_relaxed);
    if (partial) {
      MergePartitionPartials(p, *partial);
      rows += partial->num_rows();
    } else {
      queued_bytes_.fetch_sub(chunk->queued_bytes, std::memory_order_relaxed);
      if (part.numbers) CountStagedRows(part, *chunk);
      else IngestStagedChunk(p, *chunk, part.drain_kbuf, part.drain_vbuf, part.drain_hbuf, part.drain_gids);
      rows += chunk->count;
    }
  }
  {
    std::lock_guard lock(part.mu);
    if (!part.partial_batches.empty() || !part.queue.empty()) return false;
    part.queued_rows.store(0, std::memory_order_relaxed);
  }
  return true;
}

namespace {
// The hashes of the first keys of some tuples, in order.
std::pmr::vector<uint64_t> SamplePrefixes(const GroupState& seen, size_t keys, std::pmr::memory_resource* memory) {
  constexpr size_t kSample = 8192;
  std::pmr::vector<uint64_t> sample(memory);
  for (size_t id = 0, step = std::max<size_t>(1, seen.size() / kSample); id < seen.size(); id += step) sample.push_back(seen.RadixKeyHash(id, keys));
  std::ranges::sort(sample);
  return sample;
}
}  // namespace

bool RadixGroupState::ManyPrefixes(const GroupState& seen, size_t keys, std::pmr::memory_resource* memory) {
  auto sample = SamplePrefixes(seen, keys, memory);
  size_t once = 0;
  for (size_t first = 0, next = 0; first < sample.size(); first = next) {
    while (next < sample.size() && sample[next] == sample[first]) ++next;
    once += next - first == 1;
  }
  return once * 10 >= sample.size();
}

void RadixGroupState::DivideByPrefix(size_t keys, const GroupState& seen, uint64_t headroom_bytes) try {
  assert(!layout_.counts_of_number && !deferring_.load(std::memory_order_relaxed));  // Tuples have several keys, and do not wait.
  const auto further = std::min<size_t>(256, std::bit_ceil(4 * workers_.size()));
  if (headroom_bytes / 4 < FirstBytes(workers_.size(), num_partitions_ + further, chunk_rows_, layout_.row_stride)) return;
  const auto sample = SamplePrefixes(seen, keys, table_resource_);
  std::pmr::vector<std::atomic<bool>> crowded(num_partitions_, crowded_.get_allocator());
  size_t in_crowds = 0;
  for (size_t first = 0, next = 0; first < sample.size(); first = next) {
    while (next < sample.size() && sample[next] == sample[first]) ++next;
    if ((next - first) * workers_.size() <= sample.size()) continue;
    crowded[sample[first] >> part_shift_].store(true, std::memory_order_relaxed);
    in_crowds += next - first;
  }
  if (in_crowds > sample.size() - sample.size() / 4) return;
  // The groups of a target point into it, so it could not move later.
  std::pmr::vector<GroupContext> targets(num_partitions_ + further + 1, targets_.get_allocator());
  while (partitions_.size() < targets.size()) partitions_.emplace_back(table_resource_);
  for (auto& w : workers_) {
    while (w.staging.size() < targets.size()) w.staging.emplace_back(table_resource_);
    w.own_part.resize(targets.size());
  }
  // Nothing fails from here on.
  targets_.swap(targets);
  crowded_.swap(crowded);
  further_shift_ = 64 - static_cast<unsigned>(std::countr_zero(further));
  dividing_keys_ = keys;
} catch (const EngineError& error) {
  // Without memory for the further partitions, all keys choose the partition of a tuple. Those that are there already stay empty.
  if (error.code() != ErrorCode::ResourceLimit) throw;
}

bool RadixGroupState::LookedUp() {
  if (std::exchange(lookups_planned_, true)) return crowds_.empty() || looked_up_.load(std::memory_order_acquire);
  for (size_t p = 0; p < crowded_.size(); ++p) if (crowded_[p].load(std::memory_order_relaxed)) crowds_.push_back(p);
  PartitionHooks().crowded_partitions.fetch_add(crowds_.size(), std::memory_order_relaxed);
  return crowds_.empty();
}

size_t RadixGroupState::ClaimLookup() {
  const auto ready = LookupDrains() + (lookups_ready_.load(std::memory_order_acquire) ? lookups_.size() : 0);
  return next_lookup_ < ready ? next_lookup_++ : SIZE_MAX;
}

RadixGroupState::Progress RadixGroupState::RunLookup(size_t step, size_t max_rows) {
  const auto drains = LookupDrains();
  const auto finished = [&] { return lookups_done_.fetch_add(1, std::memory_order_acq_rel) + 1; };
  if (step < drains) {
    // Only the further partitions keep their lookups.
    const auto p = WithCrowds(step);
    if (step < crowds_.size() ? !DrainPartitionFinal(p, max_rows) : !DrainQueue(p, max_rows)) return {false, false};
    if (finished() < drains) return {true, false};
    // Nobody else works on these partitions now.
    for (const auto crowd : crowds_) {
      const auto size = targets_[crowd].state ? targets_[crowd].state->size() : 0;
      partitions_[crowd].elsewhere.resize(size);
      for (size_t at = 0; at < size; at += max_rows) lookups_.push_back({crowd, at, std::min(max_rows, size - at)});
    }
    looked_up_.store(lookups_.empty(), std::memory_order_release);
    lookups_ready_.store(true, std::memory_order_release);
    return {true, true};
  }
  PartitionHooks().lookup_steps.fetch_add(1, std::memory_order_relaxed);
  const auto& [crowd, begin, count] = lookups_[step - drains];
  const auto& tuples = *targets_[crowd].state;
  // The tuples of a block in the order of their further partitions, so that each lookup is in the cache for some of them.
  constexpr size_t kBlock = 8192;
  std::pmr::vector<uint32_t> hashes(std::min(kBlock, count), table_resource_), ids(hashes.size(), table_resource_), sorted(hashes.size(), table_resource_);
  std::pmr::vector<uint8_t> further(hashes.size(), table_resource_);
  swiss_util::TempVectorStack temp(table_resource_, 8 * SwissTable::kMiniBatchLength);
  for (size_t at = begin; at < begin + count; at += kBlock) {
    const auto rows = std::min(kBlock, begin + count - at);
    std::array<uint32_t, 257> ends{};
    for (size_t i = 0; i < rows; ++i) {
      const auto hash = tuples.RadixKeyHash(at + i);
      hashes[i] = static_cast<uint32_t>(hash);
      further[i] = static_cast<uint8_t>(FurtherPartition(hash) - num_partitions_);
      ++ends[further[i] + 1];
    }
    std::partial_sum(ends.begin(), ends.end(), ends.begin());
    for (size_t i = 0; i < rows; ++i) {
      const auto to = ends[further[i]]++;
      ids[to] = static_cast<uint32_t>(at + i);
      sorted[to] = hashes[i];
    }
    for (size_t f = 0, first = 0; first < rows; first = ends[f++]) {
      const auto& target = targets_[num_partitions_ + f].state;
      const auto& lookup = partitions_[num_partitions_ + f].swiss;
      const auto here = ends[f] - first;
      if (here && target && lookup)
        target->FindGroups(*lookup, temp, tuples, std::span(ids).subspan(first, here), std::span(sorted).subspan(first, here), partitions_[crowd].elsewhere);
    }
  }
  if (finished() < drains + lookups_.size()) return {true, false};
  looked_up_.store(true, std::memory_order_release);
  return {true, true};
}

bool RadixGroupState::JoinCounts(const BoundPlan& count, size_t max_rows) {
  if (crowds_.empty() || uncounted_.load(std::memory_order_relaxed)) return true;
  PartitionHooks().join_steps.fetch_add(1, std::memory_order_relaxed);
  auto& target = targets_.back();
  if (!target.state) target.Init(table_resource_, count);
  for (size_t rows = 0; join_next_ < LookupDrains(); ++join_next_, join_at_ = 0) {
    auto& source = targets_[WithCrowds(join_next_)];
    const auto size = source.state ? source.state->size() : 0;
    const auto next = std::min(max_rows - rows, size - join_at_);
    if (next) target.state->Merge(*source.state, join_at_, next);
    rows += next, join_at_ += next;
    if (join_at_ < size) return false;
    source.Reset();
  }
  target.state->DropLookup();
  return true;
}

bool RadixGroupState::CountTuples(size_t p, const BoundPlan& count, size_t max_rows) {
  auto& part = partitions_[p];
  const auto& tuples = *targets_[p].state;
  if (!part.counts) {
    // Each context may hold counts beside its tuples, and a growing array twice.
    const uint64_t row = 2 * (32 + 9 * count.keys.size() + sizeof(Accumulator));
    if (FreeBytes() / workers_.size() / row < tuples.size() || p == PartitionHooks().uncounted_partition.load(std::memory_order_relaxed)) return false;
    const std::pmr::polymorphic_allocator<GroupState> allocator(table_resource_);
    part.counts = std::allocate_shared<GroupState>(allocator, table_resource_, count, &*targets_[p].key_storage);
  }
  const auto end = std::min(tuples.size(), part.counted + max_rows);
  part.counts->CountPrefixes(tuples, part.counted, end);
  part.counted = end;
  return true;
}

bool RadixGroupState::CountPrefixes(size_t p, const BoundPlan& count, size_t max_rows) {
  auto& part = partitions_[p];
  auto& target = targets_[p];
  if (part.counts_done) return true;
  if (!part.elsewhere.empty()) {
    PartitionHooks().move_steps.fetch_add(1, std::memory_order_relaxed);
    const auto checked = std::min(part.elsewhere.size(), part.checked + max_rows);
    part.kept = target.state->MoveGroups(part.elsewhere, part.checked, checked, part.kept);
    part.checked = checked;
    if (checked < part.elsewhere.size()) return false;
    target.state->KeepFirst(part.kept);
    std::pmr::vector<uint8_t>(table_resource_).swap(part.elsewhere);
  }
  if (!target.state || !target.state->size()) return true;
  auto& tuples = *target.state;
  const bool first = !part.counted;
  if (!CountTuples(p, count, first ? std::min(max_rows, std::max<size_t>(2048, tuples.size() / 32)) : max_rows)) {
    uncounted_.store(true, std::memory_order_relaxed);
    return true;
  }
  const bool done = part.counted == tuples.size();
  // To count a tuple here takes about a quarter of the time that the next stage
  // needs for a row. So the counts must save it a quarter of its rows. If all
  // tuples of a prefix are here, they save it all of them.
  const bool worthwhile = dividing_keys_ != SIZE_MAX || !first || (done ? part.counts->size() : part.counts->EstimatePrefixes()) <=
      tuples.size() - tuples.size() / 4;
  if (worthwhile && !done) return false;
  if (worthwhile) {
    // Both states use the partition's arena, so the intern IDs stay good.
    part.counts->strings = std::move(tuples.strings);
    if (tuples.HasKeyDictionaries()) {
      auto dicts = tuples.KeyDictionaries();
      dicts.resize(std::min<size_t>(dicts.size(), count.keys.size()));
      part.counts->SetKeyDictionaries(std::move(dicts));
    }
    target.state.emplace(std::move(*part.counts));
    target.state->DropLookup();
    part.counts_done = true;
  }
  part.counts.reset();
  return true;
}

bool RadixGroupState::DrainSpillSlice(size_t p, size_t max_rows) {
  auto& part = partitions_[p];
  if (direct_dict_mode_) {
    const uint32_t base = static_cast<uint32_t>(p) * direct_bucket_span_;
    const uint32_t local_len = static_cast<uint32_t>(std::min<uint64_t>(direct_bucket_span_, direct_dict_len_ - base));
    const uint64_t null_cnt = (p == 0) ? direct_null_count_.load(std::memory_order_relaxed) : 0;
    if (!direct_distinct_mode_ && part.direct_spill_pos == 0 && !part.direct_spill_null_done &&
        !part.direct_queue.empty()) {
      EnsureDirectAllocated(p);
      while (!part.direct_queue.empty()) {
        DirectChunk ch = std::move(part.direct_queue.back());
        part.direct_queue.pop_back();
        const size_t before = ch.count;
        const size_t qbytes = ch.queued_bytes;
        if (qbytes) queued_bytes_.fetch_sub(qbytes, std::memory_order_relaxed);
        const size_t cur_q = part.queued_rows.load(std::memory_order_relaxed);
        part.queued_rows.store(cur_q - std::min<size_t>(cur_q, before), std::memory_order_relaxed);
        try {
          IngestDirectCodes(p, ch, /*check_asks=*/false);
        } catch (...) {
          if (ch.count) {
            const size_t left = ch.count;
            part.direct_queue.push_back(std::move(ch));
            part.queued_rows.fetch_add(left, std::memory_order_relaxed);
            if (qbytes) queued_bytes_.fetch_add(qbytes, std::memory_order_relaxed);
          }
          throw;
        }
      }
      part.queued_rows.store(0, std::memory_order_relaxed);
    }
    if (part.direct_spill_pos >= local_len && part.direct_spill_null_done) return false;
    const size_t slice_cap = DirectDictSpillSliceRows().load(std::memory_order_relaxed);
    const size_t limit = std::max<size_t>(1, slice_cap ? std::min<size_t>(max_rows, slice_cap) : max_rows);
    size_t emitted = 0;
    auto emit_group = [&](uint32_t code, bool valid, uint64_t cnt) {
      if (!emitted) EnsurePartitionInitialized(p);
      targets_[p].state->AppendCountedGroup(code, valid, cnt);
      ++emitted;
    };
    if (!part.direct_spill_null_done) {
      if (null_cnt) emit_group(0, false, null_cnt);
      part.direct_spill_null_done = true;
    }
    if (direct_distinct_mode_) {
      while (part.direct_spill_pos < local_len && emitted < limit) {
        const uint32_t pos = part.direct_spill_pos;
        const size_t wi = (uint64_t{base} + pos) >> 6;
        const unsigned bit_off = static_cast<unsigned>((uint64_t{base} + pos) & 63);
        uint64_t w = direct_global_bits_[wi].load(std::memory_order_relaxed) >> bit_off;
        const uint32_t word_rem = std::min<uint32_t>(64 - bit_off, local_len - pos);
        if (!w) {
          part.direct_spill_pos += word_rem;
          continue;
        }
        const unsigned next_bit = static_cast<unsigned>(std::countr_zero(w));
        if (next_bit >= word_rem) {
          part.direct_spill_pos += word_rem;
          continue;
        }
        const uint32_t hit = pos + next_bit;
        emit_group(base + hit, true, 0);
        part.direct_spill_pos = hit + 1;
      }
    } else {
      const bool has_counts = !part.direct_counts.empty() || !part.direct_counts64.empty();
      const bool use64 = !part.direct_counts64.empty();
      const uint32_t low_end = (p == 0) ? std::min<uint32_t>(kDirectLowCodes, local_len) : 0;
      while (part.direct_spill_pos < local_len && emitted < limit) {
        const uint32_t i = part.direct_spill_pos;
        uint64_t c = !has_counts ? 0
                                 : (use64 ? part.direct_counts64[i]
                                          : static_cast<uint64_t>(part.direct_counts[i] - direct_counter_bias_));
        if (i < low_end) c += direct_low_counts_[i].load(std::memory_order_relaxed);
        if (c) emit_group(base + i, true, c);
        part.direct_spill_pos = i + 1;
      }
    }
    if (part.direct_spill_pos >= local_len) {
      std::pmr::vector<uint32_t>(table_resource_).swap(part.direct_counts);
      std::pmr::vector<uint64_t>(table_resource_).swap(part.direct_counts64);
      DropPartitionLookup(p);
    }
    return emitted > 0;
  }
  if (part.queue.empty()) return false;
  EnsurePartitionInitialized(p);
  std::pmr::vector<int64_t> kbuf(table_resource_);
  std::pmr::vector<uint8_t> vbuf(table_resource_);
  std::pmr::vector<uint32_t> hbuf(table_resource_);
  std::pmr::vector<uint32_t> gids(table_resource_);
  size_t drained = 0;
  // These rows go to disk because memory is short, and other partitions are still there. So the table takes only as many of them
  // as fit. The caller writes it and comes back for the rest. Each context has a table like this.
  const auto fits = [&](const StagedChunk& next) {
    const auto arrays = targets_[p].state->GrowthOfPartition(next.count, false);
    const auto lookup = part.swiss ? part.swiss->GrowthBytes(next.count) : 0;
    return arrays.more + arrays.moved + lookup + next.text_bytes() <= FreeBytes() / (2 * workers_.size());
  };
  while (!part.queue.empty() && (drained == 0 || (drained < max_rows && fits(part.queue.back())))) {
    StagedChunk ch = std::move(part.queue.back());
    part.queue.pop_back();
    if (ch.queued_bytes) queued_bytes_.fetch_sub(ch.queued_bytes, std::memory_order_relaxed);
    IngestStagedChunk(p, ch, kbuf, vbuf, hbuf, gids);
    drained += ch.count;
  }
  DropPartitionLookup(p);
  return true;
}

namespace {
template <class OnCode, class OnNull>
void VisitDirectDictCodes(const Column& col, uint64_t begin, uint64_t count, Selection selection,
                          const uint32_t* canon, OnCode&& on_code, OnNull&& on_null) {
  const auto* numbers = col.values.data() + (col.offset + begin) * sizeof(uint32_t);
  const auto* validity = col.validity.size()
      ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
  const auto col_base = col.offset + begin;
  auto dispatch = [&](auto&& row_at, size_t n) {
    auto loop = [&](auto has_valid, auto has_canon) {
      for (size_t i = 0; i < n; ++i) {
        const uint64_t r = row_at(i);
        if constexpr (has_valid) {
          if (!bits::GetBit(validity, col_base + r)) {
            on_null();
            continue;
          }
        }
        uint32_t code;
        std::memcpy(&code, numbers + r * sizeof(uint32_t), sizeof(uint32_t));
        if constexpr (has_canon) on_code(canon[code]);
        else on_code(code);
      }
    };
    if (!validity && !canon) loop(std::false_type{}, std::false_type{});
    else if (!validity) loop(std::false_type{}, std::true_type{});
    else if (!canon) loop(std::true_type{}, std::false_type{});
    else loop(std::true_type{}, std::true_type{});
  };
  if (!selection) {
    dispatch([](size_t i) -> uint64_t { return i; }, static_cast<size_t>(count));
  } else {
    const auto* sel = selection->data();
    dispatch([sel](size_t i) -> uint64_t { return sel[i]; }, selection->size());
  }
}
}  // namespace

void RadixGroupState::ScatterDirectDict(WorkerState& w, std::span<const Column> input, uint64_t begin,
                                        uint64_t count, Selection selection) {
  const auto& col = input[plan_.keys[0]->column];
  const uint32_t* canon = key_canonical_[0];
  auto on_null = [&]() { ++w.direct_null_count; };

  if (direct_distinct_mode_) {
    auto* bits = direct_global_bits_.data();
    VisitDirectDictCodes(col, begin, count, selection, canon,
                         [bits](uint32_t code) {
                           const uint64_t mask = uint64_t{1} << (code & 63);
                           auto& word = bits[code >> 6];
                           if (!(word.load(std::memory_order_relaxed) & mask))
                             word.fetch_or(mask, std::memory_order_relaxed);
                         },
                         on_null);
    return;
  }

  const unsigned shift = code_shift_;
  auto* low = w.direct_low_counts.data();
  VisitDirectDictCodes(col, begin, count, selection, canon,
                       [&](uint32_t code) {
                         if (code < kDirectLowCodes) {
                           ++low[code];
                           return;
                         }
                         const size_t p = code >> shift;
                         auto& st = w.direct_staging[p];
                         if (st.codes.empty()) st.codes.resize(kDirectChunkCodes);
                         st.codes[st.count++] = code;
                         if (st.count == kDirectChunkCodes) [[unlikely]] FlushDirectChunk(w, p);
                       },
                       on_null);
}

void RadixGroupState::FlushDirectChunk(WorkerState& w, size_t p) {
  auto& st = w.direct_staging[p];
  if (!st.count) return;
  auto& part = partitions_[p];
  DirectChunk full(table_resource_);
  full.codes.swap(st.codes);
  full.count = st.count;
  full.queued_bytes = full.codes.capacity() * sizeof(uint32_t);
  const size_t added_rows = full.count;
  const size_t added_bytes = full.queued_bytes;
  size_t p_rows = 0;
  try {
    std::lock_guard lock(part.mu);
    part.direct_queue.push_back(std::move(full));
    p_rows = part.queued_rows.fetch_add(added_rows, std::memory_order_relaxed) + added_rows;
    if (!part.direct_free.empty()) {
      st = std::move(part.direct_free.back());
      part.direct_free.pop_back();
    }
  } catch (...) {
    st.codes.swap(full.codes);
    throw;
  }
  st.count = 0;
  const size_t total_q = queued_bytes_.fetch_add(added_bytes, std::memory_order_relaxed) + added_bytes;
  if (p_rows >= 8192 || total_q >= max_queued_bytes_) {
    DrainDirectTry(w, p);
    if (queued_bytes_.load(std::memory_order_relaxed) >= max_queued_bytes_) {
      for (size_t off = 1; off < num_partitions_ && w.drain_rows; ++off) {
        const size_t q = (p + off) % num_partitions_;
        if (partitions_[q].queued_rows.load(std::memory_order_relaxed) >= 8192) {
          DrainDirectTry(w, q);
          if (queued_bytes_.load(std::memory_order_relaxed) * 2 < max_queued_bytes_) break;
        }
      }
    }
  }
}

bool RadixGroupState::DrainDirectTry(WorkerState& w, size_t p) {
  if (!w.drain_rows) return false;
  auto& part = partitions_[p];
  if (part.draining.exchange(true, std::memory_order_acquire)) return false;
  struct DrainGuard {
    std::atomic<bool>& flag;
    ~DrainGuard() { flag.store(false, std::memory_order_release); }
  } guard{part.draining};
  const size_t rows = DrainDirectPass(p, std::min<size_t>(w.drain_rows, kMaxQueuedRows));
  w.drain_rows -= std::min<size_t>(w.drain_rows, rows);
  return true;
}

size_t RadixGroupState::DrainDirectPass(size_t p, size_t max_rows) {
  if (Full()) return 0;
  auto& part = partitions_[p];
  {
    std::lock_guard lock(part.mu);
    if (part.direct_queue.empty()) return 0;
  }

  // Allocate partition counters before popping any chunks so a refusal leaves
  // every queued chunk untouched.
  if (part.direct_counts.empty() && part.direct_counts64.empty()) {
    const uint32_t base = static_cast<uint32_t>(p) * direct_bucket_span_;
    const uint32_t local_len = static_cast<uint32_t>(std::min<uint64_t>(direct_bucket_span_, direct_dict_len_ - base));
    const auto room = Ask(uint64_t{local_len} * sizeof(uint32_t));
    if (!room) return 0;
    try {
      EnsureDirectAllocated(p);
    } catch (const EngineError& error) {
      if (asks_ && error.code() == ErrorCode::ResourceLimit) {
        direct_full_.store(true, std::memory_order_release);
        return 0;
      }
      throw;
    }
  }

  auto& chunks = part.direct_drain;
  chunks.clear();
  size_t rows = 0;
  {
    std::lock_guard lock(part.mu);
    if (part.direct_queue.empty()) return 0;
    const size_t queued = part.queued_rows.load(std::memory_order_relaxed);
    if (queued <= max_rows) {
      chunks.swap(part.direct_queue);
      part.queued_rows.store(0, std::memory_order_relaxed);
      rows = queued;
    } else {
      while (rows < max_rows && !part.direct_queue.empty()) {
        rows += part.direct_queue.back().count;
        chunks.push_back(std::move(part.direct_queue.back()));
        part.direct_queue.pop_back();
      }
      part.queued_rows.store(queued - std::min<size_t>(queued, rows), std::memory_order_relaxed);
    }
  }
  size_t popped_bytes = 0;
  for (const auto& ch : chunks) popped_bytes += ch.queued_bytes;
  if (popped_bytes) queued_bytes_.fetch_sub(popped_bytes, std::memory_order_relaxed);

  auto put_back = [&](size_t from) {
    size_t back_rows = 0, back_bytes = 0;
    size_t kept = 0;
    for (size_t k = from; k < chunks.size(); ++k) {
      if (!chunks[k].count) continue;
      back_rows += chunks[k].count;
      back_bytes += chunks[k].queued_bytes;
      if (kept != k) chunks[kept] = std::move(chunks[k]);
      ++kept;
    }
    while (chunks.size() > kept) chunks.pop_back();
    std::lock_guard lock(part.mu);
    if (part.direct_queue.empty()) {
      part.direct_queue.swap(chunks);
    } else {
      for (auto& ch : chunks) part.direct_queue.push_back(std::move(ch));
      chunks.clear();
    }
    if (back_bytes) queued_bytes_.fetch_add(back_bytes, std::memory_order_relaxed);
    if (back_rows) part.queued_rows.fetch_add(back_rows, std::memory_order_relaxed);
  };

  size_t consumed = 0;
  for (size_t ci = 0; ci < chunks.size(); ++ci) {
    auto& ch = chunks[ci];
    const size_t before = ch.count;
    size_t done = 0;
    try {
      done = IngestDirectCodes(p, ch, /*check_asks=*/true);
    } catch (...) {
      put_back(ci);
      throw;
    }
    consumed += done;
    if (done < before) {
      put_back(ci);
      return consumed;
    }
    ch.queued_bytes = 0;
  }
  if (max_direct_free_ && !Full()) {
    std::lock_guard lock(part.mu);
    for (auto& ch : chunks) {
      if (part.direct_free.size() < max_direct_free_ && ch.codes.size() == kDirectChunkCodes)
        part.direct_free.push_back(std::move(ch));
    }
  }
  chunks.clear();
  return consumed;
}

void RadixGroupState::EnsureDirectAllocated(size_t p) {
  auto& part = partitions_[p];
  if (!part.direct_counts.empty() || !part.direct_counts64.empty()) return;
  const uint32_t base = static_cast<uint32_t>(p) * direct_bucket_span_;
  const uint32_t local_len = static_cast<uint32_t>(std::min<uint64_t>(direct_bucket_span_, direct_dict_len_ - base));
  part.direct_counts.assign(static_cast<size_t>(local_len), direct_counter_bias_);
}

size_t RadixGroupState::IngestDirectCodes(size_t p, DirectChunk& ch, bool check_asks) {
  auto& part = partitions_[p];
  const uint32_t mask = direct_bucket_span_ - 1;
  const size_t n = ch.count;
  uint32_t* codes = ch.codes.data();
  if (!part.direct_counts64.empty()) {
    uint64_t* cnt64 = part.direct_counts64.data();
    for (size_t i = 0; i < n; ++i) ++cnt64[codes[i] & mask];
    ch.count = 0;
    return n;
  }
  uint32_t* cnt = part.direct_counts.data();
  for (size_t i = 0; i < n; ++i) {
    const uint32_t local = codes[i] & mask;
    if (cnt[local] == UINT32_MAX) [[unlikely]] {
      const size_t len = part.direct_counts.size();
      auto leave_remaining = [&]() {
        const size_t rem = n - i;
        if (i > 0 && rem > 0) std::memmove(codes, codes + i, rem * sizeof(uint32_t));
        ch.count = static_cast<uint32_t>(rem);
      };
      const auto room = check_asks ? Ask(static_cast<uint64_t>(len) * sizeof(uint64_t)) : Room(std::in_place);
      if (!room) {
        leave_remaining();
        return i;
      }
      try {
        part.direct_counts64.resize(len);
      } catch (const EngineError& error) {
        leave_remaining();
        if (check_asks && asks_ && error.code() == ErrorCode::ResourceLimit) {
          direct_full_.store(true, std::memory_order_release);
          return i;
        }
        throw;
      } catch (...) {
        leave_remaining();
        throw;
      }
      for (size_t k = 0; k < len; ++k)
        part.direct_counts64[k] = static_cast<uint64_t>(part.direct_counts[k] - direct_counter_bias_);
      std::pmr::vector<uint32_t>(table_resource_).swap(part.direct_counts);
      uint64_t* cnt64 = part.direct_counts64.data();
      for (; i < n; ++i) ++cnt64[codes[i] & mask];
      ch.count = 0;
      return n;
    }
    ++cnt[local];
  }
  ch.count = 0;
  return n;
}

void RadixGroupState::MaterializeDirectPartition(size_t p) {
  auto& part = partitions_[p];
  if (part.direct_materialized) return;
  part.direct_materialized = true;
  const uint32_t base = static_cast<uint32_t>(p) * direct_bucket_span_;
  const uint32_t local_len = static_cast<uint32_t>(std::min<uint64_t>(direct_bucket_span_, direct_dict_len_ - base));
  const uint64_t null_cnt = (p == 0) ? direct_null_count_.load(std::memory_order_relaxed) : 0;

  if (direct_distinct_mode_) {
    const size_t word_begin = static_cast<size_t>(uint64_t{base} >> 6);
    const size_t word_end = static_cast<size_t>((uint64_t{base} + local_len + 63) >> 6);
    size_t set_count = null_cnt ? 1 : 0;
    for (size_t wi = word_begin; wi < word_end; ++wi)
      set_count += static_cast<size_t>(std::popcount(direct_global_bits_[wi].load(std::memory_order_relaxed)));
    if (!set_count) return;
    EnsurePartitionInitialized(p);
    auto& state = *targets_[p].state;
    state.Reserve(set_count);
    if (null_cnt) state.AppendCountedGroup(0, false, 0);
    for (size_t wi = word_begin; wi < word_end; ++wi) {
      uint64_t w = direct_global_bits_[wi].load(std::memory_order_relaxed);
      while (w) {
        const unsigned bit = static_cast<unsigned>(std::countr_zero(w));
        state.AppendCountedGroup(static_cast<uint32_t>(wi * 64 + bit), true, 0);
        w &= w - 1;
      }
    }
    return;
  }

  const bool has_counts = !part.direct_counts.empty() || !part.direct_counts64.empty();
  const uint32_t low_end = (p == 0) ? std::min<uint32_t>(kDirectLowCodes, local_len) : 0;
  bool has_low = false;
  for (uint32_t i = 0; i < low_end; ++i)
    if (direct_low_counts_[i].load(std::memory_order_relaxed)) { has_low = true; break; }
  if (!has_counts && !has_low && !null_cnt) return;
  const bool use64 = !part.direct_counts64.empty();
  const auto count_at = [&](uint32_t i) -> uint64_t {
    uint64_t c = !has_counts ? 0
                             : (use64 ? part.direct_counts64[i]
                                      : static_cast<uint64_t>(part.direct_counts[i] - direct_counter_bias_));
    if (i < low_end) c += direct_low_counts_[i].load(std::memory_order_relaxed);
    return c;
  };

  size_t nonzero = null_cnt ? 1 : 0;
  if (has_counts || has_low) {
    for (uint32_t i = 0; i < local_len; ++i) nonzero += count_at(i) != 0;
  }
  if (nonzero) {
    EnsurePartitionInitialized(p);
    auto& state = *targets_[p].state;
    state.Reserve(nonzero);
    if (null_cnt) state.AppendCountedGroup(0, false, null_cnt);
    if (has_counts || has_low) {
      for (uint32_t i = 0; i < local_len; ++i) {
        const uint64_t c = count_at(i);
        if (c) state.AppendCountedGroup(base + i, true, c);
      }
    }
  }

  std::pmr::vector<uint32_t>(table_resource_).swap(part.direct_counts);
  std::pmr::vector<uint64_t>(table_resource_).swap(part.direct_counts64);
}

}  // namespace quixote::detail
