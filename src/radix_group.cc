// SPDX-License-Identifier: MIT
#include "radix_group.h"
#include "kernels_visit.h"
#include "string_ops_view.h"
#include "text_hash.h"
#include "vendor/arrow/bit_util.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cstring>

namespace quixote::detail {
namespace {

constexpr size_t kScatterTileRows = 1024;

// The first four bytes hold the SwissTable hash. When validity fits
// in two bytes, the last two bytes of the header can address chunk text.
constexpr size_t kTextOffset = 6;
static_assert(RadixGroupState::kChunkTextBytes <= UINT16_MAX + 1u);
static_assert(sizeof(RadixGroupLayout::StrRef) == sizeof(uint64_t));

inline size_t AlignUp8(size_t n) noexcept { return (n + 7) & ~size_t{7}; }

inline void SetValidBit(std::byte* row, size_t bit_index) noexcept {
  row[4 + (bit_index >> 3)] |= std::byte(1u << (bit_index & 7));
}

inline bool GetValidBit(const std::byte* row, size_t bit_index) noexcept {
  return (static_cast<uint8_t>(row[4 + (bit_index >> 3)]) >> (bit_index & 7)) & 1u;
}

}  // namespace

bool RadixGroupLayout::Supports(const BoundPlan& plan) {
  if (plan.keys.empty()) return false;
  for (const auto& key : plan.keys) {
    if (key->type.is_nested()) return false;
  }
  for (const auto& agg : plan.values) {
    if (agg->type.is_nested()) return false;
    if (agg->left && agg->left->type.is_nested()) return false;
  }
  return true;
}

RadixGroupLayout RadixGroupLayout::Build(const BoundPlan& plan) {
  RadixGroupLayout layout;
  const size_t K = plan.keys.size();
  const size_t A = plan.values.size();
  layout.valid_bytes = (K + A + 7) / 8;
  size_t off = AlignUp8(4 + layout.valid_bytes);

  layout.keys.reserve(K);
  bool all_fixed_keys = true;
  for (const auto& key : plan.keys) {
    if (key->type.has_byte_offsets()) {
      if (layout.text_offsets.empty() && 4 + layout.valid_bytes <= kTextOffset)
        layout.hashed_text_key = layout.keys.size();
      layout.keys.push_back({KeyKind::Text, off});
      layout.text_offsets.push_back(off);
      off += sizeof(StrRef);
      all_fixed_keys = false;
    } else if (key->type.id() == TypeId::Decimal128 && key->type.precision() > 18) {
      layout.keys.push_back({KeyKind::WideDecimal128, off});
      off += sizeof(Int128);
      all_fixed_keys = false;
    } else {
      layout.keys.push_back({KeyKind::Fixed64, off});
      off += sizeof(int64_t);
    }
  }

  layout.aggs.reserve(A);
  bool all_hot_aggs = true;
  for (const auto& agg : plan.values) {
    if (agg->op == Op::CountRows) {
      layout.aggs.push_back({AggKind::CountRows, 0, false});
    } else if (agg->op == Op::Count) {
      layout.aggs.push_back({AggKind::Count, 0, false});
    } else if (agg->op == Op::Sum) {
      const Type in_type = agg->left->type;
      if (agg->type == Type::Float64 || in_type.is_floating()) {
        layout.aggs.push_back({AggKind::ExtendedScalar64, off, false});
        off += sizeof(int64_t);
        all_hot_aggs = false;
      } else if (agg->type.id() == TypeId::Decimal128) {
        const bool wide = (in_type.id() == TypeId::Decimal128 && in_type.precision() > 18) ||
                          in_type == Type::UInt64;
        if (wide) {
          layout.aggs.push_back({AggKind::SumDecimal128, off, true});
          off += sizeof(Int128);
          all_hot_aggs = false;
        } else {
          layout.aggs.push_back({AggKind::SumDecimal64, off, false});
          off += sizeof(int64_t);
        }
      } else {
        layout.aggs.push_back({AggKind::SumInt, off, false});
        off += sizeof(int64_t);
      }
    } else if (agg->op == Op::Avg) {
      const Type in_type = agg->left->type;
      if (NarrowAverage(*agg)) {
        layout.aggs.push_back({AggKind::AvgInt, off, false});
        off += sizeof(int64_t);
      } else if (in_type.is_floating()) {
        layout.aggs.push_back({AggKind::ExtendedScalar64, off, false});
        off += sizeof(int64_t);
        all_hot_aggs = false;
      } else if ((in_type.id() == TypeId::Decimal128 && in_type.precision() > 18) ||
                 in_type == Type::UInt64) {
        layout.aggs.push_back({AggKind::AvgDecimal128, off, true});
        off += sizeof(Int128);
        all_hot_aggs = false;
      } else {
        layout.aggs.push_back({AggKind::AvgDecimal64, off, false});
        off += sizeof(int64_t);
      }
    } else {
      all_hot_aggs = false;
      const Type in_type = agg->left->type;
      if (in_type.has_byte_offsets()) {
        layout.aggs.push_back({AggKind::ExtendedText, off, false});
        layout.text_offsets.push_back(off);
        off += sizeof(StrRef);
      } else if (in_type.id() == TypeId::Decimal128 || in_type == Type::UInt64) {
        layout.aggs.push_back({AggKind::ExtendedDecimal128, off, true});
        off += sizeof(Int128);
      } else {
        layout.aggs.push_back({AggKind::ExtendedScalar64, off, false});
        off += sizeof(int64_t);
      }
    }
  }
  layout.row_stride = AlignUp8(off);
  layout.hot_cache_eligible = all_fixed_keys && all_hot_aggs && K >= 1 && K <= 2 && A <= 4;
  return layout;
}

std::atomic<size_t>& PartitionedGroupingActivationGroups() {
  static std::atomic<size_t> groups{0};
  return groups;
}

bool RadixGroupState::Eligible(const BoundPlan& plan, size_t contexts, bool has_prefix, bool has_sum_filter) {
  return contexts >= 2 && !has_prefix && !has_sum_filter && RadixGroupLayout::Supports(plan);
}

std::optional<std::pair<size_t, size_t>> RadixGroupState::ChooseConfig(
    const BoundPlan& plan, size_t contexts, uint64_t headroom_bytes) {
  const auto layout = RadixGroupLayout::Build(plan);
  const size_t max_p = std::clamp<size_t>(std::bit_ceil(contexts * 8), 16, 128);
  for (size_t p = max_p; p >= 16; p >>= 1) {
    for (size_t chunk : {size_t{256}, size_t{128}, size_t{64}}) {
      // Staging buffers across all workers + initial SwissTable/TempVectorStack overhead.
      const uint64_t staging = static_cast<uint64_t>(contexts) * p * chunk * layout.row_stride;
      const uint64_t per_part = static_cast<uint64_t>(p) * (32ULL << 10);
      const uint64_t total = staging + per_part;
      if (headroom_bytes >= total * 4) return std::pair{p, chunk};
    }
  }
  return std::nullopt;
}

RadixGroupState::RadixGroupState(std::pmr::memory_resource* table_resource,
                                 std::pmr::memory_resource* targets_resource,
                                 std::shared_ptr<QueryBudget> budget,
                                 const BoundPlan& plan,
                                 size_t contexts,
                                 size_t partitions,
                                 size_t chunk_rows,
                                 size_t max_queued_bytes)
    : table_resource_(table_resource),
      budget_(std::move(budget)),
      plan_(plan),
      layout_(RadixGroupLayout::Build(plan)),
      num_partitions_(partitions),
      part_shift_(64 - static_cast<unsigned>(std::countr_zero(partitions))),
      chunk_rows_(chunk_rows),
      max_queued_bytes_(max_queued_bytes),
      max_queued_rows_(std::clamp<size_t>(
          4 * max_queued_bytes / std::max<size_t>(1, partitions * layout_.row_stride),
          4 * chunk_rows, kMaxQueuedRows)),
      max_recycled_chunks_(std::clamp<size_t>(
          max_queued_bytes / std::max<size_t>(1, partitions * chunk_rows * layout_.row_stride * 2),
          1, kMaxRecycledChunks)),
      targets_(partitions, targets_resource),
      partitions_(table_resource),
      workers_(table_resource) {
  for (size_t p = 0; p < partitions; ++p) {
    auto& part = partitions_.emplace_back(table_resource);
    part.queue.reserve(max_recycled_chunks_);
    part.drain_chunks.reserve(max_recycled_chunks_);
    part.free_chunks.reserve(max_recycled_chunks_);
    part.free_hot_chunks.reserve(kMaxRecycledHotChunks);
  }
  for (size_t i = 0; i < contexts; ++i) {
    auto& w = workers_.emplace_back(table_resource);
    w.staging.reserve(partitions);
    for (size_t p = 0; p < partitions; ++p) w.staging.emplace_back(table_resource);
    w.own_part.assign(partitions, 0);
    // Start with HotCache disabled and probe lazily with a zero-alloc stack filter
    // staggered across workers so non-skewed queries avoid HotCache allocation traffic.
    w.next_hot_probe = 1 + (i & 7);
    w.hot_enabled = false;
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
#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  if (w.flush_pos == 0) {
    state.MaterializeDistinct();
    state.ExpandOrderedSums();
  }
#endif
  // Hash and encode one range of the groups a call, so that the hashing is
  // within the call's limit as well as the encoding.
  const size_t n = state.size();
  if (max_bytes != SIZE_MAX) {
    max_rows = w.flush_group_bytes ? std::clamp<size_t>(max_bytes / w.flush_group_bytes, 1, max_rows)
                                   : std::min(max_rows, kFirstHandoverRows);
  }
  const size_t end = n - w.flush_pos > max_rows ? w.flush_pos + max_rows : n;
  size_t encoded = 0;
  if (w.flush_buckets.empty()) w.flush_buckets.resize(num_partitions_);
  for (size_t id = w.flush_pos; id < end; ++id) {
    w.flush_buckets[state.RadixKeyHash(id) >> part_shift_].push_back(static_cast<uint32_t>(id));
  }
  const auto& frame_schema = GroupState::SpillSchema(plan_);
  for (size_t p = 0; p < num_partitions_; ++p) {
    auto& ids = w.flush_buckets[p];
    if (ids.empty()) continue;
    auto batch = state.EncodeSelectedPartials(budget_, frame_schema, ids);
    encoded += Columns(batch)[0].values.size();
    auto& part = partitions_[p];
    {
      std::lock_guard lock(part.mu);
      part.partial_batches.push_back(std::move(batch));
      part.queued_rows.fetch_add(ids.size(), std::memory_order_relaxed);
    }
    ids.clear();
  }
  w.flush_group_bytes = std::max<size_t>(1, encoded / (end - w.flush_pos));
  w.flush_pos = end;
  if (end < n) return false;
  w.flush_pos = 0;
  w.flush_group_bytes = 0;
  GroupState::Buckets(table_resource_).swap(w.flush_buckets);
  local_ctx.Reset();
  w.local_flushed = true;
  return true;
}

void RadixGroupState::FlushChunkToPartition(WorkerState& w, size_t p) {
  auto& st = w.staging[p];
  if (!st.count) return;
  StagedChunk full(table_resource_);
  full.rows.swap(st.rows);
  full.text.swap(st.text);
  full.count = st.count;
  st.count = 0;
  full.queued_bytes = full.rows.capacity() + (!layout_.text_offsets.empty() ? full.text.capacity() + 1 : 0);
  const size_t added_rows = full.count;
  const size_t total_q = queued_bytes_.fetch_add(full.queued_bytes, std::memory_order_relaxed) + full.queued_bytes;
  auto& part = partitions_[p];
  size_t p_rows = 0;
  {
    std::lock_guard lock(part.mu);
    part.queue.push_back(std::move(full));
    p_rows = part.queued_rows.fetch_add(added_rows, std::memory_order_relaxed) + added_rows;
    if (!part.free_chunks.empty()) {
      st = std::move(part.free_chunks.back());
      part.free_chunks.pop_back();
    }
  }
  if (p_rows >= kDrainThresholdRows || total_q >= max_queued_bytes_) {
    DrainOrTakeBack(w, p, p_rows, total_q);
    if (queued_bytes_.load(std::memory_order_relaxed) >= max_queued_bytes_) {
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
// as it did before the partitions existed. That holds for the rows the cache
// of repeated keys would take as well: what the cache already holds for the
// partition still reaches it when the cache gives those keys up.
void RadixGroupState::DrainOrTakeBack(WorkerState& w, size_t p, size_t p_rows, size_t total_q) {
  if (!DrainPartitionTry(w, p) &&
      (p_rows >= max_queued_rows_ || total_q / 2 >= max_queued_bytes_)) {
    w.own_part[p] = 1;
    w.owns_parts = true;
  }
}

void RadixGroupState::FlushHotToPartition(WorkerState& w, size_t p, bool allow_drain) {
  auto& buf = w.hot_staging[p];
  if (buf.empty()) return;
  HotChunk full(table_resource_);
  full.rows.swap(buf);
  const size_t n = full.rows.size();
  full.queued_bytes = full.rows.capacity() * sizeof(HotEvictedRow);
  const size_t total_q = queued_bytes_.fetch_add(full.queued_bytes, std::memory_order_relaxed) + full.queued_bytes;
  auto& part = partitions_[p];
  size_t p_rows = 0;
  {
    std::lock_guard lock(part.mu);
    part.hot_queue.push_back(std::move(full));
    p_rows = part.queued_rows.fetch_add(n, std::memory_order_relaxed) + n;
    if (allow_drain && !part.free_hot_chunks.empty()) {
      buf.swap(part.free_hot_chunks.back().rows);
      part.free_hot_chunks.pop_back();
    }
  }
  if (allow_drain && (p_rows >= kDrainThresholdRows || total_q >= max_queued_bytes_))
    DrainOrTakeBack(w, p, p_rows, total_q);
}

void RadixGroupState::FlushAllHotCache(WorkerState& w, bool allow_drain) {
  if (w.hot.empty()) return;
  for (auto& hs : w.hot) {
    if (!hs.occupied) continue;
    HotEvictedRow ev;
    ev.h32 = hs.h32;
    ev.key_valid = hs.key_valid;
    ev.keys[0] = hs.keys[0];
    ev.keys[1] = hs.keys[1];
    std::memcpy(ev.counts, hs.counts, sizeof(ev.counts));
    std::memcpy(ev.sums, hs.sums, sizeof(ev.sums));
    const size_t p = hs.part;
    w.hot_staging[p].push_back(ev);
    if (w.hot_staging[p].size() >= chunk_rows_) FlushHotToPartition(w, p, allow_drain);
    hs.occupied = 0;
  }
}

std::span<const uint32_t> RadixGroupState::ScatterBatch(size_t worker, KernelScratch& scratch,
                                                        std::span<const Column> input, uint64_t begin,
                                                        uint64_t count, Selection selection,
                                                        size_t drain_rows) {
  const size_t total_rows = selection ? selection->size() : static_cast<size_t>(count);
  if (!total_rows) return {};

  auto& w = workers_[worker];
  w.drain_rows = drain_rows;
  w.own_rows.clear();
  const size_t K = layout_.keys.size();
  const size_t A = layout_.aggs.size();
  const size_t stride = layout_.row_stride;

  const size_t text_count = layout_.text_offsets.size();
  const bool should_probe_hot =
      layout_.hot_cache_eligible && !w.hot_enabled && w.batches_seen >= w.next_hot_probe;
  bool use_hot = layout_.hot_cache_eligible && w.hot_enabled;
  size_t hot_hits = 0;

  // Keep tile buffers allocated once per worker (<= ~40 KiB, L1/L2 resident).
  const size_t tile_cap = std::min(total_rows, kScatterTileRows);
  if (w.tile_rows.size() < tile_cap * stride) w.tile_rows.resize(tile_cap * stride);
  if (w.tile_h64.size() < tile_cap) w.tile_h64.resize(tile_cap);
  if (w.tile_part.size() < tile_cap) w.tile_part.resize(tile_cap);
  if (w.tile_strs.size() < tile_cap * text_count)
    w.tile_strs.resize(tile_cap * text_count);
  auto& tile_strs = w.tile_strs;

  for (size_t tile_start = 0; tile_start < total_rows; tile_start += kScatterTileRows) {
    const size_t n = std::min(kScatterTileRows, total_rows - tile_start);
    const uint64_t eval_begin = selection ? begin : begin + tile_start;
    const uint64_t eval_count = selection ? count : n;
    Selection tile_sel;
    if (selection) tile_sel = selection->subspan(tile_start, n);
    auto row_at = [&](size_t r) -> uint64_t { return tile_sel ? (*tile_sel)[r] : r; };
    // A row's place in the batch, as a selection gives it to the caller.
    auto batch_row = [&](size_t r) -> uint32_t {
      return tile_sel ? (*tile_sel)[r] : static_cast<uint32_t>(tile_start + r);
    };

    std::byte* rows_base = w.tile_rows.data();
    std::memset(rows_base, 0, n * stride);
    uint64_t* h64 = w.tile_h64.data();
    std::memset(h64, 0, n * sizeof(uint64_t));
    if (text_count != 0) {
      w.tile_text_copy.clear();
      std::memset(tile_strs.data(), 0, n * text_count * sizeof(TileStr));
    }

    size_t text_slot_idx = 0;

    // 1. Evaluate keys and accumulate per-row 64-bit hashes.
    for (size_t c = 0; c < K; ++c) {
      const auto& expr = *plan_.keys[c];
      const auto& slot = layout_.keys[c];
      if (slot.kind == RadixGroupLayout::KeyKind::Text) {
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
        Vector v;
        if (expr.op == Op::Column) {
          v = ColumnVector(expr.type, input[expr.column], eval_begin);
        } else {
          scratch.next = 0;
          v = Evaluate(scratch, expr, input, eval_begin, eval_count, tile_sel);
          if (const auto err = FirstError(v, {}, eval_count, tile_sel, false))
            ThrowFailure(scratch, expr, input, eval_begin, eval_count, *err);
        }
        if (!v.validity && !tile_sel && !is_float && !is_dec &&
            (v.kind == Vector::Integers || v.kind == Vector::Integers32)) {
          if (v.kind == Vector::Integers) {
            const auto* src = v.values + v.offset * sizeof(int64_t);
            for (size_t r = 0; r < n; ++r) {
              int64_t val;
              std::memcpy(&val, src + r * sizeof(int64_t), sizeof(int64_t));
              std::byte* dst = rows_base + r * stride;
              SetValidBit(dst, c);
              std::memcpy(dst + slot.offset, &val, sizeof(int64_t));
              h64[r] = RadixStepHash(h64[r], RadixNumericLaneHash(val, true));
            }
          } else {
            const auto* src = v.values + v.offset * sizeof(int32_t);
            for (size_t r = 0; r < n; ++r) {
              int32_t v32;
              std::memcpy(&v32, src + r * sizeof(int32_t), sizeof(int32_t));
              const int64_t val = v32;
              std::byte* dst = rows_base + r * stride;
              SetValidBit(dst, c);
              std::memcpy(dst + slot.offset, &val, sizeof(int64_t));
              h64[r] = RadixStepHash(h64[r], RadixNumericLaneHash(val, true));
            }
          }
        } else {
          for (size_t r = 0; r < n; ++r) {
            const uint64_t ri = row_at(r);
            uint64_t lane = 0x9e3779b97f4a7c15ULL;
            if (IsValid(v, ri)) {
              const Int128 raw = ReadLane(v, ri);
              int64_t val = 0;
              if (is_dec) {
                val = static_cast<int64_t>(raw);
                if (val != raw) throw EngineError(ErrorCode::Invalid, "group key overflow");
              } else if (is_float) {
                val = expr.type == Type::Float32 ? FloatKey(Float32Value(raw)) : FloatKey(FloatValue(raw, expr.type));
              } else {
                val = static_cast<int64_t>(raw);
              }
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
    uint8_t* parts_out = w.tile_part.data();
    for (size_t r = 0; r < n; ++r) {
      const uint64_t h = MixRadixHash64(h64[r]);
      h64[r] = h;
      const uint32_t h32 = static_cast<uint32_t>(h);
      std::memcpy(rows_base + r * stride, &h32, sizeof(uint32_t));
      parts_out[r] = static_cast<uint8_t>(h >> part_shift_);
    }

    // Zero-allocation L1 stack skew probe on the first tile before activating HotCache.
    if (should_probe_hot && tile_start == 0) {
      std::array<uint64_t, 256> seen{};
      size_t sample_hits = 0;
      for (size_t r = 0; r < n; ++r) {
        const uint64_t sig = h64[r] | 1ULL;
        const size_t idx = (sig >> 8) & 255;
        sample_hits += (seen[idx] == sig);
        seen[idx] = sig;
      }
      if (sample_hits * 10 >= n) {
        if (w.hot_staging.empty()) w.hot_staging.resize(num_partitions_);
        if (w.hot.empty()) w.hot.assign(kHotCacheSlots, HotSlot{});
        w.hot_enabled = true;
        w.hot_probe_interval = 16;
        use_hot = true;
      } else {
        w.next_hot_probe = w.batches_seen + w.hot_probe_interval;
        w.hot_probe_interval = std::min<size_t>(w.hot_probe_interval * 2, 128);
      }
    }

    // 2. Evaluate aggregate inputs into tile_rows (and tile_strs for string aggregates).
    for (size_t a = 0; a < A; ++a) {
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
      } else if (!v.validity && !tile_sel && (v.kind == Vector::Integers || v.kind == Vector::Decimal64)) {
        const auto* src = v.values + v.offset * sizeof(int64_t);
        for (size_t r = 0; r < n; ++r) {
          std::byte* dst = rows_base + r * stride;
          SetValidBit(dst, bit_idx);
          std::memcpy(dst + slot.offset, src + r * sizeof(int64_t), sizeof(int64_t));
        }
      } else if (!v.validity && !tile_sel && (v.kind == Vector::Integers32 || v.kind == Vector::Decimal32)) {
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
            const int64_t val = static_cast<int64_t>(ReadLane(v, ri));
            std::byte* dst = rows_base + r * stride;
            SetValidBit(dst, bit_idx);
            std::memcpy(dst + slot.offset, &val, sizeof(int64_t));
          }
        }
      }
    }

    // 3. Scatter tile rows into per-partition staging chunks (or adaptive HotCache).
    auto stage_fixed = [&](size_t p, const std::byte* src) {
      auto& st = w.staging[p];
      if (st.rows.empty()) st.rows.resize(chunk_rows_ * stride);
      std::memcpy(st.rows.data() + static_cast<size_t>(st.count) * stride, src, stride);
      if (++st.count == chunk_rows_) FlushChunkToPartition(w, p);
    };
    if (use_hot) {
      constexpr size_t kHotMask = kHotCacheSlots - 1;
      HotSlot* hot = w.hot.data();
      const size_t k0_off = layout_.keys[0].offset;
      const size_t k1_off = K == 2 ? layout_.keys[1].offset : 0;
      for (size_t r = 0; r < n; ++r) {
        if (w.owns_parts && w.own_part[parts_out[r]]) {
          w.own_rows.push_back(batch_row(r));
          continue;
        }
        const std::byte* src = rows_base + r * stride;
        uint32_t h32;
        std::memcpy(&h32, src, sizeof(uint32_t));
        int64_t k0 = 0, k1 = 0;
        std::memcpy(&k0, src + k0_off, sizeof(int64_t));
        if (K == 2) std::memcpy(&k1, src + k1_off, sizeof(int64_t));
        const uint8_t kv = static_cast<uint8_t>(GetValidBit(src, 0)) |
                           (K == 2 ? static_cast<uint8_t>(GetValidBit(src, 1) << 1) : 0);
        HotSlot& hs = hot[h32 & kHotMask];
        if (hs.occupied && hs.key_valid == kv && hs.keys[0] == k0 && (K == 1 || hs.keys[1] == k1)) {
          ++hot_hits;
          for (size_t a = 0; a < A; ++a) {
            const auto& slot = layout_.aggs[a];
            if (slot.kind == RadixGroupLayout::AggKind::CountRows) {
              ++hs.counts[a];
            } else if (GetValidBit(src, K + a)) {
              ++hs.counts[a];
              if (slot.kind != RadixGroupLayout::AggKind::Count) {
                int64_t val;
                std::memcpy(&val, src + slot.offset, sizeof(int64_t));
                hs.sums[a] += val;
              }
            }
          }
          continue;
        }
        // A frequent key can share this slot with many one-off keys. Send
        // the first miss as a compact row. Only a repeated miss gets a
        // partial. A hash collision can admit a key early, but only the
        // full key comparison above can combine rows.
        if (hs.last_miss != h32) {
          hs.last_miss = h32;
          stage_fixed(parts_out[r], src);
          continue;
        }
        if (hs.occupied) {
          HotEvictedRow ev;
          ev.h32 = hs.h32;
          ev.key_valid = hs.key_valid;
          ev.keys[0] = hs.keys[0];
          ev.keys[1] = hs.keys[1];
          std::memcpy(ev.counts, hs.counts, sizeof(ev.counts));
          std::memcpy(ev.sums, hs.sums, sizeof(ev.sums));
          const size_t old_p = hs.part;
          w.hot_staging[old_p].push_back(ev);
          if (w.hot_staging[old_p].size() >= chunk_rows_) FlushHotToPartition(w, old_p);
        }
        hs = {};
        hs.keys[0] = k0;
        hs.keys[1] = k1;
        hs.h32 = h32;
        hs.key_valid = kv;
        hs.part = parts_out[r];
        hs.occupied = 1;
        for (size_t a = 0; a < A; ++a) {
          const auto& slot = layout_.aggs[a];
          if (slot.kind == RadixGroupLayout::AggKind::CountRows) {
            hs.counts[a] = 1;
          } else if (GetValidBit(src, K + a)) {
            hs.counts[a] = 1;
            if (slot.kind != RadixGroupLayout::AggKind::Count) {
              int64_t val;
              std::memcpy(&val, src + slot.offset, sizeof(int64_t));
              hs.sums[a] = val;
            }
          }
        }
      }
    } else if (text_count == 0) {
      for (size_t r = 0; r < n; ++r) {
        const size_t p = parts_out[r];
        if (w.own_part[p]) {
          w.own_rows.push_back(batch_row(r));
          continue;
        }
        stage_fixed(p, rows_base + r * stride);
      }
    } else if (layout_.hashed_text_key != SIZE_MAX && text_count == 1) {
      // Every string starts below 64 KiB. A longer string has a chunk
      // to itself, so its start still fits and its end is the chunk size.
      for (size_t r = 0; r < n; ++r) {
        const size_t p = parts_out[r];
        if (w.own_part[p]) {
          w.own_rows.push_back(batch_row(r));
          continue;
        }
        auto& st = w.staging[p];
        const auto text = tile_strs[r].Resolve(w.tile_text_copy);
        if (st.count && st.text.size() + text.size() >= kChunkTextBytes) FlushChunkToPartition(w, p);
        if (st.rows.empty()) st.rows.resize(chunk_rows_ * stride);
        auto* dst = st.rows.data() + static_cast<size_t>(st.count) * stride;
        std::memcpy(dst, rows_base + r * stride, stride);
        const auto offset = static_cast<uint16_t>(st.text.size());
        std::memcpy(dst + kTextOffset, &offset, sizeof(offset));
        if (st.text.capacity() < 4096) st.text.reserve(4096);
        if (!text.empty()) st.text.append(text);
        if (++st.count == chunk_rows_ || st.text.size() >= kChunkTextBytes) FlushChunkToPartition(w, p);
      }
    } else {
      for (size_t r = 0; r < n; ++r) {
        const size_t p = parts_out[r];
        if (w.own_part[p]) {
          w.own_rows.push_back(batch_row(r));
          continue;
        }
        auto& st = w.staging[p];
        // Measure total text bytes for this row to keep chunk text bounded cleanly.
        size_t row_text = 0;
        for (size_t ts = 0; ts < text_count; ++ts) {
          row_text += tile_strs[r * text_count + ts].length;
        }
        if (row_text > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "row text exceeds 4 GiB staging limit");
        if (st.count > 0 && (st.text.size() + row_text >= kChunkTextBytes ||
                             st.text.size() > UINT32_MAX - row_text)) {
          FlushChunkToPartition(w, p);
        }
        if (st.rows.empty()) st.rows.resize(chunk_rows_ * stride);
        if (st.text.capacity() < 4096) st.text.reserve(4096);
        std::byte* dst = st.rows.data() + static_cast<size_t>(st.count) * stride;
        std::memcpy(dst, rows_base + r * stride, stride);
        // Store the start of every field, including NULL. The next
        // offset also terminates the first key, whose slot holds its hash.
        for (size_t ts = 0; ts < text_count; ++ts) {
          const auto& field = tile_strs[r * text_count + ts];
          if (ts == 0 && layout_.hashed_text_key != SIZE_MAX) {
            const auto offset = static_cast<uint16_t>(st.text.size());
            std::memcpy(dst + kTextOffset, &offset, sizeof(offset));
          } else {
            const RadixGroupLayout::StrRef ref{static_cast<uint32_t>(st.text.size()), field.length};
            std::memcpy(dst + layout_.text_offsets[ts], &ref, sizeof(ref));
          }
          if (field.length) st.text.append(field.Resolve(w.tile_text_copy));
        }
        if (++st.count == chunk_rows_ || st.text.size() >= kChunkTextBytes) FlushChunkToPartition(w, p);
      }
    }
  }

  ++w.batches_seen;
  if (use_hot) {
    // Disable HotCache if hit rate on this batch is below 5%, backing off re-probes exponentially.
    if (hot_hits * 20 < total_rows) {
      FlushAllHotCache(w, true);
      for (size_t p = 0; p < num_partitions_; ++p) FlushHotToPartition(w, p, true);
      std::pmr::vector<HotSlot>(table_resource_).swap(w.hot);
      w.hot_enabled = false;
      w.next_hot_probe = w.batches_seen + w.hot_probe_interval;
      w.hot_probe_interval = std::min<size_t>(w.hot_probe_interval * 2, 1024);
    } else {
      w.hot_enabled = true;
      w.hot_probe_interval = 16;
    }
  }
  return w.own_rows;
}

void RadixGroupState::FinishWorkerFlush(size_t worker) {
  auto& w = workers_[worker];
  if (w.eof_flushed) return;
  w.eof_flushed = true;
  FlushAllHotCache(w, false);
  for (size_t p = 0; p < num_partitions_; ++p) {
    if (!w.hot_staging.empty() && !w.hot_staging[p].empty()) {
      HotChunk rem(table_resource_);
      rem.rows.swap(w.hot_staging[p]);
      const size_t n = rem.rows.size();
      rem.queued_bytes = rem.rows.capacity() * sizeof(HotEvictedRow);
      queued_bytes_.fetch_add(rem.queued_bytes, std::memory_order_relaxed);
      auto& part = partitions_[p];
      std::lock_guard lock(part.mu);
      part.hot_queue.push_back(std::move(rem));
      part.queued_rows.fetch_add(n, std::memory_order_relaxed);
    } else if (!w.hot_staging.empty()) {
      std::pmr::vector<HotEvictedRow>(table_resource_).swap(w.hot_staging[p]);
    }
    auto& st = w.staging[p];
    if (st.count) {
      StagedChunk rem(table_resource_);
      rem.rows.swap(st.rows);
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
      std::pmr::vector<std::byte>(table_resource_).swap(st.rows);
      std::pmr::string(table_resource_).swap(st.text);
    }
  }
  std::pmr::vector<HotSlot>(table_resource_).swap(w.hot);
  std::pmr::vector<std::byte>(table_resource_).swap(w.tile_rows);
  std::pmr::vector<uint64_t>(table_resource_).swap(w.tile_h64);
  std::pmr::vector<uint8_t>(table_resource_).swap(w.tile_part);
  std::pmr::vector<TileStr>(table_resource_).swap(w.tile_strs);
  std::pmr::string(table_resource_).swap(w.tile_text_copy);
  std::pmr::vector<uint32_t>(table_resource_).swap(w.own_rows);
  std::pmr::vector<uint8_t>(table_resource_).swap(w.own_part);
}

size_t RadixGroupState::PendingRows() const {
  size_t rows = 0;
  for (const auto& part : partitions_) rows += part.queued_rows.load(std::memory_order_relaxed);
  for (const auto& w : workers_) {
    for (const auto& st : w.staging) rows += st.count;
    for (const auto& staged : w.hot_staging) rows += staged.size();
    for (const auto& slot : w.hot) rows += slot.occupied;
  }
  return rows;
}

size_t RadixGroupState::PendingBytes() const {
  size_t bytes = queued_bytes_.load(std::memory_order_relaxed);
  for (const auto& w : workers_) {
    for (const auto& st : w.staging) bytes += static_cast<size_t>(st.count) * layout_.row_stride + st.text.size();
    for (const auto& rows : w.hot_staging) bytes += rows.size() * sizeof(HotEvictedRow);
    for (const auto& slot : w.hot) bytes += slot.occupied ? sizeof(HotEvictedRow) : 0;
  }
  return bytes;
}

#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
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
#endif

void RadixGroupState::EnsurePartitionInitialized(size_t p) {
  auto& part = partitions_[p];
  if (!targets_[p].state) targets_[p].Init(table_resource_, plan_);
#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  if (layout_.keys.size() == 1 && layout_.keys.front().kind == RadixGroupLayout::KeyKind::Text) return;
#endif
  if (!part.swiss) {
    part.swiss.emplace(table_resource_);
    part.temp.emplace(table_resource_, 8 * SwissTable::kMiniBatchLength);
  }
}

void RadixGroupState::MergePartitionPartials(size_t p, const Batch& batch) {
  auto& part = partitions_[p];
  auto& state = *targets_[p].state;
#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  if (!part.swiss) {
    // Decode single-text-key handover records directly into the partition's
    // string pool and accumulators without building a temporary GroupState.
    state.MergePartialsTextKey(batch, part.null_group);
    return;
  }
#endif
  state.MergePartialsWithSwiss(batch, *part.swiss, *part.temp);
}

void RadixGroupState::IngestStagedChunk(size_t p, const StagedChunk& chunk,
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
  const std::byte* rows = chunk.rows.data();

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
  auto text_offset = [&](size_t r) -> size_t {
    if (r == n) return chunk.text.size();
    uint16_t offset;
    std::memcpy(&offset, rows + r * stride + kTextOffset, sizeof(offset));
    return offset;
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
  int64_t empty_id = -1;
  for (size_t r = 0; r < n; ++r) {
    const std::byte* src = rows + r * stride;
    constexpr size_t kByteLookahead = 12;
    if (text_key != SIZE_MAX && r + kByteLookahead < n) {
      if (const auto candidate = gids[r + kByteLookahead])
        __builtin_prefetch(state.strings.Get(candidate - 1).data(), 0, 1);
    }
    std::memcpy(&hbuf[r], src, sizeof(uint32_t));
    for (size_t c = 0; c < K; ++c) {
      const bool present = GetValidBit(src, c);
      vbuf[r * K + c] = present;
      if (!present) {
        kbuf[r * K + c] = 0;
        continue;
      }
      const auto& ks = layout_.keys[c];
      if (ks.kind == RadixGroupLayout::KeyKind::Fixed64) {
        std::memcpy(&kbuf[r * K + c], src + ks.offset, sizeof(int64_t));
      } else if (c == text_key) {
        const size_t off = text_offset(r);
        // The next string starts in this row or the next one. A
        // second field can follow a key longer than the chunk target.
        size_t end;
        if (layout_.text_offsets.size() == 1) {
          end = text_offset(r + 1);
        } else {
          uint32_t next;
          std::memcpy(&next, src + layout_.text_offsets[1], sizeof(next));
          end = next;
        }
        const std::string_view sv(chunk.text.data() + off, end - off);
        // The offsets alone identify an empty string. NULL was handled
        // above, and every present empty key in this chunk has the same ID.
        if (sv.empty()) {
          if (empty_id < 0) empty_id = state.strings.Intern(sv, text_hash(r));
          kbuf[r * K + c] = empty_id;
        } else {
          kbuf[r * K + c] = state.strings.Intern(sv, text_hash(r));
        }
      } else if (ks.kind == RadixGroupLayout::KeyKind::Text) {
        RadixGroupLayout::StrRef ref;
        std::memcpy(&ref, src + ks.offset, sizeof(ref));
        const std::string_view sv(chunk.text.data() + ref.offset, ref.length);
        // Each partition already has its own string pool. A second cache
        // can cost 4 MiB per partition even when most keys are new.
        kbuf[r * K + c] = state.strings.Intern(sv);
      } else {
        const std::string_view bytes(reinterpret_cast<const char*>(src + ks.offset), sizeof(Int128));
#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
        kbuf[r * K + c] = state.InternKey(bytes);
#else
        kbuf[r * K + c] = state.strings.Intern(bytes);
#endif
      }
    }
  }

#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  if (!part.swiss) {
    for (size_t r = 0; r < n; ++r)
      gids[r] = state.MapTextKey(part.null_group, kbuf[r], vbuf[r]);
  } else
#endif
  {
    state.MapKeysWithSwiss(*part.swiss, *part.temp, kbuf, vbuf, hbuf, gids);
  }

  auto* accs = state.accumulators().data();
  for (size_t a = 0; a < A; ++a) {
    const auto& as = layout_.aggs[a];
    const auto& expr = *plan_.values[a];
    const size_t bit_idx = K + a;
    switch (as.kind) {
      case RadixGroupLayout::AggKind::CountRows:
        for (size_t r = 0; r < n; ++r) ++accs[static_cast<size_t>(gids[r]) * A + a].count;
        break;
      case RadixGroupLayout::AggKind::Count:
        for (size_t r = 0; r < n; ++r) {
          accs[static_cast<size_t>(gids[r]) * A + a].count += GetValidBit(rows + r * stride, bit_idx);
        }
        break;
      case RadixGroupLayout::AggKind::SumInt:
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) continue;
          int64_t val;
          std::memcpy(&val, src + as.offset, sizeof(int64_t));
          auto& target = accs[static_cast<size_t>(gids[r]) * A + a];
          ++target.count;
          target.sum += static_cast<uint64_t>(val);
        }
        break;
      case RadixGroupLayout::AggKind::AvgInt:
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) continue;
          int64_t val;
          std::memcpy(&val, src + as.offset, sizeof(int64_t));
          auto& target = accs[static_cast<size_t>(gids[r]) * A + a];
          AddNarrowAverage(target, state.aggregate_storage, expr.left->type, val, 1);
        }
        break;
      case RadixGroupLayout::AggKind::SumDecimal64:
      case RadixGroupLayout::AggKind::AvgDecimal64: {
        bool overflow = false;
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) continue;
          int64_t val;
          std::memcpy(&val, src + as.offset, sizeof(int64_t));
          const uint32_t gid = gids[r];
          auto& target = accs[static_cast<size_t>(gid) * A + a];
          overflow |= ++target.count == 0;
          state.Decimal(gid, a).Add(Int128{val});
        }
        if (overflow) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
        break;
      }
      case RadixGroupLayout::AggKind::SumDecimal128:
      case RadixGroupLayout::AggKind::AvgDecimal128: {
        bool overflow = false;
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) continue;
          Int128 val;
          std::memcpy(&val, src + as.offset, sizeof(Int128));
          const uint32_t gid = gids[r];
          auto& target = accs[static_cast<size_t>(gid) * A + a];
          overflow |= ++target.count == 0;
          state.Decimal(gid, a).Add(val);
        }
        if (overflow) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
        break;
      }
      case RadixGroupLayout::AggKind::ExtendedScalar64:
        for (size_t r = 0; r < n; ++r) {
          const std::byte* src = rows + r * stride;
          if (!GetValidBit(src, bit_idx)) continue;
          int64_t val;
          std::memcpy(&val, src + as.offset, sizeof(int64_t));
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

void RadixGroupState::IngestHotRows(size_t p, std::span<const HotEvictedRow> rows,
                                    std::pmr::vector<int64_t>& kbuf,
                                    std::pmr::vector<uint8_t>& vbuf,
                                    std::pmr::vector<uint32_t>& hbuf,
                                    std::pmr::vector<uint32_t>& gids) {
  const size_t n = rows.size();
  if (!n) return;
  auto& part = partitions_[p];
  auto& state = *targets_[p].state;
  const size_t K = layout_.keys.size();
  const size_t A = layout_.aggs.size();

  kbuf.resize(n * K);
  vbuf.resize(n * K);
  hbuf.resize(n);
  gids.resize(n);

  for (size_t r = 0; r < n; ++r) {
    hbuf[r] = rows[r].h32;
    kbuf[r * K] = rows[r].keys[0];
    vbuf[r * K] = rows[r].key_valid & 1u;
    if (K == 2) {
      kbuf[r * K + 1] = rows[r].keys[1];
      vbuf[r * K + 1] = (rows[r].key_valid >> 1) & 1u;
    }
  }
  state.MapKeysWithSwiss(*part.swiss, *part.temp, kbuf, vbuf, hbuf, gids);

  auto* accs = state.accumulators().data();
  for (size_t a = 0; a < A; ++a) {
    const auto kind = layout_.aggs[a].kind;
    if (kind == RadixGroupLayout::AggKind::CountRows || kind == RadixGroupLayout::AggKind::Count) {
      for (size_t r = 0; r < n; ++r) accs[static_cast<size_t>(gids[r]) * A + a].count += rows[r].counts[a];
    } else if (kind == RadixGroupLayout::AggKind::SumInt) {
      for (size_t r = 0; r < n; ++r) {
        auto& target = accs[static_cast<size_t>(gids[r]) * A + a];
        target.count += rows[r].counts[a];
        target.sum += static_cast<uint64_t>(rows[r].sums[a]);
      }
    } else if (kind == RadixGroupLayout::AggKind::AvgInt) {
      for (size_t r = 0; r < n; ++r) {
        auto& target = accs[static_cast<size_t>(gids[r]) * A + a];
        AddNarrowAverage(target, state.aggregate_storage, plan_.values[a]->left->type,
                         rows[r].sums[a], rows[r].counts[a]);
      }
    } else {
      bool overflow = false;
      for (size_t r = 0; r < n; ++r) {
        if (!rows[r].counts[a]) continue;
        const uint32_t gid = gids[r];
        auto& target = accs[static_cast<size_t>(gid) * A + a];
        overflow |= rows[r].counts[a] > UINT64_MAX - target.count;
        target.count += rows[r].counts[a];
        state.Decimal(gid, a).Add(rows[r].sums[a]);
      }
      if (overflow) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
    }
  }
}

size_t RadixGroupState::DrainPartitionPass(size_t p, size_t max_rows) {
  auto& part = partitions_[p];
  auto& kbuf = part.drain_kbuf;
  auto& vbuf = part.drain_vbuf;
  auto& hbuf = part.drain_hbuf;
  auto& gids = part.drain_gids;
  auto& partials = part.drain_partials;
  auto& hot_chunks = part.drain_hot;
  auto& chunks = part.drain_chunks;

  partials.clear();
  hot_chunks.clear();
  chunks.clear();
  size_t rows = 0;
  {
    std::lock_guard lock(part.mu);
    if (part.partial_batches.empty() && part.hot_queue.empty() && part.queue.empty()) return 0;
    const size_t queued = part.queued_rows.load(std::memory_order_relaxed);
    if (queued <= max_rows) {
      partials.swap(part.partial_batches);
      hot_chunks.swap(part.hot_queue);
      chunks.swap(part.queue);
      part.queued_rows.store(0, std::memory_order_relaxed);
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
      take(part.hot_queue, hot_chunks, [](const HotChunk& chunk) { return chunk.rows.size(); });
      take(part.queue, chunks, [](const StagedChunk& chunk) { return size_t(chunk.count); });
      part.queued_rows.store(queued - std::min(queued, rows), std::memory_order_relaxed);
    }
  }
  size_t popped_bytes = 0;
  for (const auto& hc : hot_chunks) popped_bytes += hc.queued_bytes;
  for (const auto& ch : chunks) popped_bytes += ch.queued_bytes;
  if (popped_bytes) queued_bytes_.fetch_sub(popped_bytes, std::memory_order_relaxed);

  EnsurePartitionInitialized(p);
  for (const auto& batch : partials) MergePartitionPartials(p, batch);
  partials.clear();
  for (auto& hc : hot_chunks) {
    for (size_t off = 0; off < hc.rows.size(); off += SwissTable::kMiniBatchLength) {
      const size_t cnt = std::min<size_t>(SwissTable::kMiniBatchLength, hc.rows.size() - off);
      IngestHotRows(p, std::span(hc.rows).subspan(off, cnt), kbuf, vbuf, hbuf, gids);
    }
    hc.rows.clear();
    hc.queued_bytes = 0;
  }
  for (auto& ch : chunks) {
    IngestStagedChunk(p, ch, kbuf, vbuf, hbuf, gids);
    ch.count = 0;
    ch.queued_bytes = 0;
    ch.text.clear();
  }
  // Recycle chunks into the partition free list so workers avoid BudgetResource mutex traffic.
  if (!chunks.empty() || !hot_chunks.empty()) {
    std::lock_guard lock(part.mu);
    for (auto& ch : chunks) {
      if (part.free_chunks.size() < max_recycled_chunks_ && ch.text.capacity() <= kChunkTextBytes * 2) {
        part.free_chunks.push_back(std::move(ch));
      }
    }
    for (auto& hc : hot_chunks) {
      if (part.free_hot_chunks.size() < kMaxRecycledHotChunks) {
        part.free_hot_chunks.push_back(std::move(hc));
      }
    }
  }
  chunks.clear();
  hot_chunks.clear();
  return rows;
}

bool RadixGroupState::DrainPartitionTry(WorkerState& w, size_t p) {
  if (!w.drain_rows) return false;
  auto& part = partitions_[p];
  if (part.draining.exchange(true, std::memory_order_acquire)) return false;
  // A pass that throws stops between a group's key and its aggregate slots.
  // The claim is not released then: no context may read this partition again,
  // and the query fails with the error the pass raised.
  const size_t rows = DrainPartitionPass(p, w.drain_rows);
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
  std::pmr::vector<HotChunk>(table_resource_).swap(part.free_hot_chunks);
  std::pmr::vector<int64_t>(table_resource_).swap(part.drain_kbuf);
  std::pmr::vector<uint8_t>(table_resource_).swap(part.drain_vbuf);
  std::pmr::vector<uint32_t>(table_resource_).swap(part.drain_hbuf);
  std::pmr::vector<uint32_t>(table_resource_).swap(part.drain_gids);
  std::pmr::vector<Batch>(table_resource_).swap(part.drain_partials);
  std::pmr::vector<HotChunk>(table_resource_).swap(part.drain_hot);
  std::pmr::vector<StagedChunk>(table_resource_).swap(part.drain_chunks);
  if (targets_[p].state) targets_[p].state->DropLookup();
}

bool RadixGroupState::DrainPartitionFinal(size_t p, size_t max_rows) {
  auto& part = partitions_[p];
  for (size_t rows = 0; rows < max_rows;) {
    std::optional<Batch> partial;
    std::optional<HotChunk> hot;
    std::optional<StagedChunk> chunk;
    {
      std::lock_guard lock(part.mu);
      if (!part.partial_batches.empty()) {
        partial.emplace(std::move(part.partial_batches.back()));
        part.partial_batches.pop_back();
      } else if (!part.hot_queue.empty()) {
        hot.emplace(std::move(part.hot_queue.back()));
        part.hot_queue.pop_back();
      } else if (!part.queue.empty()) {
        chunk.emplace(std::move(part.queue.back()));
        part.queue.pop_back();
      } else {
        part.queued_rows.store(0, std::memory_order_relaxed);
        break;
      }
    }
    EnsurePartitionInitialized(p);
    if (partial) {
      MergePartitionPartials(p, *partial);
      rows += partial->num_rows();
    } else if (hot) {
      queued_bytes_.fetch_sub(hot->queued_bytes, std::memory_order_relaxed);
      for (size_t off = 0; off < hot->rows.size(); off += SwissTable::kMiniBatchLength) {
        const size_t cnt = std::min<size_t>(SwissTable::kMiniBatchLength, hot->rows.size() - off);
        IngestHotRows(p, std::span(hot->rows).subspan(off, cnt), part.drain_kbuf, part.drain_vbuf,
                      part.drain_hbuf, part.drain_gids);
      }
      rows += hot->rows.size();
    } else {
      queued_bytes_.fetch_sub(chunk->queued_bytes, std::memory_order_relaxed);
      IngestStagedChunk(p, *chunk, part.drain_kbuf, part.drain_vbuf, part.drain_hbuf, part.drain_gids);
      rows += chunk->count;
    }
  }
  {
    std::lock_guard lock(part.mu);
    if (!part.partial_batches.empty() || !part.hot_queue.empty() || !part.queue.empty()) return false;
    part.queued_rows.store(0, std::memory_order_relaxed);
  }
  DropPartitionLookup(p);
  return true;
}

std::optional<Batch> RadixGroupState::PopSpillPartialBatch(size_t p) {
  auto& part = partitions_[p];
  if (part.partial_batches.empty()) return std::nullopt;
  Batch batch = std::move(part.partial_batches.back());
  part.partial_batches.pop_back();
  return batch;
}

bool RadixGroupState::DrainSpillSlice(size_t p, size_t max_rows) {
  auto& part = partitions_[p];
  if (part.hot_queue.empty() && part.queue.empty()) return false;
  EnsurePartitionInitialized(p);
  std::pmr::vector<int64_t> kbuf(table_resource_);
  std::pmr::vector<uint8_t> vbuf(table_resource_);
  std::pmr::vector<uint32_t> hbuf(table_resource_);
  std::pmr::vector<uint32_t> gids(table_resource_);
  size_t drained = 0;
  while (!part.hot_queue.empty() && (drained == 0 || drained < max_rows)) {
    HotChunk hc = std::move(part.hot_queue.back());
    part.hot_queue.pop_back();
    if (hc.queued_bytes) queued_bytes_.fetch_sub(hc.queued_bytes, std::memory_order_relaxed);
    for (size_t off = 0; off < hc.rows.size(); off += SwissTable::kMiniBatchLength) {
      const size_t cnt = std::min<size_t>(SwissTable::kMiniBatchLength, hc.rows.size() - off);
      IngestHotRows(p, std::span(hc.rows).subspan(off, cnt), kbuf, vbuf, hbuf, gids);
    }
    drained += hc.rows.size();
  }
  while (!part.queue.empty() && (drained == 0 || drained < max_rows)) {
    StagedChunk ch = std::move(part.queue.back());
    part.queue.pop_back();
    if (ch.queued_bytes) queued_bytes_.fetch_sub(ch.queued_bytes, std::memory_order_relaxed);
    IngestStagedChunk(p, ch, kbuf, vbuf, hbuf, gids);
    drained += ch.count;
  }
  DropPartitionLookup(p);
  return true;
}

}  // namespace quixote::detail
