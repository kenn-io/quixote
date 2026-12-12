// SPDX-License-Identifier: MIT
#pragma once
#include "grouping.h"
#include "swiss_table.h"
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

namespace quixote::detail {

// Mixes a 64-bit hash so both high bits (partition selection) and low 32 bits
// (SwissTable block/stamp lookup) have full avalanche diffusion.
inline uint64_t MixDistinctHash64(uint64_t h) noexcept {
  h ^= h >> 33;
  h *= 0xff51afd7ed558ccdULL;
  h ^= h >> 33;
  h *= 0xc4ceb9fe1a85ec53ULL;
  h ^= h >> 33;
  return h;
}

inline uint64_t DistinctStepHash(uint64_t prev, uint64_t lane) noexcept {
  return prev ^ (lane + 0x9e3779b97f4a7c15ULL + (prev << 6) + (prev >> 2));
}

inline uint64_t DistinctNumericLaneHash(int64_t value, bool valid) noexcept {
  if (!valid) return 0x9e3779b97f4a7c15ULL;
  return __builtin_bswap64(static_cast<uint64_t>(value) * 11400714785074694791ULL);
}

// Compact SwissTable-backed hash set of (k_0, ..., k_{K-1}, x) tuples where x
// is never null and k_0..k_{K-1} may be nullable. Stores only key lanes,
// validity bytes, optional interned strings/wide decimals, and SwissTable
// index storage (no hashes array or aggregate accumulators).
class DistinctTable {
 public:
  DistinctTable(std::pmr::memory_resource* resource,
                std::span<const Type> tuple_types,
                size_t group_key_count);

  DistinctTable(const DistinctTable&) = delete;
  DistinctTable& operator=(const DistinctTable&) = delete;

  size_t size() const noexcept { return width_ ? keys_.size() / width_ : 0; }
  bool empty() const noexcept { return size() == 0; }
  size_t width() const noexcept { return width_; }
  size_t group_key_count() const noexcept { return group_key_count_; }

  int64_t InternKey(std::string_view text);
  std::string_view GetText(int64_t id) const noexcept { return strings_.Get(id); }
  const StringPool& strings() const noexcept { return strings_; }

  // Inserts a batch of tuples (width_ keys and width_ validity bytes per row;
  // for the distinct column at index group_key_count_, validity is always 1).
  void InsertBatch(std::span<const int64_t> keys,
                   std::span<const uint8_t> valid,
                   std::span<const uint32_t> hashes);

  // Merges all tuples from another DistinctTable of the same schema into this one.
  void MergeFrom(const DistinctTable& other);

  // Encodes deduplicated tuples [offset, ...) into a key-only binary spill frame
  // compatible with GroupState::PartitionPartials. Advances offset.
  Batch EncodeKeyFrame(const std::shared_ptr<QueryBudget>& budget,
                       const Schema& frame_schema,
                       size_t& offset,
                       size_t max_rows,
                       size_t max_bytes) const;

  // Decodes a key-only binary spill frame and inserts its tuples into this table.
  void MergeKeyFrame(const Batch& frame);

  // Drops SwissTable + TempVectorStack index memory while keeping keys_/valid_/strings_.
  void DropLookup();

  // Releases all storage.
  void Clear();

  std::span<const int64_t> keys() const noexcept { return keys_; }
  std::span<const uint8_t> valid() const noexcept { return valid_; }
  std::span<const Type> tuple_types() const noexcept { return tuple_types_; }
  uint64_t TupleHash64(size_t row) const noexcept;

 private:
  struct InternCacheSlot {
    static constexpr size_t kMaxInline = 24;
    uint64_t hash = 0;
    int64_t id = 0;
    uint32_t length = 0;
    uint8_t occupied = 0;
    char bytes[kMaxInline]{};
  };

  void EnsureLookup();

  std::pmr::memory_resource* resource_;
  std::pmr::vector<Type> tuple_types_;
  size_t group_key_count_ = 0;
  size_t width_ = 0;
  bool has_interned_ = false;
  std::pmr::vector<int64_t> keys_;
  std::pmr::vector<uint8_t> valid_;
  StringPool strings_;
  std::pmr::vector<InternCacheSlot> intern_cache_;
  std::optional<SwissTable> swiss_;
  std::optional<swiss_util::TempVectorStack> temp_;
};

// One aggregate that reads an operand's distinct values: its place among the
// plan's aggregates and the reduction that stores it, which is a Count, Sum or
// Avg of the operand from DistinctStoragePlan.
struct DistinctReduction {
  size_t slot = 0;
  const BoundExpr* reduction = nullptr;
};

// One distinct operand of a plan and the aggregates of its distinct values.
// COUNT, SUM and AVG of the same operand share its set of tuples.
struct DistinctOperand {
  std::shared_ptr<const BoundExpr> expr;
  std::vector<DistinctReduction> reductions;
};
std::vector<DistinctOperand> DistinctOperands(const BoundPlan& plan, const BoundPlan& storage);

// Adds every tuple of `table` to the scalar state of a plan with no keys:
// `accumulators` and `decimals` have one entry for each of the plan's
// aggregates, and each reduction adds to the entry of its slot.
void AddDistinctValues(const DistinctTable& table, std::span<const DistinctReduction> reductions,
                       std::span<Accumulator> accumulators, std::span<DecimalSum> decimals);

// The reductions of one operand's distinct values by group, taken from a
// finalized DistinctTable so the table can be freed before the groups are
// added to the GroupStates.
struct GroupDistinctSummary {
  size_t key_count = 0;
  std::span<const DistinctReduction> reductions;
  std::pmr::vector<int64_t> keys;
  std::pmr::vector<uint8_t> valid;
  std::pmr::vector<uint64_t> counts;
  // One entry a group for each reduction, in their order; empty where every
  // reduction is a count.
  std::pmr::vector<Accumulator> accumulators;
  std::pmr::vector<DecimalSum> decimals;
  StringPool strings;

  GroupDistinctSummary(std::pmr::memory_resource* r, std::span<const DistinctReduction> reductions, size_t kcount)
      : key_count(kcount), reductions(reductions), keys(r), valid(r), counts(r), accumulators(r), decimals(r),
        strings(r, r) {}

  size_t size() const noexcept { return counts.size(); }
  bool empty() const noexcept { return counts.empty(); }
};

// Summarizes a finalized DistinctTable (with group_key_count >= 1) into one
// entry per distinct group key k.
GroupDistinctSummary SummarizeDistinctTable(std::pmr::memory_resource* resource,
                                            const DistinctTable& table,
                                            std::span<const DistinctReduction> reductions);

// Native parallel COUNT(DISTINCT) execution state inside a single GroupBy/Reduce
// Pipeline stage. Supports 1..D distinct operands alongside any regular aggregates
// for both global (K == 0) and grouped (K >= 1) plans, with adaptive per-operand
// transition from local SwissTable to hash-partitioned SwissTable, optional L1
// duplicate dropping, and single-run disk spill handoff.
class DistinctState {
 public:
  static constexpr size_t kPartitionThreshold = 8192;
  static constexpr size_t kDrainThresholdRows = 4096;
  static constexpr size_t kSeenFilterSlots = 2048;
  static constexpr size_t kChunkTextBytes = 64 << 10;
  static constexpr size_t kMaxRecycledChunks = 32;

  enum class LaneKind : uint8_t { Fixed64, Text, WideDecimal128 };

  struct StagedChunk {
    std::pmr::vector<std::byte> rows;
    std::pmr::vector<char> text;
    uint32_t count = 0;
    size_t queued_bytes = 0;

    explicit StagedChunk(std::pmr::memory_resource* r) : rows(r), text(r) {}
  };

  // `operands` are the plan's, from DistinctOperands, and outlive this state.
  DistinctState(std::pmr::memory_resource* table_resource,
                std::shared_ptr<QueryBudget> budget,
                const BoundPlan& plan,
                std::span<const DistinctOperand> operands,
                size_t contexts);
  ~DistinctState() = default;

  DistinctState(const DistinctState&) = delete;
  DistinctState& operator=(const DistinctState&) = delete;

  static bool HasDistinct(const BoundPlan& plan);

  size_t num_operands() const noexcept { return operands_.size(); }
  std::span<const Type> tuple_types(size_t d) const noexcept { return operands_[d].layout.tuple_types; }
  size_t group_key_count() const noexcept { return key_count_; }

  // Evaluates group keys (once per tile) and each distinct operand, ingesting
  // non-null rows into either the operand's local table or partitioned chunks.
  void IngestBatch(size_t worker, KernelScratch& scratch, std::span<const Column> input,
                   uint64_t begin, uint64_t count, Selection selection);

  // Parallel EOF finalization (work-stealing across all contexts).
  size_t ClaimEofWorker() {
    const size_t w = next_eof_worker_.fetch_add(1, std::memory_order_relaxed);
    return w < workers_.size() ? w : SIZE_MAX;
  }
  void FinishWorkerFlush(size_t worker);
  bool MarkWorkerFlushedEof() {
    return eof_workers_flushed_.fetch_add(1, std::memory_order_acq_rel) + 1 == workers_.size();
  }
  bool AllEofWorkersFlushed() const {
    return eof_workers_flushed_.load(std::memory_order_acquire) == workers_.size();
  }

  // Total finalization tasks across all operands (P per partitioned operand, 1 per local operand).
  size_t TotalFinalTasks() const noexcept { return total_final_tasks_.load(std::memory_order_acquire); }
  void PrepareFinalTasks();
  // A context can ask between the last worker's flush and PrepareFinalTasks.
  // That request must not take an index, or the task with it would never run.
  size_t ClaimFinalTask() {
    if (!final_tasks_prepared_.load(std::memory_order_acquire)) return SIZE_MAX;
    const size_t t = next_final_task_.fetch_add(1, std::memory_order_relaxed);
    return t < TotalFinalTasks() ? t : SIZE_MAX;
  }
  // Runs one finalization task (partition drain or local merge) and frees its
  // DistinctTable. With keys it leaves a summary for FoldSummaryInto. With none
  // it adds the table's reductions to `accumulators` and `decimals`, the
  // caller's scalar state, which has one entry for each of the plan's aggregates.
  void RunFinalTask(size_t task_id, std::span<Accumulator> accumulators, std::span<DecimalSum> decimals);
  bool MarkFinalTaskDone() {
    return final_tasks_done_.fetch_add(1, std::memory_order_acq_rel) + 1 == TotalFinalTasks();
  }
  bool AllFinalTasksDone() const {
    return final_tasks_prepared_.load(std::memory_order_acquire) &&
           final_tasks_done_.load(std::memory_order_acquire) == TotalFinalTasks();
  }

  // Phase 3 (only when K >= 1): fold summaries into per-context GroupStates.
  size_t ClaimSummaryTask() {
    const size_t s = next_summary_task_.fetch_add(1, std::memory_order_relaxed);
    return s < summaries_.size() ? s : SIZE_MAX;
  }
  void FoldSummaryInto(size_t summary_id, GroupState& target);
  bool MarkSummaryDone() {
    return summaries_done_.fetch_add(1, std::memory_order_acq_rel) + 1 == summaries_.size();
  }
  bool AllSummariesDone() const {
    return summaries_done_.load(std::memory_order_acquire) == summaries_.size();
  }
  size_t num_summaries() const noexcept { return summaries_.size(); }

  // Spill-flush helpers (called by context 0 with no active input workers).
  // Encodes up to max_rows/max_bytes from operand d into a key-only spill frame,
  // releasing finished workers/partitions monotonically. Returns nullopt when d is empty.
  std::optional<Batch> PopSpillKeyFrame(size_t d, const Schema& frame_schema,
                                        size_t max_rows, size_t max_bytes);
  // Resets all operand/worker state after spilling so Input phase can resume cleanly.
  void ResetAfterSpill();

 private:
  struct TileStr {
    const char* direct = nullptr;
    uint32_t offset = 0;
    uint32_t length = 0;

    std::string_view Resolve(const std::pmr::vector<char>& copy_buf) const noexcept {
      if (!length) return {};
      return direct ? std::string_view(direct, length) : std::string_view(copy_buf.data() + offset, length);
    }
  };

  struct StrRef {
    uint32_t offset;
    uint32_t length;
  };

  struct SeenSlot {
    int64_t k0 = 0;
    int64_t val = 0;
    uint8_t k0_valid = 0;
    uint8_t occupied = 0;
  };

  struct alignas(64) Partition {
    std::mutex mu;
    std::pmr::vector<StagedChunk> queue;
    std::pmr::vector<StagedChunk> free_chunks;
    std::atomic<size_t> queued_rows{0};
    std::atomic<bool> draining{false};
    std::optional<DistinctTable> table;
    // Reusable drain scratch (exclusively owned while draining == true or at EOF/spill).
    std::pmr::vector<int64_t> drain_kbuf;
    std::pmr::vector<uint8_t> drain_vbuf;
    std::pmr::vector<uint32_t> drain_hbuf;
    std::pmr::vector<StagedChunk> drain_chunks;

    explicit Partition(std::pmr::memory_resource* r)
        : queue(r), free_chunks(r), drain_kbuf(r), drain_vbuf(r), drain_hbuf(r), drain_chunks(r) {}
  };

  struct OperandLayout {
    std::span<const DistinctReduction> reductions;
    const BoundExpr* expr = nullptr;
    LaneKind val_kind = LaneKind::Fixed64;
    std::vector<Type> tuple_types;
    std::vector<size_t> col_offsets;  // K + 1 offsets inside StagedChunk row
    size_t valid_bytes = 0;
    size_t row_stride = 0;
    size_t text_slot_count = 0;
    bool has_text = false;
    bool filter_eligible = false;
  };

  struct Operand {
    OperandLayout layout;
    std::mutex init_mu;
    std::atomic<bool> partitioned{false};
    size_t num_partitions = 0;
    unsigned part_shift = 0;
    size_t chunk_rows = 0;
    size_t max_queued_bytes = 0;
    size_t max_recycled_chunks = 0;
    std::atomic<size_t> queued_bytes{0};
    std::pmr::deque<Partition> partitions;
    // Spill flush cursor for this operand.
    size_t spill_worker = 0;
    size_t spill_part = 0;
    size_t spill_offset = 0;
    bool spill_workers_flushed = false;

    explicit Operand(std::pmr::memory_resource* r) : partitions(r) {}
  };

  struct WorkerOperandState {
    std::optional<DistinctTable> local;
    std::pmr::vector<StagedChunk> staging;
    std::pmr::vector<SeenSlot> seen_filter;
    size_t batches_seen = 0;
    size_t next_filter_probe = 0;
    size_t filter_probe_interval = 16;
    bool filter_enabled = false;
    bool local_flushed = false;

    explicit WorkerOperandState(std::pmr::memory_resource* r)
        : staging(r), seen_filter(r) {}
  };

  struct alignas(64) WorkerState {
    std::pmr::deque<WorkerOperandState> ops;
    // Shared per-tile key evaluation buffers (evaluated once across all D operands).
    std::pmr::vector<int64_t> tile_keys;       // n * K
    std::pmr::vector<uint8_t> tile_key_valid;  // n * K
    std::pmr::vector<uint64_t> tile_key_hash;  // n
    std::pmr::vector<Int128> tile_wide_keys;   // n * num_wide_keys
    std::pmr::vector<TileStr> tile_key_strs;   // n * num_text_keys
    std::pmr::vector<char> tile_key_text_copy;
    // Per-operand tile scratch.
    std::pmr::vector<int64_t> tile_val64;
    std::pmr::vector<Int128> tile_val128;
    std::pmr::vector<uint8_t> tile_val_valid;
    std::pmr::vector<TileStr> tile_val_strs;
    std::pmr::vector<char> tile_val_text_copy;
    std::pmr::vector<uint64_t> tile_h64;
    std::pmr::vector<uint32_t> tile_h32;
    std::pmr::vector<int64_t> local_kbuf;
    std::pmr::vector<uint8_t> local_vbuf;
    std::pmr::vector<uint32_t> local_hbuf;
    std::pmr::vector<std::byte> row_scratch;
    bool eof_flushed = false;

    explicit WorkerState(std::pmr::memory_resource* r)
        : ops(r), tile_keys(r), tile_key_valid(r), tile_key_hash(r), tile_wide_keys(r),
          tile_key_strs(r), tile_key_text_copy(r), tile_val64(r), tile_val128(r),
          tile_val_valid(r), tile_val_strs(r), tile_val_text_copy(r), tile_h64(r),
          tile_h32(r), local_kbuf(r), local_vbuf(r), local_hbuf(r), row_scratch(r) {}
  };

  struct FinalTask {
    size_t operand = 0;
    size_t partition = 0;
    bool partitioned = false;
  };

  void TryActivatePartitioned(size_t d);
  void FlushWorkerLocalToPartitions(size_t worker, size_t d);
  void FlushChunkToPartition(size_t d, WorkerOperandState& wo, size_t p, bool allow_drain);
  void DrainPartitionTry(size_t d, size_t p);
  void DrainPartitionLoop(size_t d, size_t p, bool recycle);
  void IngestStagedChunk(size_t d, size_t p, const StagedChunk& chunk,
                         std::pmr::vector<int64_t>& kbuf,
                         std::pmr::vector<uint8_t>& vbuf,
                         std::pmr::vector<uint32_t>& hbuf);
  void EmitSummary(GroupDistinctSummary&& summary);

  std::pmr::memory_resource* table_resource_;
  std::shared_ptr<QueryBudget> budget_;
  const BoundPlan& plan_;
  size_t contexts_;
  size_t key_count_;
  std::vector<LaneKind> key_kinds_;
  size_t key_text_count_ = 0;
  size_t key_wide_count_ = 0;
  std::pmr::deque<Operand> operands_;
  std::pmr::deque<WorkerState> workers_;

  std::atomic<size_t> next_eof_worker_{0};
  std::atomic<size_t> eof_workers_flushed_{0};
  std::atomic<bool> final_tasks_prepared_{false};
  std::atomic<size_t> total_final_tasks_{0};
  std::pmr::vector<FinalTask> final_tasks_;
  std::atomic<size_t> next_final_task_{0};
  std::atomic<size_t> final_tasks_done_{0};

  std::mutex summaries_mu_;
  std::pmr::vector<std::optional<GroupDistinctSummary>> summaries_;
  std::atomic<size_t> next_summary_task_{0};
  std::atomic<size_t> summaries_done_{0};
};

}  // namespace quixote::detail
