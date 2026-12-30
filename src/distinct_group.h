// SPDX-License-Identifier: MIT
#pragma once
#include "grouping.h"
#include "host_defaults.h"
#include "swiss_table.h"
#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <span>
#include <utility>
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

  size_t size() const noexcept {
    if (pool_only_) return strings_.size();
    return width_ ? keys_.size() / width_ : 0;
  }
  bool empty() const noexcept { return size() == 0; }
  size_t width() const noexcept { return width_; }
  size_t group_key_count() const noexcept { return group_key_count_; }

  int64_t InternKey(std::string_view text) { return strings_.Intern(text); }
  int64_t InternKey(std::string_view text, size_t hash) { return strings_.Intern(text, hash); }
  std::string_view GetText(int64_t id) const noexcept { return strings_.Get(id); }
  const StringPool& strings() const noexcept { return strings_; }
  StringPool TakeStrings() { return std::move(strings_); }

  // Inserts a batch of tuples (width_ keys and width_ validity bytes per row;
  // for the distinct column at index group_key_count_, validity is always 1).
  void InsertBatch(std::span<const int64_t> keys,
                   std::span<const uint8_t> valid,
                   std::span<const uint32_t> hashes);

  void MergeFrom(const DistinctTable& other, size_t begin, size_t count);

  // Encodes deduplicated tuples [offset, ...) into a key-only binary spill frame
  // compatible with GroupState::PartitionPartials. Advances offset.
  Batch EncodeKeyFrame(const std::shared_ptr<QueryBudget>& budget,
                       const Schema& frame_schema,
                       size_t& offset,
                       size_t max_rows,
                       size_t max_bytes) const;

  // Decodes a key-only binary spill frame and inserts its tuples into this table.
  void MergeKeyFrame(const Batch& frame);

  // See SwissTable::share.
  void ShareMemory(uint64_t free_bytes, size_t tables) { if (swiss_) swiss_->share(free_bytes, tables); }
  // What it takes at most to add so many tuples of a fixed size. With `tight` the arrays grow as ReserveMore lets them, by an
  // eighth.
  uint64_t GrowthBytes(size_t rows, bool tight) const;
  // The same for a set that does not exist yet: arrays that end below twice of what they need, with the largest one before
  // beside them, and the lookup.
  static uint64_t BytesFor(size_t rows, size_t width) { return rows * (27 * width + 32); }
  void ReserveMore(size_t rows);
  size_t ReservedBytes() const { return keys_.capacity() * sizeof(int64_t) + valid_.capacity(); }

  // Drops SwissTable + TempVectorStack index memory while keeping keys_/valid_/strings_.
  void DropLookup();

  // Releases all storage.
  void Clear();

  // Without group keys the pool already enumerates every distinct non-null
  // string or wide decimal. Its IDs are the implicit rows [0, size()).
  int64_t KeyAt(size_t i) const noexcept { return pool_only_ ? static_cast<int64_t>(i) : keys_[i]; }
  bool ValidAt(size_t i) const noexcept { return valid_.empty() || valid_[i]; }
  std::span<const int64_t> keys() const noexcept { return keys_; }
  std::span<const Type> tuple_types() const noexcept { return tuple_types_; }
  uint64_t TupleHash64(size_t row) const noexcept;

 private:
  void EnsureLookup();

  std::pmr::memory_resource* resource_;
  std::pmr::vector<Type> tuple_types_;
  size_t group_key_count_ = 0;
  size_t width_ = 0;
  bool pool_only_ = false;
  std::pmr::vector<int64_t> keys_;
  std::pmr::vector<uint8_t> valid_;
  StringPool strings_;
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
  uint32_t null_id = UINT32_MAX;
  std::optional<SwissTable> lookup;

  GroupDistinctSummary(std::pmr::memory_resource* r, std::span<const DistinctReduction> reductions, size_t kcount)
      : key_count(kcount), reductions(reductions), keys(r), valid(r), counts(r), accumulators(r), decimals(r),
        strings(r, r) {}

  size_t size() const noexcept { return counts.size(); }
  bool empty() const noexcept { return counts.empty(); }
  // What a group takes at most while a summary grows, if its keys have a fixed size.
  static uint64_t BytesPerGroup(size_t key_count, std::span<const DistinctReduction> reductions);
};

// A single owner reduces one deduplicated set, in memory or on replay.
// Scalar reductions go straight to the owner's slots. With keys the summary
// stays private until the last tuple, so a spill can retry the whole set.
struct DistinctReducer {
  static constexpr size_t kStepRows = 8192;
  size_t next = 0;
  std::optional<GroupDistinctSummary> summary;

  bool Step(std::pmr::memory_resource* resource, DistinctTable& table,
            std::span<const DistinctReduction> reductions,
            std::span<Accumulator> accumulators, std::span<DecimalSum> decimals, size_t max_rows);
};

// Native parallel COUNT(DISTINCT) execution state inside a single GroupBy/Reduce
// Pipeline stage. Supports 1..D distinct operands alongside any regular aggregates
// for both global (K == 0) and grouped (K >= 1) plans, with adaptive per-operand
// transition from local SwissTable to hash-partitioned SwissTable, optional L1
// duplicate dropping, and single-run disk spill handoff.
class DistinctState {
 public:
  static constexpr size_t kPartitionThreshold = 8192;
  // A context adds the rows of a partition to its table once so many wait there. With more partitions than usual, that is
  // as many as the table has values, up to the most. The smaller the tables, the more often one is loaded again, and a
  // pass has to be worth that. But if a table stays small because values repeat, more waiting rows only fill the cache.
  static constexpr size_t kFewestPassRows = 4096, kMostPassRows = 16384;
  static constexpr size_t kSharedTaskRows = 8192;
  // How many partitions it takes until the table of each fits into the cache of a thread, if all these numbers are
  // different. It is about the nearest power of two. They are counted up to 128 MiB of tables: often there are fewer, and
  // partitions that are not needed cost time, on an Apple M2 much of it. For the same reason each one gets a fair number of
  // values, and more than 128 are worth it only for more numbers.
  static constexpr uint64_t kTableBytes = 24, kMostTableBytes = 128 << 20, kFewestValues = 20'000, kManyValues = 1 << 23;
  static size_t PartitionsThatFit(uint64_t values, size_t cache_bytes) {
    const uint64_t fit = std::min(values, kMostTableBytes / kTableBytes) * kTableBytes * 3 / 2 / cache_bytes;
    return std::bit_floor(static_cast<size_t>(std::min({fit, values / kFewestValues, uint64_t{values < kManyValues ? 128u : 256u}})));
  }
  static constexpr size_t kSeenFilterSlots = 2048;
  static constexpr size_t kChunkTextBytes = 64 << 10;
  static constexpr size_t kMaxRecycledChunks = 32;
  // Maximum total text bytes per distinct row in a staged chunk (StrRef uses uint32_t offsets).
  static constexpr uint32_t kMaxRowText = UINT32_MAX;

  enum class LaneKind : uint8_t { Fixed64, Text, WideDecimal128 };

  struct StagedChunk {
    std::pmr::vector<std::byte> rows;
    std::pmr::vector<char> text;
    uint32_t count = 0;
    size_t queued_bytes = 0;

    explicit StagedChunk(std::pmr::memory_resource* r) : rows(r), text(r) {}
  };

  // `operands` are the plan's, from DistinctOperands, and outlive this state. `input_rows` is an estimate of all rows
  // that CountInput gets.
  DistinctState(std::pmr::memory_resource* table_resource,
                std::shared_ptr<QueryBudget> budget,
                const BoundPlan& plan,
                std::span<const DistinctOperand> operands,
                size_t contexts, uint64_t input_rows = 0, size_t cache_bytes = ThreadCacheBytes(),
                uint32_t max_row_text = kMaxRowText, size_t partition_threshold = kPartitionThreshold);
  ~DistinctState() = default;

  DistinctState(const DistinctState&) = delete;
  DistinctState& operator=(const DistinctState&) = delete;

  static bool HasDistinct(const BoundPlan& plan);

  size_t num_operands() const noexcept { return operands_.size(); }
  std::span<const Type> tuple_types(size_t d) const noexcept { return operands_[d].layout.tuple_types; }
  size_t group_key_count() const noexcept { return key_count_; }

  // So many rows of the input are behind this context, before any filter and also if nothing of them is left. Comes before
  // the IngestBatch that gets the rest. A scan can hand that on without the rows between, so nobody else knows.
  void CountInput(size_t worker, uint64_t rows) {
    workers_[worker].rows_read += rows;
    workers_[worker].last_read = rows;
  }

  // Evaluates group keys (once per tile) and each distinct operand, ingesting
  // non-null rows into either the operand's local table or partitioned chunks.
  void IngestBatch(size_t worker, KernelScratch& scratch, std::span<const Column> input,
                   uint64_t begin, uint64_t count, Selection selection);

  // Parallel EOF finalization (work-stealing across all contexts).
  size_t ClaimEofWorker() {
    const size_t w = next_eof_worker_.fetch_add(1, std::memory_order_relaxed);
    return w < workers_.size() ? w : SIZE_MAX;
  }
  bool FinishWorkerFlush(size_t worker);
  bool MarkWorkerFlushedEof() {
    return eof_workers_flushed_.fetch_add(1, std::memory_order_acq_rel) + 1 == workers_.size();
  }
  bool AllEofWorkersFlushed() const {
    return eof_workers_flushed_.load(std::memory_order_acquire) == workers_.size();
  }

  // From now on the set of a partition grows only if so many bytes stay free, so that everything can still go to disk, as in
  // RadixGroupState. Only for tuples of a fixed size. Call it while no context runs.
  void KeepFree(uint64_t bytes) {
    batches_room_.reset();
    room_.emplace(bytes);
    batches_room_.emplace(*room_, 0);
    asks_ = true;
  }
  bool Asks() const { return asks_; }
  uint64_t KeptFree() const { return room_ ? room_->kept() : 0; }
  // Whether a set could not grow. From then on the rows wait in their queues, and all sets have to go to disk before more
  // input comes.
  bool Full() const { return asks_ && room_->Refused(); }
  // Only partitions can ask, because their rows can wait. What else grows are the groups beside the sets, the sets that a
  // context has for itself before there are partitions, and the chunks of rows on their way to these. This takes the room that
  // they can need with the next batches, and keeps it until the next call. If it does not fit, the sets are full. One context
  // at a time calls this.
  bool KeepRoomForNextBatches(uint64_t bytes) { return room_->Change(*budget_->state(), *batches_room_, bytes); }
  // What this context takes with so many more rows, beside what asks: for sets of its own, and for chunks. Only for tuples of
  // a fixed size, and only that context calls this.
  uint64_t OwnGrowthBytes(size_t worker, size_t rows) const;
  // What the rest of the work takes at most, if all rows that wait are different. First each context hands on the rows it has
  // for itself, in chunks. Then come the final tasks. Each lets a set grow, and lets go of it at its end.
  struct FinalWork {
    uint64_t chunk_bytes = 0;  // All together.
    size_t tasks = 0;
    uint64_t tuples = 0;  // In all tasks.
    uint64_t task_bytes = 0, task_tuples = 0;  // The most for one of them.
  };
  // Call both only while no context runs.
  FinalWork WorkToFinish() const;
  void StopAsking() { asks_ = false; }
  // How many contexts may take final tasks. Each of them can get most of the groups into its own table by that.
  void LetAddUp(size_t contexts) { most_adders_ = contexts; }
  // What a group takes at most in the summary of a partition. See GroupDistinctSummary::BytesPerGroup.
  uint64_t SummaryBytes() const {
    uint64_t most = 0;
    for (const auto& op : operands_) most = std::max(most, GroupDistinctSummary::BytesPerGroup(key_count_, op.layout.reductions));
    return most;
  }
  // Set under the lock of the pipeline by the first context at the end of the input.
  bool finalize_started = false;

  size_t NumPartitions(size_t d) const noexcept { return operands_[d].num_partitions; }
  // Total finalization tasks across all operands: 1 per local operand, and up to P per partitioned operand. Partitions
  // next to each other share one if they have no table yet and only a few rows. A table for each would take longer.
  size_t TotalFinalTasks() const noexcept { return total_final_tasks_.load(std::memory_order_acquire); }
  void PrepareFinalTasks();
  // A context can ask between the last worker's flush and PrepareFinalTasks.
  // That request must not take an index, or the task with it would never run. The first contexts that ask add up the sets,
  // and go on until no task is left.
  size_t ClaimFinalTask(size_t context) {
    if (!final_tasks_prepared_.load(std::memory_order_acquire)) return SIZE_MAX;
    auto& adds = workers_[context].adds;
    if (!adds && !(adds = adders_.fetch_add(1, std::memory_order_relaxed) < most_adders_)) return SIZE_MAX;
    const size_t t = next_final_task_.fetch_add(1, std::memory_order_relaxed);
    return t < TotalFinalTasks() ? t : SIZE_MAX;
  }
  // The execution context keeps its claim across scheduler turns. A task
  // finishes only after its last group has been added to that context.
  size_t& FinalClaim(size_t context) { return workers_[context].claim; }
  bool RunFinalStep(size_t context, GroupState* groups,
                    std::span<Accumulator> accumulators, std::span<DecimalSum> decimals,
                    size_t max_rows = DistinctReducer::kStepRows);
  bool MarkFinalTaskDone() {
    return final_tasks_done_.fetch_add(1, std::memory_order_acq_rel) + 1 == TotalFinalTasks();
  }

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
    std::atomic<size_t> pass_rows{kFewestPassRows};  // So many start the next pass.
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
    bool more_partitions = false;  // Than usual, for a table each that fits into a cache.
    size_t max_queued_bytes = 0;
    size_t most_pass_rows = 0;  // If all partitions wait for so many, the queues are full.
    size_t max_recycled_chunks = 0;
    std::atomic<size_t> queued_bytes{0};
    std::pmr::deque<Partition> partitions;
    // Spill flush cursor for this operand.
    size_t spill_worker = 0;
    size_t spill_part = 0;
    size_t spill_offset = 0;

    explicit Operand(std::pmr::memory_resource* r) : partitions(r) {}
  };

  struct WorkerOperandState {
    std::optional<DistinctTable> local;
    std::pmr::vector<StagedChunk> staging;
    std::pmr::vector<SeenSlot> seen_filter;
    uint64_t local_rows = 0;  // That went into `local`.
    size_t batches_seen = 0;
    size_t next_filter_probe = 0;
    size_t filter_probe_interval = 16;
    bool filter_enabled = false;
    bool local_flushed = false;

    explicit WorkerOperandState(std::pmr::memory_resource* r)
        : staging(r), seen_filter(r) {}
  };

  struct FinalCursor {
    enum class Phase { Merge, Reduce, Fold };
    Phase phase = Phase::Merge;
    size_t source = 0, offset = 0;
    DistinctReducer reducer;
  };

  struct alignas(64) WorkerState {
    std::pmr::deque<WorkerOperandState> ops;
    uint64_t rows_read = 0, last_read = 0;  // See CountInput.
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
    size_t eof_operand = 0, eof_row = 0;
    size_t claim = SIZE_MAX;
    bool adds = false;  // See ClaimFinalTask.
    FinalCursor cursor;

    explicit WorkerState(std::pmr::memory_resource* r)
        : ops(r), tile_keys(r), tile_key_valid(r), tile_key_hash(r), tile_wide_keys(r),
          tile_key_strs(r), tile_key_text_copy(r), tile_val64(r), tile_val128(r),
          tile_val_valid(r), tile_val_strs(r), tile_val_text_copy(r), tile_h64(r),
          tile_h32(r), local_kbuf(r), local_vbuf(r), local_hbuf(r), row_scratch(r) {}
  };

  struct FinalTask {
    size_t operand = 0;
    size_t partition = 0, partitions = 0;  // None if the operand is not partitioned.
  };

  DistinctTable* NextSpillTable(size_t d, size_t& drain_rows);
  void TryActivatePartitioned(size_t d, uint64_t expected_rows);
  template <bool Filter>
  bool StageFixed(size_t d, WorkerOperandState& wo, uint64_t hash, int64_t key, uint8_t valid, int64_t value);
  std::optional<size_t> StageIntegerRuns(WorkerOperandState& wo, std::span<const Column> input,
                                         uint64_t begin, size_t count);
  bool SameTextTuple(const WorkerState& w, LaneKind value_kind, size_t a, size_t b) const;
  bool FlushWorkerLocalToPartitions(size_t worker, size_t d, bool at_eof = false);
  void FlushChunkToPartition(size_t d, WorkerOperandState& wo, size_t p, bool allow_drain);
  // Lets the set of a partition grow for so many rows, or returns nothing if there is no room. Else the room is taken as long
  // as the caller keeps what it gets.
  std::optional<GrowthRoom::Taken> MakeRoom(size_t d, size_t p, size_t rows);
  bool GrowsTight(const Operand& op, const DistinctTable& table, uint64_t free) const {
    return table.ReservedBytes() * op.num_partitions * operands_.size() > free;
  }
  uint64_t FreeBytes() const;
  void DrainPartitionTry(size_t d, size_t p);
  void DrainPartitionLoop(size_t d, size_t p);
  bool MergeFinalStep(const FinalTask& task, FinalCursor& cursor, size_t max_rows);
  void IngestStagedChunk(size_t d, size_t p, const StagedChunk& chunk,
                         std::pmr::vector<int64_t>& kbuf,
                         std::pmr::vector<uint8_t>& vbuf,
                         std::pmr::vector<uint32_t>& hbuf);

  std::optional<GrowthRoom> room_;
  std::optional<GrowthRoom::Taken> batches_room_;
  bool asks_ = false;  // Changes only while no context runs.
  std::pmr::memory_resource* table_resource_;
  std::shared_ptr<QueryBudget> budget_;
  const BoundPlan& plan_;
  size_t contexts_;
  uint64_t input_rows_;
  size_t cache_bytes_;
  uint32_t max_row_text_;
  size_t partition_threshold_;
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
  size_t most_adders_ = SIZE_MAX;
  std::atomic<size_t> adders_{0};
  std::pmr::vector<FinalTask> final_tasks_;
  std::atomic<size_t> next_final_task_{0};
  std::atomic<size_t> final_tasks_done_{0};
};

}  // namespace quixote::detail
