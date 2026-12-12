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

struct RadixGroupLayout {
  enum class KeyKind : uint8_t { Fixed64, Text, WideDecimal128 };
  enum class AggKind : uint8_t {
    CountRows,
    Count,
    SumInt,
    SumDecimal64,
    SumDecimal128,
    AvgDecimal64,
    AvgDecimal128,
    ExtendedScalar64,
    ExtendedDecimal128,
    ExtendedText,
  };
  struct KeySlot {
    KeyKind kind;
    size_t offset;
  };
  struct AggSlot {
    AggKind kind;
    size_t offset;
    bool input_wide128 = false;
  };
  struct StrRef {
    uint32_t offset;
    uint32_t length;
  };

  std::vector<KeySlot> keys;
  std::vector<AggSlot> aggs;
  size_t valid_bytes = 0;
  size_t row_stride = 0;
  size_t text_slot_count = 0;
  bool has_text = false;
  bool hot_cache_eligible = false;

  static bool Supports(const BoundPlan& plan);
  static RadixGroupLayout Build(const BoundPlan& plan);
};

// Whether a grouping may become partitioned. Off in an ordinary build: the
// partitions look groups up with the Acero SwissTable, which replaces the
// original lookup only after whole-query measurements on Linux and on Apple
// Silicon (docs/design/group-index.md). A build with
// QUIXOTE_EXPERIMENTAL_PARTITIONED_GROUPING starts with it on. Tests turn it
// on for the queries that exercise the path, so that it is tested in every
// build. Set it only while no query runs.
std::atomic<bool>& PartitionedGroupingEnabled();

// The number of groups in a context at which a grouping becomes partitioned,
// in place of kActivateGroups and kTightActivateGroups. Zero, the default,
// keeps those. Tests set a small count, so that an input of a few thousand
// rows goes through the handover and the partitions. Set it only while no
// query runs.
std::atomic<size_t>& PartitionedGroupingActivationGroups();

// High-cardinality hash-partitioned grouping state.
//
// Contexts start in ordinary local GroupStates; once any context exceeds
// kActivateGroups (131,072, or kTightActivateGroups = 16,384 under tight
// budgets) without hitting a dense/ordered fast path, Pipeline activates
// RadixGroupState. Each context flushes its initial local groups once,
// then scatters incoming rows into P hash-disjoint partitions using compact
// fixed-stride staged chunks (and an adaptive 2,048-slot direct-mapped hot-key
// cache). Partitions drain incrementally via non-blocking try_claim into
// per-partition GroupStates indexed by Acero's batched SwissTable, keeping
// live memory O(distinct groups) with zero merge phase.
//
// One context at a time drains a partition, in one pass over what is queued.
// A context that finds a partition's queue past its limit and cannot drain it
// stops queueing to it: from then on it groups that partition's rows in its
// own GroupState, which joins the partition at end of input. So a key that
// most rows share is grouped by every context, the queues stay bounded, and
// no context waits. The cost is one copy of that partition's groups in each
// such context.
class RadixGroupState {
 public:
  static constexpr size_t kActivateGroups = 131072;
  static constexpr size_t kTightActivateGroups = 16384;
  static constexpr size_t kHotCacheSlots = 2048;
  static constexpr size_t kDrainThresholdRows = 4096;
  static constexpr size_t kMaxQueuedRows = 65536;
  static constexpr size_t kFirstHandoverRows = 64;
  static constexpr size_t kChunkTextBytes = 64 << 10;
  static constexpr size_t kMaxRecycledChunks = 32;
  static constexpr size_t kMaxRecycledHotChunks = 8;

  struct StagedChunk {
    std::pmr::vector<std::byte> rows;
    std::pmr::vector<char> text;
    uint32_t count = 0;
    size_t queued_bytes = 0;

    explicit StagedChunk(std::pmr::memory_resource* r) : rows(r), text(r) {}
  };

  struct HotEvictedRow {
    uint32_t h32 = 0;
    uint8_t key_valid = 0;
    int64_t keys[2]{};
    uint64_t counts[4]{};
    Int128 sums[4]{};
  };

  // `targets_resource` allocates the vector that targets() returns, and only
  // that: the pipeline swaps it with its own vector of groups, which standard
  // containers allow only between equal resources. The tables in it, and all
  // else, use `table_resource`.
  RadixGroupState(std::pmr::memory_resource* table_resource,
                  std::pmr::memory_resource* targets_resource,
                  std::shared_ptr<QueryBudget> budget,
                  const BoundPlan& plan,
                  size_t contexts,
                  size_t partitions,
                  size_t chunk_rows,
                  size_t max_queued_bytes);
  ~RadixGroupState() = default;

  RadixGroupState(const RadixGroupState&) = delete;
  RadixGroupState& operator=(const RadixGroupState&) = delete;

  static bool Eligible(const BoundPlan& plan, size_t contexts, bool has_prefix, bool has_sum_filter);
  static std::optional<std::pair<size_t, size_t>> ChooseConfig(
      const BoundPlan& plan, size_t contexts, uint64_t headroom_bytes);

  // Whether the worker has handed over all the groups it held when the
  // partitions were made, and how many groups of its current state it has
  // handed over so far.
  bool WorkerLocalFlushed(size_t worker) const { return workers_[worker].local_flushed; }
  size_t LocalFlushPosition(size_t worker) const { return workers_[worker].flush_pos; }

  // Encodes a context's own GroupState into partition partial batches and
  // resets it: the groups it held when the partitions were made, and at end
  // of input the groups of the partitions it took back. A call encodes at most
  // `max_rows` groups and returns false while groups remain; the next call
  // for the worker goes on from there, and the state must not change between.
  //
  // With `max_bytes` a call also aims to encode no more than that many bytes.
  // A partial repeats every string of its group, also one that many groups
  // share and the table stores once, so the groups of a call can take far
  // more memory encoded than in the table. The first call encodes a few
  // groups; each later call takes as many as fit by the size of the last.
  bool FlushLocalGroupState(size_t worker, GroupContext& local_ctx, size_t max_rows = SIZE_MAX,
                            size_t max_bytes = SIZE_MAX);

  // Evaluates keys and aggregate inputs in L1-friendly 1,024-row tiles,
  // scatters rows into per-partition staged chunks, and triggers non-blocking
  // incremental partition drains when queued rows or bytes cross thresholds.
  // The call drains about `drain_rows` rows at most: it starts no pass once
  // it has drained that many, and a pass takes whole chunks up to what is
  // left. So one invocation stays near the size of its batch whatever the
  // other contexts queue.
  //
  // Returns the rows the caller must add to the context's own GroupState, as
  // a selection of the batch. They belong to partitions that receive rows
  // faster than they drain; see FlushChunkToPartition. The span is valid until
  // this worker's next call.
  [[nodiscard]] std::span<const uint32_t> ScatterBatch(
      size_t worker, KernelScratch& scratch, std::span<const Column> input,
      uint64_t begin, uint64_t count, Selection selection, size_t drain_rows);

  // Flushes a worker's hot cache and remaining <chunk_rows staging buffers at
  // EOF or before a spill flush. Safe to call once per worker.
  void FinishWorkerFlush(size_t worker);

  // Claims the next worker index [0, contexts) for EOF flush, or SIZE_MAX if none.
  size_t ClaimEofWorker() {
    const size_t w = next_eof_worker_.fetch_add(1, std::memory_order_relaxed);
    return w < workers_.size() ? w : SIZE_MAX;
  }

  // Claims the next partition index [0, P) for final drain, or SIZE_MAX if none.
  size_t ClaimFinalPartition() {
    const size_t p = next_final_part_.fetch_add(1, std::memory_order_relaxed);
    return p < num_partitions_ ? p : SIZE_MAX;
  }

  // Groups what is queued for partition p once no context queues more: about
  // `max_rows` rows a call. Returns false while rows remain. The call that
  // finds none releases the partition's SwissTable lookup storage.
  bool DrainPartitionFinal(size_t p, size_t max_rows = SIZE_MAX);

  // The worker or partition a context took at end of input, or to write to
  // disk, and has not finished; or SIZE_MAX. Only that context reads or
  // writes its value.
  size_t& FinalClaim(size_t context) { return workers_[context].final_claim; }

  // Spill-flush helpers (called with no active workers, monotonically freeing memory).
  std::optional<Batch> PopSpillPartialBatch(size_t p);
  void DropPartitionLookup(size_t p);
  bool DrainSpillSlice(size_t p, size_t max_rows);

  size_t num_partitions() const { return num_partitions_; }
  std::pmr::vector<GroupContext>& targets() { return targets_; }
  const RadixGroupLayout& layout() const { return layout_; }
  size_t queued_bytes() const { return queued_bytes_.load(std::memory_order_relaxed); }

  bool MarkWorkerFlushedEof() {
    return eof_workers_flushed_.fetch_add(1, std::memory_order_acq_rel) + 1 == workers_.size();
  }
  bool MarkFinalPartitionDone() {
    return final_parts_done_.fetch_add(1, std::memory_order_acq_rel) + 1 == num_partitions_;
  }
  bool AllEofWorkersFlushed() const {
    return eof_workers_flushed_.load(std::memory_order_acquire) == workers_.size();
  }

  // Where a context is in the worker or partition it writes to disk, while
  // the pipeline spills this grouping. Only that context reads or writes it.
  struct SpillPosition {
    size_t stage = 0;
    size_t offset = 0;
  };
  SpillPosition& SpillCursor(size_t context) { return workers_[context].spill_cursor; }
  // Set under the pipeline's lock by the first context that starts to spill.
  bool spill_started = false;

  // The rows that no partition has grouped yet, and their bytes: the queued
  // chunks and what the workers hold for the partitions. Each of these rows
  // can become a group at end of input. Call only while no context runs a batch.
  size_t PendingRows() const;
  size_t PendingBytes() const;
  // Set under the pipeline's lock by the first context at end of input.
  bool finalize_started = false;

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

  struct HotChunk {
    std::pmr::vector<HotEvictedRow> rows;
    size_t queued_bytes = 0;

    explicit HotChunk(std::pmr::memory_resource* r) : rows(r) {}
  };

  struct HotSlot {
    int64_t keys[2]{};
    uint64_t counts[4]{};
    Int128 sums[4]{};
    uint32_t h32 = 0;
    uint8_t key_valid = 0;
    uint8_t part = 0;
    uint8_t occupied = 0;
  };

  struct alignas(64) WorkerState {
    std::pmr::vector<StagedChunk> staging;
    std::pmr::vector<std::pmr::vector<HotEvictedRow>> hot_staging;
    std::pmr::vector<HotSlot> hot;
    std::pmr::vector<std::byte> tile_rows;
    std::pmr::vector<uint64_t> tile_h64;
    std::pmr::vector<uint8_t> tile_part;
    std::pmr::vector<TileStr> tile_strs;
    std::pmr::vector<char> tile_text_copy;
    // Partitions whose rows this context groups itself, and those rows of the
    // current batch.
    std::pmr::vector<uint8_t> own_part;
    std::pmr::vector<uint32_t> own_rows;
    size_t drain_rows = 0;
    bool owns_parts = false;
    // Where FlushLocalGroupState goes on, and the groups of its current
    // range for each partition.
    GroupState::Buckets flush_buckets;
    size_t flush_pos = 0;
    // The encoded bytes of a group in the last range, or 0 before the first.
    size_t flush_group_bytes = 0;
    size_t final_claim = SIZE_MAX;
    SpillPosition spill_cursor;
    size_t batches_seen = 0;
    size_t next_hot_probe = 0;
    size_t hot_probe_interval = 16;
    bool hot_enabled = false;
    bool local_flushed = false;
    bool eof_flushed = false;

    explicit WorkerState(std::pmr::memory_resource* r)
        : staging(r), hot_staging(r), hot(r), tile_rows(r), tile_h64(r),
          tile_part(r), tile_strs(r), tile_text_copy(r), own_part(r), own_rows(r),
          flush_buckets(r) {}
  };

  struct alignas(64) Partition {
    std::mutex mu;
    std::pmr::vector<StagedChunk> queue;
    std::pmr::vector<Batch> partial_batches;
    std::pmr::vector<HotChunk> hot_queue;
    std::pmr::vector<StagedChunk> free_chunks;
    std::pmr::vector<HotChunk> free_hot_chunks;
    std::atomic<size_t> queued_rows{0};
    std::atomic<bool> draining{false};
    std::optional<SwissTable> swiss;
    std::optional<swiss_util::TempVectorStack> temp;
    // Reusable drain scratch (owned exclusively while draining == true or at EOF/spill).
    std::pmr::vector<int64_t> drain_kbuf;
    std::pmr::vector<uint8_t> drain_vbuf;
    std::pmr::vector<uint32_t> drain_hbuf;
    std::pmr::vector<uint32_t> drain_gids;
    std::pmr::vector<Batch> drain_partials;
    std::pmr::vector<HotChunk> drain_hot;
    std::pmr::vector<StagedChunk> drain_chunks;

    explicit Partition(std::pmr::memory_resource* r)
        : queue(r), partial_batches(r), hot_queue(r), free_chunks(r), free_hot_chunks(r),
          drain_kbuf(r), drain_vbuf(r), drain_hbuf(r), drain_gids(r),
          drain_partials(r), drain_hot(r), drain_chunks(r) {}
  };

  void FlushChunkToPartition(WorkerState& w, size_t p);
  void FlushHotToPartition(WorkerState& w, size_t p, bool allow_drain = true);
  void FlushAllHotCache(WorkerState& w, bool allow_drain = true);
  bool DrainPartitionTry(WorkerState& w, size_t p);
  size_t DrainPartitionPass(size_t p, size_t max_rows);
  void DrainOrTakeBack(WorkerState& w, size_t p, size_t p_rows, size_t total_q);
  void EnsurePartitionInitialized(size_t p);
  void IngestStagedChunk(size_t p, const StagedChunk& chunk,
                         std::pmr::vector<int64_t>& kbuf,
                         std::pmr::vector<uint8_t>& vbuf,
                         std::pmr::vector<uint32_t>& hbuf,
                         std::pmr::vector<uint32_t>& gids);
  void IngestHotRows(size_t p, std::span<const HotEvictedRow> rows,
                     std::pmr::vector<int64_t>& kbuf,
                     std::pmr::vector<uint8_t>& vbuf,
                     std::pmr::vector<uint32_t>& hbuf,
                     std::pmr::vector<uint32_t>& gids);

  std::pmr::memory_resource* table_resource_;
  std::shared_ptr<QueryBudget> budget_;
  const BoundPlan& plan_;
  RadixGroupLayout layout_;
  size_t num_partitions_;
  unsigned part_shift_;
  size_t chunk_rows_;
  size_t max_queued_bytes_;
  size_t max_queued_rows_;
  size_t max_recycled_chunks_;
  std::atomic<size_t> queued_bytes_{0};
  std::pmr::vector<GroupContext> targets_;
  std::pmr::deque<Partition> partitions_;
  std::pmr::deque<WorkerState> workers_;
  std::atomic<size_t> next_eof_worker_{0};
  std::atomic<size_t> eof_workers_flushed_{0};
  std::atomic<size_t> next_final_part_{0};
  std::atomic<size_t> final_parts_done_{0};
};

}  // namespace quixote::detail
