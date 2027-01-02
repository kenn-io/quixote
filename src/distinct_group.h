// SPDX-License-Identifier: MIT
#pragma once
#include "distinct_parts.h"
#include "grouping.h"
#include "host_defaults.h"
#include "short_texts.h"
#include "swiss_table.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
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

// Some of the different tuples of a set, wherever it keeps them: the lanes of the keys, and then the one of the value. A text or a
// wide decimal has its number in a pool.
struct DistinctTuples {
  std::span<const Type> types;
  const int64_t* lanes = nullptr;  // Null if a tuple is only the entry of the pool with its number, from `first` on.
  const uint8_t* valid = nullptr;  // Null if no key is NULL,
  size_t first = 0;
  bool without_key = false;  // or the only one always is.
  const StringPool* strings = nullptr;

  size_t width() const noexcept { return types.size(); }
  int64_t LaneAt(size_t row, size_t lane) const noexcept { return lanes ? lanes[row * width() + lane] : static_cast<int64_t>(first + row); }
  bool ValidAt(size_t row, size_t lane) const noexcept {
    return lane + 1 == width() || (!without_key && (!valid || valid[row * width() + lane]));
  }
};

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
  void InternKeys(std::span<const std::string_view> texts, std::span<const uint64_t> hashes) { strings_.InternAll(texts, hashes); }
  std::string_view GetText(int64_t id) const noexcept { return strings_.Get(id); }
  const StringPool& strings() const noexcept { return strings_; }
  StringPool TakeStrings() { return std::move(strings_); }

  // Inserts a batch of tuples (width_ keys and width_ validity bytes per row;
  // for the distinct column at index group_key_count_, validity is always 1).
  void InsertBatch(std::span<const int64_t> keys,
                   std::span<const uint8_t> valid,
                   std::span<const uint32_t> hashes);

  // Only for tuples of one number with up to 64 bits.
  void AddNumbers(std::span<const int64_t> numbers);
  // The lookup grows to room for so many of them, if it needs room for `need`. A large one grows in smaller steps. What comes back
  // from disk is such a set, and if it just does not fit, it has to be divided and written once more.
  size_t NextRoom(size_t need) const {
    constexpr size_t large = 1 << 17;
    const size_t room = numbers_ ? numbers_->room() : 0;
    return std::max(need, room < large ? 2 * room : room + room / 2);
  }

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
  DistinctTuples From(size_t row) const noexcept {
    return {tuple_types_, pool_only_ ? nullptr : keys_.data() + row * width_, valid_.empty() ? nullptr : valid_.data() + row * width_, row, false, &strings_};
  }
  uint64_t TupleHash64(size_t row) const noexcept;

 private:
  void EnsureLookup();

  std::pmr::memory_resource* resource_;
  std::pmr::vector<Type> tuple_types_;
  size_t group_key_count_ = 0;
  size_t width_ = 0;
  bool pool_only_ = false, numbers_only_ = false;
  std::pmr::vector<int64_t> keys_;
  std::pmr::vector<uint8_t> valid_;
  StringPool strings_;
  std::optional<SwissTable> swiss_;
  std::optional<swiss_util::TempVectorStack> temp_;
  std::optional<NumberLookup> numbers_;  // Instead of these two.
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
  // What it takes to add tuples. Most come in small blocks, so this stays from one to the next.
  struct Lookup {
    SwissTable groups;
    swiss_util::TempVectorStack temp;
    std::pmr::vector<int64_t> keys;
    std::pmr::vector<uint8_t> valid;
    std::pmr::vector<uint32_t> hashes;
    explicit Lookup(std::pmr::memory_resource* r) : groups(r), temp(r, 8 * SwissTable::kMiniBatchLength), keys(r), valid(r), hashes(r) {}
  };
  std::optional<Lookup> lookup;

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
// The values of some rows as 64-bit lanes, equal ones with the same bits. Under a NULL there can be anything.
void ReadLanes(const Type& type, const Vector& values, size_t count, Selection selection, int64_t* out);

// How many different values `all` rows have, if `read` of them had so many `different` ones, and each row takes one of the values at random. The
// repeats so far tell how many values there are. Without any, each row has one of its own. It can be too few: if most rows have one of a few
// values and the others one of their own, or if the input is in order.
double ExpectedDifferent(double different, double read, double all);

class DistinctState {
 public:
  // A context keeps so many different rows in a table of its own, before there are partitions. In DistinctParts, half as many that
  // wait are worth a pass. A test can set it, so that a few rows do the same as many.
  static std::atomic<size_t>& SmallSetRows();
  // A context keeps more texts than that as long as most come again, and all that it expects take at most so many bytes. To find a text in a
  // table costs less than to send a copy of it to a partition, also if the table no longer fits into the cache. A test can set it.
  static std::atomic<uint64_t>& OwnTextBytes();
  // How many rows needed no hash, because their short text had come before: of all counts that have ended. For tests.
  static std::atomic<uint64_t>& RowsLeftOut();
  // A context adds the rows of a partition to its table once so many wait there.
  static constexpr size_t kPassRows = 4096;
  static constexpr size_t kSharedTaskRows = 8192;
  // How many partitions of DistinctParts it takes until the rows of each fit into the cache of a thread with their lookup, if all
  // are different. It is about the nearest power of two. Often there are fewer different ones, and partitions that are not
  // needed cost time, on an Apple M2 much of it. So rows count only up to so many bytes, each partition gets a fair number of
  // them, and more than 128 are worth it only for many. Every context also has a block for each of them.
  static constexpr uint64_t kMostBytes = 192 << 20, kFewestValues = 20'000, kManyValues = 1 << 23;
  static size_t PartitionsThatFit(uint64_t values, DistinctParts::Kind kind, size_t cache_bytes) {
    const uint64_t row_bytes = DistinctParts::BytesPerRow(kind);
    const uint64_t fit = std::min(values, kMostBytes / row_bytes) * row_bytes * 3 / 2 / cache_bytes;
    const uint64_t most = values < kManyValues ? 128 : values < 4 * kManyValues || kind != DistinctParts::Kind::Number ? 256 : 512;
    return std::bit_floor(static_cast<size_t>(std::min({fit, values / kFewestValues, most})));
  }
  // How many partitions to make and how many rows a block for each of them has, with so much free memory. Zero if that is too little.
  // Each operand makes its own, often at the same time, so it gets its share of it.
  static std::pair<size_t, size_t> ChooseParts(size_t contexts, std::optional<DistinctParts::Kind> kind, size_t row_bytes, uint64_t expected_rows,
                                               size_t cache_bytes, uint64_t headroom);
  static constexpr size_t kChunkTextBytes = 64 << 10;
  static constexpr size_t kMaxRecycledChunks = 32;
  // Maximum total text bytes per distinct row in a staged chunk (StrRef uses uint32_t offsets).
  static constexpr uint32_t kMaxRowText = UINT32_MAX;

  enum class LaneKind : uint8_t { Fixed64, Text, WideDecimal128 };

  // Some tuples on their way to disk. Of texts without keys these are `texts`.
  struct SpillSource {
    DistinctTuples tuples;
    const DistinctParts::Text* texts = nullptr;
    size_t rows = 0;
  };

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
                uint32_t max_row_text = kMaxRowText, size_t partition_threshold = SmallSetRows().load(std::memory_order_relaxed));
  ~DistinctState();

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

  // Those of the rows where the only operand, a column, is NULL.
  std::span<const uint32_t> RowsWithoutValue(size_t worker, std::span<const Column> input, uint64_t begin, uint64_t count,
                                             Selection selection);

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
  // After the input, while no context runs: many texts that several contexts have for themselves go to partitions, so that not one
  // context alone has to put them together.
  void DivideTexts();
  bool AllEofWorkersFlushed() const {
    return eof_workers_flushed_.load(std::memory_order_acquire) == workers_.size();
  }

  // From now on the set of a partition grows only if so many bytes stay free, so that everything can still go to disk, as in
  // RadixGroupState. Only for tuples of a fixed size, and for texts if SaysTextGrowth(). Call it while no context runs.
  void KeepFree(uint64_t bytes) {
    batches_room_.reset();
    room_.emplace(bytes);
    batches_room_.emplace(*room_, 0);
    asks_ = true;
    for (auto& op : operands_) if (op.parts) op.parts->AskForRoom(&*room_);
  }
  bool Asks() const { return asks_; }
  // Whether rows have gone into the sets since the last write to disk. If not, another one gives nothing back. Only for what DistinctParts can take.
  bool HasRows() const { return has_rows_.load(std::memory_order_relaxed); }
  // Whether the bytes of the columns tell how much the sets can take. Not if a text is computed, or has a key beside it.
  bool SaysTextGrowth() const {
    return std::ranges::all_of(operands_, [](const auto& op) { return op.layout.kind && (*op.layout.kind != DistinctParts::Kind::Text || op.layout.expr->op == Op::Column); });
  }
  uint64_t KeptFree() const { return room_ ? room_->kept() : 0; }
  // Whether a set could not grow. From then on the rows wait in their queues, and all sets have to go to disk before more
  // input comes.
  bool Full() const { return asks_ && room_->Refused(); }
  // Only partitions can ask, because their rows can wait. What else grows are the groups beside the sets, the sets that a
  // context has for itself before there are partitions, and the chunks of rows on their way to these. This takes the room that
  // they can need with the next batches, and keeps it until the next call. If it does not fit, the sets are full. One context
  // at a time calls this.
  bool KeepRoomForNextBatches(uint64_t bytes) { return room_->Change(*budget_->state(), *batches_room_, bytes); }
  // What this context takes with so many more rows, beside what asks: for sets of its own, and for chunks. The texts of these rows
  // have at most so many bytes. Only that context calls this.
  uint64_t OwnGrowthBytes(size_t worker, size_t rows, uint64_t text_bytes = 0) const;
  // What the rest of the work takes at most, if all rows that wait are different. First each context hands on the rows it has
  // for itself, in chunks. Then come the final tasks. Each lets a set grow, and lets go of it at its end.
  struct FinalWork {
    struct Task { uint64_t bytes, tuples; };
    uint64_t chunk_bytes = 0, tuples = 0;  // All together.
    std::vector<Task> tasks;
  };
  // Only while no context runs, as GroupCount.
  FinalWork WorkToFinish() const;
  // Whether the sets can tell all groups with a value. Then nobody else needs to look them up.
  bool KnowsGroups() const { return operands_.size() == 1 && operands_[0].layout.kind == DistinctParts::Kind::Pair; }
  // About how many these are, within a few percent. That looks at all rows, unless `stop()`. With `rough` it looks at one block of 16
  // and says how many there can be: the other blocks have as many at most, one like the other. Another call repeats the answer.
  uint64_t GroupCount(bool rough, const std::function<bool()>& stop);
  // What the set of an operand tells about the rows to come.
  struct Seen {
    double different = 0;   // tuples. The contexts do not know of each other's, so the same can be there once for each, and counts once here.
    double with_value = 1;  // The part of the rows that had a value. The others are in no set.
    double tuples = 0;      // All of them.
    std::optional<double> text_bytes;  // Of one text, if these are texts.
  };
  // It counts some thousand of the tuples. Nothing if nobody can tell, as with several keys, or if `stop()`.
  std::optional<Seen> SeenBy(size_t d, const std::function<bool()>& stop) const;
  void StopAsking() {
    asks_ = false;
    for (auto& op : operands_) if (op.parts) op.parts->AskForRoom(nullptr);
  }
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

  size_t NumPartitions(size_t d) const noexcept {
    return operands_[d].parts ? operands_[d].parts->partitions_with_key() : operands_[d].num_partitions;
  }
  // Total finalization tasks across all operands: 1 per local operand, and up to P per partitioned operand. Partitions
  // next to each other share one if they have no table yet and only a few rows. A table for each would take longer.
  size_t TotalFinalTasks() const noexcept { return total_final_tasks_.load(std::memory_order_acquire); }
  void PrepareFinalTasks();
  // A context can ask between the last worker's flush and PrepareFinalTasks.
  // That request must not take an index, or the task with it would never run. The first contexts that ask add up the sets,
  // and go on until no task is left. Each then has a last one: to add its summary of several partitions to the groups.
  size_t ClaimFinalTask(size_t context) {
    if (!final_tasks_prepared_.load(std::memory_order_acquire)) return SIZE_MAX;
    auto& adds = workers_[context].adds;
    if (!adds && !(adds = adders_.fetch_add(1, std::memory_order_relaxed) < most_adders_)) return SIZE_MAX;
    const size_t t = next_final_task_.fetch_add(1, std::memory_order_relaxed);
    return t < final_tasks_.size() ? t : workers_[context].cursor.reducer.summary ? kFoldTask : SIZE_MAX;
  }
  // The execution context keeps its claim across scheduler turns. A task
  // finishes only after its last group has been added to that context.
  static constexpr size_t kFoldTask = SIZE_MAX - 1;
  size_t& FinalClaim(size_t context) { return workers_[context].claim; }
  bool RunFinalStep(size_t context, GroupState* groups,
                    std::span<Accumulator> accumulators, std::span<DecimalSum> decimals,
                    size_t max_rows = DistinctReducer::kStepRows);
  // True for the last one, which has also let go of the sets then. The next step can begin at once, and looks at the free memory.
  bool MarkFinalTaskDone() {
    if (final_tasks_done_.fetch_add(1, std::memory_order_acq_rel) + 1 != TotalFinalTasks()) return false;
    for (auto& op : operands_) op.parts.reset();
    return true;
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
    std::optional<DistinctParts::Kind> kind;  // If the set can be in DistinctParts: a value, or one key and a value of up to 64 bits.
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
    std::optional<DistinctParts> parts;  // Instead of these.
    // Spill flush cursor for this operand.
    size_t spill_worker = 0;
    size_t spill_part = 0;
    size_t spill_offset = 0;
    std::optional<SpillSource> spill_source;

    explicit Operand(std::pmr::memory_resource* r) : partitions(r) {}
  };

  struct WorkerOperandState {
    std::optional<DistinctTable> local;
    std::pmr::vector<StagedChunk> staging;
    uint64_t local_rows = 0;  // That went into `local`.
    size_t next_look = 0;     // See NextLook.
    ShortTexts short_texts;   // Some that this context has passed on already, to its own set or to a partition.
    uint32_t looks = 0;       // So many tiles were looked up in the small table.
    uint64_t left_out = 0;    // So many rows were found in it or in the large one.
    uint64_t tiles = 0, counted_rows = 0, counted_values = 0;  // Of some tiles: how many of the rows had a value. See SeenBy.
    bool local_flushed = false;
    // Of texts without keys: which entries of the last dictionary went into the set already.
    uint64_t dictionary = 0;  // Its number, see DictionaryIdentity.
    std::pmr::vector<uint8_t> seen_entries;

    explicit WorkerOperandState(std::pmr::memory_resource* r)
        : staging(r), short_texts(r), seen_entries(r) {}
  };

  struct FinalCursor {
    enum class Phase { Merge, Reduce, Fold };
    Phase phase = Phase::Merge;
    size_t source = 0, offset = 0;
    DistinctReducer reducer;
    DistinctParts::Progress parts;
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
    // For IngestPlain: the numbers of the keys and values of a tile, those without a key, and texts.
    std::pmr::vector<int64_t> keys, values, without_key;
    std::pmr::vector<std::string_view> texts;
    std::pmr::vector<uint32_t> unknown;  // See WithoutKnownTexts.
    std::pmr::vector<uint32_t> without_value;  // See RowsWithoutValue.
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
          tile_h32(r), keys(r), values(r), without_key(r), texts(r), unknown(r), without_value(r), local_kbuf(r), local_vbuf(r), local_hbuf(r), row_scratch(r) {}
  };

  struct FinalTask {
    size_t operand = 0;
    size_t partition = 0, partitions = 0;  // None if the operand is not partitioned.
  };

  DistinctTable* NextSpillTable(size_t d, size_t& drain_rows);
  void TryActivatePartitioned(size_t d, uint64_t expected_rows);
  // The way of an operand that can be in DistinctParts.
  void IngestPlain(size_t worker, size_t d, KernelScratch& scratch, std::span<const Column> input, uint64_t begin, uint64_t count,
                   Selection selection);
  static size_t TakeEntries(WorkerState& w, WorkerOperandState& wo, const Column& column, const Column& texts, uint64_t begin,
                            size_t count, Selection selection);
  // The rows of a tile with a text that the context has not passed on yet, as far as it knows. In `present` are how many have a text. Nothing if
  // it is not worth a look: see ShortTexts.
  Selection WithoutKnownTexts(WorkerState& w, WorkerOperandState& own, const Column& column, uint64_t from, size_t rows, Selection selection, size_t& present) const;
  template <class Get>
  static size_t TakeTexts(WorkerState& w, size_t count, Selection selection, Get get);
  void AddPlain(size_t worker, size_t d, bool parts, size_t taken, double seen);
  // Makes partitions if the table of the context has become too large. `seen` is the part of its last rows that are in there.
  void TryActivate(size_t worker, size_t d, double seen);
  // For a set of texts that `rows` have gone into, if the contexts expect so many rows together: at how many texts to decide again. Zero if
  // the texts go to partitions now.
  size_t NextLook(const DistinctTable& set, double rows, double expected_rows) const;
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
  bool FinishParts(size_t context, const FinalTask& task, std::span<Accumulator> accumulators, std::span<DecimalSum> decimals, size_t max_rows);
  bool FoldStep(size_t context, GroupState& groups, size_t max_rows);
  void IngestStagedChunk(size_t d, size_t p, const StagedChunk& chunk,
                         std::pmr::vector<int64_t>& kbuf,
                         std::pmr::vector<uint8_t>& vbuf,
                         std::pmr::vector<uint32_t>& hbuf);

  std::optional<GrowthRoom> room_;
  std::optional<GrowthRoom::Taken> batches_room_;
  bool asks_ = false;  // Changes only while no context runs.
  std::atomic<bool> has_rows_{false};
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
  std::array<std::optional<uint64_t>, 2> group_counts_;  // The exact one, and the rough one.
  std::atomic<size_t> next_final_task_{0};
  std::atomic<size_t> final_tasks_done_{0};
};

}  // namespace quixote::detail
