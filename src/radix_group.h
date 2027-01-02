// SPDX-License-Identifier: MIT
#pragma once
#include "grouping.h"
#include "raw_array.h"
#include "growth_room.h"
#include "number_counts.h"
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
#include <string>
#include <vector>

namespace quixote::detail {

struct RadixGroupLayout {
  enum class KeyKind : uint8_t { Fixed64, Text, WideDecimal128, DictCode };
  enum class AggKind : uint8_t {
    CountRows,
    Count,
    SumInt,
    AvgInt,
    SumDecimal64,
    SumDecimal128,
    AvgDecimal64,
    AvgDecimal128,
    ExtendedScalar64,
    ExtendedDecimal128,
    ExtendedText,
    // The bytes that a StoresBytes aggregate of a struct holds after this row alone.
    RowState,
    // What Op::KeepNumber keeps after this row alone: the value, whether it is valid, and its rank.
    KeptNumber,
  };
  // An integer takes four bytes if every value of its type fits, and so does the sum of all rows that a staged row can
  // stand for. Any other number has eight or more.
  struct KeySlot {
    KeyKind kind;
    uint8_t bytes;
    size_t offset = 0;
  };
  struct AggSlot {
    AggKind kind;
    uint8_t bytes;
    bool input_wide128 = false;
    size_t offset = 0;
    uint8_t exact = 0;  // Of SumInt: 1 for a checked sum of signed values, 2 for one of unsigned values, 3 for one of 128 bits.
  };
  struct StrRef {
    uint32_t offset;
    uint32_t length;
  };

  std::vector<KeySlot> keys;
  std::vector<AggSlot> aggs;
  size_t valid_bytes = 0;
  size_t row_stride = 0;
  std::vector<size_t> text_offsets;
  // The first text key can use two spare header bytes for its start
  // offset. Its StrRef then holds the already computed text hash.
  size_t hashed_text_key = SIZE_MAX;
  // Whether a staged row can stand for several input rows with its key: see
  // RadixGroupState::ScatterBatch. `checked_sums`: a sum can overflow.
  bool mergeable = false, has_sums = false, checked_sums = false;
  // Whether a staged row can stand for a run of rows with its key: see RadixGroupState::FoldRuns.
  bool foldable = false;
  // Whether the only key is one whole number, and all aggregates are count(*). See ScatterNumber.
  bool counts_of_number = false;
  // Whether the only key is a column of texts, and all aggregates are count(*). See ScatterText.
  bool counts_of_text = false;
  // The inputs of MIN and MAX that are texts: the place among the texts of a row, and the validity bit.
  struct ExtremeText { size_t text, bit; bool largest; };
  std::vector<ExtremeText> extreme_texts;
  // The inputs of MIN and MAX that are fixed-width numbers, dates, timestamps, booleans, floats, or decimals.
  struct ExtremeNumber { size_t offset, bit; uint8_t bytes; bool largest, wide128, floating, float32; };
  std::vector<ExtremeNumber> extreme_numbers;
  // The keys start with so many words, and may end with half of one.
  size_t key_words = 0;
  bool key_half = false;

  static bool Supports(const BoundPlan& plan);
  static RadixGroupLayout Build(const BoundPlan& plan,
                                std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries = {});
};

// Minimum shared dictionary entry count before activating direct dictionary-code
// grouping in RadixGroupState. Default 65,536; tests may lower it while no query runs.
std::atomic<size_t>& DirectDictMinEntries();

// Initial value for 32-bit direct dictionary counters (default 0). Tests may set
// a value near UINT32_MAX to exercise 32->64-bit counter promotion on small inputs;
// materialized counts subtract this bias so observed results remain exact.
std::atomic<uint32_t>& DirectDictCounterBias();

// Maximum rows emitted per DrainSpillSlice call in direct dictionary mode
// (0 = use caller's max_rows). Tests may set a small value to force multiple
// populated spill slices per partition.
std::atomic<size_t>& DirectDictSpillSliceRows();

// The number of groups in a context at which a grouping becomes partitioned,
// in place of kActivateGroups and kTightActivateGroups. Zero, the default,
// keeps those. Tests set a small count, so that an input of a few thousand
// rows goes through the handover and the partitions. Set it only while no
// query runs.
std::atomic<size_t>& PartitionedGroupingActivationGroups();

// For tests with few rows: the rows of a buffer, and the bytes that may wait in all queues, if not zero. And what the step
// after the input has grouped: how many rows, and a bit for each context that had some of them.
struct PartitionTestHooks {
  std::atomic<size_t> chunk_rows{0}, queue_bytes{0};
  std::atomic<uint64_t> rows_at_end{0}, contexts_at_end{0};
  // How many partitions were crowded at the end, see DivideByPrefix. And from how many groups on one is, if not zero.
  std::atomic<size_t> crowded_partitions{0}, crowd_groups{0};
  // How many groups a step after the end of the input takes, if not zero. And how many steps have looked up tuples of crowded
  // partitions, have left some of them out, and have added up counts.
  std::atomic<size_t> step_groups{0}, lookup_steps{0}, move_steps{0}, join_steps{0};
  // See RadixGroupState::GroupTheBest: whether all rows become groups all the same. Else only these bits of a hash count, so that
  // keys share one. And how many rows became groups in the first round, and how many partitions needed a second one.
  std::atomic<bool> group_all{false};
  std::atomic<uint32_t> choice_mask{UINT32_MAX};
  // The same for GroupTheBestPrefixes, and how many rows became groups in its second rounds.
  std::atomic<uint64_t> chosen_rows{0}, second_rounds{0}, rows_again{0};
  // CountPrefixes finds no memory for the counts of this partition.
  std::atomic<size_t> uncounted_partition{SIZE_MAX};
};
PartitionTestHooks& PartitionHooks();

// Counts the groups that all contexts of a grouping have met so far, while each
// still has a table of its own. If there are many, the partitions can start long
// before one context holds kActivateGroups of them.
//
// One context alone cannot tell. If the keys come in turn, such as one row for each
// of 40,000 devices every minute, its first rows look as if no key ever repeats. The
// contexts together have read many times as many rows, and find the same keys.
//
// Of a sample of the hashes, each group sets a bit. The share of bits that no group has
// set tells how many groups there are, to about 1 percent near the limit.
class GroupCensus {
 public:
  // Fewer rows for each context do not repay the partitions, which take memory and
  // time to set up.
  static constexpr uint64_t kFewestContextRows = 81920;

  // `limit` is how many groups a context may hold if it meets each at least
  // kFewestMeets times, else `usual`. See RadixGroupState::TableLimit.
  static constexpr uint64_t kFewestMeets = 4;
  GroupCensus(std::pmr::memory_resource* resource, size_t usual, size_t limit)
      : usual_(usual), limit_(limit), sampled_(std::max<size_t>(8, std::bit_ceil(limit / kBits))), bits_(kWords, resource) {}

  // Adds the groups that the context has started since its last call, and the rows that
  // it read and kept since then, also those of batches between that nobody added.
  void Add(GroupContext& context);
  // Whether the contexts have met more groups than each of them may hold, by more than
  // the count is usually wrong, and `contexts` contexts will group enough of the
  // `input_rows` rows if the filter goes on as it began. It does not guess from the first
  // rows how many groups will come: that depends on their order.
  bool ManyGroups(uint64_t input_rows, size_t contexts) const;
  // Whether the rows are so many that the count will hardly change the answer. It costs each batch a few microseconds, so
  // it ends then. Keys that come in clusters need the most rows: with ten rows for each, only every tenth starts a group.
  // If a filter drops rows, nobody knows how many are left for the partitions. So it ends before it finds such clusters.
  bool Done() const {
    const auto rows = rows_.load(std::memory_order_relaxed);
    return rows >= (read_rows_.load(std::memory_order_relaxed) > rows ? 8 : 32) * uint64_t{limit_};
  }

 private:
  static constexpr size_t kWords = 256, kBits = 64 * kWords;
  size_t usual_, limit_, sampled_;
  std::pmr::vector<std::atomic<uint64_t>> bits_;
  std::atomic<uint64_t> rows_{0}, read_rows_{0};
};

// How many groups `rows` rows have, if `seen` of them have `groups`. Of n keys that are all as likely, k rows meet about
// n * (1 - exp(-k / n)). In another order of the keys the number can be far off, so it may only decide about speed.
double ExpectedGroups(double groups, double seen, double rows);
// The two steps of that: how many keys there are, which is infinite if none came twice, and how many of them so many rows have.
double ExpectedKeys(double groups, double seen);
double GroupsOfKeys(double keys, double rows);

// High-cardinality hash-partitioned grouping state.
//
// Contexts start in ordinary local GroupStates; once any context exceeds
// kActivateGroups (131,072, or kTightActivateGroups = 16,384 under tight
// budgets) without hitting a dense/ordered fast path, or a GroupCensus finds
// more groups than that in all contexts, Pipeline activates RadixGroupState. Each context flushes its initial local groups once,
// then scatters incoming rows into P hash-disjoint partitions using compact
// fixed-stride staged chunks. A row whose key is still in the context's chunks
// joins the row that is there. Partitions drain incrementally via non-blocking try_claim into
// per-partition GroupStates indexed by the string pool for a single text
// key or by Acero's batched SwissTable for other keys, keeping
// live memory O(distinct groups) with zero merge phase. A partition that only
// counts the rows of each number, and gets all of them at once, has a table of
// its own for that, see NumberCounts.
//
// One context at a time drains a partition, in one pass over what is queued.
// A context that finds a partition's queue past its limit and cannot drain it
// stops queueing to it: from then on it groups that partition's rows in its
// own GroupState, which joins the partition at end of input. So a key that
// most rows share is grouped by every context, the queues stay bounded, and
// no context waits. The cost is one copy of that partition's groups in each
// such context.
//
// To group rows early saves memory only if many of them share a group: a
// group in its table takes more than a queued row. It also takes more time. A
// table that gets all its rows at once has its size from the beginning, and is
// in the cache until its last row. So Defer leaves the rows in their queues until
// the input ends, and then each context groups one partition at a time. If the
// query keeps few groups of each partition, only those tables take memory. One
// partition drains all the same, as a sample. If its rows take more memory than
// its groups, the others drain from then on too: a long text that repeats is
// better kept once. Only few bytes without texts wait in any case. If there is
// memory for all rows, only the first quarter of the input decides that: whoever
// gives up later has used most of that memory and gains nothing. Rows beyond those that were expected decide again, since
// nobody knows how many follow, and so do texts that take half of the memory. A
// partition that gets far more rows than the sampled one is looked at itself: if
// its latest rows repeat groups, it drains alone.
class RadixGroupState {
 public:
  static constexpr size_t kActivateGroups = 131072;
  static constexpr size_t kTightActivateGroups = 16384;
  // Where a context looks for the staged row of a key. They fill half of the
  // first-level cache.
  static constexpr size_t kRecentSlots = 4096;
  // What a partition collects before a context groups it in one pass: at least so many rows, and then so many bytes if
  // the memory allows it. See EnoughForAPass.
  static constexpr size_t kFewestPassRows = 4096, kPassBytes = 768 << 10;
  static constexpr size_t kMaxQueuedRows = 131072;
  // Each worker keeps a chunk per partition. Oversized rows travel alone.
  static constexpr size_t kChunkTextBytes = 32 << 10;
  static constexpr size_t kMaxRecycledChunks = 32;
  // The partition that Defer leaves draining, and how many of its rows make
  // a sample, or how many bytes: a few rows with long texts can fill the memory
  // of a query. Any partition will do: the hash of a key chooses it.
  static constexpr size_t kSampledPartition = 0;
  static constexpr size_t kSampleRows = 1024, kSampleBytes = 64 << 10;
  // Deferred rows move from the staging chunks to blocks of at least this size,
  // if the memory allows it. So the chunks stay in the cache, and the queues take
  // few allocations. glibc gives freed memory back to the system from 64 KiB. With
  // smaller blocks it piled up, and one context gave back all of it at the end.
  static constexpr size_t kBlockBytes = 64 << 10;

  // Rows say where their text begins in `text`.
  struct StagedRows {
    const std::byte* rows;
    std::string_view text;
    uint32_t count;
  };
  struct StagedChunk {
    RawArray<std::byte> rows;  // A vector with a memory resource would copy them byte by byte.
    std::pmr::string text;
    uint32_t count = 0;
    size_t queued_bytes = 0;
    // A block of deferred rows with texts has several chunks in `rows`, one behind the other, and `text` is empty. See PackChunk.
    bool packed = false;
    size_t packed_text = 0;  // So many bytes of it are text.

    size_t text_bytes() const { return packed_text + text.size(); }
    StagedRows view() const { return {rows.data(), text, count}; }

    explicit StagedChunk(std::pmr::memory_resource* r) : rows(r), text(r) {}
  };

  // `targets_resource` allocates the vector that targets() returns, and only
  // that: the pipeline swaps it with its own vector of groups, which standard
  // containers allow only between equal resources. The tables in it, and all
  // else, use `table_resource`. A new group takes at most about `group_bytes`.
  RadixGroupState(std::pmr::memory_resource* table_resource,
                  std::pmr::memory_resource* targets_resource,
                  std::shared_ptr<QueryBudget> budget,
                  const BoundPlan& plan,
                  size_t contexts,
                  size_t partitions,
                  size_t chunk_rows,
                  size_t max_queued_bytes,
                  size_t group_bytes = 128,
                  std::vector<std::shared_ptr<const NestedColumns>> key_dictionaries = {},
                  bool allow_direct_dict = true);
  ~RadixGroupState() = default;

  RadixGroupState(const RadixGroupState&) = delete;
  RadixGroupState& operator=(const RadixGroupState&) = delete;

  static bool Eligible(const BoundPlan& plan, size_t contexts, bool has_prefix, bool has_sum_filter);
  static bool SupportsDirectDict(const BoundPlan& plan,
                                 std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries);
  static uint64_t DirectDictBytes(const BoundPlan& plan,
                                  std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries,
                                  size_t contexts, size_t partitions, size_t max_queued_bytes);
  // How many groups a context may hold in a table of its own before the partitions
  // start, if nobody knows how often groups repeat. The more contexts, the fewer,
  // because a group would be in the table of each.
  static size_t UsualLimit(size_t contexts) {
    return std::clamp<size_t>(kActivateGroups * 8 / contexts, kTightActivateGroups, kActivateGroups);
  }
  // The same if each context meets its groups often, and has `cache_bytes` of the last
  // cache. While the table fits there, it is faster to add a row to it than to hand the
  // row over. But each context has most groups, where the partitions have them once. So
  // the tables of all contexts may take kMostTableBytes, or an eighth of the query's
  // memory if that is less. Never fewer than UsualLimit.
  static constexpr uint64_t kMostTableBytes = 128 << 20;
  static size_t TableLimit(const BoundPlan& plan, size_t contexts, size_t cache_bytes, uint64_t memory_limit);
  static std::optional<std::pair<size_t, size_t>> ChooseConfig(
      const BoundPlan& plan, size_t contexts, uint64_t headroom_bytes,
      std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries = {});
  // Whether partitions of this form may not fit into the memory that is free, and need more for `groups` groups than the
  // contexts' own tables do. This can be only where many groups share a few long texts, as in `table`, which one context has.
  //
  // A context keeps its table until it has handed over all its groups, so for a time they are in memory twice. And each
  // context has buffers for each partition. They repeat the text of every row, which a table stores once. If the groups
  // have texts of their own, each context can get a copy of them once they come back. Nobody knows that before, so
  // then the partitions are the safe choice.
  static bool TablesNeedLess(const BoundPlan& plan, const GroupState& table, size_t contexts, std::pair<size_t, size_t> config,
                             uint64_t groups, size_t group_bytes, uint64_t headroom_bytes);

  // Leaves rows in the queues; see above. Call it before any worker scatters
  // rows. `input_rows` is how many are expected at most, if there is memory for
  // all of them. If they have texts or will take more than `cheap_bytes`, they do
  // not wait where a key comes often: they would take far more memory than their
  // groups.
  // If `groups_stay`, the groups of all partitions are in memory in the end, and
  // not only those that a limit keeps.
  void Defer(std::optional<uint64_t> input_rows = {}, uint64_t cheap_bytes = 0, bool groups_stay = false);
  // What one context takes for the rows that it has not handed on yet, if each partition gets some.
  uint64_t StagingBytes() const { return num_partitions_ * (chunk_rows_ * layout_.row_stride + (layout_.text_offsets.empty() ? 0 : 4096)); }
  bool Deferring() const { return deferring_.load(std::memory_order_relaxed); }
  // What so many rows take while they wait after Defer, or nothing if rows of this plan do not wait.
  // `text` is the average of their keys.
  static std::optional<uint64_t> DeferredBytes(const BoundPlan& plan, uint64_t rows, size_t text);
  // The most that the rows of one partition need to be grouped, if a group takes `group_bytes` beside its text.
  uint64_t LargestPartition(size_t group_bytes) const;
  // How much more the groups of all waiting rows take than these do now, going by the sample.
  uint64_t GroupsToCome(size_t group_bytes) const;

  // From now on a table grows only if so many bytes stay free, so that everything can still go to disk. That needs copies of
  // the longest text, so LongText says whether a row had more than `longest_text` bytes of it. Call it before any worker
  // scatters rows. The plan has to be one whose groups take no memory that GroupState::GrowthOfPartition leaves out.
  void KeepFree(uint64_t bytes, uint64_t longest_text) {
    room_.emplace(bytes);
    longest_text_ = std::max<uint64_t>(longest_text, 2 * kChunkTextBytes);
    asks_ = true;
  }
  bool Asks() const { return asks_; }
  uint64_t KeptFree() const { return asks_ ? room_->kept() : 0; }
  bool LongText() const { return long_text_.load(std::memory_order_relaxed); }
  // Whether a table could not grow. From then on no rows are grouped any more. They wait in their queues, and the groups
  // have to go to disk before more input comes.
  bool Full() const { return (asks_ && room_->Refused()) || direct_full_.load(std::memory_order_acquire); }
  // The rows for a context's own table cannot wait. So the context takes the room that this table can need with the next
  // batch before that comes, and keeps it until then. If there is none, the partitions are full.
  void KeepRoomForOwn(size_t worker, uint64_t bytes) {
    auto& kept = workers_[worker].own_room;
    kept.reset();
    if (auto room = Ask(bytes)) kept.emplace(std::move(*room));
  }
  // How many bytes it takes at most to group all rows that wait, if each starts a group. If there are so many, the end of
  // the work needs no more questions. Call both only while no context runs.
  uint64_t BytesToFinish() const;
  void StopAsking() { asks_ = false; }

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
  // With `max_bytes` a call also encodes no more than that many bytes, unless
  // a single group takes more. A partial repeats every string of its group,
  // also one that many groups share and the table stores once, so the groups
  // of a call can take far more memory encoded than in the table.
  bool FlushLocalGroupState(size_t worker, GroupContext& local_ctx, size_t max_rows = SIZE_MAX,
                            size_t max_bytes = SIZE_MAX);

  // The bytes of the partials that wait in the partitions.
  size_t PartialBytes() const { return partial_bytes_.load(std::memory_order_relaxed); }
  // Merges partials that wait into their partitions, which store a shared
  // string once, until about `max_bytes` are merged. Leaves out a partition
  // that another context drains, so it never waits.
  void DrainPartials(size_t worker, size_t max_bytes);

  // Evaluates keys and aggregate inputs in L1-friendly 1,024-row tiles,
  // scatters rows into per-partition staged chunks, and triggers non-blocking
  // incremental partition drains when queued rows or bytes cross thresholds.
  // Inputs often repeat the keys of nearby rows. Such a row is added to the
  // staged row of its key and never leaves this context.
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

  // Flushes a worker's remaining <chunk_rows staging buffers at EOF or before
  // a spill flush. Safe to call once per worker.
  void FinishWorkerFlush(size_t worker);

  // Claims the next worker index [0, contexts) for EOF flush, or SIZE_MAX if none.
  size_t ClaimEofWorker() {
    const size_t w = next_eof_worker_.fetch_add(1, std::memory_order_relaxed);
    return w < workers_.size() ? w : SIZE_MAX;
  }

  // Claims the next partition index [0, P) for final drain, or SIZE_MAX if none.
  size_t ClaimFinalPartition() {
    const size_t p = next_final_part_.fetch_add(1, std::memory_order_relaxed);
    return p < targets_.size() ? p : SIZE_MAX;
  }

  // Groups what is queued for partition p once no context queues more: about
  // `max_rows` rows a call. Returns false while rows remain. The call that
  // finds none releases the partition's SwissTable lookup storage.
  bool DrainPartitionFinal(size_t p, size_t max_rows = SIZE_MAX, const GroupTopK* limit = nullptr);
  bool DirectDictMode() const noexcept { return direct_dict_mode_; }
  uint64_t DirectFinalizeBytes(const GroupTopK* top_k) const;

  // Counts the distinct tuples of a drained partition for each prefix, up to
  // `max_rows` a call, and puts the counts in place of the tuples. Returns
  // whether it is done. The tuples stay as they are if the first of them show
  // that most tuples start a prefix, which leaves little to add up.
  bool CountPrefixes(size_t p, const BoundPlan& count, size_t max_rows = 32768);
  // Before the first row: all tuples with the same first keys come to one partition, so that CountPrefixes can count all of them there.
  // `seen` has the tuples of the first rows of one context. Does nothing if a few prefixes have most of these, or if there is too little
  // memory for the further partitions, of which `headroom_bytes` are free as for ChooseConfig.
  //
  // A prefix can have so many tuples that the one context of its partition would work much longer than the others. Such a partition is
  // crowded: further rows for it go to further partitions, which all keys choose. It is crowded from the start if a prefix has more of
  // `seen` than the share of one context, and else as soon as rows reach it faster than one context can group them. Then a tuple can be
  // in the crowded partition and in a further one. So once all workers are flushed, all contexts together look up the tuples of the
  // crowded partitions in the further ones, and those that are there too count only there. JoinCounts adds up what both have counted.
  void DivideByPrefix(size_t keys, const GroupState& seen, uint64_t headroom_bytes);
  // After that, and before the rows wait: only the prefixes with the most tuples are wanted, by their count, which is the value of
  // `limit`. See GroupTheBestPrefixes. Returns whether that can be.
  bool CountTheBest(const BoundPlan& count, const GroupTopK& limit);
  // Whether that pays: if at least a tenth of these tuples have a prefix that no other has. Else each partition counts the tuples
  // that it has of a prefix, and the next stage adds these counts up, which are few. How many prefixes there will be does not show
  // in the first tuples if a few of them are frequent.
  static bool ManyPrefixes(const GroupState& seen, size_t keys, std::pmr::memory_resource* memory);
  // Whether the counts of a partition, which CountPrefixes has made, are those of whole prefixes. It says the same for as long as
  // the limit drops some of them, whatever another partition lacks.
  bool HasWholePrefixes(size_t p) const {
    return dividing_keys_ != SIZE_MAX && p < num_partitions_ && !crowded_[p].load(std::memory_order_relaxed) && partitions_[p].counts_done;
  }
  // Whether that will be so for all partitions. Those of a crowded one and the further ones need all of their tuples at the same time.
  bool EachHasWholePrefixes() const {
    return dividing_keys_ != SIZE_MAX && std::ranges::none_of(crowded_, [](const auto& crowded) { return crowded.load(std::memory_order_relaxed); });
  }
  // Under the pipeline's lock, for each call of the pipeline: whether all of these lookups are done, or there are none.
  bool LookedUp();
  // Under the lock: a step, or SIZE_MAX if there is none for now.
  size_t ClaimLookup();
  // Works on this step, on about `max_rows` rows. Whether the step is done, and whether contexts that wait can go on.
  struct Progress { bool done, wake; };
  Progress RunLookup(size_t step, size_t max_rows);
  // After the last partition is done, on one context: adds up some of the counts, and says whether that was all. Without memory for
  // some of the counts, the parts stay as they are.
  static constexpr size_t kJoinCounts = SIZE_MAX - 1;  // The FinalClaim of this context.
  bool JoinCounts(const BoundPlan& count, size_t max_rows);
  // After the last partition is done: whether each prefix is one group now.
  bool PrefixesAreCounted() const { return dividing_keys_ != SIZE_MAX && !uncounted_.load(std::memory_order_relaxed); }

  // The worker or partition a context took at end of input, or to write to
  // disk, and has not finished; or SIZE_MAX. Only that context reads or
  // writes its value.
  size_t& FinalClaim(size_t context) { return workers_[context].final_claim; }

  // Spill-flush helpers (called with no active workers, monotonically freeing memory).
  std::optional<Batch> PopPartials(size_t p);
  void PushPartials(size_t p, Batch batch);
  void DropPartitionLookup(size_t p);
  bool DrainSpillSlice(size_t p, size_t max_rows);

  size_t num_partitions() const { return num_partitions_; }
  std::pmr::vector<GroupContext>& targets() { return targets_; }
  const RadixGroupLayout& layout() const { return layout_; }
  size_t queued_bytes() const { return queued_bytes_.load(std::memory_order_relaxed); }

  // No context can begin to read another part of the input, and few of them still read their last one.
  void InputEnds() { input_ends_.store(true, std::memory_order_relaxed); }
  bool MarkWorkerFlushedEof() {
    return eof_workers_flushed_.fetch_add(1, std::memory_order_acq_rel) + 1 == workers_.size();
  }
  bool MarkFinalPartitionDone() {
    return final_parts_done_.fetch_add(1, std::memory_order_acq_rel) + 1 == targets_.size();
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
  size_t QueuedRows(size_t p) const { return partitions_[p].queued_rows.load(std::memory_order_relaxed); }
  size_t PendingBytes() const;
  // Set under the pipeline's lock by the first context at end of input.
  bool finalize_started = false;

 private:
  struct TileStr {
    const char* direct = nullptr;
    uint32_t offset = 0;
    uint32_t length = 0;

    std::string_view Resolve(std::string_view copy_buf) const noexcept {
      if (!length) [[unlikely]] return {};
      return direct ? std::string_view(direct, length) : std::string_view(copy_buf.data() + offset, length);
    }
  };

  static constexpr size_t kDirectChunkCodes = 1024;
  static constexpr uint32_t kDirectLowCodes = 256;

  struct DirectChunk {
    std::pmr::vector<uint32_t> codes;
    uint32_t count = 0;
    size_t queued_bytes = 0;
    explicit DirectChunk(std::pmr::memory_resource* r) : codes(r) {}
  };

  struct alignas(64) WorkerState {
    std::pmr::vector<StagedChunk> staging;
    std::pmr::vector<DirectChunk> direct_staging;
    std::pmr::vector<uint64_t> direct_low_counts;
    uint64_t direct_null_count = 0;
    // The block of each partition that this context fills while rows are deferred.
    std::pmr::vector<StagedChunk> blocks;
    // For some bits of a key's hash, 16 other bits of it and the place of its
    // row in the partition's chunk, from one. The row itself decides whether
    // the entry is still good.
    std::pmr::vector<uint32_t> recent;
    // Beside MIN or MAX of a text, few rows may join although keys repeat. After such a tile, the next ones do not
    // look for a row to join, up to 64 of them.
    uint32_t tiles_without_look = 0, look_backoff = 0;
    std::pmr::vector<std::byte> tile_rows;
    std::pmr::vector<uint64_t> tile_h64;
    std::array<int64_t, 1024> tile_lanes;  // One column of the tile.
    std::pmr::vector<uint8_t> tile_part;
    std::pmr::vector<TileStr> tile_strs;
    std::pmr::string tile_text_copy;
    // The runs of a tile: a mark for each row that starts one, and the places of these rows with the end behind them.
    std::pmr::vector<uint8_t> tile_changed;
    std::pmr::vector<uint32_t> run_starts, run_rows;
    RunGauge run_gauge{512};  // A look reads a whole tile.
    // Partitions whose rows this context groups itself, and those rows of the
    // current batch.
    std::pmr::vector<uint8_t> own_part;
    std::pmr::vector<uint32_t> own_rows;
    std::optional<GrowthRoom::Taken> own_room;
    size_t drain_rows = 0;
    // Where FlushLocalGroupState goes on, and the groups of its current
    // range for each partition.
    GroupState::Buckets flush_buckets;
    size_t flush_pos = 0;
    size_t final_claim = SIZE_MAX;
    SpillPosition spill_cursor;
    bool local_flushed = false;
    bool eof_flushed = false;

    explicit WorkerState(std::pmr::memory_resource* r)
        : staging(r), direct_staging(r), direct_low_counts(r), blocks(r), recent(r), tile_rows(r), tile_h64(r),
          tile_part(r), tile_strs(r), tile_text_copy(r), tile_changed(r), run_starts(r), run_rows(r), own_part(r), own_rows(r),
          flush_buckets(r) {}
  };

  struct alignas(64) Partition {
    std::mutex mu;
    std::pmr::vector<StagedChunk> queue;
    std::pmr::vector<Batch> partial_batches;
    std::pmr::vector<StagedChunk> free_chunks;
    std::pmr::vector<DirectChunk> direct_queue;
    std::pmr::vector<DirectChunk> direct_free;
    std::pmr::vector<DirectChunk> direct_drain;
    std::pmr::vector<uint32_t> direct_counts;
    std::pmr::vector<uint64_t> direct_counts64;
    uint32_t direct_spill_pos = 0;
    bool direct_spill_null_done = false;
    bool direct_materialized = false;
    std::atomic<size_t> queued_rows{0};
    size_t waiting_bytes = 0;  // DataBytes of the queue while input arrives. Guarded by mu.
    // DataBytes of the rows that are grouped, and what the groups take that they have added. Not of groups that a context had made
    // before and handed over. Only for the context that drains the partition.
    uint64_t grouped_bytes = 0, added_bytes = 0;
    // The rows queued since the last pass over this partition began, without
    // those that were deferred. Guarded by mu.
    size_t arrived_rows = 0;
    // Drains also while the others defer their rows.
    std::atomic<bool> drains{false};
    // The rows that were queued when CheckPartition last found mostly new groups.
    std::atomic<size_t> checked_rows{0};
    std::atomic<bool> draining{false};
    // Whether its table has got its size for the rows that waited until the input ended.
    bool sized = false;
    uint32_t null_group = UINT32_MAX;
    std::optional<SwissTable> swiss;
    // Takes the rows that waited in place of the lookup above if only the rows of each number are counted.
    std::optional<NumberCounts> numbers;
    // See GroupTheBest. It takes some KiB, so only the partitions have one on which a context works.
    struct Choice {
      explicit Choice(std::pmr::memory_resource* resource) : picked(resource) {}
      enum class Step : uint8_t { MergePartials, CountGroups, CountRows, CountHashes, Mark, GroupMarked, Check, GroupOthers, Drop } step = Step::MergePartials;
      std::optional<HashCounts> counts;
      size_t at = 0;  // How far the step is.
      HashCounts::ByCount by_count{};
      uint64_t rows = 0;  // All that are counted.
      // Hashes with at least so many rows get a mark, and `more` of those with one row less.
      uint32_t least = 1;
      size_t more = 0;
      uint64_t enough = 0;  // best_count_ at that time.
      // Of the sums that can overflow: the largest total of a group from before the partitions, and the largest value of a row.
      UInt128 largest_total = 0, largest_value = 0;
      // The counts of the best marked groups, as a heap with the least one first.
      std::array<uint64_t, GroupTopK::max_rows> best{};
      size_t found = 0, kept = 0;
      // Whether a hash can have a mark, by some of its bits. So most rows need no look at the counts.
      std::array<uint64_t, 1024> bits{};
      StagedChunk picked;
      // Only for prefixes: in the second round, those with at least so many rows had their turn before.
      uint32_t before = UINT32_MAX;
    };
    std::shared_ptr<Choice> choice;
    bool no_choice = false;  // There was no memory for the counts.
    uint64_t null_rows = 0;
    // How far FinishCounts is.
    enum class FinishStep : uint8_t { Merge, Count, Make };
    struct {
      FinishStep step = FinishStep::Merge;
      size_t at = 0, least = 1, enough = SIZE_MAX;
      NumberCounts::ByCount by_count{};
    } finish;
    std::optional<swiss_util::TempVectorStack> temp;
    // Reusable drain scratch (owned exclusively while draining == true or at EOF/spill).
    std::pmr::vector<int64_t> drain_kbuf;
    std::pmr::vector<uint8_t> drain_vbuf;
    std::pmr::vector<uint32_t> drain_hbuf;
    std::pmr::vector<uint32_t> drain_gids;
    std::pmr::vector<Batch> drain_partials;
    std::pmr::vector<StagedChunk> drain_chunks;
    // The counts of the tuples that CountPrefixes has seen.
    std::shared_ptr<GroupState> counts;
    size_t counted = 0;
    bool counts_done = false;  // The counts have taken the place of the tuples.
    // Of a crowded partition, whether a further one has the tuple too. CountPrefixes first leaves these out: it has checked
    // so many tuples, and kept so many of them.
    std::pmr::vector<uint8_t> elsewhere;
    size_t checked = 0, kept = 0;

    explicit Partition(std::pmr::memory_resource* r)
        : queue(r), partial_batches(r), free_chunks(r),
          direct_queue(r), direct_free(r), direct_drain(r),
          direct_counts(r), direct_counts64(r),
          drain_kbuf(r), drain_vbuf(r), drain_hbuf(r), drain_gids(r),
          drain_partials(r), drain_chunks(r), elsewhere(r) {}
  };
  // A grouping has hundreds of these, also one with little memory.
  static_assert(sizeof(Partition) < 2048);

  template <class T> void ScatterNumber(WorkerState& w, const Vector& v, size_t rows, Selection selection, const auto& batch_row);
  void ScatterText(WorkerState& w, const Column& column, uint64_t begin, size_t rows, Selection selection, const auto& batch_row);
  static size_t InitialPartitionCount(const BoundPlan& plan,
                                      std::span<const std::shared_ptr<const NestedColumns>> key_dictionaries,
                                      size_t partitions, bool allow_direct_dict);
  static size_t MaxDirectFreeChunks(size_t parts, size_t max_queued_bytes);
  void ScatterDirectDict(WorkerState& w, std::span<const Column> input, uint64_t begin,
                         uint64_t count, Selection selection);
  void FlushDirectChunk(WorkerState& w, size_t p);
  bool DrainDirectTry(WorkerState& w, size_t p);
  size_t DrainDirectPass(size_t p, size_t max_rows);
  void EnsureDirectAllocated(size_t p);
  size_t IngestDirectCodes(size_t p, DirectChunk& ch, bool check_asks);
  void MaterializeDirectPartition(size_t p);

  bool CanWaitForTheEnd(size_t rows, size_t bytes, size_t queued_bytes) const;
  uint64_t FreeBytes() const;
  bool EnoughForAPass(size_t rows, size_t bytes) const;
  // The rows of a chunk with their text, without the room that is left in it.
  size_t DataBytes(const StagedChunk& chunk) const { return chunk.count * layout_.row_stride + chunk.text_bytes(); }
  void FlushChunkToPartition(WorkerState& w, size_t p);
  // Adds the tile row `src` to row `place` of a chunk if that has the same key
  // and the same columns are null.
  bool MergeStagedRow(StagedChunk& chunk, size_t place, const std::byte* src, std::string_view tile_text,
                      const TileStr* texts) const;
  bool SameTextKey(const StagedChunk& chunk, size_t place, const std::byte* src, std::string_view tile_text,
                   const TileStr* texts) const;
  // Adds the row's sums, or returns false and changes none if one overflows.
  bool AddStagedSums(std::byte* row, const std::byte* src) const;
  // The bytes of the first text key of a staged row, as begin and end.
  std::pair<size_t, size_t> HashedTextRange(const StagedRows& chunk, size_t place) const;
  bool DrainPartitionTry(WorkerState& w, size_t p);
  size_t DrainPartitionPass(size_t p, size_t max_rows);
  // After the sampled partition has grouped so many rows, or groups that a context has handed over.
  void SampleGroups(size_t rows);
  // Whether the sample says that the rows take too much memory, though there is enough for all of them. Its groups have so many bytes.
  bool RowsTakeTooMuch(uint64_t group_bytes, uint64_t rows_so_far) const;
  void CountStagedRows(Partition& part, const StagedChunk& chunk);
  bool FinishCounts(size_t p, const GroupTopK* limit, size_t max_rows);
  // Whether GroupTheBest can take the place of DrainQueue: the groups with the most rows are wanted, and the rows wait.
  bool CanChoose(size_t p, const GroupTopK* limit) const;
  // Groups only the rows of keys that can have enough rows to be among the best. Each row has a hash of its whole key. First this
  // counts the rows of each hash, which takes far less time and memory than groups do. Keys can share a hash, so a key has at most
  // as many rows. The rows of the most frequent hashes become groups. If as many of these as are wanted have at least as many
  // rows as any other hash, they are the best. Else all other rows become groups, too. Like the others it takes steps.
  // All rows become groups also if a sum could overflow in one that is left out, because the query then has to fail.
  bool GroupTheBest(size_t p, const GroupTopK& limit, size_t max_rows);
  // Before both of these: whether there is memory for the counts and for a group of each row beside them. Then `choice` is there.
  bool BeginChoice(size_t p);
  // Merges what the contexts had grouped before there were partitions. Returns whether that was all.
  bool MergeAllPartials(size_t p, size_t max_rows);
  // Once all rows are in groups, or are not wanted.
  void DropQueue(size_t p);
  // The same for the prefixes with the most different tuples, as in `SELECT a, count(DISTINCT b) ... ORDER BY 2 DESC LIMIT 10`. All
  // tuples of a prefix are in this partition. It cannot have more different ones than rows, so first this counts the rows of each,
  // by a hash of the prefix. The tuples of those with the most rows become groups, and are counted. Then all others with fewer rows
  // than the last of the best has tuples cannot win. Those with more have their turn in a second round, which is the last.
  bool CanChoosePrefixes(size_t p) const;
  bool GroupTheBestPrefixes(size_t p, size_t max_rows);
  // The hash of the prefix of a waiting row, the same as GroupState::RadixKeyHash(id, dividing_keys_) of its group.
  uint64_t PrefixHash(const StagedRows& chunk, size_t row) const;
  // Counts the next tuples of a partition for their prefixes. Returns false if there is no memory for the counts.
  bool CountTuples(size_t p, const BoundPlan& count, size_t max_rows);
  // Makes room in the table of a partition for so many groups in all.
  void ReserveGroups(size_t p, size_t groups);
  // Calls `take` with the rows of each chunk.
  template <class Take> void EachChunk(const StagedChunk& block, Take take) const;
  // Copies a row with its texts to the end of a chunk.
  void CopyRow(const StagedRows& from, size_t row, StagedChunk& to) const;
  // About how many groups so many rows start in a partition whose rows waited, going by the sample.
  size_t NewGroups(size_t rows) const;
  // Neighboring rows of a tile with the same keys. If they are long enough, adds the values of each run to one staged
  // row in `tile_rows`, without its key and hash, and returns how many there are. Else returns zero.
  size_t FoldRuns(WorkerState&, KernelScratch&, std::span<const Column> input, uint64_t begin, uint64_t count,
                  Selection, size_t rows);
  // What groups with so many bytes take, to be compared with their rows. If all groups stay, this counts the room in their table
  // too, which takes up to twice as much as what is in it.
  // If only the best prefixes are wanted, most rows never become groups. So they can wait unless most of them repeat a group.
  uint64_t TableBytes(uint64_t group_bytes) const { return groups_stay_ || wanted_ ? 2 * group_bytes : group_bytes; }
  void CheckPartition(size_t p, size_t queued);
  void DeferChunk(WorkerState& w, size_t p);
  // Adds the rows of a chunk to the block where they wait, and empties the chunk. Returns whether the block is full.
  bool PackChunk(StagedChunk& block, StagedChunk& chunk, size_t p);
  size_t QueueBlock(StagedChunk& block, size_t p);
  void DrainOrTakeBack(WorkerState& w, size_t p, bool past_limit);
  void EnsurePartitionInitialized(size_t p);
  std::pair<uint64_t, uint64_t> WaitingRows(size_t p) const;
  // Returns nothing if there is no room. Else the bytes are taken as long as the caller keeps what it gets.
  using Room = std::optional<GrowthRoom::Taken>;
  Room Ask(uint64_t bytes) { return asks_ && bytes ? room_->Take(*budget_->state(), bytes) : Room(std::in_place); }
  // Lets the table of a partition grow for so many rows with so much text, or returns nothing.
  Room MakeRoom(size_t p, size_t rows, size_t text_bytes);
  bool GrowsTight(const GroupState& state, uint64_t free) const { return state.ReservedBytes() * num_partitions_ > free; }
  void MergePartitionPartials(size_t p, const Batch& batch);
  void IngestStagedChunk(size_t p, const StagedChunk& chunk,
                         std::pmr::vector<int64_t>& kbuf,
                         std::pmr::vector<uint8_t>& vbuf,
                         std::pmr::vector<uint32_t>& hbuf,
                         std::pmr::vector<uint32_t>& gids);
  void IngestStagedRows(size_t p, const StagedRows& chunk,
                         std::pmr::vector<int64_t>& kbuf,
                         std::pmr::vector<uint8_t>& vbuf,
                         std::pmr::vector<uint32_t>& hbuf,
                         std::pmr::vector<uint32_t>& gids);

  std::pmr::memory_resource* table_resource_;
  std::shared_ptr<QueryBudget> budget_;
  const BoundPlan& plan_;
  std::vector<std::shared_ptr<const NestedColumns>> key_dictionaries_;
  std::vector<const uint32_t*> key_canonical_;
  bool has_dict_codes_ = false;
  bool direct_dict_mode_ = false;
  bool direct_distinct_mode_ = false;
  unsigned code_shift_ = 0;
  uint32_t direct_bucket_span_ = 0;
  uint32_t direct_dict_len_ = 0;
  uint32_t direct_counter_bias_ = 0;
  size_t max_direct_free_ = 0;
  std::atomic<bool> direct_full_{false};
  std::atomic<uint64_t> direct_null_count_{0};
  std::pmr::vector<std::atomic<uint64_t>> direct_low_counts_;
  std::pmr::vector<std::atomic<uint64_t>> direct_global_bits_;
  RadixGroupLayout layout_;
  size_t num_partitions_;
  unsigned part_shift_;
  // How many of the first keys choose the partition of a row. See DivideByPrefix.
  size_t dividing_keys_ = SIZE_MAX;
  // See CountTheBest. The plan belongs to the pipeline.
  const BoundPlan* wanted_count_ = nullptr;
  std::optional<GroupTopK> wanted_;
  std::atomic<bool> uncounted_{false};  // Whether CountPrefixes has left the tuples of a partition as they are.
  // The further partitions are behind the others, and a last one is for the counts of all of these. `crowded_` has a flag for each of
  // the others.
  std::pmr::vector<std::atomic<bool>> crowded_;
  unsigned further_shift_ = 0;
  size_t FurtherPartition(uint64_t hash) const { return num_partitions_ + static_cast<size_t>(hash >> further_shift_); }
  // The first steps group what is queued for one of these partitions each. Then each step looks up a range of a crowded one.
  struct LookupRange { size_t partition, begin, count; };
  std::pmr::vector<size_t> crowds_;
  std::pmr::vector<LookupRange> lookups_;
  size_t LookupDrains() const { return crowds_.size() + targets_.size() - 1 - num_partitions_; }
  size_t WithCrowds(size_t i) const { return i < crowds_.size() ? crowds_[i] : num_partitions_ + (i - crowds_.size()); }
  bool DrainQueue(size_t p, size_t max_rows);  // DrainPartitionFinal without the release.
  bool lookups_planned_ = false;
  size_t next_lookup_ = 0;
  std::atomic<size_t> lookups_done_{0};
  std::atomic<bool> lookups_ready_{false}, looked_up_{false};
  size_t join_next_ = 0, join_at_ = 0;  // Where JoinCounts goes on.
  size_t chunk_rows_;
  size_t max_queued_bytes_;
  size_t max_queued_rows_;
  size_t group_bytes_;
  size_t pass_bytes_;
  size_t max_recycled_chunks_;
  std::atomic<size_t> queued_bytes_{0};  // of the staged rows in the queues
  std::atomic<size_t> partial_bytes_{0};
  std::atomic<bool> deferring_{false}, input_ends_{false};
  size_t block_bytes_ = 0;
  std::optional<GrowthRoom> room_;
  uint64_t longest_text_ = 0;
  std::atomic<bool> long_text_{false};
  bool asks_ = false;  // Changes only while no context runs.
  // The deferred rows of the sampled partition that are grouped. Those that wait do not count: if the context that
  // groups them is late, the other partitions must look at themselves.
  std::atomic<size_t> sampled_input_rows_{0};
  // See SampleGroups. Only the context that drains the sampled partition uses this.
  size_t sampled_rows_ = 0;
  bool sample_decides_ = false;  // Whether it has looked at rows yet.
  // How many groups it has for each of them.
  std::atomic<double> groups_per_row_{1};
  // As many groups as the limit wants have at least so many rows, in some partition.
  std::atomic<uint64_t> best_count_{0};
  // How many partitions have gained by GroupTheBest, and how many have grouped all or most rows in spite of it.
  std::atomic<uint32_t> gainful_choices_{0}, vain_choices_{0};
  // See Defer. Changes only before rows wait.
  std::optional<uint64_t> expected_rows_;
  uint64_t cheap_bytes_ = 0;
  bool groups_stay_ = false;
  // How much of the input has come since rows wait.
  std::atomic<uint64_t> input_rows_{0};
  std::pmr::vector<GroupContext> targets_;
  std::pmr::deque<Partition> partitions_;
  std::pmr::deque<WorkerState> workers_;
  std::atomic<size_t> next_eof_worker_{0};
  std::atomic<size_t> eof_workers_flushed_{0};
  std::atomic<size_t> next_final_part_{0};
  std::atomic<size_t> final_parts_done_{0};
};

}  // namespace quixote::detail
