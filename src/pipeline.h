// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <mutex>
#include <utility>
#include <vector>
#include "expression.h"
#include "profile.h"
#include "kernels.h"
#include "runtime.h"
#include "scan.h"
#include "table_source.h"
#include "group_look.h"
#include "quixote/query.h"

// The first 64 columns as a mask.
inline uint64_t ColumnMask(const std::vector<bool>& columns) {
  uint64_t mask = 0;
  for (size_t c = 0; c < std::min<size_t>(64, columns.size()); ++c) mask |= uint64_t{columns[c]} << c;
  return mask;
}

namespace quixote::detail {
struct JoinPlan;
struct SetPlan;
struct IteratePlan;
struct SourceReplay;
struct OutputState;
struct SharedResult;
class WindowTotals;
size_t SetCountBatchRows(const GroupState& groups, size_t begin, size_t count, uint64_t byte_target);
struct Input {
  // The rows that a round of a recursion reads, before there are any, and how many a planner expects.
  explicit Input(Schema value, std::optional<double> rows = {}) : schema(std::move(value)), expected_rows(rows) {}
  explicit Input(Table value) : schema(value.schema()), table(std::move(value)) {}
  explicit Input(std::shared_ptr<BatchSource> value) : schema(value->schema()), source(std::move(value)) {}
  explicit Input(std::shared_ptr<PollBatchSource> value) : schema(value->schema()), poll_source(std::move(value)) {}
  explicit Input(std::shared_ptr<ScanPlan> value) : schema(value->schema()), scan(std::move(value)) {}
  Input(Schema value, std::shared_ptr<const OpenSource> factory)
      : schema(std::move(value)), open(std::move(factory)) {}
  Input(Schema value, std::shared_ptr<OutputState> previous)
      : schema(std::move(value)), channel(std::move(previous)) {}
  Input(Schema value, std::shared_ptr<const JoinPlan> plan)
      : schema(std::move(value)), join(std::move(plan)) {}
  Input(Schema value, std::shared_ptr<SharedResult> replay)
      : schema(std::move(value)), shared(std::move(replay)) {}
  Input(Schema value, std::shared_ptr<const SetPlan> plan)
      : schema(std::move(value)), set_op(std::move(plan)) {}
  Input(Schema value, std::shared_ptr<const IteratePlan> plan)
      : schema(std::move(value)), iterate(std::move(plan)) {}
  std::shared_ptr<SharedResult> shared;
  TreePtr<const JoinPlan> join;
  static bool Claim(BatchSource& value) { return !value.used_.exchange(true); }
  static bool Claim(PollBatchSource& value) { return !value.used_.exchange(true); }
  bool HasSource() const noexcept { return source || poll_source; }
  const void* SourceKey() const noexcept {
    return source ? static_cast<const void*>(source.get()) : static_cast<const void*>(poll_source.get());
  }
  bool ClaimSource() { return source ? Claim(*source) : Claim(*poll_source); }
  void CancelSource() noexcept {
    if (source) source->RequestCancel();
    else if (poll_source) poll_source->RequestCancel();
  }
  Schema schema;
  std::optional<double> expected_rows;
  std::optional<Table> table;
  std::shared_ptr<BatchSource> source;
  std::shared_ptr<PollBatchSource> poll_source;
  // A host's table. PruneColumns gives each execution a `source` in its place.
  std::shared_ptr<const OpenSource> open;
  std::optional<uint64_t> estimated_rows;  // what the host says about that table
  bool allow_join_bounds = false;
  std::shared_ptr<SourceBounds> bounds;  // for the source of this execution, if it may get them
  std::shared_ptr<const IteratePlan> iterate;
  std::shared_ptr<ScanPlan> scan;
  std::shared_ptr<OutputState> channel;
  TreePtr<const SetPlan> set_op;
  std::shared_ptr<SourceReplay> source_replay;
  size_t replay_reader = 0;
};
// A step that can take rows in the thread that has made them. Then nobody hands them over, for which each batch would need the locks of
// both steps and of the channel between them. It can take some batches like this and others from the channel.
class TakesRows {
 public:
  // Once it is, it stays so for as long as there are rows.
  virtual bool Ready() const = 0;
  // Only if it is ready. `index` is the context that runs.
  virtual void Take(QueryState& query, std::size_t index, const Batch& batch) = 0;

 protected:
  ~TakesRows() = default;
};
// If a test sets this, so many batches go to the channel although the next step could take them, as if it was not ready yet.
inline std::atomic<int> batches_for_channel{0};
struct JoinTextKeys;
struct OutputState {
  std::weak_ptr<TakesRows> taker;  // The next step, if it can be one of these. Set during planning, see LetTake.
  size_t taken_by = 0;             // How many steps before this output can take rows from each other.
  // Lets `next` take the rows that come here, whose own rows go to `output`. Each such step calls the next one, which takes 400 bytes of
  // the stack and several times that without optimization. A query can have hundreds of joins in a row. If one of them cannot take rows,
  // those before it cannot either, so a longer row goes the usual way as a whole.
  void LetTake(const std::shared_ptr<TakesRows>& next, OutputState& output) {
    constexpr size_t kMostSteps = 32;
    if (taken_by == kMostSteps) return;
    taker = next;
    output.taken_by = taken_by + 1;
  }
  // Set during planning. The query has no other stage, and the result goes to the caller.
  bool only_stage = false;
  std::shared_ptr<const SourceTexts> texts;  // of the query, which can be gone while it runs
  std::shared_ptr<JoinTextKeys> text_keys;   // of the join that reads this on its left side, and of those above
  QueryProfiler* profiler = nullptr;
  ProfileSlot* op = nullptr;
  ProfileSlot* op_above = nullptr;  // The step after this one, if that is known before `op`.
  ProfileSlot* scan_op = nullptr;
  ProfileSlot* filter_op = nullptr;
  void CountOutput(uint64_t rows) { if (op) op->Output(rows); }
  void Fail() noexcept;
  void Notify() noexcept {
    if (internal_sink) has_batch.store(batch.has_value(), std::memory_order_release);
    else if (batch) caller_waits.store(false, std::memory_order_seq_cst);
    if (table) complete.store(true, std::memory_order_release);
    sink_wake = true;
    if (!internal_sink) changed.notify_all();
  }
  // The channel mutex protects batch and extra. Only consumers using TakeBatch
  // enable max_buffered > 1, and all buffered batches retain their working charge.
  size_t Count() const noexcept { return size_t(batch.has_value()) + extra_count; }
  // The batches that the producer is ahead of the next stage. One that keeps all rows can leave them here.
  size_t Unread() const noexcept { return keeps_rows ? 0 : Count(); }
  bool Full() const noexcept {
    if (!batch) return false;
    return one_at_a_time || uncounted || Count() >= max_buffered || (max_buffered_rows && buffered_rows >= max_buffered_rows);
  }
  InvokeResult BlockProducer() noexcept {
    producer_blocked = true;
    return InvokeResult::OutputBlocked;
  }
  void PushBatch(Batch value, uint64_t ordinal = 0) {
    if (const auto* budget = keeps_rows && !uncounted ? kept_for.load(std::memory_order_relaxed) : nullptr)
      if (IsForeign(value, *budget)) uncounted = true;
    buffered_rows += value.num_rows();
    if (!batch) {
      batch.emplace(std::move(value));
      batch_ordinal = ordinal;
      return;
    }
    if (extra.empty()) {
      const auto cap = max_buffered > 1 ? max_buffered - 1 : 1;
      // `extra` comes last. If there is no memory for the other one, the next context must not find a ring.
      extra_ordinals.resize(cap);
      extra.resize(cap);
    }
    const auto slot = (extra_head + extra_count) % extra.size();
    extra[slot].emplace(std::move(value));
    extra_ordinals[slot] = ordinal;
    ++extra_count;
  }
  std::optional<Batch> TakeBatch(bool* wake_producer = nullptr, uint64_t* ordinal = nullptr) {
    std::optional<Batch> first;
    if (next_returned < returned.size()) {
      first.emplace(std::move(returned[next_returned++]));
      if (next_returned == returned.size()) returned.clear(), next_returned = 0;
      has_batch.store(batch.has_value() || !returned.empty(), std::memory_order_release);
      return first;
    }
    first.swap(batch);
    if (ordinal) *ordinal = batch_ordinal;
    if (first) buffered_rows = buffered_rows > first->num_rows() ? buffered_rows - first->num_rows() : 0;
    if (extra_count) {
      batch.swap(extra[extra_head]);
      batch_ordinal = extra_ordinals[extra_head];
      extra_head = (extra_head + 1) % extra.size();
      --extra_count;
    }
    has_batch.store(batch.has_value(), std::memory_order_release);
    // A wake-up readies every context that waits for a place, so let there be places for many of them.
    if (wake_producer && first && 2 * Count() <= max_buffered && (!max_buffered_rows || 2 * buffered_rows <= max_buffered_rows))
      *wake_producer |= std::exchange(producer_blocked, false);
    return first;
  }
  // For a consumer that has looked at some batches first. It gets them again, before all others. They take none of the producer's room.
  // They have no place number any more: TakeBatch() leaves `ordinal` as it is. So this is only for a consumer that does not ask for one.
  void GiveBack(std::pmr::vector<Batch> batches) {
    returned = std::move(batches);
    if (!returned.empty()) has_batch.store(true, std::memory_order_release);
  }
  // A grouping that gives out its groups, and a join with a complete build side, hold their memory whether or not the
  // next stage takes rows. The stage before this one calls Hold() once it has got that far. `batches` is what it holds
  // beside its resource, until it calls ReleaseBatches(). What it allocates later does not count.
  void Hold(std::shared_ptr<const BudgetResource> resource, uint64_t batches = 0) {
    held_state = std::move(resource);
    held_at_most = held_state->live();
    held_batches.store(batches, std::memory_order_relaxed);
    holds.store(true, std::memory_order_release);
  }
  void ReleaseBatches() noexcept { held_batches.store(0, std::memory_order_relaxed); }
  // What that stage and those before it hold in this way right now. A plan can have any number of stages, so this looks at
  // 64 of them, and what it does not reach counts as if it were not held.
  uint64_t Held() const noexcept {
    size_t stages = 64;
    return HeldWithin(stages);
  }
  uint64_t HeldWithin(size_t& stages) const noexcept {
    if (!stages) return 0;
    --stages;
    uint64_t bytes = 0;
    if (holds.load(std::memory_order_acquire))
      bytes = std::min(held_state->live(), held_at_most) + held_batches.load(std::memory_order_relaxed);
    for (const auto& channel : below) if (const auto input = channel.lock()) bytes += input->HeldWithin(stages);
    return bytes;
  }
  std::mutex mutex;
  std::condition_variable changed;
  std::optional<Batch> batch;
  uint64_t batch_ordinal = 0;
  std::vector<std::optional<Batch>> extra;
  std::vector<uint64_t> extra_ordinals;
  size_t extra_head = 0, extra_count = 0;
  std::pmr::vector<Batch> returned;
  size_t next_returned = 0;
  std::atomic<bool> has_batch{false};
  std::atomic<bool> caller_waits{false};  // The caller of a stream has asked for rows, and there are none yet.
  size_t max_buffered = 1;
  uint64_t max_buffered_rows = 0, buffered_rows = 0;
  bool ordered_output = true, producer_blocked = false;
  // Set before the first batch if the rows are complete groups already, by the
  // keys of the next stage. It then passes them on.
  std::atomic<bool> keys_once{false};
  // The consumer takes rows in any order and does not read ordinals, so a scan
  // may combine batches. Off unless the consumer says so: a sort places batches
  // by their ordinals and would return combined ones in the wrong order.
  bool accepts_gathered = false;
  // Bitmask of output columns that the consumer can read as dictionary-encoded
  // text. Codes may be build-row or entry numbers, so equal texts can have
  // different codes and must never be compared in place of the texts.
  uint64_t accepts_coded_text = 0;
  // The texts that the consumer only hands on, for the rows that it keeps. Then it takes the numbers of dictionary entries, too, and
  // writes the texts of these rows out. Empty if there are none.
  std::vector<bool> gathers_text;
  // Whether these go to a sort that keeps all of its rows. Then a file can give their numbers, too: each part of it has a dictionary of
  // its own, and that stays for as long as one of its rows does. With a limit, a few rows could keep them all.
  bool sorts_all = false;
  // Set during planning. The consumer never writes out the texts of a whole batch that come as numbers: a sort or a grouping, or a join that
  // hands them on to such a step. Then such a text counts as the number that it is.
  bool keeps_numbers = false;
  // Bitmask of output columns with texts that the consumer does not read,
  // except for whether they are NULL.
  uint64_t counted_text = 0;
  // The ordinal of a batch is the place of its first row among all rows that the stage reads, and the consumer
  // reads it. Only behind a scan or a table.
  bool has_places = false;
  size_t consumer = SIZE_MAX;
  size_t union_above = SIZE_MAX;  // The stage that takes the rows if it is a union whose branches run one after the other. They have no `consumer`.
  std::optional<Table> table;
  // All rows are in `table`, or were until somebody took it.
  std::atomic<bool> complete{false};
  // Fixed before execution; private sink storage is never handed to a caller.
  bool internal_sink = false;
  // Set during planning. Rows can wait here for those before them, also if the query has little memory: all steps hand them on as they
  // come until the caller takes them, or a join that keeps them all.
  bool can_wait = false;
  // The next stage keeps all batches, in the memory of the query `kept_for`. `uncounted` is set for good once a batch
  // comes that does not count against its limit. Then the batches cannot wait here until memory is short, since nothing
  // would show that. OwnIfRoom copies them where that is possible. It counts in `copying` the bytes that contexts copy now.
  bool keeps_rows = false;
  std::atomic<const QueryBudget*> kept_for{nullptr};
  std::atomic<uint64_t> copying{0};
  std::atomic<bool> uncounted{false};
  // That stage sets this with the lock held once memory is short. From then on a batch in here only takes memory.
  bool one_at_a_time = false;
  // Set during planning, if the rows come straight from a table in memory: how many such tables the query has whose rows can stay in the
  // next stages. Copies of them share the memory, see CopiesFit.
  uint32_t kept_tables = 0;
  // The rows become a stored table, which later queries group by its columns: see TextEntries. Null for other results.
  std::shared_ptr<StoredNumbers> stored;
  // Internal set counts materialize one group per distinct input row.
  bool set_counts = false;
  // Set during planning, before any task can release a private output slot.
  uint64_t retained_rows = 0;
  // The same. What a sink needs to work on a half of them, beside a copy.
  uint64_t sink_bytes = 0;
  // Set during planning. The consumer stops after this many rows, and takes them in order.
  uint64_t all_rows = 0;  // How many rows there will be in all, or zero if nobody knows. Set for a sort.
  uint64_t most_rows = 0;  // The same, or more if a filter leaves some out.
  uint64_t wanted_rows = UINT64_MAX;
  // Set before execution. What the consumer needs for a batch beside what a sort leaves for every one.
  uint64_t reader_bytes = 0;
  // Set during planning. All rows from here stay in memory, because they are the result. So reading ahead takes none for longer.
  bool rows_stay = false;
  // Set during planning. Who can end the query before all of these rows are read, if anybody: a limit further up, or a
  // caller that takes the rows as they come.
  enum Stops : uint8_t { kLimit = 1, kCaller = 2 };
  uint8_t may_stop = 0;
  // Set during planning on a channel from a scan to a top-K.
  std::shared_ptr<TopKCutoff> cutoff;
  // Set during planning on a channel from a sort to a window that wants the totals of all rows.
  std::shared_ptr<WindowTotals> totals;
  std::atomic<bool> finished{false}, failed{false};
  std::atomic<bool> source_claimed{false};
  std::atomic<bool> sink_wake{false};
  std::atomic<bool> stopped{false}, limit_reached{false}, input_stopped{false};
  // Set during planning if not every context comes to the stage before this one: how many have joined it so far. It is done
  // when all of these are.
  std::shared_ptr<const std::atomic<size_t>> joined;
  std::shared_ptr<ReaderCounts> reader_counts;  // the same for all branches of a union that run at the same time
  // The channels that the stage before this one reads. Set during planning. This one can live longer than the query.
  std::array<std::weak_ptr<const OutputState>, 2> below;
  std::shared_ptr<const BudgetResource> held_state;
  uint64_t held_at_most = 0;
  std::atomic<uint64_t> held_batches{0};
  std::atomic<bool> holds{false};
};

// When and how far an ordered scan reads ahead, how far a scan divides row groups, how it takes the rows of a source
// of the application, and how far steps divide a batch in memory. A test can change the numbers.
struct ReadAheadLimits {
  // The source rows that contexts may read ahead of a consumer that has not waited for any yet.
  std::atomic<uint64_t> first_rows{4 * 32768};
  // The memory for each context that batches can take which wait for their turn, but all together at most a quarter of the limit.
  // With large row groups, more would be faster but take much more memory.
  std::atomic<uint64_t> ahead_bytes{16 << 20};
  // A query with less memory for each context needs all of it to get by. So it reads ahead only for the caller, and the branches of a
  // union and the parts of a row group wait for each other.
  std::atomic<uint64_t> query_bytes{64 << 20};
  // A row group that several contexts share has parts of 65,536 rows, or smaller ones if each of them still has
  // this many bytes in the file, without compression. With 2 MiB, queries over long strings were as fast but took
  // up to a quarter more CPU time.
  std::atomic<uint64_t> part_bytes{4 << 20};
  // How many rows of a batch in memory a step takes at most. Spillable
  // queries and steps that only copy fixed-width values have their own limits.
  std::atomic<uint64_t> step_rows{32768};
  // If a test sets this, it counts the batches of tables that steps bind themselves, so without the lock of the stage.
  std::atomic<std::atomic<uint64_t>*> bound_by_steps{nullptr};
  // If a test sets this, InvokeDirectScanAgg calls it after observing !scan_eof_ and before reading per-context state.
  std::atomic<void (*)(std::size_t)> on_direct_scan_agg_enter{nullptr};
  // If a test sets this, Pipeline::InvokeBatch calls it after observing an empty upstream channel without the lock and before returning Waiting.
  std::atomic<void (*)(std::size_t)> on_empty_channel_skip{nullptr};
  // How many rows of a source may wait for the steps, about as many as one step takes.
  std::atomic<uint64_t> source_rows{32768};
  // A thread makes the next call of a source itself if the last one took fewer nanoseconds.
  std::atomic<int64_t> quick_call{50'000};
  // And only if other queries are at work. Otherwise a CPU worker waits for each batch and has nothing else to do.
  std::atomic<bool> beside_others{true};
};
ReadAheadLimits& ReadAheadSettings();
// The context of the query that runs on this thread, for a stage that calls it `index`. A branch of a union numbers those that
// come to it by itself, but the runtime has to know which one starts a read.
std::size_t RunningContext(std::size_t index);
// Whether this thread runs a step of a query now. A read that is done runs on another one.
bool RunsAStep();
// For a step that leaves work which any context can do, and wakes nobody since this one comes back and does it itself. Other stages
// come first then, and one of them can stop it, for example because its own rows wait for room. Then the loop over the stages wakes
// the others, see MakePipeline.
void OweWake();
// Whether a step on this thread has called that since somebody last asked.
bool TakeOwedWake();
// What an ordered scan may read ahead, in bytes.
uint64_t MaxReadAhead(size_t contexts, uint64_t limit);
// Whether a query has memory for more than it needs to get by. See ReadAheadLimits::query_bytes.
bool HasPlenty(size_t contexts, uint64_t limit);

// Per execution. The output mutex guards publication and the readers.
struct StoredRows;
struct SharedResult {
  std::shared_ptr<OutputState> output = std::make_shared<OutputState>();
  // The rows if they are on disk. Otherwise `output` has them as a table.
  std::shared_ptr<const StoredRows> stored;
  std::atomic<bool> requested{false};
  // An entry for each reader that has yet to take the rows: the output of its stage, or null if a stage
  // around it has an entry for as long. When a limit has stopped all of these stages, this one stops too.
  std::vector<std::shared_ptr<OutputState>> readers;
  static constexpr uint32_t kReplayRows = 32768;
  // Set during planning, finalized before any reader acquires the table.
  bool coalesce = false;
  // A recursion reads the rows in each round, and only knows tables.
  bool in_memory = false;
  InvokeResult Publish(QueryState& query, InvokeResult result);

 private:
  std::shared_ptr<BudgetResource> resource;
  std::optional<std::pmr::vector<Batch>> packed;
  size_t next = 0, active = 0;
};
// One reader of a shared part, until it takes the rows or is no longer there. The last one frees them.
class SharedReader {
 public:
  SharedReader(std::shared_ptr<SharedResult> part, std::shared_ptr<OutputState> output);
  SharedReader(SharedReader&&) noexcept = default;
  SharedReader& operator=(SharedReader&&) = delete;
  ~SharedReader() { Release(); }
  void Release() noexcept;
  const SharedResult& part() const { return *part_; }

 private:
  std::shared_ptr<SharedResult> part_;
  std::shared_ptr<OutputState> output_;
};
Batch OwnSharedBuffers(const std::shared_ptr<QueryBudget>&, BudgetResource*, Batch, bool copy_all = false);
struct SharedProducer {
  std::shared_ptr<Input> input;
  std::shared_ptr<const BoundPlan> plan;
  std::shared_ptr<SharedResult> result;
};

// Holds finished batches until the batches before them have been published.
// Each context owns `depth` slots, so a later row group cannot take the slot
// of the context producing the next ordinal. A context uses its extra slots to
// run ahead while it waits for its turn, as long as few rows are waiting or its
// next rows follow soon. The pipeline mutex protects all operations.
class OrderedBatches {
 public:
  OrderedBatches(std::size_t contexts, std::size_t depth, std::pmr::memory_resource* resource,
                 bool ordered = true, std::size_t max_empty_ranges = kMaxEmptyRanges)
      : slots_(contexts * depth, resource), ordered_(ordered) {
    // One slot per context is quick to search and must fit the smallest
    // budgets, so only a deeper buffer pays for an index of its slots.
    if (depth > 1)
      ahead_ = std::allocate_shared<Ahead>(std::pmr::polymorphic_allocator<Ahead>(resource),
                                           contexts, slots_.size(), max_empty_ranges, resource);
  }
  static uint64_t StorageBytes(std::size_t capacity, uint64_t cap) {
    WorkingBound total(cap);
    total.Add(capacity, sizeof(Slot));
    return total.bytes();
  }
  bool available(std::size_t slot) const { return !At(slot).reserved; }
  // How many of the first `contexts` slots are free. Each context can fill its own at any time.
  std::size_t FreeFirstSlots(std::size_t contexts) const {
    return static_cast<std::size_t>(std::count_if(slots_.begin(), slots_.begin() + static_cast<std::ptrdiff_t>(contexts), [](const Slot& slot) { return !slot.reserved; }));
  }
  // A slot `context` may fill next, or SIZE_MAX. Its first slot is always
  // eligible. Another one is while fewer than `ahead_rows` rows are waiting.
  std::size_t FreeSlot(std::size_t context, uint64_t ahead_rows) const {
    if (!slots_[context].reserved) return context;
    if (!ahead_ || ahead_->waiting_rows >= ahead_rows) return SIZE_MAX;
    return ExtraSlot(context);
  }
  // A slot for rows that follow soon, or SIZE_MAX. Gives every context one more
  // slot if this one has none left and there is memory for that. All contexts wait meanwhile, so the
  // batches that are there do not move.
  std::size_t SlotAhead(std::size_t context) {
    if (const auto slot = ExtraSlot(context); slot != SIZE_MAX) return slot;
    const auto size = Size();
    if (ahead_->empty_ranges.size() >= ahead_->max_empty_ranges) return SIZE_MAX;
    try {
      auto& order = ahead_->order;
      if (order.capacity() < size + ahead_->contexts)
        order.reserve(std::max(2 * order.capacity(), size + ahead_->contexts));
      ahead_->more.emplace_back(ahead_->contexts);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      return SIZE_MAX;
    }
    return size + context;
  }
  void Reserve(std::size_t slot, uint64_t ordinal, uint64_t extent) {
    auto& reserved = At(slot);
    reserved.reserved = true;
    reserved.ordinal = ordinal;
    reserved.extent = extent;
    ++count_;
  }
  // The batch in this slot gets only the first `extent` rows. The others come in another one.
  void Shorten(std::size_t slot, uint64_t extent) { At(slot).extent = extent; }
  // There is no batch for this slot yet after all.
  void Cancel(std::size_t slot) { Free(slot); }
  // Whether the batch in this slot is ready and cannot go out before the one with this ordinal.
  bool WaitsFor(std::size_t slot, uint64_t ordinal) const { return ordered_ && At(slot).ready && At(slot).ordinal > ordinal; }
  // `bytes` is what the batch takes, for waiting_bytes().
  void Publish(std::size_t slot, std::optional<Batch> batch, uint64_t bytes = 0) {
    auto& target = At(slot);
    if (ahead_ && ordered_ && !batch) {
      const auto ordinal = target.ordinal;
      const auto extent = target.extent;
      if (ordinal == next_) {
        Free(slot);
        next_ += extent;
        AdvanceSkipped();
        return;
      }
      if (ahead_->empty_ranges.size() < ahead_->max_empty_ranges) {
        // An empty or skipped slice needs no batch buffer slot; record only its
        // ordinal range so the slot can be reused immediately for scanning ahead.
        Free(slot);
        ahead_->empty_ranges.push_back({ordinal, extent});
        std::push_heap(ahead_->empty_ranges.begin(), ahead_->empty_ranges.end(), LaterRange);
        return;
      }
      // Once empty_ranges reaches its cap, retain the excess empty result in
      // its reserved slot so ahead contexts wait instead of growing bookkeeping
      // memory while the earliest ordinal can still progress.
    }
    if (ahead_ && batch) ahead_->waiting_rows += batch->num_rows(), ahead_->waiting_bytes += bytes;
    target.batch = std::move(batch);
    target.ready = true;
    if (ahead_) {
      if (ordered_) {
        ahead_->order.push_back({target.ordinal, slot, bytes});
        std::push_heap(ahead_->order.begin(), ahead_->order.end(), Later);
      } else {
        ahead_->order.push_back({0, slot, bytes});
      }
    }
  }
  bool front_ready() const { return Front() != SIZE_MAX; }
  uint64_t waiting_bytes() const { return ahead_ ? ahead_->waiting_bytes : 0; }
  uint64_t waiting_rows() const { return ahead_ ? ahead_->waiting_rows : 0; }
  bool ordered() const { return ordered_; }
  uint64_t next() const { return next_; }
  // The rows from next() on went out without a slot.
  void Advance(uint64_t extent) {
    next_ += extent;
    if (ahead_) AdvanceSkipped();
  }
  std::size_t count() const { return count_; }
  bool empty() const { return count_ == 0 && (!ahead_ || ahead_->empty_ranges.empty()); }
  bool full(std::size_t additional = 0) const { return count_ + additional >= Size(); }
  std::optional<Batch>& DirectSlot(std::size_t context) { return slots_[context].batch; }
  uint64_t& DirectOrdinal(std::size_t context) { return slots_[context].ordinal; }
  std::optional<Batch> Take(uint64_t* ordinal = nullptr) {
    const auto front = Front();
    if (front == SIZE_MAX) return {};
    auto& slot = At(front);
    if (ordinal) *ordinal = slot.ordinal;
    auto batch = std::move(slot.batch);
    if (ahead_) {
      if (ordered_) std::pop_heap(ahead_->order.begin(), ahead_->order.end(), Later);
      ahead_->waiting_bytes -= ahead_->order.back().bytes;
      ahead_->order.pop_back();
      if (batch) ahead_->waiting_rows -= batch->num_rows();
    }
    next_ += slot.extent;
    Free(front);
    if (ahead_ && ordered_) AdvanceSkipped();
    return batch;
  }
 private:
  static constexpr std::size_t kMaxEmptyRanges = 65536;
  // A context that collects a large row group can have thousands of batches here. So the search begins where the last
  // one ended, or at a slot before that which is free again.
  std::size_t ExtraSlot(std::size_t context) const {
    if (ahead_->empty_ranges.size() >= ahead_->max_empty_ranges) return SIZE_MAX;
    auto& slot = ahead_->search[context];
    while (slot < Size() && At(slot).reserved) slot += ahead_->contexts;
    return slot < Size() ? slot : SIZE_MAX;
  }
  void Free(std::size_t slot) {
    At(slot) = {};
    --count_;
    if (!ahead_ || slot < ahead_->contexts) return;
    auto& search = ahead_->search[slot % ahead_->contexts];
    search = std::min(search, slot);
  }
  struct Slot {
    std::optional<Batch> batch;
    uint64_t ordinal = 0, extent = 0;
    bool reserved = false, ready = false;
  };
  // Ordered: a heap of ready slots, earliest ordinal first. Unordered: the ready slots.
  struct Entry { uint64_t ordinal; std::size_t slot; uint64_t bytes; };
  struct EmptyRange { uint64_t ordinal, extent; };
  static bool Later(const Entry& a, const Entry& b) { return a.ordinal > b.ordinal; }
  static bool LaterRange(const EmptyRange& a, const EmptyRange& b) { return a.ordinal > b.ordinal; }
  void AdvanceSkipped() {
    auto& ranges = ahead_->empty_ranges;
    while (!ranges.empty() && ranges.front().ordinal == next_) {
      next_ += ranges.front().extent;
      std::pop_heap(ranges.begin(), ranges.end(), LaterRange);
      ranges.pop_back();
    }
  }
  // What a buffer with more than one slot per context keeps besides its slots.
  struct Ahead {
    Ahead(std::size_t contexts, std::size_t slots, std::size_t max_empty, std::pmr::memory_resource* resource)
        : order(resource), empty_ranges(resource), contexts(contexts), max_empty_ranges(max_empty), more(resource),
          search(contexts, resource) {
      order.reserve(slots);
      for (std::size_t i = 0; i < contexts; ++i) search[i] = i + contexts;
    }
    std::pmr::vector<Entry> order;
    std::pmr::vector<EmptyRange> empty_ranges;
    uint64_t waiting_rows = 0, waiting_bytes = 0;  // Of batches that wait to be published.
    std::size_t contexts;
    std::size_t max_empty_ranges;
    std::pmr::vector<std::pmr::vector<Slot>> more;  // One slot for each context, as often as SlotAhead needs.
    std::pmr::vector<std::size_t> search;  // For each context: all its slots before this one are reserved, but for the first.
  };
  std::size_t Size() const { return slots_.size() + (ahead_ ? ahead_->more.size() * ahead_->contexts : 0); }
  const Slot& At(std::size_t slot) const {
    if (slot < slots_.size()) return slots_[slot];
    slot -= slots_.size();
    return ahead_->more[slot / ahead_->contexts][slot % ahead_->contexts];
  }
  Slot& At(std::size_t slot) { return const_cast<Slot&>(std::as_const(*this).At(slot)); }
  // The slot to publish next, or SIZE_MAX.
  std::size_t Front() const {
    if (!ahead_) {
      for (std::size_t i = 0; i < slots_.size(); ++i)
        if (slots_[i].ready && (!ordered_ || slots_[i].ordinal == next_)) return i;
      return SIZE_MAX;
    }
    const auto& order = ahead_->order;
    if (order.empty()) return SIZE_MAX;
    const auto& front = ordered_ ? order.front() : order.back();
    return !ordered_ || (front.ordinal == next_ && At(front.slot).ready) ? front.slot : SIZE_MAX;
  }
  std::pmr::vector<Slot> slots_;
  std::shared_ptr<Ahead> ahead_;
  bool ordered_;
  std::size_t count_ = 0;
  uint64_t next_ = 0;
};

struct PreparedPipeline {
  Invocation invoke;
  uint64_t reservation;
  // Admit only context zero until shared initialization wakes its peers.
  bool serial_start = false;
  std::function<void()> cancel_sources;
};
// A build side is read in order only if no row group has more rows than this. While one
// context reads its group, those with later ones can hold back about 32,768 rows each and
// then have to wait. Up to 131,072 rows a group the order can pay for that; with 1,048,576
// it made joins ten times as slow. A test can lower it.
std::atomic<uint64_t>& OrderedBuildGroupRows();
// Whether the last step of the plan gives only columns of its input, for all rows or the first ones, in the same order.
bool PassesOn(const BoundPlan& plan);
// Whether the plan gives the columns of `schema` as they are.
bool IsIdentityProjection(const BoundPlan& plan, const Schema& schema);
PreparedPipeline MakePipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
    std::shared_ptr<OutputState> output, bool collect, std::size_t contexts, uint64_t limit,
    std::span<const SharedProducer> producers = {}, const StageChoices& choices = {}, bool round = false);
Invocation MakeSortPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
    std::shared_ptr<OutputState> output, bool collect, std::size_t contexts = 1);
}  // namespace quixote::detail
