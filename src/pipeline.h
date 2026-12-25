// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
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
#include "quixote/query.h"

namespace quixote::detail {
struct JoinPlan;
struct SetPlan;
struct IteratePlan;
struct SourceReplay;
struct OutputState;
struct SharedResult;
size_t SetCountBatchRows(const GroupState& groups, size_t begin, size_t count, uint64_t byte_target);
struct Input {
  // The rows that a round of a recursion reads, before there are any, and how many a planner expects.
  explicit Input(Schema value, std::optional<double> rows = {}) : schema(std::move(value)), expected_rows(rows) {}
  explicit Input(Table value) : schema(value.schema()), table(std::move(value)) {}
  explicit Input(std::shared_ptr<BatchSource> value) : schema(value->schema()), source(std::move(value)) {}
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
  bool ClaimSource() { return Claim(*source); }
  Schema schema;
  std::optional<double> expected_rows;
  std::optional<Table> table;
  std::shared_ptr<BatchSource> source;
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
struct OutputState {
  QueryProfiler* profiler = nullptr;
  ProfileSlot* op = nullptr;
  ProfileSlot* scan_op = nullptr;
  ProfileSlot* filter_op = nullptr;
  void CountOutput(uint64_t rows) { if (op) op->Output(rows); }
  void Fail() noexcept;
  void Notify() noexcept {
    if (internal_sink) has_batch.store(batch.has_value(), std::memory_order_release);
    sink_wake = true;
    if (!internal_sink) changed.notify_all();
  }
  // The channel mutex protects batch and extra. Only consumers using TakeBatch
  // enable max_buffered > 1, and all buffered batches retain their working charge.
  size_t Count() const noexcept { return size_t(batch.has_value()) + extra_count; }
  bool Full() const noexcept {
    if (!batch) return false;
    return Count() >= max_buffered || (max_buffered_rows && buffered_rows >= max_buffered_rows);
  }
  InvokeResult BlockProducer() noexcept {
    producer_blocked = true;
    return InvokeResult::OutputBlocked;
  }
  void PushBatch(Batch value, uint64_t ordinal = 0) {
    buffered_rows += value.num_rows();
    if (!batch) {
      batch.emplace(std::move(value));
      batch_ordinal = ordinal;
      return;
    }
    if (extra.empty()) {
      const auto cap = max_buffered > 1 ? max_buffered - 1 : 1;
      extra.resize(cap);
      extra_ordinals.resize(cap);
    }
    const auto slot = (extra_head + extra_count) % extra.size();
    extra[slot].emplace(std::move(value));
    extra_ordinals[slot] = ordinal;
    ++extra_count;
  }
  std::optional<Batch> TakeBatch(bool* wake_producer = nullptr, uint64_t* ordinal = nullptr) {
    std::optional<Batch> first;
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
    if (wake_producer && first) *wake_producer |= std::exchange(producer_blocked, false);
    return first;
  }
  std::mutex mutex;
  std::condition_variable changed;
  std::optional<Batch> batch;
  uint64_t batch_ordinal = 0;
  std::vector<std::optional<Batch>> extra;
  std::vector<uint64_t> extra_ordinals;
  size_t extra_head = 0, extra_count = 0;
  std::atomic<bool> has_batch{false};
  size_t max_buffered = 1;
  // Whether the stage makes rows, or hands on those of another one, and so holds some batches. All such stages of the
  // query share `making`: how many there are, and what the contexts that make rows take together if there is little
  // memory. Set before the query runs.
  bool holds_rows = false;
  struct Making {
    size_t steps = 1;
    std::atomic<uint64_t> bytes{0};
    std::atomic<bool> waiting{false};  // Somebody waits for these bytes to become fewer.
  };
  std::shared_ptr<Making> making = std::make_shared<Making>();
  // The part of this stage in `making->bytes`. Adds `change`, which can be a negative number, and returns the new sum.
  uint64_t Reserve(uint64_t change) {
    reserved_.fetch_add(change);
    const auto sum = making->bytes.fetch_add(change) + change;
    if (retired_.load()) GiveBack();
    return sum;
  }
  // The stage has ended or been stopped. What a context still sets after that does not stay.
  void Retire() {
    retired_ = true;
    GiveBack();
  }
  uint64_t max_buffered_rows = 0, buffered_rows = 0;
  bool ordered_output = true, producer_blocked = false;
  // Set before the first batch if the rows are complete groups already, by the
  // keys of the next stage. It then passes them on.
  std::atomic<bool> keys_once{false};
  // The consumer takes rows in any order and does not read ordinals, so a scan
  // may combine batches. Off unless the consumer says so: a sort places batches
  // by their ordinals and would return combined ones in the wrong order.
  bool accepts_gathered = false;
  size_t consumer = SIZE_MAX;
  std::optional<Table> table;
  // Fixed before execution; private sink storage is never handed to a caller.
  bool internal_sink = false;
  // Internal set counts materialize one group per distinct input row.
  bool set_counts = false;
  // Set during planning, before any task can release a private output slot.
  uint64_t retained_rows = 0;
  std::optional<SinkProducerBound> producer_bound;
  // Set during planning on a channel from a scan to a top-K.
  std::shared_ptr<TopKCutoff> cutoff;
  std::atomic<bool> finished{false}, failed{false};
  std::atomic<bool> source_claimed{false};
  std::atomic<bool> sink_wake{false};
  std::atomic<bool> stopped{false}, limit_reached{false};

 private:
  void GiveBack() { making->bytes.fetch_sub(reserved_.exchange(0)); }
  std::atomic<uint64_t> reserved_{0};
  std::atomic<bool> retired_{false};
};

// Per execution. The output mutex guards publication and the readers.
struct SharedResult {
  std::shared_ptr<OutputState> output = std::make_shared<OutputState>();
  std::atomic<bool> requested{false};
  // An entry for each reader that has yet to take the rows: the output of its stage, or null if a stage
  // around it has an entry for as long. When a limit has stopped all of these stages, this one stops too.
  std::vector<std::shared_ptr<OutputState>> readers;
  static constexpr uint32_t kReplayRows = 32768;
  // Set during planning, finalized before any reader acquires the table.
  bool coalesce = false;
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
// run ahead while it waits for its turn, as long as few rows are waiting. The
// pipeline mutex protects all operations.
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
  bool available(std::size_t slot) const { return !slots_[slot].reserved; }
  // A slot `context` may fill next, or SIZE_MAX. Its first slot is always
  // eligible. Another one is while fewer than `ahead_rows` rows are waiting.
  std::size_t FreeSlot(std::size_t context, uint64_t ahead_rows) const {
    if (!slots_[context].reserved) return context;
    if (!ahead_ || ahead_->waiting_rows >= ahead_rows ||
        ahead_->empty_ranges.size() >= ahead_->max_empty_ranges) return SIZE_MAX;
    for (auto slot = context + ahead_->contexts; slot < slots_.size(); slot += ahead_->contexts)
      if (!slots_[slot].reserved) return slot;
    return SIZE_MAX;
  }
  void Reserve(std::size_t slot, uint64_t ordinal, uint64_t extent) {
    slots_[slot].reserved = true;
    slots_[slot].ordinal = ordinal;
    slots_[slot].extent = extent;
    ++count_;
  }
  void Publish(std::size_t slot, std::optional<Batch> batch) {
    if (ahead_ && ordered_ && !batch) {
      const auto ordinal = slots_[slot].ordinal;
      const auto extent = slots_[slot].extent;
      if (ordinal == next_) {
        slots_[slot] = {};
        --count_;
        next_ += extent;
        AdvanceSkipped();
        return;
      }
      if (ahead_->empty_ranges.size() < ahead_->max_empty_ranges) {
        // An empty or skipped slice needs no batch buffer slot; record only its
        // ordinal range so the slot can be reused immediately for scanning ahead.
        slots_[slot] = {};
        --count_;
        ahead_->empty_ranges.push_back({ordinal, extent});
        std::push_heap(ahead_->empty_ranges.begin(), ahead_->empty_ranges.end(), LaterRange);
        return;
      }
      // Once empty_ranges reaches its cap, retain the excess empty result in
      // its reserved slot so ahead contexts wait instead of growing bookkeeping
      // memory while the earliest ordinal can still progress.
    }
    if (ahead_ && batch) ahead_->waiting_rows += batch->num_rows();
    slots_[slot].batch = std::move(batch);
    slots_[slot].ready = true;
    if (ahead_) {
      if (ordered_) {
        ahead_->order.push_back({slots_[slot].ordinal, slot});
        std::push_heap(ahead_->order.begin(), ahead_->order.end(), Later);
      } else {
        ahead_->order.push_back({0, slot});
      }
    }
  }
  bool front_ready() const { return Front() != SIZE_MAX; }
  bool ordered() const { return ordered_; }
  uint64_t next() const { return next_; }
  // The rows from next() on went out without a slot.
  void Advance(uint64_t extent) {
    next_ += extent;
    if (ahead_) AdvanceSkipped();
  }
  bool empty() const { return count_ == 0 && (!ahead_ || ahead_->empty_ranges.empty()); }
  bool full(std::size_t additional = 0) const { return count_ + additional >= slots_.size(); }
  std::optional<Batch>& DirectSlot(std::size_t context) { return slots_[context].batch; }
  uint64_t& DirectOrdinal(std::size_t context) { return slots_[context].ordinal; }
  std::optional<Batch> Take(uint64_t* ordinal = nullptr) {
    const auto front = Front();
    if (front == SIZE_MAX) return {};
    auto& slot = slots_[front];
    if (ordinal) *ordinal = slot.ordinal;
    auto batch = std::move(slot.batch);
    if (ahead_) {
      if (ordered_) std::pop_heap(ahead_->order.begin(), ahead_->order.end(), Later);
      ahead_->order.pop_back();
      if (batch) ahead_->waiting_rows -= batch->num_rows();
    }
    next_ += slot.extent;
    slot = {};
    --count_;
    if (ahead_ && ordered_) AdvanceSkipped();
    return batch;
  }
 private:
  static constexpr std::size_t kMaxEmptyRanges = 65536;
  struct Slot {
    std::optional<Batch> batch;
    uint64_t ordinal = 0, extent = 0;
    bool reserved = false, ready = false;
  };
  // Ordered: a heap of ready slots, earliest ordinal first. Unordered: the ready slots.
  struct Entry { uint64_t ordinal; std::size_t slot; };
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
        : order(resource), empty_ranges(resource), contexts(contexts), max_empty_ranges(max_empty) {
      order.reserve(slots);
    }
    std::pmr::vector<Entry> order;
    std::pmr::vector<EmptyRange> empty_ranges;
    uint64_t waiting_rows = 0;  // Rows in batches that wait to be published.
    std::size_t contexts;
    std::size_t max_empty_ranges;
  };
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
    return !ordered_ || (front.ordinal == next_ && slots_[front.slot].ready) ? front.slot : SIZE_MAX;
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
PreparedPipeline MakePipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
    std::shared_ptr<OutputState> output, bool collect, std::size_t contexts, uint64_t limit,
    std::span<const SharedProducer> producers = {}, bool spill_enabled = false, bool round = false);
Invocation MakeSortPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
    std::shared_ptr<OutputState> output, bool collect, std::size_t contexts = 1);
}  // namespace quixote::detail
