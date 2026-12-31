// SPDX-License-Identifier: MIT
#include "restored_order.h"

#include <algorithm>
#include <cassert>
#include <string>
#include <utility>

#include "nested.h"
#include "sort.h"

namespace quixote::detail {
namespace {
// More would leave a merge with frames of a few rows.
constexpr size_t kMostRuns = 256;
// How many runs a file takes: a part of those that there are, and at least so many. So a thousand times as many runs need only a
// few times as many files.
constexpr size_t kFileShare = 16, kFileRuns = 8;

Schema WithNumber(Schema schema) {
  std::string name = "__row";
  while (std::ranges::find(schema.fields, name, &Field::name) != schema.fields.end()) name += '_';
  schema.fields.push_back({std::move(name), Type::Int64, false});
  return schema;
}

int64_t NumberOf(const Batch& batch, uint64_t row) {
  const auto& numbers = Columns(batch).back();
  return reinterpret_cast<const int64_t*>(numbers.values.data())[numbers.offset + row];
}
[[maybe_unused]] bool Grows(const Batch& batch) {
  for (uint64_t row = 1; row < batch.num_rows(); ++row)
    if (NumberOf(batch, row) < NumberOf(batch, row - 1)) return false;
  return true;
}
}  // namespace

int64_t RestoredOrder::Run::Number() const { return NumberOf(*head, row); }

RestoredOrder::RestoredOrder(const std::shared_ptr<BudgetResource>& resource, const std::shared_ptr<QueryBudget>& budget,
                             const Schema& schema, uint64_t wanted, size_t contexts)
    : resource_(resource), budget_(budget), schema_(schema), numbered_(WithNumber(schema)), wanted_(wanted),
      frame_bytes_(std::clamp<uint64_t>(budget->state()->limit / 2 / kMostRuns, 4 << 10, 256 << 10)),
      frame_overhead_(1024 + 64 * numbered_.fields.size()), batch_bytes_(std::min<uint64_t>(budget->state()->limit / 16 / contexts, 1 << 20)), runs_(resource.get()), heap_(resource.get()) {
  rows_->internal_sink = true;
  for (size_t c = 0; c < numbered_.fields.size(); ++c) {
    const auto& type = numbered_.fields[c].type;
    if (type.is_nested() || type.has_byte_offsets()) varying_.push_back(c);
    else fixed_bytes_ += 1 + (ValueBitWidth(type) + 7) / 8;
  }
}

uint64_t RestoredOrder::Bytes(const Batch& batch) const {
  uint64_t bytes = 0;
  for (size_t c = 0; c < numbered_.fields.size(); ++c)
    bytes += ColumnRangeBytes(numbered_.fields[c].type, Columns(batch)[c], 0, batch.num_rows());
  return bytes;
}

uint64_t RestoredOrder::RowBytes(const Batch& batch, uint64_t row) const {
  uint64_t bytes = fixed_bytes_;
  for (const auto c : varying_) bytes += ColumnRangeBytes(numbered_.fields[c].type, Columns(batch)[c], row, 1);
  return bytes;
}

void RestoredOrder::Write(Run& run, const Batch& batch, uint64_t rows) {
  if (!run.file) {
    auto& file = files_[run.number % 2];
    if (!file || file_runs_[run.number % 2]++ >= std::max(kFileRuns, runs_.size() / kFileShare)) {
      file = std::make_shared<SpillFile>(resource_->ledger());
      file_runs_[run.number % 2] = 1;
    }
    run.file = file;
    run.begin = file->size();
  }
  const auto step = std::clamp<uint64_t>(batch.num_rows() * frame_bytes_ / Bytes(batch), 1, rows);
  for (uint64_t begin = 0; begin < rows; begin += step) {
    std::pmr::vector<Column> columns(Columns(batch).begin(), Columns(batch).end(), resource_.get());
    for (auto& column : columns) column.offset += begin;
    const auto start = run.file->size();
    SpillWriter::Write(*run.file, MakeSinkBatch(budget_, numbered_, std::min(step, rows - begin), columns), budget_);
    largest_frame_ = std::max(largest_frame_, run.file->size() - start);
  }
  run.end = run.file->size();
}

void RestoredOrder::Keep(const Batch& batch, uint64_t number) {
  auto& open = open_[number % 2];
  if (open == SIZE_MAX || runs_[open].number != number) {
    open = runs_.size();
    runs_.emplace_back(number, resource_.get());
  }
  auto& run = runs_[open];
  // A limit takes the first rows of the merge, so no run gives more than that.
  if (run.rows >= wanted_ || NumberOf(batch, 0) > last_number()) return;
  const auto rows = std::min(batch.num_rows(), wanted_ - run.rows);
  run.rows += rows;
  // The merge relies on this.
  assert(run.last <= NumberOf(batch, 0) && Grows(batch));
  run.last = NumberOf(batch, rows - 1);
  if (!on_disk_) {
    held_ += Bytes(batch);
    // The step before needs its memory for the next partitions.
    auto& state = *budget_->state();
    on_disk_ = state.StaysShort([&] { return held_ > state.limit / 8 || state.Available() < state.limit / 4; });
    if (!on_disk_) run.batches.push_back(MakeSinkBatch(budget_, numbered_, rows, Columns(batch)));
    else for (auto& kept : runs_) {
      for (const auto& one : kept.batches) Write(kept, one, one.num_rows());
      std::pmr::vector<Batch>(resource_.get()).swap(kept.batches);
    }
  }
  if (on_disk_) Write(run, batch, rows);
  if (run.rows == wanted_) last_number_ = std::min(last_number(), run.last);
}

bool RestoredOrder::Advance(Run& run) {
  run.head.reset();
  run.row = 0;
  if (run.next < run.batches.size()) run.head.emplace(run.batches[run.next++]);
  else if (const auto begin = run.reader.offset(); begin < run.end) try {
    run.head = run.reader.Next(*run.file, numbered_, budget_);
  } catch (...) {
    run.reader = SpillReader(begin);
    throw;
  }
  return run.head.has_value();
}

bool RestoredOrder::Open(std::span<Run> runs) {
  heap_.clear();
  due_.reset();
  for (auto& run : runs) {
    run.head.reset();
    run.next = 0;
    run.reader = SpillReader(run.begin);
  }
  try {
    for (uint32_t i = 0; i < runs.size(); ++i)
      if (Advance(runs[i])) heap_.push_back(i);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit || runs.size() <= 2) throw;
    for (auto& run : runs) run.head.reset();
    return false;
  }
  const auto later = [&](uint32_t a, uint32_t b) { return std::pair(runs[a].Number(), a) > std::pair(runs[b].Number(), b); };
  std::make_heap(heap_.begin(), heap_.end(), later);
  return true;
}

std::optional<Batch> RestoredOrder::Merge(QueryState& query, std::span<Run> runs, const Schema& schema) {
  const auto later = [&](uint32_t a, uint32_t b) { return std::pair(runs[a].Number(), a) > std::pair(runs[b].Number(), b); };
  const auto advance = [&](uint32_t at) {
    if (!Advance(runs[at])) return;
    heap_.push_back(at);
    std::push_heap(heap_.begin(), heap_.end(), later);
  };
  if (given_ >= wanted_) return {};
  if (due_) {
    advance(*due_);
    due_.reset();
  }
  if (heap_.empty()) return {};
  // The heads that rows come from. Those that have ended stay until the rows are copied.
  std::pmr::vector<Batch> batches(resource_.get());
  std::pmr::vector<SortRow> rows(resource_.get());
  std::pmr::vector<size_t> places(runs.size(), SIZE_MAX, resource_.get());
  // The next batches of the runs must not take the memory that the copy of the rows needs.
  const auto most = std::min(batch_bytes_, budget_->state()->Available() / 4);
  auto reserve = MutableBuffer::Allocate(budget_, most + frame_overhead_);
  uint64_t bytes = 0;
  while (!heap_.empty() && rows.size() < 32768 && given_ < wanted_) {
    if (rows.size() % 1024 == 0 && query.IsTerminal()) return {};
    const auto at = heap_.front();
    auto& run = runs[at];
    bytes += RowBytes(*run.head, run.row) + sizeof(SortRow);
    if (bytes > most && !rows.empty()) break;
    std::pop_heap(heap_.begin(), heap_.end(), later);
    heap_.pop_back();
    if (places[at] == SIZE_MAX) {
      places[at] = batches.size();
      batches.push_back(*run.head);
    }
    rows.push_back({places[at], run.row});
    if (&schema == &schema_) ++given_;
    if (++run.row < run.head->num_rows()) {
      heap_.push_back(at);
      std::push_heap(heap_.begin(), heap_.end(), later);
      continue;
    }
    places[at] = SIZE_MAX;
    try {
      advance(at);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      // There can be memory once these rows are out.
      due_ = at;
      break;
    }
  }
  reserve = {};
  return MaterializeRows(budget_, resource_.get(), schema, batches, rows, true);
}

void RestoredOrder::Reduce(QueryState& query) {
  // Other steps can hold most of the memory.
  const auto room = std::min(budget_->state()->limit / 2, budget_->state()->Available() / 4 * 3);
  auto most = std::clamp<size_t>(room / (largest_frame_ + frame_overhead_), 2, kMostRuns);
  while (!query.IsTerminal()) {
    if (runs_.size() <= most) {
      if (Open(runs_)) return;
      most = std::max<size_t>(runs_.size() / 2, 2);
      continue;
    }
    // Neighbors, so that rows with the same number stay in their order. Only as many as are too many have to be written again.
    std::pmr::vector<Run> larger(resource_.get());
    files_ = {};
    auto excess = runs_.size() - most;
    for (size_t begin = 0; begin < runs_.size() && !query.IsTerminal();) {
      if (!excess || begin + 1 == runs_.size()) {
        larger.push_back(std::move(runs_[begin++]));
        continue;
      }
      const auto group = std::span(runs_).subspan(begin, std::min({most, runs_.size() - begin, excess + 1}));
      if (!Open(group)) {
        most = std::max<size_t>(group.size() / 2, 2);
        continue;
      }
      auto& run = larger.emplace_back(0, resource_.get());
      while (const auto batch = Merge(query, group, numbered_)) Write(run, *batch, batch->num_rows());
      for (auto& done : group) done = Run(done.number, resource_.get());
      begin += group.size();
      excess -= group.size() - 1;
    }
    runs_.swap(larger);
  }
}

InvokeResult RestoredOrder::Invoke(QueryState& query, size_t index, OutputState& output) {
  if (query.IsTerminal()) return InvokeResult::Cancelled;
  if (merging_) {
    if (index) return InvokeResult::Waiting;
    if (next_ || ended_) {
      std::lock_guard lock(output.mutex);
      if (output.failed) return InvokeResult::Cancelled;
      if (next_) {
        if (output.Full()) return output.BlockProducer();
        output.PushBatch(std::move(*next_));
        next_.reset();
      } else output.finished = true;
      output.Notify();
      return ended_ ? InvokeResult::Finished : InvokeResult::Ready;
    }
    query.StartIO(0, [this, &query] {
      if (!std::exchange(opened_, true)) Reduce(query);
      next_ = Merge(query, runs_, schema_);
      ended_ = !next_;
      query.Wake();
    });
    return InvokeResult::Ready;
  }
  std::unique_lock lock(mutex_);
  if (keeping_ || merging_) return InvokeResult::Waiting;
  bool wake = false, ended = false;
  uint64_t run = 0;
  std::optional<Batch> batch;
  {
    std::lock_guard rows_lock(rows_->mutex);
    batch = rows_->TakeBatch(&wake, &run);
    ended = !batch && rows_->finished;
  }
  if (!batch) {
    if (!ended) return InvokeResult::Waiting;
    merging_ = true;
    query.Wake();
    return InvokeResult::Ready;
  }
  keeping_ = true;
  lock.unlock();
  if (wake) query.Wake();
  query.StartIO(index, [this, &query, run, batch = std::move(*batch)] {
    Keep(batch, run);
    {
      std::lock_guard done(mutex_);
      keeping_ = false;
    }
    query.Wake();
  });
  return InvokeResult::Ready;
}
}  // namespace quixote::detail
