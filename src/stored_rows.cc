// SPDX-License-Identifier: MIT
#include "stored_rows.h"

#include <algorithm>
#include <atomic>
#include <deque>
#include <optional>

#include "nested.h"
#include "profile.h"
#include "runtime.h"

namespace quixote::detail {
namespace {
uint64_t RangeBytes(const Batch& batch, uint64_t first, uint64_t rows) {
  uint64_t bytes = 0;
  for (size_t c = 0; c < Columns(batch).size(); ++c)
    bytes += ColumnRangeBytes(batch.schema().fields[c].type, Columns(batch)[c], first, rows);
  return bytes;
}

uint64_t HeaderBytes(std::span<const Column> columns) {
  uint64_t bytes = columns.size_bytes();
  for (const auto& column : columns)
    if (column.children) bytes += HeaderBytes(column.children->columns);
  return bytes;
}
// What a batch takes besides its values. If it has only a few rows, that is most of it.
uint64_t HeaderBytes(const Batch& batch) { return sizeof(Batch) + HeaderBytes(Columns(batch)); }

bool Charged(const Batch& batch, const QueryBudget& budget) {
  return std::ranges::all_of(Columns(batch), [&](const Column& column) { return column.ChargedTo(budget); });
}

Batch Slice(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, const Batch& batch, uint64_t first,
            uint64_t rows) {
  if (!first && rows == batch.num_rows()) return batch;
  const auto source = Columns(batch);
  std::pmr::vector<Column> columns(source.begin(), source.end(), resource);
  for (auto& column : columns) column.offset += first;
  return MakeSinkBatch(budget, batch.schema(), rows, columns);
}

class RowStore {
 public:
  RowStore(std::shared_ptr<OutputState> from, std::shared_ptr<SharedResult> part, Schema schema, size_t contexts)
      : from_(std::move(from)), part_(std::move(part)), schema_(std::move(schema)), contexts_(contexts) {}

  InvokeResult Invoke(QueryState& query, size_t index) {
    // With enough memory the rows can wait in the channel until it is full. So the steps of a thread do not take
    // turns for each batch. But a batch that does not count yet is copied at once, or nobody sees that memory is short.
    if (collecting_.load(std::memory_order_acquire) && !from_->uncounted && !Short(*query.budget()->state())) {
      std::lock_guard from_lock(from_->mutex);
      if (!from_->Full() && !from_->producer_blocked && !from_->finished) return InvokeResult::Waiting;
    }
    std::optional<Batch> copied;  // freed after the lock, since that can run code of the host
    std::unique_lock lock(mutex_, std::try_to_lock);
    if (!lock) {
      // The context in there may have looked for rows before this one added some. If it is still there after this, it
      // looks again.
      missed_.exchange(true, std::memory_order_acq_rel);
      if (!lock.try_lock()) return InvokeResult::Waiting;
    }
    const auto result = Take(query, index, copied);
    lock.unlock();
    return missed_.exchange(false, std::memory_order_acq_rel) && result == InvokeResult::Waiting ? InvokeResult::Ready : result;
  }

 private:
  static constexpr uint64_t kFrameBytes = 1 << 20, kFrameRows = 32768, kReaderBytes = 512 << 10;

  // Called with mutex_ held.
  InvokeResult Take(QueryState& query, size_t index, std::optional<Batch>& copied) {
    if (done_) return InvokeResult::Waiting;
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    ProfileScope scope(part_->output->op);
    const auto budget = query.budget();
    // This can fail for want of memory. Then another context can still come here before the query has ended.
    if (!batches_) {
      if (!resource_) resource_ = std::make_shared<BudgetResource>(budget);
      batches_.emplace(resource_.get());
      Reserve(budget);
    }
    const uint64_t frame_bytes = std::min<uint64_t>(kFrameBytes, budget->state()->limit / 32);
    bool wake_producer = false, took = false;
    // Once rows go to disk, only take as much as the next write needs. The rows of a large batch stay in memory until all
    // of them are written, so what comes in with each write would add up.
    const auto enough = [&] { return waiting_bytes_ >= (writing_ ? 2 : 1) * frame_bytes; };
    while (!eof_ && !((writing_ || (to_disk_ && !no_room_)) && enough())) {
      if (!source_) {
        std::lock_guard from_lock(from_->mutex);
        source_ = from_->TakeBatch(&wake_producer);
        if (!source_) eof_ = from_->finished;
      }
      if (eof_) collecting_.store(false, std::memory_order_release);
      if (!source_) break;
      took = true;
      if (source_->num_rows()) {
        auto piece = OwnPiece(budget, frame_bytes);
        const auto rows = piece.num_rows(), bytes = RangeBytes(piece, 0, rows) + HeaderBytes(piece);
        batches_->push_back(std::move(piece));
        // Not before, since this can fail for want of memory, too. Then these rows are still to be taken.
        source_row_ += rows;
        waiting_bytes_ += bytes;
      }
      if (source_row_ == source_->num_rows()) {
        copied.swap(source_);
        source_row_ = 0;
      }
      // It is of no use to write a few rows if others have taken the memory.
      if (!to_disk_ && Short(*budget->state()) && waiting_bytes_ > budget->state()->Available() / 4) {
        to_disk_ = true;
        collecting_.store(false, std::memory_order_release);
        std::lock_guard from_lock(from_->mutex);
        from_->one_at_a_time = true;
      }
      if (copied && !Charged(*copied, *budget)) break;
      copied.reset();
    }
    if (wake_producer) query.Wake();
    if (to_disk_ && !no_room_ && !writing_ && !batches_->empty() && (eof_ || waiting_bytes_ >= frame_bytes)) {
      StartWrite(query, index, frame_bytes);
      return InvokeResult::Ready;
    }
    if (eof_ && !writing_ && (!to_disk_ || no_room_ || batches_->empty())) {
      Finish(budget);
      return InvokeResult::Finished;
    }
    return took ? InvokeResult::Ready : InvokeResult::Waiting;
  }

  // Whether the readers could need the memory that is left now. A step that can go to disk itself, such as a sort, works
  // with a small part of the limit. But it needs one or two megabytes in any case, and each thread holds some batches.
  // Rows on disk take many times as long to read. So as long as there is more, they stay in memory.
  bool Short(BudgetState& memory) const {
    return memory.StaysShort([&] { return memory.Available() < std::max(memory.limit / 8, (contexts_ + 4) * kReaderBytes); });
  }

  // The next rows of `source_`, in memory that this query is charged for. A stream, a function or a table of the
  // host gives columns that it is not, and nobody else may hold them. They are copied, a part of them at a time,
  // since such a batch can be larger than the limit.
  Batch OwnPiece(const std::shared_ptr<QueryBudget>& budget, uint64_t frame_bytes) {
    auto rows = source_->num_rows() - source_row_;
    if (Charged(*source_, *budget)) return *source_;
    const auto most = std::max(frame_bytes, budget->state()->Available() / 8);
    while (rows > 1 && RangeBytes(*source_, source_row_, rows) > most) rows /= 2;
    for (;; rows -= rows / 2) {
      try {
        return OwnSharedBuffers(budget, resource_.get(), Slice(budget, resource_.get(), *source_, source_row_, rows));
      } catch (const EngineError& error) {
        // The copy needs some memory for each row besides, which counts for narrow ones.
        if (error.code() != ErrorCode::ResourceLimit || rows == 1) throw;
      }
    }
  }

  // Writing a frame needs some memory, just when there is little of it.
  void Reserve(const std::shared_ptr<QueryBudget>& budget) {
    try {
      reserve_ = MutableBuffer::Allocate(budget, std::min<uint64_t>(256 << 10, budget->state()->limit / 64));
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
  }

  // Writes the first rows, about as many as fit into a frame. The batches stay until they are on disk.
  void StartWrite(QueryState& query, size_t index, uint64_t frame_bytes) {
    const auto budget = query.budget();
    writing_ = true;
    query.StartIO(index, [this, &query, budget, frame_bytes] {
      reserve_ = {};
      if (!stored_)
        if (auto file = SpillFile::TryCreate(budget->state()->ledger))
          stored_ = std::make_shared<StoredRows>(resource_, std::move(*file));
      const bool room = stored_ && WriteRows(budget, frame_bytes);
      Reserve(budget);
      {
        std::lock_guard lock(mutex_);
        no_room_ = !room;
        writing_ = false;
      }
      query.Wake();
    });
  }

  // False if the disk has no more room.
  bool WriteRows(const std::shared_ptr<QueryBudget>& budget, uint64_t frame_bytes) {
    auto& file = stored_->file;
    const auto begin = file.size(), first_row = file.rows();
    bool room = true;
    uint64_t memory = 0;
    while (room && file.size() - begin < frame_bytes) {
      std::optional<Batch> frame;
      uint64_t bytes = 0;
      {
        std::lock_guard lock(mutex_);
        if (batches_->empty()) break;
        const auto& batch = batches_->front();
        auto rows = std::min(kFrameRows, batch.num_rows() - first_);
        while (rows > 1 && (bytes = RangeBytes(batch, first_, rows)) > frame_bytes) rows /= 2;
        bytes = RangeBytes(batch, first_, rows);
        frame = Slice(budget, resource_.get(), batch, first_, rows);
      }
      room = SpillWriter::TryWrite(file, *frame, budget);
      if (!room) break;
      memory += bytes + HeaderBytes(*frame);
      std::optional<Batch> written;  // freed after the lock
      std::lock_guard lock(mutex_);
      first_ += frame->num_rows();
      if (first_ == batches_->front().num_rows()) {
        bytes += HeaderBytes(batches_->front());
        written = std::move(batches_->front());
        batches_->pop_front();
        first_ = 0;
      }
      waiting_bytes_ -= std::min(waiting_bytes_, bytes);
    }
    if (file.size() > begin) stored_->pieces.push_back({begin, file.size() - begin, first_row, memory});
    return room;
  }

  // If there is no memory for this, another context can come here before the query has ended, and has to find everything as it was. So
  // all of that memory comes first.
  void Finish(const std::shared_ptr<QueryBudget>& budget) {
    reserve_ = {};
    std::pmr::vector<Batch> rest(resource_.get());
    rest.reserve(batches_->size());
    for (const auto& batch : *batches_)
      rest.push_back(rest.empty() && first_ ? Slice(budget, resource_.get(), batch, first_, batch.num_rows() - first_) : batch);
    {
      std::lock_guard lock(part_->output->mutex);
      if (stored_) {
        stored_->rest_first.reserve(rest.size());
        auto row = stored_->file.rows();
        for (const auto& batch : rest) {
          stored_->rest_first.push_back(row);
          row += batch.num_rows();
        }
        stored_->rest = std::move(rest);
        stored_->readers = std::max<size_t>(1, part_->readers.size());
        part_->stored = std::move(stored_);
      } else {
        part_->output->table = MakeTable(schema_, resource_, std::move(rest));
      }
    }
    batches_.reset();
    first_ = 0;
    done_ = true;
  }

  std::mutex mutex_;
  const std::shared_ptr<OutputState> from_;
  const std::shared_ptr<SharedResult> part_;
  const Schema schema_;
  const size_t contexts_;
  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<StoredRows> stored_;            // once a row goes to disk
  std::optional<std::pmr::deque<Batch>> batches_;  // the rows that are not there
  uint64_t first_ = 0;                             // of the first batch that is not on disk
  uint64_t waiting_bytes_ = 0;                     // of the rows in `batches_` that are not on disk, with headers
  std::optional<Batch> source_;                    // the last batch, until all of its rows are in `batches_`
  uint64_t source_row_ = 0;                        // the first one that is not
  MutableBuffer reserve_;
  std::atomic<bool> collecting_{true};  // until rows go to disk or all of them are here
  std::atomic<bool> missed_{false};     // whether a context has found the lock taken
  bool eof_ = false, to_disk_ = false, writing_ = false, no_room_ = false, done_ = false;
};

class State final : public ScanState {
 public:
  State(const Schema& schema, std::shared_ptr<const StoredRows> rows, std::shared_ptr<QueryBudget> budget,
        const ScanProjection& projection, size_t contexts)
      : schema_(schema), rows_(std::move(rows)), budget_(std::move(budget)), resource_(budget_),
        outputs_(projection.outputs), first_(projection.filtering ? projection.filters : projection.outputs) {
    // Each context holds the piece that it works on. With little memory, fewer of them read. All readers can be at work at the
    // same time, and then a context holds a piece for each. It needs as much again for what it makes of the rows, and more if
    // the piece is small: a grouping takes about 64 KiB for the first text.
    constexpr uint64_t kLeastWork = 128 << 10;
    uint64_t largest = 1;
    for (const auto& piece : rows_->pieces) largest = std::max({largest, piece.bytes, piece.memory});
    const auto free = budget_->state()->Available();
    const auto readers = std::clamp<uint64_t>(std::min(free / 4 / largest, free / rows_->readers / (largest + std::max(largest, kLeastWork))), 1, contexts);
    contexts_.reserve(readers);
    while (contexts_.size() < readers) contexts_.push_back(std::make_unique<Context>(&resource_));
  }

  ScanResult Next(QueryState& query, size_t index, uint64_t max_rows, ScanWork&) override {
    if (index >= contexts_.size()) return {ScanStatus::Finished, {}, 0, 0};
    auto& c = *contexts_[index];
    c.in_use = true;
    if (stopped_) return {ScanStatus::Finished, {}, 0, 0};
    if (c.frame == c.frames.size()) {
      // These columns keep the last frame alive, and this scan lives as long as the query.
      c.first.clear();
      c.outputs.clear();
      c.frames.clear();
      c.frame = 0;
      if (c.reader.offset() == c.end) {
        const auto piece = next_.fetch_add(1, std::memory_order_relaxed);
        const auto on_disk = rows_->pieces.size();
        if (piece >= on_disk + rows_->rest.size()) {
          // No other context looks at the rows after its own end.
          if (ended_.fetch_add(1, std::memory_order_acq_rel) + 1 == contexts_.size()) rows_.reset();
          return {ScanStatus::Finished, {}, 0, 0};
        }
        if (piece >= on_disk) {
          c.frames.push_back(rows_->rest[piece - on_disk]);
          c.row = rows_->rest_first[piece - on_disk];
        } else {
          const auto& next = rows_->pieces[piece];
          c.reader = SpillReader(next.offset);
          c.end = next.offset + next.bytes;
          c.row = next.first_row;
        }
      }
      if (c.frames.empty()) {
        // With little memory it reads fewer frames than are left, but at least one.
        c.reading = true;
        query.StartIO(index, [this, &c] {
          c.reader.Next(rows_->file, schema_, budget_, c.end - c.reader.offset(), c.frames);
          c.reading = false;
          if (stopped_) Free();
        });
        return {ScanStatus::Waiting, {}, 0, 0};
      }
    }
    const auto& batch = c.frames[c.frame];
    const auto count = std::min(max_rows, batch.num_rows() - c.begin);
    const auto take = [&](const std::vector<size_t>& from, std::vector<Column>& to) {
      to.clear();
      for (const auto column : from) {
        to.push_back(Columns(batch)[column]);
        to.back().offset += c.begin;
      }
    };
    take(first_, c.first);
    take(outputs_, c.outputs);
    const auto row = c.row;
    c.row += count;
    c.begin += count;
    if (c.begin == batch.num_rows()) {
      c.begin = 0;
      ++c.frame;
    }
    return {ScanStatus::Ready, c.first, count, row};
  }

  // A LIMIT can end the stage before its contexts have come to the end of the rows. Then they do not come back here.
  void RequestCancel() noexcept override {
    stopped_ = true;
    Free();
  }
  void Leave(size_t index) noexcept override {
    if (index >= contexts_.size()) return;
    contexts_[index]->in_use = false;
    if (stopped_) Free();
  }

  std::optional<std::span<const Column>> BorrowOutput(size_t index, uint32_t) override { return contexts_[index]->outputs; }
  ScanOutput Hydrate(size_t index, uint32_t rows, std::span<const uint32_t> selection) override {
    return {contexts_[index]->outputs, selection.size() == rows};
  }

 private:
  struct alignas(64) Context {
    explicit Context(std::pmr::memory_resource* r) : frames(r) {}
    SpillReader reader;
    uint64_t end = 0;                // of its piece in the file
    std::pmr::vector<Batch> frames;  // that it has read
    size_t frame = 0;                // where it is: the frame, and the row in it
    uint64_t begin = 0;
    uint64_t row = 0;  // the same row, counted from the first one of all
    std::vector<Column> first, outputs;
    // Whether the stage looks at these rows, and whether a read fills the frames. Free() is called after either ends.
    std::atomic<bool> in_use{false}, reading{false};
  };
  // Frees what the contexts hold that are not at work, and the rows after the last one. One that is comes here later.
  void Free() noexcept {
    std::lock_guard lock(free_mutex_);
    bool all = true;
    for (const auto& c : contexts_) {
      if (c->in_use || c->reading) {
        all = false;
        continue;
      }
      c->first.clear();
      c->outputs.clear();
      c->frames.clear();
      c->reader = {};
    }
    if (all) rows_.reset();
  }
  const Schema& schema_;  // the plan's, which outlives the scan
  std::shared_ptr<const StoredRows> rows_;
  const std::shared_ptr<QueryBudget> budget_;
  BudgetResource resource_;
  const std::vector<size_t> outputs_;
  const std::vector<size_t> first_;  // the columns that Next returns: the filter's, or the outputs without one
  std::atomic<size_t> next_{0}, ended_{0};
  std::atomic<bool> stopped_{false};
  std::mutex free_mutex_;
  std::vector<std::unique_ptr<Context>> contexts_;
};

class Plan final : public ScanPlan {
 public:
  Plan(Schema schema, std::shared_ptr<const StoredRows> rows) : schema_(std::move(schema)), rows_(std::move(rows)) {}
  const Schema& schema() const override { return schema_; }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, size_t contexts,
                                  std::span<const ScanKeyFilter>) const override {
    // The plan lives as long as the query. The scan lets go of the rows at their end.
    return std::make_unique<State>(schema_, std::move(rows_), std::move(budget), projection, contexts);
  }

 private:
  const Schema schema_;
  mutable std::shared_ptr<const StoredRows> rows_;  // until it opens, once
};
}  // namespace

Invocation StoreRows(std::shared_ptr<OutputState> from, std::shared_ptr<SharedResult> part, Schema schema, size_t contexts) {
  auto store = std::make_shared<RowStore>(std::move(from), std::move(part), std::move(schema), contexts);
  return [store = std::move(store)](QueryState& query, size_t index) { return store->Invoke(query, index); };
}

Batch OwnIfRoom(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, Batch batch, OutputState& output) {
  if (Charged(batch, *budget)) return batch;
  struct Share {
    Share(std::atomic<uint64_t>& a, uint64_t b) : all(a), bytes(b), before(a.fetch_add(b, std::memory_order_relaxed)) {}
    ~Share() { all.fetch_sub(bytes, std::memory_order_relaxed); }
    std::atomic<uint64_t>& all;
    const uint64_t bytes, before;
  } const share(output.copying, RangeBytes(batch, 0, batch.num_rows()));
  if (share.before + share.bytes <= budget->state()->Available() / 2) {
    try {
      return OwnSharedBuffers(budget, resource, batch);
    } catch (const EngineError& error) {
      // The copy needs more than the rows, and others can have taken the memory meanwhile.
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
  }
  output.uncounted = true;
  return batch;
}

std::shared_ptr<ScanPlan> ScanStoredRows(Schema schema, std::shared_ptr<const StoredRows> rows) {
  return std::make_shared<Plan>(std::move(schema), std::move(rows));
}
}  // namespace quixote::detail
