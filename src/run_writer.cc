// SPDX-License-Identifier: MIT
#include "run_writer.h"

#include <algorithm>
#include <cstring>
#include <optional>
#include <utility>

#include "profile.h"

namespace quixote::detail {

RunWriter::RunWriter(std::pmr::memory_resource* resource, Sort sort, std::size_t contexts)
    : sort_(std::move(sort)), workers_(resource), given_back_(resource) {
  workers_.reserve(contexts);
  for (std::size_t i = 0; i < contexts; ++i) workers_.emplace_back(resource);
  given_back_.reserve(contexts);
}

void RunWriter::Begin(std::shared_ptr<SpillFile> file, uint64_t begin, uint64_t end, uint64_t stretch, std::size_t contexts) {
  std::lock_guard lock(mutex_);
  file_ = std::move(file);
  next_ = begin, end_ = end, stretch_ = stretch;
  allowed_ = std::min(contexts, workers_.size());
  working_.store(true, std::memory_order_release);
}

std::pair<RunIndex, uint64_t> RunWriter::End(std::pmr::memory_resource* resource) {
  RunIndex index(resource);
  std::size_t blocks = 0, bytes = 0, writers = 0;
  uint64_t largest = 1;
  for (const auto& worker : workers_) {
    blocks += worker.index.size(), bytes += worker.index.key_bytes(), writers += worker.index.size() > 0;
    largest = std::max(largest, worker.largest);
  }
  index.Reserve(blocks, bytes);
  // Each context has written its blocks in their order, unless it went on with what another one gave back.
  std::pmr::vector<std::pair<uint64_t, std::pair<uint32_t, uint32_t>>> order(resource);
  order.reserve(blocks);
  for (uint32_t w = 0; w < workers_.size(); ++w)
    for (uint32_t block = 0; block < workers_[w].rows.size(); ++block) order.push_back({workers_[w].rows[block], {w, block}});
  std::sort(order.begin(), order.end());
  for (const auto& [row, at] : order) index.Append(workers_[at.first].index, at.second);
  // A merge must be able to give the disk back once it has read the run.
  file_.reset();
  for (auto& worker : workers_) {
    worker.index = RunIndex(resource);
    std::pmr::vector<uint64_t>(resource).swap(worker.rows);
    worker.largest = 0;
  }
  if (writers > 1) Shared().fetch_add(1, std::memory_order_relaxed);
  return {std::move(index), largest};
}

std::atomic<uint64_t>& RunWriter::Shared() {
  static constinit std::atomic<uint64_t> count{0};
  return count;
}

// With the lock held. Whether there is something left to write.
bool RunWriter::Take(Worker& worker) {
  if (!given_back_.empty()) {
    worker.stretch = given_back_.back();
    given_back_.pop_back();
  } else if (next_ < end_) {
    worker.stretch = {next_, next_ + std::min(stretch_, end_ - next_)};
    next_ = worker.stretch.end;
  } else {
    return false;
  }
  return true;
}

// Copies the next rows of the stretch and has them written. The stretch moves on once they are.
void RunWriter::WriteNext(QueryState& query, Worker& worker, std::size_t context) {
  const auto row = worker.stretch.begin;
  auto count = sort_.count(row, worker.stretch.end - row);
  std::optional<Batch> batch;
  for (; count > 1 && !batch; ) {
    try {
      batch.emplace(sort_.copy(row, count));
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      count /= 2;
    }
  }
  if (!batch) batch.emplace(sort_.borrow(row)), count = 1;
  worker.index.MakeRoom();
  worker.rows.reserve(worker.rows.size() + 1 > worker.rows.capacity() ? std::max<std::size_t>(16, 2 * worker.rows.capacity()) : 0);
  KeyBytes::Made key;
  const auto columns = Columns(*batch);
  sort_.keys.Make(columns, 0, key);
  uint64_t place = 0;
  if (sort_.places) std::memcpy(&place, columns.back().values.data() + columns.back().offset * sizeof(place), sizeof(place));
  std::span<const std::byte> bytes;
  try {
    bytes = SpillWriter::Encode(*batch, sort_.budget, worker.bytes);
    batch.reset();
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit || !worker.alone) throw;
    // Nobody else writes now, so the block can go to the file in short pieces.
    worker.bytes = {};
  }
  query.StartIO(context, [this, &worker, batch = std::move(batch), bytes, key, place, row, count] {
    uint64_t offset, size = bytes.size();
    if (batch) {
      offset = file_->size();
      SpillWriter::Write(*file_, *batch, sort_.budget);
      size = file_->size() - offset;
    } else {
      offset = SpillWriter::WriteEncoded(*file_, bytes, count, sort_.budget);
    }
    worker.index.Add(offset, count, key, place);
    worker.rows.push_back(row);
    worker.largest = std::max(worker.largest, size);
    worker.stretch.begin = row + count;
  });
}

InvokeResult RunWriter::Step(QueryState& query, std::size_t context) {
  if (context >= workers_.size()) return InvokeResult::Waiting;
  auto& worker = workers_[context];
  bool wake = false, works = false;
  std::exception_ptr error;
  if (worker.refused) worker.bytes = {};
  {
    std::lock_guard lock(mutex_);
    if (!working()) return InvokeResult::Waiting;
    if (worker.refused) {
      const auto refused = std::exchange(worker.refused, nullptr);
      if (worker.alone) error = refused;
      worker.active = false;
      --active_;
      allowed_ = std::max<std::size_t>(1, std::min(allowed_, active_));
      given_back_.push_back(std::exchange(worker.stretch, {}));
      wake = true;
    } else if (worker.active || active_ < allowed_) {
      works = worker.stretch.begin < worker.stretch.end || Take(worker);
      if (works != worker.active) works ? ++active_ : --active_;
      worker.active = works;
      if (!works && !active_ && given_back_.empty() && next_ == end_) {
        working_.store(false, std::memory_order_release);
        wake = true;
      }
    }
    worker.alone = works && active_ == 1 && allowed_ == 1;
  }
  if (!works) worker.bytes = {};
  if (wake) query.Wake();
  if (error) std::rethrow_exception(error);
  if (!works) return InvokeResult::Waiting;
  ProfileScope phase(sort_.profile, "Sort.SpillRun");
  try {
    WriteNext(query, worker, context);
  } catch (const EngineError& e) {
    if (e.code() != ErrorCode::ResourceLimit) throw;
    worker.refused = std::current_exception();
  }
  return InvokeResult::Ready;
}
}  // namespace quixote::detail
