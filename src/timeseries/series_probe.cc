// SPDX-License-Identifier: MIT
#include "series_probe.h"
#include <algorithm>

namespace quixote::detail {
SeriesProbe::SeriesProbe(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
                         const JoinPlan& plan, SeriesColumns right, size_t contexts, SeriesStepRows steps)
    : resource_(std::move(resource)), budget_(std::move(budget)), plan_(plan),
      probe_rows_(std::max<size_t>(1, steps.probe)), spill_early_(steps.spill), arrived_(resource_.get()), locals_(contexts, resource_.get()),
      window_(contexts * 2, resource_.get()) {
  index_.emplace(resource_, plan.right.plan->schema, std::move(right), std::max<size_t>(1, steps.build));
}

InvokeResult SeriesProbe::Invoke(QueryState& query, size_t context, OutputState& left, OutputState& right,
                                 OutputState& output, std::atomic<bool>& built) {
  // In this order: a spill also sets `built`, but later.
  const bool ready = built.load(std::memory_order_acquire);
  if (!ready && left_first_ && !left_first_->Look(query, left)) return InvokeResult::Waiting;
  if (spilled_.load(std::memory_order_acquire)) return spill_->Invoke(query, context, left, right, output, built);
  if (!ready) return Build(query, right, output, built);
  return Probe(query, context, left, output);
}

// Runs a task of the phase at hand, or takes more rows if the index does not have all of them yet.
InvokeResult SeriesProbe::Build(QueryState& query, OutputState& right, OutputState& output, std::atomic<bool>& built) {
  auto available = available_.load(std::memory_order_relaxed);
  do {
    if (!available) {
      const auto* pieces = left_first_ ? left_first_->pieces() : nullptr;
      return pieces ? Sift(*pieces, query, right, output, built) : Collect(query, right, output, built);
    }
  } while (!available_.compare_exchange_weak(available, available - 1, std::memory_order_acquire, std::memory_order_relaxed));
  {
    ProfileScope phase(output.op, "SeriesJoin.Build", ProfilePhase::Build);
    if (preparing_) Prepare(available - 1);
    else TryIndex([&] { index_->RunTask(available - 1, [&] { return query.IsTerminal() || failed_; }); });
  }
  if (remaining_.fetch_sub(1, std::memory_order_acq_rel) != 1) return InvokeResult::Ready;
  return Advance(query, output, built);
}

bool SeriesProbe::ShortOfMemory() const {
  auto& state = *budget_->state();
  // The results take up to an eighth of the memory, see AsofJoin::Prepared. All contexts can be at work at once, and the steps
  // around this one need something too.
  return spill_early_ || state.StaysShort([&] {
    const auto eighth = state.limit / 8;
    return state.Available() < eighth + std::max(eighth, std::min<uint64_t>(eighth, 1 << 20) + locals_.size() * LocalBytes());
  });
}

template <class Work>
void SeriesProbe::TryIndex(Work&& work) {
  try {
    work();
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit || !CanSpill()) throw;
    failed_ = true;
  }
}

// Leaves the join to a SeriesSpill, if there is one. Only a context that has the index to itself comes here.
bool SeriesProbe::Spill(QueryState& query, bool ordered) {
  auto spill = MakeSpill(ordered);
  if (!spill) return false;
  for (const auto& batch : index_->batches()) spill->Add(0, batch);
  for (auto& [place, batch] : arrived_)
    if (batch) spill->Add(place, std::move(*batch));
  arrived_.clear();
  index_.reset();
  spill_ = std::move(spill);
  spilled_.store(true, std::memory_order_release);
  query.Wake();
  return true;
}

bool SeriesProbe::AppendArrived(QueryState& query) {
  std::ranges::sort(arrived_, {}, [](const auto& batch) { return batch.first; });
  for (auto& [place, batch] : arrived_) {
    TryIndex([&] { index_->Append(budget_, *batch); });
    if (!failed_) batch.reset();  // The index may have made a wider copy.
    if ((failed_ || ShortOfMemory()) && Spill(query, true)) return false;
  }
  arrived_.clear();
  return true;
}

// Several contexts take rows and leave out those that no left row takes. The last one to come back gives the others to the index.
InvokeResult SeriesProbe::Sift(const PieceFilter& pieces, QueryState& query, OutputState& right, OutputState& output, std::atomic<bool>& built) {
  bool wake = false, any = false, last = false, finished = false;
  {
    ProfileScope phase(output.op, "SeriesJoin.Build", ProfilePhase::Build);
    while (!last) {
      std::optional<Batch> batch;
      uint64_t place = 0;
      {
        std::lock_guard in(right.mutex);
        if (sifted_) break;
        if (!enough_) batch = right.TakeBatch(&wake, &place);
        finished = !batch && !enough_ && right.finished;
        if (batch) {
          if (right.ordered_output) place = taken_;
          ++taken_, ++out_;
        } else {
          last = sifted_ = !out_ && (finished || enough_);
          break;
        }
      }
      any = true;
      bool full = false;
      try {
        if (auto some = pieces.Select(budget_, resource_, plan_.right.plan->schema, plan_.right_keys, plan_.asof->right_time, *batch)) batch = std::move(some);
      } catch (const EngineError& error) {
        // The batch stays as it is.
        if (error.code() != ErrorCode::ResourceLimit) throw;
        full = true;
      }
      full = CanSpill() && (full || ShortOfMemory());
      if (output.op) output.op->BuildInput(batch->num_rows());
      std::lock_guard in(right.mutex);
      if (batch->num_rows()) arrived_.emplace_back(place, std::move(*batch));
      --out_;
      enough_ |= full;
    }
    if (last && !finished) {
      std::ranges::sort(arrived_, {}, [](const auto& batch) { return batch.first; });
      if (Spill(query, right.ordered_output)) return InvokeResult::Ready;
    }
    if (last && !AppendArrived(query)) return InvokeResult::Ready;
  }
  if (last) return Advance(query, output, built);
  if (wake) query.Wake();
  return any ? InvokeResult::Ready : InvokeResult::Waiting;
}

// One context at a time takes rows. The index gets them in their order, at the end if they do not come in it.
InvokeResult SeriesProbe::Collect(QueryState& query, OutputState& right, OutputState& output, std::atomic<bool>& built) {
  // Whoever clears the flag has the index to itself. After an error it stays cleared, because the index
  // may then be incomplete, and other contexts can still come here before the query ends.
  if (!collecting_.exchange(false, std::memory_order_acquire)) return InvokeResult::Waiting;
  bool wake = false, finished = false, any = false;
  {
    ProfileScope phase(output.op, "SeriesJoin.Build", ProfilePhase::Build);
    for (;;) {
      std::optional<Batch> batch;
      uint64_t place = 0;
      {
        std::lock_guard in(right.mutex);
        batch = right.TakeBatch(&wake, &place);
        finished = !batch && right.finished;
      }
      if (!batch) break;
      any = true;
      if (output.op) output.op->BuildInput(batch->num_rows());
      if (right.ordered_output) TryIndex([&] { index_->Append(budget_, *batch); });
      if (!right.ordered_output || failed_) arrived_.emplace_back(place, std::move(*batch));
      if ((failed_ || ShortOfMemory()) && Spill(query, right.ordered_output)) return InvokeResult::Ready;
    }
    if (finished && !AppendArrived(query)) return InvokeResult::Ready;
  }
  if (finished) return Advance(query, output, built);
  collecting_.store(true, std::memory_order_release);
  if (wake) query.Wake();
  return any ? InvokeResult::Ready : InvokeResult::Waiting;
}

// Starts the next phase. Only the context that finished the last one comes here.
InvokeResult SeriesProbe::Advance(QueryState& query, OutputState& output, std::atomic<bool>& built) {
  size_t tasks = 0;
  {
    ProfileScope phase(output.op, "SeriesJoin.Build", ProfilePhase::Build);
    if (!preparing_ && !failed_) TryIndex([&] { tasks = index_->NextPhase([&] { return query.IsTerminal(); }); });
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    // All right rows are there, and in their order.
    if (!tasks && !preparing_ && (failed_ || ShortOfMemory()) && Spill(query, true)) return InvokeResult::Ready;
    if (!tasks && !preparing_) {
      preparing_ = true;
      tasks = PrepareTasks();
    }
    if (!tasks) Prepared();
  }
  remaining_.store(tasks, std::memory_order_relaxed);
  available_.store(tasks, std::memory_order_release);
  if (!tasks) built.store(true, std::memory_order_release);
  query.Wake();
  return InvokeResult::Ready;
}

InvokeResult SeriesProbe::Probe(QueryState& query, size_t context, OutputState& left, OutputState& output) {
  std::unique_lock lock(mutex_);
  if (!index_) return InvokeResult::Finished;
  auto& local = locals_[context];
  if (!local) local = MakeLocal();
  bool wake = Publish(output), consumed = false;
  const auto leave = [&](InvokeResult result) {
    lock.unlock();
    if (wake || consumed) query.Wake();
    return result;
  };
  // The window holds each range from the first that is not published to the last that a context took.
  if (local->left ? window_[local->ordinal % window_.size()].batch.has_value() : assigned_ - published_ == window_.size()) {
    waiting_ = true;
    return leave(InvokeResult::OutputBlocked);
  }
  while (!local->left && !current_) {
    bool finished;
    {
      std::lock_guard in(left.mutex);
      current_ = left.TakeBatch(&consumed);
      finished = left.finished;
    }
    if (!current_) return leave(finished && assigned_ == published_ ? Finish(output) : InvokeResult::Waiting);
    if (output.op) output.op->ProbeInput(current_->num_rows());
    position_ = 0;
    if (!current_->num_rows()) current_.reset();
  }
  if (!local->left) {
    local->left = current_;
    local->begin = position_;
    local->count = std::min<uint64_t>(probe_rows_, current_->num_rows() - position_);
    local->ordinal = assigned_++;
    position_ += local->count;
    if (position_ == current_->num_rows()) current_.reset();
  }
  lock.unlock();
  if (wake || consumed) query.Wake();

  Result result;
  {
    ProfileScope phase(output.op, "SeriesJoin.Probe", ProfilePhase::Probe);
    result.batch = Compute({*local->left, local->begin, local->count}, *local, query);
    const auto rows = result.batch->num_rows();
    if (output.op) phase.rows = rows;
    local->begin += rows;
    local->count -= rows;
    result.last = !local->count;
  }
  if (result.last) local->left.reset();

  lock.lock();
  window_[local->ordinal % window_.size()] = std::move(result);
  wake = Publish(output);
  // Whoever publishes the last range lets a context see that there is nothing left to do.
  if (!current_ && assigned_ == published_) wake = true;
  consumed = false;
  return leave(InvokeResult::Ready);
}

// Called with the lock held. Hands on the results that are next in order, as far as there is room.
// Returns whether contexts that wait for a place in the window should look again.
bool SeriesProbe::Publish(OutputState& output) {
  bool any = false;
  std::lock_guard out(output.mutex);
  while (published_ != assigned_) {
    auto& [batch, last] = window_[published_ % window_.size()];
    if (!batch) break;
    if (output.Full()) {
      output.BlockProducer();
      break;
    }
    output.CountOutput(batch->num_rows());
    output.PushBatch(std::move(*batch));
    batch.reset();
    output.Notify();
    any = true;
    // Otherwise the context that has the rest of the range goes on with it.
    if (last) ++published_;
  }
  return any && std::exchange(waiting_, false);
}

// Called with the lock held, when every range is published.
InvokeResult SeriesProbe::Finish(OutputState& output) {
  index_.reset();
  locals_.clear();
  Release();
  // Not before: freeing rows can run host code or the cancel hook of a query, and the hook of this one
  // takes the lock.
  std::lock_guard out(output.mutex);
  output.finished = true;
  output.Notify();
  return InvokeResult::Finished;
}

Invocation RunSeriesProbe(MakeSeriesProbe make, std::shared_ptr<OutputState> left, std::shared_ptr<OutputState> right,
                          std::shared_ptr<OutputState> output, std::shared_ptr<std::atomic<bool>> built, std::shared_ptr<LeftFirst> left_first) {
  struct Lazy {
    std::once_flag init;
    std::shared_ptr<SeriesProbe> state;
  };
  return [=, make = std::move(make), lazy = std::make_shared<Lazy>()](QueryState& query, size_t context) {
    std::call_once(lazy->init, [&] {
      lazy->state = make(std::make_shared<BudgetResource>(query.budget()), query.budget());
      lazy->state->BeginWith(left_first);
    });
    return lazy->state->Invoke(query, context, *left, *right, *output, *built);
  };
}
}  // namespace quixote::detail
