// SPDX-License-Identifier: MIT
#include "series_probe.h"

namespace quixote::detail {
SeriesProbe::SeriesProbe(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
                         const JoinPlan& plan, SeriesColumns right, size_t contexts, SeriesStepRows steps)
    : resource_(std::move(resource)), budget_(std::move(budget)), plan_(plan),
      probe_rows_(std::max<size_t>(1, steps.probe)), locals_(contexts, resource_.get()),
      window_(contexts * 2, resource_.get()) {
  index_.emplace(resource_, plan.right.plan->schema, std::move(right), std::max<size_t>(1, steps.build));
}

InvokeResult SeriesProbe::Invoke(QueryState& query, size_t context, OutputState& left, OutputState& right,
                                 OutputState& output, std::atomic<bool>& built) {
  if (!built.load(std::memory_order_acquire)) return Build(query, right, output, built);
  return Probe(query, context, left, output);
}

InvokeResult SeriesProbe::Build(QueryState& query, OutputState& right, OutputState& output, std::atomic<bool>& built) {
  std::unique_lock lock(mutex_, std::try_to_lock);
  if (!lock || built || advancing_) return InvokeResult::Waiting;
  ProfileScope phase(output.op, "SeriesJoin.Build", ProfilePhase::Build);
  if (!tasks_) {
    // One context at a time takes rows, so that the index gets them in their order.
    bool wake = false, finished = false, any = false;
    for (;;) {
      std::optional<Batch> batch;
      {
        std::lock_guard in(right.mutex);
        batch = right.TakeBatch(&wake);
        finished = !batch && right.finished;
      }
      if (!batch) break;
      any = true;
      if (output.op) output.op->Input(batch->num_rows());
      index_->Append(budget_, std::move(*batch));
    }
    if (!finished) {
      lock.unlock();
      if (wake) query.Wake();
      return any ? InvokeResult::Ready : InvokeResult::Waiting;
    }
    return Advance(query, lock, built);
  }
  if (next_task_ == tasks_) return InvokeResult::Waiting;
  const auto task = next_task_++;
  lock.unlock();
  if (preparing_) Prepare(task);
  else index_->RunTask(task, [&] { return query.IsTerminal(); });
  lock.lock();
  if (++finished_tasks_ == tasks_) return Advance(query, lock, built);
  return InvokeResult::Ready;
}

// Starts the next phase of the index. Other contexts must not wait for the lock during the work that
// one thread has to do in between.
InvokeResult SeriesProbe::Advance(QueryState& query, std::unique_lock<std::mutex>& lock, std::atomic<bool>& built) {
  advancing_ = true;
  lock.unlock();
  auto tasks = preparing_ ? 0 : index_->NextPhase([&] { return query.IsTerminal(); });
  if (!tasks && !preparing_) {
    tasks = PrepareTasks();
    preparing_ = true;
  }
  if (query.IsTerminal()) return InvokeResult::Cancelled;
  lock.lock();
  tasks_ = tasks;
  next_task_ = finished_tasks_ = 0;
  advancing_ = false;
  if (!tasks) built.store(true, std::memory_order_release);
  lock.unlock();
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
  if (assigned_ - published_ == window_.size()) {
    waiting_ = true;
    return leave(InvokeResult::OutputBlocked);
  }
  if (!current_) {
    bool finished;
    {
      std::lock_guard in(left.mutex);
      current_ = left.TakeBatch(&consumed);
      finished = !current_ && left.finished;
    }
    position_ = 0;
    if (current_ && output.op) output.op->ProbeInput(current_->num_rows());
    if (current_ && !current_->num_rows()) current_.reset();
    if (!current_ && finished && assigned_ == published_) return leave(Finish(output));
    if (!current_) return leave(consumed ? InvokeResult::Ready : InvokeResult::Waiting);
  }
  std::optional<Batch> batch = current_;
  const Range range{*batch, position_, size_t(std::min<uint64_t>(probe_rows_, current_->num_rows() - position_))};
  const auto ordinal = assigned_++;
  position_ += range.count;
  if (position_ == current_->num_rows()) current_.reset();
  lock.unlock();
  if (wake || consumed) query.Wake();

  std::optional<Batch> result;
  {
    ProfileScope phase(output.op, "SeriesJoin.Probe", ProfilePhase::Probe);
    if (output.op) phase.rows = range.count;
    result = Compute(range, *local, query);
  }
  batch.reset();

  lock.lock();
  window_[ordinal % window_.size()] = std::move(result);
  wake = Publish(output);
  // Whoever publishes the last range lets a context see that there is nothing left to do.
  if (!current_ && assigned_ == published_) wake = true;
  consumed = false;
  return leave(InvokeResult::Ready);
}

// Called with the lock held. Hands on the results that are next in order, as far as there is room.
// Returns whether contexts that wait for a place in the window should look again.
bool SeriesProbe::Publish(OutputState& output) {
  const auto before = published_;
  std::lock_guard out(output.mutex);
  while (published_ != assigned_) {
    auto& batch = window_[published_ % window_.size()];
    if (!batch) break;
    if (output.Full()) {
      output.BlockProducer();
      break;
    }
    output.CountOutput(batch->num_rows());
    output.PushBatch(std::move(*batch));
    batch.reset();
    output.Notify();
    ++published_;
  }
  return published_ != before && std::exchange(waiting_, false);
}

// Called with the lock held, when every range is published.
InvokeResult SeriesProbe::Finish(OutputState& output) {
  index_.reset();
  locals_.clear();
  // Not before: freeing rows can run host code or the cancel hook of a query, and the hook of this one
  // takes the lock.
  std::lock_guard out(output.mutex);
  output.finished = true;
  output.Notify();
  return InvokeResult::Finished;
}

Invocation RunSeriesProbe(MakeSeriesProbe make, std::shared_ptr<OutputState> left, std::shared_ptr<OutputState> right,
                          std::shared_ptr<OutputState> output, std::shared_ptr<std::atomic<bool>> built) {
  struct Lazy {
    std::once_flag init;
    std::shared_ptr<SeriesProbe> state;
  };
  return [=, make = std::move(make), lazy = std::make_shared<Lazy>()](QueryState& query, size_t context) {
    std::call_once(lazy->init, [&] {
      lazy->state = make(std::make_shared<BudgetResource>(query.budget()), query.budget());
    });
    return lazy->state->Invoke(query, context, *left, *right, *output, *built);
  };
}
}  // namespace quixote::detail
