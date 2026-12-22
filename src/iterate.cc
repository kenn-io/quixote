// SPDX-License-Identifier: MIT
#include "iterate.h"
#include "batch.h"
#include "set_ops.h"
#include "quixote/error.h"
#include <algorithm>

namespace quixote::detail {
namespace {
constexpr uint64_t kBatchRows = 32768;
}

Iteration::Iteration(std::shared_ptr<const IteratePlan> plan, std::shared_ptr<OutputState> output, Schema schema,
                     size_t contexts, uint64_t limit, std::optional<uint64_t> quota)
    : plan_(std::move(plan)), output_(std::move(output)), schema_(std::move(schema)), contexts_(contexts),
      limit_(limit), quota_(quota), held_(contexts) {
  if (plan_->distinct) set_plan_ = BindDistinct(BindInput(schema_));
}

bool Iteration::Enter() {
  auto state = gate_.load(std::memory_order_acquire);
  while (!(state & kClosed))
    if (gate_.compare_exchange_weak(state, state + kInside, std::memory_order_acquire)) return true;
  return false;
}

// Whether the caller was the last one in a round that is over. It then owns the work after it.
bool Iteration::Leave() {
  return gate_.fetch_sub(kInside, std::memory_order_acq_rel) == (kInside | kClosed);
}

InvokeResult Iteration::Invoke(QueryState& query, size_t context) {
  bool owner = false;
  if (held_[context].value) {
    held_[context].value = false;
    owner = Leave();
  }
  if (!owner && Enter()) {
    auto result = InvokeResult::Waiting;
    if (context < round_->invocations.size()) {
      auto& invoke = round_->invocations[context];
      if (!invoke) invoke = round_->pipeline.invoke;
      result = invoke(query, context);
      // A pipeline that collects ends with a table.
      if (auto& output = *round_->output; output.sink_wake.exchange(false)) {
        std::lock_guard lock(output.mutex);
        if (output.table) gate_.fetch_or(kClosed, std::memory_order_acq_rel);
      }
      if (query.HasOutstandingIO(context)) {
        held_[context].value = true;
        return InvokeResult::Waiting;
      }
    }
    if (!Leave())
      return result == InvokeResult::Ready || result == InvokeResult::Cancelled ? result : InvokeResult::Waiting;
    owner = true;
  }
  auto result = InvokeResult::Ready;
  if (owner) {
    Retire(query);
  } else {
    if (!between_.load(std::memory_order_relaxed) || !between_.exchange(false, std::memory_order_acquire))
      return InvokeResult::Waiting;
    switch (phase_) {
      case Phase::Open:
        // Other contexts can end the round before this returns, so it is the last step here.
        Open(query, context);
        return InvokeResult::Ready;
      case Phase::Absorb: Absorb(query); break;
      case Phase::Reduce: Reduce(query); break;
      case Phase::Emit: result = Emit(query); break;
      case Phase::Done: result = InvokeResult::Finished; break;
    }
  }
  between_.store(true, std::memory_order_release);
  return result;
}

void Iteration::Open(QueryState& query, size_t context) {
  if (!resource_) resource_ = std::make_shared<BudgetResource>(query.budget());
  auto working = plan_->outer;
  if (seeded_) {
    working.push_back({plan_->working, std::make_shared<Input>(std::move(*rows_))});
    rows_.reset();
  }
  auto round = std::make_unique<Round>();
  round->output->internal_sink = true;
  round->pipeline = PrepareRound(seeded_ ? *plan_->step : *plan_->seed, round->output, contexts_, limit_, working);
  round->invocations.resize(contexts_);
  {
    std::lock_guard lock(mutex_);
    cancel_ = round->pipeline.cancel_sources;
  }
  const bool others = round->invocations.size() > 1 || context;
  round_ = std::move(round);
  gate_.store(0, std::memory_order_release);
  if (others) query.Wake();
}

void Iteration::Retire(QueryState& query) {
  {
    std::lock_guard lock(mutex_);
    cancel_ = {};
  }
  auto table = std::move(round_->output->table);
  round_.reset();
  if (!table) return;  // The query is over.
  if (plan_->distinct) {
    rows_ = std::move(table);
    next_batch_ = 0;
    phase_ = Phase::Absorb;
    return;
  }
  // The step's columns can have other names, and the seed's can exclude nulls.
  std::pmr::vector<Batch> batches(resource_.get());
  batches.reserve(table->batches().size());
  for (const auto& batch : table->batches())
    if (batch.num_rows()) batches.push_back(MakeSinkBatch(query.budget(), schema_, batch.num_rows(), Columns(batch)));
  SetRows(std::move(batches));
}

// Adds the rows of a round to the set, which drops those that it holds.
void Iteration::Absorb(QueryState& query) {
  if (!scratch_) {
    scratch_.emplace(resource_.get());
    scratch_->query = &query;
    set_.Init(resource_.get(), set_plan_);
  }
  const auto batches = rows_->batches();
  if (next_batch_ < batches.size()) {
    const auto& batch = batches[next_batch_++];
    for (uint64_t begin = 0; begin < batch.num_rows(); begin += kBatchRows)
      AccumulateGroups(*scratch_, set_plan_, Columns(batch), begin, std::min(kBatchRows, batch.num_rows() - begin), {},
                       *set_.state);
    return;
  }
  rows_.reset();
  added_.emplace(resource_.get());
  phase_ = Phase::Reduce;
}

// The groups that Absorb added are the rows of the round.
void Iteration::Reduce(QueryState& query) {
  const auto& groups = *set_.state;
  if (reduced_ == groups.size()) return SetRows(std::move(*added_));
  const auto budget = query.budget();
  const auto count = SetCountBatchRows(groups, reduced_, std::min<size_t>(kBatchRows, groups.size() - reduced_),
                                       SetBatchByteTarget(budget->state()->limit));
  added_->push_back(ReduceGroups(budget, resource_.get(), set_plan_, groups, reduced_, count));
  reduced_ += count;
}

void Iteration::SetRows(std::pmr::vector<Batch> batches) {
  added_.reset();
  // An empty seed does not end it: a step can make a row from no rows, such as a count.
  const bool step = std::exchange(seeded_, true);
  if (step && batches.empty()) return Finish();
  rows_ = MakeTable(schema_, resource_, std::move(batches));
  next_batch_ = 0;
  phase_ = Phase::Emit;
}

InvokeResult Iteration::Emit(QueryState& query) {
  const auto batches = rows_->batches();
  if (next_batch_ == batches.size()) {
    phase_ = Phase::Open;
    return InvokeResult::Ready;
  }
  {
    std::lock_guard lock(output_->mutex);
    if (output_->Full()) return output_->BlockProducer();
  }
  // The next round reads these rows. A caller can take over the memory of what it is given, so
  // it gets a copy.
  auto batch = OwnSharedBuffers(query.budget(), resource_.get(), batches[next_batch_++], true);
  const auto rows = batch.num_rows();
  output_->CountOutput(rows);
  {
    std::lock_guard lock(output_->mutex);
    output_->PushBatch(std::move(batch));
    output_->Notify();
  }
  if (quota_ && (*quota_ -= std::min(*quota_, rows)) == 0) Finish();
  return InvokeResult::Ready;
}

void Iteration::Finish() {
  phase_ = Phase::Done;
  rows_.reset();
  set_.Reset();
  scratch_.reset();
  std::lock_guard lock(output_->mutex);
  output_->finished = true;
  output_->Notify();
}

void Iteration::Cancel() const {
  std::function<void()> cancel;
  {
    std::lock_guard lock(mutex_);
    cancel = cancel_;
  }
  if (cancel) cancel();
}
}  // namespace quixote::detail
