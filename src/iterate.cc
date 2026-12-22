// SPDX-License-Identifier: MIT
#include "iterate.h"
#include "batch.h"
#include "set_ops.h"
#include "quixote/error.h"
#include <algorithm>
#include <unordered_set>
#include <utility>

namespace quixote::detail {
namespace {
constexpr uint64_t kBatchRows = 32768;
}

bool AnyPart(const QueryData& plan, const std::function<bool(const QueryData&)>& match) {
  std::unordered_set<const QueryData*> seen;  // a plan can use one part many times
  const auto visit = [&](auto& self, const QueryData& node) -> bool {
    if (!seen.insert(&node).second) return false;
    if (node.left) return match(node) || self(self, *node.left) || (node.right && self(self, *node.right));
    if (const auto& inner = node.input->iterate) return self(self, *inner->seed) || self(self, *inner->step);
    return match(node);
  };
  return visit(visit, plan);
}

std::atomic<uint64_t>& RoundRowsPerContext() {
  static std::atomic<uint64_t> rows{4 * kBatchRows};
  return rows;
}

Iteration::Iteration(std::shared_ptr<const IteratePlan> plan, std::shared_ptr<OutputState> output, Schema schema,
                     size_t contexts, uint64_t limit, std::optional<uint64_t> quota)
    : plan_(std::move(plan)), output_(std::move(output)), schema_(std::move(schema)), contexts_(contexts),
      limit_(limit), quota_(quota), held_(contexts), team_(contexts) {
  if (plan_->distinct) set_plan_ = BindDistinct(BindInput(schema_));
  AnyPart(*plan_->step, [&](const QueryData& part) {
    if (part.left) return false;
    const auto& input = *part.input;
    const auto rows = input.table ? input.table->num_rows() : input.scan ? input.scan->EstimatedRows() : 0;
    step_rows_ = rows ? std::optional(*step_rows_ + *rows) : std::nullopt;
    return !rows;
  });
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
  if (held_[context].value) {
    held_[context].value = false;
    if (Leave()) return Between(query, context);
  }
  if (context >= team_.load(std::memory_order_acquire)) return InvokeResult::Waiting;
  if (Enter()) {
    auto result = InvokeResult::Waiting;
    // A smaller round can have begun since the look at team_.
    if (context < round_->invocations.size()) {
      auto& invoke = round_->invocations[context];
      if (!invoke) invoke = round_->pipeline.invoke;
      result = invoke(query, context);
    }
    // A pipeline that collects ends with a table.
    if (auto& output = *round_->output; output.sink_wake.exchange(false)) {
      std::lock_guard lock(output.mutex);
      if (output.table) gate_.fetch_or(kClosed, std::memory_order_acq_rel);
    }
    if (query.HasOutstandingIO(context)) {
      held_[context].value = true;
      return InvokeResult::Waiting;
    }
    if (Leave()) return Between(query, context);
    return result == InvokeResult::Ready || result == InvokeResult::Cancelled ? result : InvokeResult::Waiting;
  }
  if (!between_.load(std::memory_order_relaxed) || !between_.exchange(false, std::memory_order_acquire))
    return InvokeResult::Waiting;
  return Between(query, context);
}

// One step of the work between two rounds, by the context that owns it.
InvokeResult Iteration::Between(QueryState& query, size_t context) {
  auto result = InvokeResult::Ready;
  switch (phase_) {
    case Phase::Open:
      // Other contexts can end the round before this returns, so it is the last step here.
      Open(query, context);
      return InvokeResult::Ready;
    case Phase::Run: Retire(query); break;
    case Phase::Absorb: Absorb(query); break;
    case Phase::Reduce: Reduce(query); break;
    case Phase::Emit: result = Emit(query); break;
    case Phase::Done: result = InvokeResult::Finished; break;
  }
  const bool leave = context >= team_.load(std::memory_order_relaxed);
  between_.store(true, std::memory_order_release);
  if (!leave) return result;
  query.Wake();
  return InvokeResult::Waiting;
}

// Most rounds are small, and there can be thousands. Every context that takes part costs more time
// than a few rows are worth.
size_t Iteration::RoundContexts() const {
  if (!step_rows_) return contexts_;
  const auto rows = *step_rows_ + given_;
  return std::clamp<uint64_t>(rows / RoundRowsPerContext() + 1, 1, contexts_);
}

void Iteration::Open(QueryState& query, size_t context) {
  if (!resource_) resource_ = std::make_shared<BudgetResource>(query.budget());
  const auto contexts = team_.load(std::memory_order_relaxed);
  auto working = plan_->outer;
  if (seeded_) {
    working.push_back({plan_->working, *rows_});
    rows_.reset();
  }
  auto round = std::make_unique<Round>();
  round->output->internal_sink = true;
  if (seeded_ && !step_plan_) step_plan_ = PlanQuery(*plan_->step, contexts_);
  round->pipeline = PrepareRound(seeded_ ? *step_plan_ : PlanQuery(*plan_->seed, contexts_), working, round->output,
                                 contexts, limit_);
  round->invocations.resize(contexts);
  {
    std::lock_guard lock(mutex_);
    if (stopped_) return;  // The gate stays closed.
    cancel_ = round->pipeline.cancel_sources;
    stop_ = round->pipeline.stop;
  }
  const bool others = contexts > 1 || context;
  round_ = std::move(round);
  phase_ = Phase::Run;
  gate_.store(0, std::memory_order_release);
  if (others) query.Wake();
}

void Iteration::Retire(QueryState& query) {
  {
    std::lock_guard lock(mutex_);
    cancel_ = stop_ = {};
  }
  auto table = std::move(round_->output->table);
  round_.reset();
  given_ = table->num_rows();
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
  team_.store(RoundContexts(), std::memory_order_release);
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

void Iteration::Stop() {
  std::function<void()> stop;
  {
    std::lock_guard lock(mutex_);
    stopped_ = true;
    stop = stop_;
  }
  if (stop) stop();
}
}  // namespace quixote::detail
