// SPDX-License-Identifier: MIT
#include "iterate.h"
#include "batch.h"
#include "set_ops.h"
#include "quixote/error.h"
#include <algorithm>
#include <utility>

namespace quixote::detail {
namespace {
constexpr uint64_t kBatchRows = 32768;
}

// Adds the rows of the tables, files and kept parts that a round reads, or gives up if a file does not say.
static void AddRows(const Input& input, std::optional<uint64_t>& rows) {
  CheckStack();
  const auto add = [&](std::optional<uint64_t> more) { rows = rows && more ? std::optional(*rows + *more) : std::nullopt; };
  if (input.table) add(input.table->num_rows());
  if (input.scan) add(input.scan->EstimatedRows());
  if (input.shared) {
    std::lock_guard lock(input.shared->output->mutex);
    const auto& table = input.shared->output->table;
    add(table ? std::optional(table->num_rows()) : std::nullopt);
  }
  if (const auto& join = input.join) {
    AddRows(*join->left.input, rows);
    AddRows(*join->right.input, rows);
  }
  if (const auto& set = input.set_op) {
    AddRows(*set->left.input, rows);
    AddRows(*set->right.input, rows);
  }
  if (const auto& recursion = input.iterate) {
    AddRows(*recursion->seed.input, rows);
    AddRows(*recursion->round.root.input, rows);
    for (const auto& kept : recursion->inputs) AddRows(*kept.input, rows);
  }
}

// The same values in a column of `type`, whose inner fields can be null where those of the column cannot.
static Column WithType(const std::shared_ptr<QueryBudget>& budget, Column column, const Type& type) {
  const auto from = column.children;
  if (from && type.is_nested() && from->type != type)
    column.children = NestedColumns::Make(budget, type, from->length, [&](size_t i) {
      return WithType(budget, from->columns[i], type.fields()[i].type);
    });
  return column;
}

std::atomic<uint64_t>& RoundRowsPerContext() {
  static std::atomic<uint64_t> rows{4 * kBatchRows};
  return rows;
}

Iteration::Iteration(std::shared_ptr<const IteratePlan> plan, std::shared_ptr<OutputState> seed,
                     std::vector<SharedReader> kept, std::shared_ptr<OutputState> output, Schema schema, size_t contexts, uint64_t limit,
                     std::optional<uint64_t> quota, bool spill_enabled)
    : plan_(std::move(plan)), seed_(std::move(seed)), output_(std::move(output)), schema_(std::move(schema)),
      contexts_(contexts), limit_(limit), quota_(quota), spill_enabled_(spill_enabled), kept_(std::move(kept)),
      gate_(contexts), team_(contexts) {
  if (plan_->distinct) set_plan_ = BindDistinct(BindInput(schema_));
}

void Iteration::RequestCancel() noexcept {
  std::shared_ptr<const std::function<void()>> cancel;
  {
    std::lock_guard lock(cancel_mutex_);
    cancelled_ = true;
    cancel = cancel_round_;
  }
  if (cancel) (*cancel)();
}

InvokeResult Iteration::Invoke(QueryState& query, size_t context) {
  if (std::exchange(gate_.Held(context), false) && gate_.Leave()) return Between(query, context);
  if (context >= team_.load(std::memory_order_acquire)) return InvokeResult::Waiting;
  if (gate_.Enter()) {
    auto result = InvokeResult::Waiting;
    // A smaller round can have begun since the look at team_.
    if (context < round_->invocations.size()) {
      auto& invoke = round_->invocations[context];
      if (!invoke) invoke = round_->pipeline.invoke;
      {
        // Nobody but the contexts of the round can wait for what happens in it, except for memory that it gives back. So if less
        // than half of that is free, all others wake as well. The parts that the round asks for are news for all, see below.
        // A context has its own number here also in a branch of a union, since no other branch is open beside a recursion.
        const auto contexts = round_->invocations.size();
        const auto& memory = query.budget()->state();
        std::optional<QueryState::Team> team;
        if (contexts < contexts_ && memory->Available() >= memory->limit / 2) team.emplace(query, contexts);
        result = invoke(query, context);
      }
      WakeForParts(query);
    }
    // A pipeline that collects ends with a table.
    if (auto& output = *round_->output; output.sink_wake.exchange(false)) {
      std::lock_guard lock(output.mutex);
      if (output.table) gate_.Close();
    }
    if (query.HasOutstandingIO(context)) {
      gate_.Held(context) = true;
      return InvokeResult::Waiting;
    }
    if (gate_.Leave()) return Between(query, context);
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
    case Phase::Seed: result = TakeSeed(query); break;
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
  const auto team = team_.load(std::memory_order_relaxed);
  between_.store(true, std::memory_order_release);
  if (context < team) {
    // The next step is for whoever comes first, and that is mostly this context.
    if (team > 1 && result == InvokeResult::Ready) OweWake();
    return result;
  }
  query.Wake();
  return InvokeResult::Waiting;
}

// A round asks for a kept part when it gets to it. Every context has to come to the stages of that part,
// because a scan ends when all of them have seen its end. They do so without this wake as well, only later: the size of a part is not
// known until it is complete, so the round has all contexts until then, and each of them asks for the part itself.
void Iteration::WakeForParts(QueryState& query) {
  if (asked_.load(std::memory_order_relaxed) == kept_.size()) return;
  const size_t asked = std::ranges::count_if(kept_, [](const SharedReader& kept) { return kept.part().requested.load(); });
  if (asked_.exchange(asked, std::memory_order_relaxed) != asked) query.Wake();
}

// Most rounds are small, and there can be thousands. Every context that takes part costs more time
// than a few rows are worth.
size_t Iteration::RoundContexts() {
  if (!parts_ready_) {
    parts_ready_ = std::ranges::all_of(kept_, [](const SharedReader& kept) { return kept.part().output->finished.load(); });
    step_rows_ = 0;
    AddRows(*plan_->round.root.input, step_rows_);
    for (const auto& producer : plan_->round.producers) AddRows(*producer.input, step_rows_);
  }
  if (!step_rows_) return contexts_;
  const auto rows = *step_rows_ + given_;
  return std::clamp<uint64_t>(rows / RoundRowsPerContext() + 1, 1, contexts_);
}

InvokeResult Iteration::TakeSeed(QueryState& query) {
  if (!resource_) {
    resource_ = std::make_shared<BudgetResource>(query.budget());
    batches_.emplace(resource_.get());
  }
  for (auto result = InvokeResult::Waiting;; result = InvokeResult::Ready) {
    std::optional<Batch> batch;
    bool blocked = false, finished;
    {
      std::lock_guard lock(seed_->mutex);
      batch = seed_->TakeBatch(&blocked);
      finished = seed_->finished;
    }
    if (blocked) query.Wake();
    if (batch) {
      batches_->push_back(std::move(*batch));
      continue;
    }
    if (!finished) return result;
    const auto batches = std::move(*batches_);
    EndRound(query, batches);
    return InvokeResult::Ready;
  }
}

void Iteration::Open(QueryState& query, size_t context) {
  const auto contexts = team_.load(std::memory_order_relaxed);
  auto round = std::make_unique<Round>();
  round->output->internal_sink = true;
  round->pipeline = PrepareRound(plan_->round, {plan_->working, *std::exchange(rows_, std::nullopt)}, round->output,
                                 contexts, limit_, spill_enabled_);
  round->invocations.resize(contexts);
  if (round->pipeline.cancel_sources) {
    auto cancel = std::make_shared<const std::function<void()>>(std::move(round->pipeline.cancel_sources));
    bool cancelled;
    {
      std::lock_guard lock(cancel_mutex_);
      cancel_round_ = cancel;
      cancelled = cancelled_;
    }
    if (cancelled) (*cancel)();
  }
  const bool others = contexts > 1 || context;
  round_ = std::move(round);
  phase_ = Phase::Run;
  gate_.Open();
  // This only saves time. The rows of the round wait for nothing, so the context that comes first reads them at once, and their end
  // wakes the others.
  if (others) query.Wake();
}

void Iteration::Retire(QueryState& query) {
  const auto table = std::move(*round_->output->table);
  {
    std::shared_ptr<const std::function<void()>> last;
    std::lock_guard lock(cancel_mutex_);
    last.swap(cancel_round_);
  }
  round_.reset();
  EndRound(query, table.batches());
}

void Iteration::EndRound(QueryState& query, std::span<const Batch> batches) {
  std::pmr::vector<Batch> rows(resource_.get());
  rows.reserve(batches.size());
  given_ = 0;
  for (const auto& batch : batches) {
    if (!batch.num_rows()) continue;
    // The step's columns can have other names, and the seed's can exclude nulls.
    std::pmr::vector<Column> columns(resource_.get());
    for (const auto& column : Columns(batch))
      columns.push_back(WithType(query.budget(), column, schema_.fields[columns.size()].type));
    rows.push_back(MakeSinkBatch(query.budget(), schema_, batch.num_rows(), columns));
    given_ += batch.num_rows();
  }
  if (!plan_->distinct) return SetRows(std::move(rows));
  batches_ = std::move(rows);
  next_batch_ = 0;
  phase_ = Phase::Absorb;
}

// Adds the rows of a round to the set, which drops those that it holds.
void Iteration::Absorb(QueryState& query) {
  if (!scratch_) {
    scratch_.emplace(resource_.get());
    scratch_->query = &query;
    set_.Init(resource_.get(), set_plan_);
  }
  if (next_batch_ < batches_->size()) {
    const auto& batch = (*batches_)[next_batch_++];
    for (uint64_t begin = 0; begin < batch.num_rows(); begin += kBatchRows)
      AccumulateGroups(*scratch_, set_plan_, Columns(batch), begin, std::min(kBatchRows, batch.num_rows() - begin), {},
                       *set_.state);
    return;
  }
  batches_->clear();
  phase_ = Phase::Reduce;
}

// The groups that Absorb added are the rows of the round.
void Iteration::Reduce(QueryState& query) {
  const auto& groups = *set_.state;
  if (reduced_ == groups.size()) return SetRows(std::move(*batches_));
  const auto budget = query.budget();
  const auto count = SetCountBatchRows(groups, reduced_, std::min<size_t>(kBatchRows, groups.size() - reduced_),
                                       SetBatchByteTarget(budget->state()->limit));
  batches_->push_back(ReduceGroups(budget, resource_.get(), set_plan_, groups, reduced_, count));
  reduced_ += count;
}

void Iteration::SetRows(std::pmr::vector<Batch> batches) {
  batches_.reset();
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
  // A round can end before it has the parts that it asked for. If nobody else reads them, they stop as
  // under a limit.
  if (!std::ranges::all_of(kept_, [](const SharedReader& kept) { return kept.part().output->finished.load(); }))
    output_->limit_reached = true;
  kept_.clear();
  std::lock_guard lock(output_->mutex);
  output_->finished = true;
  output_->Notify();
}
}  // namespace quixote::detail
