// SPDX-License-Identifier: MIT
#include "partition_totals.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <mutex>
#include <numeric>
#include <optional>
#include <utility>
#include <vector>

#include "grouping.h"
#include "kernels.h"
#include "profile.h"
#include "string_ops_view.h"
#include "utf8.h"
#include "quixote/error.h"
#include "window.h"

namespace quixote::detail {
PartitionTotalsLimits& TotalsLimits() {
  static PartitionTotalsLimits limits;
  return limits;
}

namespace {
class Totals final : public PartitionTotals {
 public:
  Totals(std::shared_ptr<const BoundPlan> window, BoundPlan groups, std::vector<size_t> pass_through, std::vector<size_t> compared_texts, size_t contexts)
      : window_(std::move(window)), groups_(std::move(groups)), pass_through_(std::move(pass_through)), compared_texts_(std::move(compared_texts)),
        contexts_(contexts) {}

  void Connect(std::shared_ptr<OutputState> input, std::shared_ptr<OutputState> sort) override {
    input_ = std::move(input);
    sort_ = std::move(sort);
  }
  void SetOutput(std::shared_ptr<OutputState> window) override { output_ = std::move(window); }

  InvokeResult Invoke(QueryState& query, size_t index) override {
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (sort_->finished || sort_->stopped || output_->stopped) return InvokeResult::Finished;
    ProfileScope scope(sort_->op);
    auto& context = contexts_[index];
    switch (phase_.load(std::memory_order_acquire)) {
      case Phase::Group: return Group(query, context);
      case Phase::Give: return Give(query);
      case Phase::Sort: break;
    }
    return LeaveToSort(query, context);
  }

 private:
  enum class Phase : uint8_t { Group, Give, Sort };
  // A batch, its place in the input, and the group of each row, counted in the context that has read it.
  struct Kept {
    std::optional<Batch> batch;  // Until it leaves the stage.
    uint64_t place;
    std::pmr::vector<uint32_t> groups;
  };
  struct Grouping {
    Grouping(const std::shared_ptr<QueryBudget>& budget, const BoundPlan& plan)
        : resource(budget), keys(&resource), groups(&resource, plan, &keys), scratch(&resource) {}
    BudgetResource resource;
    GroupKeyStorage keys;
    GroupState groups;
    KernelScratch scratch;
    uint64_t rows = 0;
  };
  // Only the thread that runs the context uses this, until all rows are read.
  struct Context {
    std::optional<BudgetResource> resource;
    std::unique_ptr<Grouping> grouping;
    std::vector<Kept> kept;
    // Set by Finish(): for each of its groups, which one that is among those of all contexts. Empty if the numbers are the same.
    std::optional<std::pmr::vector<uint32_t>> numbers;
  };
  // A batch of the output, and the context that has kept it.
  struct Next { Kept* kept; const Context* context; };

  // Puts the next batch among those that the context keeps, and returns whether there was one. When all batches are read and
  // nothing is left to do for them in this phase, sets `ended` to the phase, for one context only.
  bool Take(QueryState& query, Context& context, std::optional<Phase>& ended) {
    // Most contexts that are woken find nothing. They must not hold up who fills the channel.
    if (!input_->has_batch.load(std::memory_order_acquire) && !input_->finished.load(std::memory_order_acquire)) return false;
    if (!context.resource) context.resource.emplace(query.budget());
    std::optional<Batch> batch;
    uint64_t place = 0;
    bool wake = false;
    {
      std::lock_guard lock(input_->mutex);
      batch = input_->TakeBatch(&wake, &place);
      // The sort puts batches in the order of these numbers, so that they may leave this stage in any order.
      if (batch && input_->ordered_output) place = std::exchange(taken_rows_, taken_rows_ + batch->num_rows());
      if (batch) ++at_work_, ++kept_;
      else if (input_->finished && !at_work_ && !ended_ && (phase_ == Phase::Group || (!kept_ && !groupings_))) {
        ended_ = true;
        ended = phase_;
      }
    }
    if (wake) query.Wake();
    if (!batch) return false;
    if (sort_->op) sort_->op->Input(batch->num_rows());
    context.kept.push_back({std::move(*batch), place, std::pmr::vector<uint32_t>(&*context.resource)});
    if (const auto* tell = TotalsLimits().on_batch.load(std::memory_order_relaxed)) [[unlikely]] (*tell)();
    return true;
  }
  // The context has dealt with the batch that it took, and has given away so many of those that it kept. Who takes the next
  // one finds out whether that was the last.
  void Done(size_t given) {
    std::lock_guard lock(input_->mutex);
    --at_work_;
    kept_ -= given;
  }

  InvokeResult Group(QueryState& query, Context& context) {
    std::optional<Phase> ended;
    if (!Take(query, context, ended)) {
      if (!ended) return InvokeResult::Waiting;
      *ended == Phase::Group ? Finish(query) : FinishSort(query);
      return InvokeResult::Ready;
    }
    // Whatever happens to the grouping, the context has the batch.
    const bool empty = !context.kept.back().batch->num_rows();
    if (empty) context.kept.pop_back();
    else if (!Add(query, context, context.kept.back())) StopGrouping(query);
    Done(empty);
    return InvokeResult::Ready;
  }

  // False if the sort had better take over.
  bool Add(QueryState& query, Context& context, Kept& kept) {
    try {
      if (!context.grouping) {
        context.grouping = std::make_unique<Grouping>(query.budget(), groups_);
        std::lock_guard lock(input_->mutex);
        ++groupings_;
      }
      auto& own = *context.grouping;
      const auto rows = kept.batch->num_rows();
      // A scan can give texts as numbers of entries. The groups take their keys like that, but no texts to compare.
      std::pmr::vector<Column> columns(Columns(*kept.batch).begin(), Columns(*kept.batch).end(), &own.resource);
      for (const auto c : compared_texts_)
        if (Dictionary(columns[c])) columns[c] = WrittenOut(query, kept.batch->schema().fields[c], columns[c], rows);
      kept.groups.resize(rows);
      for (uint64_t begin = 0, count; begin < rows; begin += count) {
        if (phase_.load(std::memory_order_relaxed) != Phase::Group) return false;  // Another context has seen that it does not pay.
        count = std::min(own.rows ? kStep : TotalsLimits().sample.load(std::memory_order_relaxed), rows - begin);
        const auto failing = TotalsLimits().failing_row.load(std::memory_order_relaxed);
        if (failing && failing > kept.place + begin && failing <= kept.place + begin + count) return false;
        AccumulateGroups(own.scratch, groups_, columns, begin, count, {}, own.groups);
        std::copy_n(own.groups.scratch.ids.begin(), count, kept.groups.begin() + begin);
        own.rows += count;
        if (TooMany(own, count)) return false;
      }
    } catch (const EngineError&) {
      // Without memory the sort goes on. Whatever else can fail, such as a sum that is too large, fails in the window too, and its
      // errors know their place in the SQL text.
      if (query.IsTerminal()) throw;
      return false;
    }
    return !IsMemoryShort(query);
  }

  static Column WrittenOut(QueryState& query, const Field& field, const Column& column, uint64_t rows) {
    BudgetResource resource(query.budget());
    std::pmr::vector<uint32_t> all(rows, &resource);
    std::iota(all.begin(), all.end(), 0U);
    return GatherColumn(query.budget(), field, column, all, false);
  }

  // Two things grow with the partitions and not for a sort. At the end one thread puts the groups of all contexts together,
  // while a sort would have all threads. And with more of them than fit into the cache, each row waits for its group. For
  // 4.5 million rows in random order on a Threadripper PRO 5995WX, both ways took the same time for about 250,000 numbers with one
  // thread, 62,000 with 8, 31,000 with 16 and 18,000 with 32, and for about as many texts.
  bool TooMany(const Grouping& own, uint64_t added) const {
    const auto& limits = TotalsLimits();
    const auto found = own.groups.size();
    const uint64_t contexts = contexts_.size();
    uint64_t most = limits.partitions.load(std::memory_order_relaxed);
    if (!most) {
      most = std::min<uint64_t>(250'000, 500'000 / contexts);
      // With more rows the sort takes longer, and the groups do not.
      most = std::max(most, own.rows / contexts);
    }
    // Look ahead after the first rows, when little work is lost. Later the groups have to be twice as many, because by then
    // most of the work for them is done, and that for the sort is not.
    if (own.rows == added && added >= limits.sample.load(std::memory_order_relaxed)) return Expected(found, added) > static_cast<double>(most);
    return found / 2 >= most;
  }

  // How many partitions there are if `rows` rows in random order have `found` of them.
  static double Expected(uint64_t found, uint64_t rows) {
    // Of n partitions, n * (1 - e^(-rows / n)) are found. This grows with n up to the number of rows.
    if (found >= rows) return std::numeric_limits<double>::infinity();
    const auto n = static_cast<double>(rows);
    double low = static_cast<double>(found), high = n * n;
    for (int step = 0; step < 60; ++step) {
      const auto middle = (low + high) / 2;
      (-middle * std::expm1(-n / middle) < static_cast<double>(found) ? low : high) = middle;
    }
    return low;
  }

  // A sort that can write to disk begins with that when a third of the memory is in use that the stages below leave. It needs the rows
  // for that.
  bool IsMemoryShort(QueryState& query) const {
    auto& state = *query.budget()->state();
    return state.ledger->spill && state.StaysShort([&] {
      const uint64_t used = state.Used(), limit = state.limit;
      if (used < limit / 3) return false;
      const auto held = std::min(input_->Held(), used);
      return used - held >= (limit - std::min(limit, held)) / 3;
    });
  }

  void StopGrouping(QueryState& query) {
    if (phase_.exchange(Phase::Sort, std::memory_order_acq_rel) != Phase::Sort) query.Wake();
  }

  // Runs once, when all rows are read and no other context has a batch. Puts the groups of all contexts together.
  void Finish(QueryState& query) {
    try {
      if (TotalsLimits().failing_row.load(std::memory_order_relaxed) == UINT64_MAX)
        throw EngineError(ErrorCode::ResourceLimit, "a test has no memory for the groups of all contexts");
      Grouping* whole = nullptr;
      for (auto& context : contexts_)
        if (context.grouping && (!whole || context.grouping->groups.size() > whole->groups.size())) whole = context.grouping.get();
      BudgetResource resource(query.budget());
      std::pmr::vector<uint32_t> rows(&resource);
      for (auto& context : contexts_) {
        auto* from = context.grouping.get();
        if (!from || from == whole) continue;
        const auto count = from->groups.size();
        rows.resize(count);
        std::iota(rows.begin(), rows.end(), 0U);
        auto& numbers = context.numbers.emplace(count, 0U, &*context.resource);
        whole->groups.MapGroups(from->groups, rows, numbers);
        for (size_t g = 0; g < count; ++g) whole->groups.MergeRow(numbers[g], from->groups, g);
      }
      if (whole)
        results_.emplace(ReduceGroups(query.budget(), &resource, groups_, whole->groups, 0, whole->groups.size(), &query));
    } catch (const EngineError&) {
      if (query.IsTerminal()) throw;
      // As in Add(). The rows are all here, and now they wait for the sort. For who looks next, both have changed at once: in between it
      // would take this for the end, and close the input of the sort.
      {
        std::lock_guard lock(input_->mutex);
        phase_ = Phase::Sort;
        ended_ = false;
      }
      return query.Wake();
    }
    for (auto& context : contexts_) {
      context.grouping.reset();  // The next stages need the memory.
      for (auto& kept : context.kept) order_.push_back({&kept, &context});
    }
    std::ranges::sort(order_, {}, [](const Next& next) { return next.kept->place; });
    ready_.resize(order_.size());
    if (order_.empty()) FinishSort(query);
    phase_.store(Phase::Give, std::memory_order_release);
    query.Wake();
  }

  // Adds the results to the next batch, and hands on those whose turn it is.
  InvokeResult Give(QueryState& query) {
    const auto at = claimed_.fetch_add(1, std::memory_order_relaxed);
    if (at < order_.size()) {
      auto batch = WithResults(query, order_[at]);
      std::lock_guard lock(mutex_);
      ready_[at].emplace(std::move(batch));
    }
    // The loop over the stages does this for each output, but these batches go past that of this stage.
    if (output_->keeps_rows && !output_->kept_for.load(std::memory_order_relaxed)) output_->kept_for = query.budget().get();
    const auto given = HandOn(at < order_.size() ? InvokeResult::Ready : InvokeResult::Waiting);
    // The pipeline wakes those who read the output of a stage, but that is the channel of the sort, and these batches go
    // past it. Without this, the last context at work could fill the output and wait for a reader that sleeps.
    if (given.batches) query.Wake();
    if (given.result == InvokeResult::Finished) FinishSort(query);
    return given.result;
  }

  struct Given { InvokeResult result; size_t batches; };
  // Returns `otherwise` if a batch is missing whose turn it is.
  Given HandOn(InvokeResult otherwise) {
    size_t batches = 0;
    std::lock_guard lock(mutex_);
    for (; given_ < ready_.size() && ready_[given_]; ++given_, ++batches) {
      std::lock_guard output(output_->mutex);
      if (output_->failed) return {InvokeResult::Cancelled, batches};
      if (output_->stopped) return {InvokeResult::Finished, batches};
      if (output_->max_buffered > 1 ? output_->Full() : output_->batch.has_value()) return {output_->BlockProducer(), batches};
      output_->CountOutput(ready_[given_]->num_rows());
      output_->PushBatch(std::move(*ready_[given_]));
      ready_[given_].reset();
      output_->Notify();
    }
    return {given_ == ready_.size() ? InvokeResult::Finished : otherwise, batches};
  }

  Batch WithResults(QueryState& query, const Next& next) const {
    const auto budget = query.budget();
    BudgetResource resource(budget);
    auto& kept = *next.kept;
    if (const auto& numbers = next.context->numbers)
      for (auto& group : kept.groups) group = (*numbers)[group];
    std::pmr::vector<Column> columns(&resource);
    columns.reserve(window_->schema.fields.size());
    const auto input = Columns(*kept.batch);
    for (const auto c : pass_through_) {
      const auto out = columns.size();
      const bool takes_entries = (out < 64 && (output_->accepts_coded_text & (uint64_t{1} << out))) || (out < output_->gathers_text.size() && output_->gathers_text[out]);
      // Nor does everybody take the narrow decimals of a file.
      const bool as_it_is = Dictionary(input[c]) ? takes_entries : !input[c].value_width || output_->internal_sink;
      columns.push_back(as_it_is ? input[c] : WrittenOut(query, window_->schema.fields[out], input[c], kept.batch->num_rows()));
    }
    const auto results = Columns(*results_).subspan(groups_.keys.size());
    for (const auto& result : results)
      columns.push_back(GatherColumn(budget, window_->schema.fields[columns.size()], result, kept.groups, true));
    auto batch = MakeSinkBatch(budget, window_->schema, kept.batch->num_rows(), columns);
    std::pmr::vector<uint32_t>(kept.groups.get_allocator()).swap(kept.groups);
    kept.batch.reset();
    return batch;
  }

  // The sort and the window behind it end now, also the output of the window. So this comes after the last batch.
  void FinishSort(QueryState& query) {
    {
      std::lock_guard lock(sort_->mutex);
      sort_->finished = true;
      sort_->Notify();
    }
    query.Wake();
  }

  // How many batches can wait for the sort. If it keeps them all in memory, they may as well wait there, and not each batch that it takes
  // wakes all contexts that have one for it. But a sort on disk writes more slowly than the scans read.
  size_t MostForSort(QueryState& query) const {
    const auto& state = *query.budget()->state();
    if (!state.ledger->spill) return sort_->max_buffered;
    return state.limit / contexts_.size() >= (64 << 20) ? std::min<size_t>(contexts_.size(), 32) : 1;
  }

  // Each context hands over what it has kept, and then passes on what is still to come. It goes on until the sort has enough
  // or there is nothing, because all contexts that sleep are woken after each call.
  InvokeResult LeaveToSort(QueryState& query, Context& context) {
    if (context.grouping) {
      // The sort does not begin before all contexts have been here, because it needs the memory.
      context.grouping.reset();
      std::lock_guard lock(input_->mutex);
      --groupings_;
    }
    for (bool passed = false;; passed = true) {
      std::optional<Phase> ended;
      const bool taken = context.kept.empty() && Take(query, context, ended);
      if (ended) {
        FinishSort(query);
        return InvokeResult::Finished;
      }
      if (context.kept.empty()) return passed ? InvokeResult::Ready : InvokeResult::Waiting;
      if (taken) Done(0);
      auto& next = context.kept.back();
      std::pmr::vector<uint32_t>(next.groups.get_allocator()).swap(next.groups);
      {
        std::lock_guard lock(sort_->mutex);
        if (sort_->failed) return InvokeResult::Cancelled;
        if (sort_->stopped) return InvokeResult::Finished;
        if (sort_->Count() >= MostForSort(query)) return sort_->BlockProducer();
        sort_->CountOutput(next.batch->num_rows());
        sort_->PushBatch(std::move(*next.batch), next.place);
        sort_->Notify();
      }
      context.kept.pop_back();
      std::lock_guard lock(input_->mutex);
      --kept_;
    }
  }

  static constexpr uint64_t kStep = 32768;
  const std::shared_ptr<const BoundPlan> window_;
  const BoundPlan groups_;  // Groups by the partition. Its results are those of the functions.
  const std::vector<size_t> pass_through_;
  const std::vector<size_t> compared_texts_;  // The columns of a min() or max() of texts.
  std::shared_ptr<OutputState> input_, sort_, output_;
  std::vector<Context> contexts_;
  std::atomic<Phase> phase_{Phase::Group};
  // Under the lock of the input: how many batches contexts work on right now, how many they keep, also these, how many
  // contexts have groups, how many rows they have taken, and whether one has seen the end.
  size_t at_work_ = 0, kept_ = 0, groupings_ = 0;
  uint64_t taken_rows_ = 0;
  bool ended_ = false;
  // Set by Finish() before the phase.
  std::optional<Batch> results_;
  std::vector<Next> order_;
  std::atomic<size_t> claimed_{0};
  std::mutex mutex_;  // For what follows.
  std::vector<std::optional<Batch>> ready_;
  size_t given_ = 0;
};
}  // namespace

std::shared_ptr<PartitionTotals> PartitionTotals::For(const Schema& input, const BoundPlan& sort,
                                                      std::shared_ptr<const BoundPlan> window, size_t contexts) {
  const auto column = [](const auto& value) { return value->op == Op::Column; };
  if (!window->window || sort.order.empty() || sort.row_limit || sort.row_offset || !sort.predicates.empty() || sort.aggregate ||
      !sort.keys.empty() || !std::ranges::all_of(sort.values, column)) return {};
  const auto& spec = *window->window;
  if (!spec.partition_keys || spec.keys.size() != spec.partition_keys) return {};
  // Where the sort finds its columns.
  const auto source = [&](size_t c) { return sort.values[c]->column; };
  std::vector<Expr> keys, functions;
  std::vector<size_t> compared_texts;
  for (const auto& key : spec.keys) {
    if (sort.schema.fields[key.column].type.is_nested()) return {};
    keys.push_back(ExprAccess::ColumnAt(source(key.column)).Alias("k" + std::to_string(keys.size())));
  }
  for (const auto& function : spec.functions) {
    if (function.frame || function.by_row || IsDistinctAggregate(function.op) || !IgnoresOrder(sort.schema, function)) return {};
    auto value = CountRows();
    if (function.op != Op::CountRows) {
      const auto argument = ExprAccess::ColumnAt(source(function.column));
      const auto& type = sort.schema.fields[function.column].type;
      switch (function.op) {
        case Op::Count: value = argument.Count(); break;
        case Op::Sum: value = argument.Sum(); break;
        case Op::Avg: value = argument.Avg(); break;
        case Op::Min: case Op::Max:
          value = function.op == Op::Min ? argument.Min() : argument.Max();
          if (type.has_byte_offsets()) compared_texts.push_back(source(function.column));
          break;
        default: return {};
      }
    }
    functions.push_back(value.Alias("v" + std::to_string(functions.size())));
  }
  BoundPlan groups;
  try {
    groups = BindGroupBy(BindInput(input), keys, functions);
  } catch (const EngineError&) {
    return {};  // Such as a sum of truth values, which only a window has.
  }
  if (!groups.aggregate || groups.upstream || groups.keys.size() != keys.size() || groups.values.size() != functions.size()) return {};
  const auto passed = window->schema.fields.size() - functions.size();
  for (size_t f = 0; f < functions.size(); ++f)
    if (groups.schema.fields[keys.size() + f].type != window->schema.fields[passed + f].type) return {};
  std::vector<size_t> pass_through;
  for (size_t c = 0; c < passed; ++c) pass_through.push_back(source(spec.pass_through.empty() ? c : spec.pass_through[c]));
  return std::make_shared<Totals>(std::move(window), std::move(groups), std::move(pass_through), std::move(compared_texts), contexts);
}
}  // namespace quixote::detail
