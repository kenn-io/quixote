// SPDX-License-Identifier: MIT
#pragma once
#include "../join.h"
#include "series_index.h"

namespace quixote::detail {
// Read on the submitting thread. Tests can lower them to split small inputs.
struct SeriesStepRows {
  size_t probe = 32768, build = 65536;
  // With more series than this, a context remembers only where the last match of the current one was.
  size_t hints = 65536;
};
inline thread_local SeriesStepRows series_step_rows;

// A stage that indexes all rows of its right input by series and time and then computes one row for each
// row of its left input. That one streams past in any order, and the output keeps its order.
class SeriesProbe {
 public:
  SeriesProbe(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const JoinPlan& plan,
              SeriesColumns right, size_t contexts, SeriesStepRows steps);
  virtual ~SeriesProbe() = default;
  InvokeResult Invoke(QueryState& query, size_t context, OutputState& left, OutputState& right, OutputState& output,
                      std::atomic<bool>& built);

 protected:
  // Some rows of the left input.
  struct Range {
    const Batch& left;
    uint64_t begin;
    size_t count;
  };
  // What a context keeps between two ranges.
  struct Local {
    explicit Local(std::pmr::memory_resource* resource) : lookup(resource) {}
    virtual ~Local() = default;
    SeriesIndex::Lookup lookup;
  };
  virtual std::shared_ptr<Local> MakeLocal() = 0;
  // More work on the finished index, in one phase of tasks. Prepared() runs once, after all of them.
  virtual size_t PrepareTasks() { return 0; }
  virtual void Prepare(size_t /*task*/) {}
  virtual void Prepared() {}
  // Frees what Prepare() made, once every result is out.
  virtual void Release() {}
  // The output rows of a range. Runs on several contexts at the same time.
  virtual Batch Compute(const Range& range, Local& local, const QueryState& query) const = 0;

  // Calls visit(first, count, series) for each stretch of rows with equal keys. The series is
  // SeriesIndex::none if the right input has none with these keys.
  template <class Visit>
  void ForEachStretch(const Range& range, Local& local, Visit visit) const {
    const auto columns = Columns(range.left);
    std::pmr::vector<uint8_t> changed(range.count, resource_.get());
    MarkSeriesChanges(plan_.left.plan->schema, plan_.left_keys, columns, range.begin, changed);
    std::pmr::vector<uint64_t> firsts(resource_.get());
    for (size_t i = 0; i < range.count; ++i)
      if (changed[i]) firsts.push_back(range.begin + i);
    std::pmr::vector<uint32_t> series(firsts.size(), resource_.get());
    index_->Find(plan_.left_keys, columns, firsts, series, local.lookup);
    for (size_t s = 0; s < firsts.size(); ++s) {
      const auto first = size_t(firsts[s] - range.begin);
      visit(first, (s + 1 < firsts.size() ? size_t(firsts[s + 1] - range.begin) : range.count) - first, series[s]);
    }
  }

  const std::shared_ptr<BudgetResource> resource_;
  const std::shared_ptr<QueryBudget> budget_;
  const JoinPlan& plan_;
  std::optional<SeriesIndex> index_;

 private:
  InvokeResult Build(QueryState& query, OutputState& right, OutputState& output, std::atomic<bool>& built);
  InvokeResult Collect(QueryState& query, OutputState& right, OutputState& output, std::atomic<bool>& built);
  InvokeResult Advance(QueryState& query, OutputState& output, std::atomic<bool>& built);
  InvokeResult Probe(QueryState& query, size_t context, OutputState& left, OutputState& output);
  bool Publish(OutputState& output);
  InvokeResult Finish(OutputState& output);

  const size_t probe_rows_;
  // Whether a context may take rows of the right input.
  std::atomic<bool> collecting_{true};
  // Batches of the right input that came out of order, with their place in it.
  std::pmr::vector<std::pair<uint64_t, std::optional<Batch>>> arrived_;
  // The tasks of a phase that nobody has started, and those that are not finished. The last one to finish
  // starts the next phase.
  std::atomic<size_t> available_{0}, remaining_{0};
  bool preparing_ = false;  // Written between two phases.

  // Protects everything below, apart from the Local of the context that runs.
  std::mutex mutex_;
  std::optional<Batch> current_;
  uint64_t position_ = 0;
  uint64_t assigned_ = 0, published_ = 0;
  std::pmr::vector<std::shared_ptr<Local>> locals_;
  std::pmr::vector<std::optional<Batch>> window_;  // Results by the number of their range.
  bool waiting_ = false;
};

// Runs a SeriesProbe that `make` creates for each execution.
using MakeSeriesProbe = std::function<std::shared_ptr<SeriesProbe>(std::shared_ptr<BudgetResource>, std::shared_ptr<QueryBudget>)>;
Invocation RunSeriesProbe(MakeSeriesProbe make, std::shared_ptr<OutputState> left, std::shared_ptr<OutputState> right,
                          std::shared_ptr<OutputState> output, std::shared_ptr<std::atomic<bool>> built);
}  // namespace quixote::detail
