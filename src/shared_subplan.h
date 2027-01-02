// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <deque>
#include <mutex>
#include "join.h"

namespace quixote::detail {
enum class SetKind { UnionAll, Intersect, IntersectAll, Except, ExceptAll };
struct SetPlan {
  JoinChild left, right;
  SetKind kind;
};

// Independent cursors over one physical BatchSource or PollBatchSource in this execution.
struct SourceReplay {
  size_t AddReader(std::shared_ptr<OutputState> output);
  void Claim(Input& input, const std::shared_ptr<QueryBudget>& budget);
  bool Pull(QueryState& query, const std::shared_ptr<Input>& input, std::optional<Batch>& batch,
            bool& run_poll);
  InvokeResult RunPoll(QueryState& query, const std::shared_ptr<Input>& input);
  void Cancel(Input& input);
  void StopReader(Input& input);

 private:
  struct Reader {
    std::shared_ptr<OutputState> output;
    size_t position = 0;
  };
  bool Stopped() const;
  bool Consumed(size_t ordinal) const;
  void DropConsumed();
  std::mutex mutex_;
  std::vector<Reader> readers_;
  std::shared_ptr<BudgetResource> resource_;
  std::optional<std::pmr::deque<Batch>> batches_;
  std::optional<Batch> pending_;
  std::shared_ptr<PollLease> poll_lease_;
  uint64_t offset_ = 0;
  size_t begin_ = 0;
  bool reading_ = false, eof_ = false, poll_failed_ = false;
  std::atomic<bool> claimed_{false}, cancelled_{false};
};

// One step in a chain of deferred filters. Stores only this step's predicates and shares the
// base stage across the chain so N chained filters use O(N) memory instead of copying all prior
// predicates at every step.
struct DeferredFilter {
  std::shared_ptr<const BoundPlan> base;
  std::vector<Expr> exprs;
  std::vector<std::shared_ptr<const BoundExpr>> bound;
  bool non_throwing = false;
  bool has_predicates = false;
  mutable std::once_flag once;
  mutable std::shared_ptr<const BoundPlan> materialized;
};

// Keep logical parents as well as the eagerly bound, fused physical plan.
// A unary operator only needs rebinding when its input becomes a replay.
struct QueryData {
  SessionBinding binding;
  std::shared_ptr<Input> input;
  std::shared_ptr<const BoundPlan> plan;
  TreePtr<const QueryData> left, right;
  using BindUnary = std::function<BoundPlan(const BoundPlan&)>;
  BindUnary bind;
  // One of the readers of this node takes all of its rows before it gives any. Nothing is lost
  // by evaluating it once in full, even under a LIMIT or in one arm of a UNION ALL, where another
  // reader could stop early or give its first rows sooner.
  bool read_whole = false;
  // The columns that its Arrow data have besides. SQL has names for them. A query over this one has not.
  std::shared_ptr<const std::vector<UnreadColumn>> unread = {};
  std::shared_ptr<const SourceTexts> texts = JoinTexts(left ? left->texts : nullptr, right ? right->texts : nullptr);
  std::shared_ptr<const DeferredFilter> filter = {};
  // A recursion has its seed on the left, no right side and nothing to bind.
  bool IsRecursion() const { return input && input->iterate && left && !right && !bind && !filter; }
  // Stage properties that a filter does not change (schema, upstream, sort/limit/aggregate/values).
  const BoundPlan& StageShape() const { return filter ? *filter->base : *plan; }
  // Full bound plan, materializing a deferred filter chain once in O(chain).
  const std::shared_ptr<const BoundPlan>& Plan() const;
  static std::shared_ptr<QueryData> Derive(std::shared_ptr<const QueryData> parent, BindUnary bind);
  static std::shared_ptr<QueryData> DeriveFilter(std::shared_ptr<const QueryData> parent,
                                                 std::vector<Expr> predicates);
};

// Fewer rows are not worth another thread, which has to be woken for them.
inline constexpr uint64_t kRowsPerContext = 32768;
// So many bytes of text are, also in few rows.
inline constexpr uint64_t kTextPerContext = 64 << 10;
// The change from one arm of a UNION ALL to the next wakes all threads. So many rows take as long as waking one of them,
// and 100 bytes of text count as a row. Waking one takes about 10 microseconds on a machine with 64 cores: 1,000 arms
// took 340 ms with 32 threads. A row takes a tenth of one to one microsecond in a sort, a grouping or a filter.
inline constexpr uint64_t kRowsPerWake = 30;
// How many contexts run a query, unless `options` allow fewer: one for each `kRowsPerContext` rows that a step of it can
// have at most, but no more than there are pieces of work. Batches with long texts count as well, in joins and unions.
// All of them where that is not certain. A query that only hands on columns gets one, or two if `collect` is false,
// because its rows then go to a caller or a file that takes them one batch after the other.
std::size_t InputContexts(const QueryData& query, const ExecutionOptions& options, bool collect = true);
// The same number for joins and unions. The runtime of the native tests sets less, to have several contexts for few rows.
std::atomic<uint64_t>& RowsPerContext();

struct HostFunction;
// A host function that some part of the step of a recursion calls, or null.
const HostFunction* HostFunctionIn(const QueryData& step);

// A part of a query that several others read, and that each of them computes for itself, because its rows would take too much memory.
struct PartNotHeld {
  double rows, bytes;  // by the planner's estimate
  size_t times;        // How often it is computed, at most four times.
};
// What the parts that a query holds only to save time may take together, if their rows cannot go to disk.
inline uint64_t RoomForParts(uint64_t limit) { return limit / 4; }
std::vector<PartNotHeld> PartsNotHeld(const QueryData& query, uint64_t limit);

PreparedPipeline PrepareQuery(const QueryData&, std::shared_ptr<OutputState>, bool collect,
                              size_t contexts, uint64_t limit);
// A plan whose shared parts are found.
struct QueryPlan {
  JoinChild root;
  std::vector<SharedProducer> producers;
};
// What a recursion's step reads in one round: `rows` wherever the plan has `placeholder`.
struct WorkingTable {
  std::shared_ptr<Input> placeholder;
  Table rows;
};
// A recursion with its own results for what it keeps. Each use of a planned one needs that.
std::shared_ptr<const IteratePlan> StartRecursion(const IteratePlan&);
// One run of a plan that runs many times, collected inside the query that a recursion belongs to.
PreparedPipeline PrepareRound(const QueryPlan&, const WorkingTable&, std::shared_ptr<OutputState>, size_t contexts,
                              uint64_t limit, bool spill_enabled);
// How many row groups of files that the application reads `query` can wait for at the same time, but at most `most`.
// 0 if a LIMIT can stop any part of it early, because then it should not read more than it does now.
size_t HostReads(const QueryData& query, size_t most);
// Whether any part of `query` runs code of the application: a source, a function, or a file that it reads. Such code can wait for
// another query.
bool CallsApplication(const QueryData& query);
// Whether a join is anywhere in it.
bool HasJoin(const QueryData& query);
// Whether any part of `query` reads `input`, also in the steps of recursions.
bool ReadsInput(const QueryData& query, const Input& input);
// The parts of a recursion's step to keep from round to round (IteratePlan::kept).
std::vector<std::shared_ptr<const QueryData>> KeptParts(const std::shared_ptr<const QueryData>& step,
                                                        const Input& working);
}  // namespace quixote::detail
