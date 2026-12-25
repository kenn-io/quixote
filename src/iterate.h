// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>
#include "grouping.h"
#include "pipeline.h"
#include "shared_subplan.h"

namespace quixote::detail {
// A recursion: the rows of `seed`, then those of `step`, which runs in rounds. Each round reads
// the rows that the round before it added, and the first round to add none is the last.
struct IteratePlan {
  JoinChild seed;
  std::shared_ptr<const QueryData> step;
  // What `step` reads as the rows of the round before.
  std::shared_ptr<Input> working;
  // Leave out a row that is there already. Nulls are equal.
  bool distinct;
  // The parts of `step` that are the same in every round and take work, or can be read only once.
  std::vector<std::shared_ptr<const QueryData>> kept;

  // Planning a query adds the rest. `inputs` are the plans of the kept parts, `borrowed` those whose rows
  // another part of the query has as well, and `round` is the plan of the step that reads both.
  std::vector<SharedProducer> inputs;
  std::vector<std::shared_ptr<SharedResult>> borrowed;
  QueryPlan round;
};

// How many rows a round has for each context that runs it. They are those that the step reads from
// tables and files, and those that the round before gave. A test sets less, to have several contexts
// in a small round.
std::atomic<uint64_t>& RoundRowsPerContext();

// Runs a recursion as one stage of a query, on the contexts and the budget of that query. The seed and
// the inputs of the step come from the stages before it. Each round is a pipeline of its own. It is over
// when it has all of its rows, no context is inside it and none of its reads is in flight. One context at
// a time then does the work between two rounds.
class Iteration {
 public:
  // `kept` has the parts of the step that are the same in every round. `quota` is the number of rows that the
  // consumer needs, if that is known.
  Iteration(std::shared_ptr<const IteratePlan> plan, std::shared_ptr<OutputState> seed,
            std::vector<SharedReader> kept, std::shared_ptr<OutputState> output, Schema schema, size_t contexts, uint64_t limit,
            std::optional<uint64_t> quota, bool spill_enabled);
  InvokeResult Invoke(QueryState& query, size_t context);
  // Nobody needs more rows. Tells that to the application, if a round waits for it. On any thread.
  void RequestCancel() noexcept;

 private:
  struct Round {
    std::shared_ptr<OutputState> output = std::make_shared<OutputState>();
    PreparedPipeline pipeline;
    // Each context runs its own copy, as in a query.
    std::vector<Invocation> invocations;
  };
  enum class Phase { Seed, Open, Run, Absorb, Reduce, Emit, Done };

  bool Enter();
  bool Leave();
  InvokeResult Between(QueryState& query, size_t context);
  size_t RoundContexts();
  InvokeResult TakeSeed(QueryState& query);
  void WakeForParts(QueryState& query);
  void Open(QueryState& query, size_t context);
  void Retire(QueryState& query);
  void EndRound(QueryState& query, std::span<const Batch> batches);
  void Absorb(QueryState& query);
  void Reduce(QueryState& query);
  InvokeResult Emit(QueryState& query);
  void SetRows(std::pmr::vector<Batch> batches);
  void Finish();

  const std::shared_ptr<const IteratePlan> plan_;
  const std::shared_ptr<OutputState> seed_, output_;
  const Schema schema_;
  const size_t contexts_;
  const uint64_t limit_;
  std::optional<uint64_t> quota_;
  const bool spill_enabled_;
  // The recursion is a reader of its own, so that no round is the last one. Empty once it is over.
  std::vector<SharedReader> kept_;
  // How many of them the rounds have asked for.
  std::atomic<size_t> asked_{0};
  // The rows that the step reads besides those of the round before, or nothing if a file does not say or
  // a kept part is not there yet.
  std::optional<uint64_t> step_rows_;
  bool parts_ready_ = false;

  // The contexts inside the round, times two, and whether it is closed to others.
  static constexpr uint64_t kClosed = 1, kInside = 2;
  std::atomic<uint64_t> gate_{kClosed};
  std::unique_ptr<Round> round_;
  std::mutex cancel_mutex_;
  std::shared_ptr<const std::function<void()>> cancel_round_;  // Null between two rounds.
  bool cancelled_ = false;
  // Whether a context is still inside the round since its last call, because of a read.
  struct alignas(64) Held { bool value = false; };
  std::vector<Held> held_;

  // How many contexts run this round and the work after it. The others stay out of the way, because
  // waking them costs more than most rounds.
  std::atomic<size_t> team_;
  // True while the work between two rounds waits for a context. Whoever sets it to false owns
  // everything below.
  std::atomic<bool> between_{true};
  Phase phase_ = Phase::Seed;
  std::shared_ptr<BudgetResource> resource_;
  // The rows of a round: those that it gave, until Absorb or SetRows has them, and those that it added.
  std::optional<std::pmr::vector<Batch>> batches_;
  std::optional<Table> rows_;
  size_t next_batch_ = 0;
  uint64_t given_ = 0;
  bool seeded_ = false;
  // For `distinct`: every row so far, as groups in the order of their arrival.
  BoundPlan set_plan_;
  GroupContext set_;
  std::optional<KernelScratch> scratch_;
  size_t reduced_ = 0;
};
}  // namespace quixote::detail
