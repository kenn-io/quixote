// SPDX-License-Identifier: MIT
// A context can run out of memory while it holds the lock of a grouping. Those that wait for the
// lock then get it before the runtime has the error and stops the query. The groups can be half
// prepared for the merge at that moment, so none of them may go on.
#include "check.h"
#include "pipeline.h"
#include "quixote/query.h"
#include "runtime.h"

#include <cstring>
#include <iostream>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr size_t kContexts = 4, kBatches = 8, kRows = 256;
constexpr uint64_t kLimit = 16 << 20;

const Schema kSchema{{{"k", Type::Int64, false, {}}}, {}};

// 1,001 different keys. One is far off, so the context that meets it groups in a hash table, and
// the others in arrays.
Table MakeInput() {
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  std::vector<Batch> batches;
  for (size_t b = 0; b < kBatches; ++b)
    batches.push_back(BuildBatch(budget, kSchema, kRows, [&](size_t) -> Column {
      auto keys = MutableBuffer::Allocate(budget, kRows * sizeof(int64_t));
      for (size_t i = 0; i < kRows; ++i) {
        const auto row = static_cast<int64_t>(b * kRows + i);
        const int64_t key = row == 100 ? int64_t{1} << 40 : row * 7919 % 1000;
        std::memcpy(keys.data() + i * sizeof(key), &key, sizeof(key));
      }
      return {std::move(keys).Freeze(), {}};
    }));
  return Table::FromBatches(kSchema, std::move(batches));
}

// The contexts take the input in turn. Then each step has `left` bytes until one of them fails.
// Returns whether that happened.
bool Run(const std::shared_ptr<const BoundPlan>& plan, const Table& input, uint64_t left) {
  // One thread and no spill directory, so nothing runs beside a step.
  auto runtime = Runtime::Make({1, 1, kLimit + (4 << 20)});
  Session session(runtime, kLimit);
  auto output = std::make_shared<OutputState>();
  output->ordered_output = false;
  size_t fed = 0, rows = 0, went_on = 0;
  std::string error;
  const auto query = RuntimeAccess::Start(session,
      [&, invoke = MakePipeline(std::make_shared<Input>(input), plan, output, false, kContexts, kLimit).invoke](
          QueryState& state, size_t index) {
    if (fed < kBatches) {
      if (index != fed % kContexts) return InvokeResult::Waiting;
      invoke(state, index);
      ++fed;
      state.Wake();
      return InvokeResult::Ready;
    }
    // Takes the rest of the memory during the step.
    struct Others {
      BudgetState& budget;
      uint64_t bytes;
      Others(BudgetState& budget, uint64_t left)
          : budget(budget), bytes(budget.Available() > left ? budget.Available() - left : 0) { budget.Reserve(bytes); }
      ~Others() { budget.ReleaseWorking(bytes); }
    };
    InvokeResult result;
    try {
      const Others others(*state.budget()->state(), left);
      result = invoke(state, index);
    } catch (const EngineError& e) {
      CHECK(e.code() == ErrorCode::ResourceLimit);
      error = e.what();
      // The lock is free, and the runtime does not know the error yet.
      for (size_t i = 1; i < 20 * kContexts; ++i)
        if (i % kContexts) went_on += invoke(state, (index + i) % kContexts) != InvokeResult::Waiting;
      throw;
    }
    std::lock_guard lock(output->mutex);
    bool wake = false;
    while (const auto batch = output->TakeBatch(&wake)) rows += batch->num_rows();
    if (wake) state.Wake();
    return result;
  }, {}, {}, kContexts);
  try {
    query->Wait();
    CHECK(error.empty() && rows == 1001);
  } catch (const EngineError& e) {
    CHECK(!error.empty() && e.what() == error);
  }
  CHECK(went_on == 0);
  return !error.empty();
}

void OthersLeaveAGroupingThatFailed(const std::vector<Expr>& aggregates) {
  const auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(kSchema), {Col("k")}, aggregates));
  const auto input = MakeInput();
  size_t failures = 0;
  for (uint64_t left = 0; Run(plan, input, left); left = 3 * left + 64) ++failures;
  CHECK(failures > 0);
}
}  // namespace

int main() {
  try {
    OthersLeaveAGroupingThatFailed({CountRows()});
    OthersLeaveAGroupingThatFailed({});
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
  return 0;
}
