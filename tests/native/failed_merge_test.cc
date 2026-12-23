// SPDX-License-Identifier: MIT
// A context can run out of memory while it holds the lock of a grouping. Those that wait for the
// lock then get it before the runtime has the error and stops the query. The groups can be half
// prepared for the merge at that moment, so none of them may go on.
#include "check.h"
#include "grouping.h"
#include "kernels_ext.h"
#include "pipeline.h"
#include "quixote/query.h"
#include "radix_group.h"
#include "runtime.h"
#include "utf8.h"

#include <cstring>
#include <functional>
#include <iostream>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr size_t kContexts = 4, kBatches = 16, kRows = 4096;
constexpr uint64_t kLimit = 64 << 20;

struct Case {
  const char* name;
  std::vector<Type> types;
  // The value of a column in a row, given the number of the row.
  std::function<int64_t(size_t column, int64_t row)> cell;
  size_t keys;  // The first columns.
  std::vector<Expr> aggregates;
  size_t groups;
};

Table MakeInput(const Case& test, const Schema& schema) {
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  std::vector<Batch> batches;
  for (size_t b = 0; b < kBatches; ++b) {
    const auto row = [&](size_t i) { return static_cast<int64_t>(b * kRows + i); };
    batches.push_back(BuildBatch(budget, schema, kRows, [&](size_t c) -> Column {
      if (schema.fields[c].type == Type::Utf8) {
        std::vector<std::string> text(kRows);
        for (size_t i = 0; i < kRows; ++i) text[i] = "text " + std::to_string(test.cell(c, row(i)));
        return MakeStrings(budget, kRows, 4, [&](size_t i) { return StringValue(text[i]); });
      }
      auto values = MutableBuffer::Allocate(budget, kRows * sizeof(int64_t));
      for (size_t i = 0; i < kRows; ++i) {
        const int64_t value = test.cell(c, row(i));
        std::memcpy(values.data() + i * sizeof(value), &value, sizeof(value));
      }
      return {std::move(values).Freeze(), {}};
    }));
  }
  return Table::FromBatches(schema, std::move(batches));
}

// The contexts take the input in turn. Then each step has `left` bytes until one of them fails.
// Returns whether that happened.
bool Run(const std::shared_ptr<const BoundPlan>& plan, const Table& input, size_t groups, uint64_t left,
         const std::string& directory) {
  // One thread, so the steps never overlap and the variables below need no lock.
  auto runtime = Runtime::Make({1, 1, kLimit + (4 << 20), directory});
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
    CHECK(error.empty() && rows == groups);
  } catch (const EngineError& e) {
    CHECK(!error.empty() && e.what() == error);
  }
  CHECK(went_on == 0);
  return !error.empty();
}

void OthersLeaveAGroupingThatFailed(const std::string& directory) {
  // Scattered, and as many different values as rows.
  const auto mixed = [](int64_t v) { return static_cast<int64_t>((static_cast<uint64_t>(v) * 2654435761U) & 0xffffffff); };
  // One context counts in a hash table and the others in arrays.
  const auto mostly_dense = [](size_t, int64_t row) { return row == 100 ? int64_t{1} << 40 : row * 7919 % 60'000; };
  const auto sum = [](const char* name) { return Col(name).Sum(); };
  const std::vector<Case> cases{
      {"counts", {Type::Int64}, mostly_dense, 1, {CountRows()}, 60'001},
      {"distinct values", {Type::Int64}, mostly_dense, 1, {}, 60'001},
      {"ranges of a sorted key", {Type::Int64, Type::Utf8, Type::Int64, Type::Int64},
       [](size_t c, int64_t row) { return c == 0 ? row / 3 : c == 1 ? row % 3 : row; }, 3, {sum("c3")}, kBatches * kRows},
      {"a sorted key", {Type::Int64, Type::Int64}, [](size_t, int64_t row) { return row; }, 1, {sum("c1")},
       kBatches * kRows},
      {"text", {Type::Utf8, Type::Int64}, [](size_t, int64_t row) { return row; }, 1, {sum("c1")}, kBatches * kRows},
      {"two numbers", {Type::Int64, Type::Int64, Type::Int64}, [&](size_t c, int64_t row) { return c == 2 ? row : mixed(row + int64_t(c)); },
       2, {sum("c2"), CountRows()}, kBatches * kRows},
  };
  // Not in partitions, which need no merge at the end.
  PartitionedGroupingActivationGroups().store(SIZE_MAX / 2);
  for (const auto& test : cases) {
    Schema schema;
    for (size_t c = 0; c < test.types.size(); ++c) schema.fields.push_back({"c" + std::to_string(c), test.types[c], false, {}});
    std::vector<Expr> keys;
    for (size_t c = 0; c < test.keys; ++c) keys.push_back(Col(schema.fields[c].name));
    const auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), keys, test.aggregates));
    const auto input = MakeInput(test, schema);
    size_t failures = 0;
    for (uint64_t left = 0;; left = 3 * left + 64) {
      try {
        if (!Run(plan, input, test.groups, left, directory)) break;
        ++failures;
      } catch (const std::exception&) {
        std::cerr << test.name << (directory.empty() ? "" : ", with a spill directory") << ", " << left << " bytes left\n";
        throw;
      }
    }
    CHECK(failures > 0);
  }
  PartitionedGroupingActivationGroups().store(0);
}
}  // namespace

int main() {
  try {
    OthersLeaveAGroupingThatFailed({});
    const auto directory = MakeTestDirectory("quixote-failed-merge");
    OthersLeaveAGroupingThatFailed(directory.string());
    std::filesystem::remove_all(directory);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
  return 0;
}
