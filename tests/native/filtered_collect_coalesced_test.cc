// SPDX-License-Identifier: MIT
#include <array>
#include <iostream>
#include <latch>
#include "array_fixture.h"
#include "pipeline.h"
#include "runtime.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::detail;

const Schema schema{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}}}, {}};

void ScatteredOutputHasExactTail() {
  std::vector<Cell> x(1000123, 1), y;
  y.reserve(x.size());
  for (std::size_t i = 0; i < x.size(); ++i) {
    if (i < 13 || i % 7 == 0) x[i] = -1;
    y.push_back(static_cast<int64_t>(i));
  }
  auto runtime = MakeTestRuntime({1, 1, 128 << 20});
  Session session(runtime, 64 << 20);
  auto result = session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {x, y}, 7, true)}))
      .Filter(Col("x").Less(Lit(int64_t{0})))
      .Select({Col("x").Add(Col("y"))}).Collect({.max_contexts = 1});
  CHECK(result.num_rows() == 142886);
  CHECK(result.batches().size() == 2);
  CHECK(result.batches()[0].num_rows() == 131072);
  CHECK(result.batches()[1].num_rows() == 11814);
  const auto stats = runtime->stats();
  CHECK(stats.held_bytes >= 142886 * 8);
  CHECK(stats.held_bytes < 142886 * 8 + (64 << 10));
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  CHECK(stats.imported_logical_bytes == 0);
  runtime->Close();
  const auto values = Values(result);
  for (std::size_t i = 0; i < values.size(); ++i)
    CHECK(values[i] == (i < 13 ? static_cast<int64_t>(i) - 1 :
                       13 + 7 * static_cast<int64_t>(i - 13)));
}

void ContextsPreserveInputOrder() {
  std::vector<Cell> x(1050007, -1), y;
  y.reserve(x.size());
  for (std::size_t i = 0; i < x.size(); ++i) y.push_back(static_cast<int64_t>(i) + 1);
  auto runtime = MakeTestRuntime({4, 1, 128 << 20});
  Session session(runtime, 64 << 20);
  auto result = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{}, {}}),
      FixtureBatch(schema, {{x.begin(), x.begin() + 700003}, {y.begin(), y.begin() + 700003}}, 3, true),
      FixtureBatch(schema, {{}, {}}),
      FixtureBatch(schema, {{x.begin() + 700003, x.end()}, {y.begin() + 700003, y.end()}}, 9, true),
      FixtureBatch(schema, {{}, {}})}))
      .Filter(Col("x").Equal(Lit(int64_t{-1})))
      .Select({Col("x").Add(Col("y"))}).Collect({.max_contexts = 4});
  CHECK(result.num_rows() == 1050007 && result.batches().size() == 12);
  const auto values = Values(result);
  for (std::size_t i = 0; i < values.size(); ++i) CHECK(values[i] == static_cast<int64_t>(i));
  CHECK(runtime->stats().held_bytes < 1050007 * 8 + (64 << 10));
  runtime->Close();
}

void AliasedAddition(bool fits) {
  std::vector<Cell> x(262151, -1);
  for (std::size_t i = 0; i < x.size(); i += 2) x[i] = INT64_MIN / 2;
  if (!fits) x[200000] = INT64_MIN / 2 - 1;
  auto input = FixtureBatch(schema, {x, x}, 5, true);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const auto column = Columns(input)[0];
  const std::array<Column, 2> aliases{column, column};
  input = MakeBatch(budget, schema, x.size(), aliases);
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, {input}))
      .Filter(Col("x").Less(Lit(int64_t{0}))).Select({Col("x").Add(Col("y"))});
  if (!fits) {
    std::string message;
    try { (void)query.Collect({.max_contexts = 1}); }
    catch (const EngineError& error) { message = error.what(); }
    CHECK(message.starts_with("integer overflow: a result of + does not fit into int64"));
    runtime->Close();
    return;
  }
  auto result = query.Collect({.max_contexts = 1});
  CHECK(result.batches().size() == 3 && result.num_rows() == 262151);
  const auto values = Values(result);
  for (std::size_t i = 0; i < values.size(); ++i) CHECK(values[i] == (i % 2 ? -2 : INT64_MIN));
  CHECK(runtime->stats().held_bytes < 262151 * 8 + (64 << 10));
  runtime->Close();
}

void TightBudgetDoesNotReserveChunkSlack() {
  std::vector<Cell> x(1048576, -1), y(x.size(), 2);
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 9 << 20);
  auto result = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {x, y})}))
      .Filter(Col("x").Less(Lit(int64_t{0})))
      .Select({Col("x").Add(Col("y"))}).Collect({.max_contexts = 1});
  CHECK(result.num_rows() == 1048576);
  const auto values = Values(result);
  for (const auto value : values) CHECK(value == 1);
  CHECK(runtime->stats().held_bytes < (9 << 20));
  runtime->Close();
}

void CancellationDrainsMutableOutput(bool copying_tail) {
  std::vector<Cell> x(100000, -1), y(x.size(), 2);
  for (std::size_t i = 1; i < x.size(); i += 2) x[i] = 1;
  auto input = std::make_shared<Input>(Table::FromBatches(schema, {FixtureBatch(schema, {x, y})}));
  auto plan = std::make_shared<BoundPlan>(BindSelect(
      BindFilter(BindInput(schema), Col("x").Less(Lit(int64_t{0}))),
      {Col("x").Add(Col("y"))}));
  auto output = std::make_shared<OutputState>();
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  std::latch entered(1), release(1);
  int calls = 0;
  bool published = false;
  auto query = RuntimeAccess::Start(session,
      [&, body = MakePipeline(input, plan, output, true, 1, 32 << 20).invoke](QueryState& q, std::size_t index) {
        const auto result = body(q, index);
        ++calls;
        { std::lock_guard lock(output->mutex); published = output->table.has_value(); }
        if (calls == (copying_tail ? 5 : 1) || published) {
          entered.count_down();
          release.wait();
        }
        return result;
      }, {}, [output] { output->Fail(); }, 1);
  entered.wait();
  query->Cancel();
  release.count_down();
  bool cancelled = false;
  try { query->Wait(); }
  catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && !published && calls == (copying_tail ? 5 : 1));
  const auto stats = runtime->stats();
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  CHECK(stats.imported_logical_bytes == 0 && stats.held_bytes == 0);
  runtime->Close();
}

int main() try {
  ScatteredOutputHasExactTail();
  ContextsPreserveInputOrder();
  AliasedAddition(true);
  AliasedAddition(false);
  TightBudgetDoesNotReserveChunkSlack();
  CancellationDrainsMutableOutput(false);
  CancellationDrainsMutableOutput(true);
  std::cout << "coalesced collection preserves values, capacities and cancellation\n";
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
