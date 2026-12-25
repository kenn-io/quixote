// SPDX-License-Identifier: MIT
#include <array>
#include <iostream>
#include <latch>
#include "array_fixture.h"
#include "pipeline.h"
#include "runtime.h"
#include "quixote/query.h"
#include "quixote/error.h"
#include "runtime_factory.h"
#include "scan_predicate.h"

using namespace quixote;
using namespace quixote::detail;

void FailureAndCancellationStayBounded(bool cancel) {
  const Schema schema{{{"x", Type::Decimal128(38, 0), false, {}}}, {}};
  std::vector<Cell> values(32769, 1);
  values.back() = 2;
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 8 << 20);
  auto input = std::make_shared<Input>(Table::FromBatches(schema,
      {FixtureBatch(schema, {values})}));
  auto plan = std::make_shared<BoundPlan>(BindSelect(BindFilter(BindInput(schema), Lit(true)),
      {Col("x").Multiply(LitDecimal("99999999999999999999999999999999999999"))}));
  auto output = std::make_shared<OutputState>();
  std::latch entered(1), release(1);
  int calls = 0;
  bool failed_first = false;
  auto query = RuntimeAccess::Start(session,
      [&, body = MakePipeline(input, plan, output, true, 1, 8 << 20).invoke](QueryState& q, std::size_t index) {
        const bool first = ++calls == 1;
        InvokeResult result;
        try { result = body(q, index); }
        catch (...) {
          if (first) { failed_first = true; entered.count_down(); release.wait(); }
          throw;
        }
        if (first) { entered.count_down(); release.wait(); }
        return result;
      }, {}, [output] { output->Fail(); }, 1);
  entered.wait();
  if (cancel) query->Cancel();
  release.count_down();
  bool expected_error = false;
  try { query->Wait(); }
  catch (const EngineError& e) {
    expected_error = e.code() == (cancel ? ErrorCode::Cancelled : ErrorCode::Invalid);
  }
  CHECK(!failed_first && expected_error && calls == (cancel ? 1 : 2));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().imported_logical_bytes == 0);
}

void OrderedNullableRanges(std::size_t workers, std::size_t contexts) {
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  std::vector<Cell> values(32769, 7);
  values[32767] = {};
  values.back() = 9;
  auto runtime = MakeTestRuntime({workers, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{}}), FixtureBatch(schema, {values}, 3, true),
      FixtureBatch(schema, {{}}), FixtureBatch(schema, {{11, {}, 13}}, 7, true),
      FixtureBatch(schema, {{}})}));
  auto query = input.Filter(Lit(true)).Select({Col("x").Add(Lit(int64_t{1})),
                                             Col("x").Less(Lit(int64_t{10}))});
  auto result = query.Collect({.max_contexts = contexts});
  std::vector<Cell> expected(32772, 8);
  expected[32767] = {}; expected[32768] = 10;
  expected[32769] = 12; expected[32770] = {}; expected[32771] = 14;
  CHECK(Values(result) == expected);
  std::vector<Cell> flags(32772, 1);
  flags[32767] = {}; flags[32768] = 1;
  flags[32769] = 0; flags[32770] = {}; flags[32771] = 0;
  CHECK(Values(result, 1) == flags);
  auto empty = input.Filter(Lit(false)).Collect({.max_contexts = contexts});
  CHECK(empty.num_rows() == 0 && empty.schema() == schema);
  auto small = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{42}})}))
      .Filter(Lit(true)).Collect({.max_contexts = contexts});
  CHECK(Values(small) == (std::vector<Cell>{42}));
  auto no_rows = session.FromTable(Table::FromBatches(schema, {}))
      .Filter(Lit(true)).Collect({.max_contexts = contexts});
  CHECK(no_rows.num_rows() == 0 && no_rows.schema() == schema);
  bool exhausted = false;
  try { (void)query.Collect({.memory_limit = 8 << 10, .max_contexts = contexts}); }
  catch (const EngineError& e) { exhausted = e.code() == ErrorCode::ResourceLimit; }
  CHECK(exhausted);
  runtime->Close();
  CHECK(Values(result) == expected);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Simple conditions go before the first costly one, and none passes one that can fail. All others stay as written.
void SimpleConditionsGoFirst() {
  const Schema schema{{{"x", Type::Int64, true, {}}, {"s", Type::Utf8, true, {}}}, {}};
  // A letter for each condition.
  const auto order = [&](const std::vector<Expr>& conditions) {
    auto plan = BindInput(schema);
    for (const auto& condition : conditions) plan = BindFilter(plan, condition);
    if (auto ordered = OrderConditions(plan.predicates)) plan.predicates = *ordered;
    std::string result;
    for (const auto& e : plan.predicates) {
      switch (e->op) {
        case Op::RegexpLike: result += 'R'; break;
        case Op::Contains: result += 'S'; break;
        case Op::And: result += '&'; break;
        case Op::IsNull: result += 'N'; break;
        case Op::Less: result += e->left->op == Op::Column ? 'X' : 'L'; break;
        case Op::Equal: result += e->left->op == Op::Column ? 'T' : e->left->op == Op::Modulo ? 'M' : 'C'; break;
        default: result += '?';
      }
    }
    return result;
  };
  const auto number = [](int64_t value) { return Lit(value); };
  const auto s = Col("s"), x = Col("x");
  const auto regex = s.RegexpLike("a+b"), search = s.Contains("ab"), text = s.Equal(LitUtf8("ab")), null = s.IsNull();
  const auto length = number(3).Less(s.Length()), modulo = x.Modulo(number(7)).Equal(number(1));
  const auto range = x.Less(number(5)), equal = x.Equal(number(5)), cast = s.Cast(Type::Int64).Equal(number(1));
  CHECK(order({regex, length, search, text, modulo, null, range}) == "NXRLSTM");
  CHECK(order({search, range}) == "XS" && order({length, range}) == "XL" && order({text, regex, equal}) == "TTR");
  // Any other order can be the good one, so it stays.
  CHECK(order({modulo, range}) == "MX" && order({text, range}) == "TX" && order({null, search}) == "NS");
  CHECK(order({length, search}) == "LS" && order({regex, length}) == "RL" && order({regex, modulo}) == "RM");
  CHECK(order({regex, x.Cast(Type::Float64).Less(Lit(5.0))}) == "RL");
  // Not past a condition that can fail, nor the other way round.
  CHECK(order({regex, range, cast, length, equal}) == "XRCTL");
  CHECK(order({cast, range}) == "CX" && order({regex, cast, range}) == "RCX");
  // An AND comes apart only for a simple part behind a costly one, and only if no part can fail. The costly parts
  // stay together, because one condition computes what they share only once.
  CHECK(order({regex.And(range)}) == "XR" && order({range.And(regex)}) == "&" && order({regex.And(cast).And(range)}) == "&");
  CHECK(order({range.And(null)}) == "&" && order({s.Upper().Equal(LitUtf8("A")).And(s.Upper().Equal(LitUtf8("B")))}) == "&");
  CHECK(order({s.Upper().Equal(LitUtf8("A")).And(range).And(s.Upper().Equal(LitUtf8("B")))}) == "X&");
  CHECK(order({regex.And(range).And(length).And(null)}) == "&&" && order({regex, length.And(range)}) == "XRL");
}

int main() {
  try {
    SimpleConditionsGoFirst();
    FailureAndCancellationStayBounded(false);
    FailureAndCancellationStayBounded(true);
    for (auto workers : {1U, 4U})
      for (auto contexts : {1U, 8U, 32U}) OrderedNullableRanges(workers, contexts);
    Schema schema;
    for (int i = 0; i < 1000; ++i)
      schema.fields.push_back({"c" + std::to_string(i), Type::Int64, false, {}});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    const std::array<int64_t, 4> values{0, 1, 2, 3};
    auto data = Buffer::Copy(budget, std::as_bytes(std::span(values)));
    auto batch = MakeBatch(budget, schema, 4, std::vector<Column>(1000, Column{data, {}, 0}));
    ExportBatch(batch);
    budget->Close();
    auto runtime = MakeTestRuntime({1, 1, 4 << 20});
    Session session(runtime, 64 << 10);
    auto query = session.FromTable(Table::FromBatches(schema, {batch}))
        .Filter(Col("c0").Less(Lit(int64_t{2})))
        .Select({Col("c0").Add(Col("c1"))});
    auto result = query.Collect({.max_contexts = 1});
    runtime->Close();
    CHECK(Values(result) == (std::vector<Cell>{0, 2}));
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
    CHECK(stats.imported_logical_bytes == 0);
    std::cout << "wide input fits a 64 KiB query budget\n";
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
