// SPDX-License-Identifier: MIT
#include <array>
#include <cmath>
#include <cstdint>
#include <iostream>
#include <optional>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "expression.h"
#include "kernels.h"
#include "kernels_visit.h"
#include "nested.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {

ErrorCode Fails(const auto& fn) {
  try {
    fn();
    return ErrorCode::Internal;
  } catch (const EngineError& e) {
    return e.code();
  }
}

void ListsStructsMapsAndOrder(Session& session) {
  session.Execute(
      "CREATE TABLE nested_t AS "
      "SELECT id, l, s, m, f, t, b FROM ("
      "  SELECT 1 AS id, [1, 2] AS l, {'a': 1, 'b': 'x'} AS s, MAP(['k'], [1]) AS m, "
      "         [0.0, 1.5] AS f, ['alpha', 'beta'] AS t, [true, false] AS b "
      "  UNION ALL SELECT 2, [1, NULL], {'a': 1, 'b': NULL}, MAP(['k'], [NULL]), "
      "         [-0.0, 1.5], ['alpha', NULL], [true, NULL] "
      "  UNION ALL SELECT 3, CAST([] AS BIGINT[]), {'a': NULL, 'b': 'x'}, MAP(CAST([] AS VARCHAR[]), CAST([] AS BIGINT[])), "
      "         [CAST('NaN' AS DOUBLE), 1.5], CAST([] AS VARCHAR[]), CAST([] AS BOOLEAN[]) "
      "  UNION ALL SELECT 4, [1, 3], {'a': 2, 'b': 'a'}, MAP(['k', 'z'], [1, 2]), "
      "         [CAST('Inf' AS DOUBLE), 1.5], ['alpha', 'gamma'], [true, true] "
      "  UNION ALL SELECT 5, CAST(NULL AS BIGINT[]), CAST(NULL AS STRUCT(a BIGINT, b VARCHAR)), "
      "         CAST(NULL AS MAP(VARCHAR, BIGINT)), CAST(NULL AS DOUBLE[]), "
      "         CAST(NULL AS VARCHAR[]), CAST(NULL AS BOOLEAN[]) "
      "  UNION ALL SELECT 6, [NULL], {'a': NULL, 'b': NULL}, MAP(['a'], [0]), "
      "         [CAST('-Inf' AS DOUBLE), 1.5], [''], [false] "
      ") AS src");

  // Compare constant expressions against materialized constant columns across every operator.
  const std::vector<std::pair<std::string, std::string>> cases = {
      {"l", "[1, 2]"},
      {"l", "[1, NULL]"},
      {"l", "CAST([] AS BIGINT[])"},
      {"l", "[NULL]"},
      {"l", "CAST(NULL AS BIGINT[])"},
      {"s", "{'a': 1, 'b': 'x'}"},
      {"s", "{'a': 1, 'b': CAST(NULL AS VARCHAR)}"},
      {"s", "{'a': CAST(NULL AS BIGINT), 'b': CAST(NULL AS VARCHAR)}"},
      {"s", "CAST(NULL AS STRUCT(a BIGINT, b VARCHAR))"},
      {"m", "MAP(['k'], [1])"},
      {"m", "MAP(['k'], [CAST(NULL AS BIGINT)])"},
      {"m", "MAP(CAST([] AS VARCHAR[]), CAST([] AS BIGINT[]))"},
      {"f", "[0.0, 1.5]"},
      {"f", "[-0.0, 1.5]"},
      {"f", "[CAST('NaN' AS DOUBLE), 1.5]"},
      {"f", "[CAST('Inf' AS DOUBLE), 1.5]"},
      {"t", "['alpha', 'beta']"},
      {"t", "['alpha', CAST(NULL AS VARCHAR)]"},
      {"t", "CAST([] AS VARCHAR[])"},
      {"t", "['']"},
      {"b", "[true, false]"},
      {"b", "[true, CAST(NULL AS BOOLEAN)]"},
      {"b", "CAST([] AS BOOLEAN[])"},
  };
  const std::array<const char*, 8> ops = {
      "=", "<>", "<", "<=", ">", ">=", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"};

  for (const auto& [col, lit] : cases) {
    for (const char* op : ops) {
      // Column on LHS, constant on RHS.
      const auto got_rhs = session.Sql(
          "SELECT " + col + " " + op + " " + lit + " AS r FROM nested_t ORDER BY id").Collect();
      const auto ref_rhs = session.Sql(
          "SELECT " + col + " " + op + " c AS r FROM (SELECT id, " + col + ", " + lit + " AS c FROM nested_t) AS x ORDER BY id").Collect();
      CHECK(Values(got_rhs, 0) == Values(ref_rhs, 0));

      // Constant on LHS, column on RHS.
      const auto got_lhs = session.Sql(
          "SELECT " + lit + " " + op + " " + col + " AS r FROM nested_t ORDER BY id").Collect();
      const auto ref_lhs = session.Sql(
          "SELECT c " + std::string(op) + " " + col + " AS r FROM (SELECT id, " + col + ", " + lit + " AS c FROM nested_t) AS x ORDER BY id").Collect();
      CHECK(Values(got_lhs, 0) == Values(ref_lhs, 0));
    }
  }

  // Constant vs constant directly.
  const auto cc = session.Sql(
      "SELECT [1, NULL] = [1, NULL] AS a, "
      "       [-0.0] = [0.0] AS b, "
      "       [CAST('NaN' AS DOUBLE)] = [CAST('NaN' AS DOUBLE)] AS c, "
      "       [1, 2] < [1, NULL] AS d, "
      "       CAST([] AS BIGINT[]) < [1] AS e, "
      "       CAST(NULL AS BIGINT[]) IS NOT DISTINCT FROM CAST(NULL AS BIGINT[]) AS f, "
      "       CAST(NULL AS BIGINT[]) IS DISTINCT FROM CAST([] AS BIGINT[]) AS g").Collect();
  for (size_t i = 0; i < 7; ++i) CHECK(Values(cc, i) == std::vector<Cell>{1});
}

void InAndSimpleCaseAndErrors(Session& session) {
  // IN with multiple constants, NULL inside list, NULL as IN item, constant LHS, and dynamic fallback.
  const auto in_out = session.Sql(
      "SELECT id, "
      "       l IN ([1, 2], [1, NULL]) AS a, "
      "       l IN ([1, 2], CAST(NULL AS BIGINT[])) AS b, "
      "       l IN (CAST([] AS BIGINT[]), [99]) AS c, "
      "       [1, 2] IN (l, [99]) AS d, "
      "       l IN ([id, 2], [1, NULL]) AS e, "
      "       f IN ([-0.0, 1.5], [CAST('NaN' AS DOUBLE), 1.5]) AS fn "
      "FROM nested_t ORDER BY id").Collect();
  CHECK(Values(in_out, 1) == (std::vector<Cell>{1, 1, 0, 0, std::nullopt, 0}));
  CHECK(Values(in_out, 2) == (std::vector<Cell>{1, std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt}));
  CHECK(Values(in_out, 3) == (std::vector<Cell>{0, 0, 1, 0, std::nullopt, 0}));
  CHECK(Values(in_out, 4) == (std::vector<Cell>{1, 0, 0, 0, std::nullopt, 0}));
  CHECK(Values(in_out, 5) == (std::vector<Cell>{1, 1, 0, 0, std::nullopt, 0}));
  CHECK(Values(in_out, 6) == (std::vector<Cell>{1, 1, 1, 0, std::nullopt, 0}));

  // Searched CASE and Simple CASE (both scalar and nested results, plus constant LHS with dynamic WHEN).
  const auto case_out = session.Sql(
      "SELECT id, "
      "       CASE WHEN l = [1, 2] THEN 10 WHEN l = [1, NULL] THEN 20 ELSE 0 END AS searched, "
      "       CASE l WHEN [1, 2] THEN 10 WHEN [1, NULL] THEN 20 WHEN CAST([] AS BIGINT[]) THEN 30 ELSE 0 END AS simple_i, "
      "       CASE l WHEN [1, 2] THEN 'hit' WHEN CAST(NULL AS BIGINT[]) THEN 'never' ELSE 'miss' END AS simple_s, "
      "       CASE [1, 2] WHEN [id, 2] THEN 1 ELSE 0 END AS const_lhs_dyn, "
      "       (CASE l WHEN [1, 2] THEN [10] WHEN [1, NULL] THEN [20] ELSE CAST([] AS BIGINT[]) END) = [20] AS simple_nested "
      "FROM nested_t ORDER BY id").Collect();
  CHECK(Values(case_out, 1) == (std::vector<Cell>{10, 20, 0, 0, 0, 0}));
  CHECK(Values(case_out, 2) == (std::vector<Cell>{10, 20, 30, 0, 0, 0}));
  CHECK(Values(case_out, 4) == (std::vector<Cell>{1, 0, 0, 0, 0, 0}));
  CHECK(Values(case_out, 5) == (std::vector<Cell>{0, 1, 0, 0, 0, 0}));

  // A failing constant must still be masked by NULL on the other side, and still error on non-NULL rows.
  const auto masked = session.Sql(
      "SELECT l = [CAST('bad' AS BIGINT)] AS r FROM nested_t WHERE id = 5").Collect();
  CHECK(Values(masked, 0) == std::vector<Cell>{std::nullopt});
  CHECK(Fails([&] { return session.Sql("SELECT l = [CAST('bad' AS BIGINT)] AS r FROM nested_t WHERE id = 1").Collect(); }) ==
        ErrorCode::Invalid);

  const auto masked_map = session.Sql(
      "SELECT m = MAP(['a', 'a'], [1, 2]) AS r FROM nested_t WHERE id = 5").Collect();
  CHECK(Values(masked_map, 0) == std::vector<Cell>{std::nullopt});
  CHECK(Fails([&] { return session.Sql("SELECT m = MAP(['a', 'a'], [1, 2]) AS r FROM nested_t WHERE id = 1").Collect(); }) ==
        ErrorCode::Invalid);
}

void MultiBatchDeepNestingAndBudget() {
  const auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  {
    Session session(runtime, 16 << 20);
    // 25,000 rows spans multiple batches so the per-scratch cache is reused across batches and selections.
    session.Execute(
        "CREATE TABLE many AS "
        "SELECT v, [v % 100] AS l, {'a': v % 100, 'b': ['s' || (v % 10)]} AS deep, "
        "       CASE WHEN v % 5 = 0 THEN NULL ELSE [v % 100, NULL, v % 7] END AS nullable_l "
        "FROM range(25000) AS r(v)");

    const auto counts = session.Sql(
        "SELECT "
        "  count(*) FILTER (WHERE l = [7]) AS eq_c, "
        "  count(*) FILTER (WHERE l IN ([7], [8])) AS in_c, "
        "  count(*) FILTER (WHERE l = CAST([] AS BIGINT[])) AS empty_c, "
        "  count(*) FILTER (WHERE deep = {'a': 7, 'b': ['s7']}) AS deep_c, "
        "  count(*) FILTER (WHERE nullable_l = [7, NULL, 0]) AS null_in_c, "
        "  count(*) FILTER (WHERE nullable_l IS NOT DISTINCT FROM CAST(NULL AS BIGINT[])) AS is_null_c, "
        "  count(*) FILTER (WHERE v >= 10000 AND l = [7]) AS filtered_c "
        "FROM many").Collect();
    CHECK(Values(counts, 0) == std::vector<Cell>{250});
    CHECK(Values(counts, 1) == std::vector<Cell>{500});
    CHECK(Values(counts, 2) == std::vector<Cell>{0});
    CHECK(Values(counts, 3) == std::vector<Cell>{250});
    // v % 100 == 7 and v % 7 == 0 and v % 5 != 0 -> v % 700 == 7 -> 36 values in [0, 25000): 7, 707, ..., 24507.
    CHECK(Values(counts, 4) == std::vector<Cell>{36});
    CHECK(Values(counts, 5) == std::vector<Cell>{5000});
    CHECK(Values(counts, 6) == std::vector<Cell>{150});

    // Long list constant (> 8 elements) with NULLs beyond byte boundary tests validity bitmap growth.
    const auto long_out = session.Sql(
        "SELECT ([1, 2, 3, 4, 5, 6, 7, 8, NULL, 9] = [1, 2, 3, 4, 5, 6, 7, 8, NULL, 9]) AS eq1, "
        "       ([1, 2, 3, 4, 5, 6, 7, 8, 9, 9] = [1, 2, 3, 4, 5, 6, 7, 8, NULL, 9]) AS eq2, "
        "       ([NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1] = "
        "        [NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1]) AS eq3").Collect();
    CHECK(Values(long_out, 0) == std::vector<Cell>{1});
    CHECK(Values(long_out, 1) == std::vector<Cell>{0});
    CHECK(Values(long_out, 2) == std::vector<Cell>{1});
  }
  const auto stats = runtime->stats();
  CHECK(stats.working_live_bytes == 0);
  CHECK(stats.active_reserved_bytes == 0);
}

void LargeInListLinearCacheWork() {
  using namespace quixote::detail;
  const auto list_type = Type::List(Type::Int64);
  const auto make_in = [&](size_t n) {
    auto expr = std::make_shared<BoundExpr>();
    expr->op = Op::InExprs;
    expr->type = Type::Boolean;
    expr->nullable = true;
    auto col = std::make_shared<BoundExpr>();
    col->op = Op::Column;
    col->type = list_type;
    col->column = 0;
    expr->left = std::move(col);
    expr->fields.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      auto lit = std::make_shared<BoundExpr>();
      lit->op = Op::Literal;
      lit->type = Type::Int64;
      lit->value = static_cast<int64_t>(i);
      auto pack = std::make_shared<BoundExpr>();
      pack->op = Op::ListPack;
      pack->type = list_type;
      pack->fields.push_back(std::move(lit));
      expr->fields.push_back(std::move(pack));
    }
    return expr;
  };

  const auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 32 << 20);

  // Measure cache lookup + purge work for 1,000 vs 4,000 distinct constants without wall-clock timing.
  constexpr size_t kBatchRows = 64;
  auto measure_work = [&](size_t n) {
    uint64_t work = 0;
    auto run = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
      BudgetResource resource(query.budget());
      KernelScratch scratch(&resource);
      scratch.query = &query;
      auto in_hit = make_in(n);
      auto make_col = [&](int64_t val, size_t rows) {
        auto lit = std::make_shared<BoundExpr>();
        lit->op = Op::Literal;
        lit->type = Type::Int64;
        lit->value = val;
        auto pack = std::make_shared<BoundExpr>();
        pack->op = Op::ListPack;
        pack->type = list_type;
        pack->fields.push_back(std::move(lit));
        const Vector v = Evaluate(scratch, *pack, {}, 0, 1, std::nullopt);
        const CellValue cell = CellAt(list_type, v, 0);
        return PackCells(query.budget(), list_type, rows, [&](size_t) { return cell; }, &query);
      };
      // A tiny 1-row batch skips caching long IN lists so setup does not exceed direct evaluation.
      const std::vector<Column> tiny_batch{make_col(7, 1)};
      scratch.next = 0;
      const Vector r_tiny = Evaluate(scratch, *in_hit, tiny_batch, 0, 1, std::nullopt);
      CHECK(IsValid(r_tiny, 0) && ReadLane(r_tiny, 0) == 1);
      CHECK(ConstantNestedCacheSize(scratch) == 0);

      const std::vector<Column> hit_batch{make_col(7, kBatchRows)};
      const std::vector<Column> miss_batch{make_col(99999, kBatchRows)};
      scratch.next = 0;
      const Vector r_hit = Evaluate(scratch, *in_hit, hit_batch, 0, kBatchRows, std::nullopt);
      CHECK(IsValid(r_hit, 0) && ReadLane(r_hit, 0) == 1);
      work = ConstantNestedCacheWork(scratch);
      // Second batch reuses cached entries without rebuilding or re-purging.
      scratch.next = 0;
      const Vector r_miss = Evaluate(scratch, *in_hit, miss_batch, 0, kBatchRows, std::nullopt);
      CHECK(IsValid(r_miss, 0) && ReadLane(r_miss, 0) == 0);
      const uint64_t second_work = ConstantNestedCacheWork(scratch) - work;
      CHECK(second_work <= 3 * n);
      return InvokeResult::Finished;
    });
    run->Wait();
    return work;
  };

  const uint64_t work_1000 = measure_work(1000);
  const uint64_t work_4000 = measure_work(4000);
  // Linear work grows ~4x when N quadruples; quadratic scan/purge grows ~16x.
  CHECK(work_1000 > 0);
  CHECK(work_4000 < 6 * work_1000);
  CHECK(work_4000 <= 6 * 4000);

  // Verify expired entries are purged once the threshold is reached again.
  auto purge_run = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
    BudgetResource resource(query.budget());
    KernelScratch scratch(&resource);
    scratch.query = &query;
    auto lit = std::make_shared<BoundExpr>();
    lit->op = Op::Literal;
    lit->type = Type::Int64;
    lit->value = 7;
    auto pack = std::make_shared<BoundExpr>();
    pack->op = Op::ListPack;
    pack->type = list_type;
    pack->fields.push_back(std::move(lit));
    const Vector v = Evaluate(scratch, *pack, {}, 0, 1, std::nullopt);
    const CellValue cell = CellAt(list_type, v, 0);
    const std::vector<Column> batch{PackCells(query.budget(), list_type, kBatchRows, [&](size_t) { return cell; }, &query)};
    {
      auto first = make_in(1000);
      scratch.next = 0;
      const Vector r = Evaluate(scratch, *first, batch, 0, kBatchRows, std::nullopt);
      CHECK(IsValid(r, 0) && ReadLane(r, 0) == 1);
    }
    // All 1,000 entries from `first` are now expired; inserting 1,100 new ones crosses next_purge_ and reclaims them.
    auto second = make_in(1100);
    scratch.next = 0;
    const Vector r = Evaluate(scratch, *second, batch, 0, kBatchRows, std::nullopt);
    CHECK(IsValid(r, 0) && ReadLane(r, 0) == 1);
    CHECK(ConstantNestedCacheSize(scratch) <= 1200);
    return InvokeResult::Finished;
  });
  purge_run->Wait();
}

}  // namespace

int main() {
  try {
    const auto runtime = MakeTestRuntime({2, 1, 64 << 20});
    Session session(runtime, 16 << 20);
    ListsStructsMapsAndOrder(session);
    InAndSimpleCaseAndErrors(session);
    MultiBatchDeepNestingAndBudget();
    LargeInListLinearCacheWork();
    std::cout << "nested_constant_test passed\n";
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
