// SPDX-License-Identifier: MIT
// Joins without equal keys, and the values that a join copies.
#include <iostream>
#include <random>

#include "join_model.h"
#include "run_test.h"

using namespace join_model;

namespace {
// Without equal keys, each row of one side is tested against runs of rows of the other side. The sizes of both sides and of
// their batches decide how.
void ConditionsWithoutKeys() {
  const auto a = Col("a0"), b = Col("a1"), x = Col("b0"), y = Col("b1");
  const auto less = [](Cell l, Cell r) { return l && r && *l < *r; };
  const auto at_most = [](Cell l, Cell r) { return l && r && *l <= *r; };
  const auto differ = [](Cell l, Cell r) { return l && r && *l != *r; };
  const auto equal = [](Cell l, Cell r) { return l && r && *l == *r; };
  const std::vector<Condition> conditions{
      {"a >= x AND b <> y", a.GreaterEqual(x).And(b.NotEqual(y)), [=](const Row& l, const Row& r) { return at_most(r[0], l[0]) && differ(l[1], r[1]); }},
      {"a < x", a.Less(x), [=](const Row& l, const Row& r) { return less(l[0], r[0]); }},
      {"x <= a AND a <= y", x.LessEqual(a).And(a.LessEqual(y)), [=](const Row& l, const Row& r) { return at_most(r[0], l[0]) && at_most(l[0], r[1]); }},
      {"a < x OR b > y", a.Less(x).Or(b.Greater(y)), [=](const Row& l, const Row& r) { return less(l[0], r[0]) || less(r[1], l[1]); }},
      {"a <> x OR b = y", a.NotEqual(x).Or(b.Equal(y)), [=](const Row& l, const Row& r) { return differ(l[0], r[0]) || equal(l[1], r[1]); }},
      {"NOT (a <= x) OR y IS NULL", a.LessEqual(x).Not().Or(y.IsNull()), [=](const Row& l, const Row& r) { return less(r[0], l[0]) || !r[1]; }}};
  std::mt19937 random(7);
  const auto rows = [&](size_t count, int64_t most, unsigned nulls) {
    std::vector<Row> made(count);
    for (auto& row : made)
      for (const int c : {0, 1}) if (random() % 10 >= nulls) row[c] = static_cast<int64_t>(random() % most);
    return made;
  };
  struct Size { size_t left, right, batch; };
  const std::vector<Kind> integers(2, {"CAST(# AS INTEGER)"});
  for (const auto& [left, right, batch] : std::vector<Size>{{700, 9, 4}, {30, 30, 30}, {3000, 20, 20}, {5, 900, 300}, {3, 20000, 7000}, {4, 60, 1}, {1, 1, 1}, {0, 50, 20}, {50, 0, 20}}) {
    Joins joins({std::to_string(left) + " and " + std::to_string(right) + " rows", 2, rows(left, 30, 1), rows(right, 30, 1)}, integers, batch, kValues, kValues);
    joins.On(conditions[0]);
    joins.WithValues();
    joins.InMemory();
    joins.On(conditions[4]);  // Nearly all pairs fit.
    joins.InMemory({JoinType::Full, JoinType::LeftAnti});
    joins.InLittleMemory(8 << 20, JoinType::Full);
  }
  // Every type keeps the order of the numbers. NaN is the greatest one. The sides can have different types.
  std::vector<Kind> kinds{
      {"CAST(# - 10 AS INTEGER)"}, {"# * 288230376151711744 - CASE WHEN # > 20 THEN 1 ELSE 0 END"}, {"CAST(CAST(# AS DECIMAL(38, 0)) * 576460752303423488 AS UBIGINT)"},
      {"CASE # WHEN 0 THEN -CAST('Infinity' AS DOUBLE) WHEN 28 THEN CAST('Infinity' AS DOUBLE) WHEN 29 THEN CAST('NaN' AS DOUBLE) ELSE # / 4.0 END"},
      {"CAST(# * 79.19 AS DECIMAL(12, 2))"}, {"CAST(# - 10 AS DECIMAL(38, 0)) * 1000000000000000000000000000000"}, {"DATE '1999-12-22' + CAST(# AS INTEGER)"},
      {"# - 10"}, {"# = 1"}, {"CAST(# + 10 AS VARCHAR)"}};
  kinds[7].cast = Type::TimestampUs(), kinds[8].most = 2;
  const std::vector<std::string> numbers{"CAST(# - 10 AS TINYINT)", "CAST(# - 10 AS INTEGER)", "CAST(# - 10 AS DOUBLE)", "CAST(# - 10 AS FLOAT)"};
  for (const auto& one : numbers) for (const auto& other : numbers) if (one != other) kinds.push_back({one, other});
  for (const auto& kind : kinds)
    for (const auto& [left, right] : {std::pair{60, 7}, std::pair{7, 60}})
      for (const unsigned nulls : {0, 2}) {
        const auto most = std::min<int64_t>(kind.most, 30);
        Joins joins({kind.sql + " and " + kind.right, 2, rows(left, most, nulls), rows(right, most, nulls)}, {kind, kind}, 50);
        for (const auto& condition : conditions) joins.On(condition), joins.InMemory({JoinType::Full}, false);
      }
}

// A join copies the values of its rows. NULLs are nowhere, in some rows, in one row, in some batches or everywhere. A few long
// texts leave room for some rows of a batch only.
void ValuesOfEveryType() {
  const std::vector<std::string> types{
      "# % 3 = 0", "CAST(# % 100 AS TINYINT)", "CAST(# AS SMALLINT)", "CAST(# AS INTEGER)", "# * 4294967296", "CAST(# / 4.0 AS FLOAT)", "# / 4.0",
      "CAST(# AS DECIMAL(9, 2))", "CAST(# AS DECIMAL(26, 2)) - 10000000000000000000.01", "DATE '1999-12-22' + CAST(# AS INTEGER)", "''",
      "CASE WHEN # % 3 = 0 THEN repeat('é' || #, # % 40) ELSE '' END", "encode('ä' || #)", "[#, NULL]", "struct_pack(s := 'text ' || #, n := #)"};
  std::vector<std::string> values;
  for (const auto& type : types)
    for (const auto* null : {"FALSE", "# % 5 = 2", "# = 64", "# BETWEEN 100 AND 149", "TRUE"}) values.push_back("CASE WHEN NOT (" + std::string(null) + ") THEN " + type + " END");
  std::mt19937 random(7);
  for (const size_t batch : {1, 50, 5000}) {
    Shape shape{"values in batches of up to " + std::to_string(batch), 1, {}, {}};
    for (int64_t j = 0; j < 500; ++j) shape.right.push_back({j});
    for (int i = 0; i < 6000; ++i) shape.left.push_back({static_cast<int64_t>(random() % 540)});  // more than a batch of the result
    for (auto& row : shape.left) if (row[0] == 7) row[0] = 8;
    Joins joins(std::move(shape), {{"#"}}, batch, {}, values);
    joins.WithValues({JoinType::Inner, JoinType::Full, JoinType::RightSemi});
    joins.InMemory({JoinType::Inner, JoinType::Full, JoinType::RightSemi});
  }
  Shape kept{"values of the left side", 1, {}, {}};
  for (int64_t i = 0; i < 2500; ++i) kept.left.push_back({i % 997 ? Cell(i) : Cell()});
  for (int64_t j = 0; j < 2500; ++j) if (j < 900 || j % 5 == 3) kept.right.push_back({j});
  Joins left(std::move(kept), {{"#"}}, 5000, values);
  left.WithValues({JoinType::LeftSemi, JoinType::LeftAnti, JoinType::Left});
  left.InMemory({JoinType::LeftSemi, JoinType::LeftAnti, JoinType::Left});
  Shape shape{"a few long texts", 1, {}, {}};
  for (int64_t j = 0; j < 500; ++j) shape.right.push_back({j});
  for (int64_t i = 0; i < 3000; ++i) shape.left.push_back({i % 4 ? i % 500 : i % 5 * 100});
  Joins joins(std::move(shape), {{"#"}}, 50, {}, {"# || repeat('x', CASE WHEN # % 100 = 0 THEN 20000 ELSE 3 END)"});
  joins.WithValues({JoinType::Inner});
  joins.InLittleMemory(24 << 20, JoinType::Inner);
}
}  // namespace

int main() {
  try {
    RUN(ConditionsWithoutKeys());
    RUN(ValuesOfEveryType());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
