// SPDX-License-Identifier: MIT
// Joins on a key and a range of a value, such as b.t <= p.t AND b.t > p.t - 5. They put the rows of a key in order and search
// there. Each of these joins has to give the rows that it gives when it tests all rows of the key, also if the query takes the
// memory of the order back at any moment. What such joins answer is in tests/sql/joins/ranges.test, too.
//
// SQL keeps the smaller table in memory, which has the order then: b if the other one is p, and p if it is f. A test that needs one
// side joins with Query::Join, which keeps the right one.
#include <cstring>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "chosen_order.h"
#include "join_range.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "vendor/arrow/bit_util.h"

using namespace quixote;
using detail::RangeLimits;

namespace {
constexpr uint64_t kMuch = 512 << 20;

// p asks and b answers. The keys 0 to 2 have many rows, 3 has three and 9 is only in p. Some keys and values are NULL, and each
// value comes several times. The ends of b are later or earlier than the begins, in and out of their order.
void MakeTables(Session& session) {
  for (const std::string sql : {
           "p AS SELECT i, CASE WHEN i % 41 = 0 THEN NULL WHEN i % 50 = 7 THEN 3 WHEN i % 50 = 8 THEN 9 ELSE i % 3 END AS k,"
           " CASE WHEN i % 29 <> 5 THEN i * 7919 % 200 END AS t, i % 5 AS w, CAST(i * 7919 % 200 AS INTEGER) AS n, i * 7919 % 200 / 4.0 AS d FROM range(600) AS r(i)",
           "b AS SELECT j, CASE WHEN j % 37 = 0 THEN NULL WHEN j < 4 THEN 3 ELSE j % 3 END AS k, CASE WHEN j % 31 <> 5 THEN j * 104729 % 200 END AS t,"
           " CASE WHEN j % 43 <> 5 THEN j * 104729 % 200 + j % 9 - 1 END AS e, j % 4 AS x, CAST(j * 104729 % 200 AS INTEGER) AS n,"
           " j * 104729 % 200 / 4.0 AS d, 'text ' || j AS s FROM range(400) AS r(j)",
           // Already in order, and the ends as well.
           "f AS SELECT j, j % 2 AS k, j // 4 AS t, j // 4 + 5 AS e, j % 7 AS x FROM range(800) AS r(j)",
           // One key. Each row of p finds thousands of rows, more than fit into one batch of the result.
           "one AS SELECT j, 1 AS k, j * 104729 % 200 AS t, j * 104729 % 200 + 3 AS e, j % 7 AS x, 'text ' || j AS s FROM range(5000) AS r(j)",
           // The join takes 1,024 rows of it at a time. Those with a partner are the first ones and those on both sides of each such border.
           "few AS SELECT i, CASE WHEN i < 4 OR i % 1024 IN (0, 1, 1023) THEN 1 ELSE 5 END AS k, 195 - i % 5 AS t, i % 5 AS w FROM range(6160) AS r(i)"})
    session.Execute("CREATE TABLE " + sql);
}

const std::vector<std::string> kinds{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "SEMI JOIN", "ANTI JOIN"};

std::string Statement(const std::string& probe, const std::string& kind, const std::string& build, const std::string& condition) {
  return "SELECT " + std::string(kind == "SEMI JOIN" || kind == "ANTI JOIN" ? "p.i, 0 AS j" : "p.i, b.j") + " FROM " + probe + " AS p " + kind + " " + build +
         " AS b ON " + condition;
}

// Tells sets of pairs of BIGINT apart, in any order: how many there are, and the sum of a hash of each.
struct Pairs {
  uint64_t rows = 0, sum = 0;
  bool operator==(const Pairs&) const = default;
  void Add(const Batch& batch) {
    const auto columns = detail::Columns(batch);
    for (const auto& field : batch.schema().fields) CHECK(field.type == Type::Int64);
    rows += batch.num_rows();
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      uint64_t hash = 0;
      for (const auto& column : columns) {
        const auto at = column.offset + row;
        const bool valid = !column.validity.size() || detail::bits::GetBit(reinterpret_cast<const uint8_t*>(column.validity.data()), at);
        int64_t value = -1;
        if (valid) std::memcpy(&value, column.values.data() + at * sizeof(value), sizeof(value));
        hash = (hash ^ static_cast<uint64_t>(value)) * 0x9E3779B97F4A7C15;
        hash ^= hash >> 29;
      }
      sum += hash;
    }
  }
};
Pairs PairsOf(ResultStream stream) {
  Pairs pairs;
  while (const auto batch = stream.Next()) pairs.Add(*batch);
  return pairs;
}

// Runs something with joins that test all rows of a key.
template <class Run>
auto OneByOne(const Run& run) {
  RangeLimits().off = true;
  struct Reset { ~Reset() { RangeLimits().off = false; } } reset;
  return run();
}

struct Shape {
  std::string condition;
  bool searches = true;  // whether the join finds a range in it
  bool can_fail = false;  // Another condition can, and then a semi or anti join does not search, see TheSameErrorsAsOneByOne.
};
const std::vector<Shape> shapes{
    {"p.k = b.k AND b.t <= p.t AND b.t > p.t - 5"},
    {"p.k = b.k AND b.t < p.t + 3 AND p.t - 5 <= b.t"},
    {"b.t BETWEEN p.t - 5 AND p.t AND p.k = b.k"},
    {"p.k = b.k AND b.t >= p.t"},
    {"p.k = b.k AND b.t < p.t"},
    // The range is on the other side, or on both.
    {"p.k = b.k AND p.t >= b.t AND p.t < b.t + 5"},
    {"p.k = b.k AND p.t >= b.t AND p.t < b.e"},
    {"p.k = b.k AND p.t BETWEEN b.t AND b.e"},
    {"p.k = b.k AND b.t < p.t + 4 AND b.e > p.t"},
    // More than two ends, of which the narrowest counts, and none between them.
    {"p.k = b.k AND b.t < p.t AND b.t <= p.t - 2 AND b.t > p.t - 9 AND b.t >= p.t - 6"},
    {"p.k = b.k AND b.t < p.t AND b.t > p.t"},
    // With other conditions, also ones that fail on rows outside of the range.
    {"p.k = b.k AND b.t BETWEEN p.t - 9 AND p.t AND b.x <> p.w"},
    {"p.k = b.k AND b.t BETWEEN p.t - 9 AND p.t AND (b.x + p.w) % 3 = 0", true, true},
    {"p.k = b.k AND p.t >= b.t AND p.t < b.e AND b.x < p.w"},
    {"p.k = b.k AND b.t > p.t AND 1000 // (b.t - p.t) > 100", true, true},
    {"p.k = b.k AND b.t BETWEEN p.t AND p.t + 8 AND b.x BETWEEN p.w AND p.w + 1", true, true},
    // Only one half of a BETWEEN is a range. If the other one can fail, it is none, see TheSameErrorsAsOneByOne.
    {"p.k = b.k AND b.t BETWEEN p.t - 40 AND b.j"}, {"p.k = b.k AND p.t BETWEEN b.t AND p.i"}, {"p.k = b.k AND b.t BETWEEN p.t - 40 AND b.x * 50", false},
    // Values of other types.
    {"p.k = b.k AND b.n BETWEEN p.n - 5 AND p.n"}, {"p.k = b.k AND b.n <= p.t AND b.t > p.n - 4"}, {"p.k = b.k AND b.d BETWEEN p.d - 1 AND p.d"},
    {"p.k = b.k AND CAST(b.t AS DECIMAL(9, 1)) BETWEEN p.t - 2.5 AND p.t"}, {"p.k = b.k AND DATE '2026-01-01' + b.n > DATE '2025-12-30' + p.n"},
    // No key, and two keys.
    {"b.t BETWEEN p.t - 1 AND p.t"}, {"p.t >= b.t AND p.t < b.e"}, {"p.k = b.k AND p.w = b.x AND b.t <= p.t"},
    // Nothing to search in.
    {"p.k = b.k AND b.t <> p.t", false}, {"p.k = b.k AND b.t + p.t < 100", false}, {"p.k = b.k AND (b.t < p.t OR b.x = 1)", false},
    {"p.k = b.k AND p.t BETWEEN SYMMETRIC b.t AND b.e", false}, {"p.k = b.k AND CAST(b.t AS VARCHAR) < CAST(p.t AS VARCHAR)", false}};

void SameRowsAsOneByOne(std::size_t threads) {
  Session session(MakeTestRuntime({.cpu_threads = threads, .memory_limit = 2 * kMuch}), kMuch);
  MakeTables(session);
  for (const auto& [condition, finds, can_fail] : shapes)
    for (const auto& kind : threads == 1 ? std::vector<std::string>{"LEFT JOIN"} : kinds)
      // Without a key, a small table is tested faster than it is sorted.
      for (const std::string build : condition.find("p.k = b.k") == condition.npos ? std::vector<std::string>{"one"} : std::vector<std::string>{"b", "f"}) {
        if (build == "f" && kind.find("SEMI") == kind.npos && kind != "JOIN") continue;
        if (build == "f" && (condition.find("b.n") != condition.npos || condition.find("b.d") != condition.npos)) continue;
        const auto sql = Statement("p", kind, build, condition);
        const bool semi = kind == "SEMI JOIN" || kind == "ANTI JOIN";
        const bool searches = finds && !(can_fail && semi);
        const auto run = [&] { return PairsOf(session.Sql(sql).Stream()); };
        const auto expected = OneByOne(run);
        const auto before = RangeLimits().orders.load();
        if (run() != expected) throw std::runtime_error(sql);
        // The planner can put either table into memory. The keys of both have enough rows. With p there, such a semi join tests all pairs
        // of a row and may search. Whether the planner does that depends on the condition.
        if (can_fail && semi && build == "f") continue;
        if ((RangeLimits().orders > before) != searches) throw std::runtime_error(sql + (searches ? ": no search" : ": a search"));
      }
}

// Whether a query fails must not depend on how far the join has come with its order, so also not on the number of threads. An AND
// does not fail if one part is false, but a BETWEEN does. A semi join leaves a row at its first match, and in an order another one is
// the first.
void TheSameErrorsAsOneByOne(std::size_t threads) {
  Session session(MakeTestRuntime({.cpu_threads = threads, .memory_limit = 2 * kMuch}), kMuch);
  // Every t is above all x, and y is the same for some pairs.
  for (const std::string rows : {"3", "3000"})
    session.Execute("CREATE TABLE a" + rows + " AS SELECT i, 1 AS k, 1000 + i AS t, i % 7 AS y, i % 5 AS w FROM range(" + rows + ") AS r(i)");
  session.Execute("CREATE TABLE b AS SELECT j, 1 AS k, j % 90 AS x, j % 7 AS y, j * 104729 % 2000 AS t FROM range(400) AS r(j)");
  int errors = 0, answers = 0;
  for (const std::string condition : {
           "b.x BETWEEN p.t AND 100 // (b.y - p.y)", "b.x BETWEEN 100 // (b.y - p.y) AND p.t", "b.x BETWEEN p.t AND 100 // (b.y - 3)", "p.t BETWEEN b.x + 5000 AND 100 // (p.y - 3)",
           "b.x BETWEEN p.t AND 100 // (p.y - 3)", "p.t BETWEEN b.x + 5000 AND 100 // (b.y - 3)", "b.x BETWEEN p.t AND b.y + 9223372036854775804",
           "b.x BETWEEN p.t AND p.y + 9223372036854775804", "b.x >= p.t AND b.x <= 100 // (b.y - p.y)", "b.x >= p.t AND 100 // (b.y - p.y) > 3", "b.x >= p.t + 9223372036854774000",
           // Some pairs are in the range. The semi joins find a match in one pair and fail on another one.
           "b.t <= p.t AND 100 // (b.y - p.y) > -200", "b.t BETWEEN p.t - 900 AND p.t AND 100 // (b.x - 5 * p.w) < 500"})
    for (const std::string rows : {"3", "3000"})
      for (const std::string sql : {Statement("a" + rows, "JOIN", "b", "p.k = b.k AND " + condition), Statement("a" + rows, "LEFT JOIN", "b", "p.k = b.k AND " + condition),
                                    Statement("a" + rows, "SEMI JOIN", "b", "p.k = b.k AND " + condition), "SELECT b.j, 0 AS i FROM b ANTI JOIN a" + rows + " AS p ON p.k = b.k AND " + condition,
                                    Statement("a" + rows, "JOIN", "b", condition)}) {
        const auto run = [&]() -> std::optional<Pairs> {
          try {
            return PairsOf(session.Sql(sql).Stream());
          } catch (const EngineError& error) {
            if (error.code() != ErrorCode::Invalid) throw;
            return {};
          }
        };
        const auto expected = OneByOne(run);
        for (int i = 0; i < 3; ++i)
          if (run() != expected) throw std::runtime_error(sql + (expected ? ": an error, or another answer" : ": the error is gone"));
        ++(expected ? answers : errors);
      }
  CHECK(errors > 50 && answers > 30);
}

// Few rows, or few that ask for them, are not worth an order.
void NoOrderForLittle() {
  Session session(MakeTestRuntime({.cpu_threads = 1, .memory_limit = 2 * kMuch}), kMuch);
  MakeTables(session);
  const auto before = RangeLimits().orders.load();
  PairsOf(session.Sql("SELECT p.i, b.j FROM (SELECT * FROM p WHERE k = 3 AND i < 200) p JOIN b ON p.k = b.k AND b.t < p.t").Stream());
  PairsOf(session.Sql("SELECT p.i, b.j FROM (SELECT * FROM p WHERE i = 100) p JOIN one b ON b.t < p.t").Stream());
  CHECK(RangeLimits().orders == before);
}

struct Filter {
  std::vector<std::string> keys;
  Expr expr;
};
// Each row of `few` has thousands of partners in `one`.
std::vector<Filter> WideRanges() {
  const auto t = Col("t"), other = Col("t_right");
  return {{{"k"}, other.Less(t)},
          {{"k"}, other.GreaterEqual(t.Subtract(Lit(int64_t{190}))).And(other.LessEqual(t)).And(Col("x").NotEqual(Col("w")))},
          {{"k"}, t.GreaterEqual(other).And(t.Less(Col("e").Add(Lit(int64_t{160}))))},
          {{}, other.LessEqual(t)}};
}
const std::vector<JoinType> types{JoinType::Inner, JoinType::Left, JoinType::Right, JoinType::Full, JoinType::LeftSemi, JoinType::LeftAnti, JoinType::RightSemi, JoinType::RightAnti};

// The query can take the memory of the order back at any time, also in the middle of a probe row whose rows fill several batches.
void TheMemoryCanGoAtAnyMoment(std::size_t threads) {
  Session session(MakeTestRuntime({.cpu_threads = threads, .memory_limit = 2 * kMuch}), kMuch);
  MakeTables(session);
  uint64_t moments = 0;
  const auto check = [&](const Query& query, const std::string& name, uint64_t step) {
    const auto run = [&] { return PairsOf(query.Stream()); };
    const auto expected = OneByOne(run);
    for (uint64_t moment = 1;; moment += step) {
      RangeLimits().readings = moment;
      const auto rows = run();
      const bool over = RangeLimits().readings.exchange(0) != 0;
      if (rows != expected) throw std::runtime_error(name + ", moment " + std::to_string(moment));
      if (over) break;
      ++moments;
    }
  };
  const auto filters = WideRanges();
  for (const auto type : types)
    for (size_t i = 0; i < filters.size(); ++i)
      check(session.Sql(filters[i].keys.empty() ? "SELECT * FROM few WHERE k = 1" : "SELECT * FROM few")
                .Join(session.Sql("SELECT * FROM one"), filters[i].keys, filters[i].keys, type, filters[i].expr)
                .Select({Col(type == JoinType::RightSemi || type == JoinType::RightAnti ? "j" : "i"), Col(type == JoinType::LeftSemi || type == JoinType::LeftAnti ? "i" : "j").Alias("other")}),
            "type " + std::to_string(static_cast<int>(type)) + ", range " + std::to_string(i),
            threads > 1 || type == JoinType::Right || type == JoinType::Full || type == JoinType::LeftAnti || type == JoinType::RightAnti ? 7 : 1);
  for (const auto& kind : kinds)
    for (const size_t i : {6, 13}) check(session.Sql(Statement("p", kind, "b", shapes[i].condition)), shapes[i].condition + " with " + kind, threads == 1 ? 1 : 5);
  CHECK(moments > 100);
}

// The texts are so long that few pairs fit into one batch, and the join goes on in the middle of a row. A semi join leaves a row at
// its first match, which can come late.
void FewPairsFitIntoABatch() {
  Session session(MakeTestRuntime({.cpu_threads = 1, .memory_limit = 2 * kMuch}), kMuch);
  MakeTables(session);
  session.Execute("CREATE TABLE texts AS SELECT j, 1 AS k, j * 104729 % 200 AS t, j * 104729 % 200 + 20 - j % 2 * 60 AS e, repeat('x', 2000 + CAST(j % 7 AS INTEGER)) AS s FROM range(3000) AS r(j)");
  // Whole numbers could overflow in the conditions beside the range, and then a semi join does not search.
  const auto real = [](const Expr& e) { return e.Cast(Type::Float64); };
  const auto t = Col("t"), other = Col("t_right"), size = real(Col("s").Length()), w = real(Col("w"));
  // Beside the range, each row matches in a narrow window that begins later or earlier than that of the row before. So the join
  // comes from the middle of one row to the next one, and has to read far there.
  const auto place = w.Multiply(Lit(40.0)).Add(real(other));
  const auto window = place.GreaterEqual(Lit(170.0)).And(place.Less(Lit(172.0))).And(size.Add(w).Greater(Lit(0.0)));
  const auto most = size.Add(w).NotEqual(Lit(2003.0));
  uint64_t moments = 0;
  for (const auto type : {JoinType::Left, JoinType::LeftSemi, JoinType::LeftAnti, JoinType::RightSemi})
    for (const auto& filter : {other.LessEqual(t).And(most), other.LessEqual(t).And(window), t.GreaterEqual(other).And(t.Less(Col("e").Add(Lit(int64_t{160})))).And(window)}) {
      const bool left_only = type == JoinType::LeftSemi || type == JoinType::LeftAnti, right_only = type == JoinType::RightSemi || type == JoinType::RightAnti;
      const auto query = session.Sql("SELECT * FROM few WHERE k = 1").Join(session.Sql("SELECT * FROM texts"), {"k"}, {"k"}, type, filter)
                             .Select({Col(right_only ? "j" : "i"), left_only ? Col("i").Alias("n") : Col("s").Length().Alias("n"), Col(left_only ? "i" : "j").Alias("other")});
      constexpr uint64_t limit = 24 << 20;
      const auto run = [&] { return PairsOf(query.Stream({.memory_limit = limit})); };
      const auto expected = OneByOne(run);
      for (uint64_t moment = 0;; moment += left_only ? 1 : 11) {
        RangeLimits().readings = moment;
        const auto pairs = run();
        const bool over = RangeLimits().readings.exchange(0) != 0;
        if (pairs != expected) throw std::runtime_error("type " + std::to_string(static_cast<int>(type)) + ", limit " + std::to_string(limit) + ", moment " + std::to_string(moment));
        if (over) break;
        ++moments;
      }
    }
  CHECK(moments > 100);

  // The join gets the order of a key while it is in the middle of a row. Some texts are much longer than the others, so it then has
  // room for a part of the pairs only. With many keys and limits, that ends at many places. Each row has a few partners, which come
  // last in the table and first in the order.
  const auto lowest = real(other).Subtract(w).Equal(Lit(0.0)).And(size.Add(w).Greater(Lit(0.0)));
  // Here the partners are at another place in the order for each row, and next to each of them is a row that has ended.
  const auto inside = real(other).Subtract(w.Multiply(Lit(37.0))).Equal(Lit(0.0)).And(size.Add(w).Greater(Lit(0.0))).And(Col("e").Greater(t));
  session.Execute("CREATE TABLE keys AS SELECT j, j % 10 AS k, 199 - j // 30 AS t, CASE WHEN j // 10 % 2 = 0 THEN 500 ELSE 0 END AS e,"
                  " repeat('x', CASE WHEN j % 50 < 5 THEN 20000 ELSE 200 END) AS s FROM range(6000) AS r(j)");
  session.Execute("CREATE TABLE asks AS SELECT i, i % 10 AS k, 195 - i % 5 AS t, i // 10 % 5 AS w FROM range(300) AS r(i)");
  moments = 0;
  for (const auto type : {JoinType::Left, JoinType::LeftSemi, JoinType::LeftAnti})
    for (const auto& filter : {lowest, inside}) {
      const auto join = [&](const std::string& asks) {
        return session.Sql(asks).Join(session.Sql("SELECT * FROM keys"), {"k"}, {"k"}, type, other.LessEqual(t).And(filter))
            .Select({Col("i"), type == JoinType::Left ? Col("j").Alias("other") : Col("w").Alias("other")});
      };
      auto query = join("SELECT * FROM asks");
      double limit = 3 << 20;
      const auto run = [&]() -> std::optional<Pairs> {
        try {
          return PairsOf(query.Stream({.memory_limit = static_cast<uint64_t>(limit)}));
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;
          return {};
        }
      };
      const auto check = [&](const std::optional<Pairs>& expected, uint64_t moment) {
        if (run() != expected) throw std::runtime_error("type " + std::to_string(static_cast<int>(type)) + ", limit " + std::to_string(static_cast<uint64_t>(limit)) + ", moment " + std::to_string(moment));
      };
      for (; limit < (48 << 20); limit *= 1.4) check(OneByOne(run), 0);
      if (type != JoinType::Left) continue;
      query = join("SELECT * FROM asks WHERE i < 60");
      limit = 8 << 20;
      const auto expected = OneByOne(run);
      for (uint64_t moment = 1;; moment += 2) {
        RangeLimits().readings = moment;
        check(expected, moment);
        if (RangeLimits().readings.exchange(0)) break;
        ++moments;
      }
    }
  CHECK(moments > 100);
}

// Without a key, a block of probe rows is large as long as the join tests all pairs, and small once it searches. The order comes while
// the threads take their blocks.
void TheOrderComesWhileThreadsTakeBlocks() {
  Session session(MakeTestRuntime({.cpu_threads = 8, .memory_limit = 2 * kMuch}), kMuch);
  session.Execute("CREATE TABLE p AS SELECT i, i * 7919 % 10000 AS t, i % 50 AS w FROM range(40000) AS r(i)");
  session.Execute("CREATE TABLE b AS SELECT j, j * 104729 % 10000 AS t, j * 104729 % 10000 + 30 AS e, j % 50 AS x FROM range(500) AS r(j)");
  for (const auto& sql : {Statement("p", "SEMI JOIN", "b", "b.t <= p.t AND b.e > p.t AND b.x > p.w"), Statement("p", "RIGHT JOIN", "b", "b.t <= p.t AND b.t > p.t - 40 AND b.x > p.w"),
                          Statement("p", "JOIN", "b", "b.t <= p.t AND b.t > p.t - 40")}) {
    const auto run = [&] { return PairsOf(session.Sql(sql).Stream()); };
    const auto expected = OneByOne(run);
    for (int i = 0; i < 350; ++i) if (run() != expected) throw std::runtime_error(sql + ", run " + std::to_string(i));
  }
}

// The number of rows, or nothing if the limit is too small.
std::optional<uint64_t> RowsWithin(const Query& query, uint64_t limit) {
  try {
    auto stream = query.Stream({.memory_limit = limit});
    uint64_t rows = 0;
    while (const auto batch = stream.Next()) rows += batch->num_rows();
    return rows;
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return {};
  }
}

// No limit makes a join fail that is enough without the order. One thread always takes the same steps.
void NoLimitFailsForTheOrder() {
  Session session(MakeTestRuntime({.cpu_threads = 1, .memory_limit = 2 * kMuch}), kMuch);
  MakeTables(session);
  session.Execute("CREATE TABLE many AS SELECT j, j % 20 AS k, j * 104729 % 5000 AS t, j % 7 AS x, 'some text ' || j AS s FROM range(6000) AS r(j)");
  session.Execute("CREATE TABLE ask AS SELECT i, i % 20 AS k, i * 7919 % 5000 AS t, i % 5 AS w FROM range(600) AS r(i)");
  const auto before = RangeLimits().orders.load();
  int limits = 0, small = 0;
  const auto t = Col("t"), other = Col("t_right");
  const auto near = other.GreaterEqual(t.Subtract(Lit(int64_t{50}))).And(other.LessEqual(t));
  const auto ask = session.Sql("SELECT * FROM ask"), many = session.Sql("SELECT * FROM many");
  const auto pairs = ask.Join(many, {"k"}, {"k"}, JoinType::Inner, near).Select({Col("i"), Col("j"), Col("s")});
  for (const auto& query : std::vector<Query>{
           pairs, ask.Join(many, {"k"}, {"k"}, JoinType::Left, t.GreaterEqual(other).And(t.Less(other.Add(Lit(int64_t{50})))).And(Col("x").NotEqual(Col("w")))),
           ask.Join(many, {"k"}, {"k"}, JoinType::LeftSemi, near),
           // The next step needs memory, too: for groups, for a sort, or for the build side of another join.
           pairs.GroupBy({Col("i"), Col("j")}, {CountRows().Alias("n")}), pairs.Sort({{"s"}, {"i"}}), many.Join(pairs, {"j"}, {"j"})}) {
    const auto rows = RowsWithin(query, kMuch);
    for (double limit = 64 << 10; limit < (8 << 20); limit *= 1.12, ++limits) {
      const auto run = [&] { return RowsWithin(query, static_cast<uint64_t>(limit)); };
      const auto with = run();
      if (with ? with != rows : OneByOne(run).has_value()) throw std::runtime_error("query " + std::to_string(limits) + " with " + std::to_string(static_cast<uint64_t>(limit)) + " bytes");
      small += !with;
    }
  }
  CHECK(small > 20 && small < limits / 2 && RangeLimits().orders > before);

  // Next to a small table, what a block of asking rows needs for its bounds is more than the order gives back.
  session.Execute("CREATE TABLE little AS SELECT j, 1 AS k, j * 104729 % 5000 AS t, j % 7 AS x, 'some text ' || j AS s FROM range(150) AS r(j)");
  session.Execute("CREATE TABLE asks AS SELECT i, 1 AS k, i * 7919 % 5000 AS t, i % 5 AS w FROM range(6000) AS r(i)");
  const auto orders = RangeLimits().orders.load();
  int enough = 0;
  for (const auto type : {JoinType::Inner, JoinType::Left, JoinType::LeftSemi}) {
    const auto query = session.Sql("SELECT * FROM asks").Join(session.Sql("SELECT * FROM little"), {"k"}, {"k"}, type, near);
    const auto rows = RowsWithin(query, kMuch);
    for (uint64_t limit = 64 << 10; limit < (512 << 10); limit += 8 << 10) {
      const auto with = RowsWithin(query, limit);
      if (with ? with != rows : OneByOne([&] { return RowsWithin(query, limit); }).has_value())
        throw std::runtime_error("type " + std::to_string(static_cast<int>(type)) + " with " + std::to_string(limit) + " bytes and a small table");
      enough += with.has_value();
    }
  }
  CHECK(enough > 100 && RangeLimits().orders > orders);
}

// One thread stands still with an order that is ready, but that it has not published. The others see nothing of the order, and do
// all that is left in the meantime. If the sort is a long one, they wait for it, and have to be woken after that.
std::size_t StepsWhileOneSorts(bool long_sort) {
  RangeLimits().long_sort = long_sort ? 1 : 1 << 16;
  static ChosenOrder* order;
  static std::size_t steps;
  steps = 0;
  const auto [runtime, made] = ChosenOrder::Make({5, 1, 2 * kMuch});
  order = made;
  Session session(runtime, kMuch);
  const auto run = [&](const std::string& sql) {
    auto stream = session.Sql(sql).Stream();
    Pairs pairs;
    for (;;) {
      order->RunAll();
      if (!stream.WaitFor(std::chrono::milliseconds(0))) throw std::runtime_error(sql + ": the query stands still");
      const auto batch = stream.Next();
      if (!batch) break;
      pairs.Add(*batch);
    }
    order->RunAll();
    return pairs;
  };
  // The statements that make the tables wait for their query, so other threads have to run it.
  {
    Session tables(MakeTestRuntime({.cpu_threads = 1, .memory_limit = 2 * kMuch}), kMuch);
    MakeTables(tables);
    // In small batches, so that there is work for all contexts.
    tables.Execute("CREATE TABLE parts AS SELECT * FROM p WHERE false");
    for (int i = 0; i < 600; i += 20) tables.Execute("INSERT INTO parts SELECT * FROM p WHERE i >= " + std::to_string(i) + " AND i < " + std::to_string(i + 20));
    for (const std::string name : {"parts", "b", "one"}) session.RegisterTable(name, tables.Sql("SELECT * FROM " + name).Collect());
  }
  for (uint64_t seed = long_sort; seed < 14; seed += 5)
    for (const auto& kind : kinds)
      for (const auto& sql : {Statement("parts", kind, "b", shapes[seed].condition), Statement("parts", kind, "one", "p.k = b.k AND b.t BETWEEN p.t - 1 AND p.t")}) {
        const auto expected = OneByOne([&] { return run(sql); });
        order->Seed(seed);
        RangeLimits().before_publish = [] {
          RangeLimits().before_publish = nullptr;
          steps += order->RunOthers();
        };
        const auto rows = run(sql);
        RangeLimits().before_publish = nullptr;
        if (rows != expected) throw std::runtime_error(sql + ", seed " + std::to_string(seed));
      }
  RangeLimits().long_sort = 1 << 16;
  return steps;
}
}  // namespace

int main() {
  RUN(SameRowsAsOneByOne(1));
  RUN(SameRowsAsOneByOne(4));
  RUN(TheSameErrorsAsOneByOne(1));
  RUN(TheSameErrorsAsOneByOne(4));
  RUN(NoOrderForLittle());
  RUN(TheMemoryCanGoAtAnyMoment(1));
  RUN(TheMemoryCanGoAtAnyMoment(4));
  RUN(FewPairsFitIntoABatch());
  RUN(TheOrderComesWhileThreadsTakeBlocks());
  RUN(NoLimitFailsForTheOrder());
  std::size_t steps = 0;
  RUN(steps = StepsWhileOneSorts(false));
  RUN(CHECK(StepsWhileOneSorts(true) < steps / 2));
}
