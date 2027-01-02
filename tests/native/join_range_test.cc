// SPDX-License-Identifier: MIT
// Joins on a key and a range of a value, such as b.t <= p.t AND b.t > p.t - 5. They put the rows of a key in order and search
// there. Each of these joins has to give the rows that it gives when it tests all rows of the key, also if the query takes the
// memory of the order back at any moment. What such joins answer is in tests/sql/joins/ranges.test, too.
//
// SQL keeps the smaller table in memory, which has the order then: b if the other one is p, and p if it is f. A test that needs one
// side joins with Query::Join, which keeps the right one.
#include <algorithm>
#include <array>
#include <cstring>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "chosen_order.h"
#include "join.h"
#include "join_range.h"
#include "memory.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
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
           " CASE WHEN i % 29 <> 5 THEN i * 7919 % 200 END AS t, i % 5 AS w, CAST(i * 7919 % 200 AS INTEGER) AS n, i * 7919 % 200 / 4.0 AS d, CAST(i * 7919 % 200 / 12.0 AS REAL) AS r FROM range(600) AS r(i)",
           "b AS SELECT j, CASE WHEN j % 37 = 0 THEN NULL WHEN j < 4 THEN 3 ELSE j % 3 END AS k, CASE WHEN j % 31 <> 5 THEN j * 104729 % 200 END AS t,"
           " CASE WHEN j % 43 <> 5 THEN j * 104729 % 200 + j % 9 - 1 END AS e, j % 4 AS x, CAST(j * 104729 % 200 AS INTEGER) AS n,"
           " j * 104729 % 200 / 4.0 AS d, CAST(j * 104729 % 200 / 12.0 AS REAL) AS r, 'text ' || j AS s FROM range(400) AS r(j)",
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
    {"p.k = b.k AND b.t BETWEEN p.t - 9 AND p.t AND (b.x + p.w) % 3 = 0"},
    {"p.k = b.k AND p.t >= b.t AND p.t < b.e AND b.x < p.w"},
    {"p.k = b.k AND b.t > p.t AND 1000 // (b.t - p.t) > 100", true, true},
    {"p.k = b.k AND b.t BETWEEN p.t AND p.t + 8 AND b.x BETWEEN p.w AND p.w + 1"},
    // Only one half of a BETWEEN is a range. If the other one can fail, it is none, see TheSameErrorsAsOneByOne.
    {"p.k = b.k AND b.t BETWEEN p.t - 40 AND b.j"}, {"p.k = b.k AND p.t BETWEEN b.t AND p.i"}, {"p.k = b.k AND b.t BETWEEN p.t - 40 AND b.x * 50", false},
    // Values of other types.
    {"p.k = b.k AND b.n BETWEEN p.n - 5 AND p.n"}, {"p.k = b.k AND b.n <= p.t AND b.t > p.n - 4"}, {"p.k = b.k AND b.d BETWEEN p.d - 1 AND p.d"},
    {"p.k = b.k AND CAST(b.t AS DECIMAL(9, 1)) BETWEEN p.t - 2.5 AND p.t"}, {"p.k = b.k AND DATE '2026-01-01' + b.n > DATE '2025-12-30' + p.n"},
    // Differences, also as an absolute value, with an end, of dates and of times. What they are compared with is from the side that asks.
    {"p.k = b.k AND p.t - b.t BETWEEN 1 AND 4"},
    {"p.k = b.k AND p.t - b.t <= 5 AND p.t > b.t"}, {"p.k = b.k AND b.t - p.t < 4 AND p.t - b.t < 9"}, {"p.k = b.k AND 3 > p.t - b.t AND -2 <= p.t - b.t"},
    {"p.k = b.k AND p.n - b.n BETWEEN p.w - 3 AND p.w"}, {"p.k = b.k AND p.w BETWEEN b.n - p.n AND p.i"}, {"p.k = b.k AND abs(p.t - b.t) <= 3"}, {"p.k = b.k AND abs(b.n - p.n) < p.w - 1"},
    {"p.k = b.k AND abs(p.n - b.n) <= 2 AND p.t >= b.t"}, {"p.k = b.k AND abs(CAST(p.n - b.n AS BIGINT)) <= 2"}, {"p.k = b.k AND p.t - b.t >= 0 AND p.t - b.e < 0"}, {"p.k = b.k AND p.n - b.n <= 5 AND b.n <= p.n"}, {"p.k = b.k AND p.n - b.n <= p.t - 150 AND b.n <= p.n"},
    {"p.k = b.k AND (DATE '2026-01-01' + p.n) - (DATE '2026-01-03' + b.n) BETWEEN 0 AND 4"},
    {"p.k = b.k AND (TIMESTAMP '2026-01-01' + p.t * INTERVAL 1 SECOND) - (TIMESTAMP '2026-01-01' + b.t * INTERVAL 1 SECOND) < INTERVAL 5 SECOND AND b.t <= p.t"},
    {"p.k = b.k AND p.n - b.n <= b.x", false}, {"p.k = b.k AND p.d - b.d > 3", false},
    // Floating-point numbers. The distance is rounded, so the pairs near the end need a look.
    {"p.k = b.k AND abs(p.d - b.d) < 1"}, {"p.k = b.k AND p.d / 3 - b.d / 3 <= 0.25 AND b.d <= p.d"}, {"p.k = b.k AND abs(p.r - b.r) <= 0.25"},
    {"p.k = b.k AND b.r - p.r <= CAST(0.25 AS REAL) AND b.d >= p.d"}, {"p.k = b.k AND abs(p.r - b.d) < 0.5"},
    // Between 16 and the number of 32 bits before it, there is room for many of the numbers that are subtracted here.
    {"p.k = b.k AND p.r - p.r + CAST(16 AS REAL) - b.r * CAST(1e-7 AS REAL) <= 16 - p.w * 4e-7"}, {"p.k = b.k AND b.d - p.d < p.w / 2.0 AND p.d - b.d <= 0.5"},
    {"p.k = b.k AND abs(p.d - b.d) <= CASE p.w WHEN 0 THEN CAST('inf' AS DOUBLE) WHEN 1 THEN CAST('nan' AS DOUBLE) ELSE 0.5 END"},
    {"p.k = b.k AND abs(p.t - b.t) > 90", false}, {"p.k = b.k AND p.t - b.t <> 3", false},
    // One side is cast to the type of the other. Numbers without a sign have an order of their own.
    {"p.k = b.k AND CAST(b.n AS UINTEGER) BETWEEN CAST(p.n AS UBIGINT) AND greatest(CAST(p.n AS UBIGINT), CAST(7 AS UBIGINT))"}, {"p.k = b.k AND CAST(b.n AS BIGINT) <= p.t AND b.n > p.n - 4"},
    // No key, and two keys.
    {"b.t BETWEEN p.t - 1 AND p.t"}, {"p.t >= b.t AND p.t < b.e"}, {"p.k = b.k AND p.w = b.x AND b.t <= p.t"},
    // Nothing to search in.
    {"p.k = b.k AND b.t <> p.t", false}, {"p.k = b.k AND b.t + p.t < 100", false}, {"p.k = b.k AND (b.t < p.t OR b.x = 1)", false},
    {"p.k = b.k AND p.t BETWEEN SYMMETRIC b.t AND b.e", false}, {"p.k = b.k AND CAST(b.t AS VARCHAR) < CAST(p.t AS VARCHAR)", false}};

// With several threads a small join can end while the one that prepares the order is still at it. So whether a join searches is a
// question for one thread, and several only have to find the same rows.
void SameRowsAsOneByOne() {
  Session session(MakeTestRuntime({.cpu_threads = 4, .memory_limit = 2 * kMuch}), kMuch), alone(MakeTestRuntime({.cpu_threads = 1, .memory_limit = 2 * kMuch}), kMuch);
  MakeTables(session);
  MakeTables(alone);
  for (const auto& [condition, finds, can_fail] : shapes)
    for (const std::string kind : {"FULL JOIN", "SEMI JOIN", "ANTI JOIN"})
      // Without a key, a small table is tested faster than it is sorted.
      for (const std::string build : condition.find("p.k = b.k") == condition.npos ? std::vector<std::string>{"one"} : std::vector<std::string>{"b", "f"}) {
        if (build == "f" && kind != "SEMI JOIN" && kind != "FULL JOIN") continue;
        if (build == "f" && std::ranges::any_of(std::array{"b.n", "b.d", "b.r"}, [&](const char* column) { return condition.find(column) != condition.npos; })) continue;
        const auto sql = Statement("p", kind, build, condition);
        const bool semi = kind == "SEMI JOIN" || kind == "ANTI JOIN";
        const bool searches = finds && !(can_fail && semi);
        const auto run = [&] { return PairsOf(session.Sql(sql).Stream()); };
        const auto expected = OneByOne(run);
        if (run() != expected) throw std::runtime_error(sql);
        const auto before = RangeLimits().orders.load();
        if (PairsOf(alone.Sql(sql).Stream()) != expected) throw std::runtime_error(sql + " with one thread");
        // The planner can put either table into memory. The keys of both have enough rows. With p there, such a semi join tests all pairs
        // of a row and may search. Whether the planner does that depends on the condition.
        if (can_fail && semi && build == "f") continue;
        if ((RangeLimits().orders > before) != searches) throw std::runtime_error(sql + (searches ? ": no search" : ": a search"));
      }
}

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-join-range");
};

// Whether a query fails must not depend on how far the join has come with its order, so also not on the number of threads. An AND
// does not fail if one part is false, but a BETWEEN does. A semi join leaves a row at its first match, and in an order another one is
// the first.
void TheSameErrorsAsOneByOne(std::size_t threads, bool disk = false) {
  const Directory directory;
  Session session(MakeTestRuntime({threads, 2, 2 * kMuch, disk ? directory.path : std::filesystem::path()}), kMuch);
  // Every t is above all x, and y is the same for some pairs.
  for (const std::string rows : {"3", "3000"})
    session.Execute("CREATE TABLE a" + rows + " AS SELECT i, 1 AS k, 1000 + i AS t, i % 7 AS y, i % 5 AS w FROM range(" + rows + ") AS r(i)");
  session.Execute("CREATE TABLE b AS SELECT j, 1 AS k, j % 90 AS x, j % 7 AS y, j * 104729 % 2000 AS t FROM range(400) AS r(j)");
  int errors = 0, answers = 0;
  for (const std::string condition : {
           "b.x BETWEEN p.t AND 100 // (b.y - p.y)", "b.x BETWEEN 100 // (b.y - p.y) AND p.t", "b.x BETWEEN p.t AND 100 // (b.y - 3)", "p.t BETWEEN b.x + 5000 AND 100 // (p.y - 3)",
           "b.x BETWEEN p.t AND 100 // (p.y - 3)", "p.t BETWEEN b.x + 5000 AND 100 // (b.y - 3)", "b.x BETWEEN p.t AND b.y + 9223372036854775804",
           "b.x BETWEEN p.t AND p.y + 9223372036854775804", "b.x >= p.t AND b.x <= 100 // (b.y - p.y)", "b.x >= p.t AND 100 // (b.y - p.y) > 3", "b.x >= p.t + 9223372036854774000",
           // The difference is too large for some pairs.
           "(p.t + 9223372036854771800) - (b.x - 90) > 5", "(p.t + 9223372036854771800) - (b.x - 90) < 5", "abs((b.x - 90) - (p.t + 9223372036854771800)) < 5",
           // Distances of floating-point numbers. Only the upper half is a bound, and the other one fails for the last rows.
           "p.t / 1 - b.x / 1 BETWEEN 100 // (b.y + p.i - 3005) AND 5", "p.t / 1 - b.x / 1 BETWEEN b.y AND 920",
           // The same with the least whole number. It has no positive counterpart, so abs() fails as well, here for the last row.
           "p.t - (b.x - 9223372036854775807 - 1) > 5", "abs((b.x - 9223372036854775807 - 1) - (p.i - 2999)) < 5",
           // Some pairs are in the range. The semi joins find a match in one pair and fail on another one.
           "b.t <= p.t AND 100 // (b.y - p.y) > -200", "b.t BETWEEN p.t - 900 AND p.t AND 100 // (b.x - 5 * p.w) < 500"})
    for (const std::string rows : {"3", "3000"})
      for (const std::string sql : {Statement("a" + rows, "JOIN", "b", "p.k = b.k AND " + condition), Statement("a" + rows, "LEFT JOIN", "b", "p.k = b.k AND " + condition),
                                    Statement("a" + rows, "SEMI JOIN", "b", "p.k = b.k AND " + condition), "SELECT b.j, 0 AS i FROM b ANTI JOIN a" + rows + " AS p ON p.k = b.k AND " + condition,
                                    Statement("a" + rows, "JOIN", "b", condition)}) {
        const auto run = [&]() -> std::optional<Pairs> {
          try {
            const detail::JoinsGoToDisk always(disk);
            return PairsOf(session.Sql(sql).Stream({.memory_limit = disk ? 4 << 20 : kMuch}));
          } catch (const EngineError& error) {
            if (error.code() != ErrorCode::Invalid) throw;
            return {};
          }
        };
        const auto expected = OneByOne(run);
        for (size_t i = 0; i < threads; i += 2)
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

// An index block larger than the target's address limit skips the order and falls back to testing rows one by one.
void NoOrderAboveAddressLimit() {
  Session session(MakeTestRuntime({.cpu_threads = 1, .memory_limit = 2 * kMuch}), kMuch);
  MakeTables(session);
  const auto sql = Statement("p", "FULL JOIN", "b", shapes[0].condition);
  const auto expected = OneByOne([&] { return PairsOf(session.Sql(sql).Stream()); });
  const auto before_default = RangeLimits().orders.load();
  CHECK(PairsOf(session.Sql(sql).Stream()) == expected);
  CHECK(RangeLimits().orders > before_default);
  RangeLimits().max_index_bytes = 1024;
  struct Reset {
    ~Reset() { RangeLimits().max_index_bytes = std::numeric_limits<std::size_t>::max(); }
  } reset;
  const auto before_limited = RangeLimits().orders.load();
  CHECK(PairsOf(session.Sql(sql).Stream()) == expected);
  CHECK(RangeLimits().orders == before_limited);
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
void TheMemoryCanGoAtAnyMoment(std::size_t threads, bool disk = false) {
  const Directory directory;
  Session session(MakeTestRuntime({threads, 2, 2 * kMuch, disk ? directory.path : std::filesystem::path()}), kMuch);
  MakeTables(session);
  uint64_t moments = 0;
  const auto check = [&](const Query& query, const std::string& name, uint64_t step) {
    const auto expected = OneByOne([&] { return PairsOf(query.Stream()); });
    const detail::JoinsGoToDisk always(disk);
    const auto run = [&] { return PairsOf(query.Stream({.memory_limit = !disk ? kMuch : threads > 1 ? 9 << 20 : 2 << 20})); };
    for (uint64_t moment = 1;; moment += disk ? 3 * step : step) {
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
            threads > 1 || type == JoinType::Right || type == JoinType::Full || type == JoinType::LeftAnti || type == JoinType::RightAnti ? 17 : 5);
  for (const auto& kind : kinds)
    for (const size_t i : {6, 13}) check(session.Sql(Statement("p", kind, "b", shapes[i].condition)), shapes[i].condition + " with " + kind, threads == 1 ? 3 : 11);
  CHECK(threads > 1 || moments > 100);  // Several threads can end some of these joins before they have an order.
}

// The texts are so long that few pairs fit into one batch, and the join goes on in the middle of a row. A semi join leaves a row at
// its first match, which can come late.
void FewPairsFitIntoABatch() {
  const Directory directory;
  Session session(MakeTestRuntime({.cpu_threads = 1, .memory_limit = 2 * kMuch}), kMuch), on_disk(MakeTestRuntime({1, 1, 2 * kMuch, directory.path}), kMuch);
  MakeTables(session);
  session.Execute("CREATE TABLE texts AS SELECT j, 1 AS k, j * 104729 % 200 AS t, j * 104729 % 200 + 20 - j % 2 * 60 AS e, repeat('x', 400 + CAST(j % 7 AS INTEGER)) AS s FROM range(3000) AS r(j)");
  // Whole numbers could overflow in the conditions beside the range, and then a semi join does not search.
  const auto real = [](const Expr& e) { return e.Cast(Type::Float64); };
  const auto t = Col("t"), other = Col("t_right"), size = real(Col("s").Length()), w = real(Col("w"));
  // Beside the range, each row matches in a narrow window that begins later or earlier than that of the row before. So the join
  // comes from the middle of one row to the next one, and has to read far there.
  const auto place = w.Multiply(Lit(40.0)).Add(real(other));
  const auto window = place.GreaterEqual(Lit(170.0)).And(place.Less(Lit(172.0))).And(size.Add(w).Greater(Lit(0.0)));
  const auto most = size.Add(w).NotEqual(Lit(403.0));
  uint64_t moments = 0;
  for (const auto type : {JoinType::Left, JoinType::LeftSemi, JoinType::RightSemi})
    for (const auto& filter : {other.LessEqual(t).And(most), other.LessEqual(t).And(window), t.GreaterEqual(other).And(t.Less(Col("e").Add(Lit(int64_t{160})))).And(window)}) {
      const bool left_only = type == JoinType::LeftSemi || type == JoinType::LeftAnti, right_only = type == JoinType::RightSemi || type == JoinType::RightAnti;
      const auto query = session.Sql("SELECT * FROM few WHERE k = 1").Join(session.Sql("SELECT * FROM texts"), {"k"}, {"k"}, type, filter)
                             .Select({Col(right_only ? "j" : "i"), left_only ? Col("i").Alias("n") : Col("s").Length().Alias("n"), Col(left_only ? "i" : "j").Alias("other")});
      constexpr uint64_t limit = 5 << 20;
      const auto run = [&] { return PairsOf(query.Stream({.memory_limit = limit})); };
      const auto expected = OneByOne(run);
      for (uint64_t moment = 0;; moment += left_only ? 3 : 23) {
        RangeLimits().readings = moment;
        const auto pairs = run();
        const bool over = RangeLimits().readings.exchange(0) != 0;
        if (pairs != expected) throw std::runtime_error("type " + std::to_string(static_cast<int>(type)) + ", limit " + std::to_string(limit) + ", moment " + std::to_string(moment));
        if (over) break;
        ++moments;
      }
    }
  CHECK(moments > 40);

  // The join gets the order of a key while it is in the middle of a row. Some texts are much longer than the others, so it then has
  // room for a part of the pairs only. With many keys and limits, that ends at many places. Each row has a few partners, which come
  // last in the table and first in the order.
  const auto lowest = real(other).Subtract(w).Equal(Lit(0.0)).And(size.Add(w).Greater(Lit(0.0)));
  // Here the partners are at another place in the order for each row, and next to each of them is a row that has ended.
  const auto inside = real(other).Subtract(w.Multiply(Lit(37.0))).Equal(Lit(0.0)).And(size.Add(w).Greater(Lit(0.0))).And(Col("e").Greater(t));
  session.Execute("CREATE TABLE keys AS SELECT j, j % 10 AS k, 199 - j // 30 AS t, CASE WHEN j // 10 % 2 = 0 THEN 500 ELSE 0 END AS e,"
                  " repeat('x', CASE WHEN j % 50 < 5 THEN 4000 ELSE 40 END) AS s FROM range(6000) AS r(j)");
  session.Execute("CREATE TABLE asks AS SELECT i, i % 10 AS k, 195 - i % 5 AS t, i // 10 % 5 AS w FROM range(300) AS r(i)");
  // On disk each key is alone in its part, and the long texts come last. So the room ends among the last pairs of a row, and the order of
  // the key is there when the next batch begins with those.
  on_disk.RegisterTable("keys", session.Sql("SELECT j, k, t, e, repeat('x', CASE WHEN j >= 5700 THEN 4000 ELSE 40 END) AS s FROM keys").Collect());
  on_disk.RegisterTable("asks", session.Sql("SELECT * FROM asks").Collect());
  moments = 0;
  // Pairs that were tested one by one and wait for the next batch are not taken for some of the order.
  const auto close_by = other.Greater(t.Subtract(Lit(int64_t{60})));
  const std::vector<Expr> filters{lowest, inside, close_by};
  for (const auto type : {JoinType::Left, JoinType::LeftSemi})
    for (const auto& filter : filters) {
      const auto join = [&](const std::string& asks, const Session& tables) {
        return tables.Sql(asks).Join(tables.Sql("SELECT * FROM keys"), {"k"}, {"k"}, type, other.LessEqual(t).And(filter))
            .Select({Col("i"), type == JoinType::Left ? Col("s").Length().Add(Col("j")).Alias("other") : Col("w").Alias("other")});
      };
      auto query = join("SELECT * FROM asks", session);
      double limit = 700 << 10;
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
      for (; limit < (10 << 20); limit *= 1.5) check(OneByOne(run), 0);
      if (&filter == &filters.back()) {
        query = join("SELECT * FROM asks", on_disk);
        const auto expected = OneByOne([&] { return PairsOf(query.Stream()); });
        const detail::JoinsGoToDisk always;
        for (limit = 700 << 10; limit < (6 << 20); limit *= 1.5) check(expected, 0);
      }
      if (type != JoinType::Left) continue;
      query = join("SELECT * FROM asks WHERE i < 60", session);
      limit = 1700 << 10;
      const auto expected = OneByOne(run);
      for (uint64_t moment = 1;; moment += 5) {
        RangeLimits().readings = moment;
        check(expected, moment);
        if (RangeLimits().readings.exchange(0)) break;
        ++moments;
      }
    }
  CHECK(moments > 30);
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
  int limits = 0, too_small = 0;
  const auto t = Col("t"), other = Col("t_right");
  const auto close_by = other.GreaterEqual(t.Subtract(Lit(int64_t{50}))).And(other.LessEqual(t));
  const auto ask = session.Sql("SELECT * FROM ask"), many = session.Sql("SELECT * FROM many");
  const auto pairs = ask.Join(many, {"k"}, {"k"}, JoinType::Inner, close_by).Select({Col("i"), Col("j"), Col("s")});
  for (const auto& query : std::vector<Query>{
           pairs, ask.Join(many, {"k"}, {"k"}, JoinType::Left, t.GreaterEqual(other).And(t.Less(other.Add(Lit(int64_t{50})))).And(Col("x").NotEqual(Col("w")))),
           ask.Join(many, {"k"}, {"k"}, JoinType::LeftSemi, close_by),
           // The next step needs memory, too: for groups, for a sort, or for the build side of another join.
           pairs.GroupBy({Col("i"), Col("j")}, {CountRows().Alias("n")}), pairs.Sort({{"s"}, {"i"}}), many.Join(pairs, {"j"}, {"j"})}) {
    const auto rows = RowsWithin(query, kMuch);
    for (double limit = 64 << 10; limit < (6 << 20); limit *= 1.4, ++limits) {
      const auto run = [&] { return RowsWithin(query, static_cast<uint64_t>(limit)); };
      const auto with = run();
      if (with ? with != rows : OneByOne(run).has_value()) throw std::runtime_error("query " + std::to_string(limits) + " with " + std::to_string(static_cast<uint64_t>(limit)) + " bytes");
      too_small += !with;
    }
  }
  CHECK(too_small > 8 && too_small < limits / 2 && RangeLimits().orders > before);

  // Next to a small table, what a block of asking rows needs for its bounds is more than the order gives back. Each step of a long
  // calculation takes some memory, too.
  session.Execute("CREATE TABLE little AS SELECT j, 1 AS k, j * 104729 % 5000 AS t, j % 7 AS x, 'some text ' || j AS s FROM range(150) AS r(j)");
  session.Execute("CREATE TABLE asks AS SELECT i, 1 AS k, i * 7919 % 5000 AS t, i % 5 AS w FROM range(2500) AS r(i)");
  const auto orders = RangeLimits().orders.load();
  int enough = 0;
  const std::string bound = "abs(abs(p.t * 2 - p.w) // 2 + abs(p.w * 3 - p.t % 7) - p.w * 3 + greatest(p.t % 5, p.w))";
  for (const std::string sql : {Statement("asks", "LEFT JOIN", "little", "p.k = b.k AND b.t BETWEEN p.t - 50 AND p.t"), Statement("asks", "SEMI JOIN", "little", "p.k = b.k AND b.t BETWEEN p.t - 50 AND p.t"),
                                Statement("asks", "JOIN", "little", "p.k = b.k AND b.t <= " + bound + " AND b.t > " + bound + " - 50")}) {
    const auto query = session.Sql(sql);
    const auto rows = RowsWithin(query, kMuch);
    for (uint64_t limit = 64 << 10; limit < (320 << 10); limit += 16 << 10) {
      const auto with = RowsWithin(query, limit);
      if (with ? with != rows : OneByOne([&] { return RowsWithin(query, limit); }).has_value())
        throw std::runtime_error(sql + ": " + std::to_string(limit) + " bytes");
      enough += with.has_value();
    }
  }
  CHECK(enough > 10 && RangeLimits().orders > orders);
}

// A join that goes to disk makes the orders again for each part of its rows that it reads back.
void OnDisk(std::size_t threads) {
  const Directory directory;
  const auto runtime = MakeTestRuntime({threads, 2, 2 * kMuch, directory.path});
  Session session(runtime, kMuch);
  MakeTables(session);
  const auto check = [&](const Query& query, const std::string& name, uint64_t limit, bool searches) {
    const auto expected = OneByOne([&] { return PairsOf(query.Stream()); });
    const detail::JoinsGoToDisk always;
    const auto orders = RangeLimits().orders.load(), spilled = runtime->stats().total_spilled_bytes;
    if (PairsOf(query.Stream({.memory_limit = limit})) != expected) throw std::runtime_error(name + ": other rows");
    if (runtime->stats().total_spilled_bytes == spilled) throw std::runtime_error(name + ": nothing on disk");
    if ((RangeLimits().orders > orders) != searches) throw std::runtime_error(name + (searches ? ": no search" : ": a search"));
  };
  for (const auto& [condition, finds, can_fail] : shapes)
    for (const std::string kind : {"FULL JOIN", "SEMI JOIN", "ANTI JOIN"}) {
      const bool semi = kind == "SEMI JOIN" || kind == "ANTI JOIN";
      check(session.Sql(Statement("p", kind, "b", condition)), condition + " with " + kind, 3 << 20, finds && !(can_fail && semi));
    }
  // The first rows in an order can end too early. And a range of asking rows can be longer than a block of the search, if few of them have
  // a partner.
  const auto t = Col("t"), other = Col("t_right");
  const auto asks = session.FromTable(session.Sql("SELECT i, 1 AS k, CASE WHEN i % 1024 IN (0, 1023) THEN i // 1024 * 37 % 200 ELSE 1000 END AS t FROM range(8000) AS r(i)").Collect());
  for (const auto type : types) {
    const bool right_only = type == JoinType::RightSemi || type == JoinType::RightAnti, left_only = type == JoinType::LeftSemi || type == JoinType::LeftAnti;
    const auto pairs = [&](const Query& join) { return join.Select({Col(right_only ? "j" : "i"), Col(left_only ? "i" : "j").Alias("other")}); };
    check(pairs(session.Sql("SELECT i, k, t FROM p").Join(session.Sql("SELECT j, k, t, e FROM b"), {"k"}, {"k"}, type,
                                                                 t.GreaterEqual(other).And(other.Greater(t.Subtract(Lit(int64_t{6})))).And(t.Less(Col("e"))))), "ends", 3 << 20, true);
    if (type != JoinType::Left && type != JoinType::LeftSemi) continue;
    check(pairs(asks.Join(session.Sql("SELECT j, k, t FROM one WHERE j < 200"), {"k"}, {"k"}, type, other.LessEqual(t).And(other.GreaterEqual(t.Subtract(Lit(int64_t{1})))))),
          "many that ask", 9 << 20, true);
  }
  // One key whose rows come in several parts, and each asking row has partners in all of them. Then half of the rows with that key, and
  // the others with keys of their own, which come before it or after it.
  for (const std::string key : {"1", "CASE WHEN j < 2500 THEN 1 ELSE j END", "CASE WHEN j >= 2500 THEN 1 ELSE j + 10 END"}) {
    const auto one = session.FromTable(session.Sql("SELECT j, " + key + " AS k, t, e, x, s || repeat('x', CASE WHEN j % 50 < 5 THEN 3000 ELSE 60 END) AS s FROM one").Collect());
    for (const auto type : key == "1" ? types : std::vector<JoinType>{JoinType::Full, JoinType::LeftSemi})
      for (const auto& filter : WideRanges()) {
        if (filter.keys.empty() && key != "1") continue;
        const bool right_only = type == JoinType::RightSemi || type == JoinType::RightAnti, left_only = type == JoinType::LeftSemi || type == JoinType::LeftAnti;
        check(session.Sql(filter.keys.empty() ? "SELECT * FROM few WHERE i < 60" : "SELECT * FROM few").Join(one, filter.keys, filter.keys, type, filter.expr)
                  .Select({Col(right_only ? "j" : "i"), left_only ? Col("i").Alias("n") : Col("s").Length().Alias("n")}),
              key + ", type " + std::to_string(static_cast<int>(type)), threads > 1 ? 9 << 20 : 700 << 10, true);
      }
    // If somebody asks for the order of the left rows, all partners of each stand together, from whichever part they come.
    const detail::JoinsGoToDisk always;
    for (const auto type : {JoinType::Inner, JoinType::Left}) {
      auto stream = detail::QueryAccess::KeepOrder(session.Sql("SELECT * FROM few").Join(one, {"k"}, {"k"}, type, WideRanges()[0].expr))
                        .Select({Col("i"), Col("j")}).Stream({.memory_limit = threads > 1 ? 9 << 20 : 700 << 10});
      int64_t last = 0;
      while (const auto batch = stream.Next()) {
        const auto& column = detail::Columns(*batch)[0];
        const auto* numbers = reinterpret_cast<const int64_t*>(column.values.data()) + column.offset;
        CHECK(last <= numbers[0] && std::is_sorted(numbers, numbers + batch->num_rows()));
        last = numbers[batch->num_rows() - 1];
      }
      CHECK(last > 6000);
    }
  }
}

// On disk, too, no limit makes a join fail that is enough without the order.
void NoLimitFailsForTheOrderOnDisk() {
  const Directory directory;
  Session session(MakeTestRuntime({1, 1, 2 * kMuch, directory.path}), kMuch);
  session.Execute("CREATE TABLE many AS SELECT j, j % 3 AS k, j * 104729 % 5000 AS t, 'some text ' || j AS s FROM range(2500) AS r(j)");
  session.Execute("CREATE TABLE ask AS SELECT i, i % 3 AS k, i * 7919 % 5000 AS t, i % 5 AS w FROM range(250) AS r(i)");
  const auto t = Col("t"), other = Col("t_right");
  const auto close_by = other.GreaterEqual(t.Subtract(Lit(int64_t{50}))).And(other.LessEqual(t));
  const auto ask = session.Sql("SELECT * FROM ask"), many = session.Sql("SELECT * FROM many");
  const auto pairs = ask.Join(many, {"k"}, {"k"}, JoinType::Inner, close_by).Select({Col("i"), Col("j"), Col("s")});
  const auto before = RangeLimits().orders.load();
  int limits = 0, too_small = 0;
  for (const auto& query : std::vector<Query>{pairs, ask.Join(many, {"k"}, {"k"}, JoinType::Full, close_by), pairs.Sort({{"s"}, {"i"}}), many.Join(pairs, {"j"}, {"j"})}) {
    const auto rows = RowsWithin(query, kMuch);
    for (double limit = 48 << 10; limit < (1 << 20); limit *= 1.6, ++limits) {
      const auto run = [&] { return RowsWithin(query, static_cast<uint64_t>(limit)); };
      const auto with = run();
      if (with ? with != rows : OneByOne(run).has_value()) throw std::runtime_error("query " + std::to_string(limits) + " with " + std::to_string(static_cast<uint64_t>(limit)) + " bytes");
      too_small += !with;
    }
  }
  CHECK(too_small > 2 && too_small < limits / 2 && RangeLimits().orders > before);

  // The other condition makes a long text for each pair. Where that and the order do not fit together, the order has to go.
  session.Execute("CREATE TABLE words AS SELECT j, j % 40 AS k, j * 104729 % 5000 AS t, 'some text ' || j AS s FROM range(8000) AS r(j)");
  session.Execute("CREATE TABLE asks AS SELECT i, i % 40 AS k, i * 7919 % 5000 AS t, i % 5 AS w FROM range(8000) AS r(i)");
  struct Texts { std::string values; int times; double from, to; };
  int enough = 0;
  for (const auto& [values, times, from, to] : {Texts{"sum(a.i), count(*)", 10, 313600, 400000}, {"sum(a.i), count(*)", 20, 493455, 500000}}) {
    const auto query = session.Sql("SELECT " + values + " FROM asks a JOIN (SELECT j, k, t, upper(s) AS s FROM words) m ON a.k = m.k AND m.t BETWEEN a.t - 300 AND a.t"
                                   " AND length(repeat(m.s, " + std::to_string(times) + " + a.w)) > 100");
    const auto rows = RowsWithin(query, kMuch);
    for (double limit = from; limit < to; limit *= 1.12) {
      const auto run = [&] { return RowsWithin(query, static_cast<uint64_t>(limit)); };
      const auto with = run();
      if (with ? with != rows : OneByOne(run).has_value()) throw std::runtime_error("long texts with " + std::to_string(static_cast<uint64_t>(limit)) + " bytes");
      enough += with.has_value();
    }
  }
  CHECK(enough == 4);
}

// Between the limit for which the order fits into memory and the one for which the rows do not, the join goes to disk for the order.
// It knows how many rows have the same key from so many of them.
void EachLimitHasAnOrder(uint32_t counted) {
  const auto before = RangeLimits().counted.exchange(counted);
  const Directory directory;
  const auto runtime = MakeTestRuntime({1, 1, 2 * kMuch, directory.path});
  Session session(runtime, kMuch);
  session.Execute("CREATE TABLE b AS SELECT j, 1 AS k, 'a key of text' AS s, j * 7919 % 9973 AS t, j * 7919 % 9973 + 3 AS e FROM range(12000) AS r(j)");
  session.Execute("CREATE TABLE p AS SELECT i, 1 AS k, 'a key of text' AS s, i * 104729 % 9973 AS t FROM range(3000) AS r(i)");
  const auto query = [&](const std::string& probe, const std::string& build, const std::string& key = "k", bool has_end = false) {
    const auto t = Col("t"), other = Col("t_right");
    const auto range = has_end ? t.GreaterEqual(other).And(t.Less(Col("e"))) : other.LessEqual(t).And(other.Greater(t.Subtract(Lit(int64_t{3}))));
    return session.Sql(probe).Join(session.Sql(build), key.empty() ? std::vector<std::string>{} : std::vector{key}, key.empty() ? std::vector<std::string>{} : std::vector{key}, JoinType::Inner, range).Select({Col("i"), Col("j")});
  };
  for (const auto& [key, has_end] : std::vector<std::pair<std::string, bool>>{{"k", false}, {"k", true}, {"s", false}, {"", false}, {"", true}}) {
    const auto searched = query("SELECT * FROM p", "SELECT * FROM b", key, has_end);
    const auto expected = PairsOf(searched.Stream());
    bool in_memory = false, on_disk = false;
    for (double limit = 1 << 19; limit < 8 << 20; limit *= 1.15) {
      const auto orders = RangeLimits().orders.load(), spilled = runtime->stats().total_spilled_bytes;
      CHECK(PairsOf(searched.Stream({.memory_limit = static_cast<uint64_t>(limit)})) == expected);
      if (RangeLimits().orders == orders) throw std::runtime_error("no order for " + key + (has_end ? " and an end" : "") + " with " + std::to_string(static_cast<uint64_t>(limit)) + " bytes");
      (runtime->stats().total_spilled_bytes > spilled ? on_disk : in_memory) = true;
    }
    CHECK(in_memory && on_disk);
  }
  // Few rows that ask, or few rows for a key, are not worth the way over the disk. So these go there only if they do without the search.
  session.Execute("CREATE TABLE five AS SELECT * FROM p WHERE i < 5");
  session.Execute("CREATE TABLE single AS SELECT j, j // 4 AS k, t, e FROM b");
  session.Execute("CREATE TABLE each AS SELECT i, i AS k, t FROM p");  // one row for each of these keys
  const auto unknown = query("SELECT * FROM each UNION ALL SELECT * FROM each WHERE i < 5", "SELECT * FROM single", "k", true);
  for (const auto& few : {query("SELECT * FROM five", "SELECT * FROM b"), query("SELECT * FROM each", "SELECT * FROM single", "k", true), unknown})
    for (double limit = 1 << 19; limit < 8 << 20; limit *= 1.15) {
      const auto goes_to_disk = [&] {
        const auto spilled = runtime->stats().total_spilled_bytes;
        PairsOf(few.Stream({.memory_limit = static_cast<uint64_t>(limit)}));
        return runtime->stats().total_spilled_bytes > spilled;
      };
      CHECK(goes_to_disk() == OneByOne(goes_to_disk));
    }
  // Without a directory the join compares the pairs one by one, as before, and no limit makes it fail for that.
  Session nowhere(MakeTestRuntime({.cpu_threads = 1, .memory_limit = 2 * kMuch}), kMuch);
  for (const std::string name : {"p", "b"}) nowhere.RegisterTable(name, session.Sql("SELECT * FROM " + name).Collect());
  const auto alone = nowhere.Sql("SELECT p.i, b.j FROM p LEFT JOIN b ON p.k = b.k AND b.t <= p.t AND b.t > p.t - 3");
  const auto rows = RowsWithin(alone, kMuch);
  for (double limit = 1 << 19; limit < 4 << 20; limit *= 1.4) {
    const auto with = RowsWithin(alone, static_cast<uint64_t>(limit));
    CHECK(with ? with == rows : !OneByOne([&] { return RowsWithin(alone, static_cast<uint64_t>(limit)); }));
  }
  RangeLimits().counted = before;
}

// One thread stands still with an order that is ready, but that it has not published. The others see nothing of the order, and do
// all that is left in the meantime. If the sort is a long one, they wait for it, and have to be woken after that. Without a key, they
// have taken blocks of thousands of rows by then, which are larger than those of a search.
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
    tables.Execute("CREATE TABLE large AS SELECT i, i * 7919 % 200 AS t, i % 5 AS w FROM range(8000) AS r(i)");
    for (const std::string name : {"parts", "b", "one", "large"}) session.RegisterTable(name, tables.Sql("SELECT * FROM " + name).Collect());
  }
  for (uint64_t seed = long_sort; seed < 14; seed += 5)
    for (const auto& kind : kinds)
      for (const auto& sql : {Statement("parts", kind, "b", shapes[seed].condition), seed < 5 ? Statement("parts", kind, "one", "p.k = b.k AND b.t BETWEEN p.t - 1 AND p.t")
                                                                                            : Statement("large", kind, "b", "b.t <= p.t AND b.e > p.t AND b.x > p.w")}) {
        const auto expected = OneByOne([&] { return run(sql); });
        order->Seed(seed);
        RangeLimits().before_publish = [] {
          RangeLimits().before_publish = nullptr;
          // Here this thread does what other threads would do, and those do not read the order that this one reads.
          const auto readings = std::exchange(detail::spare_readings, 0);
          steps += order->RunOthers();
          detail::spare_readings = readings;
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
  RUN(SameRowsAsOneByOne());
  RUN(TheSameErrorsAsOneByOne(1));
  RUN(TheSameErrorsAsOneByOne(4));
  RUN(TheSameErrorsAsOneByOne(1, true));
  RUN(NoOrderForLittle());
  RUN(NoOrderAboveAddressLimit());
  RUN(TheMemoryCanGoAtAnyMoment(1));
  RUN(TheMemoryCanGoAtAnyMoment(4));
  RUN(TheMemoryCanGoAtAnyMoment(1, true));
  RUN(TheMemoryCanGoAtAnyMoment(4, true));
  RUN(FewPairsFitIntoABatch());
  RUN(NoLimitFailsForTheOrder());
  RUN(OnDisk(1));
  RUN(OnDisk(4));
  RUN(NoLimitFailsForTheOrderOnDisk());
  RUN(EachLimitHasAnOrder(1 << 14));
  RUN(EachLimitHasAnOrder(50));
  std::size_t steps = 0;
  RUN(steps = StepsWhileOneSorts(false));
  RUN(CHECK(StepsWhileOneSorts(true) < steps / 2));
  // Such a query would wait for itself if its memory ran out just then.
  RUN(CHECK(detail::BudgetState::asked_while_reading == 0));
}
