// SPDX-License-Identifier: MIT
// ASOF joins and window joins with keys, times and values of every type, and among other steps of a query. The right rows are those of
// an ordinary join in SQL with an inequality, which has no code in common with them.
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <string>
#include <vector>

#include "check.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "sort.h"
#include "test_platform.h"
#include "timeseries/series_probe.h"
#include "window_frame.h"
#ifdef QUIXOTE_TEST_PARQUET
#include <functional>
#include "quixote/parquet.h"
#endif

using namespace quixote;

namespace {
std::vector<std::string> Rows(const Query& query) {
  std::vector<std::string> rows;
  const auto table = query.Collect({.max_contexts = 4});
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(detail::ShowRow(batch, row));
  return rows;
}
std::vector<std::string> Sorted(std::vector<std::string> rows) {
  std::ranges::sort(rows);
  return rows;
}
void CheckSame(const std::vector<std::string>& got, const std::vector<std::string>& want, const std::string& what) {
  if (got != want) {
    size_t at = 0;
    while (at < got.size() && at < want.size() && got[at] == want[at]) ++at;
    std::cerr << what << ": " << got.size() << " and " << want.size() << " rows, and row " << at << " is " << (at < got.size() ? got[at] : "missing")
              << " and not " << (at < want.size() ? want[at] : "there") << '\n';
  }
  CHECK(got == want);
}

// Four values of a type. The third is NULL, and two are not equal only in a part that is easy to miss: a sign, a zero byte, no text at all.
struct Kind {
  std::string type;
  std::vector<std::string> values;
};
const std::vector<Kind> kKinds{
    {"BOOLEAN", {"true", "false", "NULL", "true"}}, {"TINYINT", {"-1", "1", "NULL", "127"}}, {"UTINYINT", {"255", "1", "NULL", "127"}},
    {"SMALLINT", {"-1", "1", "NULL", "300"}}, {"INTEGER", {"-1", "1", "NULL", "7"}}, {"UBIGINT", {"18446744073709551615", "1", "NULL", "7"}},
    {"DATE", {"'1969-12-31'", "'1970-01-02'", "NULL", "'1970-01-08'"}}, {"TIME", {"'00:00:00'", "'00:00:01'", "NULL", "'23:59:59'"}},
    {"TIMESTAMP_NS", {"'1970-01-01'", "'1970-01-01 00:00:00.000000001'", "NULL", "'2024-01-01'"}},
    {"VARCHAR", {"''", "'a'", "NULL", "'a' || chr(0) || 'b'"}}, {"BLOB", {"''", "'\\x00'", "NULL", "'\\x00\\x00'"}}};
const Kind& KindOf(const std::string& type) { return *std::ranges::find(kKinds, type, &Kind::type); }

// A table with a number `n`, a time `t` and a key of each type. The rows are in the order of time, or not.
void MakeSeries(Session& session, const std::string& name, int rows, int step, const std::vector<std::string>& types, bool by_time) {
  std::string columns;
  for (size_t k = 0; k < types.size(); ++k) {
    const auto& [type, values] = KindOf(types[k]);
    columns += ", CASE (i * " + std::to_string(step) + " + " + std::to_string(k) + ") % 4";
    for (size_t v = 0; v < 4; ++v) columns += " WHEN " + std::to_string(v) + " THEN CAST(" + values[v] + " AS " + type + ")";
    columns += " END AS k" + std::to_string(k);
  }
  session.Execute("CREATE OR REPLACE TABLE " + name + " AS SELECT i AS n, " + (by_time ? "i" : "i * 37 % 50") + " AS t" + columns + " FROM range(" + std::to_string(rows) + ") AS r(i)");
}

void KeysOfEveryType(Session& session) {
  std::vector<std::vector<std::string>> keys{{"VARCHAR", "INTEGER"}, {"BOOLEAN", "BLOB", "DATE"}, {"UTINYINT", "TIMESTAMP_NS"}};
  for (const auto& kind : kKinds) keys.push_back({kind.type});
  for (const auto& types : keys)
    for (const bool by_time : {false, true}) {
      MakeSeries(session, "a", 50, 1, types, by_time);
      MakeSeries(session, "b", 80, 3, types, by_time);
      std::vector<std::string> names;
      std::string equal;
      for (size_t k = 0; k < types.size(); ++k) {
        names.push_back("k" + std::to_string(k));
        equal += (k ? " AND a." : "a.") + names.back() + " = b." + names.back();
      }
      const auto a = session.Sql("FROM a"), b = session.Sql("FROM b");
      CheckSame(Rows(a.AsofJoin(b, names, names, "t", "t").Select({Col("n"), Col("n_right")})),
                Rows(session.Sql("SELECT a.n, arg_max(b.n, b.t * 1000 + b.n) AS m FROM a LEFT JOIN b ON " + equal + " AND b.t <= a.t GROUP BY a.n ORDER BY a.n")), "keys " + types[0]);
      CheckSame(Rows(a.WindowJoin(b, names, names, "t", "t", {CountRows().Alias("c"), Col("n").Sum().Alias("s")}, {-9, 4}).Select({Col("n"), Col("c"), Col("s")})),
                Rows(session.Sql("SELECT a.n, count(b.n) AS c, sum(b.n)::BIGINT AS s FROM a LEFT JOIN b ON " + equal + " AND b.t BETWEEN a.t - 9 AND a.t + 4 GROUP BY a.n ORDER BY a.n")),
                "keys of a window join " + types[0]);
      // Large texts have offsets of 64 bits.
      if (types != std::vector<std::string>{"VARCHAR"}) continue;
      const auto wide = [&](const Query& query) { return query.Select({Col("n"), Col("t"), Col("k0").Cast(Type::LargeUtf8()).Alias("k0")}); };
      CHECK(Rows(wide(a).AsofJoin(wide(b), names, names, "t", "t").Select({Col("n"), Col("n_right")})) == Rows(a.AsofJoin(b, names, names, "t", "t").Select({Col("n"), Col("n_right")})));
    }
}

// The times are small numbers in the tables, times a factor that brings the upper half of an unsigned type into use.
struct Time {
  Type type;
  Expr value;
  int64_t step;
  std::string unit;
};

void TimesOfEveryType(Session& session) {
  for (const auto& [name, rows] : std::vector<std::pair<std::string, int>>{{"a", 70}, {"b", 90}})
    session.Execute("CREATE OR REPLACE TABLE " + name + " AS SELECT i AS n, CASE WHEN i % 11 <> 3 THEN i * 37 % 50 END AS t, i % 2 AS k FROM range(" + std::to_string(rows) + ") AS r(i)");
  const auto t = Col("t");
  const auto times = [&](int64_t factor) { return t.Multiply(Lit(factor)); };
  std::vector<Time> kinds{
      {Type::Int8, times(2).Cast(Type::Int8), 2, ""}, {Type::UInt8, times(5).Cast(Type::UInt8), 5, ""}, {Type::Int16, times(600).Cast(Type::Int16), 600, ""},
      {Type::UInt16, times(1300).Cast(Type::UInt16), 1300, ""}, {Type::Int32, times(40'000'000).Cast(Type::Int32), 40'000'000, ""},
      {Type::UInt32, times(85'000'000).Cast(Type::UInt32), 85'000'000, ""}, {Type::Int64, times(int64_t{1} << 57), int64_t{1} << 57, ""},
      {Type::UInt64, t.Cast(Type::UInt64).Multiply(LitUInt64(360'000'000'000'000'000)), 360'000'000'000'000'000, ""}, {Type::Date32, Lit(std::chrono::sys_days{}).DateAddDays(t), 1, "day"}};
  for (const auto& [unit, name] : std::vector<std::pair<TimeUnit, std::string>>{{TimeUnit::Second, "second"}, {TimeUnit::Milli, "millisecond"}, {TimeUnit::Micro, "microsecond"}, {TimeUnit::Nano, ""}}) {
    if (!name.empty()) kinds.push_back({Type::Timestamp(unit), t.Cast(Type::Timestamp(unit)), 1, name});
    kinds.push_back({Type::Timestamp(unit, "Europe/Berlin"), times(1000).Cast(Type::Timestamp(unit, "Europe/Berlin")), unit == TimeUnit::Nano ? 1 : 1000, name.empty() ? "microsecond" : name});
    kinds.push_back({Type::Duration(unit), times(name.empty() ? 1000 : 1).Cast(Type::Duration(unit)), 1, name.empty() ? "microsecond" : name});
    // A time of day is a part of a timestamp.
    const bool coarse = unit == TimeUnit::Second || unit == TimeUnit::Milli;
    kinds.push_back({Type::Time(unit), times(coarse ? 1 : 1000).Cast(Type::Timestamp(unit)).Cast(Type::Time(unit)), coarse || unit == TimeUnit::Nano ? 1 : 1000, coarse ? name : "microsecond"});
  }
  const auto distance = [](const Time& time, int64_t steps) { return time.unit.empty() ? FrameBound(steps * time.step) : FrameBound(steps * time.step, time.unit); };
  for (const auto& time : kinds) {
    const auto side = [&](const std::string& name) { return session.Sql("FROM " + name).Select({Col("n"), Col("k"), time.value.Alias("t")}); };
    const auto a = side("a"), b = side("b");
    CHECK(a.schema().fields[2].type == time.type);
    for (const bool forward : {false, true})
      for (const bool strict : {false, true}) {
        const std::string sql = std::string("SELECT a.n, ") + (forward ? "arg_min" : "arg_max") + "(b.n, b.t * 1000 + b.n) AS m FROM a LEFT JOIN b ON a.k = b.k AND b.t " +
                                (forward ? ">" : "<") + (strict ? "" : "=") + " a.t AND abs(b.t - a.t) <= 6 GROUP BY a.n ORDER BY a.n";
        CheckSame(Rows(a.AsofJoin(b, {"k"}, {"k"}, "t", "t", {.forward = forward, .strict = strict, .within = distance(time, 6)}).Select({Col("n"), Col("n_right")})),
                  Rows(session.Sql(sql)), "times " + time.type.ToString());
      }
    for (const bool closed : {false, true}) {
      const std::string sql = std::string("SELECT a.n, count(b.n) AS c, min(b.n) AS m FROM a LEFT JOIN b ON a.k = b.k AND b.t ") + (closed ? ">=" : ">") + " a.t - 7 AND b.t " +
                              (closed ? "<=" : "<") + " a.t + 3 GROUP BY a.n ORDER BY a.n";
      CheckSame(Rows(a.WindowJoin(b, {"k"}, {"k"}, "t", "t", {CountRows().Alias("c"), Col("n").Min().Alias("m")}, {distance(time, -7), distance(time, 3), closed, closed})
                         .Select({Col("n"), Col("c"), Col("m")})),
                Rows(session.Sql(sql)), "times of a window join " + time.type.ToString());
    }
  }
  // Farther than any two times lie apart. In microseconds the lowest 64 bits of this distance are zero.
  const FrameBound since(-(int64_t{1} << 57), "week"), within(int64_t{1} << 57, "week");
  const auto early = session.Sql("SELECT TIMESTAMP '2020-01-01' AS t, 1 AS v"), late = session.Sql("SELECT TIMESTAMP '2024-01-01' AS t");
  CHECK(Rows(late.AsofJoin(early, {}, {}, "t", "t", {.within = within}).Select({Col("v")})) == std::vector<std::string>{"1"});
  CHECK(Rows(late.WindowJoin(early, {}, {}, "t", "t", {CountRows().Alias("c")}, {since, 0}).Select({Col("c")})) == std::vector<std::string>{"1"});
}

void ValuesOfEveryType(Session& session) {
  // Without NULLs in the time and the key, and with NULLs in every value or in none.
  for (const std::string some : {"true", "i % 5 <> 2"}) {
    session.Execute("CREATE OR REPLACE TABLE a AS SELECT i AS n, i * 13 % 90 AS t, i % 4 AS k FROM range(120) AS r(i);"
                    "CREATE OR REPLACE TABLE b AS SELECT n, t, k, CASE WHEN " + some + " THEN i % 3 = 0 END AS flag, CASE WHEN " + some + " THEN (i % 100)::TINYINT END AS tiny,"
                    " CASE WHEN " + some + " THEN (i * 7)::SMALLINT END AS small, CASE WHEN " + some + " THEN (i * 70000)::INTEGER END AS medium,"
                    " CASE WHEN " + some + " THEN repeat('x', i % 40) || i % 7 END AS word, CASE WHEN " + some + " THEN (i * 0.25)::DECIMAL(12, 2) END AS price,"
                    " CASE WHEN " + some + " THEN DATE '2024-01-01' + (i % 30)::INTEGER END AS day, CASE WHEN " + some + " THEN (i * 7 % 64) / 4::DOUBLE END AS x,"
                    " CASE WHEN " + some + " THEN [i % 9, NULL, i] END AS list, CASE WHEN " + some + " THEN {'p': i % 6, 'q': 'q' || i} END AS pair"
                    " FROM (SELECT i, i AS n, i * 29 % 100 AS t, i % 3 AS k FROM range(300) AS r(i)) AS q");
    const std::string values = "b.flag, b.tiny, b.small, b.medium, b.word, b.price, b.day, b.x, b.list, b.pair";
    const auto a = session.Sql("FROM a"), b = session.Sql("FROM b");
    std::vector<Expr> picked{Col("n"), Col("n_right")};
    for (const auto* name : {"flag", "tiny", "small", "medium", "word", "price", "day", "x", "list", "pair"}) picked.push_back(Col(name));
    CheckSame(Rows(a.AsofJoin(b, {"k"}, {"k"}, "t", "t").Select(picked)),
              Rows(session.Sql("SELECT e.n, e.m, " + values + " FROM (SELECT a.n, arg_max(b.n, b.t * 1000 + b.n) AS m FROM a LEFT JOIN b ON a.k = b.k AND b.t <= a.t GROUP BY a.n) AS e"
                               " LEFT JOIN b ON e.m = b.n ORDER BY e.n")), "values");
    // The sums are exact, as all numbers are quarters.
    const auto joined = a.WindowJoin(b, {"k"}, {"k"}, "t", "t", {
        Col("flag").Count().Alias("c0"), Col("tiny").Sum().Alias("c1"), Col("word").Min().Alias("c2"), Col("word").Max().Alias("c3"), Col("price").Sum().Alias("c4"),
        Col("day").Max().Alias("c5"), Col("x").Avg().Alias("c6"), Col("x").StddevSamp().Alias("c7"), Col("list").Min().Alias("c8"), Col("list").Max().Alias("c9"),
        Col("pair").Min().Alias("c10"), Col("pair").Max().Alias("c11"), Col("word").CountDistinct().Alias("c12"), Col("word").LastValue().Alias("c13"),
        Col("x").Multiply(Col("medium")).Sum().Alias("c14"), Col("word").FirstValue(true).Alias("c15")}, {-20, 5});
    CheckSame(Rows(session.Sql("SELECT n, c0, c1, c2, c3, c4, c5, c6, round(c7, 9) AS c7, c8, c9, c10, c11, c12, c13, c14, c15 FROM j ORDER BY n", {{"j", joined}})),
              Rows(session.Sql("SELECT a.n, count(b.flag), sum(b.tiny)::BIGINT, min(b.word), max(b.word), sum(b.price), max(b.day), avg(b.x), round(stddev(b.x), 9), min(b.list), max(b.list),"
                               " min(b.pair), max(b.pair), count(DISTINCT b.word), last(b.word ORDER BY b.t, b.n), sum(b.x * b.medium),"
                               " first(b.word ORDER BY b.t, b.n) FILTER (WHERE b.word IS NOT NULL)"
                               " FROM a LEFT JOIN b ON a.k = b.k AND b.t BETWEEN a.t - 20 AND a.t + 5 GROUP BY a.n ORDER BY a.n")), "aggregates");
  }
}

// Long ranges over rows in no order, so that the ranges of one row and the next lie far apart. What a range has computed can serve the next one,
// or not.
void LongRanges(Session& session) {
  for (const std::string seed : {"7919", "104729", "48611"}) {
    session.Execute("CREATE OR REPLACE TABLE a AS SELECT i AS n, i * " + seed + " % 4 AS k, i * i * " + seed + " % 307 AS t FROM range(200) AS r(i);"
                    "CREATE OR REPLACE TABLE b AS SELECT i AS n, i * " + seed + " % 3 AS k, i * i * " + seed + " % 299 AS t, CASE WHEN i % 3 > 0 THEN (i * " + seed + " % 4001) / 16::DOUBLE - 100 END AS x,"
                    " chr((120 + i % 3)::INTEGER) AS s FROM range(900) AS r(i)");
    const auto a = session.Sql("FROM a"), b = session.Sql("FROM b");
    for (const auto& [range, condition] : std::vector<std::pair<TimeRange, std::string>>{
             {{-40, 10}, "b.t BETWEEN a.t - 40 AND a.t + 10"}, {{-250, 0}, "b.t BETWEEN a.t - 250 AND a.t"}, {{5, 8}, "b.t BETWEEN a.t + 5 AND a.t + 8"},
             {{{}, 0}, "b.t <= a.t"}, {{0, {}}, "b.t >= a.t"}}) {
      const auto joined = a.WindowJoin(b, {"k"}, {"k"}, "t", "t", {Col("x").Avg().Alias("c0"), Col("x").StddevSamp().Alias("c1"), Col("x").Min().Alias("c2"), Col("s").CountDistinct().Alias("c3"),
                                                                  Col("n").Multiply(Col("x")).Sum().Alias("c4"), Col("x").Max().Alias("c5"), Col("s").Max().Alias("c6")}, range);
      CheckSame(Rows(session.Sql("SELECT n, c0, round(c1, 6) AS c1, c2, c3, c4, c5, c6 FROM j ORDER BY n", {{"j", joined}})),
                Rows(session.Sql("SELECT a.n, avg(b.x), round(stddev(b.x), 6), min(b.x), count(DISTINCT b.s), sum(b.n * b.x), max(b.x), max(b.s) FROM a LEFT JOIN b ON a.k = b.k AND " +
                                 condition + " GROUP BY a.n ORDER BY a.n")), "ranges with " + condition);
    }
  }
}

// Planning changes a query by what it knows about the steps in it, so a mistake shows only with other steps around the join. `j` is the join, or
// a table with the same rows.
const std::vector<std::string> kStatements{
    "SELECT * FROM j", "SELECT v, k FROM j WHERE v IS NULL", "SELECT count(*), count(v), sum(v), min(n) FROM j", "SELECT k, count(*), max(v) FROM j GROUP BY k",
    "SELECT DISTINCT v FROM j", "SELECT DISTINCT k, t FROM j WHERE v > 5", "SELECT n FROM j WHERE v = (SELECT max(v) FROM j)",
    "SELECT n FROM j WHERE EXISTS (SELECT 1 FROM b WHERE b.v = j.v)", "SELECT n FROM j WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.v = j.v AND b.t > 10)",
    "SELECT n FROM j WHERE v IN (SELECT v FROM b WHERE t > 8)", "SELECT n FROM j WHERE v NOT IN (SELECT v FROM b WHERE t > 8)",
    "SELECT a.n, (SELECT max(v) FROM j WHERE j.k = a.k) FROM a", "SELECT a.n, (SELECT count(*) FROM j WHERE j.n = a.n AND j.v IS NOT NULL) FROM a",
    "SELECT a.n, j.v FROM a JOIN j ON a.n = j.n", "SELECT a.n, j.v FROM a LEFT JOIN j ON a.n = j.n AND j.v > 3", "SELECT x.n, y.v FROM j x JOIN j y ON x.v = y.n",
    "SELECT j.n, b.t FROM j LEFT JOIN b ON j.v = b.v", "SELECT n, v FROM j UNION ALL SELECT n, v FROM j", "SELECT v FROM j UNION SELECT v FROM b",
    "SELECT v FROM b EXCEPT SELECT v FROM j", "SELECT v FROM j INTERSECT SELECT v FROM b", "SELECT n, v FROM j ORDER BY n LIMIT 7",
    "SELECT n, v FROM j ORDER BY v DESC NULLS LAST, n LIMIT 5 OFFSET 2", "SELECT count(*) FROM (SELECT * FROM j LIMIT 9)", "SELECT sum(n) FROM (SELECT n FROM j ORDER BY t, n LIMIT 9)",
    "SELECT n, sum(v) OVER (PARTITION BY k ORDER BY n) FROM j", "SELECT n, row_number() OVER (ORDER BY n) FROM j WHERE v IS NOT NULL",
    "WITH c AS (SELECT k, count(*) AS c FROM j GROUP BY k) SELECT j.n, c.c FROM j JOIN c USING (k)",
    "SELECT n FROM (SELECT n, v FROM j UNION ALL SELECT n, k FROM a) WHERE v > 2 GROUP BY n HAVING count(*) > 1"};

void AmongOtherSteps(Session& session) {
  for (const std::string seed : {"7", "11", "13", "29"}) {
    // `a` has a number of its own in each row. A match can have any time, and many rows have none.
    session.Execute("CREATE OR REPLACE TABLE a AS SELECT i AS n, i * " + seed + " % 5 AS k, i * i * " + seed + " % 20 AS t FROM range(40) AS r(i);"
                    "CREATE OR REPLACE TABLE b AS SELECT i AS v, i * " + seed + " % 4 AS k, (i * 3 + " + seed + ") * i % 20 AS t FROM range(12) AS r(i);"
                    "ALTER TABLE a ADD PRIMARY KEY (n) NOT ENFORCED; ALTER TABLE b ADD PRIMARY KEY (v) NOT ENFORCED");
    const auto joined = session.Sql("FROM a").AsofJoin(session.Sql("FROM b"), {"k"}, {"k"}, "t", "t").Select({Col("n"), Col("k"), Col("t"), Col("v")});
    session.Execute("CREATE OR REPLACE TABLE plain AS SELECT a.n, a.k, a.t, arg_max(b.v, b.t * 1000 + b.v) AS v FROM a LEFT JOIN b ON a.k = b.k AND b.t <= a.t GROUP BY a.n, a.k, a.t");
    const auto plain = session.Sql("FROM plain");
    CHECK(Rows(session.Sql("SELECT count(*), count(v) < 40, count(v) > 5 FROM plain")) == std::vector<std::string>{"40 | true | true"});
    for (const auto& statement : kStatements)
      CheckSame(Sorted(Rows(session.Sql(statement, {{"j", joined}}))), Sorted(Rows(session.Sql(statement, {{"j", plain}}))), statement);
  }
}

#ifdef QUIXOTE_TEST_PARQUET
// The rows of files come from many row groups at once, small decimals among them in four bytes. Whatever the order, the answer is that of a
// table with the same rows: among several at one time, the last one in the files matches a later row, and the first one an earlier row.
void RowsFromFiles(Session& session) {
  const auto folder = MakeTestDirectory("quixote-series");
  const auto path = [&](const std::string& name) { return (folder / (name + ".parquet")).string(); };
  session.Execute("CREATE OR REPLACE TABLE a AS SELECT i AS n, i % 4 AS k, i * 7 % 60 AS t FROM range(90) AS r(i);"
                  "CREATE OR REPLACE TABLE b AS SELECT i AS n, i % 3 AS k, i // 24 AS t, i * 7 % 11 AS v, (i * 0.25)::DECIMAL(9, 2) AS price, [i, NULL] AS list, CASE WHEN i % 4 > 0 THEN 'w' || i END AS word"
                  " FROM range(960) AS r(i)");
  for (const auto* name : {"a", "b"}) WriteParquet(session.Sql(std::string("FROM ") + name), path(name), {.row_group_rows = 16, .page_rows = 8});
  const auto file = [&](const std::string& name) { return ScanParquet(session, path(name)); };
  const auto v = Col("v"), n = Col("n");
  using Step = std::function<Query(const Query&)>;
  const std::vector<std::pair<std::string, Step>> steps{
      {"all", [](const Query& q) { return q; }}, {"filtered", [&](const Query& q) { return q.Filter(v.Greater(Lit(int64_t{4}))); }},
      {"computed", [&](const Query& q) { return q.Select({n, Col("k"), Col("t"), v.Add(Lit(int64_t{1})).Alias("v"), Col("price"), Col("list"), Col("word")}); }},
      {"grouped", [&](const Query& q) {
        return q.GroupBy({Col("k"), Col("t"), Col("word")}, {n.Min().Alias("n"), v.Sum().Alias("v"), Col("price").Max().Alias("price"), Col("list").Max().Alias("list")}).Sort({{"n"}});
      }},
      {"limited", [](const Query& q) { return q.Limit(500); }}, {"sorted", [&](const Query& q) { return q.Sort({{"n", true}}).Limit(400); }}};
  for (const auto& [name, step] : steps) {
    const auto stored = step(file("b")), kept = step(session.Sql("FROM b"));
    for (int run = 0; run < 3; ++run) {
      for (const bool forward : {false, true}) {
        const auto joined = [&](const Query& left, const Query& right) { return Sorted(Rows(left.AsofJoin(right, {"k"}, {"k"}, "t", "t", {.forward = forward}))); };
        CheckSame(joined(file("a"), stored), joined(session.Sql("FROM a"), kept), name + " rows of files");
      }
      const auto around = [&](const Query& left, const Query& right) {
        return Sorted(Rows(left.WindowJoin(right, {"k"}, {"k"}, "t", "t", {v.Multiply(Lit(int64_t{2})).Subtract(n).Sum().Alias("a"), v.Add(n).LastValue().Alias("b"), Col("price").Max().Alias("c"),
                                                                            Col("word").FirstValue().Alias("d"), CountRows().Alias("e")}, {-2, 1})));
      };
      CheckSame(around(file("a"), stored), around(session.Sql("FROM a"), kept), name + " rows of files around a time");
    }
  }
  // Neither side is cut to the range of the other's times or keys, as a join does with its keys: a match can lie far away, and rows without one stay.
  session.Execute("CREATE OR REPLACE TABLE few AS SELECT * FROM (VALUES (0, 40, 1), (0, 600, 2), (1, 10, 3), (1, 20, 4), (2, 999, 5)) AS r(k, t, v);"
                  "CREATE OR REPLACE TABLE many AS SELECT i // 1000 AS k, i % 1000 AS t, i AS n FROM range(4000) AS r(i)");
  for (const auto* name : {"few", "many"}) WriteParquet(session.Sql(std::string("FROM ") + name), path(name), {.row_group_rows = 100, .page_rows = 50});
  const auto joined = file("many").AsofJoin(file("few"), {"k"}, {"k"}, "t", "t");
  CheckSame(Rows(session.Sql("SELECT v, count(*) AS rows, min(n) AS first FROM j GROUP BY v ORDER BY v", {{"j", joined}})),
            {"1 | 560 | 40", "2 | 400 | 600", "3 | 10 | 1010", "4 | 980 | 1020", "5 | 1 | 2999", "NULL | 2049 | 0"}, "rows far from a match");
  std::filesystem::remove_all(folder);
}

// The join keeps decimals in sixteen bytes. It must not keep the four bytes of the scan beside them: it takes no more memory than with a
// limit, where the rows come in order and each batch goes as soon as the next one is there.
void NarrowDecimalsDoNotStay() {
  const auto folder = MakeTestDirectory("quixote-series");
  uint64_t peaks[2];
  for (const bool limited : {false, true}) {
    const auto runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    if (!limited) {
      std::string columns;
      for (int c = 0; c < 40; ++c) columns += ", (i * " + std::to_string(c) + " * 0.01)::DECIMAL(9, 2) AS d" + std::to_string(c);
      const auto rows = session.Sql("SELECT i AS t" + columns + " FROM range(2400) AS r(i)");
      WriteParquet(rows, (folder / "r.parquet").string(), {.row_group_rows = 80, .page_rows = 80});
      WriteParquet(rows, (folder / "one.parquet").string(), {.row_group_rows = 2400, .page_rows = 2400});
    }
  }
  for (const bool limited : {false, true}) {
    const auto runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    const auto right = ScanParquet(session, (folder / "r.parquet").string());
    // All columns, as the narrow ones of a single one are too small to show in the peak.
    const auto rows = Rows(session.Sql("SELECT 2399 AS t").AsofJoin(limited ? right.Limit(10'000) : right, {}, {}, "t", "t"));
    CHECK(rows.size() == 1 && rows[0].ends_with(" | " + std::to_string(2399 * 38) + " | " + std::to_string(2399 * 39)));
    peaks[limited] = runtime->stats().peak_working_bytes;
  }
  CHECK(peaks[0] <= peaks[1] + peaks[1] / 20);
  // With memory for the narrow ones only, the join goes to disk, also if it runs out of memory inside of a batch.
  for (const bool limited : {false, true})
    for (const auto& [file, kib] : {std::pair<std::string, uint64_t>{"r", 1600}, {"r", 1200}, {"r", 800}, {"one", 2200}, {"one", 1900}}) {
      const auto runtime = MakeTestRuntime({1, 1, 64 << 20, folder});
      Session session(runtime, kib << 10);
      const auto right = ScanParquet(session, (folder / (file + ".parquet")).string());
      const auto rows = Rows(session.Sql("SELECT 2399 AS t").AsofJoin(limited ? right.Limit(10'000) : right, {}, {}, "t", "t"));
      CHECK(rows.size() == 1 && rows[0].ends_with(" | " + std::to_string(2399 * 38) + " | " + std::to_string(2399 * 39)));
      CHECK(runtime->stats().total_spilled_bytes);
    }
  std::filesystem::remove_all(folder);
}

// A join on disk has a sort below it, and the last merge of that one must not take all memory. Where it only just fitted, the
// join failed at limits between others that worked. These gaps were a few KiB wide, at other places in each build.
void OnDiskEveryLimitWorks() {
  const auto folder = MakeTestDirectory("quixote-series");
  const auto path = (folder / "r.parquet").string();
  {
    Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
    std::string columns;
    for (int c = 0; c < 40; ++c) columns += ", (i * " + std::to_string(c) + " * 0.01)::DECIMAL(9, 2) AS d" + std::to_string(c);
    WriteParquet(session.Sql("SELECT i AS t" + columns + " FROM range(2400) AS r(i)"), path, {.row_group_rows = 80, .page_rows = 80});
  }
  for (uint64_t kib = 828; kib >= 300; kib -= 44) {
    const auto runtime = MakeTestRuntime({1, 1, 64 << 20, folder});
    Session session(runtime, kib << 10);
    const auto rows = Rows(session.Sql("SELECT 2399 AS t").AsofJoin(ScanParquet(session, path), {}, {}, "t", "t"));
    CHECK(rows.size() == 1 && rows[0].ends_with(" | " + std::to_string(2399 * 39)) && runtime->stats().total_spilled_bytes);
  }
  std::filesystem::remove_all(folder);
}
#endif
}  // namespace

int main() {
  try {
    // Small steps, so that a few rows are the work of several threads.
    detail::series_step_rows = {7, 5, 100};
    Session session(MakeTestRuntime({4, 1, 128 << 20}), 64 << 20);
    RUN(KeysOfEveryType(session));
    RUN(TimesOfEveryType(session));
    RUN(ValuesOfEveryType(session));
    RUN(LongRanges(session));
    RUN(AmongOtherSteps(session));
    detail::series_step_rows = {};
    detail::window_frame_block_bits = 4;
    RUN(LongRanges(session));
    detail::window_frame_block_bits = 12;
    detail::series_step_rows = {7, 5, 100};
#ifdef QUIXOTE_TEST_PARQUET
    RUN(RowsFromFiles(session));
    detail::series_step_rows = {};
    RUN(NarrowDecimalsDoNotStay());
    RUN(OnDiskEveryLimitWorks());
#endif
    // As if an as-of join had no memory for its index.
    const auto folder = MakeTestDirectory("quixote-series-types");
    {
      Session small(MakeTestRuntime({4, 1, 128 << 20, folder}), 64 << 20);
      detail::series_step_rows = {.probe = 7, .build = 5, .spill = true};
      detail::sort_step_rows.output = 7;
      RUN(KeysOfEveryType(small));
      RUN(TimesOfEveryType(small));
      RUN(ValuesOfEveryType(small));
      RUN(AmongOtherSteps(small));
#ifdef QUIXOTE_TEST_PARQUET
      RUN(RowsFromFiles(small));
#endif
    }
    std::filesystem::remove(folder);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
