// SPDX-License-Identifier: MIT
// How many threads a query takes, by an estimate of its work.
#include "query_work.h"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "host_defaults.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "parquet_files.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;
using detail::WorthThreads;

namespace {
void ThreadsGrowWithTheRootOfTheWork() {
  const auto threads = [](double seconds, size_t all, size_t cores, bool merges = true) { return WorthThreads(detail::QueryWork{seconds, merges}, all, cores); };
  // On 192 cores: a query of a tenth of a second, one of 2, one of 8, and one of a minute.
  CHECK(threads(0.1, 192, 192) == 32 && threads(2, 192, 192) == 40 && threads(8, 192, 192) == 81 && threads(60, 192, 192) == 192);
  // If there is nothing to put together at the end, a further thread costs less.
  CHECK(threads(0.1, 192, 192, false) == 32 && threads(1, 192, 192, false) == 70 && threads(8, 192, 192, false) == 192);
  // No more than one for each core, also if nobody knows the work. A runtime can have fewer.
  CHECK(threads(1000, 256, 128) == 128 && WorthThreads({}, 256, 128) == 128 && WorthThreads({}, 40, 128) == 40 && threads(1000, 40, 128) == 40);
  CHECK(threads(0, 20, 128) == 20 && WorthThreads({}, 20, 128) == 20);
  // All threads on a smaller machine, and if nobody knows the cores.
  for (const size_t cores : {0, 1, 16, 32}) CHECK(threads(0, 64, cores) == 64 && WorthThreads({}, 64, cores) == 64);
  CHECK(threads(0, 64, 33) == 32 && WorthThreads({}, 66, 33) == 33);
}

// A test machine with so many cores.
struct Cores {
  explicit Cores(size_t count) { detail::CoresForTests() = count; }
  ~Cores() { detail::CoresForTests() = 0; }
};

void CountsTheCoresOfTheProcess() {
  // Four cores with two threads each, as on most servers, and two with one.
  const auto lists = [](size_t cpu) { return cpu < 8 ? std::to_string(cpu % 4) + "," + std::to_string(cpu % 4 + 4) : std::to_string(cpu); };
  const auto count = [&](std::vector<size_t> cpus) { return detail::CountCores(cpus, lists); };
  CHECK(count({0, 1, 2, 3, 4, 5, 6, 7, 8, 9}) == 6 && count({0, 4}) == 1 && count({1, 2, 6}) == 2 && count({8, 9}) == 2 && count({}) == 0);
  // The system does not say, or what it says makes no sense.
  for (const std::string list : {"", "x", "7"}) CHECK(detail::CountCores(std::vector<size_t>{0, 1}, [&](size_t) { return list; }) == 0);
  const auto here = detail::PhysicalCores();
  CHECK(here <= RuntimeOptions::HostDefaults().cpu_threads);
}

struct Files {
  const std::filesystem::path path = MakeTestDirectory("quixote-query-work");
  ~Files() {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
  }
};

void AQueryOverAFileTakesWhatItIsWorth() {
  Files files;
  const Cores cores(40);
  auto runtime = MakeTestRuntime({48, 1, 1 << 30});
  const uint64_t in_tests = detail::RowsPerContext().exchange(detail::kRowsPerContext);
  Session session(runtime);
  const auto path = (files.path / "t.parquet").string();
  WriteParquet(session.Sql("SELECT range AS id, range % 1000 AS k, 'text ' || range AS s FROM range(200000)"), path, {.row_group_rows = 2000, .page_rows = 1000});
  session.RegisterQuery("t", ScanParquet(session, path));
  const auto threads = [&](const std::string& sql, ExecutionOptions options = {}) {
    options.profile = true;
    const auto result = session.Sql(sql).Collect(options);
    const auto profile = *result.profile();
    CHECK(profile.cpu_threads == 48);
    return std::pair(profile.query_threads, profile.estimated_cpu_ns);
  };
  const auto [few, estimate] = threads("SELECT k, count(*) FROM t GROUP BY k");
  CHECK(few == detail::kFewestThreads && estimate > 1'000'000 && estimate < 200'000'000);
  // The estimate also shows if the query is worth all of them. This join could have 20,000 million rows.
  const auto [all, much] = threads("SELECT a.id FROM t AS a JOIN t AS b ON a.id % 2 = b.id % 2 LIMIT 1");
  CHECK(all == 40 && much > 10'000'000'000);
  // Without an estimate, here for a list, one for each core.
  CHECK(threads("SELECT k, count(*) FROM (SELECT k, [id] AS l FROM t) AS u WHERE list_contains(l, 7) GROUP BY k") == std::pair(uint32_t{40}, uint64_t{0}));
  // What the caller asks for counts, and nothing was estimated.
  CHECK(threads("SELECT k, count(*) FROM t GROUP BY k", {.max_contexts = 48}) == std::pair(uint32_t{48}, uint64_t{0}));
  detail::RowsPerContext() = in_tests;
}

void OnlyKnownWorkIsEstimated() {
  Files files;
  Session session(MakeTestRuntime({2, 1, 1 << 30}));
  const auto path = (files.path / "t.parquet").string();
  WriteParquet(session.Sql("SELECT range AS id, range % 1000 AS k, 'a longer text ' || range AS s FROM range(100000)"), path, {.row_group_rows = 10000, .page_rows = 1000});
  session.RegisterQuery("t", ScanParquet(session, path));
  const auto work = [&](const std::string& sql) { return detail::EstimateWork(detail::QueryAccess::Data(session.Sql(sql))); };
  const auto seconds = [&](const std::string& sql) { const auto found = work(sql); return found ? std::optional(found->seconds) : std::nullopt; };
  const auto total = seconds("SELECT sum(id) FROM t"), groups = seconds("SELECT id, count(*) FROM t GROUP BY id"), texts = seconds("SELECT s, count(*) FROM t GROUP BY s"),
             join = seconds("SELECT count(*) FROM t AS a JOIN t AS b ON a.id = b.id WHERE a.s < b.s"), part = seconds("SELECT id, count(*) FROM t WHERE id < 10000 GROUP BY id"),
             first = seconds("SELECT * FROM t ORDER BY id LIMIT 10"), all = seconds("SELECT * FROM t ORDER BY id");
  CHECK(total && groups && texts && join && part && first && all);
  CHECK(*total > 0 && *total < *groups && *groups < *texts && *groups < *join);
  // The branches of a union share the threads.
  const auto both = seconds("SELECT sum(id) FROM (SELECT id FROM t UNION ALL SELECT id FROM t)");
  CHECK(*both > 1.9 * *total && *both < 2.5 * *total);
  // The statistics leave one row group of ten. The first rows need no sort of all of them.
  CHECK(*part < *groups / 5 && *first < *all / 2);
  // What counts is the end of the page. Many first rows are sorted like all of them.
  CHECK(*seconds("SELECT * FROM t ORDER BY id LIMIT 10 OFFSET 5000") < *all / 2);
  for (const std::string rows : {"50000", "10 OFFSET 50000"}) CHECK(*seconds("SELECT * FROM t ORDER BY id LIMIT " + rows) > *all / 1.1);
  // The length of a text is known behind a step, a join and a union, and counts there.
  for (const std::string from : {"(SELECT s, id FROM t LIMIT 90000)", "(SELECT DISTINCT s, id FROM t)", "(SELECT b.s, a.id FROM t AS a JOIN t AS b ON a.id = b.id)", "(SELECT s, id FROM t UNION ALL SELECT s, id FROM t)"})
    CHECK(*seconds("SELECT s, count(*) FROM " + from + " AS u GROUP BY s") > 1.1 * *seconds("SELECT id, count(*) FROM " + from + " AS u GROUP BY id"));
  for (const std::string sql : {"SELECT sum(id), count(*) FROM t WHERE k > 5", "SELECT * FROM t ORDER BY id LIMIT 10", "SELECT id FROM t WHERE s LIKE '%9%'"}) CHECK(!work(sql)->merges);
  for (const std::string sql : {"SELECT k, count(*) FROM t GROUP BY k", "SELECT DISTINCT k FROM t", "SELECT count(DISTINCT id) FROM t", "SELECT * FROM t ORDER BY id",
                                "SELECT count(*) FROM t AS a JOIN t AS b ON a.id = b.id"}) CHECK(work(sql)->merges);
  // Ten keys that all rows share give a thousand times as many pairs. It does not matter whether a file knows that, a few rows
  // of a table show it, or nobody can tell, because the keys are texts, lie far apart, or are computed. A subquery passes the
  // keys on, and one row for each of them gives no more pairs.
  session.Execute("CREATE TABLE few AS SELECT range AS id, range % 10 AS k, 9 - range % 10 AS j, CAST(range % 10 AS VARCHAR) AS s, range % 10 * 1000000007 AS far FROM range(100000)");
  WriteParquet(session.Sql("SELECT * FROM few"), (files.path / "few.parquet").string());
  session.RegisterQuery("few_file", ScanParquet(session, (files.path / "few.parquet").string()));
  for (const std::string few : {"few", "few_file"}) {
    const auto by_id = seconds("SELECT sum(a.id) FROM " + few + " AS a JOIN " + few + " AS b ON a.id = b.id");
    for (const std::string right : {few + " AS b ON a.k = b.k", few + " AS b ON a.s = b.s", few + " AS b ON a.far = b.far", few + " AS b ON a.id % 10 = b.id % 10", "(SELECT k AS j FROM " + few + ") AS b ON a.k = b.j",
                                    "(SELECT k + 1 AS k FROM " + few + " WHERE id >= 0) AS b ON a.k = b.k"})
      CHECK(*seconds("SELECT sum(a.id) FROM " + few + " AS a JOIN " + right) > 100 * *by_id);
    for (const std::string right : {"(SELECT k, count(*) AS n FROM " + few + " GROUP BY k) AS b ON a.k = b.k", few + " AS b ON a.k = b.k AND a.id = b.id"})
      CHECK(*seconds("SELECT sum(a.id) FROM " + few + " AS a JOIN " + right) < 10 * *by_id);
    CHECK(*seconds("SELECT sum(id) FROM " + few + " WHERE k IN (SELECT k FROM " + few + ")") < 10 * *by_id);
    // A condition is tested for each pair, also if the join only keeps rows or drops them. And two keys can repeat together.
    for (const std::string test : {"EXISTS", "NOT EXISTS"})
      CHECK(*seconds("SELECT sum(id) FROM " + few + " AS a WHERE " + test + " (SELECT 1 FROM " + few + " AS b WHERE a.k = b.k AND a.s < b.s)") > 100 * *by_id);
    CHECK(*seconds("SELECT sum(a.id) FROM " + few + " AS a JOIN " + few + " AS b ON a.k = b.k AND a.j = b.j") > 100 * *by_id);
  }
  // The texts of a table in memory are not in its rows.
  session.Execute("CREATE TABLE m AS SELECT id, k, repeat(s, 20) AS s FROM t");
  CHECK(*seconds("SELECT count(*) FROM m WHERE s LIKE '%99%'") > 10 * *seconds("SELECT count(*) FROM m WHERE k = 99"));
  // Each subquery has the column of the one below twice, so there are 2^40 paths to it. To take each would never end.
  std::string twice = "SELECT id * 0.5e0 AS x FROM t";
  for (int i = 0; i < 40; ++i) twice = "SELECT x + x AS x FROM (" + twice + ")";
  for (const std::string sql : {"SELECT count(*) FROM (" + twice + ") WHERE x > 1", "SELECT x, count(*) FROM (" + twice + ") GROUP BY x"})
    CHECK(seconds(sql).value_or(1) > 0);
  // Nobody has counted these rows, or what these steps do.
  CHECK(!seconds("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 10) SELECT count(*) FROM r"));
}
// What the engine does once for many rows, or for few of them, is not counted for each.
void WorkThatIsSavedIsNotCounted() {
  Files files;
  Session session(MakeTestRuntime({2, 1, 1 << 30}));
  const auto path = (files.path / "t.parquet").string();
  WriteParquet(session.Sql("SELECT range AS id, (range * 7919 % 100000)::INTEGER AS far, range * 7919 % 100000 AS wide, 'a text with few values ' || range % 10 AS few, 'a text with many values ' || range AS many, range * 0.5e0 AS d FROM range(100000)"), path, {.row_group_rows = 50000, .page_rows = 100});
  session.RegisterQuery("t", ScanParquet(session, path));
  session.Execute("CREATE TABLE m AS SELECT * FROM t");
  const auto seconds = [&](const std::string& sql) { return detail::EstimateWork(detail::QueryAccess::Data(session.Sql(sql))).value().seconds; };
  const auto sums = [](const std::string& argument) {
    std::string out = "sum(far)";
    for (int i = 0; i < 50; ++i) out += ", sum(" + argument + std::to_string(i + 1) + ")";
    return out;
  };
  // All come from the one sum of `far`, but not with groups, if the numbers differ by a factor, or if they have 64 bits.
  const auto one = seconds("SELECT sum(far) FROM t");
  CHECK(seconds("SELECT " + sums("far + ") + " FROM t") < 1.5 * one && seconds("SELECT " + sums("far - ") + " FROM t") < 1.5 * one);
  CHECK(seconds("SELECT " + sums("far * ") + " FROM t") > 5 * one && seconds("SELECT few, " + sums("far + ") + " FROM t GROUP BY few") > 5 * one);
  CHECK(seconds("SELECT " + sums("wide + ") + " FROM t") > 5 * one);
  // Nor if they are no whole numbers, and only for the first eight columns.
  CHECK(seconds("SELECT " + sums("0.5e0 + far + ") + " FROM t") > 5 * one && seconds("SELECT " + sums("far::DOUBLE + ") + " FROM t") > 5 * one);
  std::string eight = "SELECT sum(far)", columns = "far";
  for (int i = 1; i < 9; ++i) eight += ", sum(c" + std::to_string(i) + ")", columns += ", (far + " + std::to_string(i) + ")::INTEGER AS c" + std::to_string(i);
  WriteParquet(session.Sql("SELECT " + columns + " FROM t"), (files.path / "nine.parquet").string(), {.row_group_rows = 50000});
  session.RegisterQuery("nine", ScanParquet(session, (files.path / "nine.parquet").string()));
  const auto more = [&](const std::string& column) { auto sql = eight; for (int i = 1; i < 50; ++i) sql += ", sum(" + column + " + " + std::to_string(i) + ")"; return seconds(sql + " FROM nine"); };
  CHECK(more("c7") < 1.01 * seconds(eight + " FROM nine") && more("c8") > 1.5 * more("c7"));
  // A file says with its dictionaries that a text has few values. A table in memory does not.
  CHECK(2 * seconds("SELECT few, count(*) FROM t GROUP BY few") < seconds("SELECT many, count(*) FROM t GROUP BY many"));
  CHECK(2 * seconds("SELECT few, count(*) FROM t GROUP BY few") < seconds("SELECT few, count(*) FROM m GROUP BY few"));
  CHECK(2 * seconds("SELECT few, count(few) FROM t GROUP BY few") < seconds("SELECT many, count(many) FROM t GROUP BY many"));
  // But if the step makes the key, or reads the texts for something else, each row is hashed.
  for (const std::string sql : {"SELECT lower(few) AS l, count(*) FROM t GROUP BY l", "SELECT few, max(length(few)) FROM t GROUP BY few"}) CHECK(seconds(sql) > 2 * seconds("SELECT few, count(*) FROM t GROUP BY few"));
  const auto two_keys = [&](const std::string& total) { return seconds("SELECT few, " + total + " FROM t GROUP BY few") - seconds("SELECT far, " + total + " FROM t GROUP BY far"); };
  // So it is in a step with a DISTINCT. If there is only that, the planner makes two groupings of it, and the first one has them.
  CHECK(two_keys("count(DISTINCT id), sum(d)") - two_keys("count(*)") > 0.008);  // 80 ns for each of 100,000 rows.
  CHECK(two_keys("count(DISTINCT id)") - two_keys("count(*)") < 0.001);
  // The groups of the first step are few rows for the next one.
  CHECK(seconds("SELECT a, count(*) FROM (SELECT few, max(many) AS a FROM t GROUP BY few) AS u GROUP BY a") < 1.2 * seconds("SELECT few, max(many) AS a FROM t GROUP BY few"));
  // Other columns are read for the best rows, which are in few pages or in nearly all. Those of a condition or of the order are read for all rows.
  const auto ten = seconds("SELECT id, many FROM t ORDER BY id LIMIT 10"), thousand = seconds("SELECT id, many FROM t ORDER BY id LIMIT 1000");
  CHECK(1.05 * ten < thousand);
  CHECK(seconds("SELECT id, many FROM t WHERE many <> '' ORDER BY id LIMIT 10") > thousand && seconds("SELECT id, many FROM t ORDER BY many LIMIT 10") > thousand);
  // The scan cannot compare each key with the worst of the best rows. Then it reads all texts, as if a condition needed them.
  const auto not_read = [&](const std::string& key) { return seconds("SELECT id, many FROM t WHERE many <> '' ORDER BY " + key + " LIMIT 10") - seconds("SELECT id, many FROM t ORDER BY " + key + " LIMIT 10"); };
  for (const std::string key : {"d", "-id"}) CHECK(not_read(key) < 0.75 * not_read("id"));  // What is left is the condition.
  // A text is empty if its length is zero.
  CHECK(seconds("SELECT count(*) FROM m WHERE many <> ''") < seconds("SELECT count(*) FROM m WHERE many <> 'x'") / 3);
}
// A new operation, type or step is unknown until somebody puts it on the list. So this looks at all of them.
void WhatIsNotOnTheListIsUnknown() {
  Files files;
  Session session(MakeTestRuntime({2, 1, 1 << 30}));
  session.Execute("CREATE TABLE t AS SELECT range AS id, range % 7 AS k FROM range(1000)");
  const auto known = [&](const std::string& sql) { return detail::EstimateWork(detail::QueryAccess::Data(session.Sql(sql))).has_value(); };
  const auto rows = session.Sql("SELECT id, k FROM t");
  const auto& data = detail::QueryAccess::Data(rows);
  const auto column = std::make_shared<const detail::BoundExpr>(detail::BoundExpr{detail::Op::Column, Type::Int64, false});
  int counted = 0;
  for (int op = 0; op < 1000; ++op) {  // The numbers behind the last operation are unknown as well.
    detail::BoundExpr value{static_cast<detail::Op>(op), Type::Int64, false};
    if (!detail::IsLeaf(value.op)) value.left = value.right = column;
    auto plan = detail::BindInput(data.input->schema);
    plan.values[0] = std::make_shared<const detail::BoundExpr>(std::move(value));
    auto query = data;
    query.plan = std::make_shared<const detail::BoundPlan>(std::move(plan));
    const bool on_list = detail::CountedOperation(static_cast<detail::Op>(op)).has_value();
    CHECK(detail::EstimateWork(query).has_value() == on_list);
    counted += on_list;
  }
  CHECK(counted > 40 && counted < 80);
  // Each type as a key, over a table and a file. Nested ones are in none.
  counted = 0;
  const std::vector<std::string> types = {"BOOLEAN", "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "FLOAT", "DOUBLE", "DECIMAL(9, 2)",
                                          "DATE", "TIME", "TIMESTAMP", "TIMESTAMPTZ", "INTERVAL", "VARCHAR", "BLOB", "BIGINT[]", "STRUCT(a BIGINT)", "MAP(BIGINT, BIGINT)"};
  for (const auto& type : types) {
    session.Execute("CREATE OR REPLACE TABLE one AS SELECT CAST(NULL AS " + type + ") AS v, range AS id FROM range(10)");
    const auto one = session.Sql("SELECT v FROM one");
    const bool on_list = detail::CountedType(one.schema().fields[0].type);
    CHECK(known("SELECT v, id FROM one") == on_list && known("SELECT v, count(*) FROM one GROUP BY v") == on_list && known("SELECT sum(id) FROM one"));
    counted += on_list;
  }
  CHECK(counted == 16);
  session.Execute("CREATE TABLE lists AS SELECT id, [id, id + 1] AS l FROM t");
  for (const std::string sql : {"SELECT sum(id) OVER (ORDER BY k) FROM t", "SELECT unnest(l) FROM lists", "SELECT count(*) FROM lists WHERE list_contains(l, 7)", "SELECT id, l = l AS e FROM lists ORDER BY id LIMIT 10",
                                "SELECT CAST(id AS VARCHAR) AS s, count(*) FROM t GROUP BY s", "SELECT stddev_samp(id) FROM t",
                                "SELECT count(*) FROM (SELECT id || 'x' AS s FROM t) AS u WHERE s <> ''"})
    CHECK(!known(sql));
  const auto times = session.Sql("SELECT id, k FROM t");
  CHECK(!detail::EstimateWork(detail::QueryAccess::Data(times.AsofJoinUsing(times, {"k"}, "id", "id"))));
  for (const std::string sql : {"SELECT sum(id) FROM lists", "SELECT upper(s) AS u, count(*) FROM (SELECT CASE WHEN k > 3 THEN 'a' ELSE 'bcd' END AS s FROM t) AS v GROUP BY u ORDER BY u"}) CHECK(known(sql));
}
// The runtime has more threads than the query takes. Those that it does take come in any order, and wake each other.
void SomeOfTheThreadsFinishAQuery() {
  Files files;
  const Cores cores(40);
  auto [runtime, order] = ChosenOrder::Make({48, 1, 1 << 30});
  const uint64_t in_tests = detail::RowsPerContext();
  Session session(runtime);
  const auto path = (files.path / "t.parquet").string();
  WriteParquet(Session(MakeTestRuntime()).Sql("SELECT range AS id, range % 1000 AS k FROM range(100000)"), path, {.row_group_rows = 1000, .page_rows = 1000});
  detail::RowsPerContext() = detail::kRowsPerContext;
  session.RegisterQuery("t", ScanParquet(session, path));
  struct Case { std::string sql; uint64_t rows; };
  for (const auto& [sql, rows] : {Case{"SELECT k, count(*) AS n FROM t GROUP BY k", 1000}, Case{"SELECT * FROM t WHERE k < 500", 50000}, Case{"SELECT * FROM t ORDER BY k, id", 100000},
                                  Case{"SELECT a.id, b.k FROM t AS a JOIN t AS b ON a.id = b.id WHERE b.k < 100", 10000}, Case{"SELECT id FROM t WHERE k = 7 UNION ALL SELECT k FROM t", 100100}})
    for (uint64_t seed = 0; seed < 5; ++seed) {
      order->Seed(seed);
      order->LetSomeWait(seed % 2 ? 8 : 1);
      auto stream = session.Sql(sql).Stream();
      CHECK(order->waiting() == detail::kFewestThreads);
      CHECK(order->TakeAll(stream, seed % 3 ? 1 : 3) == rows);  // Throws if the query stands still.
    }
  detail::RowsPerContext() = in_tests;
}
}  // namespace

int main() {
  RUN(ThreadsGrowWithTheRootOfTheWork());
  RUN(CountsTheCoresOfTheProcess());
  RUN(AQueryOverAFileTakesWhatItIsWorth());
  RUN(SomeOfTheThreadsFinishAQuery());
  RUN(OnlyKnownWorkIsEstimated());
  RUN(WorkThatIsSavedIsNotCounted());
  RUN(WhatIsNotOnTheListIsUnknown());
}
