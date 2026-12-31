// SPDX-License-Identifier: MIT
// How many threads a query takes, by an estimate of its work.
#include "query_work.h"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>

#include "array_fixture.h"
#include "check.h"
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
  const auto threads = [](double seconds, size_t all, size_t cores, bool merges = true) { return WorthThreads({seconds, merges}, all, cores); };
  // On 192 cores: a query of a tenth of a second, one of 2, one of 8, and one of a minute.
  CHECK(threads(0.1, 192, 192) == 32 && threads(2, 192, 192) == 50 && threads(8, 192, 192) == 100 && threads(60, 192, 192) == 192);
  // The second thread of a core pays only for much work: on 32 cores for four seconds, on 128 for a minute.
  CHECK(threads(0.02, 64, 32) == 32 && threads(3, 64, 32) == 32 && threads(10, 64, 32) == 64);
  CHECK(threads(23, 256, 128) == 128 && threads(60, 256, 128) == 128 && threads(300, 256, 128) == 256);
  // If there is nothing to put together at the end, a further thread costs less.
  CHECK(threads(0.1, 192, 192, false) == 32 && threads(1, 192, 192, false) == 100 && threads(4, 192, 192, false) == 192);
  // Few threads stay as they are, and so do all if nobody knows the cores and there is much to do.
  for (const size_t few : {1, 4, 32}) CHECK(threads(0, few, few / 2) == few);
  CHECK(threads(100, 256, 0) == 256 && threads(2, 256, 0) == 50);
  // A runtime with fewer threads than cores.
  CHECK(threads(100, 64, 128) == 64);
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
  // What the caller asks for counts, and nothing was estimated.
  CHECK(threads("SELECT k, count(*) FROM t GROUP BY k", {.max_contexts = 40}) == std::pair(uint32_t{40}, uint64_t{0}));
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
  // The statistics leave one row group of ten. And for the first rows, the scan does not read the texts of the others.
  CHECK(*part < *groups / 5 && *first < *all / 5);
  // Many first rows are sorted like all of them, and so are some after a long way. Rows from every page need every page.
  for (const std::string rows : {"50000", "10 OFFSET 50000"}) CHECK(*seconds("SELECT * FROM t ORDER BY id LIMIT " + rows) > *all / 2);
  CHECK(*seconds("SELECT * FROM t ORDER BY id LIMIT 10000") > 1.5 * *first);
  for (const std::string sql : {"SELECT sum(id), count(*) FROM t WHERE k > 5", "SELECT * FROM t ORDER BY id LIMIT 10", "SELECT id FROM t WHERE s LIKE '%9%'"}) CHECK(!work(sql)->merges);
  for (const std::string sql : {"SELECT k, count(*) FROM t GROUP BY k", "SELECT DISTINCT k FROM t", "SELECT count(DISTINCT id) FROM t", "SELECT * FROM t ORDER BY id",
                                "SELECT count(*) FROM t AS a JOIN t AS b ON a.id = b.id", "SELECT sum(id) OVER (ORDER BY k) FROM t"}) CHECK(work(sql)->merges);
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
  // Nobody has counted these rows, or the elements of these lists.
  session.Execute("CREATE TABLE lists AS SELECT id, [id, id + 1] AS l FROM few");
  CHECK(!seconds("SELECT count(*) FROM lists WHERE list_contains(l, 7)") && seconds("SELECT sum(id) FROM lists"));
  CHECK(!seconds("WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 10) SELECT count(*) FROM r"));
}
}  // namespace

int main() {
  RUN(ThreadsGrowWithTheRootOfTheWork());
  RUN(AQueryOverAFileTakesWhatItIsWorth());
  RUN(OnlyKnownWorkIsEstimated());
}
