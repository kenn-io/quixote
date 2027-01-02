// SPDX-License-Identifier: MIT
// How many threads a query takes, by an estimate of its work.
#include "query_work.h"

#ifdef __linux__
#include <sched.h>
#endif

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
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
  CHECK(threads(0.1, 192, 192) == 32 && threads(2, 192, 192) == 50 && threads(8, 192, 192) == 100 && threads(60, 192, 192) == 192);
  // If there is nothing to put together at the end, a further thread costs less.
  CHECK(threads(0.1, 192, 192, false) == 32 && threads(1, 192, 192, false) == 100 && threads(4, 192, 192, false) == 192);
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
  // Affinity subset where a sibling lies above max_cpu in the subset.
  CHECK(count({0, 1, 4}) == 2);
  // The system does not say, or what it says makes no sense.
  for (const std::string list : {"", "x", "7"}) CHECK(detail::CountCores(std::vector<size_t>{0, 1}, [&](size_t) { return list; }) == 0);
  const auto here = detail::PhysicalCores();
  CHECK(here <= RuntimeOptions::HostDefaults().cpu_threads);
#ifdef __linux__
  // The same as by the lists of the system, also where each core has one thread and it does not read them.
  cpu_set_t allowed;
  if (sched_getaffinity(0, sizeof(allowed), &allowed)) return;  // More CPUs than this set has room for.
  std::vector<size_t> cpus;
  for (size_t cpu = 0; cpu < CPU_SETSIZE; ++cpu) if (CPU_ISSET(cpu, &allowed)) cpus.push_back(cpu);
  const auto listed = detail::CountCores(cpus, [](size_t cpu) {
    std::string list;
    std::ifstream("/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/topology/thread_siblings_list") >> list;
    return list;
  });
  if (listed) CHECK(here == std::min<size_t>(listed, RuntimeOptions::HostDefaults().cpu_threads));

  // Verify Linux sysfs directory handling with cgroup v1/v2 CPU limits, affinity masks, and unreadable sysfs.
  const auto root = MakeTestDirectory("quixote-sysfs-cores");
  struct CleanDir {
    std::filesystem::path dir;
    ~CleanDir() {
      std::error_code ec;
      std::filesystem::permissions(dir / "unreadable", std::filesystem::perms::owner_all, ec);
      std::filesystem::remove_all(dir, ec);
    }
  } clean{root};
  const auto write_file = [](const std::filesystem::path& p, std::string_view text) {
    std::filesystem::create_directories(p.parent_path());
    std::ofstream out(p);
    out << text;
  };
  // Missing and unreadable /sys/devices/system/cpu directories return 0.
  const std::vector<size_t> all4{0, 1, 2, 3};
  CHECK(detail::CountPhysicalCores((root / "missing").string(), all4, std::nullopt) == 0);
  const auto unreadable = root / "unreadable";
  std::filesystem::create_directories(unreadable);
  std::filesystem::permissions(unreadable, std::filesystem::perms::none);
  CHECK(detail::CountPhysicalCores(unreadable.string(), all4, 2) == 0);

  // Cgroup v2 and v1 CPU limits parsed from temp cgroup trees.
  const auto cg_v2 = root / "cgv2";
  write_file(cg_v2 / "box" / "cpu.max", "200000 100000\n");
  detail::CgroupPaths p_v2;
  p_v2.v2 = "/box";
  detail::CgroupMounts m_v2;
  m_v2.v2.push_back({"/", cg_v2.string()});
  const auto lim_v2 = detail::ReadCgroupCpuLimit(p_v2, m_v2, true);
  CHECK(lim_v2 == std::optional<size_t>{2});

  const auto cg_v1 = root / "cgv1";
  write_file(cg_v1 / "box" / "cpu.cfs_quota_us", "300000\n");
  write_file(cg_v1 / "box" / "cpu.cfs_period_us", "100000\n");
  detail::CgroupPaths p_v1;
  p_v1.v1_cpu = "/box";
  detail::CgroupMounts m_v1;
  m_v1.v1_cpu.push_back({"/", cg_v1.string()});
  const auto lim_v1 = detail::ReadCgroupCpuLimit(p_v1, m_v1, true);
  CHECK(lim_v1 == std::optional<size_t>{3});

  // Non-SMT (smt/active == 0) uses cpus.size() bounded by cgroup limit.
  const auto sys_nosmt = root / "sys_nosmt";
  write_file(sys_nosmt / "smt" / "active", "0\n");
  CHECK(detail::CountPhysicalCores(sys_nosmt.string(), all4, std::nullopt) == 4);
  CHECK(detail::CountPhysicalCores(sys_nosmt.string(), all4, lim_v2) == 2);
  CHECK(detail::CountPhysicalCores(sys_nosmt.string(), all4, lim_v1) == 3);
  CHECK(detail::CountPhysicalCores(sys_nosmt.string(), std::vector<size_t>{0, 1}, lim_v1) == 2);

  // SMT (smt/active == 1): 4 logical CPUs on 2 cores (0,2) and (1,3); affinity subset + cgroup limits.
  const auto sys_smt = root / "sys_smt";
  write_file(sys_smt / "smt" / "active", "1\n");
  write_file(sys_smt / "cpu0" / "topology" / "thread_siblings_list", "0,2\n");
  write_file(sys_smt / "cpu1" / "topology" / "thread_siblings_list", "1,3\n");
  write_file(sys_smt / "cpu2" / "topology" / "thread_siblings_list", "0,2\n");
  write_file(sys_smt / "cpu3" / "topology" / "thread_siblings_list", "1,3\n");
  CHECK(detail::CountPhysicalCores(sys_smt.string(), all4, std::nullopt) == 2);
  CHECK(detail::CountPhysicalCores(sys_smt.string(), std::vector<size_t>{0, 2}, std::nullopt) == 1);
  CHECK(detail::CountPhysicalCores(sys_smt.string(), std::vector<size_t>{0, 1, 2}, lim_v1) == 2);
  CHECK(detail::CountPhysicalCores(sys_smt.string(), all4, std::optional<size_t>{1}) == 1);
  // Missing smt/active falls back to thread_siblings_list cleanly.
  std::filesystem::remove(sys_smt / "smt" / "active");
  CHECK(detail::CountPhysicalCores(sys_smt.string(), all4, std::nullopt) == 2);
#endif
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
  // Without an estimate, here for a list, one for each core.
  CHECK(threads("SELECT k, count(*) FROM (SELECT k, [id] AS l FROM t) AS u WHERE list_contains(l, 7) GROUP BY k") == std::pair(uint32_t{40}, uint64_t{0}));
  // What the caller asks for counts, and nothing was estimated.
  CHECK(threads("SELECT k, count(*) FROM t GROUP BY k", {.max_contexts = 48}) == std::pair(uint32_t{48}, uint64_t{0}));
  // The same query before a write. Who encodes the file has contexts of its own.
  const auto written = [&](ExecutionOptions options) {
    const auto profile = WriteParquetWithProfile(session.Sql("SELECT k, count(*) AS n FROM t GROUP BY k"), (files.path / "out.parquet").string(), {.overwrite = true}, options);
    return std::pair(profile.query_threads, profile.estimated_cpu_ns);
  };
  CHECK(written({}) == std::pair(uint32_t{detail::kFewestThreads}, estimate));
  CHECK(written({.max_contexts = 48}) == std::pair(uint32_t{48}, uint64_t{0}));
  detail::RowsPerContext() = in_tests;
}

// The threads of a join need room for their rows. With a small limit there are only as many as have that.
void AJoinTakesThreadsThatHaveRoom() {
  Files files;
  const Cores cores(40);
  auto runtime = MakeTestRuntime({48, 1, 1 << 30});
  const uint64_t in_tests = detail::RowsPerContext().exchange(detail::kRowsPerContext);
  Session session(runtime);
  const auto path = (files.path / "t.parquet").string();
  WriteParquet(session.Sql("SELECT range AS id, range % 1000 AS k FROM range(200000)"), path, {.row_group_rows = 2000, .page_rows = 1000});
  session.RegisterQuery("t", ScanParquet(session, path));
  const auto threads = [&](const std::string& sql, uint64_t mebibytes, std::optional<std::size_t> wanted = {}) {
    return session.Sql(sql).Collect({.memory_limit = mebibytes << 20, .max_contexts = wanted, .profile = true}).profile()->query_threads;
  };
  const std::string join = "SELECT count(*) FROM t JOIN range(1000) AS r(i) ON t.k = r.i";
  CHECK(threads(join, 1) == 1 && threads(join, 4) == 2 && threads(join, 16) == 8 && threads(join, 256) == 40);
  // Wherever it is in the query. And if it has no key.
  CHECK(threads("SELECT max(n) FROM (SELECT k, count(*) AS n FROM (SELECT * FROM t WHERE k < 5 UNION ALL SELECT t.* FROM t JOIN range(9) AS r(i) ON t.id = r.i) AS u GROUP BY k) AS v", 16) == 8);
  CHECK(threads("SELECT count(*) FROM t JOIN range(3) AS r(i) ON t.k < r.i", 16) == 8);
  // Without one they stay. And what the caller asks for counts.
  CHECK(threads("SELECT k, count(*) FROM t GROUP BY k", 16) == detail::kFewestThreads && threads(join, 16, 12) == 12);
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

// The estimate runs before a query, on one thread. A file can have thousands of row groups, so it looks at some of them, and at none
// more once the work is enough for all threads.
void LooksAtFewRowGroups() {
  struct LargeScan final : detail::ScanPlan {
    const Schema fields{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
    double bytes = 0;
    mutable std::vector<size_t> looks;  // The row groups that each estimate may look at.
    const Schema& schema() const override { return fields; }
    std::optional<uint64_t> EstimatedRows() const override { return 1'000'000; }
    std::optional<detail::ScanCosts> CostsOf(std::span<const size_t> columns) const override {
      detail::ScanCosts costs{.rows = 1e6, .parts = 5000, .columns = {}};
      for (size_t i = 0; i < columns.size(); ++i) costs.columns.push_back({.bytes = bytes, .plain = bytes / 2});
      return costs;
    }
    std::optional<detail::ScanFilterEstimate> EstimateScan(std::span<const std::shared_ptr<const detail::BoundExpr>>, const std::vector<bool>& wanted,
                                                           size_t most_groups) const override {
      looks.push_back(most_groups);
      detail::ScanFilterEstimate out{1'000'000, 1'000'000, 5000, 5000, std::vector<detail::ScanColumnStats>(wanted.size())};
      for (size_t c = 0; c < wanted.size(); ++c) if (wanted[c]) out.columns[c] = {.has_int_bounds = true, .min_int = 1, .max_int = 1'000'000};  // Each key once.
      return out;
    }
    std::unique_ptr<detail::ScanState> Open(std::shared_ptr<detail::QueryBudget>, const detail::ScanProjection&, size_t, std::span<const detail::ScanKeyFilter>) const override {
      throw std::logic_error("an estimate opened a scan");
    }
  };
  Session session(MakeTestRuntime({2, 1, 1 << 30}));
  const auto scan = std::make_shared<LargeScan>();
  session.RegisterQuery("t", detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan)));
  const auto join = session.Sql("SELECT a.k, count(*) FROM t AS a JOIN t AS b ON a.k = b.k WHERE a.v > 5 GROUP BY a.k");
  const auto estimate = [&](double bytes, double enough) {
    scan->bytes = bytes;
    scan->looks.clear();
    return detail::EstimateWork(detail::QueryAccess::Data(join), enough);
  };
  CHECK(estimate(1e6, 100) && !scan->looks.empty());
  CHECK(std::ranges::all_of(scan->looks, [](size_t groups) { return groups <= 256; }));
  const auto all = scan->looks.size();
  // 10 GB of columns take seconds to read. To ask for the values of the keys would change nothing.
  CHECK(!estimate(1e10, 1) && scan->looks.size() < all);
  CHECK(estimate(1e10, 1000) && scan->looks.size() == all);
  // To find the partners of a million rows, or their groups, takes more than 0.05 seconds, however many keys there are. So only the
  // condition has asked before that.
  CHECK(!estimate(1e3, 0.05) && scan->looks.size() == 1);
  scan->looks.clear();
  CHECK(!detail::EstimateWork(detail::QueryAccess::Data(session.Sql("SELECT k, v, count(*) FROM t GROUP BY k, v")), 0.05) && scan->looks.empty());
  // Whether it is more can be known, or not be known.
  const auto is_more = [&](const std::string& sql, double seconds) { return detail::IsMoreWork(detail::QueryAccess::Data(session.Sql(sql)), seconds); };
  const std::string groups = "SELECT k, v, count(*) FROM t GROUP BY k, v";
  CHECK(is_more(groups, 0.05) && !is_more(groups, 1000));
  CHECK(!detail::EstimateWork(detail::QueryAccess::Data(session.Sql("SELECT sum(range) FROM range(1000000000000)"))) && !is_more("SELECT sum(range) FROM range(1000000000000)", 0.05));
  // What is enough for 64 threads gives a query all of them.
  CHECK(WorthThreads(detail::QueryWork{detail::EnoughWork(64) * 1.001, true}, 64, 64) == 64 && WorthThreads(detail::QueryWork{detail::EnoughWork(64) * 0.9, true}, 64, 64) < 64);
}

// A condition can keep every second row group, as if each file had two of them in the order of time. The sample must not see only one kind.
void ASampleSeesAlternatingRowGroups() {
  Files files;
  Session session(MakeTestRuntime({2, 1, 1 << 30}));
  for (const int groups : {512, 1024}) {
    const auto path = (files.path / (std::to_string(groups) + ".parquet")).string();
    WriteParquet(session.Sql("SELECT range AS id, range // 4 % 2 AS half FROM range(" + std::to_string(groups * 4) + ")"), path, {.row_group_rows = 4, .page_rows = 4});
    session.RegisterQuery("t", ScanParquet(session, path));
    const auto seconds = [&](const std::string& condition) {
      return detail::EstimateWork(detail::QueryAccess::Data(session.Sql("SELECT id, count(*) FROM t WHERE " + condition + " GROUP BY id")))->seconds;
    };
    const auto both = seconds("half >= 0");
    for (const std::string one : {"half = 0", "half = 1"}) CHECK(seconds(one) > 0.35 * both && seconds(one) < 0.65 * both);
  }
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
  RUN(AJoinTakesThreadsThatHaveRoom());
  RUN(SomeOfTheThreadsFinishAQuery());
  RUN(OnlyKnownWorkIsEstimated());
  RUN(LooksAtFewRowGroups());
  RUN(ASampleSeesAlternatingRowGroups());
  RUN(WhatIsNotOnTheListIsUnknown());
}
