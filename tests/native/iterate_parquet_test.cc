// SPDX-License-Identifier: MIT
// Rounds of a recursion that read a Parquet file, so that reads can still be under way when a
// round has all of its rows, and rounds that write to disk.
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "iterate.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "runtime_factory.h"
#if defined(_WIN32)
#include <process.h>
#else
#include <unistd.h>
#endif

using namespace quixote;
using detail::QueryAccess;

namespace {
constexpr int64_t kNodes = 20000;
// Three edges for each node.
int64_t To(int64_t node, int64_t k) { return (node * 5 + k * 131 + 7) % kNodes; }

struct Files {
  Files() : dir(std::filesystem::temp_directory_path() / ("quixote-iterate-" + std::to_string(
#if defined(_WIN32)
      _getpid()
#else
      getpid()
#endif
      ))), edges((dir / "edges.parquet").string()) {
    std::filesystem::create_directories(dir / "spill");
    const Schema schema{{{"a", Type::Int64, false, {}}, {"b", Type::Int64, false, {}}}, {}};
    std::vector<std::vector<Cell>> columns(2);
    for (int64_t node = 0; node < kNodes; ++node)
      for (int64_t k = 0; k < 3; ++k) {
        columns[0].push_back(node);
        columns[1].push_back(To(node, k));
      }
    Session session(MakeTestRuntime());
    WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns)})), edges,
                 {.row_group_rows = 1000, .page_rows = 200});
  }
  ~Files() {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }
  std::filesystem::path dir;
  std::string edges;
};

std::vector<Cell> Column(const Query& query) { return Values(query.Collect()); }

Query Recursive(const Session& session, const std::string& seed, const std::string& step, bool distinct,
                const Query& edges) {
  return QueryAccess::Iterate(session.Sql(seed), [&](const Query& working) {
    return session.Sql(step, {{"w", working}, {"edges", edges}});
  }, distinct);
}

void CheckIdle(const Runtime& runtime) {
  const auto stats = runtime.stats();
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
}

// The memory that the runtime of each test keeps, so that a round gets blocks that others have used.
uint64_t kept_memory = 0;
std::shared_ptr<Runtime> MakeRuntime(RuntimeOptions options) {
  options.kept_memory_limit = std::min(kept_memory, options.memory_limit);
  return MakeTestRuntime(options);
}

void TestScanInEachRound(const Files& files, std::size_t workers) {
  auto runtime = MakeRuntime({.cpu_threads = workers, .io_threads = 3, .memory_limit = 256 << 20});
  Session session(runtime);
  const auto edges = ScanParquet(session, files.edges);
  std::vector<bool> seen(kNodes);
  std::vector<int64_t> round{1};
  seen[1] = true;
  std::vector<Cell> expected{1};
  while (!round.empty()) {
    std::vector<int64_t> added;
    for (const auto node : round)
      for (int64_t k = 0; k < 3; ++k)
        if (const auto to = To(node, k); !seen[to]) {
          seen[to] = true;
          added.push_back(to);
          expected.push_back(to);
        }
    round = std::move(added);
  }
  auto reached = Column(Recursive(session, "SELECT 1::BIGINT AS n",
                                  "SELECT b FROM edges JOIN w ON a = n", true, edges));
  std::ranges::sort(reached);
  std::ranges::sort(expected);
  CHECK(reached == expected);
  // A limit in the step ends each round before the scan has read the whole file.
  const auto limited = Recursive(session, "SELECT 0::BIGINT AS n",
                                 "SELECT n + 1 FROM (SELECT n FROM edges CROSS JOIN w WHERE b >= n AND n < 30 LIMIT 1) e",
                                 false, edges);
  const auto counted = Column(limited);
  CHECK(counted.size() == 31 && counted.front() == 0 && counted.back() == 30);
  CHECK(Column(limited.Limit(10)).size() == 10);
  CheckIdle(*runtime);
}

// A file can keep decimals of up to 18 digits in 4 or 8 bytes, and a round hands them on like that.
void TestNarrowDecimals(const Files& files, std::size_t workers) {
  auto runtime = MakeRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 64 << 20});
  Session session(runtime, 32 << 20);
  const auto path = (files.dir / "decimals.parquet").string();
  WriteParquet(session.Sql("SELECT (n / 4)::DECIMAL(9, 2) AS d FROM (VALUES (1), (2), (6), (10), (NULL)) v(n)"), path,
               {.overwrite = true});
  const auto prices = ScanParquet(session, path);
  for (const bool distinct : {false, true}) {
    const auto step = [&](const Query& working) {
      return session.Sql("SELECT p.d FROM p JOIN w ON p.d = w.d + 1", {{"p", prices}, {"w", working}});
    };
    const auto query = QueryAccess::Iterate(prices, step, distinct);
    const auto cents = session.Sql("SELECT (d * 100)::BIGINT AS c FROM r ORDER BY c", {{"r", query}});
    CHECK(Column(cents) == (distinct ? std::vector<Cell>{25, 50, 150, 250, {}}
                                     : std::vector<Cell>{25, 50, 150, 150, 250, 250, 250, {}}));
  }
  CheckIdle(*runtime);
}

void TestErrorInARound(const Files& files, std::size_t workers) {
  auto runtime = MakeRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 64 << 20});
  Session session(runtime, 32 << 20);
  const auto query = Recursive(session, "SELECT 1::BIGINT AS n",
      "SELECT b + CAST(CASE WHEN w.n > 5000 THEN 'x' ELSE '0' END AS BIGINT) FROM edges JOIN w ON a = n", true,
      ScanParquet(session, files.edges));
  bool failed = false;
  try { query.Collect(); } catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
  CHECK(failed);
  CheckIdle(*runtime);
}

// The step reads the grouped file in each round, but the file is read and grouped once.
void TestGroupedFileIsKept(const Files& files, std::size_t workers) {
  auto runtime = MakeRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 64 << 20});
  Session session(runtime, 32 << 20);
  const auto query = Recursive(session, "SELECT 0::BIGINT AS n",
      "SELECT m FROM w JOIN (SELECT a, max(b) AS m, count(*) AS c FROM edges GROUP BY a) g ON g.a = w.n WHERE c = 3", true,
      ScanParquet(session, files.edges));
  std::vector<Cell> expected{0};
  for (int64_t node = 0;;) {
    node = std::max({To(node, 0), To(node, 1), To(node, 2)});
    if (std::ranges::find(expected, Cell(node)) != expected.end()) break;
    expected.push_back(node);
  }
  CHECK(expected.size() > 5);
  CHECK(Column(query) == expected);
  const auto profile = query.Collect({.profile = true}).profile();
  uint64_t grouped = 0;
  for (const auto& op : profile->operators)
    if (op.name == "GroupBy") grouped += op.rows_in;
  CHECK(grouped == uint64_t{3 * kNodes});
  CheckIdle(*runtime);
}

// Parts of the step that keep all rows of the same WITH, with the same columns, read its file once. If one of them, or the query around
// the recursion, keeps only a few of these rows, that one reads the file for itself. So nobody has to hold all of them, to wait for the
// last one, or to compute a column that it does not need.
void TestAWithThatPartsOfTheStepRead(const Files& files, std::size_t workers) {
  auto runtime = MakeRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 64 << 20});
  Session session(runtime, 32 << 20);
  const std::map<std::string, Query> tables{{"edges", ScanParquet(session, files.edges)}};
  const std::string nodes = "f AS (SELECT a, max(b) AS b FROM edges GROUP BY a)", step = " JOIN f x ON x.a = n JOIN f y ON y.a = x.b WHERE d < 4)";
  const auto walk = [&](const std::string& name, int64_t from) {
    return ", " + name + "(n, d) AS (SELECT " + std::to_string(from) + "::BIGINT, 0 UNION SELECT y.b, d + 1 FROM " + name + step;
  };
  const auto scans = [&](const std::string& sql) {
    const auto result = session.Sql("WITH RECURSIVE " + nodes + sql, tables).Collect({.profile = true});
    CHECK(result.num_rows() > 0);
    return std::ranges::count(result.profile()->operators, "ParquetScan", &OperatorProfile::name);
  };
  CHECK(scans(walk("r", 0) + " SELECT n FROM r") == 1);
  CHECK(scans(walk("r", 0) + ", u(n, d) AS (SELECT 1::BIGINT, 0 UNION SELECT z.b, d + 1 FROM u" + step.substr(0, step.find(" WHERE")) +
              " JOIN f z ON z.a = y.b WHERE d < 4) SELECT n FROM u") == 1);
  CHECK(scans(walk("r", 0) + walk("u", 1) + " SELECT r.n FROM r JOIN u ON r.d = u.d") == 1);
  CHECK(scans(walk("r", 0) + " SELECT count(*) FROM r JOIN f ON a = n") == 1);  // A join shares it in any case.
  // Beside other readers, the parts of the step share it among themselves: here the first part, a LIMIT, and both.
  const std::string first = ", r(n, d) AS (SELECT a, 0 FROM f WHERE a = 7 UNION SELECT y.b, d + 1 FROM r" + step;
  CHECK(scans(first + " SELECT n FROM r") == 2);
  CHECK(scans(walk("r", 0) + " SELECT a FROM f UNION ALL SELECT n FROM r LIMIT 3") == 2);
  CHECK(scans(first + " SELECT a FROM f UNION ALL SELECT n FROM r LIMIT 3") == 3);
  CHECK(scans(", r(n, d) AS (SELECT 0::BIGINT, 0 UNION SELECT y.a, d + 1 FROM r JOIN f x ON x.a = n JOIN (SELECT a, a % 100 AS b FROM f) y ON y.b = x.b"
              " WHERE d < 4) SELECT n FROM r") == 2);
  for (const std::string part : {"(SELECT a, max(b) AS b FROM f GROUP BY a)", "(SELECT DISTINCT b AS a, b FROM f)", "(SELECT * FROM f WHERE b > 9)",
                                 "(SELECT * FROM f ORDER BY a LIMIT 9)", "(SELECT * FROM f WHERE a IN (SELECT 5 * i FROM range(9) AS t(i)))"})
    CHECK(scans(", r(n, d) AS (SELECT 0::BIGINT, 0 UNION SELECT y.b, d + 1 FROM r JOIN f x ON x.a = n JOIN " + part + " y ON y.a = x.b WHERE d < 4)"
                " SELECT n FROM r") == 2);
  CheckIdle(*runtime);
}

// An empty seed gives nothing that would wake the other contexts, and the scan needs all of them to end.
void TestKeptScanAfterAnEmptySeed(const Files& files, std::size_t workers) {
  auto runtime = MakeRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 64 << 20});
  Session session(runtime, 32 << 20);
  const auto edges = ScanParquet(session, files.edges);
  for (int run = 0; run < 50; ++run) {
    const auto query = Recursive(session, "SELECT 1::BIGINT AS n WHERE false",
                                 "SELECT n FROM w WHERE EXISTS (SELECT 1 FROM edges WHERE a = n AND b > 7)", true, edges);
    CHECK(Column(query).empty());
  }
  CheckIdle(*runtime);
}

// A round can ask for a kept part of another file while its own scan still waits for a read. A context has one read at a time.
void TestKeptScanDuringAnotherScan(const Files& files, std::size_t workers) {
  auto runtime = MakeRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 64 << 20});
  Session session(runtime, 32 << 20);
  const auto scan = [&](const std::string& name, const std::string& sql, uint32_t row_group_rows) {
    const auto path = (files.dir / name).string();
    WriteParquet(session.Sql(sql), path, {.row_group_rows = row_group_rows, .page_rows = row_group_rows, .overwrite = true});
    return ScanParquet(session, path);
  };
  const auto steps = scan("steps.parquet", "SELECT n AS a, n + 1 AS b FROM generate_series(0, 23) s(n)", 7);
  const auto closed = scan("closed.parquet", "SELECT n * 5 + 1 AS id FROM generate_series(1, 30) s(n)", 1);
  for (int run = 0; run < 50; ++run) {
    const auto query = QueryAccess::Iterate(session.Sql("SELECT 0::BIGINT AS n"), [&](const Query& working) {
      return session.Sql("SELECT b FROM w JOIN steps ON a = n WHERE b NOT IN (SELECT id - 1 FROM closed)",
                         {{"w", working}, {"steps", steps}, {"closed", closed}});
    }, false);
    CHECK(Column(query) == std::vector<Cell>({0, 1, 2, 3, 4}));
  }
  CheckIdle(*runtime);
}

// A branch of a union and the build side of a join read the recursion while other parts of the query scan the file.
void TestKeptScanInPartOfAQuery(const Files& files, std::size_t workers) {
  auto runtime = MakeRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 64 << 20});
  Session session(runtime, 32 << 20);
  const auto edges = ScanParquet(session, files.edges);
  for (const bool empty : {false, true}) {
    const auto query = Recursive(session, empty ? "SELECT 1::BIGINT AS n WHERE false" : "SELECT 1::BIGINT AS n", "SELECT b FROM (SELECT a, b FROM edges WHERE b < 5000 AND a <> b) e "
                                                "JOIN w ON a = n", true, edges);
    auto reached = Column(query);
    const auto count = reached.size();
    CHECK(empty ? count == 0 : count > 1);
    const std::map<std::string, Query> tables{{"r", query}, {"edges", edges}};
    for (const std::string both : {"SELECT n FROM r UNION ALL SELECT a FROM edges WHERE b = 3",
                                   "SELECT a FROM edges WHERE b = 3 UNION ALL SELECT n FROM r"}) {
      auto expected = Column(session.Sql("SELECT a FROM edges WHERE b = 3", tables));
      expected.insert(expected.end(), reached.begin(), reached.end());
      auto rows = Column(session.Sql(both, tables));
      std::ranges::sort(expected);
      std::ranges::sort(rows);
      CHECK(rows == expected);
      if (!empty) CHECK(Column(session.Sql("SELECT * FROM (" + both + ") u LIMIT 1", tables)).size() == 1);
    }
    CHECK(Column(session.Sql("SELECT count(*) FROM edges JOIN r ON a = n", tables)) ==
          std::vector<Cell>{static_cast<int64_t>(3 * count)});
  }
  CheckIdle(*runtime);
}

// The groups of each round exceed the budget. The set of the recursion stays small.
void TestRoundsSpill(const Files& files, std::size_t workers) {
  auto runtime = MakeRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 64 << 20,
                                  .spill_directory = std::filesystem::canonical(files.dir / "spill"),
                                  .max_spill_bytes = 1 << 30});
  Session session(runtime, 3 << 20);
  const auto edges = ScanParquet(session, files.edges);
  const auto query = Recursive(session, "SELECT 0::BIGINT AS n",
      "SELECT n + count(*) FROM (SELECT a, b, n FROM edges CROSS JOIN w WHERE n < 120000 GROUP BY a, b, n) g GROUP BY n",
      false, edges);
  CHECK(Column(query) == std::vector<Cell>({0, 60000, 120000}));
  CHECK(runtime->stats().total_spilled_bytes > 0);
  CheckIdle(*runtime);
}
}  // namespace

int main() {
  try {
    const Files files;
    const uint64_t rows = detail::RoundRowsPerContext(), keep = 256 << 20;
    using Setup = std::tuple<std::size_t, uint64_t, uint64_t>;
    for (const auto& [workers, rows_per_context, kept] :
         {Setup{1, rows, 0}, Setup{4, rows, 0}, Setup{4, 1, 0}, Setup{4, 30000, 0}, Setup{4, 30000, keep}}) {
      detail::RoundRowsPerContext() = rows_per_context;
      kept_memory = kept;
      TestScanInEachRound(files, workers);
      TestRoundsSpill(files, workers);
      TestGroupedFileIsKept(files, workers);
      TestAWithThatPartsOfTheStepRead(files, workers);
      TestKeptScanAfterAnEmptySeed(files, workers);
      TestKeptScanDuringAnotherScan(files, workers);
      TestKeptScanInPartOfAQuery(files, workers);
      TestNarrowDecimals(files, workers);
      TestErrorInARound(files, workers);
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
  return 0;
}
