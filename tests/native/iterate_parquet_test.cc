// SPDX-License-Identifier: MIT
// Rounds of a recursion that read a Parquet file, so that reads can still be under way when a
// round has all of its rows, and rounds that write to disk.
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "iterate.h"
#include "query.h"
#include "quixote/parquet.h"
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

void TestScanInEachRound(const Files& files, std::size_t workers) {
  auto runtime = MakeTestRuntime({.cpu_threads = workers, .io_threads = 3, .memory_limit = 256 << 20});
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
                                 "SELECT w.n + 1 FROM w CROSS JOIN (SELECT b FROM edges WHERE b >= 0 LIMIT 1) e WHERE w.n < 30",
                                 false, edges);
  const auto counted = Column(limited);
  CHECK(counted.size() == 31 && counted.front() == 0 && counted.back() == 30);
  CHECK(Column(limited.Limit(10)).size() == 10);
  CheckIdle(*runtime);
}

// The groups of each round exceed the budget. The set of the recursion stays small.
void TestRoundsSpill(const Files& files, std::size_t workers) {
  auto runtime = MakeTestRuntime({.cpu_threads = workers, .io_threads = 2, .memory_limit = 64 << 20,
                                  .spill_directory = files.dir / "spill", .max_spill_bytes = 1 << 30});
  Session session(runtime, 6 << 20);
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
    const uint64_t rows = detail::RoundRowsPerContext();
    using Setup = std::pair<std::size_t, uint64_t>;
    for (const auto& [workers, rows_per_context] : {Setup{1, rows}, Setup{4, rows}, Setup{4, 1}}) {
      detail::RoundRowsPerContext() = rows_per_context;
      TestScanInEachRound(files, workers);
      TestRoundsSpill(files, workers);
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
  return 0;
}
