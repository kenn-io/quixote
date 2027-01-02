// SPDX-License-Identifier: MIT
// Joins with a few MiB of memory, where a larger limit must not make them fail. With the smaller limits they are on disk, and
// in memory with the last one.
#include "check.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>
#if defined(__linux__)
#include <sched.h>
#endif

using namespace quixote;

namespace {
struct Folder {
  const std::filesystem::path path = MakeTestDirectory("quixote-join-limits");
  ~Folder() {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
  }
};

struct Join {
  std::string sql;
  uint64_t rows;  // of the result
};

const std::vector<Join> joins{
    {"SELECT * FROM p JOIN b ON p.k = b.id", 15'000}, {"SELECT * FROM p JOIN b ON p.k = b.id AND p.k = b.c0", 15'000},
    {"SELECT * FROM p LEFT JOIN b ON p.k = b.id AND b.c0 % 2 = 0", 15'000}, {"SELECT * FROM p JOIN b ON p.k = b.id AND p.u + b.c1 > 12500", 4'999},
    {"SELECT * FROM p FULL JOIN b ON p.k = b.id + 2500", 17'500}, {"SELECT * FROM p WHERE k IN (SELECT id FROM b WHERE c0 % 2 = 0)", 7'500},
    {"SELECT * FROM b WHERE EXISTS (SELECT 1 FROM p WHERE p.k = b.id)", 5'000},
    {"SELECT sum(length(s) + length(t) + c0 + c1 + c2 + c3 + c4 + c5 + u) FROM p JOIN b ON p.k = b.id", 1},
    // With these texts, 4,096 rows of the result take more memory than the index.
    {"SELECT * FROM p JOIN long_texts AS l ON p.k = l.id", 15'000},
    // Most rows pass the join without a candidate for the condition. Every hundredth has two matches, so the join has to copy the
    // rows and cannot hand on a part of the table.
    {"SELECT * FROM wide LEFT JOIN (SELECT id % 2500 * 100 AS j, c0 FROM b) AS b ON wide.k = b.j AND wide.k + b.c0 >= 0", 379},
    // NULLs for a side without a match. One of a struct takes about 500 bytes.
    {"SELECT p.u, structs.st FROM p LEFT JOIN structs ON p.k = structs.id + 25000 AND p.k < structs.id", 15'000},
    {"SELECT * FROM p LEFT JOIN nothing ON p.k = nothing.id", 15'000}, {"SELECT structs.st, b.id FROM structs RIGHT JOIN b ON structs.id + 25000 = b.id", 5'000}};
// The usual text is short, but every tenth row finds one that is not. Or the long ones lie next to each other.
const std::vector<Join> long_texts{
    {"SELECT * FROM f JOIN one_long AS o ON f.k = o.id", 15'000}, {"SELECT * FROM f JOIN batches AS o ON f.k = o.id", 15'000},
    {"SELECT * FROM one_long AS o JOIN many ON o.id = many.id", 5'000}, {"SELECT * FROM f JOIN one_long AS o ON f.k = o.id AND f.k + o.id >= 0", 15'000},
    {"SELECT * FROM start JOIN ids ON start.id = ids.id", 5'000}};

void MakeTables(Session& session) {
  std::string fields, texts;
  for (int i = 0; i < 60; ++i) fields += (i ? ", 'f" : "'f") + std::to_string(i) + "': range";
  for (int i = 0; i < 64; ++i) texts += ", '' AS s" + std::to_string(i);
  const std::string text = "repeat('x', CASE WHEN range = 7 THEN 8000 ELSE 5 END)";
  for (const auto& sql : std::vector<std::string>{
           "b AS SELECT range AS id, 'text number ' || range % 999 || ' with some more letters' AS s, range AS c0, range + 1 AS c1, range + 2 AS c2, range + 3 AS c3,"
           " range + 4 AS c4, range + 5 AS c5 FROM range(5000)", "p AS SELECT range * 7919 % 5000 AS k, range AS u, 'a text of the probe side ' || range % 777 AS t FROM range(15000)",
           "long_texts AS SELECT range AS id, repeat(range % 999 || ' is a number in a longer text. ', 12) AS long FROM range(5000)",
           "one_long AS SELECT range AS id, " + text + " AS s FROM range(5000)", "batches AS SELECT range AS id, " + text + " AS s FROM range(0)",
           "f AS SELECT CASE WHEN range % 10 = 0 THEN 7 ELSE range * 7919 % 5000 END AS k FROM range(15000)",
           "many AS SELECT CASE WHEN range % 10 = 0 THEN 7 ELSE range END AS id FROM range(5000)", "ids AS SELECT range AS id FROM range(5000)",
           "start AS SELECT range AS id, repeat('x', CASE WHEN range < 150 THEN 8000 ELSE 5 END) AS s FROM range(5000)",
           "structs AS SELECT range AS id, {" + fields + "} AS st FROM range(5000)", "nothing AS SELECT range AS id" + texts + " FROM range(0)",
           "wide AS SELECT range AS k, repeat(range::VARCHAR, 4000) AS wide FROM range(375)"})
    session.Execute("CREATE TABLE " + sql);
  for (int i = 0; i < 5000; i += 500)
    session.Execute("INSERT INTO batches SELECT range, CASE WHEN range % 5 <> 0 THEN " + text + " END FROM range(" + std::to_string(i) + ", " + std::to_string(i + 500) + ")");
}

// The number of rows, or nothing if the limit is too small. What the threads hold at the same time is a matter of chance, so it
// takes three failures.
std::optional<uint64_t> RowsWithin(const Session& session, const std::string& sql, uint64_t limit) {
  for (int attempt = 0; attempt < 3; ++attempt) {
    try {
      auto stream = session.Sql(sql).Stream({.memory_limit = limit});
      uint64_t rows = 0;
      while (const auto batch = stream.Next()) rows += batch->num_rows();
      return rows;
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
  }
  return {};
}

// Returns how much went to disk.
uint64_t MoreMemoryNeverMakesAJoinFail(const std::vector<Join>& queries, const std::vector<double>& limits) {
  Folder folder;
  const auto runtime = MakeTestRuntime({.cpu_threads = 16, .memory_limit = 1 << 30, .spill_directory = folder.path});
  Session session(runtime, 512 << 20);
  MakeTables(session);
  for (const auto& [sql, rows] : queries)
    for (const double limit : limits)
      if (RowsWithin(session, sql, static_cast<uint64_t>(limit * (1 << 20))) != rows) throw std::runtime_error(sql + " with " + std::to_string(limit) + " MiB");
  const auto stats = runtime->stats();
  CHECK(stats.working_live_bytes == 0 && stats.spilled_bytes == 0);
  return stats.total_spilled_bytes;
}

std::vector<std::string> Shown(ResultStream stream) {
  std::vector<std::string> rows;
  while (const auto batch = stream.Next())
    for (uint64_t row = 0; row < batch->num_rows(); ++row) rows.push_back(detail::ShowRow(*batch, row));
  return rows;
}

// The texts of the first rows do not fit into one batch, so the others follow in the next ones.
void ABatchThatIsCutKeepsItsRows() {
  Session session(MakeTestRuntime({.cpu_threads = 2, .memory_limit = 1 << 30}), 512 << 20);
  MakeTables(session);
  for (const auto& [sql, rows] : long_texts) {
    const uint64_t limit = sql.find("start") != sql.npos ? 5 << 18 : 6 << 20;
    const auto cut = Shown(session.Sql(sql).Stream({.memory_limit = limit}));
    if (cut.size() != rows || cut != Shown(session.Sql(sql).Stream())) throw std::runtime_error(sql);
  }
}

#if defined(__linux__)
// Many threads can hold a batch then while they wait for a core.
void FewerCoresThanThreads() {
  cpu_set_t before, two;
  CHECK(sched_getaffinity(0, sizeof before, &before) == 0);
  CPU_ZERO(&two);
  for (int core = 0, taken = 0; core < CPU_SETSIZE && taken < 2; ++core)
    if (CPU_ISSET(core, &before)) CPU_SET(core, &two), ++taken;
  CHECK(sched_setaffinity(0, sizeof two, &two) == 0);  // The threads of a runtime take this over from the one that makes it.
  MoreMemoryNeverMakesAJoinFail({long_texts[0]}, {.75, 1, 1.25, 1.5});
  CHECK(sched_setaffinity(0, sizeof before, &before) == 0);
}
#endif
}  // namespace

int main() {
  RUN(CHECK(MoreMemoryNeverMakesAJoinFail(joins, {1, 1.5, 2, 3, 5}) > 0));
  RUN(MoreMemoryNeverMakesAJoinFail(long_texts, {1, 1.5, 2, 3, 5}));
  // A text key needs a larger index.
  RUN(MoreMemoryNeverMakesAJoinFail({{"SELECT * FROM p JOIN (SELECT *, 'k' || id AS name FROM b) AS b ON 'k' || p.k = b.name", 15'000}}, {1.5, 2, 3, 5}));
  RUN(ABatchThatIsCutKeepsItsRows());
#if defined(__linux__)
  RUN(FewerCoresThanThreads());
#endif
}
