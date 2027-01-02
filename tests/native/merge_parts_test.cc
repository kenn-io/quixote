// SPDX-License-Identifier: MIT
// Several contexts merge the runs of a sort from disk, each a part between two borders. The rows have to be the same and in the
// same order as from a sort in memory, whatever the keys are and in whatever order the contexts work.
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <random>
#include <string>
#include <tuple>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "merge_parts.h"
#include "nobody_asks.h"
#include "query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "sort.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-merge-parts");
};

// The tables have few rows, so all sizes are small.
struct SmallSteps {
  explicit SmallSteps(size_t piece = 2 << 10) { sort_step_rows = {.order = 700, .output = 300, .heaps = 2048, .spill_heap = 2048, .free = 1 << 10, .piece = piece, .divided = 0}; }
  ~SmallSteps() { sort_step_rows = {}; }
};

// The rows of a query one after the other.
struct Rows {
  std::vector<std::string> rows;
  void Add(const Batch& batch) { for (uint64_t i = 0; i < batch.num_rows(); ++i) rows.push_back(ShowRow(batch, i)); }
};

// Numbers from 0 on, in batches of 500 rows. Those of range() are too long for queries with so little memory.
const Table& Numbers() {
  static const Table numbers = [] {
    const SmallSteps small;
    sort_step_rows.output = 500;
    Session session(Runtime::Make({1, 1, 256 << 20}), 128 << 20);
    return session.Sql("SELECT i FROM range(150000) AS q(i) ORDER BY i").Collect();
  }();
  return numbers;
}

std::string From(int64_t rows, const std::string& columns) {
  return "(SELECT " + columns + " FROM numbers WHERE i < " + std::to_string(rows) + ") AS t";
}

std::vector<std::string> InMemory(const std::string& sql) {
  Session session(Runtime::Make({1, 1, 256 << 20}), 128 << 20);
  session.RegisterTable("numbers", Numbers());
  Rows rows;
  const auto table = session.Sql(sql).Collect();
  for (const auto& batch : table.batches()) rows.Add(batch);
  return std::move(rows.rows);
}

struct Outcome { std::vector<std::string> rows; Type type; uint64_t written = 0, most = 0; size_t files = 0; bool divided = false, failed = false; std::string error; };

// How many files this process has open. Zero where nobody says.
size_t OpenFiles() {
  std::error_code error;
  size_t files = 0;
#if defined(__linux__) || defined(__APPLE__)
  for (std::filesystem::directory_iterator file("/dev/fd/", error), end; !error && file != end; file.increment(error)) ++files;
#endif
  return files;
}

// Runs a query. For a stream, `seed` decides in which order the steps come, and between two batches the reader lets everything
// run that can. A table is made by threads.
Outcome OnDisk(const std::string& sql, size_t contexts, uint64_t memory, unsigned seed, bool collect, const std::filesystem::path& disk, size_t piece = 2 << 10) {
  Numbers();  // They need steps of another size.
  const SmallSteps small(piece);
  auto [runtime, order] = ChosenOrder::Make({contexts, 1, 256 << 20, disk});
  if (collect) runtime = MakeTestRuntime({contexts, 2, 256 << 20, disk});
  else order->Seed(seed);
  if (!collect && seed % 3 == 0) order->LetSomeWait(8);
  Outcome out;
  Rows rows;
  const auto divided = MergeParts::Divided().load();
  const auto files = OpenFiles();
  {
    Session session(runtime, memory);
    session.RegisterTable("numbers", Numbers());
    try {
      if (collect) {
        const auto table = session.Sql(sql).Collect();
        for (const auto& batch : table.batches()) rows.Add(batch);
      } else {
        auto stream = session.Sql(sql).Stream();
        for (;;) {
          order->RunAll();
          CHECK(stream.WaitFor(std::chrono::milliseconds(0)));  // Otherwise a context was not woken.
          out.most = std::max(out.most, runtime->stats().working_live_bytes);
          if (rows.rows.empty()) out.files = OpenFiles() - std::min(files, OpenFiles());
          const auto batch = stream.Next();
          if (!batch) break;
          out.type = batch->schema().fields.back().type;
          rows.Add(*batch);
        }
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      out.failed = true;
      out.error = error.what();
    }
    if (!collect) order->RunAll();
  }
  const auto stats = runtime->stats();
  CHECK(!stats.working_live_bytes && !stats.active_reserved_bytes && !stats.spilled_bytes && std::filesystem::is_empty(disk));
  out.written = stats.total_spilled_bytes;
  out.divided = MergeParts::Divided() > divided;
  out.rows = std::move(rows.rows);
  return out;
}

void RandomSorts(const std::filesystem::path& disk) {
  // Columns to sort by: all equal, few values, all different, in order, against it, with nulls, texts that begin alike or are long,
  // floats with zeros and NaN, wide decimals.
  const std::vector<std::string> keys{"7", "i % 5", "i * 7919 % 100003", "i", "-i", "CASE WHEN i % 3 = 0 THEN i % 50 END", "'the same beginning ' || (i * 31 % 997)",
      "repeat('x', 300) || (i % 7)", "CASE WHEN i % 11 = 0 THEN 'NaN'::DOUBLE WHEN i % 7 = 0 THEN -0.0 ELSE (i % 5) / 4.0 END", "CAST(i * 7919 % 1009 AS DECIMAL(38, 4)) * 1000000000000"};
  size_t divided = 0, failed = 0;
  for (unsigned seed = 0; seed < 120; ++seed) {
    std::mt19937 random(seed);
    const auto below = [&](size_t most) { return size_t(random() % most); };
    const auto rows = int64_t(3000 + below(20000));
    const auto a = below(keys.size()), b = below(keys.size());
    std::string sql = "SELECT i, a, b, i * 3 AS c FROM " + From(rows, "i, " + keys[a] + " AS a, " + keys[b] + " AS b") + " ORDER BY a" +
                      (below(2) ? " DESC" : "") + (below(2) ? " NULLS FIRST" : " NULLS LAST") + (below(2) ? ", b" + std::string(below(2) ? " DESC" : "") : "");
    // Limits near the ends as well.
    if (below(2)) sql += " LIMIT " + std::to_string(below(3) ? 21 + below(size_t(rows)) : size_t(rows) - below(3));
    if (below(3) == 0) sql += " OFFSET " + std::to_string(below(size_t(rows)));
    const auto got = OnDisk(sql, 2 + below(7), (250 + below(700)) << 10, seed, below(3) == 0, disk);
    divided += got.divided, failed += got.failed;
    if (got.failed) continue;
    const auto want = InMemory(sql);
    if (got.rows != want) {
      const auto at = size_t(std::ranges::mismatch(got.rows, want).in1 - got.rows.begin());
      std::cerr << "seed " << seed << ": " << sql << "\n" << got.rows.size() << " rows instead of " << want.size() << ", the first wrong one is " << at << std::endl;
      CHECK(false);
    }
  }
  std::cout << "  " << divided << " of 120 divided, " << failed << " without enough memory" << std::endl;
  CHECK(divided > 25 && failed < 50);
}

// Whoever takes one batch at a time and does nothing in between must not make all parts wait in memory.
void ASlowReader(const std::filesystem::path& disk) {
  const std::string sql = "SELECT i, a, i * 3 AS c, i * 5 AS d FROM " + From(150'000, "i, i * 7919 % 100003 AS a") + " ORDER BY a";
  for (const uint64_t memory : {2 << 20, 4 << 20}) {
    const auto got = OnDisk(sql, 6, memory, 1, false, disk, 6 << 10);
    std::cout << "  " << (memory >> 10) << " KiB: at most " << (got.most >> 10) << " KiB in use, " << (got.written >> 10) << " KiB written" << std::endl;
    CHECK(got.divided && got.rows.size() == 150'000 && got.written > 150'000 * 16);
    CHECK(got.most < memory / 2);  // The merge has a quarter, and its list of blocks comes on top.
  }
}

// Equal keys can be cut anywhere: no part gets much more than its share, and the contexts divide the work.
void AllKeysEqual(const std::filesystem::path& disk) {
  const std::string sql = "SELECT i, a, i * 3 AS c FROM " + From(100'000, "i, 7 AS a") + " ORDER BY a";
  const auto got = OnDisk(sql, 6, 2 << 20, 5, false, disk, 6 << 10);
  CHECK(got.divided && got.most < 1 << 20 && got.rows == InMemory(sql));
}

// Lengths of time have four units. Their order is the one of the numbers in them, also of negative ones.
void LengthsOfTime(const std::filesystem::path& disk) {
  const std::vector<std::tuple<TimeUnit, std::string, std::string>> units{{TimeUnit::Second, "TIMESTAMP_S", "SECOND"}, {TimeUnit::Milli, "TIMESTAMP_MS", "MILLISECOND"},
                                                                          {TimeUnit::Micro, "TIMESTAMP", "MICROSECOND"}, {TimeUnit::Nano, "TIMESTAMP_NS", "MICROSECOND"}};
  for (const auto& [unit, type, step] : units) {
    // Each number but NULL is there more than once.
    const auto from = From(40'000, "i, CASE WHEN i % 11 > 0 THEN i * 7919 % 10007 - 5000 END AS n");
    const auto lengths = "SELECT i, (TIMESTAMP '1970-01-01' + n * INTERVAL 1 " + step + ")::" + type + " - " + type + " '1970-01-01' AS length FROM " + from + " ORDER BY ";
    for (const std::string order : {" NULLS LAST", " DESC NULLS FIRST"}) {
      const auto got = OnDisk(lengths + "length" + order, 4, 900 << 10, 1, false, disk);
      CHECK(got.divided && got.type == Type::Duration(unit) && got.rows == InMemory(lengths + "n" + order));
    }
  }
}

// With so little memory that a block has to be shorter than usual, one context merges, and there are no lists of blocks. As-of
// joins with two sorts in 350 KiB failed when they had those.
void OneContextWithLittleMemory(const std::filesystem::path& disk) {
  const std::string sql = "SELECT i, a FROM " + From(150'000, "i, i * 7919 % 100003 AS a") + " ORDER BY a";
  CHECK(!OnDisk(sql, 6, 1 << 20, 3, false, disk, 64 << 10).divided && OnDisk(sql, 6, 2 << 20, 3, false, disk, 8 << 10).divided);
}

// A process may often have only 256 files open, and a query can have many sorts. So several runs share a file.
void FewOpenFiles(const std::filesystem::path& disk) {
  const std::string sql = "SELECT i, a FROM " + From(150'000, "i, i * 7919 % 100003 AS a") + " ORDER BY a";
  for (const size_t contexts : {1, 6}) {
    const auto got = OnDisk(sql, contexts, 512 << 10, 3, false, disk, 8 << 10);
    std::cout << "  " << contexts << " contexts: " << got.files << " files, " << (got.written >> 10) << " KiB written" << (got.failed ? ", " + got.error : "") << std::endl;
    CHECK(got.rows.size() == 150'000 && got.written > 4 << 20 && got.files <= 4);
  }
}

// The contexts that order a run together also go on with the stages before the sort. These still have to get their memory, where
// it is enough if one context orders the run.
void RoomForTheStagesBefore(const std::filesystem::path& disk) {
  const std::string sql = "SELECT i, a FROM " + From(150'000, "i, i * 7919 % 100003 AS a") + " ORDER BY a";
  for (const uint64_t kib : {800, 920, 980}) {
    const auto got = OnDisk(sql, 6, kib << 10, 6, false, disk, (kib << 10) / 32);  // An order of the steps in which some contexts wait for long.
    if (got.failed) std::cout << "  " << got.error << std::endl;
    CHECK(got.rows.size() == 150'000 && got.written);
  }
}
}  // namespace

int main() {
  const NobodyAsksTheSystem quiet;
  const Directory disk;
  RUN(RandomSorts(disk.path));
  RUN(ASlowReader(disk.path));
  RUN(AllKeysEqual(disk.path));
  RUN(LengthsOfTime(disk.path));
  RUN(OneContextWithLittleMemory(disk.path));
  RUN(FewOpenFiles(disk.path));
  RUN(RoomForTheStagesBefore(disk.path));
}
