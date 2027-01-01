// SPDX-License-Identifier: MIT
// A sort that just misses its memory writes only the rows to disk that come last in the order. The rows have to be the same and in
// the same order as from a sort in memory, whatever the keys are and in whatever order the contexts work.
//
//   sort_split_test            some random sorts
//   sort_split_test FROM TO    those with these seeds
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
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
  const std::filesystem::path path = MakeTestDirectory("quixote-sort-split");
};

// The tables have few rows, so all sizes are small.
struct SmallSteps {
  SmallSteps() { sort_step_rows = {.order = 700, .output = 300, .sample = 512, .free = 1 << 10, .piece = 2 << 10}; }
  ~SmallSteps() { sort_step_rows = {}; }
};

// Numbers from 0 on, in batches of 500 rows.
const Table& Numbers() {
  static const Table numbers = [] {
    sort_step_rows.output = 500;
    Session session(Runtime::Make({1, 1, 256 << 20}), 128 << 20);
    auto table = session.Sql("SELECT i FROM range(60000) AS q(i) ORDER BY i").Collect();
    sort_step_rows = {};
    return table;
  }();
  return numbers;
}

std::vector<std::string> InMemory(const std::string& sql) {
  Session session(Runtime::Make({1, 1, 256 << 20}), 128 << 20);
  session.RegisterTable("numbers", Numbers());
  std::vector<std::string> rows;
  const auto table = session.Sql(sql).Collect();
  for (const auto& batch : table.batches()) for (uint64_t i = 0; i < batch.num_rows(); ++i) rows.push_back(ShowRow(batch, i));
  return rows;
}

struct Outcome { std::vector<std::string> rows; uint64_t written = 0, splits = 0; bool failed = false; };

// Runs a query. For a stream, `seed` decides in which order the steps come. A table is made by threads.
Outcome OnDisk(const std::string& sql, size_t contexts, uint64_t memory, unsigned seed, bool collect, const std::filesystem::path& disk) {
  Numbers();  // They need steps of another size.
  const SmallSteps small;
  auto [runtime, order] = ChosenOrder::Make({contexts, 1, 256 << 20, disk});
  if (collect) runtime = MakeTestRuntime({contexts, 2, 256 << 20, disk});
  else order->Seed(seed);
  if (!collect && seed % 3 == 0) order->LetSomeWait(8);
  Outcome out;
  const auto splits = SortsSplit().load();
  const auto add = [&](const Batch& batch) { for (uint64_t i = 0; i < batch.num_rows(); ++i) out.rows.push_back(ShowRow(batch, i)); };
  {
    Session session(runtime, memory);
    session.RegisterTable("numbers", Numbers());
    try {
      if (collect) {
        const auto table = session.Sql(sql).Collect();
        for (const auto& batch : table.batches()) add(batch);
      } else {
        auto stream = session.Sql(sql).Stream();
        for (;;) {
          order->RunAll();
          CHECK(stream.WaitFor(std::chrono::milliseconds(0)));  // Otherwise a context was not woken.
          const auto batch = stream.Next();
          if (!batch) break;
          add(*batch);
        }
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      out.failed = true;
    }
    if (!collect) order->RunAll();
  }
  const auto stats = runtime->stats();
  CHECK(!stats.working_live_bytes && !stats.active_reserved_bytes && !stats.spilled_bytes && std::filesystem::is_empty(disk));
  out.written = stats.total_spilled_bytes;
  out.splits = SortsSplit() - splits;
  return out;
}

void RandomSorts(const std::filesystem::path& disk, unsigned from, unsigned to) {
  // All equal, few values, all different, in order, against it, with nulls, texts that begin alike, floats with zeros and NaN.
  const std::vector<std::string> keys{"7 + i * 0", "i % 5", "i * 7919 % 100003", "i + 0", "-i", "CASE WHEN i % 3 = 0 THEN i % 50 END", "'the same beginning ' || (i * 31 % 997)",
      "CASE WHEN i % 11 = 0 THEN 'NaN'::DOUBLE WHEN i % 7 = 0 THEN -0.0 ELSE (i % 5) / 4.0 END"};
  size_t once = 0, twice = 0, failed = 0, part = 0;
  for (unsigned seed = from; seed < to; ++seed) {
    std::mt19937 random(seed);
    const auto below = [&](size_t most) { return size_t(random() % most); };
    const auto rows = 8000 + below(20000);
    // A sort above a LIMIT gets the rows in their order, and otherwise each batch says where its rows belong.
    const auto from = "(SELECT i + 0 AS i, " + keys[below(keys.size())] + " AS a, " + keys[below(keys.size())] + " AS b, i * 3 AS c FROM numbers" +
                      (below(3) ? " WHERE i < " : " LIMIT ") + std::to_string(rows) + ") AS t";
    const auto order = " ORDER BY a" + std::string(below(2) ? " DESC" : "") + (below(2) ? " NULLS FIRST" : " NULLS LAST") + (below(2) ? ", b" + std::string(below(2) ? " DESC" : "") : "");
    // The window keeps all rows. So the sort also writes the rest of the rows that it has kept.
    const auto sql = below(4) ? "SELECT i, a, b, c FROM " + from + order : "SELECT i, a, max(c) OVER () AS m FROM (SELECT i, a, b, c FROM " + from + order + " LIMIT 1000000) AS s";
    const auto got = OnDisk(sql, 2 + below(5), (rows * (40 + below(80))), seed, below(3) == 0, disk);
    once += got.splits == 1, twice += got.splits > 1, failed += got.failed, part += got.written && got.written < rows * 32;
    if (got.failed) { std::cout << "F" << seed << " "; continue; }
    const auto want = InMemory(sql);
    if (got.rows != want) {
      const auto at = size_t(std::ranges::mismatch(got.rows, want).in1 - got.rows.begin());
      std::cerr << "seed " << seed << ": " << sql << "\n" << got.splits << " splits, " << got.rows.size() << " rows instead of " << want.size() << ", the first wrong one is " << at << std::endl;
      CHECK(false);
    }
  }
  std::cout << "  " << once << " of " << to - from << " split once, " << twice << " more often, " << part << " wrote a part, " << failed << " without enough memory" << std::endl;
}
}  // namespace

int main(int argc, char** argv) {
  const NobodyAsksTheSystem quiet;
  const Directory disk;
  if (argc == 3) return RandomSorts(disk.path, unsigned(std::stoul(argv[1])), unsigned(std::stoul(argv[2]))), 0;
  RUN(RandomSorts(disk.path, 0, 60));
}
