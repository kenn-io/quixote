// SPDX-License-Identifier: MIT
// A sort that just misses its memory writes only the rows to disk that come last in the order. The rows have to be the same and in
// the same order as from a sort in memory, whatever the keys are and in whatever order the contexts work.
//
//   sort_split_test            some random sorts
//   sort_split_test FROM TO    those with these seeds
#include <algorithm>
#include <filesystem>
#include <functional>
#include <iostream>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "nobody_asks.h"
#include "query.h"
#include "shared_subplan.h"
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
  explicit SmallSteps(size_t divided) {
    sort_step_rows = {.order = 700, .output = 300, .sample = 512, .free = 1 << 10, .piece = 2 << 10, .divided = divided};
  }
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

struct Outcome { std::vector<std::string> rows; uint64_t written = 0, splits = 0, added_up = 0; bool failed = false; };

// Runs a query. `seed` decides in which order the steps come, and also whether all others go on as far as they can while the context
// that shares out the sorted rows stands still. Half of the tables are made by threads.
Outcome OnDisk(const std::string& sql, size_t contexts, uint64_t memory, unsigned seed, bool collect, const std::filesystem::path& disk,
               const Table& numbers = Numbers(), size_t divided = 0) {
  const SmallSteps small(divided);
  auto [runtime, order] = ChosenOrder::Make({contexts, 1, 256 << 20, disk});
  const bool by_threads = collect && seed % 4 < 2;
  if (by_threads) runtime = MakeTestRuntime({contexts, 2, 256 << 20, disk});
  else order->Seed(seed);
  if (!by_threads && seed % 3 == 0) order->LetSomeWait(8);
  const std::function<void()> others = [order = order] { order->RunOthers(); };
  if (!by_threads && seed % 2) sort_step_rows.shared_out = &others;
  Outcome out;
  const auto splits = SortsSplit().load(), added_up = BatchesAddedUp().load();
  const auto add = [&](const Batch& batch) { for (uint64_t i = 0; i < batch.num_rows(); ++i) out.rows.push_back(ShowRow(batch, i)); };
  {
    Session session(runtime, memory);
    session.RegisterTable("numbers", numbers);
    try {
      if (by_threads) {
        const auto table = session.Sql(sql).Collect();
        for (const auto& batch : table.batches()) add(batch);
      } else if (collect) {
        const auto query = session.Sql(sql);
        const auto output = std::make_shared<OutputState>();
        const auto invoke = PrepareQuery(QueryAccess::Data(query), output, true, contexts, memory).invoke;
        const auto state = RuntimeAccess::Start(session, [output, invoke](QueryState& query, size_t index) {
          const auto ended = [&] {
            std::lock_guard lock(output->mutex);
            return output->table.has_value();
          };
          if (ended()) return InvokeResult::Finished;
          const auto result = invoke(query, index);
          if (!ended()) return result;
          query.Wake();  // Usually whoever takes the table ends the query.
          return InvokeResult::Finished;
        }, memory, [output] { output->Fail(); }, contexts);
        order->RunToEnd(*state);
        for (const auto& batch : output->table->batches()) add(batch);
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
    if (!by_threads) order->RunAll();
  }
  const auto stats = runtime->stats();
  CHECK(!stats.working_live_bytes && !stats.active_reserved_bytes && !stats.spilled_bytes && std::filesystem::is_empty(disk));
  out.written = stats.total_spilled_bytes;
  out.splits = SortsSplit() - splits;
  out.added_up = BatchesAddedUp() - added_up;
  return out;
}

void RandomSorts(const std::filesystem::path& disk, unsigned from, unsigned to) {
  // All equal, few values, all different, in order, against it, with nulls, texts that begin alike, floats with zeros and NaN.
  const std::vector<std::string> keys{"7 + i * 0", "i % 5", "i * 7919 % 100003", "i + 0", "-i", "CASE WHEN i % 3 = 0 THEN i % 50 END", "'the same beginning ' || (i * 31 % 997)",
      "CASE WHEN i % 11 = 0 THEN 'NaN'::DOUBLE WHEN i % 7 = 0 THEN -0.0 ELSE (i % 5) / 4.0 END"};
  size_t split = 0, failed = 0, part = 0;
  for (unsigned seed = from; seed < to; ++seed) {
    std::mt19937 random(seed);
    const auto below = [&](size_t most) { return size_t(random() % most); };
    const auto rows = 8000 + below(20000);
    // A sort above a LIMIT gets the rows in their order, and otherwise each batch says where its rows belong.
    const auto from = "(SELECT i + 0 AS i, " + keys[below(keys.size())] + " AS a, " + keys[below(keys.size())] + " AS b, i * 3 AS c FROM numbers" +
                      (below(3) ? " WHERE i < " : " LIMIT ") + std::to_string(rows) + ") AS t";
    const auto order = " ORDER BY a" + std::string(below(2) ? " DESC" : "") + (below(2) ? " NULLS FIRST" : " NULLS LAST") + (below(2) ? ", b" + std::string(below(2) ? " DESC" : "") : "");
    const auto sql = "SELECT i, a, b, c FROM " + from + order;
    const auto got = OnDisk(sql, 2 + below(5), (rows * (40 + below(80))), seed, below(3) == 0, disk);
    split += got.splits > 0, failed += got.failed, part += got.written && got.written < rows * 32;
    if (got.failed) continue;
    const auto want = InMemory(sql);
    if (got.rows != want) {
      const auto at = size_t(std::ranges::mismatch(got.rows, want).in1 - got.rows.begin());
      std::cerr << "seed " << seed << ": " << sql << "\n" << got.splits << " splits, " << got.rows.size() << " rows instead of " << want.size() << ", the first wrong one is " << at << std::endl;
      CHECK(false);
    }
  }
  std::cout << "  " << split << " of " << to - from << " have split their rows, " << part << " wrote a part, " << failed << " without enough memory" << std::endl;
}

// The window keeps all rows that the sort gives out, and its last one decides the values of all. So the sort has to write the rows
// that it has kept as well. They are the first of all, also among equal ones.
void TheRestGoesToDiskToo(const std::filesystem::path& disk) {
  for (const std::string key : {"i * 7919 % 100003", "i % 3"}) {
    const auto sorted = "SELECT i, a, c FROM (SELECT i + 0 AS i, " + key + " AS a, i * 3 AS c FROM numbers) AS t ORDER BY a";
    const auto sql = "SELECT i, a, last_value(c) OVER (ORDER BY a ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS m FROM (SELECT i + 0 AS i, " + key +
                     " AS a, i * 3 AS c FROM numbers) AS t";
    const auto want = InMemory(sql);
    for (const size_t contexts : {2, 4}) {
      const auto alone = OnDisk(sorted, contexts, 3200 << 10, 1, false, disk), below = OnDisk(sql, contexts, 3200 << 10, 1, false, disk);
      CHECK(alone.splits == 1 && below.splits == 1 && below.written > alone.written * 3 / 2);
      CHECK(below.rows == want);
      // With more memory the sort does not split, but it can still write rows while it gives them out.
      for (const uint64_t kib : {2700, 2900, 3000, 3700, 4500}) CHECK(OnDisk(sql, contexts, kib << 10, unsigned(kib), false, disk).rows == want);
    }
  }
}

// The context that shares out the rows in memory can stand still until the others have put out all of them. Then it must read those in the
// files, and not put out the rows again that are gone. Of a stream, only another stage of the query takes the rows meanwhile.
void TheOthersPutOutAllRows(const std::filesystem::path& disk) {
  const std::string from = " FROM (SELECT i + 0 AS i, i * 7919 % 100003 AS a FROM numbers) AS t";
  for (const auto& [sql, collect] : {std::pair("SELECT i, a" + from + " ORDER BY a", true), std::pair("SELECT i, a, lag(i) OVER (ORDER BY a) AS b" + from, false)}) {
    const auto want = InMemory(sql);
    for (const unsigned seed : {3, 7, 11, 15}) {
      const auto got = OnDisk(sql, 4, 3000 << 10, seed, collect, disk);
      CHECK(got.splits == 1 && got.rows == want);
    }
  }
}

// How many rows come decides what the sort writes. It knows that number for a table without a condition.
void ItWritesFewerRows(const std::filesystem::path& disk) {
  const auto sort = [](const std::string& where) {
    return "SELECT i, a, c FROM (SELECT i + 0 AS i, i * 7919 % 100003 AS a, i * 3 AS c FROM numbers" + where + ") AS t ORDER BY a";
  };
  const auto run = [&](const std::string& where, uint64_t kib) { return OnDisk(sort(where), 4, kib << 10, 1, false, disk); };
  const std::string unknown = " WHERE i >= 0";
  // From about 3,700 KiB on, all rows fit. With a little less, most of them stay in memory.
  const auto all = run("", 1200), some = run("", 3200), unsure = run(unknown, 3200);
  CHECK(!all.splits && some.splits == 1 && unsure.splits == 1);
  CHECK(some.written < all.written / 2 && some.written < unsure.written && unsure.written < all.written / 3 * 2);
  CHECK(all.rows.size() == 60'000 && some.rows == all.rows && unsure.rows == all.rows);
  // Here it also writes some of the rows that come later, and more than once.
  for (const auto& got : {run("", 2100), run(unknown, 2600)}) CHECK(got.written < all.written / 3 * 2 && got.rows == all.rows);
  // With much less memory it begins a split if it does not know that it is no use.
  const auto useless = run(unknown, 1200);
  CHECK(useless.splits == 1 && useless.rows == all.rows);
}

// Each pass divides a few new batches. If it looked at all those that the sort has, the time would grow with the square of their number.
void ManySmallBatches(const std::filesystem::path& disk) {
  const auto tiny = InBatchesOf(12, Numbers());
  const auto batches = tiny.batches().size();
  const auto run = [&](const Table& numbers, size_t divided, uint64_t kib) {
    return OnDisk("SELECT i, a, c FROM (SELECT i + 0 AS i, i * 7919 % 100003 AS a, i * 3 AS c FROM numbers) AS t ORDER BY a", 4, kib << 10, 1, false, disk, numbers, divided);
  };
  // So many small batches take more memory than the same rows in large ones.
  const auto large = run(Numbers(), 0, 3200), small = run(tiny, 0, 5000);
  CHECK(batches > 5000 && small.splits == 1 && small.added_up < 20 * batches);
  CHECK(small.rows == large.rows && small.rows.size() == 60'000);
  // It takes longer to divide such batches than to write all rows, so usually a sort does not do it. Here 500 rows have 12,000 bytes.
  const auto whole = run(tiny, 10'000, 5000);
  CHECK(!whole.splits && whole.written && whole.added_up < 20 * batches && whole.rows == large.rows);
  CHECK(run(Numbers(), 10'000, 3200).splits == 1 && !run(Numbers(), 14'000, 3200).splits);
}
}  // namespace

int main(int argc, char** argv) {
  const NobodyAsksTheSystem quiet;
  const Directory disk;
  if (argc == 3) return RandomSorts(disk.path, unsigned(std::stoul(argv[1])), unsigned(std::stoul(argv[2]))), 0;
  RUN(TheOthersPutOutAllRows(disk.path));
  RUN(RandomSorts(disk.path, 0, 60));
  RUN(TheRestGoesToDiskToo(disk.path));
  RUN(ItWritesFewerRows(disk.path));
  RUN(ManySmallBatches(disk.path));
}
