// SPDX-License-Identifier: MIT
// The same rows give the same answer however a table divides them into batches. A step takes several small batches of a
// table at once, binds them to the query without a lock and only with the columns that the query names, so this goes
// through every kind of aggregate, also those that depend on the place of a row, with batches of odd sizes and empty ones.
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <memory>
#include <numeric>
#include <stdexcept>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "pipeline.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-table-batches");
};

// A long text, a list and a struct are columns that few queries name.
const std::string kRows = R"(
  SELECT i, CAST(CASE WHEN i % 11 <> 4 THEN i * 7919 % 13 END AS INTEGER) AS k, CASE WHEN i % 17 <> 3 THEN 'key ' || i * 31 % 19 END AS s,
    i * 7919 % 2003 AS many, CASE WHEN i % 7 <> 2 THEN i * 271 % 1009 - 500 END AS v, CASE WHEN i % 5 <> 1 THEN (i * 37 % 801 - 400) / 4.0 END AS f,
    CAST((i * 13 % 9001) / 100.0 AS DECIMAL(12, 2)) AS price, CAST((i % 11) / 100.0 AS DECIMAL(12, 2)) AS less, i % 3 = 0 AS yes,
    repeat('unread ', CAST(i % 4 AS INTEGER)) AS long, CASE WHEN i % 6 > 0 THEN [i, NULL, i + 1] END AS l, {'a': i, 'b': 'x' || i % 5} AS r,
    CASE WHEN i = 6111 THEN 'none' ELSE '7' END AS digits FROM range(12000) t(i))";

const std::vector<std::string> kQueries{
    "SELECT count(*) AS n FROM t",
    "SELECT sum(v) AS a, avg(v) AS b, min(v) AS c, max(v) AS d, count(v) AS e, count(*) AS n FROM t",
    "SELECT sum(f) AS a, avg(f) AS b, min(f) AS c, max(f) AS d, round(stddev_samp(f), 6) AS e, median(f) AS m FROM t",
    "SELECT sum(price) AS a, sum(price * (1 - less)) AS b, avg(price) AS c FROM t",
    "SELECT sum(price * less) AS a FROM t WHERE i % 7 < 3 AND price < 50",
    // Many rows tie. The one that stands first in the table counts, and the last one for last(). A stage that makes texts
    // or pairs takes one batch in each step today.
    "SELECT first(i ORDER BY k) AS a, last(i ORDER BY k) AS b, arg_max(i, v) AS c, arg_min(i, f) AS d FROM t",
    "SELECT k, arg_max(i, v % 3) AS a, arg_min(i, yes) AS b, last(i ORDER BY v % 3) AS c, first(i ORDER BY yes) AS d FROM t GROUP BY k",
    "SELECT arg_max(i, v % 3) AS a, last(i ORDER BY yes) AS b FROM t WHERE i % 3 <> 1",
    "SELECT first(i ORDER BY k) AS a, last(i ORDER BY k) AS b, arg_max(i, v) AS c, arg_min(i, f) AS d, min(s) AS e, max(s) AS g, bool_or(yes) AS y FROM t WHERE v IS NOT NULL",
    "SELECT first(i ORDER BY yes) AS a, last(i ORDER BY yes) AS b, arg_max(i, s) AS c, arg_min(i, s) AS d FROM t",
    "SELECT count(DISTINCT k) AS a, count(DISTINCT s) AS b, sum(DISTINCT v) AS c, count(DISTINCT many) AS d FROM t",
    "SELECT sum(i) AS a, count(*) AS n FROM t WHERE i > 100000",
    "SELECT list(v ORDER BY i) AS a, string_agg(s, ',' ORDER BY i) AS b FROM t WHERE i % 97 = 5",
    "SELECT sum(len(l)) AS a, count(l) AS b, sum(r.a) AS c FROM t",
    "SELECT k, count(*) AS n, sum(v) AS a, avg(f) AS b, first(i ORDER BY yes) AS c, last(i ORDER BY s) AS d, arg_max(i, s) AS e FROM t GROUP BY k",
    "SELECT s, sum(price) AS a, min(v) AS b, max(s) AS c, count(DISTINCT k) AS d FROM t GROUP BY s",
    "SELECT k, s, count(*) AS n, sum(v) AS a, last(i ORDER BY yes) AS b FROM t WHERE f > -50 GROUP BY k, s",
    "SELECT many, count(*) AS n FROM t GROUP BY many",
    "SELECT many, sum(v) AS a, arg_min(i, yes) AS b, median(f) AS c FROM t GROUP BY many",
    "SELECT r, count(*) AS n FROM t WHERE i < 2000 GROUP BY r",
    "SELECT DISTINCT k, yes FROM t",
    "SELECT k, sum(v) AS a FROM t GROUP BY k ORDER BY a DESC, k LIMIT 3",
    "SELECT many, count(*) AS n FROM t GROUP BY many ORDER BY many LIMIT 20",
    "SELECT i, s, l FROM t WHERE i % 101 = 7",
    "SELECT i, f FROM t ORDER BY f DESC, i LIMIT 50",
    "SELECT a.k, count(*) AS n, sum(b.v) AS c FROM t a JOIN t b ON a.i = b.many WHERE a.i < 2000 GROUP BY a.k",
};

// Cuts the largest batch into batches of 0, 1, 2, 5 ... rows. The others stay as they are, and so does the order.
Table Uneven(const Table& table) {
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const auto large = std::ranges::max_element(table.batches(), {}, [](const Batch& batch) { return batch.num_rows(); });
  std::vector<uint64_t> sizes{0};
  sizes.insert(sizes.end(), 40, 1);
  sizes.insert(sizes.end(), {2, 5, 0, 211, 0, 0, 1000, 64, 1500, 0});
  const auto small = std::accumulate(sizes.begin(), sizes.end(), uint64_t{0});
  if (small >= large->num_rows()) throw std::runtime_error("the largest batch has only " + std::to_string(large->num_rows()) + " rows");
  sizes.insert(sizes.end(), {large->num_rows() - small, 0});
  std::vector<Batch> batches(table.batches().begin(), large);
  uint64_t at = 0;
  for (const auto rows : sizes) {
    std::vector<Column> columns(Columns(*large).begin(), Columns(*large).end());
    for (auto& column : columns) column.offset += at;
    batches.push_back(MakeBatch(budget, table.schema(), rows, columns));
    at += rows;
  }
  batches.insert(batches.end(), large + 1, table.batches().end());
  return Table::FromBatches(table.schema(), std::move(batches));
}

// How many rows a step takes: several small batches, or with fewer rows than a batch only a part of it, so that threads
// share the batch.
struct Steps {
  explicit Steps(uint64_t rows) { ReadAheadSettings().step_rows = rows; }
  ~Steps() { ReadAheadSettings().step_rows = before; }
  const uint64_t before = ReadAheadSettings().step_rows;
};

class Answers {
 public:
  Answers() : rows_(main_.Sql(kRows).Collect()) {
    main_.RegisterTable("t", rows_);
    for (const auto& sql : kQueries) want_.push_back(main_.Sql(sql).Collect());
  }

  void Compare(const std::string& name, const Table& table, RuntimeOptions options, uint64_t limit) {
    if (table.num_rows() != rows_.num_rows()) throw std::runtime_error(name + " has other rows");
    const auto runtime = MakeTestRuntime(options);
    {
      Session session(runtime, limit);
      session.RegisterTable("t", table);
      const auto registered = runtime->stats().imported_logical_bytes;
      for (size_t q = 0; q < kQueries.size(); ++q) {
        const auto& sql = kQueries[q];
        Session check(runtime_, 512 << 20);
        check.RegisterTable("want", want_[q]);
        check.RegisterTable("got", session.Sql(sql).Collect());
        const auto other = check.Sql("SELECT (SELECT count(*) FROM (SELECT * FROM got EXCEPT ALL SELECT * FROM want) a) + "
                                     "(SELECT count(*) FROM (SELECT * FROM want EXCEPT ALL SELECT * FROM got) b) AS n").Collect();
        if (Values(other)[0] != 0) throw std::runtime_error("another answer with " + name + " and " + std::to_string(options.cpu_threads) + " threads\n" + sql);
        if (runtime->stats().imported_logical_bytes != registered || runtime->stats().working_live_bytes)
          throw std::runtime_error("something of the table is left with " + name + "\n" + sql);
      }
    }
  }

  // An error in a late batch of a step ends the query and leaves nothing behind.
  void CompareErrors(const std::string& name, const Table& table, RuntimeOptions options) {
    const auto runtime = MakeTestRuntime(options);
    Session session(runtime, 256 << 20);
    session.RegisterTable("t", table);
    const auto registered = runtime->stats().imported_logical_bytes;
    // The one row without digits stands in the middle of a batch, and of the batches that one step takes.
    const std::string number = "CAST(digits AS INTEGER)";
    for (const auto& sql : {"SELECT sum(" + number + ") AS a FROM t", "SELECT k, sum(" + number + ") AS a FROM t GROUP BY k",
                            "SELECT count(*) AS n FROM t WHERE " + number + " = 7", "SELECT " + number + " AS a, count(*) AS n FROM t GROUP BY a"}) {
      std::string error;
      try { (void)session.Sql(sql).Collect(); }
      catch (const EngineError& e) { error = e.what(); }
      if (error.find("cannot be converted to int32") == error.npos) throw std::runtime_error("no error, or another one (" + error + ") with " + name + "\n" + sql);
      if (runtime->stats().imported_logical_bytes != registered || runtime->stats().working_live_bytes)
        throw std::runtime_error("something is left after an error with " + name + "\n" + sql);
    }
    if (Values(session.Sql("SELECT count(*) AS n FROM t").Collect())[0] != static_cast<int64_t>(rows_.num_rows()))
      throw std::runtime_error("another answer after an error with " + name);
  }

  const Table& rows() const { return rows_; }

 private:
  const std::shared_ptr<Runtime> runtime_ = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  Session main_{runtime_, 512 << 20};
  const Table rows_;
  std::vector<Table> want_;
};

// With a low limit, contexts that gather groups or distinct values bind the batches of a table one after another, under
// the lock of the stage. Otherwise more of them gather at the same time, and a query that has just enough memory fails.
void CompareWaysToBind(const Table& table, size_t threads) {
  constexpr uint64_t kLimit = 64 << 20;
  const auto runtime = MakeTestRuntime({threads, 1, uint64_t{1} << 30});
  Session session(runtime, kLimit);
  session.RegisterTable("t", table);
  auto& settings = ReadAheadSettings();
  const auto before = settings.query_bytes.load();
  std::atomic<uint64_t> bound{0};
  settings.bound_by_steps = &bound;
  const uint64_t all = table.batches().size();
  for (const bool plenty : {true, false}) {
    settings.query_bytes = kLimit / threads + (plenty ? 0 : 1);
    const auto expect = [&](const char* sql, uint64_t want) {
      bound = 0;
      (void)session.Sql(sql).Collect();
      if (bound != want)
        throw std::runtime_error("steps bound " + std::to_string(bound) + " batches and not " + std::to_string(want) + " with " + (plenty ? "plenty of memory" : "a low limit") +
                                 " and " + std::to_string(threads) + " threads\n" + sql);
    };
    expect("SELECT k, sum(v) AS a FROM t GROUP BY k", plenty ? all : 0);
    expect("SELECT count(DISTINCT v) AS n FROM t", plenty ? all : 0);
    expect("SELECT sum(v) AS a FROM t", all);
  }
  settings.bound_by_steps = nullptr;
  settings.query_bytes = before;
}
}  // namespace

int main() {
  try {
    ReadAheadSettings().query_bytes = 1 << 20;  // Groupings take several batches for one step, too.
    Answers answers;
    const auto uneven = Uneven(answers.rows()), thousands = InBatchesOf(1000, answers.rows(), 1);
    for (const size_t threads : {1, 8}) {
      const RuntimeOptions options{threads, 1, uint64_t{1} << 30};
      const Steps large(3500);
      answers.Compare("batches of 97 rows", InBatchesOf(97, answers.rows()), options, 256 << 20);
      answers.Compare("batches of 1,000 rows", thousands, options, 256 << 20);
      answers.Compare("uneven batches", uneven, options, 256 << 20);
      answers.CompareErrors("batches of 97 rows", InBatchesOf(97, answers.rows()), options);
      const Steps small(300);
      answers.Compare("uneven batches and steps of 300 rows", uneven, options, 256 << 20);
    }
    for (const size_t threads : {1, 8}) CompareWaysToBind(thousands, threads);
    const Directory folder;
    for (const size_t threads : {1, 4})
      answers.Compare("batches of 1,000 rows and a spill directory", thousands, {threads, 1, uint64_t{1} << 30, folder.path}, 64 << 20);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
