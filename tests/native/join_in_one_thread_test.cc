// SPDX-License-Identifier: MIT
// A thread that reads the large table of a join can join its rows itself and add them to its own sums, without a lock for each batch.
// Here the steps of the threads run in many orders, and what comes out is compared with a query that has one thread and goes the usual way.
#include <algorithm>
#include <filesystem>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "chosen_order.h"
#include "give_way.h"
#include "memory.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "small_stack.h"
#include "state_lock.h"
#include "test_platform.h"
#include "utf8.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr uint64_t kMemory = uint64_t{1} << 30;
constexpr int64_t kBatches = 120, kBatchRows = 50, kRows = kBatches * kBatchRows;

// `f` has the numbers from zero on in `v`. Its keys go from 0 to 6, or are missing. Its texts come from a file as numbers of a dictionary. `z` has the keys from 0 to 4, each once, and `twice` has
// some of them two times. A step takes one batch of `f`.
struct Tables {
  Tables() {
    const Session session(Runtime::Make({.cpu_threads = 1}));  // One thread makes one batch.
    const auto make = [&](const std::string& sql) { return session.Sql(sql).Collect(); };
    std::vector<Batch> batches;
    for (int64_t first = 0; first < kRows; first += kBatchRows) {
      const auto some = make("SELECT CASE WHEN range % 11 <> 5 THEN range % 7 END AS k, range AS v, range * 7 % 3 AS w, (range % 100)::DECIMAL(9, 2) / 4 AS d, CASE WHEN range % 13 > 0 THEN 'text ' || range % 5 END AS t FROM range(" +
                             std::to_string(first) + ", " + std::to_string(first + kBatchRows) + ")");
      batches.insert(batches.end(), some.batches().begin(), some.batches().end());
    }
    CHECK(batches.size() == kBatches);
    const auto schema = batches.front().schema();
    f.emplace(Table::FromBatches(schema, std::move(batches)));
    z.emplace(make("SELECT range AS id, range * 10 AS n, CASE WHEN range <> 3 THEN 'name ' || range END AS name FROM range(5)"));
    y.emplace(make("SELECT range AS id, range * 100 AS m FROM range(2)"));
    twice.emplace(make("SELECT range % 4 AS id, range AS n FROM range(6)"));
  }
  std::optional<Table> f, z, y, twice;
};
const Tables& Data() {
  static const Tables tables;
  return tables;
}

struct Fixture {
  explicit Fixture(size_t contexts, uint64_t seed = 0, uint64_t memory = kMemory)
      : made(ChosenOrder::Make({contexts, 1, 4 * memory})), order(*made.second), session(made.first, memory), step(ReadAheadSettings().step_rows.exchange(kBatchRows)) {
    order.Seed(seed);
    // In every second one most contexts come late, also after the others have read all rows.
    if (seed % 2) order.LetSomeWait(40);
    session.RegisterTable("f", *Data().f);
    session.RegisterTable("z", *Data().z);
    session.RegisterTable("y", *Data().y);
    session.RegisterTable("twice", *Data().twice);
#ifdef QUIXOTE_TEST_PARQUET
    EnableParquetSql(session);
#endif
  }
  ~Fixture() { ReadAheadSettings().step_rows = step; }

  // The only row, and how many rows each step has taken and made.
  std::pair<std::string, std::string> Run(const std::string& sql) {
    auto stream = session.Sql(sql).Stream({.profile = true});
    std::vector<std::string> rows;
    for (;;) {
      order.RunAll();
      if (!stream.WaitFor(std::chrono::milliseconds(0))) throw std::runtime_error("the query stands still");
      const auto batch = stream.Next();
      if (!batch) break;
      for (uint64_t row = 0; row < batch->num_rows(); ++row) rows.push_back(ShowRow(*batch, row));
    }
    order.RunAll();
    CHECK(rows.size() == 1);
    std::string counts;
    const auto profile = stream.profile();
    for (const auto& op : profile->operators) {
      if (op.probe_rows && !op.probe_ns) throw std::runtime_error("the profile has no time for the " + std::to_string(op.probe_rows) + " rows that a join looked at: " + sql);
      counts += op.name + " " + std::to_string(op.rows_in) + " " + std::to_string(op.probe_rows) + " -> " + std::to_string(op.rows_out) + "; ";
    }
    return {rows.front(), counts};
  }
  const std::pair<std::shared_ptr<Runtime>, ChosenOrder*> made;
  ChosenOrder& order;
  Session session;
  const uint64_t step;
};

void ForEachOrder(const std::string& what, const std::function<void(size_t contexts, uint64_t seed)>& test, uint64_t seeds = 4) {
  for (const size_t contexts : {2, 5})
    for (uint64_t seed = 0; seed < seeds; ++seed) try {
      test(contexts, seed);
    } catch (const std::exception& error) {
      throw std::runtime_error(what + ", " + std::to_string(contexts) + " contexts, seed " + std::to_string(seed) + ": " + error.what());
    }
}

struct Statement {
  std::string sql;
  std::optional<bool> few_locks;  // or the usual way, or it ends early
};
// The last digits of a deviation depend on which thread has which rows.
const std::string kSums = "count(*), count(v), sum(v), min(v), max(v), avg(v), sum(d), round(stddev_pop(w), 9), count(t), min(t), max(t), sum(length(t))";
std::vector<Statement> Statements(const std::string& f) {
  return {
      {"SELECT " + kSums + ", sum(n), min(name), count(name) FROM " + f + " JOIN z ON k = z.id", true},
      {"SELECT " + kSums + ", sum(n), max(name), count(z.id) FROM " + f + " LEFT JOIN z ON k = z.id", true},
      {"SELECT " + kSums + " FROM " + f + " WHERE EXISTS (SELECT 1 FROM z WHERE z.id = k AND n > 10)", true},
      {"SELECT " + kSums + " FROM " + f + " WHERE NOT EXISTS (SELECT 1 FROM z WHERE z.id = k)", true},
      // A condition on both sides of a LEFT JOIN stays above it.
      {"SELECT " + kSums + ", sum(n) FROM " + f + " LEFT JOIN z ON k = z.id WHERE coalesce(n, v) % 3 = 1", true},
      {"SELECT " + kSums + ", sum(n), count(name) FROM " + f + " JOIN z ON k = z.id WHERE v % 90 = 7", true},
      {"SELECT " + kSums + ", sum(n) FROM " + f + " JOIN z ON k = z.id WHERE v < 0", true},
      // Several joins, and one whose first step is another join.
      {"SELECT " + kSums + ", sum(n), sum(m) FROM " + f + " JOIN z ON k = z.id LEFT JOIN y ON w = y.id", true},
      {"SELECT " + kSums + ", sum(n), sum(m) FROM " + f + " LEFT JOIN y ON w = y.id LEFT JOIN z ON k = z.id", true},
      // More rows come out than go in, or all build rows are needed, or the order.
      {"SELECT " + kSums + ", sum(n) FROM " + f + " JOIN twice ON k = twice.id", false},
      {"SELECT " + kSums + ", sum(n) FROM " + f + " LEFT JOIN twice ON k = twice.id", false},
      {"SELECT count(*), count(v), sum(v), sum(n) FROM " + f + " FULL JOIN z ON k = z.id AND v >= 0", false},
      {"SELECT " + kSums + ", sum(n) FROM " + f + " LEFT JOIN z ON k = z.id AND v % 50 >= n", false},
      {"SELECT " + kSums + ", sum(n) FROM " + f + " LEFT JOIN z ON k = z.id AND (v + n) % 4 = 1", false},
      // Groups have states that several contexts share.
      {"SELECT count(*), sum(c), max(s) FROM (SELECT n, count(*) AS c, sum(v) AS s FROM " + f + " JOIN z ON k = z.id GROUP BY n) AS g", false},
      {"SELECT count(*), sum(n), sum(w) FROM (SELECT DISTINCT n, w FROM " + f + " JOIN z ON k = z.id) AS g", false},
      {"SELECT " + kSums + ", sum(n), sum(m) FROM " + f + " JOIN z ON k = z.id LEFT JOIN (SELECT id, n AS m FROM twice) AS t ON w = t.id", false},
      // After a join any of the rows that tie can win, so here none do.
      {"SELECT count(*), arg_min(v, v * 7919 % 6007), arg_max(n, v * 7919 % 6007) FROM " + f + " JOIN z ON k = z.id", false},
      {"SELECT count(DISTINCT v), sum(DISTINCT n) FROM " + f + " JOIN z ON k = z.id", false},
      {"SELECT count(*), median(v) FROM " + f + " JOIN z ON k = z.id", false},
      {"SELECT count(*) FROM (SELECT v FROM " + f + " JOIN z ON k = z.id LIMIT 100) AS q", {}},
      // An empty build side.
      {"SELECT " + kSums + ", sum(n) FROM " + f + " JOIN (SELECT * FROM z WHERE n > 1000) AS z ON k = z.id", {}},
      {"SELECT " + kSums + ", sum(n) FROM " + f + " LEFT JOIN (SELECT * FROM z WHERE n > 1000) AS z ON k = z.id", false},
  };
}

void TheSameRowsInAnyOrder() {
  for (const auto& [sql, few_locks] : Statements("f")) {
    const auto expected = Fixture(1).Run(sql);
    ForEachOrder(sql, [&](size_t contexts, uint64_t seed) {
      auto got = Fixture(contexts, seed).Run(sql);
      if (!few_locks) got.second = expected.second;  // The steps before the one that ends it can have read more or less by then.
      if (got != expected) std::cerr << got.first << " (" << got.second << ")\nand not\n" << expected.first << " (" << expected.second << ")\n";
      CHECK(got == expected);
    });
  }
  // 6,000 numbers without those with a remainder of 5 by 11, and with one of 0 to 4 by 7: counted by hand for the first 77, which repeat.
  int64_t rows = 0, sum = 0;
  for (int64_t v = 0; v < kRows; ++v)
    if (v % 11 != 5 && v % 7 < 5) ++rows, sum += v;
  CHECK(Fixture(3).Run("SELECT count(*), sum(v) FROM f JOIN z ON k = z.id").first == std::to_string(rows) + " | " + std::to_string(sum));
}

// The usual way locks the scan, the join and the aggregate for each batch.
void FewLocks(const std::string& from, bool file = false) {
  for (const auto& [sql, few_locks] : Statements(from)) {
    // A filter over a file reads the columns one after the other, and each read sends its context through all stages.
    if (!few_locks || (file && sql.find("WHERE v") != std::string::npos)) continue;
    Fixture f(4, 1);
    f.Run(sql);
    std::atomic<uint64_t> locks{0};
    state_locks = &locks;
    f.Run(sql);
    state_locks = nullptr;
    if ((locks < 200) != *few_locks) throw std::runtime_error(sql + ": " + std::to_string(locks) + " locks for " + std::to_string(kBatches) + " batches");
  }
}

// Each step that takes rows calls the next one, and a thread can have a small stack. So more than 32 steps in a row go the usual way. Here each
// join has two of them, because a stage takes the columns that are still needed.
void ManyJoinsInARow() {
  for (const auto& [joins, few_locks] : {std::pair{15, true}, std::pair{17, false}, std::pair{120, false}}) {
    std::string sql = "SELECT count(*), sum(v)", from = " FROM f";
    for (int i = 0; i < joins; ++i) {
      const auto a = "a" + std::to_string(i);
      sql += ", sum(" + a + ".m)";
      from += " LEFT JOIN (SELECT id::INTEGER AS id, m FROM y) AS " + a + " ON w = " + a + ".id";
    }
    Fixture f(4, 1);
    std::atomic<uint64_t> locks{0};
    state_locks = &locks;
    const auto row = f.Run(sql + from).first;
    state_locks = nullptr;
    // 2,000 of the 6,000 rows have the partner with 100, and 2,000 that with 0.
    std::string expected = "6000 | 17997000";
    for (int i = 0; i < joins; ++i) expected += " | 200000";
    CHECK(row == expected);
    if ((locks < 8000) != few_locks) throw std::runtime_error(std::to_string(joins) + " joins: " + std::to_string(locks) + " locks");
    // Here there is room to plan the query, but the threads that run it have a quarter of the stack that macOS gives them. It still has to
    // give an answer, and no error.
    auto stream = f.session.Sql(sql + from).Stream();
    const auto next = [&] {
      OnSmallStack([&] { f.order.RunAll(); }, kSmallStack / 4);
      CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
      return stream.Next();
    };
    const auto batch = next();
    CHECK(batch && ShowRow(*batch, 0) == expected && !next());
    f.order.RunAll();
  }
}

// Some rows have no partner, so the join copies the others. Their texts do not fit into the memory of a context at once. Only with 64 MiB for
// each context do tables go this way, so the texts have to be that long.
void LongTexts() {
  const auto keys = Session(Runtime::Make({.cpu_threads = 1})).Sql("SELECT range % 7 AS k, '' AS s FROM range(50)").Collect();
  const std::string text(600'000, 'x');
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  const std::vector<Column> columns{Columns(keys.batches().front())[0], MakeStrings(budget, 50, 4, [&](size_t row) { return StringValue(std::string_view(text).substr(row)); })};
  Fixture f(2, 1, 2 * (uint64_t{64} << 20));
  f.session.RegisterTable("long", Table::FromBatches(keys.schema(), std::vector<Batch>(2, MakeBatch(budget, keys.schema(), 50, columns))));
  // Of 50 rows, 36 have a key from 0 to 4. The sum of these rows is 854, and the last is 49.
  CHECK(f.Run("SELECT count(*), sum(length(s)), min(length(s)) FROM long JOIN z ON k = z.id").first == "72 | " + std::to_string(2 * (36 * 600'000 - 854)) + " | 599951");
}

// Threads that run at the same time, for the thread sanitizer.
void RealThreads(const std::string& from) {
  const auto step = ReadAheadSettings().step_rows.exchange(kBatchRows);
  const auto runtime = MakeTestRuntime({4, 2, 4 * kMemory});
  Session session(runtime, kMemory);
  session.RegisterTable("f", *Data().f);
  session.RegisterTable("z", *Data().z);
  session.RegisterTable("y", *Data().y);
  session.RegisterTable("twice", *Data().twice);
#ifdef QUIXOTE_TEST_PARQUET
  EnableParquetSql(session);
#endif
  for (const auto& [sql, few_locks] : Statements(from)) {
    const auto expected = Fixture(1).Run(sql).first;
    for (int i = 0; i < 5; ++i) {
      const auto result = session.Sql(sql).Collect();
      CHECK(result.num_rows() == 1 && ShowRow(result.batches().front(), 0) == expected);
    }
  }
  ReadAheadSettings().step_rows = step;
}

// One context fails in the sum. Until the runtime hears of that, all others go on as far as they can. The query must not end with the
// rows that they have.
void AnErrorIsNotTheEnd() {
  for (const std::string row : {"1", "2507", "5998"})
    ForEachOrder("an error in row " + row, [&](size_t contexts, uint64_t seed) {
      Fixture f(contexts, seed);
      const auto query = f.session.Sql("SELECT sum(CAST(CASE WHEN v = " + row + " THEN 1000 ELSE n END AS TINYINT)) AS s FROM f LEFT JOIN z ON k = z.id");
      const auto output = std::make_shared<OutputState>();
      const auto plan = PrepareQuery(QueryAccess::Data(query), output, false, contexts, kMemory);
      size_t failed = 0;
      bool ended = false;
      const GiveWayAtOnce others;
      const auto running = RuntimeAccess::Start(f.session, [&, invoke = plan.invoke](QueryState& state, size_t index) mutable {
        try {
          return invoke(state, index);
        } catch (const EngineError&) {
          ++failed;
          f.order.RunOthers();
          std::lock_guard lock(output->mutex);
          ended = output->finished || output->batch;
          throw;
        }
      }, kMemory, [output] { output->Fail(); }, contexts);
      std::string message;
      try { f.order.RunToEnd(*running); } catch (const EngineError& error) { message = error.what(); }
      CHECK(failed == 1 && message.find("TINYINT") != std::string::npos && !ended);
    }, 10);
}

// The caller takes the row only when all threads sleep. Nobody may sleep beside work then.
void NobodySleepsBesideWork() {
  for (const auto& [sql, few_locks] : Statements("f"))
    ForEachOrder(sql, [&](size_t contexts, uint64_t seed) {
      Fixture f(contexts, seed);
      CHECK(f.order.RunForASlowCaller(f.session, f.session.Sql(sql), kMemory) == 1);
    }, 2);
}

// The first batches come through the channel, and the others directly. All of them have to be in the sum.
void BothWaysInOneQuery(const std::string& from) {
  for (const auto& [sql, few_locks] : Statements(from)) {
    if (!few_locks || !*few_locks) continue;
    const auto expected = Fixture(1).Run(sql);
    for (const int batches : {1, 6, 40})
      ForEachOrder(sql, [&](size_t contexts, uint64_t seed) {
        batches_for_channel = batches;
        CHECK(Fixture(contexts, seed).Run(sql) == expected);
        // One of the queries has a condition that no row passes, so nothing is handed on.
        CHECK(batches_for_channel.exchange(0) == 0 || sql.ends_with("v < 0"));
      }, 2);
  }
}

// Somebody cancels while there are still rows to read. Then no context reads any more, and the session is as good as before.
void AnEarlyEnd() {
  const auto sql = Statements("f").front().sql;
  const auto expected = Fixture(1).Run(sql).first;
  ForEachOrder("an early end", [&](size_t contexts, uint64_t seed) {
    Fixture f(contexts, seed);
    bool over = false, cancelled = false;
    size_t steps = 0;
    {
      const GiveWayAtOnce others;
      auto stream = f.session.Sql(sql).Stream();
      f.order.RunSteps(1 + seed % 4);  // A context can read 16 of the 120 batches before it gives way.
      over = stream.WaitFor(std::chrono::milliseconds(0));
      QueryAccess::CancelHandle(stream)();
      steps = f.order.RunSteps(SIZE_MAX);
      try { stream.Next(); } catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
    }
    CHECK(!over && cancelled && steps <= 2 * contexts);
    CHECK(f.Run(sql).first == expected);
  }, 12);
}

// With less memory for each context, batches go the usual way.
void LittleMemory(const std::string& from, std::initializer_list<uint64_t> limits) {
  for (const auto& [sql, few_locks] : Statements(from)) {
    const auto expected = Fixture(1).Run(sql).first;
    for (const auto mib : limits) CHECK(Fixture(4, 1, mib << 20).Run(sql).first == expected);
  }
}

#ifdef QUIXOTE_TEST_PARQUET
void RowsOfAFile() {
  const auto directory = MakeTestDirectory("quixote-join-in-one-thread");
  const auto small = (directory / "small.parquet").string(), large = (directory / "large.parquet").string();
  {
    Session session(Runtime::Make({.cpu_threads = 1}));
    WriteParquet(session.FromTable(*Data().f), small, {.row_group_rows = 500, .page_rows = 100});
    WriteParquet(session.FromTable(*Data().f), large, {.row_group_rows = 3000, .page_rows = kBatchRows});
  }
  for (const auto& [sql, few_locks] : Statements("'" + small + "' AS f")) {
    const auto expected = Fixture(1).Run(sql).first;
    ForEachOrder(sql, [&](size_t contexts, uint64_t seed) { CHECK(Fixture(contexts, seed).Run(sql).first == expected); }, 2);
  }
  RealThreads("'" + small + "' AS f");
  FewLocks("'" + large + "' AS f", true);
  LittleMemory("'" + large + "' AS f", {3, 12});
  BothWaysInOneQuery("'" + small + "' AS f");
  CHECK(std::filesystem::remove(small) && std::filesystem::remove(large) && std::filesystem::remove(directory));
}
#endif
}  // namespace

int main() try {
  RUN(TheSameRowsInAnyOrder());
  RUN(FewLocks("f"));
  RUN(BothWaysInOneQuery("f"));
  RUN(LongTexts());
  RUN(ManyJoinsInARow());
  RUN(RealThreads("f"));
  RUN(AnErrorIsNotTheEnd());
  RUN(NobodySleepsBesideWork());
  RUN(AnEarlyEnd());
  RUN(LittleMemory("f", {24, 96}));
#ifdef QUIXOTE_TEST_PARQUET
  RUN(RowsOfAFile());
#endif
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
