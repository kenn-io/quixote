// SPDX-License-Identifier: MIT
// A stage that only filters a table in memory, or takes columns of it, takes its rows without a lock. It puts small batches, such as the
// few rows that a filter leaves of each, together before it hands them on. Here the steps run in many orders, and the batches have all sizes.
#include <algorithm>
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
#include "scan.h"
#include "show_row.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
// Less than 64 MiB for each context, and a stage hands its batches on as they are.
constexpr uint64_t kMemory = uint64_t{1} << 30;

// The rows that a step takes.
struct StepRows {
  explicit StepRows(uint64_t rows) : before(ReadAheadSettings().step_rows.exchange(rows)) {}
  ~StepRows() { ReadAheadSettings().step_rows = before; }
  const uint64_t before;
};

// Batches of these sizes, with `k` from zero on and a text that is missing in some rows.
Table Numbered(const std::vector<int64_t>& sizes) {
  const Session session(Runtime::Make({.cpu_threads = 1}));  // One thread makes one batch.
  const auto rows = [&](int64_t begin, int64_t end) {
    return session.Sql("SELECT range AS k, CASE WHEN range % 7 <> 2 THEN 'text ' || range % 5 END AS s FROM range(" + std::to_string(begin) + ", " + std::to_string(end) + ")").Collect();
  };
  const auto one = rows(0, 1);
  const auto empty = MakeBatch(std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20), one.schema(), 0, Columns(one.batches().front()));
  std::vector<Batch> batches;
  int64_t first = 0;
  for (const auto size : sizes) {
    const auto some = rows(first, first + size);
    CHECK(some.batches().size() <= 1);
    if (size) batches.insert(batches.end(), some.batches().begin(), some.batches().end());
    else batches.push_back(empty);
    first += size;
  }
  return Table::FromBatches(one.schema(), std::move(batches));
}

struct Fixture {
  Fixture(size_t contexts, uint64_t seed, const Table& table, uint64_t memory = kMemory)
      : made(ChosenOrder::Make({contexts, 1, 4 * memory})), order(*made.second), session(made.first, memory) {
    order.Seed(seed);
    session.RegisterTable("t", table);
    session.RegisterTable("z", Session(MakeTestRuntime()).Sql("SELECT range AS id, range * 10 AS n FROM range(5)").Collect());
  }
  // The rows in the order of their text, and how many batches came to the join. Only a query that does not care for the order of its
  // rows puts batches together, so the queries here end with a grouping.
  std::pair<std::vector<std::string>, uint64_t> Run(const std::string& sql) {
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
    std::ranges::sort(rows);
    uint64_t batches = 0;
    const auto& profile = stream.profile();
    for (const auto& op : profile->operators) if (op.name == "HashJoin") batches = op.batches_in;
    return {std::move(rows), batches};
  }
  const std::pair<std::shared_ptr<Runtime>, ChosenOrder*> made;
  ChosenOrder& order;
  Session session;
};

void ForEachOrder(const std::string& what, const std::function<void(size_t contexts, uint64_t seed)>& test, uint64_t seeds = 4) {
  for (const size_t contexts : {2, 5})
    for (uint64_t seed = 0; seed < seeds; ++seed) try {
      test(contexts, seed);
    } catch (const std::exception& error) {
      throw std::runtime_error(what + ", " + std::to_string(contexts) + " contexts, seed " + std::to_string(seed) + ": " + error.what());
    }
}

void EachRowOnce() {
  const auto table = Numbered({0, 1, 3, 250, 0, 0, 2500, 40, 40, 40, 1, 0});
  struct Filter { std::string sql; std::function<bool(int64_t)> keeps; };
  for (const uint64_t step : {100, 4000})
    for (const auto& [sql, keeps] : std::vector<Filter>{{"", [](int64_t) { return true; }}, {"k % 50 = 3", [](int64_t k) { return k % 50 == 3; }}, {"k < 0", [](int64_t) { return false; }},
             {"k >= 0", [](int64_t) { return true; }}, {"k BETWEEN 200 AND 2700", [](int64_t k) { return k >= 200 && k <= 2700; }},
             {"k >= (SELECT max(id) FROM z)", [](int64_t k) { return k >= 4; }}}) {
      std::vector<std::string> wanted;
      for (int64_t k = 0; k < 2875; ++k)
        if (keeps(k)) wanted.push_back(std::to_string(k) + " | " + (k % 7 == 2 ? "NULL" : "'text " + std::to_string(k % 5) + "'") + " | " + std::to_string(k % 5 * 10) + " | 1");
      std::ranges::sort(wanted);
      ForEachOrder(sql, [&](size_t contexts, uint64_t seed) {
        const StepRows rows(step);
        Fixture f(contexts, seed, table);
        const auto got = f.Run("SELECT k, s, n, count(*) FROM t JOIN z ON k % 5 = id" + (sql.empty() ? "" : " WHERE " + sql) + " GROUP BY ALL").first;
        if (got != wanted) std::cerr << got.size() << " rows, and not " << wanted.size() << ": " << (got.empty() ? "" : got.front()) << "\n";
        CHECK(got == wanted);
      }, 2);
    }
}

void FewRowsGoOnTogether() {
  const auto table = Numbered(std::vector<int64_t>(60, 100));
  for (const std::string columns : {"k, n", "k, s, n"})
    ForEachOrder(columns, [&](size_t contexts, uint64_t seed) {
      const StepRows rows(100);
      Fixture f(contexts, seed, table);
      const auto [got, batches] = f.Run("SELECT " + columns + ", count(*) FROM t JOIN z ON k % 5 = id WHERE k % 50 < 1 GROUP BY ALL");
      CHECK(got.size() == 120);
      // Each context hands on one batch first, then two together, then four.
      CHECK(batches < 30);
    });
  // The table has small batches itself.
  ForEachOrder("no condition", [&](size_t contexts, uint64_t seed) {
    const StepRows rows(100);
    Fixture f(contexts, seed, table);
    const auto [got, batches] = f.Run("SELECT k, n, count(*) FROM t JOIN z ON k % 5 = id GROUP BY ALL");
    CHECK(got.size() == 6000 && batches < 30);
  });
}

// One context fails. Until the runtime hears of that, all others go on, as far as they can. The filter must not end then, or the
// grouping would give a result without the rows of that context.
void AnErrorIsNotTheEnd() {
  const auto table = Numbered(std::vector<int64_t>(8, 50));
  for (const std::string row : {"1", "207", "399"})
    ForEachOrder("an error in row " + row, [&](size_t contexts, uint64_t seed) {
      const StepRows rows(50);
      Fixture f(contexts, seed, table);
      // A condition that can fail stays where it is written, so here it is below the join. The table has more rows than the other one,
      // or the join would read it first, in the order of its rows.
      const auto query = f.session.Sql("SELECT n, count(*) FROM (SELECT k FROM t WHERE CAST(CASE WHEN k = " + row + " THEN 100000 ELSE k END AS SMALLINT) % 2 = 1) AS t JOIN z ON k % 5 = id GROUP BY n");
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
      CHECK(failed == 1 && message.find("overflow") != std::string::npos && !ended);
    }, 10);
}

// The caller takes rows only when all threads sleep. Nobody may sleep beside work then, and no row may be lost on the way.
void ASlowCaller() {
  const auto table = Numbered(std::vector<int64_t>(40, 100));
  for (const auto& [filter, count] : std::vector<std::pair<std::string, uint64_t>>{{" WHERE k % 50 < 2", 160}, {" WHERE k % 2 = 0", 2000}, {" WHERE k >= 0", 4000}, {"", 4000}})
    ForEachOrder(filter, [&](size_t contexts, uint64_t seed) {
      const StepRows rows(100);
      Fixture f(contexts, seed, table);
      CHECK(f.order.RunForASlowCaller(f.session, f.session.Sql("SELECT k, n, count(*) FROM t JOIN z ON k % 5 = id" + filter + " GROUP BY ALL"), kMemory) == count);
    });
}

void AnEarlyEnd() {
  const auto table = Numbered(std::vector<int64_t>(40, 100));
  for (const auto& [filter, count] : std::vector<std::pair<std::string, uint64_t>>{{" WHERE k % 50 < 2", 160}, {"", 4000}}) {
    const auto sql = "SELECT k, n, count(*) FROM t JOIN z ON k % 5 = id" + filter + " GROUP BY ALL";
    ForEachOrder("an early end" + filter, [&](size_t contexts, uint64_t seed) {
      const StepRows rows(100);
      Fixture f(contexts, seed, table);
      CHECK(f.Run(sql + " LIMIT 3").first.size() == 3);
      {
        const auto stream = f.session.Sql(sql).Stream();
        f.order.RunSteps(3 + 2 * seed);
        QueryAccess::CancelHandle(stream)();
        f.order.RunAll();
      }
      CHECK(f.Run(sql).first.size() == count);
    });
  }
}

// The texts that pass in one step would take more than the memory of the query. So the stage takes one batch after the other here.
void LongTexts() {
  const auto two = Numbered({2});
  const std::string text(6'000'000, 'x');
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
  const std::vector<Column> columns = {Columns(two.batches().front())[0], MakeStrings(budget, 2, 4, [&](size_t row) { return row ? StringValue(text) : StringValue(); })};
  const auto table = Table::FromBatches(two.schema(), std::vector<Batch>(30, MakeBatch(budget, two.schema(), 2, columns)));
  Fixture f(2, 1, table, uint64_t{128} << 20);
  CHECK(f.Run("SELECT n, count(*), sum(length(s)) FROM t JOIN z ON k = id WHERE k = 1 GROUP BY n").first == std::vector<std::string>{"10 | 30 | 180000000"});
}

// An Arrow array without rows needs no buffers, so a text column of such a batch can have none.
void BatchesWithoutBuffers() {
  const auto some = Numbered({1000});
  const auto none = MakeBatch(std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20), some.schema(), 0, std::vector<Column>(2));
  const auto full = some.batches().front();
  for (const auto& batches : std::vector<std::vector<Batch>>{{none, full}, {full, none, none, full}, {full, none}, {none, none}})
    for (const uint64_t step : {100, 4000})
      ForEachOrder("batches without buffers", [&](size_t contexts, uint64_t seed) {
        const StepRows rows(step);
        Fixture f(contexts, seed, Table::FromBatches(some.schema(), batches));
        const auto copies = std::ranges::count_if(batches, [](const Batch& batch) { return batch.num_rows() > 0; });
        CHECK(f.Run("SELECT count(*), count(s), sum(n) FROM t JOIN z ON k % 5 = id").first == std::vector<std::string>{copies ? std::to_string(1000 * copies) + " | " + std::to_string(857 * copies) + " | " + std::to_string(20000 * copies) : "0 | 0 | NULL"});
        const auto got = f.Run("SELECT s, n, count(*) FROM t JOIN z ON k % 5 = id WHERE k IN (3, 23) AND s IS DISTINCT FROM 'text 1' GROUP BY ALL").first;
        // The text of row 23 is missing.
        CHECK(got == (copies ? std::vector<std::string>{"'text 3' | 30 | " + std::to_string(copies), "NULL | 30 | " + std::to_string(copies)} : std::vector<std::string>{}));
      }, 2);
}

// Texts that the query itself has, or has several times, are longer than all that it reads of the table. Then a step has to be able to
// take fewer rows.
void OutputsLargerThanTheInput() {
  const auto table = Numbered({8000});
  const std::string text(50000, 'x');
  for (const auto& [value, length] : std::vector<std::pair<std::string, std::string>>{
           {"'" + text + "'", "50000 | 50000"}, {"CASE WHEN k % 4 = 0 THEN '" + text + "' ELSE 'y' END", "1 | 50000"}, {"CASE WHEN k >= 0 THEN '" + text + "' ELSE s END", "50000 | 50000"}}) {
    Fixture f(2, 1, table, uint64_t{128} << 20);
    const auto got = f.Run("SELECT count(*), min(length(l)), max(length(l)) FROM (SELECT k, " + value + " AS l FROM t WHERE k % 2 = 0) AS t JOIN z ON k % 5 = id").first;
    CHECK(got == std::vector<std::string>{"4000 | " + length});
  }
  // One text in many columns.
  const auto texts = Session(Runtime::Make({.cpu_threads = 1})).Sql("SELECT range AS k, repeat('x', 1900) AS s FROM range(8000)").Collect();
  std::string copies, lengths;
  for (const std::string i : {"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16", "17", "18", "19", "20", "21", "22", "23", "24"}) {
    copies += ", s AS s" + i;
    lengths += " + length(s" + i + ")";
  }
  Fixture f(2, 1, texts, uint64_t{128} << 20);
  CHECK(f.Run("SELECT count(*), max(0" + lengths + ") FROM (SELECT k" + copies + " FROM t WHERE k % 2 = 0) AS t JOIN z ON k % 5 = id").first == std::vector<std::string>{"4000 | 45600"});
}

// A table with very many columns. All batches that a step can take together would need more than the memory of the query.
void WideRows() {
  constexpr int kColumns = 300;
  const auto some = Numbered({1000});
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  Schema schema;
  std::string sum = "0";
  for (int c = 0; c < kColumns; ++c) {
    schema.fields.push_back({"c" + std::to_string(c), Type::Int64, false, {}});
    sum += " + c" + std::to_string(c);
  }
  // All columns have the same numbers, and all batches are the same one.
  const auto batch = MakeBatch(budget, schema, 1000, std::vector<Column>(kColumns, Columns(some.batches().front())[0]));
  Fixture f(2, 1, Table::FromBatches(schema, std::vector<Batch>(66, batch)), uint64_t{128} << 20);
  // 66 * 300 * (1 + 2 + ... + 999)
  CHECK(f.Run("SELECT count(*), sum(" + sum + ") FROM t JOIN z ON c0 % 5 = id WHERE c0 > 0").first == std::vector<std::string>{"65934 | 9890100000"});
  CHECK(f.Run("SELECT count(*), sum(" + sum + ") FROM t JOIN z ON c0 % 5 = id").first == std::vector<std::string>{"66000 | 9890100000"});
}
}  // namespace

int main() {
  RUN(EachRowOnce());
  RUN(FewRowsGoOnTogether());
  RUN(AnErrorIsNotTheEnd());
  RUN(ASlowCaller());
  RUN(AnEarlyEnd());
  RUN(LongTexts());
  RUN(OutputsLargerThanTheInput());
  RUN(BatchesWithoutBuffers());
  RUN(WideRows());
}
