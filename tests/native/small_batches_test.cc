// SPDX-License-Identifier: MIT
// A table with many small batches, of the engine or of the application: how many of them a step copies into one before the next stage gets
// them, and that the rows and their order stay the same, also if there is no memory for a copy.
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "interchange/internal.h"
#include "interchange/table_scan.h"
#include "nested.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/interchange.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "show_row.h"

using namespace quixote;
namespace interop = quixote::detail::interop;

namespace {
// The batches of a table, each cut into pieces as an application does it: they share the buffers and begin anywhere. The offsets of
// texts need not be aligned.
struct Pieces {
  template <class Size> Pieces(Table rows, Size&& next_size) : table(std::move(rows)) {
    for (size_t b = 0; b < table.batches().size(); ++b)
      for (uint64_t begin = 0, all = table.batches()[b].num_rows(); begin < all;) {
        const auto count = std::min<uint64_t>(next_size(), all - begin);
        cuts.push_back({b, begin, count});
        begin += count;
      }
  }
  std::shared_ptr<const interop::TableInMemory> Scanned() const {
    auto out = std::make_shared<interop::TableInMemory>();
    out->schema = table.schema();
    out->rows = table.num_rows();
    out->open = [this](std::span<const size_t> columns) {
      struct Whole {
        std::deque<interop::Owned<ArrowArray>> arrays;
        std::deque<std::vector<char>> offsets;
      };
      const auto whole = std::make_shared<Whole>();
      auto batches = std::make_shared<interop::ForeignBatches>();
      batches->places = {columns.begin(), columns.end()};
      for (const auto& batch : table.batches()) {
        interop::Owned<ArrowSchema> schema;
        auto& array = whole->arrays.emplace_back().value;
        ExportArray(batch, &schema.value, &array);
        for (size_t c = 0; c < batch.schema().fields.size(); ++c) {
          auto& column = *array.children[c];
          const auto& type = batch.schema().fields[c].type;
          if (!type.has_byte_offsets()) continue;
          auto& offsets = whole->offsets.emplace_back(1 + static_cast<size_t>(column.offset + column.length + 1) * type.offset_width());
          std::memcpy(offsets.data() + 1, column.buffers[1], offsets.size() - 1);
          column.buffers[1] = offsets.data() + 1;
        }
        if (!batches->schema.value.release) schema.MoveTo(&batches->schema.value);
      }
      for (const auto& cut : cuts) {
        auto& array = batches->arrays.emplace_back(whole->arrays[cut.batch].value);
        array.offset += static_cast<int64_t>(cut.begin);
        array.length = static_cast<int64_t>(cut.rows);
        if (array.null_count > 0) array.null_count = -1;
        array.release = [](ArrowArray* released) { released->release = nullptr; };
      }
      batches->free = [whole](interop::ForeignBatches& all) { all.Free(); };
      return batches;
    };
    return out;
  }
  Table Own() const {
    const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 64 << 20);
    std::vector<Batch> batches;
    for (const auto& cut : cuts) {
      const auto& whole = table.batches()[cut.batch];
      std::vector<detail::Column> columns(detail::Columns(whole).begin(), detail::Columns(whole).end());
      for (auto& column : columns) column.offset += cut.begin;
      batches.push_back(detail::MakeBatch(budget, table.schema(), cut.rows, columns));
    }
    return Table::FromBatches(table.schema(), std::move(batches));
  }
  struct Cut {
    size_t batch;
    uint64_t begin, rows;
  };
  Table table;
  std::vector<Cut> cuts;
};

std::vector<std::string> Rows(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(detail::ShowRow(batch, row));
  return rows;
}

Table Numbers(Session& session, uint64_t rows, const std::string& more = "") {
  return session.Sql("SELECT range AS id, (range * 7919) % 1000 AS k" + more + " FROM range(" + std::to_string(rows) + ")").Collect();
}

// The same rows as a table of the application and as one of the engine.
struct Both {
  Both(const Table& table, uint64_t rows) : pieces(table, [rows] { return rows; }), own(InBatchesOf(rows, table)) {}
  // How many batches the scan of `t` hands to the next step.
  std::pair<uint64_t, uint64_t> Handed(Session& session, const std::string& sql) const {
    const auto count = [&] {
      const auto result = session.Sql(sql).Collect({.profile = true});
      const auto profile = result.profile();
      uint64_t batches = 0;
      for (const auto& op : profile->operators)
        if (op.name == "ArrowScan" || op.name == "TableScan") batches += op.batches_out;
      return batches;
    };
    session.RegisterQuery("t", interop::ScanTable(session, pieces.Scanned()));
    const auto scanned = count();
    session.RegisterTable("t", own);
    const auto of_own = count();
    return {scanned, of_own};
  }
  Pieces pieces;
  Table own;
};
using Counts = std::pair<uint64_t, uint64_t>;

const std::string kSort = "SELECT id, k FROM t ORDER BY k, id";

void TheSameRows(const std::shared_ptr<Runtime>& runtime, const std::vector<uint64_t>& batch_rows) {
  Session session(runtime, 256 << 20);
  // Every type with fixed width, and texts. One third of the rows has NULL everywhere, one has none, and in one they are rare.
  const auto part = [](int begin, int nulls) {
    std::string out = "SELECT range AS id, (range * 7919) % 100 AS k";
    int column = 0;
    for (const char* value : {"(range % 100)::TINYINT", "(range % 30000)::SMALLINT", "range::INTEGER", "range * 1000003", "range / 7.0", "(range / 3.0)::REAL",
                              "range % 3 = 0", "DATE '2020-01-01' + (range % 5000)::INTEGER", "(range * 100)::DECIMAL(9, 2)", "(range * 99999999999)::DECIMAL(30, 5)",
                              "'text ' || range", "repeat('x', (range % 40)::INTEGER)", "CASE WHEN range % 500 = 0 THEN repeat('long ', 3000) ELSE '' END"}) {
      const auto place = std::to_string(column++);
      const auto there = nulls ? "(range + " + place + ") % " + std::to_string(nulls) + " <> 0" : "range >= 0";
      out += ", CASE WHEN " + there + " THEN " + value + " END AS c" + place;
    }
    return out + " FROM range(" + std::to_string(begin) + ", " + std::to_string(begin + 1400) + ")";
  };
  std::vector<Batch> batches;
  Schema schema;
  for (const auto& sql : {part(0, 1), part(1400, 0), part(2800, 37)}) {
    const auto rows = session.Sql(sql).Collect();
    if (batches.empty()) schema = rows.schema();
    batches.insert(batches.end(), rows.batches().begin(), rows.batches().end());
  }
  const auto table = Table::FromBatches(schema, batches);
  session.RegisterTable("own", table);
  std::minstd_rand random(7);
  for (const auto most : batch_rows) {
    const Pieces pieces(table, [&] { return 1 + random() % most; });
    session.RegisterQuery("t", interop::ScanTable(session, pieces.Scanned()));
    session.RegisterTable("cut", pieces.Own());
    for (const std::string sql : {
             "SELECT * FROM T ORDER BY id DESC",
             "SELECT k, id, c10 FROM T ORDER BY k",  // Equal rows keep the order of the table.
             "SELECT *, lag(c12) OVER (ORDER BY id) AS before FROM T ORDER BY id",
             "SELECT a.*, b.c11 AS other FROM T AS a JOIN T AS b ON a.id = b.id + 5 ORDER BY a.id",
             "SELECT c6, c10, id FROM T ORDER BY c10 LIMIT 50",
             "SELECT * FROM T WHERE k < 20 ORDER BY id",
         }) {
      const auto of = [&](const std::string& name) {
        auto query = sql;
        for (size_t at; (at = query.find(" T ")) != std::string::npos;) query.replace(at, 3, " " + name + " ");
        return Rows(session.Sql(query).Collect());
      };
      const auto want = of("own");
      CHECK(of("t") == want);
      CHECK(of("cut") == want);
    }
  }
}

void FewerBatches(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 1 << 30);
  const auto table = Numbers(session, 30'000);
  // One step takes at most 32,768 rows, and these are all.
  CHECK((Both(table, 100).Handed(session, kSort) == Counts{1, 1}));
  CHECK((Both(table, 100).Handed(session, "SELECT count(*) FROM t JOIN range(20000) AS r ON k + id = range") == Counts{1, 1}));
  CHECK((Both(table, 100).Handed(session, "SELECT max(id) FROM (SELECT id, lag(id) OVER (ORDER BY k) FROM t WHERE k < 5) AS q") == Counts{1, 1}));
  // A scan reads a text only if a row of its batch passes the filter. That saves more than to join all of them.
  const auto with_texts = Numbers(session, 30'000, ", 'text ' || range AS text");
  CHECK(Both(with_texts, 100).Handed(session, "SELECT max(text) FROM (SELECT text, lag(id) OVER (ORDER BY id) AS l FROM t WHERE k < 5) AS q").first == 300);
  CHECK(Both(with_texts, 100).Handed(session, "SELECT max(l) FROM (SELECT lag(id) OVER (ORDER BY id) AS l FROM t WHERE text < 'text 2') AS q").first == 1);
  // Nobody hands these rows on.
  CHECK(Both(table, 300).Handed(session, "SELECT sum(k) FROM t").first == 100);
  // The step makes 800 bytes more for each row. What it reads and makes has at most 1 MiB.
  std::string many = "SELECT id";
  for (int c = 0; c < 100; ++c) many += ", id + " + std::to_string(c) + " AS c" + std::to_string(c);
  const auto made = Both(table, 100).Handed(session, many + " FROM t ORDER BY k, id");
  CHECK(made.first >= 24 && made.first < 30 && made.second >= 24 && made.second < 30);

  // A few batches are not worth it. A sort keeps the copies, so it only gets those of batches with at most 32 KiB. Behind a filter nobody
  // keeps them, and one of more than 128 KiB costs more to copy than to hand on. Here a row has 18 bytes.
  const std::string filtered = "SELECT max(l) FROM (SELECT lag(id) OVER (ORDER BY k) AS l FROM t WHERE k >= 0) AS q";
  CHECK((Both(table, 3000).Handed(session, kSort) == Counts{10, 10}));
  const auto longer = Numbers(session, 200'000);
  for (const auto& [sql, few, many_rows] : {std::tuple(kSort, 1700, 2000), std::tuple(filtered, 7000, 10'000)}) {
    const auto joined = Both(longer, few).Handed(session, sql), alone = Both(longer, many_rows).Handed(session, sql);
    CHECK(joined.first < 12 && joined.second < 12 && alone.first >= 20 && alone.second >= 20);
  }
  // A copy has at most 1 MiB. Here that is about a hundred rows. The table can come in several parts, and each ends with a smaller batch.
  const auto texts = Numbers(session, 2'000, ", repeat('x', 10000) AS text");
  const std::string with_text = "SELECT id, text FROM t ORDER BY k, id";
  const auto small = Both(texts, 3).Handed(session, with_text), large = Both(texts, 4).Handed(session, with_text);
  CHECK(small.first >= 20 && small.first < 30 && small.second >= 20 && small.second < 30);
  CHECK(large.first >= 500 && large.second == large.first);
  CHECK((Both(texts, 20).Handed(session, kSort) == Counts{1, 1}));  // Nobody reads the texts.
  CHECK((Both(Numbers(session, 3'000, ", [range] AS list"), 10).Handed(session, "SELECT id, list FROM t ORDER BY k, id") == Counts{300, 300}));
}

// A sort keeps its rows. Those of a table take none of its memory, but copies do.
void LittleMemory(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  const auto table = Numbers(session, 30'000);
  Session small(runtime, 8 << 20);
  CHECK((Both(table, 100).Handed(small, kSort) == Counts{300, 300}));
  // With a little more there is room for all copies. Each has 1/256 of the limit, which is about 7,000 rows.
  Session enough(runtime, 32 << 20);
  CHECK((Both(table, 100).Handed(enough, kSort) == Counts{5, 5}));
  // All tables of a query share the memory for that. Here it is enough for one of them, but not for two.
  Session some(runtime, 16 << 20);
  const Both both(table, 100);
  const auto one = both.Handed(some, kSort), two = both.Handed(some, "SELECT id, k FROM (SELECT * FROM t UNION ALL SELECT * FROM t) AS u ORDER BY k, id");
  CHECK(one.first < 15 && one.second < 15 && two == Counts({600, 600}));
}

// The long texts are all in one place. A batch of the joined rows has no more than 1 MiB there, although most of them would have room for
// many more rows.
void LongTextsInOnePlace(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  const auto text = [&](const std::string& length) { return ", repeat('x', " + length + ") AS text"; };
  // 10,000 rows in 2,000 batches. 500 rows have 8,000 bytes each, and the others none. Then the same, but every row has about as many.
  // A scan takes the first rows that it reads for all others. If they are long, it does not join the next ones.
  for (const auto& [table, least, most] : {std::tuple(Numbers(session, 10'000, text("CASE WHEN range BETWEEN 4000 AND 4499 THEN 8000 ELSE 0 END")), 5, 7),
                                           std::tuple(Numbers(session, 10'000, text("350 + (range % 100)::INTEGER")), 5, 6)}) {
    const Both both(table, 5);
    const auto scanned = interop::ScanTable(session, both.pieces.Scanned());
    for (const bool scan : {false, true}) {
      const auto output = std::make_shared<detail::OutputState>();
      output->internal_sink = true;
      const auto input = scan ? detail::QueryAccess::Data(scanned).input : std::make_shared<detail::Input>(both.own);
      auto invoke = detail::MakePipeline(input, std::make_shared<detail::BoundPlan>(detail::BindInput(table.schema())), output, false, 1, 256 << 20).invoke;
      int batches = 0;
      uint64_t rows = 0, largest = 0;
      const auto query = detail::RuntimeAccess::Start(session, [&, invoke](detail::QueryState& query, size_t index) mutable {
        const auto result = invoke(query, index);
        while (output->batch) {
          const auto batch = output->TakeBatch();
          uint64_t bytes = 0;
          for (size_t c = 0; c < 3; ++c) bytes += detail::ColumnRangeBytes(table.schema().fields[c].type, detail::Columns(*batch)[c], 0, batch->num_rows());
          largest = std::max(largest, bytes);
          rows += batch->num_rows();
          ++batches;
        }
        return output->finished ? detail::InvokeResult::Finished : result == detail::InvokeResult::OutputBlocked ? detail::InvokeResult::Ready : result;
      }, {}, [output] { output->Fail(); }, 1);
      query->Wait();
      CHECK(rows == 10'000 && largest <= 1 << 20 && batches >= least && (batches <= most || (scan && most == 7)));
    }
  }
}

// Eight tables of long texts, each with 1.5 MB. A sort can point to the rows of all of them, but it cannot keep copies of all. So it has to
// work with any limit from some megabytes on, and not only with little memory and with much.
void SeveralTables(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  std::string all;
  for (int i = 0; i < 8; ++i) {
    session.RegisterTable("t" + std::to_string(i), InBatchesOf(5, Numbers(session, 1000, ", repeat('x', 1500) AS text")));
    all += (i ? " UNION ALL SELECT * FROM t" : "SELECT * FROM t") + std::to_string(i);
  }
  for (uint64_t mib = 3; mib <= 30; ++mib)
    CHECK(session.Sql("SELECT max(text) AS t, count(d) AS n FROM (SELECT text, lag(id) OVER (ORDER BY k) AS d FROM (" + all + ") AS u) AS q").Collect({.memory_limit = mib << 20}).num_rows() == 1);
}

// Says no to the requests that the test names.
struct Refusing final : detail::BudgetState {
  using BudgetState::BudgetState;
  std::optional<uint64_t> Reserve(uint64_t bytes, bool optional) override {
    if (refuses && refuses(bytes)) {
      if (optional) return {};
      throw EngineError(ErrorCode::ResourceLimit, "refused by the test");
    }
    return BudgetState::Reserve(bytes, optional);
  }
  std::function<bool(uint64_t)> refuses;
};
// Gives the query such a memory. Called by its first step.
std::shared_ptr<Refusing> Refuse(detail::QueryState& query, uint64_t limit) {
  auto& own = const_cast<std::shared_ptr<detail::BudgetState>&>(query.budget()->state());
  auto state = std::make_shared<Refusing>(own->ledger, limit, own->reservation.load());
  own = state;
  return state;
}

// The batches of the table take no memory, so a stage that only hands them on can do without the copies.
void NoMemoryForACopy(bool scan) {
  const Schema schema{{{"a", Type::Int64, false, {}}}, {}};
  std::vector<Cell> numbers;
  for (int64_t i = 0; i < 12'000; ++i) numbers.push_back(i);
  const auto table = InBatchesOf(50, Table::FromBatches(schema, {FixtureBatch(schema, {numbers})}));
  const auto plan = detail::BindInput(schema);
  struct Steps {  // Four steps take the 240 batches of the table. A scan takes them in one.
    ~Steps() { detail::ReadAheadSettings().step_rows = usual; }
    const uint64_t usual = detail::ReadAheadSettings().step_rows.exchange(3000);
  } const steps;
  for (const size_t contexts : {1, 4})
    for (const bool ordered : {true, false})
      for (const auto& [first, times] : {std::pair<size_t, size_t>{0, 0}, {0, 1}, {1, 1}, {0, SIZE_MAX}})
        for (uint64_t seed = 0; seed < 5; ++seed) {
          const auto [runtime, order] = ChosenOrder::Make({contexts, 1, 256 << 20});
          order->Seed(seed);
          Session session(runtime, 64 << 20);
          const auto output = std::make_shared<detail::OutputState>();
          output->internal_sink = true;
          output->ordered_output = ordered;
          const Pieces pieces(table, [] { return 50; });
          const auto input = scan ? detail::QueryAccess::Data(interop::ScanTable(session, pieces.Scanned())).input : std::make_shared<detail::Input>(table);
          auto invoke = detail::MakePipeline(input, std::make_shared<detail::BoundPlan>(plan), output, false, contexts, 64 << 20).invoke;
          std::shared_ptr<Refusing> state;
          size_t asked = 0;
          std::vector<Cell> got;
          size_t batches = 0;
          const auto query = detail::RuntimeAccess::Start(session, [&, invoke](detail::QueryState& query, size_t index) mutable {
            if (!state) {
              state = Refuse(query, 64 << 20);
              state->refuses = [&](uint64_t bytes) { return bytes >= 20'000 && asked++ >= first && asked - first <= times; };  // Large ones, from number `first` on.
            }
            {
              std::lock_guard lock(output->mutex);
              while (output->batch) {
                bool wake = false;
                const auto batch = output->TakeBatch(&wake);
                const auto rows = Values(Table::FromBatches(schema, {*batch}));
                got.insert(got.end(), rows.begin(), rows.end());
                ++batches;
                if (wake) query.Wake();
              }
              if (output->finished) {
                query.Wake();
                return detail::InvokeResult::Finished;
              }
            }
            const auto result = invoke(query, index);
            std::lock_guard lock(output->mutex);
            return output->batch || output->finished ? detail::InvokeResult::Ready : result;  // The code above has something to do.
          }, {}, [output] { output->Fail(); }, contexts);
          order->RunToEnd(*query);
          CHECK(asked > 0);
          if (!ordered) std::ranges::sort(got);
          CHECK(got == numbers);
          // After a refusal a step does not try that again with the batches that it has taken.
          CHECK(!scan || asked == 1);
          const size_t joined = scan ? 1 : 4;
          CHECK(times && asked > first ? batches > joined : batches == joined);
        }
}

// A context that could not copy the batches that it has taken hands them on one by one, in a step for each. Meanwhile the query can be
// cancelled, which is also what happens if the caller closes its stream, and any other step can fail. Nobody may wait for those batches
// then, and no memory may stay behind.
class Waiting {
 public:
  static constexpr size_t kContexts = 3;
  static constexpr uint64_t kRows = 3'180, kBatch = 53, kTogether = 20;  // A step takes so many batches. In the queries below nobody else asks for as much memory as one of their columns has.
  struct Seen {
    std::optional<ErrorCode> error;
    uint64_t rows = 0;
    std::string first;     // The first of them.
    size_t requests = 0;   // For memory, other than the copies and after the first one.
    bool refused = false;  // Whether there was one.
    size_t steps = 0;      // That the query took, until it was cancelled or at all.
    bool waiting = false;  // Whether some context still had batches when it ended.
  };
  Waiting() : table_(Small()) {
    detail::ReadAheadSettings().step_rows = kTogether * kBatch;
    detail::ReadAheadSettings().bound_by_steps = &handed_;
  }
  ~Waiting() {
    detail::ReadAheadSettings().step_rows = usual_;
    detail::ReadAheadSettings().bound_by_steps = nullptr;
  }
  // Cancels the query after so many steps, or lets the request for memory with this number fail. They count from the first copy on.
  Seen Run(const std::string& sql, uint64_t seed, size_t cancel_after = SIZE_MAX, size_t failing = SIZE_MAX) {
    const auto [runtime, order] = ChosenOrder::Make({kContexts, 1, 256 << 20});
    order->Seed(seed);
    Seen seen;
    {
      Session session(runtime, 64 << 20);
      session.RegisterTable("t", table_);
      const auto output = std::make_shared<detail::OutputState>();
      auto invoke = detail::PrepareQuery(detail::QueryAccess::Data(session.Sql(sql)), output, true, kContexts, 64 << 20).invoke;
      std::array<uint64_t, kContexts> left{};
      size_t runs = 0;
      std::shared_ptr<Refusing> state;  // One for all contexts. Each has a copy of this function.
      const auto query = detail::RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](detail::QueryState& query, size_t index) mutable {
        if (output->table) return detail::InvokeResult::Finished;
        if (!state) {
          state = Refuse(query, 64 << 20);
          state->refuses = [&](uint64_t bytes) {
            if (bytes >= kTogether * kBatch * 8 && bytes <= kTogether * kBatch * 8 + 64) return left[runs] = kTogether, seen.refused = true;
            if (!seen.refused || seen.requests++ != failing) return false;
            seen.waiting = std::ranges::any_of(left, [](uint64_t n) { return n > 0; });
            return true;
          };
        }
        runs = index;
        const auto before = handed_.load();
        const auto result = invoke(query, index);
        left[index] -= std::min(left[index], handed_ - before);
        if (!output->table) return result;
        query.Wake();
        return detail::InvokeResult::Finished;
      }, {}, [output] { output->Fail(); }, kContexts);
      for (; seen.steps < cancel_after && order->RunSteps(1); ++seen.steps) {}
      if (failing == SIZE_MAX) seen.waiting = std::ranges::any_of(left, [](uint64_t n) { return n > 0; });
      if (cancel_after != SIZE_MAX) query->Cancel();
      order->RunAll();
      CHECK(query->WaitFor(std::chrono::milliseconds(0)));  // Nobody waits for the batches.
      try { query->Wait(); } catch (const EngineError& error) { seen.error = error.code(); }
      if (output->table) seen.rows = output->table->num_rows();
      if (seen.rows) seen.first = detail::ShowRow(output->table->batches().front(), 0);
      output->table.reset();
    }
    CHECK(runtime->stats().working_live_bytes == 0);
    return seen;
  }

 private:
  static Table Small() {
    Session session(MakeTestRuntime({1, 1, 256 << 20}), 64 << 20);
    return InBatchesOf(kBatch, Numbers(session, kRows));
  }
  const uint64_t usual_ = detail::ReadAheadSettings().step_rows;
  std::atomic<uint64_t> handed_{0};
  Table table_;
};

void EndsWhileBatchesWait() {
  Waiting run;
  for (const std::string sql : {"SELECT id, k FROM t ORDER BY k, id", "SELECT l.id, r.k FROM t AS l JOIN t AS r ON l.id = r.id + 1", "SELECT id, k FROM t ORDER BY k, id LIMIT 10"}) {
    const auto all = run.Run(sql, 1);
    CHECK(all.refused && !all.error && !all.waiting && all.rows >= 10);
    size_t waited = 0, failed = 0;
    for (size_t steps = 0; steps < all.steps; steps += 2) {
      const auto seen = run.Run(sql, 1, steps);
      CHECK(seen.error == ErrorCode::Cancelled);
      waited += seen.waiting;
    }
    // The query can do without some of the memory. It has all rows then.
    for (size_t request = 0; request < all.requests; request += 5) {
      const auto seen = run.Run(sql, 1, SIZE_MAX, request);
      CHECK(seen.error ? *seen.error == ErrorCode::ResourceLimit : seen.rows == all.rows);
      failed += seen.error && seen.waiting;
    }
    CHECK(waited > 20 && failed > 20);  // Otherwise the table is too small for this test.
  }
  // A query that wants only some rows takes no more batches than it needs, so none can wait when it has enough.
  for (const std::string sql : {"SELECT id FROM t LIMIT 100", "SELECT id, k FROM (SELECT * FROM t LIMIT 1000) AS q ORDER BY k"}) CHECK(!run.Run(sql, 1).refused);
}

// A stage hands on the batches that it could not copy in a step for each, through the channel. None of them may be missing when the sum
// after a join is done. With more memory the rows would go there in the thread that has made them, see join_in_one_thread_test.
void SumsOfBatchesThatWait() {
  Waiting run;
  // Of 3,180 rows, 455 have each of the remainders 0 and 1, and 454 each of 2, 3 and 4.
  for (const auto& [sql, expected] : {std::pair<std::string, std::string>{"SELECT count(*) AS n, sum(m) AS s FROM t JOIN (SELECT range AS r, range * 10 AS m FROM range(5)) AS z ON id % 7 = r", "2272 | 45410"},
                                      {"SELECT count(*) AS n, count(m) AS s FROM t LEFT JOIN (SELECT range AS r, range * 10 AS m FROM range(5)) AS z ON id % 7 = r", "3180 | 2272"}})
    for (uint64_t seed = 0; seed < 20; ++seed) {
      const auto all = run.Run(sql, seed);
      CHECK(all.refused && !all.error && !all.waiting);
      if (all.first != expected) throw std::runtime_error(sql + " gave " + all.first);
    }
}
}  // namespace

int main() {
  const auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  try {
    RUN(TheSameRows(runtime, {1, 9, 200}));
    RUN(TheSameRows(MakeTestRuntime({1, 1, 512 << 20}), {9}));
    RUN(FewerBatches(MakeTestRuntime({4, 1, 2ull << 30})));
    RUN(LittleMemory(runtime));
    RUN(LongTextsInOnePlace(runtime));
    RUN(SeveralTables(runtime));
    RUN(NoMemoryForACopy(false));
    RUN(NoMemoryForACopy(true));
    RUN(EndsWhileBatchesWait());
    RUN(SumsOfBatchesThatWait());
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
