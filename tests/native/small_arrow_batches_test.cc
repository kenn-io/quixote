// SPDX-License-Identifier: MIT
// A table of the application with many small batches: how many of them one thread copies into one before the next step gets them, and that
// the rows, their order and the memory stay the same.
#include <cstdint>
#include <deque>
#include <iostream>
#include <memory>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "interchange/internal.h"
#include "interchange/table_scan.h"
#include "quixote/interchange.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"

using namespace quixote;
namespace interop = quixote::detail::interop;

namespace {
// The batches of a table, each cut into pieces as an application does it: they share the buffers and begin anywhere.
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
      const auto whole = std::make_shared<std::deque<interop::Owned<ArrowArray>>>();
      auto batches = std::make_shared<interop::ForeignBatches>();
      batches->places = {columns.begin(), columns.end()};
      for (const auto& batch : table.batches()) {
        interop::Owned<ArrowSchema> schema;
        ExportArray(batch, &schema.value, &whole->emplace_back().value);
        if (!batches->schema.value.release) schema.MoveTo(&batches->schema.value);
      }
      for (const auto& cut : cuts) {
        auto& array = batches->arrays.emplace_back((*whole)[cut.batch].value);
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

void TheSameRows(const std::shared_ptr<Runtime>& runtime) {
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
    return out + " FROM range(" + std::to_string(begin) + ", " + std::to_string(begin + 4000) + ")";
  };
  std::vector<Batch> batches;
  Schema schema;
  for (const auto& sql : {part(0, 1), part(4000, 0), part(8000, 37)}) {
    const auto rows = session.Sql(sql).Collect();
    if (batches.empty()) schema = rows.schema();
    batches.insert(batches.end(), rows.batches().begin(), rows.batches().end());
  }
  const auto table = Table::FromBatches(schema, batches);
  session.RegisterTable("own", table);
  std::minstd_rand random(7);
  for (const uint64_t most : {1, 9, 300}) {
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
  Session session(runtime, 256 << 20);
  const auto table = Numbers(session, 30'000);
  // One step takes at most 32,768 rows, and these are all.
  CHECK((Both(table, 100).Handed(session, kSort) == Counts{1, 1}));
  CHECK((Both(table, 100).Handed(session, "SELECT count(*) FROM t JOIN range(20000) AS r ON k + id = range") == Counts{1, 1}));
  CHECK((Both(table, 100).Handed(session, "SELECT max(id) FROM (SELECT id, lag(id) OVER (ORDER BY k) FROM t WHERE k < 5) AS q") == Counts{1, 1}));
  // Nobody hands these rows on.
  CHECK(Both(table, 300).Handed(session, "SELECT sum(k) FROM t").first == 100);
  // The step makes 800 bytes more for each row. What it reads and makes has at most 1 MiB.
  std::string many = "SELECT id";
  for (int c = 0; c < 100; ++c) many += ", id + " + std::to_string(c) + " AS c" + std::to_string(c);
  const auto made = Both(table, 100).Handed(session, many + " FROM t ORDER BY k, id");
  CHECK(made.first >= 24 && made.first < 30 && made.second >= 24 && made.second < 30);

  // A few batches are not worth it, and one of more than 128 KiB costs more to copy than to hand on. Here a row has 18 bytes.
  CHECK((Both(table, 3000).Handed(session, kSort) == Counts{10, 10}));
  const auto longer = Numbers(session, 200'000);
  const auto of_7000 = Both(longer, 7000).Handed(session, kSort), of_10000 = Both(longer, 10'000).Handed(session, kSort);
  CHECK(of_7000.first < 12 && of_7000.second < 12 && of_10000.first >= 20 && of_10000.second >= 20);
  // A copy has at most 1 MiB. Here that is ten batches. The table can come in several parts, and each ends with a smaller batch.
  const auto texts = Numbers(session, 2'000, ", repeat('x', 10000) AS text");
  const std::string with_text = "SELECT id, text FROM t ORDER BY k, id";
  const auto small = Both(texts, 10).Handed(session, with_text), large = Both(texts, 20).Handed(session, with_text);
  CHECK(small.first >= 20 && small.first < 30 && small.second >= 20 && small.second < 30);
  CHECK(large.first >= 100 && large.second == large.first);
  CHECK((Both(texts, 20).Handed(session, kSort) == Counts{1, 1}));  // Nobody reads the texts.
  CHECK((Both(Numbers(session, 3'000, ", [range] AS list"), 10).Handed(session, "SELECT id, list FROM t ORDER BY k, id") == Counts{300, 300}));
}

// A sort keeps its rows. Those of a table take none of its memory, but copies do.
void LittleMemory(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  const auto table = Numbers(session, 30'000);
  Session small(runtime, 8 << 20);
  CHECK((Both(table, 100).Handed(small, kSort) == Counts{300, 300}));
}
}  // namespace

int main() {
  const auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  try {
    RUN(TheSameRows(runtime));
    RUN(TheSameRows(MakeTestRuntime({1, 1, 512 << 20})));
    RUN(FewerBatches(runtime));
    RUN(LittleMemory(runtime));
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
