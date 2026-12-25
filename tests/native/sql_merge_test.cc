// SPDX-License-Identifier: MIT
// How MERGE makes the new version of a table: which storage it shares, and what is left of one that ends early.
#include <algorithm>
#include <condition_variable>
#include <map>
#include <mutex>
#include <numeric>
#include <random>

#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "sql/rewrite.h"

using namespace quixote;
using sql::ApplyChanges;

namespace {
using Row = std::vector<Cell>;

const Schema kSchema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}, {"w", Type::Int64, true, {}}}, {}};

Batch BatchOf(const Schema& schema, const std::vector<Row>& rows, size_t offset = 0) {
  std::vector<std::vector<Cell>> columns(schema.fields.size());
  for (const auto& row : rows)
    for (size_t c = 0; c < columns.size(); ++c) columns[c].push_back(row[c]);
  return FixtureBatch(schema, columns, offset);
}

std::vector<Row> RowsOf(const Table& table) {
  std::vector<Row> rows(table.num_rows());
  for (size_t c = 0; c < table.schema().fields.size(); ++c) {
    const auto values = Values(table, c);
    for (size_t r = 0; r < rows.size(); ++r) rows[r].push_back(values[r]);
  }
  return rows;
}

const std::byte* Storage(const Batch& batch, size_t column) {
  const auto& c = detail::Columns(batch)[column];
  return c.values.data() + c.offset * 8;
}

sql::StatementRunner OnThisThread() {
  return {{}, [](size_t count, const sql::StatementRunner::MakeBatch& make, uint64_t) {
    const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
    std::vector<Batch> out;
    for (size_t i = 0; i < count; ++i) {
      out.push_back(make(budget, i));
      detail::ExportBatch(out.back());
    }
    return out;
  }};
}

// Random tables of several batches, against what the changes mean row by row. Pieces have 4 rows, or 48, and then
// those that keep one or two are joined.
void RandomChanges() {
  std::mt19937 random(625);
  const auto below = [&](size_t n) { return static_cast<size_t>(random() % n); };
  const auto cell = [&] { return below(4) ? Cell(static_cast<int64_t>(below(100))) : Cell(); };
  size_t whole = 0, columns_shared = 0, gone = 0;
  for (int round = 0; round < 2000; ++round) {
    // With 640, batches of less than ten rows are joined as well.
    const auto piece_rows = std::array{4, 48, 640}[below(3)];
    sql::rewrite_piece_rows = static_cast<uint64_t>(piece_rows);
    std::vector<Batch> batches;
    std::vector<Row> old;
    for (size_t b = below(5); b-- > 0;) {
      std::vector<Row> rows(below(12));
      for (auto& row : rows) row = {static_cast<int64_t>(below(100)), cell(), cell()};
      batches.push_back(BatchOf(kSchema, rows, below(9)));
      old.insert(old.end(), rows.begin(), rows.end());
    }
    const auto table = Table::FromBatches(kSchema, batches);

    const bool adds = below(2);
    sql::TableChanges changes{table, {}, {below(2) == 1, below(2) == 1, below(2) == 1}};
    Schema schema{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
    for (size_t c = 0; c < 3; ++c) {
      if (!adds && !changes.updated[c]) continue;
      changes.columns.push_back(c);
      schema.fields.push_back({"c" + std::to_string(c), Type::Int64, true, {}});
    }
    const auto often = 1 + below(12);
    std::vector<Row> rows, kept, added;
    std::vector<bool> touched(old.size());
    for (size_t place = 0; place < old.size(); ++place) {
      auto now = old[place];
      if (below(often) == 0) {
        touched[place] = true;
        const bool removed = below(3) == 0;
        Row change{static_cast<int64_t>(place), removed};
        for (const auto c : changes.columns) {
          change.push_back(removed ? Cell() : c == 0 ? Cell(static_cast<int64_t>(below(100))) : cell());
          if (!removed && changes.updated[c]) now[c] = change.back();
        }
        rows.push_back(change);
        if (removed) continue;
      }
      kept.push_back(now);
    }
    for (size_t n = adds ? below(6) : 0; n-- > 0;) {
      Row row{static_cast<int64_t>(below(100)), cell(), cell()}, change{Cell(), 0};
      change.insert(change.end(), row.begin(), row.end());
      rows.push_back(change);
      added.push_back(row);
    }
    std::vector<Batch> parts;
    for (size_t at = 0; at < rows.size();) {
      const auto end = std::min(rows.size(), at + below(7));
      parts.push_back(BatchOf(schema, {rows.begin() + static_cast<std::ptrdiff_t>(at), rows.begin() + static_cast<std::ptrdiff_t>(end)}, below(9)));
      at = end;
    }
    changes.rows = Table::FromBatches(schema, parts);

    const auto next = ApplyChanges(table, changes, OnThisThread());
    kept.insert(kept.end(), added.begin(), added.end());
    CHECK(next.schema() == kSchema);
    CHECK(RowsOf(next) == kept);

    // Where a batch has no change, the new version has the same one.
    std::map<const std::byte*, const Batch*> now;
    for (const auto& batch : next.batches()) now.emplace(Storage(batch, 0), &batch);
    size_t place = 0;
    for (const auto& batch : batches) {
      const auto begin = touched.begin() + static_cast<std::ptrdiff_t>(place), end = begin + static_cast<std::ptrdiff_t>(batch.num_rows());
      place += batch.num_rows();
      if (!batch.num_rows() || piece_rows == 640) continue;
      if (std::find(begin, end, true) == end) {
        const auto same = now.find(Storage(batch, 0));
        CHECK(same != now.end() && same->second->num_rows() == batch.num_rows());
        for (size_t c = 0; c < 3; ++c) CHECK(Storage(*same->second, c) == Storage(batch, c));
        ++whole;
      }
    }
    const bool removes = std::ranges::any_of(rows, [](const Row& row) { return row[1] == 1; });
    if (!removes && !old.empty() && !changes.updated[0] && piece_rows != 640) {
      CHECK(!batches.front().num_rows() || now.contains(Storage(batches.front(), 0)));
      ++columns_shared;
    }
    gone += removes;
  }
  CHECK(whole > 100 && columns_shared > 100 && gone > 100);  // each of these cases came up
  sql::rewrite_piece_rows = 65536;
}

// One batch in two pieces: a row of the first goes away, and one of the second gets another value.
void PiecesShareColumns() {
  sql::rewrite_piece_rows = 3;
  const Schema schema{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  const auto batch = BatchOf(kSchema, {{0, 10, 20}, {1, 11, 21}, {2, 12, 22}, {3, 13, 23}, {4, 14, 24}, {5, 15, 25}, {6, 16, 26}}, 5);
  const auto table = Table::FromBatches(kSchema, {batch});
  const sql::TableChanges changes{Table::FromBatches(schema, {BatchOf(schema, {{1, 1, {}}, {4, 0, -1}}, 2)}), {1}, {false, true, false}};
  const auto next = ApplyChanges(table, changes, OnThisThread());
  CHECK((RowsOf(next) == std::vector<Row>{{0, 10, 20}, {2, 12, 22}, {3, 13, 23}, {4, -1, 24}, {5, 15, 25}, {6, 16, 26}}));
  CHECK(next.batches().size() == 3);
  for (const size_t c : {0, 2}) {
    CHECK(Storage(next.batches()[1], c) == Storage(batch, c) + 3 * 8);
    CHECK(Storage(next.batches()[2], c) == Storage(batch, c) + 6 * 8);
  }
  CHECK(Storage(next.batches()[2], 1) == Storage(batch, 1) + 6 * 8);

  // Where every row changes, the new values are taken as they are. Those of the second piece are in two batches.
  const auto values = BatchOf(schema, {{0, 0, 1}, {1, 0, 2}, {2, 0, 3}, {3, 0, 4}, {4, 0, 5}}, 1);
  const auto behind = BatchOf(schema, {{5, 0, 6}, {6, 0, 7}});
  const sql::TableChanges all{Table::FromBatches(schema, {values, behind}), {1}, {false, true, false}};
  const auto replaced = ApplyChanges(table, all, OnThisThread());
  CHECK((Values(replaced, 1) == std::vector<Cell>{1, 2, 3, 4, 5, 6, 7}));
  CHECK(Storage(replaced.batches()[0], 1) == Storage(values, 2) && Storage(replaced.batches()[2], 1) == Storage(behind, 2) + 8);
  CHECK(Storage(replaced.batches()[2], 0) == Storage(batch, 0) + 6 * 8);
  sql::rewrite_piece_rows = 65536;
}

void NearlyEmptyBatchesAreJoined() {
  sql::rewrite_piece_rows = 32;
  std::vector<Batch> batches;
  std::vector<Row> changes;
  for (int64_t b = 0; b < 5; ++b) {
    std::vector<Row> rows;
    for (int64_t k = 0; k < 8; ++k) {
      rows.push_back({10 * b + k, k ? Cell(k) : Cell(), b});
      if (b != 3 && k > 0) changes.push_back({8 * b + k, 1});  // the fourth batch stays as it is
    }
    batches.push_back(BatchOf(kSchema, rows, 3));
  }
  const Schema schema{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  const auto next = ApplyChanges(Table::FromBatches(kSchema, batches),
                                 {Table::FromBatches(schema, {BatchOf(schema, changes)}), {}, {false, false, false}}, OnThisThread());
  CHECK(next.num_rows() == 12 && next.batches().size() == 3);
  CHECK((RowsOf(Table::FromBatches(kSchema, {next.batches()[0]})) == std::vector<Row>{{0, {}, 0}, {10, {}, 1}, {20, {}, 2}}));
  CHECK(Storage(next.batches()[1], 0) == Storage(batches[3], 0));
  CHECK((RowsOf(Table::FromBatches(kSchema, {next.batches()[2]})) == std::vector<Row>{{40, {}, 4}}));
  sql::rewrite_piece_rows = 65536;
}

// A few rows of a large batch do not keep all of it, and a small batch stays where it has no neighbor to join.
void FewRowsAreCopied() {
  sql::rewrite_piece_rows = 128;  // so that less than two rows are few
  const auto one = BatchOf(kSchema, {{0, 1, 1}});
  std::vector<Row> rows, changes;
  for (int64_t k = 0; k < 129; ++k) {
    rows.push_back({k, k, k});
    if (k < 128) changes.push_back({1 + k, 1});
  }
  const auto large = BatchOf(kSchema, rows);
  const auto table = Table::FromBatches(kSchema, {one, large, one});
  const Schema schema{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  const auto next = ApplyChanges(table, {Table::FromBatches(schema, {BatchOf(schema, changes)}), {}, {false, false, false}}, OnThisThread());
  CHECK((RowsOf(next) == std::vector<Row>{{0, 1, 1}, {128, 128, 128}, {0, 1, 1}}));
  CHECK(next.batches().size() == 1);
  CHECK(Storage(next.batches()[0], 0) != Storage(one, 0));

  const auto alone = Table::FromBatches(kSchema, {one, large});
  const auto same = ApplyChanges(alone, {Table::FromBatches(schema, {BatchOf(schema, {{5, 1}})}), {}, {false, false, false}}, OnThisThread());
  CHECK(same.num_rows() == 129);
  sql::rewrite_piece_rows = 65536;
}

void ChangesThatDoNotFit() {
  sql::TableChanges changes{Table::FromBatches(kSchema, {BatchOf(kSchema, {{1, 1, 1}, {2, 2, 2}})}), {0, 1, 2}, {true, true, true}};
  const auto table = changes.rows;
  const Schema schema{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}, {"a", Type::Int64, true, {}},
                       {"b", Type::Int64, true, {}}, {"c", Type::Int64, true, {}}}, {}};
  const auto fails = [&](std::vector<Row> rows, ErrorCode code) {
    changes.rows = Table::FromBatches(schema, {BatchOf(schema, rows)});
    try {
      (void)ApplyChanges(table, changes, OnThisThread());
    } catch (const EngineError& error) {
      return error.code() == code;
    }
    return false;
  };
  CHECK(fails({{0, 0, 1, 1, 1}, {0, 1, {}, {}, {}}}, ErrorCode::Invalid));  // twice the same row
  CHECK(fails({{1, 0, {}, 1, 1}}, ErrorCode::Invalid));                     // `k` cannot be null
  CHECK(fails({{{}, 0, {}, 1, 1}}, ErrorCode::Invalid));
  CHECK(fails({{2, 0, 1, 1, 1}}, ErrorCode::Internal));                     // no such row
  CHECK(fails({{1, 0, 1, 1, 1}, {0, 0, 1, 1, 1}}, ErrorCode::Internal));    // not in order
}

// --- Whole statements ------------------------------------------------------------

Table Stored(const Session& session) {
  const auto entry = detail::CatalogAccess::Get(session)->database->Lookup("main", "t");
  return std::get<detail::TableCatalogEntry>(entry->payload).table;
}

void Store(Session& session, const Table& table) {
  const auto cat = detail::CatalogAccess::Get(session);
  using Mode = detail::DatabaseCatalog::IngestMode;
  CHECK(cat->Ingest(*cat->database, "main", "t", table, Mode::Replace) == detail::DatabaseCatalog::IngestStatus::Ok);
}

Table Numbers(int64_t rows, int64_t in_a_batch) {
  std::vector<Batch> batches;
  for (int64_t at = 0; at < rows; at += in_a_batch) {
    std::vector<Row> some;
    for (int64_t k = at; k < std::min(rows, at + in_a_batch); ++k) some.push_back({k, 10 * k, k % 7});
    batches.push_back(BatchOf(kSchema, some));
  }
  return Table::FromBatches(kSchema, batches);
}

void StatementsShareStorage() {
  sql::rewrite_piece_rows = 64;  // so that no batch is too small to share
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1});
  Session session(runtime);
  Store(session, Numbers(12, 4));
  const auto before = Stored(session);
  const auto affected = [&](const std::string& text) { return session.Execute(text).rows_affected; };
  CHECK(affected("MERGE INTO t USING (VALUES (2), (20)) s(k) ON t.k = s.k WHEN NOT MATCHED THEN INSERT VALUES (s.k, 0, 0)") == 1);
  const auto longer = Stored(session);
  CHECK(longer.num_rows() == 13);
  for (size_t b = 0; b < 3; ++b)
    for (size_t c = 0; c < 3; ++c) CHECK(Storage(longer.batches()[b], c) == Storage(before.batches()[b], c));

  CHECK(affected("MERGE INTO t USING (VALUES (5)) s(k) ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = -1") == 1);
  const auto changed = Stored(session);
  CHECK(RowsOf(changed)[5] == (Row{5, -1, 5}));
  for (size_t b = 0; b < 3; ++b)
    for (size_t c = 0; c < 3; ++c)
      CHECK((Storage(changed.batches()[b], c) == Storage(before.batches()[b], c)) == (b != 1 || c != 1));
  // Readers of the old version still have it.
  CHECK(RowsOf(before)[5] == (Row{5, 50, 5}));
  sql::rewrite_piece_rows = 65536;
}

// Gives nothing until it is cancelled.
struct Blocked final : BatchSource {
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    std::unique_lock lock(mutex);
    entered = true;
    changed.notify_all();
    changed.wait(lock, [&] { return cancelled; });
    return std::nullopt;
  }
  void RequestCancel() noexcept override {
    std::lock_guard lock(mutex);
    cancelled = true;
    changed.notify_all();
  }
  const Schema schema_{{{"k", Type::Int64, false, {}}}, {}};
  std::mutex mutex;
  std::condition_variable changed;
  bool entered = false, cancelled = false;
};

void AnEarlyEndChangesNothing() {
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1});
  Session session(runtime);
  Store(session, Numbers(4000, 1000));
  const auto version = [&] { return detail::CatalogAccess::Get(session)->database->Lookup("main", "t")->version; };
  const auto before = version();
  const auto code = [&](const auto& run) {
    try {
      run();
    } catch (const EngineError& error) {
      return error.code();
    }
    return ErrorCode::Internal;
  };

  const auto source = std::make_shared<Blocked>();
  session.RegisterQuery("blocked", session.FromSource(source));
  const auto merge = sql::ParseStatement("MERGE INTO t USING blocked s ON t.k = s.k WHEN MATCHED THEN DELETE");
  CHECK(code([&] {
    // The statement asks again and again whether it is cancelled. It is, once it reads its source.
    std::thread cancel([&] {
      std::unique_lock lock(source->mutex);
      source->changed.wait(lock, [&] { return source->entered; });
      lock.unlock();
      session.Cancel();
    });
    struct Join {
      std::thread& thread;
      ~Join() { thread.join(); }
    } const join{cancel};
    (void)sql::ExecuteStatement(session, merge, {}, {}, {}, [] { return false; });
  }) == ErrorCode::Cancelled);
  CHECK(version() == before);

  // Each step of the statement fails for want of memory at some limit, and with enough of it none does.
  const std::string statement = "MERGE INTO t USING (SELECT k + 2000 AS k FROM t) s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = 0, w = NULL "
                                "WHEN NOT MATCHED THEN INSERT VALUES (s.k, 1, 1)";
  size_t failures = 0;
  for (uint64_t limit = 4096;; limit += limit / 4) {
    CHECK(limit < uint64_t{1} << 30);
    ExecutionOptions options;
    options.memory_limit = limit;
    bool done = false;
    const auto result = code([&] {
      CHECK(session.Execute(statement, {}, options).rows_affected == 4000);
      done = true;
    });
    if (done) break;
    CHECK(result == ErrorCode::ResourceLimit);
    CHECK(version() == before);
    ++failures;
  }
  CHECK(failures > 3);
  CHECK(version() != before);
  CHECK(Stored(session).num_rows() == 6000);
}

// An error with more than a message, as the application can have it, reaches the caller as it is.
struct Down : EngineError {
  explicit Down(int region) : EngineError(ErrorCode::IO, "storage went away"), region(region) {}
  const int region;
};
struct Broken final : BatchSource {
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override { throw Down(7); }
  void RequestCancel() noexcept override {}
  const Schema schema_{{{"k", Type::Int64, false, {}}}, {}};
};

void AnErrorOfTheApplicationStaysAsItIs() {
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1});
  Session session(runtime);
  Store(session, Numbers(12, 4));
  for (const std::string sql : {"UPDATE t SET v = 0 WHERE k IN (SELECT k FROM broken)", "DELETE FROM t WHERE k IN (SELECT k FROM broken)",
                                "MERGE INTO t USING broken s ON t.k = s.k WHEN MATCHED THEN DELETE"}) {
    session.RegisterQuery("broken", session.FromSource(std::make_shared<Broken>()));
    int region = 0;
    try {
      (void)session.Execute(sql);
    } catch (const Down& error) {
      region = error.region;
    }
    CHECK(region == 7);
  }
  CHECK(Stored(session).num_rows() == 12);
}

// A source that runs a statement itself, on a thread of the runtime. That is refused before anything starts, since
// this thread could not wait for it.
struct Asking final : BatchSource {
  explicit Asking(Session& session) : session(session) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    if (!std::exchange(first, false)) return std::nullopt;
    try {
      session.Execute("MERGE INTO t USING (VALUES (1)) s(k) ON t.k = s.k WHEN MATCHED THEN DELETE");
    } catch (const EngineError& error) {
      refused = std::string(error.what()).find("external thread") != std::string::npos;
    }
    return BatchOf(schema_, {{1}});
  }
  void RequestCancel() noexcept override {}
  Session& session;
  const Schema schema_{{{"k", Type::Int64, false, {}}}, {}};
  bool first = true, refused = false;
};

void ASourceCannotRunOne() {
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1});
  Session session(runtime);
  Store(session, Numbers(4000, 100));
  const auto source = std::make_shared<Asking>(session);
  CHECK(session.FromSource(source).Collect().num_rows() == 1);
  CHECK(source->refused);
  CHECK(Stored(session).num_rows() == 4000);
}
}  // namespace

int main() {
  RandomChanges();
  PiecesShareColumns();
  NearlyEmptyBatchesAreJoined();
  FewRowsAreCopied();
  ChangesThatDoNotFit();
  StatementsShareStorage();
  AnEarlyEndChangesNothing();
  ASourceCannotRunOne();
  AnErrorOfTheApplicationStaysAsItIs();
}
