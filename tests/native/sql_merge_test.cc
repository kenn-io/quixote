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

// Makes the batches on this thread.
Table Apply(const Table& table, const sql::TableChanges& changes) {
  sql::StatementRunner run;
  run.build = [](size_t count, const sql::StatementRunner::MakeBatch& make) {
    const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
    std::vector<Batch> out;
    for (size_t i = 0; i < count; ++i) {
      out.push_back(make(budget, i));
      detail::ExportBatch(out.back());
    }
    return out;
  };
  return sql::ApplyChanges(table, changes, run);
}

// Random tables of several batches, against what the changes mean row by row. Pieces have 4 rows, and then only
// batches of one row are small, or 48, and then all are.
void RandomChanges() {
  std::mt19937 random(625);
  const auto below = [&](size_t n) { return static_cast<size_t>(random() % n); };
  const auto cell = [&] { return below(4) ? Cell(static_cast<int64_t>(below(100))) : Cell(); };
  size_t whole = 0, columns_shared = 0, gone = 0;
  for (int round = 0; round < 2000; ++round) {
    const auto piece_rows = std::array{4, 48}[below(2)];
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
    sql::TableChanges changes{table, {}, {below(2) == 1, below(2) == 1, below(2) == 1}, below(2) == 1};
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

    const auto next = Apply(table, changes);
    kept.insert(kept.end(), added.begin(), added.end());
    CHECK(next.schema() == kSchema);
    CHECK(RowsOf(next) == kept);

    // Where a batch has no change and is not small, the new version has the same one.
    std::map<const std::byte*, const Batch*> now;
    for (const auto& batch : next.batches()) now.emplace(Storage(batch, 0), &batch);
    size_t place = 0;
    for (const auto& batch : batches) {
      const auto begin = touched.begin() + static_cast<std::ptrdiff_t>(place), end = begin + static_cast<std::ptrdiff_t>(batch.num_rows());
      place += batch.num_rows();
      if (batch.num_rows() < 2 || piece_rows != 4) continue;
      if (std::find(begin, end, true) == end) {
        const auto same = now.find(Storage(batch, 0));
        CHECK(same != now.end() && same->second->num_rows() == batch.num_rows());
        for (size_t c = 0; c < 3; ++c) CHECK(Storage(*same->second, c) == Storage(batch, c));
        ++whole;
      }
    }
    const bool removes = std::ranges::any_of(rows, [](const Row& row) { return row[1] == 1; });
    if (!removes && !old.empty() && !changes.updated[0] && piece_rows == 4) {
      CHECK(batches.front().num_rows() < 2 || now.contains(Storage(batches.front(), 0)));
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
  std::vector<Row> rows;
  for (int64_t k = 0; k < 12; ++k) rows.push_back({k, 10 + k, 20 + k});
  const auto batch = BatchOf(kSchema, rows, 1);
  const auto table = Table::FromBatches(kSchema, {batch});
  const sql::TableChanges changes{Table::FromBatches(schema, {BatchOf(schema, {{1, 1, {}}, {4, 0, -1}}, 2)}), {1}, {false, true, false}};
  const auto next = Apply(table, changes);
  rows[4][1] = -1;
  rows.erase(rows.begin() + 1);
  CHECK(RowsOf(next) == rows);
  CHECK(next.batches().size() == 3);
  for (const size_t c : {0, 2}) {
    CHECK(Storage(next.batches()[1], c) == Storage(batch, c) + 3 * 8);
    CHECK(Storage(next.batches()[2], c) == Storage(batch, c) + 6 * 8);
  }
  CHECK(Storage(next.batches()[2], 1) == Storage(batch, 1) + 6 * 8);

  // Where every row changes, the new values are taken as they are. Those of the second piece are in two batches.
  const auto values = BatchOf(schema, {{0, 0, 1}, {1, 0, 2}, {2, 0, 3}, {3, 0, 4}, {4, 0, 5}}, 1);
  const auto behind = BatchOf(schema, {{5, 0, 6}, {6, 0, 7}, {7, 0, 8}, {8, 0, 9}, {9, 0, 10}, {10, 0, 11}, {11, 0, 12}});
  const sql::TableChanges all{Table::FromBatches(schema, {values, behind}), {1}, {false, true, false}};
  const auto replaced = Apply(table, all);
  CHECK((Values(replaced, 1) == std::vector<Cell>{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}));
  CHECK(Storage(replaced.batches()[0], 1) == Storage(values, 2) && Storage(replaced.batches()[2], 1) == Storage(behind, 2) + 8);
  CHECK(Storage(replaced.batches()[2], 0) == Storage(batch, 0) + 6 * 8);
  sql::rewrite_piece_rows = 65536;
}

void NearlyEmptyBatchesAreJoined() {
  sql::rewrite_piece_rows = 16;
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
  const auto next = Apply(Table::FromBatches(kSchema, batches),
                                 {Table::FromBatches(schema, {BatchOf(schema, changes)}), {}, {false, false, false}});
  CHECK(next.num_rows() == 12 && next.batches().size() == 3);
  CHECK((RowsOf(Table::FromBatches(kSchema, {next.batches()[0]})) == std::vector<Row>{{0, {}, 0}, {10, {}, 1}, {20, {}, 2}}));
  CHECK(Storage(next.batches()[1], 0) == Storage(batches[3], 0));
  CHECK((RowsOf(Table::FromBatches(kSchema, {next.batches()[2]})) == std::vector<Row>{{40, {}, 4}}));
  sql::rewrite_piece_rows = 65536;
}

// UPDATE and DELETE join all small batches. A MERGE leaves those alone that it does not touch.
void SmallBatchesAreJoinedOrLeftAlone() {
  sql::rewrite_piece_rows = 64;
  std::vector<Batch> batches;
  for (int64_t b = 0; b < 10; ++b) batches.push_back(BatchOf(kSchema, {{b, b, b}, {b, b, b}, {b, b, b}, {b, b, b}}));
  const auto table = Table::FromBatches(kSchema, batches);
  const auto shared = [&](const Table& next) {
    return std::ranges::count_if(batches, [&](const Batch& old) {
      return std::ranges::any_of(next.batches(), [&](const Batch& batch) { return Storage(batch, 0) == Storage(old, 0) && batch.num_rows() == 4; });
    });
  };
  const Schema schema{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}, {"k", Type::Int64, true, {}},
                       {"v", Type::Int64, true, {}}, {"w", Type::Int64, true, {}}}, {}};
  const auto apply = [&](const std::vector<Batch>& rows, bool join_small) {
    return Apply(table, {Table::FromBatches(schema, rows), {0, 1, 2}, {false, true, false}, join_small});
  };
  const auto added = apply({BatchOf(schema, {{{}, 0, 9, 9, 9}})}, false);
  CHECK(added.num_rows() == 41 && shared(added) == 10);
  const auto nothing = apply({}, false);
  CHECK(nothing.num_rows() == 40 && shared(nothing) == 10);
  const auto one_value = BatchOf(schema, {{21, 0, 5, -1, 5}});
  const auto merged = apply({one_value}, false);
  CHECK(*RowsOf(merged)[21][1] == -1 && shared(merged) == 10);
  const auto updated = apply({one_value}, true);
  CHECK(RowsOf(updated) == RowsOf(merged) && updated.batches().size() == 1);
  sql::rewrite_piece_rows = 65536;
}

// A few rows of a large batch do not keep all of it, and a small batch stays where it has no neighbor to join.
void FewRowsAreCopied() {
  sql::rewrite_piece_rows = 128;
  const auto one = BatchOf(kSchema, {{0, 1, 1}});
  std::vector<Row> rows, changes;
  for (int64_t k = 0; k < 129; ++k) {
    rows.push_back({k, k, k});
    if (k < 128) changes.push_back({1 + k, 1});
  }
  const auto large = BatchOf(kSchema, rows);
  const auto table = Table::FromBatches(kSchema, {one, large, one});
  const Schema schema{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  const auto next = Apply(table, {Table::FromBatches(schema, {BatchOf(schema, changes)}), {}, {false, false, false}, true});
  CHECK((RowsOf(next) == std::vector<Row>{{0, 1, 1}, {128, 128, 128}, {0, 1, 1}}));
  CHECK(next.batches().size() == 1);
  CHECK(Storage(next.batches()[0], 0) != Storage(one, 0));

  const auto alone = Table::FromBatches(kSchema, {one, large});
  const auto same = Apply(alone, {Table::FromBatches(schema, {BatchOf(schema, {{5, 1}})}), {}, {false, false, false}});
  CHECK(same.num_rows() == 129);
  sql::rewrite_piece_rows = 65536;
}

// The rest of a large batch does not keep its storage, however many statements took the other rows away, and also if
// the last one did not touch the rows that stay. Where all of the storage is in use, nothing is copied.
void RestsLetGoOfTheirStorage() {
  sql::rewrite_piece_rows = 4;
  std::vector<Row> rows;
  for (int64_t k = 0; k < 40; ++k) rows.push_back({k, k, k});
  const auto large = BatchOf(kSchema, rows);
  const auto* begin = Storage(large, 0);
  const auto pinned = [&](const Table& table) {
    return std::ranges::count_if(table.batches(), [&](const Batch& b) { return Storage(b, 0) >= begin && Storage(b, 0) < begin + 40 * 8; });
  };
  const Schema schema{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  const auto remove = [&](const Table& table, int64_t from, int64_t to) {
    std::vector<Row> changes;
    for (auto place = from; place < to; ++place) changes.push_back({place, 1});
    return Apply(table, {Table::FromBatches(schema, {BatchOf(schema, changes)}), {}, {false, false, false}});
  };
  const auto split = remove(Table::FromBatches(kSchema, {large}), 20, 24);
  CHECK(split.num_rows() == 36 && split.batches().size() == 2 && pinned(split) == 2);
  const auto half = remove(split, 0, 20);  // the rows behind them are a batch of their own by now
  CHECK(half.num_rows() == 16 && pinned(half) == 1);
  const auto rest = remove(half, 0, 8);
  CHECK((RowsOf(rest) == std::vector<Row>(rows.begin() + 32, rows.end())));
  CHECK(pinned(rest) == 0);
  // Three statements that leave the last rows alone, which are a batch of their own from the first one on.
  auto table = remove(Table::FromBatches(kSchema, {large}), 32, 36);
  table = remove(table, 0, 16);
  CHECK(pinned(table) == 2);
  table = remove(table, 0, 16);
  CHECK((RowsOf(table) == std::vector<Row>(rows.begin() + 36, rows.end())));
  CHECK(pinned(table) == 0);

  // A row that gets a new value, where nearly all others go away, does not share its other columns.
  const Schema with_value{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  std::vector<Row> merged;
  for (int64_t place = 0; place < 33; ++place) merged.push_back({place, 1, {}});
  merged.push_back({39, 0, -1});
  const auto tail = Apply(Table::FromBatches(kSchema, {large}),
                          {Table::FromBatches(with_value, {BatchOf(with_value, merged)}), {1}, {false, true, false}});
  CHECK(tail.num_rows() == 7 && RowsOf(tail)[6] == (Row{39, -1, 39}));
  CHECK(tail.batches().size() == 2 && pinned(tail) == 0);

  // New values let go of the old ones in the same way, but the other columns are still in use.
  std::vector<Row> values;
  for (int64_t place = 0; place < 36; ++place) values.push_back({place, 0, -1});
  const auto updated = Apply(Table::FromBatches(kSchema, {large}),
                             {Table::FromBatches(with_value, {BatchOf(with_value, values)}), {1}, {false, true, false}});
  CHECK(updated.num_rows() == 40 && *RowsOf(updated)[35][1] == -1 && *RowsOf(updated)[36][1] == 36);
  CHECK(pinned(updated) == 10);
  for (const auto& b : updated.batches()) CHECK(Storage(b, 1) < Storage(large, 1) || Storage(b, 1) >= Storage(large, 1) + 40 * 8);
  sql::rewrite_piece_rows = 65536;
}

// The same for the elements of lists, where the lists that stay are empty.
void EmptyListsLetGoOfTheElements() {
  sql::rewrite_piece_rows = 4;
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
  const auto buffer = [&](const auto& values) { return detail::Buffer::Copy(budget, std::as_bytes(std::span(values))); };
  const auto type = Type::List(Type::Int64);
  detail::Column lists;
  lists.offsets = buffer(std::vector<int32_t>{0, 100, 200, 300, 400, 400, 400, 400, 400});
  lists.children = detail::NestedColumns::Make(budget, type, 400, [&](size_t) { return detail::Column(buffer(std::vector<int64_t>(400, 7))); });
  const Schema schema{{{"l", type, true, {}}}, {}};
  const auto table = Table::FromBatches(schema, {detail::MakeBatch(budget, schema, 8, std::span(&lists, 1))});
  const Schema places{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  const auto rest = Apply(table, {Table::FromBatches(places, {BatchOf(places, {{0, 1}, {1, 1}, {2, 1}, {3, 1}})}), {}, {false}});
  CHECK(rest.num_rows() == 4 && rest.batches().size() == 1);
  CHECK(detail::Columns(rest.batches()[0])[0].children->columns[0].values.capacity() < 1000);
  sql::rewrite_piece_rows = 65536;
}

// What came from outside goes away as a whole. So a column of it that is half in use has to be copied, too, if the others
// have only a small part in use.
void AnImportIsReleasedAsAWhole() {
  sql::rewrite_piece_rows = 4;
  struct Memory {
    std::vector<int64_t> keys = std::vector<int64_t>(8, 5);
    std::vector<int32_t> offsets{0, 500, 1000, 1500, 2000, 2000, 2000, 2000, 2000};
    std::vector<char> text = std::vector<char>(2000, 'x');
  };
  const Schema schema{{{"k", Type::Int64, true, {}}, {"s", Type::Utf8, true, {}}}, {}};
  const Schema places{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  const auto released_after = [&](int64_t first) {
    const auto memory = std::make_shared<Memory>();
    std::optional<Table> table;
    {
      const auto ledger = std::make_shared<detail::MemoryLedger>();
      const auto budget = std::make_shared<detail::QueryBudget>(ledger, uint64_t{1} << 20);
      const auto import = [&](const auto& values) { return detail::Buffer::Import(ledger, memory, std::as_bytes(std::span(values))); };
      detail::Column text(import(memory->text));
      text.offsets = import(memory->offsets);
      const std::vector<detail::Column> columns{detail::Column(import(memory->keys)), text};
      // A stored table has views for the ledger of its own runtime.
      detail::BudgetResource scratch(budget);
      const auto other = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
      table = Table::FromBatches(schema, {detail::ImportBatch(other, &scratch, detail::MakeBatch(budget, schema, 8, columns))});
    }
    std::vector<Row> removed;
    for (auto place = first; place < first + 4; ++place) removed.push_back({place, 1});
    table = Apply(*table, {Table::FromBatches(places, {BatchOf(places, removed)}), {}, {false, false}});
    CHECK(table->num_rows() == 4 && Values(*table, 0) == std::vector<Cell>(4, 5));
    return memory.use_count() == 1;
  };
  CHECK(released_after(0));   // the empty texts stay
  CHECK(!released_after(4));  // the long ones, which are nearly all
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
      (void)Apply(table, changes);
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
  sql::rewrite_piece_rows = 8;  // so that no batch is too small to share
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

// Which columns of a small rest are copied depends on how much of the storage of each one is still in use.
void EachColumnLetsGoOfItsStorage() {
  sql::rewrite_piece_rows = 64;
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1});
  Session session(runtime);
  const auto column = [](const Table& table, size_t batch, size_t c) { return detail::Columns(table.batches()[batch])[c]; };
  // Nothing of the long texts is in use behind the first 64 rows, but half of the numbers.
  session.Execute("CREATE TABLE t AS SELECT k, CASE WHEN k < 64 THEN repeat('x', 500) ELSE '' END AS s FROM range(128) r(k)");
  const auto before = Stored(session);
  CHECK(before.batches().size() == 1);
  CHECK(column(before, 0, 1).values.capacity() >= 32000);
  CHECK(session.Execute("DELETE FROM t WHERE k < 64").rows_affected == 64);
  const auto rest = Stored(session);
  CHECK(rest.num_rows() == 64 && rest.batches().size() == 1);
  CHECK(column(rest, 0, 0).values.storage().origin == column(before, 0, 0).values.storage().origin);
  CHECK(column(rest, 0, 1).values.capacity() < 1000);

  // One bit of a large bitmap is less than a byte.
  session.Execute("CREATE OR REPLACE TABLE t AS SELECT k = 4096 AS b FROM range(4097) r(k)");
  const auto bits = column(Stored(session), 0, 0).values;
  CHECK(session.Execute("DELETE FROM t WHERE NOT b").rows_affected == 4096);
  CHECK(Stored(session).num_rows() == 1 && column(Stored(session), 0, 0).values.storage().origin != bits.storage().origin);

  // The last 8 numbers are copied, because the others get new values, but not the long texts beside them.
  session.Execute("CREATE OR REPLACE TABLE t AS SELECT k, k * 2 AS v, CASE WHEN k < 64 THEN '' ELSE repeat('x', 500) END AS s FROM range(72) r(k)");
  const auto wide = Stored(session);
  CHECK(wide.batches().size() == 1);
  CHECK(session.Execute("UPDATE t SET v = -1 WHERE k = 3").rows_affected == 1);
  const auto next = Stored(session);
  CHECK(next.num_rows() == 72 && next.batches().size() == 2);
  for (size_t b = 0; b < 2; ++b) {
    CHECK(column(next, b, 0).values.storage().origin == column(wide, 0, 0).values.storage().origin);
    CHECK(column(next, b, 1).values.storage().origin != column(wide, 0, 1).values.storage().origin);
    CHECK(column(next, b, 2).values.storage().origin == column(wide, 0, 2).values.storage().origin);
  }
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
  SmallBatchesAreJoinedOrLeftAlone();
  FewRowsAreCopied();
  RestsLetGoOfTheirStorage();
  EmptyListsLetGoOfTheElements();
  AnImportIsReleasedAsAWhole();
  ChangesThatDoNotFit();
  StatementsShareStorage();
  EachColumnLetsGoOfItsStorage();
  AnEarlyEndChangesNothing();
  ASourceCannotRunOne();
  AnErrorOfTheApplicationStaysAsItIs();
}
