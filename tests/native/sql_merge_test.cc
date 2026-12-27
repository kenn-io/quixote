// SPDX-License-Identifier: MIT
// How MERGE makes the new version of a table: which storage it shares, and what is left of one that ends early.
#include <algorithm>
#include <condition_variable>
#include <functional>
#include <map>
#include <mutex>
#include <numeric>
#include <random>
#include <set>
#include <utility>

#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "run_test.h"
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

// Makes the batches on this thread, with a limit for the memory of all of them together.
Table Apply(const Table& table, const sql::TableChanges& changes, uint64_t left = 1 << 20) {
  sql::StatementRunner run;
  run.build = [&](size_t count, const sql::StatementRunner::MakeBatch& make) {
    const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), left);
    std::vector<Batch> out;
    for (size_t i = 0; i < count; ++i) out.push_back(make(budget, i));
    for (const auto& batch : out) detail::ExportBatch(batch);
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
    std::vector<size_t> offsets;
    std::vector<Row> old;
    for (size_t b = below(5); b-- > 0;) {
      std::vector<Row> rows(below(12));
      for (auto& row : rows) row = {static_cast<int64_t>(below(100)), cell(), cell()};
      offsets.push_back(below(9));
      batches.push_back(BatchOf(kSchema, rows, offsets.back()));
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

    // Where a batch has no change and is not small, the new version has the same one, unless the rows without a change
    // need less than a quarter of what they keep.
    size_t needed = 0, kept_rows = 0;
    for (size_t b = 0, first = 0; b < batches.size(); first += batches[b++].num_rows()) {
      const size_t in_batch = batches[b].num_rows();
      size_t same = 0;
      for (size_t begin = 0; begin < in_batch; begin += 4) {
        const auto piece = touched.begin() + static_cast<std::ptrdiff_t>(first + begin);
        const auto length = std::min<size_t>(4, in_batch - begin);
        if (std::none_of(piece, piece + static_cast<std::ptrdiff_t>(length), std::identity())) same += length;
      }
      needed += same;
      if (same) kept_rows += in_batch + offsets[b];
    }
    const bool shares = piece_rows == 4 && !changes.tidy && 4 * needed >= kept_rows + 4;
    std::map<const std::byte*, const Batch*> now;
    for (const auto& batch : next.batches()) now.emplace(Storage(batch, 0), &batch);
    size_t place = 0;
    for (const auto& batch : batches) {
      const auto begin = touched.begin() + static_cast<std::ptrdiff_t>(place), end = begin + static_cast<std::ptrdiff_t>(batch.num_rows());
      place += batch.num_rows();
      if (batch.num_rows() < 2 || !shares) continue;
      if (std::find(begin, end, true) == end) {
        const auto same = now.find(Storage(batch, 0));
        CHECK(same != now.end() && same->second->num_rows() == batch.num_rows());
        for (size_t c = 0; c < 3; ++c) CHECK(Storage(*same->second, c) == Storage(batch, c));
        ++whole;
      }
    }
    const bool removes = std::ranges::any_of(rows, [](const Row& row) { return row[1] == 1; });
    if (!removes && !old.empty() && !changes.updated[0] && shares) {
      CHECK(batches.front().num_rows() < 2 || now.contains(Storage(batches.front(), 0)));
      ++columns_shared;
    }
    gone += removes;
  }
  CHECK(whole > 100 && columns_shared > 50 && gone > 100);  // each of these cases came up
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
  const auto apply = [&](const std::vector<Batch>& rows, bool tidy) {
    return Apply(table, {Table::FromBatches(schema, rows), {0, 1, 2}, {false, true, false}, tidy});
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

// What a DELETE leaves of a table does not keep its old storage, however many statements took the other rows away, and
// also if the last one did not touch the rows that stay. As long as they need a quarter of it, nothing is copied.
void OldStorageIsReleased() {
  sql::rewrite_piece_rows = 4;
  std::vector<Row> rows;
  for (int64_t k = 0; k < 40; ++k) rows.push_back({k, k, k});
  const auto large = BatchOf(kSchema, rows);
  const auto* begin = Storage(large, 0);
  const auto pinned = [&](const Table& table) {
    return std::ranges::count_if(table.batches(), [&](const Batch& b) { return Storage(b, 0) >= begin && Storage(b, 0) < begin + 40 * 8; });
  };
  const Schema schema{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  const auto remove = [&](const Table& table, int64_t from, int64_t to, bool tidy = true) {
    std::vector<Row> changes;
    for (auto place = from; place < to; ++place) changes.push_back({place, 1});
    return Apply(table, {Table::FromBatches(schema, {BatchOf(schema, changes)}), {}, {false, false, false}, tidy});
  };
  const auto split = remove(Table::FromBatches(kSchema, {large}), 20, 24);
  CHECK(split.num_rows() == 36 && split.batches().size() == 2 && pinned(split) == 2);
  const auto half = remove(split, 0, 20);  // the rows behind them are a batch of their own by now
  CHECK(half.num_rows() == 16 && pinned(half) == 1);
  const auto rest = remove(half, 0, 8);
  CHECK((RowsOf(rest) == std::vector<Row>(rows.begin() + 32, rows.end())));
  CHECK(pinned(rest) == 0 && rest.batches().size() == 2);
  // Three statements that leave the last rows alone, which are a batch of their own from the first one on.
  auto table = remove(Table::FromBatches(kSchema, {large}), 32, 36);
  table = remove(table, 0, 16);
  CHECK(pinned(table) == 2);
  CHECK(pinned(remove(table, 0, 16, false)) == 0);  // also in a MERGE, if it changes so much
  table = remove(table, 0, 16);
  CHECK((RowsOf(table) == std::vector<Row>(rows.begin() + 36, rows.end())));
  CHECK(pinned(table) == 0);
  sql::rewrite_piece_rows = 65536;
}

// SET v = v gives a column values that are in its old storage. The statement takes them for new ones, but the next one
// must not rely on that.
void OldValuesCountAgain() {
  sql::rewrite_piece_rows = 8;
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
  const std::vector<int64_t> fives(240, 5);
  const auto numbers = [&](size_t count) { return detail::Buffer::Copy(budget, std::as_bytes(std::span(fives).first(count))); };
  // The 40 rows need 640 bytes and keep 2240, most of them for v.
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const std::vector<detail::Column> columns{detail::Column(numbers(40)), detail::Column(numbers(240))};
  const auto old = Table::FromBatches(schema, {detail::MakeBatch(budget, schema, 40, columns)});
  const auto* origin = columns[1].values.storage().origin;

  const Schema places{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  std::vector<Row> all, some;
  for (int64_t place = 0; place < 40; ++place) all.push_back({place, 0});
  for (int64_t place = 0; place < 8; ++place) some.push_back({place, 1});
  const auto rows = BatchOf(places, all);
  auto fields = places.fields;
  fields.push_back(schema.fields[1]);
  const Schema with_value{fields, {}};
  const auto of_statement = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
  const auto same = detail::MakeBatch(of_statement, with_value, 40, std::array{detail::Columns(rows)[0], detail::Columns(rows)[1], columns[1]});
  const auto updated = Apply(old, {Table::FromBatches(with_value, {same}), {1}, {false, true}, true});
  CHECK(detail::Columns(updated.batches()[0])[1].values.storage().origin == origin);
  // The 512 bytes of 32 rows are less than a quarter of the 2240.
  const auto rest = Apply(updated, {Table::FromBatches(places, {BatchOf(places, some)}), {}, {false, false}, true});
  CHECK(rest.num_rows() == 32);
  for (const auto& batch : rest.batches()) CHECK(detail::Columns(batch)[1].values.storage().origin != origin);
  sql::rewrite_piece_rows = 65536;
}

// After any number of statements in a row, a table keeps at most four times what its rows need. Its first batches have
// storage of their own, or are parts of the same values from outside.
void StorageIsBounded() {
  std::mt19937 random(683);
  const auto below = [&](int64_t n) { return static_cast<int64_t>(random() % static_cast<uint64_t>(n)); };
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const Schema changed{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  int close = 0;
  for (int round = 0; round < 300; ++round) {
    sql::rewrite_piece_rows = std::array{4, 16}[below(2)];
    const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
    const auto values = std::make_shared<std::vector<int64_t>>(400, 5);
    std::vector<Batch> batches;
    const bool parts = below(2);
    for (int64_t at = 0; at < 200;) {
      const auto rows = std::min<int64_t>(200 - at, 1 + below(80));
      std::vector<detail::Column> columns;
      for (const int64_t begin : {0, 200}) {
        const auto all = std::as_bytes(std::span(*values).subspan(static_cast<size_t>(begin)));
        if (parts) {
          const auto owner = std::make_shared<std::shared_ptr<std::vector<int64_t>>>(values);  // each batch has its own
          columns.emplace_back(detail::Buffer::Import(budget->state()->ledger, owner, all.first(static_cast<size_t>(8 * (at + rows)))));
          columns.back().offset = static_cast<uint64_t>(at);
        } else {
          columns.emplace_back(detail::Buffer::Copy(budget, all.first(static_cast<size_t>(8 * rows))));
        }
      }
      batches.push_back(detail::MakeBatch(budget, schema, static_cast<uint64_t>(rows), columns));
      at += rows;
    }
    auto table = Table::FromBatches(schema, batches);
    while (table.num_rows()) {
      const auto rows = static_cast<int64_t>(table.num_rows());
      const bool removes = below(3);
      std::vector<Row> changes;
      const auto from = below(rows), some = 1 + below(below(2) ? 4 : rows), step = 1 + below(3);
      for (auto place = from; place < std::min(rows, from + some); place += step) changes.push_back({place, removes, removes ? Cell() : Cell(6)});
      // New values have storage of the statement, which has a budget of its own.
      const auto of_statement = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
      const auto with_new = BatchOf(changed, changes);
      const std::vector<int64_t> six(changes.size(), 6);
      auto columns = std::vector(detail::Columns(with_new).begin(), detail::Columns(with_new).end());
      if (!removes) columns[2] = detail::Column(detail::Buffer::Copy(of_statement, std::as_bytes(std::span(six))));
      auto batch = detail::MakeBatch(of_statement, changed, changes.size(), columns);
      if (const auto old = table.batches()[random() % table.batches().size()]; !removes && below(3) == 0) {
        // As in SET v = k or SET v = v: the new values are old storage. They are for the rows of one batch.
        int64_t first = 0;
        for (const auto& b : table.batches()) {
          if (detail::Columns(b)[0].values.data() == detail::Columns(old)[0].values.data() && detail::Columns(b)[0].offset == detail::Columns(old)[0].offset) break;
          first += static_cast<int64_t>(b.num_rows());
        }
        changes.clear();
        for (int64_t row = 0; row < static_cast<int64_t>(old.num_rows()); ++row) changes.push_back({first + row, 0, 0});
        const auto places = BatchOf(changed, changes);
        columns = {detail::Columns(places)[0], detail::Columns(places)[1], detail::Columns(old)[random() % 2]};
        batch = detail::MakeBatch(of_statement, changed, old.num_rows(), columns);
      }
      const size_t updated = random() % 2;
      table = Apply(table, {Table::FromBatches(changed, {batch}), {updated}, {updated == 0, updated == 1}, true});
      CHECK(static_cast<int64_t>(table.num_rows()) == rows - (removes ? static_cast<int64_t>(changes.size()) : 0));
      std::map<const void*, size_t> kept;
      for (const auto& batch : table.batches())
        for (const auto& column : detail::Columns(batch)) {
          const auto part = column.values.storage();
          kept[part.data] = std::max(kept[part.data], part.bytes);
        }
      size_t sum = 0;
      for (const auto& [data, bytes] : kept) sum += bytes;
      CHECK(sum <= 4 * 16 * table.num_rows());
      close += sum > 2 * 16 * table.num_rows();
    }
  }
  CHECK(close > 300);  // it is not that everything is copied each time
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
  const auto rest = Apply(table, {Table::FromBatches(places, {BatchOf(places, {{0, 1}, {1, 1}, {2, 1}, {3, 1}})}), {}, {false}, true});
  CHECK(rest.num_rows() == 4 && rest.batches().size() == 1);
  CHECK(detail::Columns(rest.batches()[0])[0].children->columns[0].values.storage().bytes < 1000);
  sql::rewrite_piece_rows = 65536;
}

// What came from outside goes away as a whole. So a short column of it must not stay in use when the long one beside it
// is gone, or when other batches of the same import are.
void AnImportIsReleasedAsAWhole() {
  sql::rewrite_piece_rows = 4;
  struct Memory {
    std::vector<int64_t> keys = std::vector<int64_t>(8, 5);
    std::vector<int32_t> offsets{0, 500, 1000, 1500, 2000, 2000, 2000, 2000, 2000};
    std::vector<char> text = std::vector<char>(2000, 'x');
  };
  const Schema schema{{{"k", Type::Int64, true, {}}, {"s", Type::Utf8, true, {}}}, {}};
  const auto released_after = [&](uint64_t rows_in_a_batch, const sql::TableChanges& changes) {
    const auto memory = std::make_shared<Memory>();
    std::vector<Batch> batches;
    {
      const auto ledger = std::make_shared<detail::MemoryLedger>();
      const auto budget = std::make_shared<detail::QueryBudget>(ledger, uint64_t{1} << 20);
      const auto import = [&](const auto& values) { return detail::Buffer::Import(ledger, memory, std::as_bytes(std::span(values))); };
      detail::Column keys(import(memory->keys)), text(import(memory->text));
      text.offsets = import(memory->offsets);
      // A stored table has views for the ledger of its own runtime.
      detail::BudgetResource scratch(budget);
      const auto other = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
      for (keys.offset = text.offset = 0; keys.offset < 8; keys.offset = text.offset += rows_in_a_batch)
        batches.push_back(detail::ImportBatch(other, &scratch, detail::MakeBatch(budget, schema, rows_in_a_batch, std::array{keys, text})));
    }
    const auto next = Apply(Table::FromBatches(schema, std::exchange(batches, {})), changes);
    CHECK(next.num_rows() >= 4 && Values(next, 0) == std::vector<Cell>(next.num_rows(), 5));
    return memory.use_count() == 1;
  };
  const Schema places{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  const auto remove = [&](int64_t first) {
    std::vector<Row> removed;
    for (auto place = first; place < first + 4; ++place) removed.push_back({place, 1});
    return sql::TableChanges{Table::FromBatches(places, {BatchOf(places, removed)}), {}, {false, false}, true};
  };
  for (const uint64_t rows_in_a_batch : {8, 4}) {
    CHECK(released_after(rows_in_a_batch, remove(0)));   // the empty texts stay
    CHECK(!released_after(rows_in_a_batch, remove(4)));  // the long ones, which are nearly all
  }
  // Every text gets a new value, and only the short column is shared.
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
  const auto change = BatchOf(places, {{0, 0}, {1, 0}, {2, 0}, {3, 0}, {4, 0}, {5, 0}, {6, 0}, {7, 0}});
  const auto columns = detail::Columns(change);
  detail::Column empty;
  const std::vector<int32_t> zeros(9);
  empty.offsets = detail::Buffer::Copy(budget, std::as_bytes(std::span(zeros)));
  auto fields = places.fields;
  fields.push_back(schema.fields[1]);
  const Schema with_text{fields, {}};
  CHECK(released_after(8, {Table::FromBatches(with_text, {detail::MakeBatch(budget, with_text, 8, std::array{columns[0], columns[1], empty})}),
                           {1}, {false, true}, true}));
  // The same if the new values are the old ones, as in SET k = k.
  const auto memory = std::make_shared<Memory>();
  const auto ledger = std::make_shared<detail::MemoryLedger>();
  const auto import = [&](const auto& values) { return detail::Buffer::Import(ledger, memory, std::as_bytes(std::span(values))); };
  std::optional<Table> table;
  {
    const auto places_of_two = BatchOf(places, {{0, 0}, {1, 0}});
    detail::Column keys(import(memory->keys)), text(import(memory->text));
    text.offsets = import(memory->offsets);
    keys.offset = text.offset = 6;  // two empty texts
    const auto two = detail::MakeBatch(budget, schema, 2, std::array{keys, text});
    auto with_key = places.fields;
    with_key.push_back(schema.fields[0]);
    const Schema of_change{with_key, {}};
    const auto same = detail::MakeBatch(budget, of_change, 2, std::array{detail::Columns(places_of_two)[0], detail::Columns(places_of_two)[1], keys});
    table = Apply(Table::FromBatches(schema, {two}), {Table::FromBatches(of_change, {same}), {0}, {true, false}, true});
  }
  CHECK((Values(*table, 0) == std::vector<Cell>{5, 5}));
  CHECK(memory.use_count() == 1);
  sql::rewrite_piece_rows = 65536;
}

// Imports of two batches can share a buffer, and still each has long texts of its own. When all texts are replaced, both
// imports go away, also in a MERGE, although it replaces only one of three columns.
void ImportsThatShareABuffer() {
  sql::rewrite_piece_rows = 4;
  const std::vector<int64_t> numbers(8, 5);
  const Schema schema{{{"a", Type::Int64, true, {}}, {"b", Type::Int64, true, {}}, {"s", Type::Utf8, true, {}}}, {}};
  struct Texts {
    std::vector<char> bytes;
    std::vector<int32_t> offsets;
  };
  std::vector<std::shared_ptr<Texts>> owners;
  std::vector<Batch> batches;
  const auto ledger = std::make_shared<detail::MemoryLedger>();
  const auto budget = std::make_shared<detail::QueryBudget>(ledger, uint64_t{1} << 20);
  for (const int32_t length : {1, 500}) {
    const auto texts = std::make_shared<Texts>(Texts{std::vector<char>(static_cast<size_t>(8 * length), 'x'), {}});
    for (int32_t row = 0; row <= 8; ++row) texts->offsets.push_back(row * length);
    const auto import = [&](const auto& values) { return detail::Buffer::Import(ledger, texts, std::as_bytes(std::span(values))); };
    detail::Column text(import(texts->bytes));
    text.offsets = import(texts->offsets);
    const detail::Column number(import(numbers));
    batches.push_back(detail::MakeBatch(budget, schema, 8, std::array{number, number, text}));
    owners.push_back(texts);
  }
  const Schema places{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  std::vector<Row> all;
  for (int64_t place = 0; place < 16; ++place) all.push_back({place, 0});
  const auto rows = BatchOf(places, all);
  detail::Column empty;
  const std::vector<int32_t> zeros(17);
  empty.offsets = detail::Buffer::Copy(budget, std::as_bytes(std::span(zeros)));
  auto fields = places.fields;
  fields.push_back(schema.fields[2]);
  const Schema with_text{fields, {}};
  const auto new_texts = detail::MakeBatch(budget, with_text, 16, std::array{detail::Columns(rows)[0], detail::Columns(rows)[1], empty});
  const auto table = Table::FromBatches(schema, std::exchange(batches, {}));
  for (const bool tidy : {true, false}) {
    const auto next = Apply(table, {Table::FromBatches(with_text, {new_texts}), {2}, {false, false, true}, tidy});
    CHECK(Values(next, 1) == std::vector<Cell>(16, 5));
    for (const auto& batch : next.batches())
      for (const auto& column : detail::Columns(batch))
        for (const auto& owner : owners) CHECK(column.values.storage().origin != owner.get() && column.offsets.storage().origin != owner.get());
  }
  sql::rewrite_piece_rows = 65536;
}

// No statement needs a larger memory limit because it would like to copy rows, also if its new values are much longer than
// the old ones.
void ACopyNeedsNoLargerLimit() {
  sql::rewrite_piece_rows = 4;
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
  const auto texts = [&](size_t count, size_t length) {
    const std::vector<char> bytes(count * length, 'x');
    std::vector<int32_t> offsets;
    for (size_t row = 0; row <= count; ++row) offsets.push_back(static_cast<int32_t>(row * length));
    detail::Column text(detail::Buffer::Copy(budget, std::as_bytes(std::span(bytes))));
    text.offsets = detail::Buffer::Copy(budget, std::as_bytes(std::span(offsets)));
    return text;
  };
  // 200 numbers in storage for 4000, and in every piece one of four texts of 20 bytes becomes one of 1000.
  const std::vector<int64_t> numbers(4000, 5);
  const Schema schema{{{"k", Type::Int64, true, {}}, {"s", Type::Utf8, true, {}}}, {}};
  const std::array columns{detail::Column(detail::Buffer::Copy(budget, std::as_bytes(std::span(numbers)))), texts(200, 20)};
  const auto* origin = columns[0].values.storage().origin;
  const auto batch = detail::MakeBatch(budget, schema, 200, columns);
  std::vector<Row> rows;
  for (int64_t place = 0; place < 200; place += 4) rows.push_back({place, 0});
  Schema with_text{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  const auto places = BatchOf(with_text, rows);
  with_text.fields.push_back(schema.fields[1]);
  const auto longer = detail::MakeBatch(budget, with_text, 50, std::array{detail::Columns(places)[0], detail::Columns(places)[1], texts(50, 1000)});
  sql::TableChanges changes{Table::FromBatches(with_text, {longer}), {1}, {false, true}};
  const auto smallest = [&](bool adds_up) {
    auto table = Table::FromBatches(schema, {batch});
    if (!adds_up) detail::SetSpareBytes(table, 1 << 30);
    for (uint64_t left = 1024;; left += 256) {
      try {
        CHECK(Apply(table, changes, left).num_rows() == 200);
        return left;
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
      }
    }
  };
  for (const bool tidy : {false, true}) {
    changes.tidy = tidy;
    CHECK(smallest(true) == smallest(false));
    // With enough memory it does copy.
    const auto next = Apply(Table::FromBatches(schema, {batch}), changes);
    for (const auto& b : next.batches()) CHECK(detail::Columns(b)[0].values.storage().origin != origin);
  }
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

// Many statements in a row copy a table only when most of its storage has become useless, and not each time.
void FewStatementsCopyTheTable() {
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1});
  Session session(runtime);
  const auto count = [&](const std::string& make, uint64_t piece_rows, int statements, const auto& statement) {
    sql::rewrite_piece_rows = piece_rows;
    session.Execute("CREATE OR REPLACE TABLE t AS " + make);
    int copies = 0;
    for (int i = 0; i < statements; ++i) {
      const auto before = Stored(session);
      std::set<const std::byte*> old;
      for (const auto& batch : before.batches()) old.insert(detail::Columns(batch)[0].values.data());
      session.Execute(statement(i));
      const auto after = Stored(session);
      copies += std::ranges::none_of(after.batches(), [&](const Batch& b) { return old.contains(detail::Columns(b)[0].values.data()); });
    }
    sql::rewrite_piece_rows = 65536;
    return copies;
  };
  // The oldest rows go away, one of 40 each time: a copy when more than 30 of them are gone, one more when most of the
  // rest is, and the last statement leaves nothing.
  const auto oldest = [](int i) { return "DELETE FROM t WHERE k < " + std::to_string(4 * (i + 1)); };
  const auto copies = count("SELECT k, k * 2 AS v FROM range(160) r(k)", 4, 40, oldest);
  CHECK(copies >= 2 && copies <= 4);
  // After a copy, storage is about as large as what is in it, also that of single bits and of empty texts.
  const auto value = [](int i) { return "UPDATE t SET v = " + std::to_string(i) + " WHERE b"; };
  for (const auto* rows : {"1", "3", "70"})
    for (const auto* text : {"''", "'a'", "NULL"})
      CHECK(count("SELECT k = 0 AS b, " + std::string(text) + " || '' AS s, 0 AS v FROM range(" + rows + ") r(k)", 65536, 5, value) == 0);
}

// Adding up can take longer than a small MERGE. So it does that only when half of the values were made anew since the last
// time, also by other statements.
void AMergeWaitsToAddUp() {
  sql::rewrite_piece_rows = 4;
  auto runtime = MakeTestRuntime({.cpu_threads = 1, .io_threads = 1});
  Session session(runtime);
  // 200 rows in storage for 4000.
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), uint64_t{1} << 20);
  std::vector<int64_t> numbers(4000);
  std::iota(numbers.begin(), numbers.end(), 0);
  const detail::Column column(detail::Buffer::Copy(budget, std::as_bytes(std::span(numbers))));
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const auto large = Table::FromBatches(schema, {detail::MakeBatch(budget, schema, 200, std::array{column, column})});
  const auto* origin = column.values.storage().origin;
  const auto statements = [&](const std::string& between, int64_t rows_in_between) {
    Store(session, large);
    for (int count = 1;; ++count) {
      CHECK(count < 60);
      const auto k = std::to_string(4 * count);
      CHECK(session.Execute("MERGE INTO t USING (VALUES (" + k + ")) s(k) ON t.k = s.k WHEN MATCHED THEN DELETE").rows_affected == 1);
      const auto now = Stored(session);
      CHECK(static_cast<int64_t>(now.num_rows()) == 200 - count + (count - 1) * rows_in_between);
      if (std::ranges::none_of(now.batches(), [&](const Batch& b) { return detail::Columns(b)[0].values.storage().origin == origin; })) return count;
      if (!between.empty()) session.Execute(between);
    }
  };
  // Each makes the other three of four rows anew.
  CHECK(statements("", 0) == 23);
  // Sixteen INSERTs of a row join 32 rows that were there, so 17 * 8 + 32 * 2 are half of the 400 values.
  CHECK(statements("INSERT INTO t VALUES (-1, 0)", 1) == 17);
  // An UPDATE does not wait.
  Store(session, large);
  session.Execute("UPDATE t SET v = -1 WHERE k = 4");
  const auto updated = Stored(session);
  for (const auto& batch : updated.batches()) CHECK(detail::Columns(batch)[0].values.storage().origin != origin);

  // A MERGE that has no memory for a copy shares the rows, as it needs little for that.
  const Schema places{{{"place", Type::Int64, true, {}}, {"removed", Type::Boolean, false, {}}}, {}};
  std::vector<Row> most;
  for (int64_t place = 0; place < 120; ++place) most.push_back({place, 1});
  const sql::TableChanges changes{Table::FromBatches(places, {BatchOf(places, most)}), {}, {false, false}};
  for (const uint64_t left : {1200, 100000}) {
    const auto rest = Apply(large, changes, left);
    CHECK(rest.num_rows() == 80);
    CHECK((detail::Columns(rest.batches()[0])[0].values.storage().origin == origin) == (left == 1200));
  }
  sql::rewrite_piece_rows = 65536;
}

// An INSERT passes on how many values were made anew since somebody added up, whether it joins small batches or not. The
// rows that it joins count as well, because their old storage can be a part of an import.
void AnInsertCountsWhatItJoins() {
  sql::rewrite_piece_rows = 4;
  auto runtime = MakeTestRuntime({.cpu_threads = 1, .io_threads = 1});
  Session session(runtime);
  const auto count = [&] { return -detail::SpareBytes(Stored(session)); };
  Store(session, Numbers(400, 100));
  CHECK(count() == 0);
  session.Execute("MERGE INTO t USING (VALUES (5)) s(k) ON t.k = s.k WHEN MATCHED THEN DELETE");
  CHECK(count() == 4 * 3);
  // One row does not join the 100 before it, the next one joins the first, and a third is alone again.
  for (const int64_t values : {12, 12 + 3, 12 + 3}) {
    session.Execute("INSERT INTO t VALUES (1000, 1, 1)");
    CHECK(count() == values);
  }
  detail::joined_batch_bytes = 0;  // and now none is joined
  session.Execute("INSERT INTO t VALUES (1000, 1, 1)");
  const auto appended = Stored(session);
  CHECK(count() == 15 && appended.batches().back().num_rows() == 1);
  detail::joined_batch_bytes = 1 << 20;
  // An UPDATE adds up, and then rows with storage that nobody has looked at follow.
  session.Execute("UPDATE t SET v = 0 WHERE k = 7");
  CHECK(count() < 0);
  session.Execute("INSERT INTO t VALUES (1000, 1, 1)");
  CHECK(count() >= 0);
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

// Nobody can see a profile of a statement that returns no rows, so none is made, which would take memory.
void NoProfileIsMade() {
  const auto peak = [](bool profile) {
    auto runtime = MakeTestRuntime({.cpu_threads = 1, .io_threads = 1});
    Session session(runtime);
    Store(session, Numbers(400, 100));
    ExecutionOptions options;
    options.profile = profile;
    CHECK(session.Execute("UPDATE t SET v = v + 1 WHERE w < 3", {}, options).rows_affected == 172);
    const auto stats = runtime->stats();
    return std::pair(stats.peak_held_bytes, stats.peak_working_bytes);
  };
  CHECK(peak(true) == peak(false));
}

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
  RUN(RandomChanges());
  RUN(PiecesShareColumns());
  RUN(NearlyEmptyBatchesAreJoined());
  RUN(SmallBatchesAreJoinedOrLeftAlone());
  RUN(FewRowsAreCopied());
  RUN(OldStorageIsReleased());
  RUN(OldValuesCountAgain());
  RUN(StorageIsBounded());
  RUN(EmptyListsLetGoOfTheElements());
  RUN(AnImportIsReleasedAsAWhole());
  RUN(ImportsThatShareABuffer());
  RUN(ACopyNeedsNoLargerLimit());
  RUN(ChangesThatDoNotFit());
  RUN(StatementsShareStorage());
  RUN(FewStatementsCopyTheTable());
  RUN(AMergeWaitsToAddUp());
  RUN(AnInsertCountsWhatItJoins());
  RUN(AnEarlyEndChangesNothing());
  RUN(NoProfileIsMade());
  RUN(ASourceCannotRunOne());
}
