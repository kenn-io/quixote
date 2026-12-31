// SPDX-License-Identifier: MIT
// What goes to disk has to come back the same: every kind of value, with NULLs, wherever a batch begins in its columns.
#include <algorithm>
#include <array>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "join.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "spill.h"
#include "test_platform.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr uint64_t kRows = 2000;

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-spill-values");
};

std::vector<std::string> ShowRows(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(ShowRow(batch, row));
  return rows;
}

void CheckRows(const std::vector<std::string>& rows, const std::vector<std::string>& expected, const std::string& what) {
  if (rows.size() != expected.size())
    throw std::runtime_error(what + ": " + std::to_string(rows.size()) + " rows and not " + std::to_string(expected.size()));
  for (size_t i = 0; i < rows.size(); ++i)
    if (rows[i] != expected[i])
      throw std::runtime_error(what + ": row " + std::to_string(i) + " is\n" + rows[i] + "\nand not\n" + expected[i]);
}

// The columns of the test. Some rows are NULL and some empty. In `t` the first row has a text, so that each later one has
// bytes before it. The first rows of `b` are empty, so that a later one can still have none.
const std::string kColumns = "i, t, g, b, f, d, l, s, m, x";
Batch MakeRows() {
  Session session(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20);
  const auto table = session.Sql(
      "WITH r AS (SELECT range AS i, CASE WHEN range % 7 = 3 THEN NULL WHEN range % 5 = 1 THEN ''"
      " ELSE repeat(chr(97 + range % 26), range % 4 + 1) || range END AS t FROM range(" + std::to_string(kRows) + "))"
      " SELECT i, t, CAST(t AS LARGE_VARCHAR) AS g, CASE WHEN i < 3 THEN CAST('' AS BLOB) WHEN i % 6 <> 5 THEN CAST('b' || i AS BLOB) END AS b,"
      " CASE WHEN i % 11 <> 4 THEN i % 3 = 0 END AS f, CASE WHEN i % 9 <> 2 THEN CAST(i AS DECIMAL(9, 0)) END AS d,"
      " CASE WHEN i % 6 = 2 THEN NULL WHEN i % 6 = 4 THEN list_slice([t], 2, 1) ELSE [t, NULL, 'l' || i] END AS l,"
      " CASE WHEN i % 8 <> 6 THEN struct_pack(t := t, f := i % 2 = 0, n := i) END AS s,"
      " CASE WHEN i % 10 <> 1 THEN map(['k' || i, 'z'], [[i, NULL], [i + 1]]) END AS m,"
      " CASE WHEN i % 12 <> 7 THEN [struct_pack(l := [t, 'x' || i], f := i % 5 = 0), NULL] END AS x FROM r ORDER BY i").Collect();
  CHECK(table.num_rows() == kRows && table.batches().size() == 1);
  return table.batches().front();
}

// Some of the rows, in the same buffers.
Batch Cut(const std::shared_ptr<QueryBudget>& budget, const Batch& batch, uint64_t first, uint64_t rows) {
  std::vector<Column> columns(Columns(batch).begin(), Columns(batch).end());
  for (auto& column : columns) column.offset += first;
  return MakeBatch(budget, batch.schema(), rows, columns);
}

// The same column over children that begin inside of their own buffers, on every level. Its last rows would need elements
// that are gone, so each level loses more of its end than the one inside it.
constexpr uint64_t kMoved = 3;
uint64_t Lost(const Type& type) {
  uint64_t lost = kMoved;
  if (type.is_nested()) for (const auto& field : type.fields()) lost = std::max(lost, 6 * Lost(field.type));
  return lost;
}
Column Moved(const std::shared_ptr<QueryBudget>& budget, Column column, const Type& type) {
  if (!type.is_nested()) return column;
  const auto old = column.children;
  column.children = NestedColumns::Make(budget, type, old->length - Lost(type) / 6, [&](size_t i) {
    auto child = Moved(budget, old->columns[i], type.fields()[i].type);
    child.offset += kMoved;
    return child;
  });
  return column;
}

void EveryBatchComesBack(const Batch& rows) {
  CHECK(ShowRow(rows, 0) == "0 | 'a0' | 'a0' | '' | true | 0 | ['a0', NULL, 'l0'] | {'a0', true, 0} | [{'k0', [0, NULL]}, {'z', [1]}] | "
                            "[{['a0', 'x0'], true}, NULL]");
  CHECK(ShowRow(rows, 10) == "10 | NULL | NULL | 'b10' | false | 10 | [] | {NULL, true, 10} | [{'k10', [10, NULL]}, {'z', [11]}] | "
                             "[{[NULL, 'x10'], true}, NULL]");
  const Directory directory;
  auto ledger = std::make_shared<MemoryLedger>();
  ledger->spill = std::make_shared<SpillDirectory>(directory.path);
  const auto budget = std::make_shared<QueryBudget>(ledger, 64 << 20);
  std::vector<Column> moved;
  for (size_t c = 0; c < rows.schema().fields.size(); ++c)
    moved.push_back(Moved(budget, Columns(rows)[c], rows.schema().fields[c].type));
  for (const auto& source : {rows, MakeBatch(budget, rows.schema(), kRows - Lost(rows.schema().fields.back().type), moved)}) {
    SpillFile file(ledger);
    // Each position in a byte of a bitmap, and ends before, at and after the end of one.
    std::vector<Batch> written;
    for (uint64_t first = 0; first < 18; ++first)
      for (const uint64_t count : {0, 1, 7, 8, 9, 40}) written.push_back(Cut(budget, source, first, count));
    for (const auto& batch : written) SpillWriter::Write(file, batch, budget);
    SpillReader reader;
    for (size_t i = 0; i < written.size(); ++i) {
      const auto read = reader.Next(file, rows.schema(), budget);
      CHECK(read);
      CheckRows(ShowRows(Table::FromBatches(rows.schema(), {*read})), ShowRows(Table::FromBatches(rows.schema(), {written[i]})),
                "batch " + std::to_string(i));
    }
    CHECK(!reader.Next(file, rows.schema(), budget));
  }
}

// Every step that can go to disk, over batches that begin and end inside of the same buffers. Its parts have rows of several
// batches.
void EveryStepGetsItsRowsBack(const Batch& rows) {
  std::vector<Batch> batches;
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  const std::array<uint64_t, 7> cuts{5, 138, 139, 503, 900, 1601, kRows - 2};
  for (size_t i = 0; i + 1 < cuts.size(); ++i) batches.push_back(Cut(budget, rows, cuts[i], cuts[i + 1] - cuts[i]));
  const auto table = Table::FromBatches(rows.schema(), std::move(batches));
  const auto expected = ShowRows(table);
  std::vector<std::string> twice, groups;
  for (const auto& row : expected) twice.push_back(row + " | " + row);
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row)
      groups.push_back(ShowRow(batch, row) + " | 2 | " + Show(Columns(batch)[1], Type::Utf8, row));

  const std::string right = "z.i AS i2, z.t AS t2, z.g AS g2, z.b AS b2, z.f AS f2, z.d AS d2, z.l AS l2, z.s AS s2, z.m AS m2, z.x AS x2";
  // With much more memory a step keeps its rows, and with much less it fails.
  const struct { std::string name, sql; uint64_t limit; const std::vector<std::string>& rows; } steps[]{
      {"join", "SELECT a.*, " + right + " FROM t a JOIN t z ON a.i = z.i", 250 << 10, twice},
      {"sort", "SELECT * FROM t ORDER BY i % 97, i", 180 << 10, expected},
      {"grouping", "SELECT " + kColumns + ", count(*) AS n, max(t) AS last FROM (SELECT * FROM t UNION ALL SELECT * FROM t)"
                   " GROUP BY " + kColumns, 800 << 10, groups},
      // The part is evaluated once, and its rows are kept for both readers.
      {"shared part", "WITH p AS (SELECT *, row_number() OVER () AS r FROM t) SELECT " + kColumns + " FROM p WHERE r % 2 = 0"
                      " UNION ALL SELECT " + kColumns + " FROM p WHERE r % 2 = 1", 800 << 10, expected}};
  const Directory directory;
  for (const auto& step : steps) {
    const detail::JoinsGoToDisk always;
    const auto runtime = MakeTestRuntime({3, 1, 64 << 20, directory.path});
    Session session(runtime, step.limit);
    session.RegisterTable("t", table);
    auto stream = session.Sql(step.sql).Stream();
    std::vector<std::string> got;
    while (const auto batch = stream.Next())
      for (uint64_t row = 0; row < batch->num_rows(); ++row) got.push_back(ShowRow(*batch, row));
    std::ranges::sort(got, {}, [](const std::string& row) { return std::stoll(row); });  // by the number at the start
    CheckRows(got, step.rows, step.name);
    if (!runtime->stats().total_spilled_bytes) throw std::runtime_error(step.name + ": nothing went to disk");
  }

  // Where the values decide themselves which row is first. With much memory, tests/sql_templates/nested_keys.py compares such
  // queries with DuckDB. These limits are between too little and enough without a disk: 116 to 225, 266 to 437 and 225 to 1180 KiB.
  const struct { std::string sql; uint64_t limit; } ordered[]{
      {"SELECT i, l FROM t ORDER BY l, i", 160 << 10}, {"SELECT i, s, x FROM t ORDER BY s DESC, x, i", 340 << 10},
      {"SELECT i % 700 AS k, min(l) AS a, max(l) AS b, min(s) AS c, max(s) AS d FROM t GROUP BY 1", 500 << 10}};
  for (const auto& [sql, limit] : ordered) {
    const auto answer = [&](uint64_t memory, bool spills) {
      const auto runtime = MakeTestRuntime({3, 1, 64 << 20, directory.path});
      Session session(runtime, memory);
      session.RegisterTable("t", table);
      const auto rows = ShowRows(session.Sql(sql).Collect());
      if ((runtime->stats().total_spilled_bytes > 0) != spills) throw std::runtime_error(sql + ": it went to disk, or did not");
      return rows;
    };
    auto usual = answer(32 << 20, false), got = answer(limit, true);
    if (sql.find("ORDER BY") == std::string::npos) std::ranges::sort(usual), std::ranges::sort(got);
    CheckRows(got, usual, sql);
  }
}

// A partition that is still too large is divided again. Its rows are collected for that, because each write of a few rows has
// bytes and a wait of its own.
void DividesPartitionsInFewWrites() {
  struct Step { std::string sql, answer; uint64_t most; };
  const std::vector<Step> steps{
      {"SELECT count(*) AS n, min(c) AS c FROM (SELECT 'text ' || i AS s, count(*) AS c FROM t GROUP BY 'text ' || i) q", "60000 | 1", 4 << 20},
      {"SELECT count(*) AS n, min(c) AS c FROM (SELECT i, count(*) AS c FROM t GROUP BY i) q", "60000 | 1", 3 << 20},
      {"SELECT min(d) AS n, max(d) AS c FROM (SELECT i % 100 AS g, count(DISTINCT i) AS d FROM t GROUP BY i % 100) q", "600 | 600", 4 << 20}};
  const Directory directory;
  for (const auto& step : steps) {
    const auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
    Session session(runtime, 256 << 10);
    const auto t = Session(runtime, 32 << 20).Sql("SELECT i * 7919 % 60000 AS i FROM range(60000) AS r(i)").Collect();
    CheckRows(ShowRows(session.Sql(step.sql, {{"t", session.FromTable(t)}}).Collect()), {step.answer}, step.sql);
    const auto bytes = runtime->stats().total_spilled_bytes;
    if (!bytes || bytes > step.most) throw std::runtime_error(step.sql + ": " + std::to_string(bytes) + " bytes went to disk");
  }
}

// A sort that merges its runs once reads what it has written, and no byte twice. The reader fetches some KiB ahead for the short
// fields between two columns. They must not come from the disk again with the next column, and none may go to waste at the end.
void BlocksAreReadOnce() {
  const Directory directory;
  const Session session(MakeTestRuntime({1, 1, 64 << 20, directory.path}), 8 << 20);
  const auto result = session.Sql("SELECT sum(b) AS b, sum(c) AS c FROM (SELECT b, c, row_number() OVER (ORDER BY a) AS n FROM (SELECT range * 7919 % 200003 AS a,"
                                  " range AS b, range * 3 AS c FROM range(200000)) AS t) AS s WHERE n % 2 = 0").Collect({.profile = true});
  const auto profile = *result.profile();
  uint64_t written = 0, read = 0;
  for (const auto& step : profile.operators) written += step.spill_bytes_written, read += step.spill_bytes_read;
  CHECK(written >= 200'000 * 24 && written < 200'000 * 25);  // Each row once.
  CHECK(read >= written && read < written / 50 * 51);
}
}  // namespace

int main() {
  try {
    const auto rows = MakeRows();
    EveryBatchComesBack(rows);
    EveryStepGetsItsRowsBack(rows);
    DividesPartitionsInFewWrites();
    BlocksAreReadOnce();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
