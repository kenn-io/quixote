// SPDX-License-Identifier: MIT
// A sort whose input has more batches than one output batch has rows. It finds the values of all batches once, and all threads
// read them. The rows must be the same as with one batch, for each type, and also if there is no memory for that.
#include <algorithm>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "sort.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
// Columns with and without nulls.
const std::string kRows =
    "SELECT i * 7919 % 10007 AS k, i, CASE WHEN i % 5 > 0 THEN i * 3 END AS n, (i % 100)::SMALLINT AS s, i / 8.0::DOUBLE AS d,"
    " CASE WHEN i % 7 > 0 THEN 'text ' || (i * 31 % 503) END AS t, 'x' || i AS u, i % 3 = 0 AS b, (i * 1000003 / 4.0)::DECIMAL(16, 2) AS e,"
    " CASE WHEN i % 11 > 0 THEN (i * 1000003 / 4.0)::DECIMAL(30, 2) END AS f,"
    " CASE WHEN i % 4 > 0 THEN [i, NULL, i * 2] END AS l FROM range(2000) AS r(i)";
const std::vector<std::string> kQueries{
    "SELECT * FROM t ORDER BY k", "SELECT * FROM t ORDER BY u DESC LIMIT 1500 OFFSET 7", "SELECT u, e, n FROM t ORDER BY t, i",
    "SELECT i, lag(u) OVER (ORDER BY k) AS a, sum(e) OVER (PARTITION BY s ORDER BY k) AS b FROM t ORDER BY i"};

std::vector<std::string> Shown(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(ShowRow(batch, row));
  return rows;
}

const Table& Rows() {
  static const Table table = Session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20).Sql(kRows).Collect();
  return table;
}

// The same rows in batches of one to three, which begin inside of a larger one.
Table InSmallBatches() {
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
  std::vector<Batch> batches;
  uint64_t size = 1;
  for (const auto& batch : Rows().batches()) {
    const auto all = Columns(batch);
    for (uint64_t begin = 0; begin < batch.num_rows(); begin += size, size = size % 3 + 1) {
      std::vector<Column> columns(all.begin(), all.end());
      for (auto& column : columns) column.offset += begin;
      batches.push_back(MakeBatch(budget, Rows().schema(), std::min(size, batch.num_rows() - begin), columns));
    }
  }
  CHECK(batches.size() >= 1000);
  return Table::FromBatches(Rows().schema(), batches);
}

void SameRows() {
  const auto small = InSmallBatches();
  size_t complete = 0, refused = 0;
  for (const auto& sql : kQueries) {
    sort_step_rows = {};
    Session alone(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
    alone.RegisterTable("t", Rows());
    const auto expected = Shown(alone.Sql(sql).Collect());
    CHECK(expected.size() >= 1500);
    sort_step_rows.output = 40;
    for (const size_t threads : {1, 4})
      for (uint64_t limit = 32 << 20; limit > 100'000; limit = limit * 7 / 10) {
        Session session(MakeTestRuntime({threads, 1, 64 << 20}), limit);
        session.RegisterTable("t", small);
        try {
          CHECK(Shown(session.Sql(sql).Collect()) == expected);
          std::vector<Batch> batches;
          auto stream = session.Sql(sql).Stream();
          while (auto batch = stream.Next()) batches.push_back(std::move(*batch));
          CHECK(Shown(Table::FromBatches(stream.schema(), batches)) == expected);
          ++complete;
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) std::cerr << sql << ": " << error.what() << std::endl;
          CHECK(error.code() == ErrorCode::ResourceLimit);
          ++refused;
        }
      }
  }
  std::cout << "  " << complete << " complete, " << refused << " with the memory error" << std::endl;
  CHECK(complete > 40 && refused > 10);
}

// The result of a sort takes more and more memory, and so does a stage above it that keeps the rows. If there is none left, the
// query gets that of the list of the batches back. So it works at every limit at which it works if the sort never makes the list.
void NoMoreMemory() {
  const auto small = InSmallBatches();
  for (const std::string sql : {"SELECT k, repeat(u, 300) AS w FROM t ORDER BY k",
                                "SELECT array_agg(w) AS a FROM (SELECT g, w FROM (SELECT k, i % 7 AS g, repeat(u, 100) AS w FROM t) AS s ORDER BY k) AS q GROUP BY g"}) {
    const auto works = [&](uint64_t limit, double addresses) {
      sort_step_rows = {.output = 40, .addresses = addresses};
      Session session(MakeTestRuntime({1, 1, 64 << 20}), limit);
      session.RegisterTable("t", small);
      try {
        return session.Sql(sql).Collect().num_rows() > 0;
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
        return false;
      }
    };
    uint64_t least = 1 << 20;
    while (!works(least, 0)) least += 256 << 10;
    while (works(least - (8 << 10), 0)) least -= 8 << 10;
    for (int i = 0; i < 12; ++i) {
      const auto limit = least + i * (8 << 10);
      CHECK(!works(limit, 0) || works(limit, 1.0 / 16));
    }
  }
}
}  // namespace

int main() {
  RUN(SameRows());
  RUN(NoMoreMemory());
}
