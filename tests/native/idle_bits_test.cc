// SPDX-License-Identifier: MIT
// A column has bits that say which rows are NULL. A stored table keeps them only for batches in which a row is. No answer shows the
// others, but most steps are slower with them.
#include <array>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "sql/rewrite.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
bool IsNull(const Column& column, uint64_t row) {
  const auto at = column.offset + row;
  return !(std::to_integer<uint8_t>(column.validity.data()[at / 8]) >> at % 8 & 1);
}

// How many values of table t are NULL. Fails if a batch has bits for a column in which none is.
uint64_t Nulls(const Session& session) {
  uint64_t nulls = 0;
  const auto table = session.Sql("SELECT * FROM t").Collect();
  for (const auto& batch : table.batches())
    for (const auto& column : Columns(batch)) {
      if (!column.validity.size()) continue;
      uint64_t of_batch = 0;
      for (uint64_t row = 0; row < batch.num_rows(); ++row) of_batch += IsNull(column, row);
      CHECK(of_batch);
      nulls += of_batch;
    }
  return nulls;
}

// All that stores rows, with values that could be NULL for all that the types say.
void StatementsKeepNone() {
  Session session(MakeTestRuntime({2, 1, 256 << 20}), 64 << 20);
  const auto usual = std::exchange(sql::rewrite_piece_rows, 300);
  session.Execute("CREATE TABLE n AS SELECT range AS i, CASE WHEN range % 5 > 0 THEN range END AS x FROM range(1003)");
  const std::string copy = "CREATE TABLE t AS SELECT * FROM n; ";
  for (const auto& [statements, nulls] : std::vector<std::pair<std::string, uint64_t>>{
           {"CREATE TABLE t AS SELECT i - 5 AS a, i * 2.5 AS b, i > 7 AS c FROM n", 0},
           {"CREATE TABLE t AS SELECT i - 5 AS a, x + 1 AS b FROM n", 201},
           {"CREATE TABLE t AS SELECT x FROM n WHERE x IS NOT NULL", 0},
           {"CREATE TABLE t AS SELECT i % 7 AS k, sum(i) AS s FROM n GROUP BY k", 0},
           {"CREATE TABLE t AS SELECT i + 1 AS j FROM n ORDER BY j DESC", 0},
           {"CREATE TABLE t (i BIGINT, x DOUBLE); INSERT INTO t SELECT i, i * 0.5 FROM n; INSERT INTO t SELECT i, x * 0.5 FROM n", 201},
           {copy + "UPDATE t SET x = i + 1 WHERE x IS NULL", 0},
           {copy + "UPDATE t SET x = i + 1 WHERE x IS NULL AND i < 600", 81},
           {copy + "DELETE FROM t WHERE x IS NULL", 0},
           // Only the first of the pieces has a NULL, and only that changes.
           {"CREATE TABLE t AS SELECT i, CASE WHEN i <> 7 THEN i END AS x FROM n; DELETE FROM t WHERE x IS NULL", 0},
           {copy + "DELETE FROM t WHERE i % 2 = 0", 100},
           {copy + "MERGE INTO t USING (SELECT i * 5 AS i, i + 1 AS x FROM n) AS s ON t.i = s.i WHEN MATCHED THEN UPDATE SET x = s.x "
                   "WHEN NOT MATCHED THEN INSERT (i, x) VALUES (s.i, s.x)", 0}}) {
    session.Execute("DROP TABLE IF EXISTS t; " + statements);
    if (const auto got = Nulls(session); got != nulls) throw std::runtime_error(statements + ": " + std::to_string(got) + " NULLs");
  }
  sql::rewrite_piece_rows = usual;
}

// The rows of a batch can begin and end inside of a byte, and the bits around them say nothing about them.
void OnlyTheRowsOfTheBatchCount() {
  const auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  const auto ledger = RuntimeAccess::Ledger(RuntimeAccess::Bind(Session(runtime)));
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
  const Schema schema{{{"x", Type::Int64}}};
  for (const uint64_t offset : {0, 3, 8, 13})
    for (const uint64_t rows : {1, 7, 64, 65, 200})
      for (const uint64_t null : {offset - 1, offset, offset + rows / 2, offset + rows - 1, offset + rows}) {
        auto values = MutableBuffer::Allocate(budget, 256 * sizeof(int64_t)), bits = MutableBuffer::Allocate(budget, 32);
        std::memset(values.data(), 0, values.size());
        std::memset(bits.data(), 0xff, bits.size());
        if (null < 256) bits.data()[null / 8] ^= std::byte(1 << null % 8);
        const Column column(std::move(values).Freeze(), std::move(bits).Freeze(), offset);
        const auto table = WithoutIdleBits(ledger, Table::FromBatches(schema, {MakeBatch(budget, schema, rows, std::array{column})}));
        const auto& kept = Columns(table.batches().front()).front();
        CHECK(table.num_rows() == rows && kept.offset == offset && kept.values.data() == column.values.data());
        CHECK((kept.validity.size() != 0) == (null >= offset && null < offset + rows));
      }
}

// The batches without bits are new ones. What describes them takes more memory than the values here, and the runtime has to know it.
void NewBatchesCount() {
  const auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 64 << 20);
  session.Execute("CREATE TABLE n AS SELECT range AS r FROM range(10)");
  const auto before = runtime->stats().held_bytes;
  std::string plain = "SELECT r AS c0", computed = "SELECT r + 1 AS c0";
  for (int c = 1; c < 200; ++c) {
    plain += ", r AS c" + std::to_string(c);
    computed += ", r + 1 AS c" + std::to_string(c);
  }
  session.Execute("CREATE TABLE t AS " + plain + " FROM n");
  const auto held = runtime->stats().held_bytes;
  CHECK(held > before + 200 * sizeof(Column));
  session.Execute("CREATE OR REPLACE TABLE t AS " + computed + " FROM n");
  CHECK(Nulls(session) == 0 && runtime->stats().held_bytes >= held && runtime->stats().working_live_bytes == 0);
  session.Execute("DROP TABLE t");
  CHECK(runtime->stats().held_bytes == before);
}
}  // namespace

int main() {
  RUN(StatementsKeepNone());
  RUN(OnlyTheRowsOfTheBatchCount());
  RUN(NewBatchesCount());
  std::cout << "idle bits passed\n";
}
