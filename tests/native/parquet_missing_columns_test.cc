// SPDX-License-Identifier: MIT
// Files that lack columns of their table. A scan gives what the same table gives when it is written in one piece.
#include <algorithm>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "check.h"
#include "parquet/file.h"
#include "parquet/table_columns.h"
#include "parquet_files.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;

namespace {
struct Folder {
  const std::filesystem::path dir = MakeTestDirectory("quixote-parquet-missing");
  int files = 0;
  ~Folder() {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }
  std::string Write(Session& session, const std::string& sql, ParquetWriteOptions options = {.row_group_rows = 1000, .page_rows = 150}) {
    const auto path = (dir / ("f" + std::to_string(files++) + ".parquet")).string();
    WriteParquet(session.Sql(sql), path, options);
    return path;
  }
};
bool Has(std::string_view text, std::string_view part) { return text.find(part) != std::string_view::npos; }

// A column that came later: its value in SQL for new rows and for old ones, and the same for C++.
struct Late { std::string name, now, old; Value value; };
std::vector<Late> LateColumns() {
  const auto number = [](Type type, int64_t n) { return Value::Integer(std::move(type), n); };
  return {
      {"i", "id % 40", "CAST(7 AS BIGINT)", Value::Int64(7)},
      {"n", "CASE WHEN id % 3 = 0 THEN NULL ELSE id % 50 END", "CAST(NULL AS BIGINT)", Value::Null(Type::Int64)},
      {"i4", "CAST(id % 9 AS INTEGER)", "CAST(-3 AS INTEGER)", number(Type::Int32, -3)},
      {"i2", "CAST(id % 9 AS SMALLINT)", "CAST(-3 AS SMALLINT)", number(Type::Int16, -3)},
      {"s", "'s' || CAST(id % 12 AS VARCHAR)", "'s7'", Value::Utf8("s7")},
      {"e", "CASE WHEN id % 4 = 0 THEN 'x' ELSE '' END", "''", Value::Utf8("")},
      {"sn", "'t' || CAST(id % 5 AS VARCHAR)", "CAST(NULL AS VARCHAR)", Value::Null(Type::Utf8)},
      {"b", "id % 2 = 0", "TRUE", Value::Boolean(true)},
      {"bn", "id % 2 = 0", "CAST(NULL AS BOOLEAN)", Value::Null(Type::Boolean)},
      {"f", "CAST(id AS DOUBLE) / 4", "CAST(-0.5 AS DOUBLE)", Value::Float64(-0.5)},
      {"dt", "DATE '2026-01-01' + CAST(id % 60 AS INTEGER)", "DATE '2025-12-24'", Value::Temporal(Type::Date32, 20446)},
      {"p", "CAST(id % 997 AS DECIMAL(9, 2))", "CAST(4.50 AS DECIMAL(9, 2))", Value::Decimal(Type::Decimal128(9, 2), 0, 450)},
      {"q", "CAST(id % 997 AS DECIMAL(15, 2))", "CAST(-4.50 AS DECIMAL(15, 2))", Value::Decimal(Type::Decimal128(15, 2), -1, static_cast<uint64_t>(-450))},
      {"big", "CAST(id * 1000003 AS DECIMAL(30, 1))", "CAST(-12345678901234567890.5 AS DECIMAL(30, 1))",
       Value::Decimal(Type::Decimal128(30, 1), -7, 5670419503621182407)},
  };
}

constexpr int64_t kOld = 2600, kMiddle = 3900, kRows = 6000;
std::string Select(const std::vector<Late>& late, int64_t from, int64_t to, size_t have, bool rest) {
  std::string sql = "SELECT id, id * 7919 % 1000 AS a";
  for (size_t c = 0; c < late.size(); ++c)
    if (c < have || rest) sql += ", " + (c < have ? late[c].now : late[c].old) + " AS " + late[c].name;
  return sql + " FROM (SELECT range AS id FROM range(" + std::to_string(from) + ", " + std::to_string(to) + ")) ORDER BY id";
}

const char* const kQueries[] = {
    "SELECT count(*) FROM t",
    "SELECT id, a, i, n, CAST(i4 AS BIGINT), CAST(i2 AS BIGINT), s, e, sn, CAST(b AS VARCHAR), CAST(bn AS VARCHAR), f, CAST(dt AS VARCHAR),"
    " CAST(p AS VARCHAR), CAST(q AS VARCHAR), CAST(big AS VARCHAR) FROM t ORDER BY id",
    // From the statistics alone, or partly.
    "SELECT min(i), max(i), count(i), min(n), max(n), count(n), min(s), max(s), min(e), max(sn), count(sn), count(bn), min(f), max(f) FROM t",
    "SELECT CAST(min(dt) AS VARCHAR), CAST(max(p) AS VARCHAR), CAST(min(q) AS VARCHAR), CAST(min(big) AS VARCHAR), CAST(max(i2) AS BIGINT) FROM t",
    "SELECT sum(i), sum(n), CAST(sum(i4) AS BIGINT), sum(f), CAST(sum(p) AS VARCHAR), CAST(sum(p * q) AS VARCHAR), CAST(sum(big) AS VARCHAR) FROM t",
    "SELECT sum(strlen(s)), sum(strlen(e)), sum(strlen(sn)) FROM t",
    // Conditions, alone and beside a column that is always there.
    "SELECT count(*), sum(id) FROM t WHERE i = 7",
    "SELECT count(*), sum(id) FROM t WHERE i > 7 AND a < 500",
    "SELECT count(*), sum(id) FROM t WHERE n IS NULL",
    "SELECT count(*), sum(id) FROM t WHERE n IS NOT NULL AND i4 < 3",
    "SELECT count(*), sum(id) FROM t WHERE n < 20 OR i2 = -3",
    "SELECT id, s FROM t WHERE s LIKE 's%7' AND a < 100 ORDER BY id",
    "SELECT count(*), sum(id) FROM t WHERE s <> 's7' AND e = ''",
    "SELECT count(*), sum(id) FROM t WHERE sn = 't3' OR s = 's7'",
    "SELECT count(*), sum(id) FROM t WHERE length(s) = 2 AND upper(s) IN ('S7', 'S2')",
    "SELECT count(*), sum(id) FROM t WHERE b",
    "SELECT count(*), sum(id) FROM t WHERE NOT b OR bn IS NULL",
    "SELECT count(*), sum(id) FROM t WHERE f < 0 OR f > 1000",
    "SELECT count(*), sum(id) FROM t WHERE dt < DATE '2026-01-10'",
    "SELECT count(*), sum(id) FROM t WHERE p = 4.5 AND q < 0",
    "SELECT CAST(sum(p * q) AS VARCHAR) FROM t WHERE id >= 500 AND id < 5000 AND p BETWEEN 1 AND 500",
    "SELECT sum(i) FROM t WHERE a < 300",
    "SELECT count(*), sum(id) FROM t WHERE i > a",
    "SELECT count(*), sum(id) FROM t WHERE i IN (7, 8, 30) AND i4 IN (-3, 2)",
    // Sorts, groups and joins.
    "SELECT id, i, s FROM t ORDER BY i DESC, id LIMIT 9",
    "SELECT id, n, sn, a FROM t ORDER BY n NULLS FIRST, id LIMIT 9",
    "SELECT id, s, e, f, CAST(i4 AS BIGINT) FROM (SELECT * FROM t ORDER BY a, id LIMIT 9) WHERE id >= 0 ORDER BY id",
    "SELECT id, CAST(big AS VARCHAR), s FROM t ORDER BY s DESC, id LIMIT 5",
    "SELECT i, count(*), sum(a) FROM t GROUP BY i ORDER BY i",
    "SELECT s, sn, count(*), sum(n) FROM t GROUP BY s, sn ORDER BY s, sn",
    "SELECT CAST(b AS VARCHAR), count(DISTINCT a), max(s) FROM t GROUP BY b ORDER BY b",
    "SELECT count(*), sum(t.id) FROM t JOIN (SELECT 7 AS k UNION ALL SELECT 31) u ON t.i = u.k",
    "SELECT count(*), sum(t.id) FROM t JOIN (SELECT DISTINCT i4 AS k FROM t WHERE i4 < 1) u ON t.i4 = u.k",
    "SELECT count(*), sum(id) FROM t WHERE n IN (SELECT a FROM t)",
    "SELECT count(*), sum(id) FROM t WHERE s NOT IN (SELECT s FROM t WHERE id > 5990)",
    "SELECT count(*), sum(x.id) FROM t x JOIN t y ON x.id = y.id AND x.i = y.i WHERE y.a < 50",
};

std::vector<std::string> Ask(Session& session, const std::string& sql, std::optional<size_t> contexts = {}) {
  try { return Rows(session.Sql(sql).Collect({.max_contexts = contexts})); }
  catch (const std::exception& error) { throw std::runtime_error(sql + ": " + error.what()); }
}

void EveryQuerySeesTheValues() {
  Folder folder;
  const auto late = LateColumns();
  Session one(MakeTestRuntime({1, 1, 512 << 20})), four(MakeTestRuntime({4, 2, 512 << 20}));
  std::vector<ParquetColumn> columns{{.name = "id", .type = Type::Int64}, {.name = "a", .type = Type::Int64}};
  for (const auto& [name, now, old, value] : late) columns.push_back({.name = name, .type = value.type(), .missing = value});
  // The first file has none of the columns, the second some, and the last all. Their order is another one each time.
  const auto oldest = folder.Write(four, Select(late, 0, kOld, 0, false)), newest = folder.Write(four, Select(late, kMiddle, kRows, late.size(), false));
  const auto middle = folder.Write(four, "SELECT s, n, i, a, id, i4, i2 FROM (" + Select(late, kOld, kMiddle, 5, false) + ") ORDER BY id");
  const auto old_part = Select(late, 0, kOld, 0, true), middle_part = Select(late, kOld, kMiddle, 5, true), new_part = Select(late, kMiddle, kRows, late.size(), true);
  const auto all = "SELECT * FROM (SELECT * FROM (" + old_part + ") UNION ALL SELECT * FROM (" + middle_part + ") UNION ALL SELECT * FROM (" + new_part + "))";
  const auto whole = folder.Write(four, all + " ORDER BY id"), fewer = folder.Write(four, all + " WHERE id >= 300 AND (id < 2500 OR id > 2700) AND id <> 5000 ORDER BY id");
  const auto table = std::make_shared<const detail::parquet_scan::TableColumns>(columns);
  int differences = 0;
  for (auto* session : {&one, &four}) {
    for (const bool hides : {false, true}) {
      session->RegisterQuery("t", ScanParquet(*session, hides ? fewer : whole));
      std::vector<std::vector<std::string>> want;
      for (const auto* sql : kQueries) want.push_back(Ask(*session, sql));
      std::vector<ParquetFile> files{{.path = oldest}, {.path = middle}, {.path = newest}};
      if (hides) {
        files[0].hidden = {{0, 300}, {2500, 2600}};
        files[1].hidden = {{0, 101}};
        files[2].hidden = {{1100, 1101}};
      }
      // Once as an application calls it, and once with row groups in small parts.
      std::vector<detail::parquet_scan::ScanFile> inputs;
      for (const auto& file : files) inputs.push_back({.path = file.path, .hidden = file.hidden});
      using namespace detail;
      const auto parts = QueryAccess::Make(*session, std::make_shared<Input>(parquet_scan::MakeScan(
          inputs, RuntimeAccess::Ledger(RuntimeAccess::Bind(*session)), {}, 170, {}, table.get())));
      for (const auto& scan : {ScanParquet(*session, files, {.columns = columns}), parts}) {
        CHECK(scan.schema().fields.size() == columns.size());
        session->RegisterQuery("t", scan);
        for (size_t q = 0; q < std::size(kQueries); ++q) {
          const auto got = Ask(*session, kQueries[q]);
          if (got == want[q]) continue;
          ++differences;
          const auto at = std::ranges::mismatch(got, want[q]);
          std::cerr << kQueries[q] << (hides ? " (hidden)" : "") << ": " << got.size() << " rows, "
                    << (at.in1 == got.end() ? "end" : *at.in1) << " instead of " << want[q].size() << " rows, "
                    << (at.in2 == want[q].end() ? "end" : *at.in2) << '\n';
        }
      }
    }
  }
  CHECK(!differences);
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"every query", EveryQuerySeesTheValues},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
