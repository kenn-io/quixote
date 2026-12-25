// SPDX-License-Identifier: MIT
// Tables whose columns have got a wider type since some of their files were written.
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "check.h"
#include "parquet_compare.h"
#include "parquet_files.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::test;

namespace {
// A column: its values in the old file and in the new one, and its type there.
struct Widened { std::string name, old, now, type; Type wide; };
std::vector<Widened> Columns() {
  // The numbers of `a` go into a dictionary, those of `d` follow each other, and `r` has neither.
  return {
      {"a", "CAST((id % 5 - 2) * 1000000000 AS INTEGER)", "id % 6 * 1000000000", "BIGINT", Type::Int64},
      {"r", "CASE WHEN id % 7 <> 0 THEN CAST(id * 2654435761 % 4294967296 - 2147483648 AS INTEGER) END", "id * -10000000000", "BIGINT", Type::Int64},
      {"d", "CAST(id * 1000 AS INTEGER)", "id * 1000 + 100000000000", "BIGINT", Type::Int64},
      {"k", "CAST(id % 300 - 150 AS SMALLINT)", "id * 100", "INTEGER", Type::Int32},
      {"k8", "CAST(id % 200 - 100 AS TINYINT)", "id * 10000000000", "BIGINT", Type::Int64},
      {"u", "CAST(id * 2654435761 % 4294967296 AS UINTEGER)", "id * 10000000000", "UBIGINT", Type::UInt64},
      {"u8", "CAST(id % 256 AS UTINYINT)", "id * 1000", "UINTEGER", Type::UInt32},
      {"f", "CAST(CAST(id % 9 AS DOUBLE) / 8 AS REAL)", "CAST(id AS DOUBLE) / 10", "DOUBLE", Type::Float64},
      {"g", "CASE id % 10 WHEN 3 THEN CAST('nan' AS REAL) WHEN 4 THEN CAST(-0.0 AS REAL) WHEN 5 THEN NULL"
            " ELSE CAST(CAST(id AS DOUBLE) / 16 AS REAL) END", "CAST(id AS DOUBLE) / 10", "DOUBLE", Type::Float64},
      {"p", "CAST(id % 900 AS DECIMAL(5, 2))", "id * 100", "DECIMAL(9, 2)", Type::Decimal128(9, 2)},
      {"q", "CAST(id * -1000 AS DECIMAL(9, 2))", "id * 10000000", "DECIMAL(15, 2)", Type::Decimal128(15, 2)},
      {"big", "CAST(id * 1000003 AS DECIMAL(15, 2))", "CAST(id * 1000003 AS DECIMAL(30, 2)) * 1000000", "DECIMAL(30, 2)", Type::Decimal128(30, 2)},
      {"st", "struct_pack(x := CASE WHEN id % 5 <> 0 THEN CAST(id AS INTEGER) END, y := CAST(id % 4 AS VARCHAR))", "struct_pack(x := id * 10000000000, y := 'y')",
       "STRUCT(x BIGINT, y VARCHAR)", Type::Struct({{"x", Type::Int64}, {"y", Type::Utf8}})},
      {"l", "both", "both", "BIGINT[]", Type::List(Type::Int64)},
  };
}

const char* const kQueries[] = {
    "SELECT id, a, r, d, CAST(k AS BIGINT), k8, CAST(u AS VARCHAR), CAST(u8 AS BIGINT), f, CAST(g AS VARCHAR), CAST(p AS VARCHAR),"
    " CAST(q AS VARCHAR), CAST(big AS VARCHAR), st.x, st.y, l[1], l[2] FROM t ORDER BY id",
    // From the statistics alone, or partly.
    "SELECT min(a), max(a), min(r), max(r), count(r), min(d), max(d), min(k8), max(k8), CAST(min(k) AS BIGINT) FROM t",
    "SELECT CAST(min(u) AS VARCHAR), CAST(max(u) AS VARCHAR), CAST(max(u8) AS BIGINT), min(f), max(f), min(g), count(g) FROM t",
    "SELECT CAST(min(p) AS VARCHAR), CAST(max(p) AS VARCHAR), CAST(min(q) AS VARCHAR), CAST(max(big) AS VARCHAR) FROM t",
    "SELECT CAST(max(u) AS VARCHAR), max(r) FROM t WHERE id < 3000",
    "SELECT CAST(sum(a) AS VARCHAR), CAST(sum(r) AS VARCHAR), CAST(sum(d) AS VARCHAR), CAST(sum(u) AS VARCHAR), sum(f) FROM t",
    "SELECT CAST(sum(p) AS VARCHAR), CAST(sum(p * q) AS VARCHAR), CAST(sum(big) AS VARCHAR), CAST(avg(d) AS VARCHAR) FROM t",
    // Conditions with numbers that fit into the old type, and with others.
    "SELECT count(*), sum(id) FROM t WHERE a = 2000000000",
    "SELECT count(*), sum(id) FROM t WHERE a > 3000000000",
    "SELECT count(*), sum(id) FROM t WHERE a <> -1000000000 AND a < 2000000001",
    "SELECT count(*), sum(id) FROM t WHERE r < -2000000000 AND id < 2500",
    "SELECT count(*), sum(r) FROM t WHERE r BETWEEN -1000000000 AND 1000000000 OR r IS NULL",
    "SELECT id FROM t WHERE d IN (5000, 7000, 100003500000, 2147483648000) ORDER BY id",
    "SELECT count(*), sum(id) FROM t WHERE k8 < -90 OR k > 140",
    "SELECT count(*), sum(id) FROM t WHERE u > 4000000000",
    "SELECT count(*), sum(id) FROM t WHERE u < 2147483648 AND u8 = 200",
    "SELECT count(*), sum(id) FROM t WHERE f = 0.5",
    "SELECT count(*), sum(id) FROM t WHERE g > 100 AND g < 120",
    "SELECT count(*), sum(id) FROM t WHERE g = CAST('nan' AS DOUBLE) OR g = 0",
    "SELECT count(*), sum(id) FROM t WHERE p = 4 OR q < -1000000",
    "SELECT count(*), sum(id) FROM t WHERE big < 1000004 OR big > 5000000000000000",
    "SELECT count(*), sum(id) FROM t WHERE st.x < 100 OR l[1] = 2500 OR l[2] < -2990",
    "SELECT count(*), sum(id) FROM t WHERE r > d",
    "SELECT CAST(sum(p * q) AS VARCHAR) FROM t WHERE d >= 500000 AND d < 2500000 AND p BETWEEN 1 AND 500",
    "SELECT sum(d) FROM t WHERE a < 0",
    // Sorts, groups and joins.
    "SELECT id, r, d FROM t ORDER BY r DESC NULLS LAST, id LIMIT 7",
    "SELECT id, a, f FROM t ORDER BY a, id LIMIT 7",
    "SELECT id, CAST(u AS VARCHAR), l[1] FROM t WHERE id < 3000 ORDER BY u DESC LIMIT 7",
    "SELECT id, CAST(g AS VARCHAR), st.x FROM t ORDER BY g DESC NULLS LAST, id LIMIT 7",
    "SELECT id, CAST(q AS VARCHAR) FROM t ORDER BY q, id LIMIT 7",
    "SELECT a, count(*), sum(d) FROM t GROUP BY a ORDER BY a",
    "SELECT f, CAST(u8 AS BIGINT), count(*) FROM t WHERE id < 3100 GROUP BY f, u8 ORDER BY f, u8",
    "SELECT CAST(p AS VARCHAR), count(*) FROM t GROUP BY p ORDER BY p LIMIT 20",
    "SELECT t.id, t.r FROM t JOIN (SELECT 7000 AS v UNION ALL SELECT 100003001000) s ON t.d = s.v ORDER BY t.id",
    "SELECT count(*), sum(t.id) FROM t JOIN (SELECT r AS v FROM t WHERE id % 50 = 1) s ON t.r = s.v",
    "SELECT count(*), sum(t.id) FROM t JOIN (SELECT range * 1000 AS v FROM range(2990, 3010)) s ON t.d = s.v WHERE a < 9000000000",
    "SELECT count(*), sum(id) FROM t WHERE u IN (SELECT u FROM t WHERE id % 100 = 7)",
    "SELECT count(*), sum(x.id) FROM t x JOIN t y ON x.d = y.d AND x.f = y.f WHERE y.k8 < 0",
};

constexpr int kOld = 3000, kRows = 5000;

void EveryQuerySeesTheWideType() {
  Folder folder;
  const auto columns = Columns();
  Session one(MakeTestRuntime({1, 1, 512 << 20})), four(MakeTestRuntime({4, 2, 512 << 20}));
  const auto rows = [](int from, int to) {
    const auto numbers = " FROM range(" + std::to_string(from) + ", " + std::to_string(to) + ")";
    return " FROM (SELECT range AS id" + numbers + ") JOIN (SELECT i, list(v ORDER BY v DESC) AS both FROM (SELECT range AS i, CAST(range AS INTEGER) AS v" +
           numbers + " UNION ALL SELECT range, CAST(-range AS INTEGER)" + numbers + ") GROUP BY i) ON id = i";
  };
  std::string narrow = "SELECT id", was = "SELECT id", now = "SELECT id";
  std::vector<ParquetColumn> table{{.name = "id", .type = Type::Int64}};
  for (const auto& [name, old, recent, type, wide] : columns) {
    narrow += ", " + old + " AS " + name;
    was += ", CAST(" + old + " AS " + type + ") AS " + name;
    now += ", CAST(" + recent + " AS " + type + ") AS " + name;
    table.push_back({.name = name, .type = wide});
  }
  const auto everything = "SELECT * FROM (" + was + rows(0, kOld) + " UNION ALL " + now + rows(kOld, kRows) + ")";
  const auto whole = folder.Write(four, everything + " ORDER BY id"), fewer = folder.Write(four, everything + " WHERE id >= 100 AND id <> 2000 AND id <> 3500 ORDER BY id");
  int differences = 0;
  // Small pages end in many places. Large ones let the writer choose between its encodings.
  for (const uint32_t page_rows : {150, 1000}) {
    for (const auto compression : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
      const ParquetWriteOptions options{.compression = compression, .row_group_rows = 1000, .page_rows = page_rows};
      std::vector<ParquetFile> files{{.path = folder.Write(four, narrow + rows(0, kOld) + " ORDER BY id", options)},
                                     {.path = folder.Write(four, now + rows(kOld, kRows) + " ORDER BY id", options)}};
      differences += CountDifferences(four, kQueries, ScanParquet(four, whole), files, table);
      files[0].hidden = {{0, 100}, {2000, 2001}};
      files[1].hidden = {{500, 501}};
      differences += CountDifferences(one, kQueries, ScanParquet(one, fewer), files, table);
    }
  }
  CHECK(!differences);
}

// Every encoding with V1 pages, which our writer does not make.
void AnotherWriter(const std::filesystem::path& fixtures) {
  Session session(MakeTestRuntime({2, 1, 512 << 20}));
  const auto path = (fixtures / "arrow-narrow-numbers.parquet").string();
  session.RegisterQuery("t", ScanParquet(session, {{.path = path}}, {.columns = {
      {.name = "id", .type = Type::Int64}, {.name = "plain", .type = Type::Int64}, {.name = "delta", .type = Type::Int64},
      {.name = "split", .type = Type::Int64}, {.name = "coded", .type = Type::Int64}, {.name = "u", .type = Type::UInt64},
      {.name = "f", .type = Type::Float64}, {.name = "g", .type = Type::Float64}}}));
  // As in generate.py.
  session.RegisterQuery("w", session.Sql("SELECT id AS i, x - 2147483648 AS signed, CASE WHEN id % 7 <> 0 THEN x - 2147483648 END AS some,"
      " (id % 5 - 2) * 1000000000 AS five, x AS plus, CAST(id AS DOUBLE) / 8 AS eighth FROM"
      " (SELECT range AS id, range * 2654435761 % 4294967296 AS x FROM range(0, 3000))"));
  const std::vector<std::string> all{"3000"};
  CHECK(Ask(session, "SELECT count(*) FROM t JOIN w ON id = i WHERE plain IS NOT DISTINCT FROM some AND delta IS NOT DISTINCT FROM some"
                     " AND split = signed AND coded = five AND CAST(u AS VARCHAR) = CAST(plus AS VARCHAR) AND f = eighth"
                     " AND g IS NOT DISTINCT FROM CASE WHEN id % 7 <> 0 THEN -eighth END") == all);
  // The page index has the bounds of each page, with four bytes too.
  for (const std::string condition : {"f >= 300 AND f < 301", "plain > 2147000000", "u > 4294000000", "g < -374"}) {
    const auto table = session.Sql("SELECT count(*), sum(id) FROM t WHERE " + condition).Collect({.profile = true});
    CHECK(Rows(table) == Ask(session, "SELECT count(*), sum(i) FROM (SELECT i, eighth AS f, some AS plain, plus AS u,"
                                      " CASE WHEN i % 7 <> 0 THEN -eighth END AS g FROM w) WHERE " + condition));
    if (condition[0] != 'f' && condition[0] != 'g') continue;
    const auto profile = *table.profile();
    for (const auto& op : profile.operators) if (op.name == "ParquetScan") CHECK(op.pages_pruned > 0);
  }
}

// A file is skipped as if it had the type of the table.
void TheStatisticsStillCount() {
  Folder folder;
  Session session(MakeTestRuntime({1, 1, 512 << 20}));
  const auto path = folder.Write(session, "SELECT CAST(range AS INTEGER) AS n, CAST(range AS UINTEGER) AS u, CAST(range AS REAL) AS f, CAST(range AS DECIMAL(5, 1)) AS p FROM range(0, 5000)");
  session.RegisterQuery("narrow", ScanParquet(session, path));
  session.RegisterQuery("t", ScanParquet(session, {{.path = path}}, {.columns = {{.name = "n", .type = Type::Int64},
      {.name = "u", .type = Type::UInt64}, {.name = "f", .type = Type::Float64}, {.name = "p", .type = Type::Decimal128(20, 1)}}}));
  for (const std::string condition : {"n = 4200", "n > 4990", "n IN (3, 4999)", "u < 10", "f BETWEEN 2100 AND 2101", "p = 1500", "n > 5000", "n = 3000000000"}) {
    const auto pruned = [&](const std::string& name) {
      const auto table = session.Sql("SELECT count(*) FROM " + name + " WHERE " + condition).Collect({.profile = true});
      const auto profile = *table.profile();
      for (const auto& op : profile.operators) if (op.name == "ParquetScan") return std::tuple(Rows(table), op.row_groups_pruned, op.pages_pruned);
      throw std::runtime_error("no scan");
    };
    CHECK(pruned("t") == pruned("narrow"));
    CHECK(std::get<1>(pruned("t")) >= 3);
  }
}

void OtherTypesAreErrors() {
  Folder folder;
  Session session(MakeTestRuntime());
  const auto path = folder.Write(session, "SELECT range AS i64, CAST(range AS INTEGER) AS i32, CAST(range AS UINTEGER) AS u32, CAST(range AS REAL) AS f32,"
      " CAST(range AS DOUBLE) AS f64, CAST(range AS DECIMAL(9, 2)) AS p, DATE '2026-01-01' AS dt, 'x' AS s, struct_pack(x := range) AS st FROM range(0, 3)");
  for (const auto& [name, type] : std::vector<std::pair<std::string, Type>>{
           {"i64", Type::Int32}, {"i32", Type::Int16}, {"i32", Type::UInt64}, {"u32", Type::Int64}, {"i32", Type::Float64}, {"i32", Type::Decimal128(20, 0)},
           {"f64", Type::Float32}, {"f32", Type::Int64}, {"p", Type::Decimal128(8, 2)}, {"p", Type::Decimal128(12, 3)}, {"p", Type::Decimal128(12, 1)},
           {"dt", Type::Timestamp(TimeUnit::Micro)}, {"dt", Type::Int32}, {"s", Type::Binary()}, {"st", Type::Struct({{"x", Type::Int32}})}, {"st", Type::Int64}}) {
    const auto message = Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, {{.path = path}}, {.columns = {{.name = name, .type = type}}}); });
    CHECK(Has(message, "'" + name) && Has(message, path) && Has(message, name == "st" && type.is_nested() ? "int32" : type.ToString()));
  }
}
}  // namespace

int main(int argc, char** argv) {
  CHECK(argc == 2);
  const std::filesystem::path fixtures(argv[1]);
  const std::pair<const char*, std::function<void()>> tests[]{
      {"every query", EveryQuerySeesTheWideType},
      {"another writer", [&] { AnotherWriter(fixtures); }},
      {"statistics", TheStatisticsStillCount},
      {"other types", OtherTypesAreErrors},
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
