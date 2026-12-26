// SPDX-License-Identifier: MIT
// Tables whose columns have got a wider type since some of their files were written.
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <exception>
#include <filesystem>
#include <functional>
#include <memory>
#include <iostream>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "check.h"
#include "parquet_compare.h"
#include "parquet_field_ids.h"
#include "parquet_files.h"
#include "parquet/column.h"
#include "parquet_plain_page.h"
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

// The column has another name in the first file, is not in the second, and has got its wide type in the third.
// The last one still has a dropped column of that name.
void AColumnCanChangeInEveryWay() {
  Folder folder;
  Session session(MakeTestRuntime({2, 1, 512 << 20}));
  const auto file = [&](const std::string& sql, const Ids& ids) { return InMemory(WithIds(*Load(folder.Write(session, sql)), ids)); };
  session.RegisterQuery("t", ScanParquet(session, {
      file("SELECT range AS id, CASE WHEN range <> 1 THEN CAST(range * 2000000000 - 2000000000 AS INTEGER) END AS cost FROM range(0, 3)", {{"id", 1}, {"cost", 9}}),
      file("SELECT range AS id FROM range(3, 5)", {{"id", 1}}),
      file("SELECT range * 1000000000 AS price, range AS id FROM range(5, 7)", {{"id", 1}, {"price", 9}}),
      file("SELECT range AS id, CAST(99 AS INTEGER) AS price FROM range(7, 8)", {{"id", 1}, {"price", 2}})}, {.columns = {
      {.name = "id", .type = Type::Int64, .field_ids = {1}},
      {.name = "price", .type = Type::Int64, .field_ids = {9}, .missing = Value::Int64(3000000000)}}}));
  using Lines = std::vector<std::string>;
  CHECK(Ask(session, "SELECT * FROM t") == (Lines{"0|-2000000000", "1|null", "2|2000000000", "3|3000000000", "4|3000000000", "5|5000000000", "6|6000000000", "7|3000000000"}));
  CHECK(Ask(session, "SELECT id FROM t WHERE price > 2147483647") == (Lines{"3", "4", "5", "6", "7"}));
  CHECK(Ask(session, "SELECT id FROM t WHERE price IN (SELECT 2000000000 + range * 3000000000 FROM range(0, 2)) ORDER BY id") == (Lines{"2", "5"}));
  CHECK(Ask(session, "SELECT min(price), max(price), count(price) FROM t") == Lines{"-2000000000|6000000000|7"});
}

// A page that takes 14 KB in the file has 360,000 numbers. There is room for them once with eight bytes.
void ALargePageIsWidenedInPlace() {
  Folder folder;
  Session session(MakeTestRuntime({1, 1, 512 << 20})), small(MakeTestRuntime({1, 1, 512 << 20}), 4 << 20);
  const auto path = folder.Write(session, "SELECT CAST(range AS INTEGER) AS n FROM range(0, 360000)",
                                 {.compression = ParquetCompression::Uncompressed, .row_group_rows = 360000, .page_rows = 360000});
  small.RegisterQuery("t", ScanParquet(small, {{.path = path}}, {.columns = {{.name = "n", .type = Type::Int64}}}));
  CHECK(Ask(small, "SELECT n FROM t LIMIT 1") == std::vector<std::string>{"0"});
  CHECK(Ask(small, "SELECT sum(n), count(*) FROM t WHERE n >= 359990") == std::vector<std::string>{"3599945|10"});
}

// What a scan with the old type reports or ignores, one with the wide type must not believe.
void DamageDoesNotPass(const std::filesystem::path& fixtures) {
  Folder folder;
  Session session(MakeTestRuntime({1, 1, 512 << 20}));
  using Lines = std::vector<std::string>;
  const std::vector<ParquetColumn> wide{{.name = "n", .type = Type::Int64}};
  // Bounds of eight bytes for a column of four. One of them alone is enough to doubt.
  const auto good = Load(folder.Write(session, "SELECT CAST(1234567 AS INTEGER) AS n FROM range(0, 3)"));
  for (const int broken : {1, 2, 3}) {
    session.RegisterQuery("t", ScanParquet(session, {InMemory(WithFooter(*good, [&](auto& footer) {
      const int64_t wrong = 4296201863;
      const std::string bytes(reinterpret_cast<const char*>(&wrong), sizeof(wrong));
      auto& stats = footer.row_groups[0].columns[0].meta_data.statistics;
      if (broken & 1) stats.__set_min_value(bytes), stats.__set_min(bytes);
      if (broken & 2) stats.__set_max_value(bytes), stats.__set_max(bytes);
    }))}, {.columns = wide}));
    CHECK(Ask(session, "SELECT count(*) FROM t WHERE n = 1234567") == Lines{"3"});
    CHECK(Ask(session, "SELECT count(*) FROM t WHERE n > 2147483647") == Lines{"0"});
    CHECK(Ask(session, "SELECT min(n), max(n) FROM t") == Lines{"1234567|1234567"});
  }
  // One number more than there are rows in a page with delta encoding.
  auto damaged = std::make_shared<Bytes>(*Load(fixtures / "arrow-narrow-numbers.parquet"));
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  int64_t offset = 0;
  (void)WithFooter(*damaged, [&](auto& footer) { offset = footer.row_groups[0].columns[2].meta_data.data_page_offset; });
  auto* bytes = reinterpret_cast<uint8_t*>(damaged->data()) + offset;
  auto header = std::make_shared<Transport>(bytes, 200, Transport::OBSERVE);
  quixote_thrift::thrift::protocol::TCompactProtocolT<Transport> protocol(header);
  quixote::detail::parquet_format::PageHeader page;
  page.read(&protocol);
  auto* values = bytes + 200 - header->available_read();
  uint32_t levels;
  std::memcpy(&levels, values, 4);
  values += 4 + levels;
  CHECK(values[0] == 0x80 && values[1] == 1 && values[2] == 4 && (values[3] & 127) != 127);  // Blocks of 128 numbers in 4 parts.
  ++values[3];
  for (const auto& columns : {std::vector<ParquetColumn>{{.name = "delta", .type = Type::Int32}}, {{.name = "delta", .type = Type::Int64}}}) {
    session.RegisterQuery("t", ScanParquet(session, {InMemory(damaged)}, {.columns = columns}));
    CHECK(Has(Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT sum(delta) FROM t").Collect(); }), "delta count"));
  }
}

// The same file with these INT96 as its last column. Each has the nanoseconds of a day and the number of that day.
std::shared_ptr<const Bytes> WithInt96(const Bytes& file, const std::vector<std::pair<int64_t, int32_t>>& values) {
  std::string bytes;
  for (const auto& [nanos, day] : values)
    bytes.append(reinterpret_cast<const char*>(&nanos), 8).append(reinterpret_cast<const char*>(&day), 4);
  detail::parquet_format::SchemaElement type;
  type.__set_type(detail::parquet_format::Type::INT96);
  // Nobody may use bounds of this type. These are wrong.
  return WithLastColumn(file, type, bytes, bytes.substr(0, 12), bytes.substr(0, 12));
}

// INT96 says neither the unit nor the zone of its timestamps. The table does.
void TheTableDecidesAboutInt96() {
  Folder folder;
  Session session(MakeTestRuntime());
  constexpr int32_t k1970 = 2'440'588, kFirst = 1'721'426, kLast = 5'373'484;  // The others are 0001-01-01 and 9999-12-31.
  const auto file = InMemory(WithInt96(*Load(folder.Write(session, "SELECT range AS id, 0 AS t FROM range(1, 5)")),
      {{1'999, k1970}, {1'000'000, kFirst}, {86'399'999'999'999, kLast}, {1'000, k1970}}), "old.parquet");
  const auto table = [&](const Type& type) {
    session.RegisterQuery("t", ScanParquet(session, {file}, {.columns = {{.name = "id", .type = Type::Int64}, {.name = "t", .type = type}}}));
  };
  using Lines = std::vector<std::string>;
  const std::string texts = "SELECT id, CAST(t AS VARCHAR) FROM t ORDER BY id";
  table(Type::Timestamp(TimeUnit::Micro));
  CHECK(Ask(session, texts) == (Lines{"1|1970-01-01 00:00:00.000001", "2|0001-01-01 00:00:00.001", "3|9999-12-31 23:59:59.999999", "4|1970-01-01 00:00:00.000001"}));
  CHECK(Ask(session, "SELECT count(*), sum(id) FROM t WHERE t < TIMESTAMP '1960-01-01' OR t > TIMESTAMP '2500-01-01'") == Lines{"2|5"});
  CHECK(Ask(session, "SELECT count(*), sum(id) FROM t WHERE t = TIMESTAMP '1970-01-01 00:00:00.000001'") == Lines{"2|5"});
  CHECK(Ask(session, "SELECT CAST(min(t) AS VARCHAR), CAST(max(t) AS VARCHAR) FROM t") == Lines{"0001-01-01 00:00:00.001|9999-12-31 23:59:59.999999"});
  table(Type::Timestamp(TimeUnit::Micro, "UTC"));
  CHECK(Ask(session, texts + " LIMIT 1") == Lines{"1|1970-01-01 00:00:00.000001+00"});
  table(Type::Timestamp(TimeUnit::Milli));
  CHECK(Ask(session, texts + " LIMIT 2") == (Lines{"1|1970-01-01 00:00:00", "2|0001-01-01 00:00:00.001"}));
  table(Type::Timestamp(TimeUnit::Nano));
  CHECK(Ask(session, "SELECT sum(id) FROM t") == Lines{"10"});
  CHECK(Has(Fails(ErrorCode::Invalid, [&] { (void)session.Sql(texts).Collect(); }), "\"t\" has an INT96 timestamp outside of the range of its type timestamp(ns)"));
  for (const auto& type : {Type(Type::Int64), Type(Type::Date32), Type::Time(TimeUnit::Nano)})
    CHECK(Has(Fails(ErrorCode::Invalid, [&] { table(type); }), "is timestamp(us)"));
}

// A UUID is text, unless a table wants its 16 bytes.
void TheTableDecidesAboutUuids() {
  Folder folder;
  Session session(MakeTestRuntime());
  namespace format = quixote::detail::parquet_format;
  format::SchemaElement type;
  type.__set_type(format::Type::FIXED_LEN_BYTE_ARRAY);
  type.__set_type_length(16);
  format::LogicalType logical;
  logical.__set_UUID({});
  type.__set_logicalType(logical);
  std::string bytes;
  for (int i = 0; i < 48; ++i) bytes += static_cast<char>(i * 5);
  const auto file = InMemory(WithLastColumn(*Load(folder.Write(session, "SELECT range AS id, 0 AS u FROM range(0, 3)")), type, bytes, bytes.substr(0, 16), bytes.substr(32)));
  const auto table = [&](const Type& wanted) {
    session.RegisterQuery("t", ScanParquet(session, {file}, {.columns = {{.name = "id", .type = Type::Int64}, {.name = "u", .type = wanted}}}));
  };
  const auto pruned = [&](const std::string& condition) {
    const auto result = session.Sql("SELECT count(*) FROM t WHERE " + condition).Collect({.profile = true});
    const auto profile = *result.profile();
    for (const auto& op : profile.operators) if (op.name == "ParquetScan") return op.row_groups_pruned == 1;
    return false;
  };
  using Lines = std::vector<std::string>;
  table(Type::Utf8);
  CHECK(Ask(session, "SELECT u FROM t ORDER BY id") == (Lines{"00050a0f-1419-1e23-282d-32373c41464b", "50555a5f-6469-6e73-787d-82878c91969b", "a0a5aaaf-b4b9-bec3-c8cd-d2d7dce1e6eb"}));
  CHECK(Ask(session, "SELECT id FROM t WHERE u > '50555a5f-6469-6e73-787d-82878c91969b'") == Lines{"2"});
  CHECK(pruned("u > 'a0a5aaaf-b4b9-bec3-c8cd-d2d7dce1e6eb'") && !pruned("u = 'a0a5aaaf-b4b9-bec3-c8cd-d2d7dce1e6eb'"));
  table(Type::Binary());
  CHECK(Ask(session, "SELECT hex(u) FROM t ORDER BY id LIMIT 1") == Lines{"00050A0F14191E23282D32373C41464B"});
  CHECK(Ask(session, "SELECT id FROM t WHERE u = X'50555a5f64696e73787d82878c91969b'") == Lines{"1"});
  CHECK(pruned("u > X'a0a5aaafb4b9bec3c8cdd2d7dce1e6eb'") && !pruned("u = X'a0a5aaafb4b9bec3c8cdd2d7dce1e6eb'"));
  CHECK(Has(Fails(ErrorCode::Invalid, [&] { table(Type::Int64); }), "is utf8"));
}

// The texts of three UUIDs take 120 bytes with their lengths, and the UUIDs only 48.
void APageCanGetTooLarge() {
  Folder folder;
  Session session(MakeTestRuntime());
  namespace format = quixote::detail::parquet_format;
  format::SchemaElement type;
  type.__set_type(format::Type::FIXED_LEN_BYTE_ARRAY);
  type.__set_type_length(16);
  format::LogicalType logical;
  logical.__set_UUID({});
  type.__set_logicalType(logical);
  const auto old = Load(folder.Write(session, "SELECT range AS id, 0 AS u FROM range(0, 3)"));
  const std::string bytes = std::string(16, '\x01') + std::string(16, '\x02') + std::string(16, '\x03');
  auto& largest = quixote::detail::parquet_scan::LargestConvertedPage();
  const auto usual = largest.load();
  for (const bool dictionary : {false, true}) {
    session.RegisterQuery("t", ScanParquet(session, {InMemory(WithLastColumn(*old, type, bytes, bytes.substr(0, 16), bytes.substr(32), dictionary))}));
    largest = 119;
    for (const char* query : {"SELECT u FROM t", "SELECT count(*) FROM t WHERE u > '02'", "SELECT sum(length(u)) FROM t"})
      CHECK(Has(Fails(ErrorCode::ResourceLimit, [&] { (void)session.Sql(query).Collect(); }), "too large to convert"));
    largest = 120;
    CHECK(Ask(session, "SELECT id FROM t WHERE u = '02020202-0202-0202-0202-020202020202'") == std::vector<std::string>{"1"});
    largest = usual;
  }
}

// FLOAT16 reads as FLOAT, and a table can have DOUBLE by now.
void HalfFloats() {
  Folder folder;
  Session session(MakeTestRuntime());
  namespace format = quixote::detail::parquet_format;
  format::SchemaElement half;
  half.__set_type(format::Type::FIXED_LEN_BYTE_ARRAY);
  half.__set_type_length(2);
  format::LogicalType logical;
  logical.__set_FLOAT16({});
  half.__set_logicalType(logical);
  // 1.5, -2, the smallest number above zero, and the largest one.
  const uint16_t values[]{0x3E00, 0xC000, 0x0001, 0x7BFF};
  const auto bytes = [&](size_t first, size_t count) { return std::string(reinterpret_cast<const char*>(values + first), 2 * count); };
  const auto old = InMemory(WithLastColumn(*Load(folder.Write(session, "SELECT range AS id, 0 AS h FROM range(0, 4)")), half, bytes(0, 4), bytes(1, 1), bytes(3, 1)));
  const auto now = ParquetFile{.path = folder.Write(session, "SELECT 4 AS id, 0.1::DOUBLE AS h")};
  const auto table = [&](const Type& type, std::vector<ParquetFile> files) {
    session.RegisterQuery("t", ScanParquet(session, files, {.columns = {{.name = "id", .type = Type::Int64}, {.name = "h", .type = type}}}));
  };
  using Lines = std::vector<std::string>;
  table(Type::Float64, {old, now});
  CHECK(Ask(session, "SELECT id FROM t WHERE h = 1.5 OR h = -2 OR h = 65504 OR h = 5.9604644775390625e-8 OR h = 0.1 ORDER BY id") == (Lines{"0", "1", "2", "3", "4"}));
  CHECK(Ask(session, "SELECT min(h), max(h) FROM t") == Lines{"-2.000000|65504.000000"});
  table(Type::Float32, {old});
  CHECK(Ask(session, "SELECT id FROM t WHERE h > 1 ORDER BY id") == (Lines{"0", "3"}));
  // The bounds count, with either type: nothing is below the smallest number.
  for (const auto& type : {Type(Type::Float32), Type(Type::Float64)}) {
    table(type, {old});
    const auto result = session.Sql("SELECT count(*) FROM t WHERE h < -2").Collect({.profile = true});
    const auto profile = *result.profile();
    for (const auto& op : profile.operators) if (op.name == "ParquetScan") CHECK(op.row_groups_pruned == 1);
  }
  CHECK(Has(Fails(ErrorCode::Invalid, [&] { table(Type::Decimal128(5, 2), {old}); }), "is float"));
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
      {"every way", AColumnCanChangeInEveryWay},
      {"large page", ALargePageIsWidenedInPlace},
      {"damage", [&] { DamageDoesNotPass(fixtures); }},
      {"int96", TheTableDecidesAboutInt96},
      {"uuids", TheTableDecidesAboutUuids},
      {"too large", APageCanGetTooLarge},
      {"half floats", HalfFloats},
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
