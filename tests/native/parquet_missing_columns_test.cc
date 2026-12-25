// SPDX-License-Identifier: MIT
// Files that lack columns of their table. A scan gives what the same table gives when it is written in one piece.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cmath>
#include <exception>
#include <filesystem>
#include <iostream>
#include <map>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "check.h"
#include "parquet/constant_column.h"
#include "parquet/file.h"
#include "parquet/table_columns.h"
#include "parquet_field_ids.h"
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

// A scan whose row groups are divided into parts of 170 rows if there are enough threads.
Query InParts(Session& session, const std::vector<ParquetFile>& files, const std::vector<ParquetColumn>& columns) {
  using namespace detail;
  std::vector<parquet_scan::ScanFile> inputs;
  for (const auto& file : files) inputs.push_back({.path = file.path, .hidden = file.hidden, .values = file.values});
  const parquet_scan::TableColumns table(columns);
  return QueryAccess::Make(session, std::make_shared<Input>(parquet_scan::MakeScan(
      inputs, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 170, {}, &table)));
}

std::vector<ParquetColumn> TableOf(const std::vector<Late>& late) {
  std::vector<ParquetColumn> columns{{.name = "id", .type = Type::Int64}, {.name = "a", .type = Type::Int64}};
  for (const auto& [name, now, old, value] : late) columns.push_back({.name = name, .type = value.type(), .missing = value});
  return columns;
}

void EveryQuerySeesTheValues() {
  Folder folder;
  const auto late = LateColumns();
  Session one(MakeTestRuntime({1, 1, 512 << 20})), four(MakeTestRuntime({4, 2, 512 << 20}));
  const auto columns = TableOf(late);
  // The first file has none of the columns, the second some, and the last all. Their order is another one each time.
  const auto oldest = folder.Write(four, Select(late, 0, kOld, 0, false)), newest = folder.Write(four, Select(late, kMiddle, kRows, late.size(), false));
  const auto middle = folder.Write(four, "SELECT s, n, i, a, id, i4, i2 FROM (" + Select(late, kOld, kMiddle, 5, false) + ") ORDER BY id");
  const auto old_part = Select(late, 0, kOld, 0, true), middle_part = Select(late, kOld, kMiddle, 5, true), new_part = Select(late, kMiddle, kRows, late.size(), true);
  const auto all = "SELECT * FROM (SELECT * FROM (" + old_part + ") UNION ALL SELECT * FROM (" + middle_part + ") UNION ALL SELECT * FROM (" + new_part + "))";
  const auto whole = folder.Write(four, all + " ORDER BY id"), fewer = folder.Write(four, all + " WHERE id >= 300 AND (id < 2500 OR id > 2700) AND id <> 5000 ORDER BY id");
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
      for (const auto& scan : {ScanParquet(*session, files, {.columns = columns}), InParts(*session, files, columns)}) {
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

// Four threads read parts of one row group, and the hidden rows lie at the border of two of them.
void ThreadsShareARowGroup() {
  Folder folder;
  Session session(MakeTestRuntime({4, 2, 512 << 20}));
  const auto late = LateColumns();
  const auto path = folder.Write(session, Select(late, 0, 997, 0, false));
  session.RegisterQuery("t", ScanParquet(session, folder.Write(session, "SELECT * FROM (" + Select(late, 0, 997, 0, true) + ") WHERE id < 160 OR id >= 180")));
  std::vector<std::vector<std::string>> want;
  for (const auto* sql : kQueries) want.push_back(Ask(session, sql));
  session.RegisterQuery("t", InParts(session, {{.path = path, .hidden = {{160, 180}}}}, TableOf(late)));
  for (size_t q = 0; q < std::size(kQueries); ++q)
    if (Ask(session, kQueries[q]) != want[q]) throw std::runtime_error(kQueries[q]);
  for (const std::string sql : {"SELECT * FROM t", "SELECT sum(id), sum(i), max(s) FROM t WHERE a < 900", "SELECT s, count(*), sum(i4) FROM t GROUP BY s"}) {
    const auto profile = *session.Sql(sql).Collect({.profile = true}).profile();
    CHECK(std::ranges::count_if(profile.spans, [](const auto& span) { return span.name == "ParquetScan.RowRange"; }) == 4);
  }
}

// One file under two names, as partitions with other values. The footers are equal, the statistics are not.
void EachFileHasItsOwnValue() {
  Folder folder;
  Session session(MakeTestRuntime({4, 2, 512 << 20}));
  const auto path = folder.Write(session, "SELECT range AS id FROM range(0, 2500)");
  const auto with = folder.Write(session, "SELECT range AS id, CAST(5 AS BIGINT) AS p, 'x' AS s FROM range(0, 2500)");
  const auto p = [](int64_t value) { return std::map<std::string, Value>{{"p", Value::Int64(value)}}; };
  const auto null = Value::Null(Type::Int64);
  const auto scan = [&](std::vector<ParquetFile> files) {
    return ScanParquet(session, std::move(files), {.columns = {{.name = "p", .type = Type::Int64, .missing = Value::Int64(9)},
        {.name = "id", .type = Type::Int64}, {.name = "s", .type = Type::Utf8, .missing = Value::Utf8("none")}}});
  };
  // A file that has the column gives its own values. Iceberg wants that, and nobody knows it before the footer is read.
  session.RegisterQuery("t", scan({{.path = path, .values = p(1)}, {.path = path, .values = p(2)}, {.path = path, .values = {{"p", null}}},
                                   {.path = path}, {.path = with, .values = p(1)}}));
  using Lines = std::vector<std::string>;
  CHECK(Ask(session, "SELECT p, s, count(*), sum(id) FROM t GROUP BY p, s ORDER BY p NULLS LAST") ==
        (Lines{"1|none|2500|3123750", "2|none|2500|3123750", "5|x|2500|3123750", "9|none|2500|3123750", "null|none|2500|3123750"}));
  CHECK(Ask(session, "SELECT min(p), max(p), count(p), count(*) FROM t") == Lines{"1|9|10000|12500"});
  // The statistics rule out every other file, and prove the condition for each row of this one. A file has 18
  // pages for each of its own columns. The profile does not count those that the scan makes up.
  struct Case { std::string condition; uint64_t files, pages; };
  for (const auto& [condition, matching, pages] : std::vector<Case>{{"p = 2", 1, 18}, {"p = 5", 1, 36}, {"p IS NULL", 1, 18},
           {"p = 4", 0, 0}, {"p > 2", 2, 54}, {"p = 9 AND s = 'none'", 1, 18}}) {
    const auto table = session.Sql("SELECT count(*), sum(id) FROM t WHERE " + condition).Collect({.profile = true});
    CHECK(Rows(table) == Lines{matching ? std::to_string(matching * 2500) + "|" + std::to_string(matching * 3123750) : "0|null"});
    const auto profile = *table.profile();
    for (const auto& op : profile.operators)
      if (op.name == "ParquetScan") CHECK(op.row_groups_total == 15 && op.row_groups_pruned == 15 - 3 * matching && op.pages_total == pages);
  }
  // Two scans of one file in a query, with other values each.
  session.RegisterQuery("a", scan({{.path = path, .values = p(1)}}));
  session.RegisterQuery("b", scan({{.path = path, .values = p(2)}}));
  CHECK(Ask(session, "SELECT a.p, b.p, count(*), sum(a.id) FROM a JOIN b ON a.id = b.id WHERE a.id < 50 GROUP BY a.p, b.p") == Lines{"1|2|50|1225"});
  CHECK(Ask(session, "SELECT p, count(*) FROM (SELECT * FROM a UNION ALL SELECT * FROM b) GROUP BY p ORDER BY p") == (Lines{"1|2500", "2|2500"}));
  CHECK(Ask(session, "SELECT count(*) FROM a JOIN b ON a.p = b.p") == Lines{"0"});
}

Expr Literal(const Value& value) {
  const auto& type = value.type();
  if (type == Type::Boolean) return Lit(value.as_bool());
  if (type == Type::UInt64) return LitUInt64(value.as_uint64());
  if (type.integer_bits()) return Lit(value.as_int64()).Cast(type);
  if (type == Type::Float32) return LitFloat32(static_cast<float>(value.as_double()));
  if (type == Type::Float64) return Lit(value.as_double());
  if (type.is_text()) return LitUtf8(value.as_string()).Cast(type);
  if (type == Type::Binary() || type == Type::LargeBinary()) return LitBinary(value.as_string()).Cast(type);
  if (type == Type::Date32) return Lit(std::chrono::sys_days(std::chrono::days(value.as_int64())));
  if (type.id() == TypeId::Decimal128) return LitDecimal(value.ToString()).Cast(type);
  return LitTicks(value.as_int64(), type);
}

// The bits of every type, through the filter and the projection.
void EveryTypeCanHaveAValue() {
  Folder folder;
  Session session(MakeTestRuntime({2, 1, 512 << 20}));
  const auto path = folder.Write(session, "SELECT range AS id FROM range(0, 1500)");
  const auto low = [](Type type) { return Value::Integer(type, int64_t{-1} << (type.integer_bits() - 1)); };
  const auto high = [](Type type) { return Value::Integer(type, ~uint64_t{0} >> (64 - type.integer_bits())); };
  const auto text = std::string("a\0\xc3\xa9", 4);
  const std::vector<Value> values{
      Value::Boolean(true), Value::Boolean(false), low(Type::Int8), low(Type::Int16), low(Type::Int32), low(Type::Int64),
      high(Type::UInt8), high(Type::UInt16), high(Type::UInt32), high(Type::UInt64),
      Value::Float32(-1.5F), Value::Float64(1e300), Value::Float64(-0.0), Value::Float64(std::numeric_limits<double>::quiet_NaN()),
      Value::Utf8(""), Value::Utf8(text), Value::LargeUtf8(text), Value::Binary("\xff\xfe"), Value::LargeBinary(""),
      Value::Temporal(Type::Date32, -1), Value::Temporal(Type::Timestamp(TimeUnit::Micro), 1766664000123456),
      Value::Temporal(Type::Timestamp(TimeUnit::Nano, "UTC"), -1), Value::Temporal(Type::Timestamp(TimeUnit::Milli, "Europe/Berlin"), 7),
      Value::Decimal(Type::Decimal128(9, 9), -1, ~uint64_t{0}), Value::Decimal(Type::Decimal128(18, 0), 0, 999999999999999999),
      Value::Decimal(Type::Decimal128(38, 5), -(int64_t{1} << 60), 12345)};
  for (const auto& value : values) {
    const auto name = value.type().ToString();
    const auto literal = Literal(value);
    try {
      const auto scan = [&](const Value& missing) {
        return ScanParquet(session, {{.path = path}}, {.columns = {{.name = "id", .type = Type::Int64}, {.name = "v", .type = value.type(), .missing = missing}}});
      };
      const auto count = [&](const Query& query) { return query.Collect().num_rows(); };
      const auto given = scan(value), null = scan(Value::Null(value.type()));
      CHECK(given.schema().fields[1].type == value.type() && !given.schema().fields[1].name.empty());
      CHECK(count(given.Filter(Col("v").Equal(literal))) == 1500);
      CHECK(count(given.Filter(Col("v").NotEqual(literal))) == 0);
      CHECK(count(given.Filter(Col("v").IsNull())) == 0);
      CHECK(count(null.Filter(Col("v").IsNull().And(Col("id").Less(Lit(int64_t{700}))))) == 700);
      CHECK(count(null.Filter(Col("v").Equal(literal))) == 0);
      // Without the statistics: each row has the value, and all have the same.
      CHECK(count(given.Filter(Col("v").Equal(literal).Equal(Col("id").GreaterEqual(Lit(int64_t{0}))))) == 1500);
      CHECK(count(given.GroupBy({Col("v")}, {Col("id").Sum().Alias("m")})) == 1);
      CHECK(count(null.GroupBy({Col("v")}, {Col("id").Sum().Alias("m")})) == 1);
      if (value.type().id() == TypeId::Timestamp && value.type().unit() != TimeUnit::Micro) continue;  // Not for our writer.
      // The file that comes out of it has the column.
      const auto written = (folder.dir / "written.parquet").string();
      WriteParquet(given, written, {.overwrite = true});
      CHECK(count(ScanParquet(session, written).Filter(Col("v").Equal(literal))) == 1500);
    } catch (const std::exception& error) { throw std::runtime_error(name + ": " + error.what()); }
  }
}

// 30 GB if each row had its own copy.
void ALongTextStaysOnce() {
  Folder folder;
  const auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  Session session(runtime, 48 << 20);
  const auto path = folder.Write(session, "SELECT range AS id FROM range(0, 300000)", {.row_group_rows = 150000, .page_rows = 20000});
  const std::string text(100000, 'x');
  const std::vector<ParquetColumn> columns{{.name = "id", .type = Type::Int64}, {.name = "s", .type = Type::Utf8, .missing = Value::Utf8(text)}};
  const auto before = runtime->stats().metadata_logical_bytes;
  {
    const auto ten = ScanParquet(session, std::vector<ParquetFile>(10, {.path = path}), {.columns = columns});
    const auto held = runtime->stats().metadata_logical_bytes - before;
    CHECK(held >= text.size() && held < 2 * text.size());
  }
  CHECK(runtime->stats().metadata_logical_bytes == before);
  session.RegisterQuery("t", ScanParquet(session, {{.path = path}}, {.columns = columns}));
  using Lines = std::vector<std::string>;
  CHECK(Ask(session, "SELECT count(*), sum(strlen(s)) FROM t") == Lines{"300000|30000000000"});
  CHECK(Ask(session, "SELECT count(*) FROM t WHERE s LIKE '%xy%' OR id % 3 = 0") == Lines{"100000"});
  CHECK(Ask(session, "SELECT id, s FROM t WHERE id = 299999") == Lines{"299999|" + text});
  CHECK(Ask(session, "SELECT id, strlen(s) FROM t ORDER BY id DESC LIMIT 2") == (Lines{"299999|100000", "299998|100000"}));
  CHECK(Ask(session, "SELECT strlen(s), count(*) FROM t GROUP BY s") == Lines{"100000|300000"});
}

void AFileCanLackEveryColumn() {
  Folder folder;
  Session session(MakeTestRuntime({2, 1, 512 << 20}));
  const auto path = folder.Write(session, "SELECT range AS other FROM range(0, 2500)");
  const std::vector<ParquetColumn> columns{{.name = "a", .type = Type::Int64, .nullable = false, .missing = Value::Int64(3)},
                                           {.name = "b", .type = Type::Utf8, .missing = Value::Null(Type::Utf8)}};
  const auto scan = ScanParquet(session, {{.path = path}, {.path = path, .hidden = {{1, 2500}}}}, {.columns = columns});
  // The one value of a column that is NOT NULL is not null.
  CHECK((scan.schema() == Schema{{{"a", Type::Int64, false}, {"b", Type::Utf8, true}}, {}}));
  session.RegisterQuery("t", scan);
  CHECK(Ask(session, "SELECT count(*), sum(a), count(b) FROM t") == std::vector<std::string>{"2501|7503|0"});
  CHECK(Ask(session, "SELECT a, b, count(*) FROM t WHERE a < 5 GROUP BY a, b") == std::vector<std::string>{"3|null|2501"});
  CHECK(Ask(session, "SELECT * FROM t LIMIT 1") == std::vector<std::string>{"3|null"});
}

// The old `price` was dropped, and another one came later. Old files only have the first.
void AColumnThatCameBackIsNew() {
  Folder folder;
  Session session(MakeTestRuntime({2, 1, 512 << 20}));
  const auto file = [&](const Ids& ids) {
    return InMemory(WithIds(*Load(folder.Write(session, "SELECT range AS id, range * 10 AS price FROM range(0, 3)")), ids));
  };
  const std::vector<ParquetColumn> columns{{.name = "id", .type = Type::Int64, .field_ids = {1}},
      {.name = "price", .type = Type::Int64, .field_ids = {9}, .missing = Value::Null(Type::Int64)}};
  session.RegisterQuery("t", ScanParquet(session, {file({{"id", 1}, {"price", 2}}), file({{"id", 1}, {"price", 9}})}, {.columns = columns}));
  CHECK(Ask(session, "SELECT id, price FROM t") == (std::vector<std::string>{"0|null", "1|null", "2|null", "0|0", "1|10", "2|20"}));
  // Under another name, a file has the column, and a NULL there is a NULL. Neither default counts for it. The old
  // files have the dropped column with the same type and name. They are not compressed, and their columns lie side
  // by side, as a reader on macOS likes them to read them at once.
  const ParquetWriteOptions plain{.compression = ParquetCompression::Uncompressed};
  const auto dropped = InMemory(WithIds(*Load(folder.Write(session, "SELECT CAST(99 AS BIGINT) AS cost, range AS x FROM range(0, 5000)", plain)), {{"cost", 2}, {"x", 3}}));
  auto valued = dropped, renamed = InMemory(WithIds(*Load(folder.Write(session, "SELECT CAST(NULL AS BIGINT) AS price, CAST(1 AS BIGINT) AS x"
      " UNION ALL SELECT 5, 2", plain)), {{"price", 9}, {"x", 3}}));
  valued.values = renamed.values = {{"cost", Value::Int64(7)}};
  session.RegisterQuery("t", ScanParquet(session, {valued, renamed, dropped}, {.columns = {
      {.name = "cost", .type = Type::Int64, .field_ids = {9}, .missing = Value::Int64(-1)}, {.name = "x", .type = Type::Int64, .field_ids = {3}}}}));
  using Lines = std::vector<std::string>;
  CHECK(Ask(session, "SELECT cost, count(*), sum(x) FROM t GROUP BY cost ORDER BY cost") == (Lines{"-1|5000|12497500", "5|1|2", "7|5000|12497500", "null|1|1"}));
  CHECK(Ask(session, "SELECT sum(cost), sum(x), count(cost), min(cost), max(cost) FROM t") == Lines{"30005|24995003|10001|-1|7"});
  CHECK(Ask(session, "SELECT count(*) FROM t WHERE cost IS NULL") == Lines{"1"});
  CHECK(Ask(session, "SELECT count(*) FROM t WHERE cost = 7") == Lines{"5000"});
  // Here nobody can say whether the file lacks the column. A value for missing ones does not change that.
  for (const auto& ids : {Ids{}, Ids{{"id", 1}}, Ids{{"price", 2}}})
    Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, {file(ids)}, {.columns = columns}); });
}

void AMistakeIsAnError() {
  Folder folder;
  Session session(MakeTestRuntime());
  const auto path = folder.Write(session, "SELECT range AS id FROM range(0, 3)");
  const auto fails = [&](ParquetColumn column, std::map<std::string, Value> values = {}, ErrorCode code = ErrorCode::Invalid) {
    column.name = "v";
    return Fails(code, [&] {
      (void)ScanParquet(session, {{.path = path}, {.path = path, .values = values}}, {.columns = {{.name = "id", .type = Type::Int64}, column}});
    });
  };
  auto message = fails({.type = Type::Int64});
  CHECK(Has(message, "'v'") && Has(message, "no value") && Has(message, path));
  CHECK(Has(fails({.type = Type::Int64}, {{"v", Value::Int64(1)}}), "no value"));  // The first file has none.
  CHECK(Has(fails({.type = Type::Int64, .missing = Value::Integer(Type::Int32, 1)}), "int32"));
  CHECK(Has(fails({.type = Type::Int64, .nullable = false, .missing = Value::Null(Type::Int64)}), "NOT NULL"));
  const ParquetColumn good{.type = Type::Int64, .missing = Value::Int64(1)};
  CHECK(Has(fails(good, {{"w", Value::Int64(1)}}), "'w'"));
  CHECK(Has(fails(good, {{"v", Value::Utf8("1")}}), "utf8"));
  CHECK(Has(fails(good, {{"id", Value::Utf8("1")}}), "'id'"));  // Also where the file has the column.
  CHECK(Has(fails({.type = Type::Utf8, .missing = Value::Utf8("\xff")}), "UTF-8"));
  fails({.type = Type::Utf8, .missing = Value::Utf8(std::string((1 << 20) + 1, 'x'))}, {}, ErrorCode::ResourceLimit);
  // A damaged footer can name any number of rows. The size is not known then.
  const detail::parquet_scan::ConstantColumn longest(Value::Utf8(std::string(1 << 20, 'x')));
  CHECK(longest.Range(1000).uncompressed_bytes > 1 << 20 && longest.Range(int64_t{1} << 62).uncompressed_bytes == -1);
  const auto list = Type::List(Type::Int64);
  fails({.type = list, .missing = Value::Null(list)}, {}, ErrorCode::NotImplemented);
  CHECK(Has(Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, {{.path = path, .values = {{"id", Value::Int64(1)}}}}); }), "ParquetScanOptions"));
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"every query", EveryQuerySeesTheValues},
      {"shared row group", ThreadsShareARowGroup},
      {"values of files", EachFileHasItsOwnValue},
      {"types", EveryTypeCanHaveAValue},
      {"long text", ALongTextStaysOnce},
      {"no column", AFileCanLackEveryColumn},
      {"new column", AColumnThatCameBackIsNew},
      {"mistakes", AMistakeIsAnError},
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
