// SPDX-License-Identifier: MIT
// Decimals with more digits than their type allows. A column from Arrow is taken as it is, so a DECIMAL(12, 2) can hold any number of
// 128 bits, and the engine keeps such a decimal in 64 bits in many places. An answer has to be the exact one or an error, whatever plan
// the query takes. The right answers come from the same numbers in a type with 38 digits.
#include <algorithm>
#include <cstdint>
#include <iostream>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "nested.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "parquet_pages.h"
#include "quixote/parquet.h"
#endif

using namespace quixote;
using namespace std::string_literals;

namespace {
constexpr std::string_view kTooLarge = "a value has more digits than its type decimal128(12, 2) allows";

bool Has(std::string_view text, std::string_view part) { return text.find(part) != std::string_view::npos; }
std::vector<std::string> RowsOf(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(detail::ShowRow(batch, row));
  return rows;
}

using Budget = std::shared_ptr<detail::QueryBudget>;
// The same memory as a column of another type.
detail::Column As(const Budget& budget, detail::Column column, const Type& type) {
  if (const auto from = column.children)
    column.children = detail::NestedColumns::Make(budget, type, from->length, [&](size_t i) { return As(budget, from->columns[i], type.fields()[i].type); });
  return column;
}
// The table with other types for some of its columns.
Table As(const Table& table, const std::map<std::string, Type>& types) {
  auto schema = table.schema();
  for (auto& field : schema.fields) if (const auto found = types.find(field.name); found != types.end()) field.type = found->second;
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 30);
  std::vector<Batch> batches;
  for (const auto& batch : table.batches()) {
    std::vector<detail::Column> columns;
    for (size_t c = 0; c < schema.fields.size(); ++c) columns.push_back(As(budget, detail::Columns(batch)[c], schema.fields[c].type));
    batches.push_back(detail::MakeBatch(budget, schema, batch.num_rows(), columns));
  }
  return Table::FromBatches(schema, batches);
}

// Queries over the table `t`, whose decimals are larger than their type, and over the same with 38 digits.
class Compared {
 public:
  Compared(size_t threads, Table narrow, Table wide) : session_(MakeTestRuntime({threads, 1, 512 << 20}), 256 << 20), narrow_(std::move(narrow)), wide_(std::move(wide)) {}
  // False if the query says that a value is too large.
  bool Same(const std::string& sql, bool ordered = false, std::optional<uint64_t> limit = {}) {
    std::vector<std::string> got;
    try { got = RowsOf(session_.Sql(sql, {{"t", session_.FromTable(narrow_)}}).Collect({.memory_limit = limit})); }
    catch (const EngineError& error) {
      if (error.code() != ErrorCode::Invalid || !Has(error.what(), kTooLarge)) throw std::runtime_error(sql + ": " + error.what());
      return false;
    }
    auto want = RowsOf(session_.Sql(sql, {{"t", session_.FromTable(wide_)}}).Collect());
    if (!ordered) std::ranges::sort(got), std::ranges::sort(want);
    if (got == want) return true;
    size_t at = 0;
    while (at < got.size() && at < want.size() && got[at] == want[at]) ++at;
    throw std::runtime_error(sql + ": " + std::to_string(got.size()) + " and " + std::to_string(want.size()) + " rows, and row " + std::to_string(at) + " is " +
                             (at < got.size() ? got[at] : "missing") + " and not " + (at < want.size() ? want[at] : "there"));
  }

 private:
  Session session_;
  const Table narrow_, wide_;
};

// Different small numbers, and a few large ones of either sign, which have the low bits of another number of their group. Under each null
// there is a large one, too. `one` is the same for all rows, `g` has many values, and
// `run` has eight equal ones in a row, but no order. The engine only partitions keys that have none.
constexpr int kRows = 12'000, kGroups = 4'000;
Table Numbers(const std::string& large) {
  Session session(MakeTestRuntime({1, 1, 512 << 20}), 256 << 20);
  const auto rows = std::to_string(kRows), groups = std::to_string(kGroups);
  const auto made = session.Sql("SELECT i, i % " + groups + " AS g, 1 AS one, i // 8 * 769 % 1500 AS run, (CASE WHEN i % 11 = 0 THEN 18446744073709551621 WHEN i % 200 = 3 AND i < " + groups + " THEN (1 - i // 200 % 2 * 2) * " + large +
                                " + (i + " + groups + ") % " + rows + " * 37 % 100003 ELSE i * 37 % 100003 END)::DECIMAL(38, 0) AS d, CASE WHEN i % 11 <> 0 THEN 0 END::DECIMAL(38, 0) AS there"
                                " FROM range(" + rows + ") AS r(i) ORDER BY i").Collect();
  auto schema = made.schema();
  schema.fields.pop_back();
  schema.fields.back() = {"d", Type::Decimal128(38, 2), true, {}};
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 30);
  std::vector<Batch> batches;
  for (const auto& batch : made.batches())
    for (uint64_t from = 0; from < batch.num_rows(); from += 500) {
      const auto all = detail::Columns(batch);
      std::vector<detail::Column> columns(all.begin(), all.end() - 1);
      CHECK(columns.back().offset == all.back().offset && !columns.back().value_width);
      columns.back().validity = all.back().validity;
      for (auto& column : columns) column.offset += from;
      batches.push_back(detail::MakeBatch(budget, schema, std::min<uint64_t>(500, batch.num_rows() - from), columns));
    }
  return Table::FromBatches(schema, batches);
}

struct Call { std::string sql; bool always = false; };  // Whether it never has to refuse, as it keeps whole numbers or needs none.
const std::vector<Call> kAggregates{
    {"sum(d)"}, {"min(d)", true}, {"max(d)", true}, {"count(DISTINCT d)"}, {"sum(DISTINCT d)"}, {"median(d)"}, {"quantile_disc(d, 0.9)"}, {"arg_max(i, d)"}, {"arg_min(i, d)"},
    {"arg_min(d, i)", true}, {"first(d ORDER BY i, g) FILTER (WHERE d IS NOT NULL)"}, {"string_agg(i::VARCHAR, ' ' ORDER BY d, i) FILTER (WHERE d IS NOT NULL)"},
    {"first(i ORDER BY d DESC, i) FILTER (WHERE d IS NOT NULL)"}};
const std::vector<std::string> kWindows{
    "sum(d) OVER (PARTITION BY {})", "max(d) OVER (PARTITION BY {} ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
    "first_value(d) OVER (PARTITION BY {} ORDER BY d IS NULL, i)", "count(DISTINCT d) OVER (PARTITION BY {})"};
// Statements that group, compare or carry the value itself. The last one is the way out that the error names.
const std::vector<Call> kStatements{
    {"SELECT d, count(*) FROM t GROUP BY d"}, {"SELECT DISTINCT d FROM t"}, {"SELECT d FROM t ORDER BY d DESC NULLS LAST LIMIT 90", true}, {"SELECT i, d FROM t WHERE d > 900", true},
    {"SELECT t.i, u.i AS j FROM t JOIN t AS u ON t.d = u.d AND t.g = u.g"}, {"SELECT t.i, u.i AS j FROM t JOIN t AS u ON t.d = u.d"}, {"SELECT t.i, u.i AS j FROM t LEFT JOIN (SELECT i, d FROM t WHERE i < 900) AS u ON t.d = u.d"},
    {"SELECT i FROM t WHERE NOT EXISTS (SELECT 1 FROM t AS u WHERE u.d = t.d AND u.i >= 4000)"}, {"SELECT d::DECIMAL(38, 2) AS x, count(*) FROM t GROUP BY 1", true}};

// Every number fits into 64 bits, or not all do. A grouping goes into partitions from so many groups on, or with 0 as it does by itself.
void ExactOrAnError(bool fits, size_t partitioned) {
  detail::PartitionedGroupingActivationGroups() = partitioned;
  int refused = 0;
  const auto wide = Numbers(fits ? "4611686018427387904" : "18446744073709551616");
  const auto narrow = As(wide, {{"d", Type::Decimal128(12, 2)}});
  for (const auto& [threads, limit] : std::vector<std::pair<size_t, std::optional<uint64_t>>>{{1, {}}, {4, {}}, {4, 32 << 20}}) {
    Compared compared(threads, narrow, wide);
    const auto check = [&, limit = limit](const std::string& sql, bool always, bool ordered = false) {
      const bool same = compared.Same(sql, ordered, limit);
      if (!same && (always || fits)) throw std::runtime_error("refused: " + sql);
      refused += !same;
    };
    for (const std::string key : {"g", "one", "run"}) {
      for (const auto& [call, always] : kAggregates) check("SELECT " + key + ", " + call + " AS x FROM t GROUP BY " + key, always);
      // An average is a DOUBLE, whose last digit depends on how it was computed.
      check("SELECT " + key + ", round(avg(d) / greatest(max(abs(d::DOUBLE)), 1), 9) AS x FROM t GROUP BY " + key, false);
      for (auto call : kWindows) check("SELECT i, " + call.replace(call.find("{}"), 2, key) + " AS x FROM t", true);
    }
    for (const auto& [sql, always] : kStatements) check(sql, always, Has(sql, "ORDER BY"));
  }
  CHECK((refused > 0) == !fits);
  detail::PartitionedGroupingActivationGroups() = 0;
}

// A number of the type has nothing left at such a place, and one with more digits does.
void Rounded() {
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  for (const std::string function : {"round", "trunc"}) {
    const auto run = [&](const std::string& number) {
      const auto table = As(session.Sql("SELECT " + number + "::DECIMAL(38, 0) AS d").Collect(), {{"d", Type::Decimal128(12, 2)}});
      return RowsOf(session.Sql("SELECT " + function + "(d, -11)::DECIMAL(38, 0) AS x FROM t", {{"t", session.FromTable(table)}}).Collect()).at(0);
    };
    CHECK(run("999999999999") == "0" && run("-999999999999") == "0");
    CHECK(run("10000000000000") == "100000000000" && run("-20000000000000") == "-200000000000");
    std::string error;
    try { run("18446744073709551616"); } catch (const EngineError& e) { error = e.what(); }
    CHECK(Has(error, "overflow"));
  }
}

// What is looked for is compared by its value, and not by what is left of it in a narrower type.
void Lookups() {
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  const Type narrow = Type::Decimal128(3, 1), wide = Type::Decimal128(38, 1);
  const auto type_of = [](const Type& item) { return std::map<std::string, Type>{{"l", Type::List(item)}, {"m", Type::Map(item, Type::Utf8)}, {"d", item}}; };
  // 1000.0 and 2.5 in the first row, and 1.0 in the second one.
  const auto items = session.Sql("SELECT i, l, MAP(l, v) AS m, 1000 AS x, f FROM (VALUES (0, [10000, 25]::DECIMAL(38, 0)[], ['large', 'b'], 1000.0::DOUBLE), (1, [10]::DECIMAL(38, 0)[], ['c'], 1.0)) AS t(i, l, v, f) ORDER BY i").Collect();
  Compared elements(1, As(items, type_of(narrow)), As(items, type_of(wide)));
  for (const std::string value : {"1000", "1000.00", "2.5", "2.55", "x", "f", "1e10"}) CHECK(elements.Same("SELECT i, list_contains(l, " + value + ") AS a, m[" + value + "] AS b FROM t"));
  CHECK(RowsOf(session.Sql("SELECT list_contains(l, x) AS a, m[x] AS b FROM t", {{"t", session.FromTable(As(items, type_of(narrow)))}}).Collect()) == (std::vector<std::string>{"true | 'large'", "false | NULL"}));
  // Now the value is larger than its type, and the elements have others.
  for (const std::string type : {"BIGINT", "SMALLINT", "UBIGINT", "DOUBLE", "DECIMAL(4, 0)", "DECIMAL(9, 2)"}) {
    const auto rows = session.Sql("SELECT i, d, l::" + type + "[] AS l, MAP(l::" + type + "[], [7, 8][:len(l)]) AS m FROM (VALUES (0, 10000::DECIMAL(38, 0), [1000, 5]), (1, 20, [2]), (2, 10005, [1000])) AS t(i, d, l) ORDER BY i").Collect();
    const auto values = session.FromTable(As(rows, {{"d", narrow}}));
    // A column, and one that is computed.
    for (const auto& [l, m] : {std::pair("l", "m"), {"CASE WHEN i < 9 THEN l END", "(CASE WHEN i < 9 THEN m END)"}})
      CHECK(RowsOf(session.Sql("SELECT list_contains("s + l + ", d) AS a, " + m + "[d] AS b FROM t ORDER BY i", {{"t", values}}).Collect()) == (std::vector<std::string>{"true | 7", "true | 7", "false | NULL"}));
  }
}

#ifdef QUIXOTE_TEST_PARQUET
using detail::Int128;
// A column of a file whose fields have so many bytes, although it says that it has only a few digits.
std::shared_ptr<const test::Bytes> File(const std::vector<std::optional<Int128>>& numbers, int bytes, test::Coding coding, int precision = 12) {
  auto type = test::PageType("d", test::format::Type::FIXED_LEN_BYTE_ARRAY, true);
  type.__set_type_length(bytes);
  type.__set_converted_type(test::format::ConvertedType::DECIMAL);
  type.__set_precision(precision);
  type.__set_scale(2);
  test::PageColumn column{type, {}, coding, 0, true};
  std::vector<int64_t> rows;
  for (const auto& number : numbers) {
    rows.push_back(static_cast<int64_t>(rows.size()));
    auto& cell = column.values.emplace_back();
    if (!number) continue;
    cell.emplace();
    for (int i = bytes; i-- > 0;) *cell += static_cast<char>(*number >> (8 * i));
  }
  return test::MakeFile({test::Integers("i", rows), column}, {.page_rows = 500});
}

void FromParquet() {
  Session session(MakeTestRuntime({2, 1, 64 << 20}), 32 << 20);
  const auto set = [&](const std::shared_ptr<const test::Bytes>& file, const std::string& name) { session.RegisterQuery("t", ScanParquet(session, {test::InMemory(file, name)})); };
  const auto run = [&](const std::string& sql) { return RowsOf(session.Sql(sql).Collect()); };
  const auto refused = [&](const std::string& sql) {
    try { run(sql); }
    catch (const EngineError& error) {
      if (error.code() == ErrorCode::Invalid && Has(error.what(), "Parquet column \"d\" has a value with more digits than its type decimal128(12, 2) allows, in file \"damaged\"")) return;
      throw;
    }
    throw std::runtime_error("no error: " + sql);
  };
  const Int128 end = Int128{1} << 63;
  std::vector<std::optional<Int128>> numbers;
  for (int i = 0; i < 300; ++i) for (const std::optional<Int128>& number : {std::optional<Int128>(700), {}, {-5}, {end / 2}, {-end}, {end - 1}, {3}}) numbers.push_back(number);
  const auto shown = [](Int128 number) {  // As ShowRow() does.
    const auto low = static_cast<int64_t>(number);
    return number == low ? std::to_string(low) : std::to_string(static_cast<int64_t>(number >> 64)) + ":" + std::to_string(static_cast<uint64_t>(number));
  };
  std::vector<std::string> all;
  Int128 sum = 0;
  for (const auto& number : numbers) all.push_back(number ? shown(*number) : "NULL"), sum += number.value_or(0);
  for (const auto& [bytes, coding] : {std::pair(16, test::Coding::Dictionary), {10, test::Coding::Plain}, {13, test::Coding::Split}}) {
    set(File(numbers, bytes, coding), "fits");
    CHECK(run("SELECT d FROM t") == all);
    CHECK(run("SELECT sum(d) FROM t") == std::vector<std::string>{shown(sum)});
    for (const Int128 large : {2 * end + 700, -2 * end - 5, end, -end - 1}) {
      auto damaged = numbers;
      damaged.back() = large;
      set(File(damaged, bytes, coding), "damaged");
      // The whole column, some of the rows, and in a condition.
      for (const std::string sql : {"SELECT d FROM t", "SELECT sum(d) FROM t", "SELECT d FROM t WHERE i % 100 = 99", "SELECT d FROM t WHERE i > 2090", "SELECT count(*) FROM t WHERE d = 7", "SELECT d FROM t ORDER BY d LIMIT 3"}) refused(sql);
      CHECK(run("SELECT sum(i)::BIGINT FROM t") == std::vector<std::string>{"2203950"});
      CHECK(run("SELECT d FROM t WHERE i < 2000").size() == 2000);
      // A type with more digits has room for it.
      all.back() = shown(large);
      set(File(damaged, bytes, coding, 20), "wide");
      CHECK(run("SELECT d FROM t") == all);
      all.back() = "3";
    }
  }
  // The limits in the footer are whole numbers, so a condition that leaves the row group out needs no value of it.
  set(File({2 * end + 700, 2 * end + 701}, 16, test::Coding::Plain), "damaged");
  CHECK(run("SELECT count(*) FROM t WHERE d < 8") == std::vector<std::string>{"0"});
  refused("SELECT count(*) FROM t WHERE d > 8");
  refused("SELECT max(d) FROM t");
}
#endif
}  // namespace

int main() {
  try {
    for (const size_t partitioned : {0, 100}) {
      RUN(ExactOrAnError(true, partitioned));
      RUN(ExactOrAnError(false, partitioned));
    }
    RUN(Rounded());
    RUN(Lookups());
#ifdef QUIXOTE_TEST_PARQUET
    RUN(FromParquet());
#endif
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
