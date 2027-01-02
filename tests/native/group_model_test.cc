// SPDX-License-Identifier: MIT
// Groupings against a model of a few lines. The rows have many kinds of keys, in many orders. One thread and several group
// them, in partitions, from a table and from a file, and with less and less memory: the answer has to stay the same until the
// query says that the memory is not enough.
#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "batch.h"
#include "batches_source.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif
#include "radix_group.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
// The rows of a test. `group` is the number of the group of row `i`, and `keys` are its keys. Different numbers can have the
// same keys, such as NULL.
struct Shape {
  std::string name;
  int64_t rows;
  std::string group, keys;
  // Two of its other columns. The sums of `w` have to fit into the type.
  std::string d = "CASE WHEN i % 17 <> 5 THEN CAST(r AS DECIMAL(9, 2)) END", w = "CAST(CAST(r AS VARCHAR) || repeat('0', 30) AS DECIMAL(38, 0))";
  std::vector<std::string> computed = {};  // The query computes the keys from `g` like this.
  std::vector<int64_t> batches = {};       // How many rows the batches have in turn, if it matters.
};
Shape Computed(std::string name, int64_t rows, std::string group, std::vector<std::string> keys) {
  std::string columns;
  for (size_t k = 0; k < keys.size(); ++k) columns += (k ? ", " : "") + keys[k] + " AS k" + std::to_string(k);
  Shape shape{std::move(name), rows, std::move(group), columns};
  shape.computed = std::move(keys);
  return shape;
}
// Without NULLs, for rows in the order of their keys. A file has these numbers in 32 and in 64 bits, and a few of the last ones
// add up to more than 64 bits.
const std::string kSmall = "CAST(r AS DECIMAL(9, 2))", kLarge = "CAST(r * 1000003 AS DECIMAL(15, 2))", kHuge = "CAST(999999999999999999 - r AS DECIMAL(18, 0))";
// Every group has five rows in this order: twice the largest value, twice the smallest, and NULL. Two are more than 128 bits hold.
std::string Balanced(int groups) {
  return "CAST(CASE i // " + std::to_string(groups) + " % 5 WHEN 0 THEN '' WHEN 1 THEN '' WHEN 4 THEN NULL ELSE '-' END || repeat('9', 38) AS DECIMAL(38, 0))";
}

const std::string kText = "CASE WHEN g % 90 = 1 THEN NULL WHEN g % 90 = 2 THEN '' ELSE repeat('long-', g % 9) || g END";
const std::string kFloat = "CASE g % 60 WHEN 0 THEN 'nan' WHEN 1 THEN '-nan' WHEN 2 THEN '0.0' WHEN 3 THEN '-0.0' WHEN 4 THEN NULL"
                           " WHEN 5 THEN 'inf' ELSE CAST(g / 8.0 AS VARCHAR) END";

std::vector<Shape> SmallShapes() {
  std::vector<Shape> shapes{
      // Too far apart for an array with a place for each number between them, which would never need the disk.
      {"a number", 8000, "i * 7919 % 3000", "CASE WHEN g % 100 <> 7 THEN (g - 1500) * 1000003 END AS k0"},
      {"numbers in a wide range", 12000, "i * 7919 % 300007", "g AS k0"},
      {"a late number", 8000, "CASE WHEN i = 7990 THEN 1125899906842624 ELSE i % 2000 END", "g AS k0"},
      {"NULLs in the first and in the last rows", 8000, "CASE WHEN i BETWEEN 50 AND 7949 THEN i % 2000 END", "g AS k0"},
      {"numbers far apart", 15000, "i % 3000", "g * 1000000007 AS k0", kLarge, Balanced(3000)},
      {"numbers in order", 8000, "i // 3", "CAST(g AS INTEGER) AS k0", kSmall},
      {"large sums in order", 8000, "i // 14", "g AS k0", kHuge},
      {"in order, and some again", 8000, "CASE WHEN i < 7000 THEN i // 3 ELSE i * 7 % 2000 END", "CAST(g AS INTEGER) AS k0", kLarge},
      {"small numbers", 8000, "i % 300", "CAST(g - 150 AS SMALLINT) AS k0"},
      {"large unsigned numbers", 8000, "i % 3000", "CAST(g AS UBIGINT) + CAST('9223372036854775808' AS UBIGINT) AS k0"},
      {"a date and a time", 8000, "i % 3000", "DATE '1969-12-01' + CAST(g // 7 AS INTEGER) AS k0, CAST('1969-12-31 23:59:5' || g % 7 AS TIMESTAMP) AS k1"},
      {"doubles", 8000, "i % 3000", "CAST(" + kFloat + " AS DOUBLE) AS k0"},
      {"floats and a number", 8000, "i % 3000", "CAST(" + kFloat + " AS REAL) AS k0, g // 60 AS k1"},
      {"a boolean and a number", 8000, "i // 2 % 3000", "CASE WHEN g % 5 > 0 THEN g % 2 = 0 END AS k0, CASE WHEN g % 40 > 1 THEN g // 3 END AS k1"},
      {"a text", 8000, "i * 7919 % 3000", kText + " AS k0"},
      {"texts in runs", 8000, "i // 5 % 1400", kText + " AS k0"},
      {"NULL and an empty text in runs of 300", 8000, "CASE i // 300 % 3 WHEN 0 THEN 1 WHEN 1 THEN 2 ELSE i END", kText + " AS k0"},
      {"the same text in runs of 300, without NULL", 8000, "CASE i // 300 % 3 WHEN 0 THEN -1 WHEN 1 THEN 0 ELSE i END", "CASE WHEN g < 0 THEN '' ELSE 'text ' || g END AS k0"},
      {"different texts, then few", 8000, "CASE WHEN i < 4000 THEN i ELSE i % 300 END", "'customer ' || g AS k0"},
      {"bytes", 8000, "i % 3000", "CAST('a' || chr(0) || g % 1500 AS BLOB) AS k0, g // 1500 AS k1"},
      {"few combinations", 8000, "i * 7919 % 60", "CASE WHEN g % 6 > 0 THEN 'tag ' || g % 6 END AS k0, CAST(g // 6 AS SMALLINT) AS k1, g % 2 = 0 AS k2"},
      {"a number and a text", 8000, "i * 7919 % 3000", "g // 4 AS k0, " + kText + " AS k1"},
      {"two numbers and a text in order", 16000, "i // 2", "g // 4 AS k0, g % 31 AS k1, CASE WHEN g % 5 > 0 THEN 's' || g % 411 END AS k2"},
      {"the same, and some again", 16000, "CASE WHEN i < 14000 THEN i // 2 ELSE i * 7 % 7000 END", "g // 4 AS k0, g % 31 AS k1, CASE WHEN g % 5 > 0 THEN 's' || g % 411 END AS k2"},
      {"three numbers that fit in one", 12000, "i // 2 % 4500", "CASE WHEN g % 19 > 0 THEN g % 509 END AS k0, g % 41 * 257 AS k1, g * 65537 % 4294967295 AS k2"},
      {"two numbers with NULLs", 8000, "i % 3000", "CASE WHEN g % 19 > 0 THEN g * 1000000007 END AS k0, CASE WHEN g % 5 > 0 THEN CAST(g AS INTEGER) END AS k1"},
      Computed("a year and a month", 8000, "i // 5 % 1400", {"year(DATE '1994-01-01' + CAST(g AS INTEGER))", "month(DATE '1994-01-01' + CAST(g AS INTEGER))"}),
      Computed("computed numbers with few values", 8000, "CASE WHEN i % 97 > 4 THEN i // 5 END", {"g % 5", "g % 3 = 0", "g < 700", "CAST(g % 4 AS SMALLINT)"}),
      Computed("computed numbers in runs", 8000, "CASE WHEN i % 97 > 4 THEN i // 5 END", {"g % 1000", "g % 7", "g * 3", "g % 3 = 0", "g < 700"}),
      {"in order, and some are NULL", 8000, "i // 3", "CASE WHEN g % 700 <> 3 THEN CAST(g AS INTEGER) END AS k0", kSmall},
      {"large ones in order, and some are NULL", 8000, "i // 3", "CASE WHEN g % 700 <> 3 THEN g END AS k0", kLarge},
      {"in order, then a few again and NULL", 8000, "CASE WHEN i < 7900 THEN i ELSE i % 5 END", "CASE WHEN g <> 3 THEN CAST(g AS INTEGER) END AS k0", kHuge},
      {"three numbers with NULLs", 8000, "i % 3000", "CASE WHEN g % 19 > 0 THEN g * 1000000007 END AS k0, CASE WHEN g % 5 > 0 THEN g % 41 END AS k1, CAST(CASE WHEN g % 7 > 0 THEN g END AS INTEGER) AS k2"},
      {"some numbers are too large for that", 8000, "CASE WHEN i % 1000 > 990 THEN -1 ELSE i // 2 % 2770 END",
       "CASE WHEN g % 3 > 0 THEN 'key ' || g % 3 END AS k0, CASE WHEN g < 0 THEN 1099511627776 ELSE g % 277 END AS k1"},
      {"texts and numbers that fit in one", 10000, "i % 4500", "CASE WHEN g % 2 > 0 THEN 'x' ELSE '' END AS k0, CASE WHEN g % 3 > 0 THEN 'é' END AS k1, g % 13 AS k2, CASE WHEN g % 7 > 0 THEN g % 101 END AS k3"},
      {"two texts and two numbers", 8000, "i % 3000", "CASE g % 4 WHEN 0 THEN '' WHEN 1 THEN 'm' WHEN 2 THEN 'é' END AS k0, CAST(g // 16 AS INTEGER) AS k1,"
                                                       " CASE g // 4 % 4 WHEN 0 THEN '' WHEN 1 THEN 'm' WHEN 2 THEN 'æ' END AS k2, CASE WHEN g % 7 > 0 THEN 9223372036854775807 - g % 7 END AS k3"},
      {"one of every kind", 4000, "i % 1500", "CASE WHEN g % 4 > 0 THEN 'é' END AS k0, CAST('x' || g % 3 AS BLOB) AS k1, CAST(" + kFloat + " AS DOUBLE) AS k2, g % 2 = 0 AS k3,"
                                              " DATE '1980-01-02' + CAST(g % 2 AS INTEGER) AS k4, CASE WHEN g % 3 > 0 THEN TIMESTAMP '2013-04-05 00:00:00' END AS k5,"
                                              " CAST(g % 101 AS TINYINT) AS k6, CAST(g AS DECIMAL(30, 4)) AS k7"},
      {"one key has most rows", 8000, "CASE WHEN i % 10 < 7 THEN 0 ELSE i % 50 END", "'key ' || g AS k0"},
      {"long texts", 34, "i % 17", "repeat(chr(97 + g), 700000) AS k0"},
      {"groups that share long texts", 2400, "i % 1200", "g AS k0, repeat(chr(97 + g % 4), 2000) AS k1"}};
  for (const int digits : {9, 15, 18, 19, 38})  // At both ends of what the type holds.
    shapes.push_back({"decimals of " + std::to_string(digits) + " digits", 8000, "i * 7919 % 3000",
                      "CASE WHEN g <> 9 THEN CAST(CASE WHEN g % 2 = 0 THEN '-' ELSE '' END || repeat('9', " + std::to_string(digits - 6) +
                          ") || 1000 + g || '.99' AS DECIMAL(" + std::to_string(digits) + ", 2)) END AS k0"});
  return shapes;
}

// The aggregates of a query. With a `having` only the groups stay whose first aggregate compares so with that of one of them.
struct Question {
  std::vector<std::string> aggregates;
  std::string having = {};
};
const std::vector<Question> kQuestions{
    {},
    {{"count(*)"}},
    {{"count(v)"}},
    {{"sum(d)"}, ">"},
    {{"count(*)", "sum(v)", "avg(y)"}},
    {{"count(*)", "sum(v)", "min(v)", "max(v)", "sum(d)", "min(d)", "max(w)", "min(t)", "max(t)", "any_value(c)"}},
    {{"count(*)", "min(v)", "max(y)", "arg_min(v, i)", "arg_max(v, i)"}},
    {{"avg(v)", "sum(f)", "avg(f)", "min(f)", "max(f)", "sum(n)", "avg(u)", "first(i ORDER BY v)", "last(i ORDER BY v)", "sum(w)"}},
    {{"sum(p)", "max(p)", "avg(p)", "sum(h)", "min(h)", "avg(h)", "min(u)", "max(u)"}},
    {{"count(DISTINCT x)"}},
    {{"count(*)", "count(DISTINCT x)", "sum(DISTINCT x)", "avg(DISTINCT x)"}},
    {{"count(DISTINCT y)", "sum(DISTINCT y)"}},
    {{"count(DISTINCT x)", "avg(v)", "avg(u)", "avg(d)", "avg(f)"}},
    {{"count(DISTINCT t)", "count(DISTINCT y)", "sum(DISTINCT v)", "avg(DISTINCT v)", "sum(DISTINCT d)", "sum(DISTINCT f)", "count(DISTINCT w)", "count(*)", "sum(v)", "sum(f)"}},
    {{"count(DISTINCT u)", "sum(DISTINCT p)", "count(DISTINCT h)", "max(v)"}}};
// These sums depend on the order in which the rows are added up. One thread adds them in the order of the input.
const Question kInOrder{{"sum(o)", "avg(o)", "count(DISTINCT x)"}};
const std::array<std::string, 6> kCompare{">", "<=", "<>", "<", ">=", "="};

constexpr Int128 kIsText = Int128{1} << 126;  // No number in this test is so large.
struct Value {
  bool null = true;
  Int128 number = 0;
  std::string_view text;
  auto operator<=>(const Value&) const = default;
};
bool Bit(const Buffer& bits, uint64_t index) { return std::to_integer<unsigned>(bits.data()[index / 8]) >> (index % 8) & 1; }

// Of a float these are its bits.
Value Read(const Column& column, const Type& type, uint64_t row) {
  const auto index = column.offset + row;
  if (column.validity.size() && !Bit(column.validity, index)) return {};
  if (type.has_byte_offsets()) return {false, kIsText, *StringAt(column, row)};
  if (type == Type::Boolean) return {false, Bit(column.values, index)};
  const size_t width = column.value_width ? column.value_width : ValueBitWidth(type) / 8;
  Int128 value = 0;
  std::memcpy(&value, column.values.data() + index * width, width);
  if (type.is_floating()) return {false, value};
  const auto rest = 128 - 8 * width;  // Moved out and back in, with its sign.
  return {false, type.is_unsigned_integer() ? value : static_cast<Int128>(static_cast<UInt128>(value) << rest) >> rest};
}

std::string Show(const Value& value) {
  if (value.null) return "NULL";
  if (value.number == kIsText) return "'" + std::string(value.text) + "'";
  std::string digits;
  for (auto left = value.number; left || digits.empty(); left /= 10) digits += static_cast<char>('0' + std::abs(static_cast<int>(left % 10)));
  if (value.number < 0) digits += '-';
  return {digits.rbegin(), digits.rend()};
}

// There is one NaN and one zero, and an answer has these.
Value WithoutSign(Value value, const Type& type) {
  if (value.null || !type.is_floating()) return value;
  const bool single = type == Type::Float32;
  const auto number = single ? std::bit_cast<float>(static_cast<uint32_t>(value.number)) : std::bit_cast<double>(static_cast<uint64_t>(value.number));
  if (std::isnan(number)) value.number = single ? 0x7fc00000 : 0x7ff8000000000000;
  if (number == 0) value.number = 0;
  return value;
}

struct Rows {
  explicit Rows(const Table& rows) : table(rows), columns(rows.schema().fields.size()) {
    for (const auto& batch : table.batches())
      for (size_t c = 0; c < columns.size(); ++c)
        for (uint64_t row = 0; row < batch.num_rows(); ++row)
          columns[c].push_back(WithoutSign(Read(Columns(batch)[c], table.schema().fields[c].type, row), table.schema().fields[c].type));
  }
  size_t Find(std::string_view name) const {
    const auto& fields = table.schema().fields;
    return static_cast<size_t>(std::ranges::find(fields, name, &Field::name) - fields.begin());
  }
  size_t keys() const { return Find("i"); }  // The first column after them.
  const Table table;
  std::vector<std::vector<Value>> columns;
};

// ---- The model ----

double Number(const Value& value, const Type& type) {
  if (type == Type::Float32) return std::bit_cast<float>(static_cast<uint32_t>(value.number));
  return std::bit_cast<double>(static_cast<uint64_t>(value.number));
}
Value FromNumber(double number) { return {false, std::bit_cast<uint64_t>(number)}; }

// The nearest DOUBLE to the quotient.
double Divide(Int128 number, UInt128 by) {
  if (!number) return 0;
  auto bits = static_cast<UInt128>(number < 0 ? -number : number);
  int moved = 0;
  for (; !(bits >> 127); bits <<= 1) ++moved;
  const auto quotient = std::ldexp(static_cast<double>(bits / by | (bits % by != 0)), -moved);  // The last bit stands for the rest.
  return number < 0 ? -quotient : quotient;
}

Value Answer(const Rows& in, const std::string& aggregate, const std::vector<uint32_t>& rows) {
  if (aggregate == "count(*)") return {false, static_cast<Int128>(rows.size())};
  const auto open = aggregate.find('(');
  const auto name = aggregate.substr(0, open);
  auto operand = aggregate.substr(open + 1, aggregate.size() - open - 2);
  const bool distinct = operand.starts_with("DISTINCT ");
  if (distinct) operand = operand.substr(9);
  if (name.starts_with("arg_")) {  // The value of the first or the last row that has one, as the second operand is `i`.
    const auto& column = in.columns[in.Find(operand.substr(0, operand.find(',')))];
    const auto has = [&](uint32_t row) { return !column[row].null; };
    if (std::ranges::none_of(rows, has)) return {};
    return column[name == "arg_min" ? *std::ranges::find_if(rows, has) : *std::find_if(rows.rbegin(), rows.rend(), has)];
  }
  if (const auto order = operand.find(" ORDER BY "); order != std::string::npos) {
    // Rows with the same number are taken by their place. NULL comes last.
    const auto& by = in.columns[in.Find(operand.substr(order + 10))];
    const auto rank = [&](uint32_t row) { return std::tuple(by[row].null, by[row].number, row); };
    const auto [first, last] = std::ranges::minmax(rows, {}, rank);
    return in.columns[in.Find(operand.substr(0, order))][name == "first" ? first : last];
  }
  const auto c = in.Find(operand);
  const auto type = in.table.schema().fields[c].type;
  std::vector<Value> values;
  for (const auto row : rows)
    if (!in.columns[c][row].null) values.push_back(in.columns[c][row]);
  if (distinct) {
    std::ranges::sort(values);
    values.erase(std::unique(values.begin(), values.end()), values.end());
  }
  if (name == "count") return {false, static_cast<Int128>(values.size())};
  if (values.empty()) return {};
  if (name == "any_value") return values.front();  // Its column has one value for all rows of a group.
  if (name == "min" || name == "max") {
    const auto less = [&](const Value& a, const Value& b) { return type.is_floating() ? Number(a, type) < Number(b, type) : a < b; };
    return name == "min" ? std::ranges::min(values, less) : std::ranges::max(values, less);
  }
  if (type.is_floating()) {
    double sum = 0;
    for (const auto& value : values) sum += Number(value, type);
    return FromNumber(name == "avg" ? sum / static_cast<double>(values.size()) : sum);
  }
  UInt128 bits = 0;  // On the way the sum can be more than its type holds.
  for (const auto& value : values) bits += static_cast<UInt128>(value.number);
  const auto sum = static_cast<Int128>(bits);
  if (name == "avg") {
    UInt128 by = values.size();
    for (int digit = type.id() == TypeId::Decimal128 ? type.scale() : 0; digit; --digit) by *= 10;
    return FromNumber(Divide(sum, by));
  }
  if (type.is_unsigned_integer()) return {false, static_cast<uint64_t>(sum)};
  return {false, type.id() == TypeId::Decimal128 ? sum : static_cast<int64_t>(sum)};
}

// Of a key or an aggregate.
Type AnswerType(const Schema& in, const std::string& name) {
  if (name.starts_with("count(")) return Type::Int64;
  if (name.starts_with("avg(")) return Type::Float64;
  auto column = name.substr(name.find('(') + 1);  // All of a key.
  if (column.starts_with("DISTINCT ")) column = column.substr(9);
  const auto type = std::ranges::find(in.fields, column.substr(0, column.find_first_of(" ,)")), &Field::name)->type;
  if (!name.starts_with("sum(")) return type;
  if (type.id() == TypeId::Decimal128) return Type::Decimal128(38, type.scale());
  return type.is_floating() ? Type::Float64 : type.is_unsigned_integer() ? Type::UInt64 : Type::Int64;
}

struct Groups {
  Groups() = default;
  // Only the rows that a filter leaves, and only by the first keys.
  Groups(const Rows& in, bool filtered, size_t keys) {
    std::unordered_map<std::string, size_t> places;
    for (uint32_t row = 0; row < in.columns[0].size(); ++row) {
      if (filtered && in.columns[in.Find("i")][row].number % 5 == 3) continue;
      std::string name;
      for (size_t k = 0; k < keys; ++k) name += Show(in.columns[k][row]) + " | ";
      const auto [place, added] = places.try_emplace(std::move(name), all.size());
      if (added) all.push_back({place->first, {}});
      all[place->second].second.push_back(row);
    }
  }
  std::vector<std::pair<std::string, std::vector<uint32_t>>> all;
};

// ---- The engine ----

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-groups");
};

// The value under a NULL can be anything.
Column WithGarbageUnderNulls(const std::shared_ptr<QueryBudget>& budget, Column column, const Type& type, uint64_t rows) {
  bool nulls = false;
  for (auto row = column.offset; column.validity.size() && row < column.offset + rows; ++row) nulls |= !Bit(column.validity, row);
  if (!nulls) column.validity = {};  // As from an application.
  if (!nulls || type.has_byte_offsets() || type == Type::Boolean) return column;
  const size_t width = ValueBitWidth(type) / 8;
  auto values = MutableBuffer::Allocate(budget, column.values.size());
  std::memcpy(values.data(), column.values.data(), values.size());
  for (auto row = column.offset; row < column.offset + rows; ++row)
    if (!Bit(column.validity, row)) std::memset(values.data() + row * width, 'x', width);
  column.values = std::move(values).Freeze();
  return column;
}

Column WithWideOffsets(const std::shared_ptr<QueryBudget>& budget, Column column, uint64_t rows) {
  const auto count = column.offset + rows + 1;
  auto offsets = MutableBuffer::Allocate(budget, count * sizeof(int64_t));
  for (uint64_t i = 0; i < count; ++i) {
    int32_t narrow;
    std::memcpy(&narrow, column.offsets.data() + i * sizeof(narrow), sizeof(narrow));
    const int64_t wide = narrow;
    std::memcpy(offsets.data() + i * sizeof(wide), &wide, sizeof(wide));
  }
  column.offsets = std::move(offsets).Freeze();
  column.offset_width = 8;
  return column;
}

Table MakeRows(const Shape& shape) {
  Session session(MakeTestRuntime({1, 1, 1 << 30}), 1 << 30);
  const auto rows = session.Sql(
      "WITH a AS (SELECT range AS i FROM range(" + std::to_string(shape.rows) + ")), b AS (SELECT i, " + shape.group + " AS g FROM a),"
      " c AS (SELECT " + shape.keys + ", i, g, i // 2 * 7919 % 2003 AS r FROM b)"
      " SELECT * EXCLUDE (r), CASE WHEN i % 13 <> 5 AND i // 40 % 7 <> 3 THEN r - 1000 END AS v, i // 2 % CASE WHEN i % 4 < 2 THEN 5 ELSE 60013 END AS x, CASE WHEN i % 10 <> 7 THEN CAST(i // 3 % 3001 AS INTEGER) END AS y,"
      " " + shape.d + " AS d, " + shape.w + " AS w,"
      " CASE WHEN i % 9 <> 4 THEN CAST(r % 200 - 100 AS TINYINT) END AS p, CAST(CASE WHEN i % 8 <> 1 THEN r / 8.0 END AS REAL) AS h,"
      " CAST(CASE WHEN i % 8 <> 1 THEN r / 8.0 END AS DOUBLE) AS f, CAST(r AS DOUBLE) / 7 AS o,"
      // The sum of `n` over all 20,000 rows just fits into its type.
      " CAST(18446744073709551615 - r % 50 AS UBIGINT) AS u, CAST(922337203685477 - r % 50 AS UBIGINT) AS n, CASE WHEN i % 11 <> 5 THEN repeat('v', r % 40) || i // 2 END AS t,"
      // Of the same text in a whole group: 0.0 and -0.0 are one key.
      " 'kind ' || replace(CAST(k0 AS VARCHAR), '-0.0', '0.0') AS c FROM c ORDER BY i").Collect();
  // In batches that begin inside of their columns, and have different sizes. Half of the shapes have texts with 64-bit offsets.
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 30);
  auto schema = rows.schema();
  const bool wide = shape.name.size() % 2;
  if (wide)
    for (auto& field : schema.fields)
      if (field.type.has_byte_offsets()) field.type = field.type.is_text() ? Type::LargeUtf8() : Type::LargeBinary();
  auto sizes = shape.batches;
  if (sizes.empty()) sizes = {shape.rows / 11 + 1, shape.rows / 11 + 1, 61, shape.rows / 7 + 1, 1, shape.rows / 60 + 1};
  const size_t start = shape.batches.empty() ? shape.name.size() : 0;
  std::vector<Batch> batches;
  for (const auto& batch : rows.batches()) {
    std::vector<Column> whole(Columns(batch).begin(), Columns(batch).end());
    for (size_t c = 0; c < whole.size(); ++c) {
      whole[c] = WithGarbageUnderNulls(budget, whole[c], batch.schema().fields[c].type, batch.num_rows());
      if (wide && schema.fields[c].type.has_byte_offsets()) whole[c] = WithWideOffsets(budget, whole[c], batch.num_rows());
    }
    for (uint64_t at = 0, count; at < batch.num_rows(); at += count) {
      count = std::min<uint64_t>(batch.num_rows() - at, sizes[(batches.size() + start) % sizes.size()]);
      auto columns = whole;
      for (auto& column : columns) column.offset += at;
      batches.push_back(MakeBatch(budget, schema, count, columns));
    }
  }
  return Table::FromBatches(schema, std::move(batches));
}

// Cancels the query that reads it as soon as something is on disk, and still has rows for it.
class CancelsWithFiles final : public BatchSource {
 public:
  CancelsWithFiles(const Table& rows, const Runtime& runtime, Session& session) : rows_(rows), runtime_(runtime), session_(session) {}
  const Schema& schema() const override { return rows_.schema(); }
  std::optional<Batch> Next() override {
    if (!cancelled && runtime_.stats().spilled_bytes) {
      cancelled = true;
      session_.Cancel();
    }
    return rows_.Next();
  }
  void RequestCancel() noexcept override {}
  bool cancelled = false;

 private:
  BatchesSource rows_;
  const Runtime& runtime_;
  Session& session_;
};

constexpr uint64_t kMuch = 512 << 20;
struct Limits {
  size_t threads;
  uint64_t memory;
  bool disk = false, file = false;
  size_t partitions = 0;  // Start them at so many groups of a thread, or as usual.
};

class Checker {
 public:
  explicit Checker(const Shape& shape) : shape_(shape), in_(MakeRows(shape)) {
#ifdef QUIXOTE_TEST_PARQUET
    Session session(MakeTestRuntime({1, 1, 1 << 30}), 1 << 30);
    file_ = (files_.path / "rows.parquet").string();
    const auto rows = static_cast<uint32_t>(std::max<int64_t>(shape.rows / 7, 1));
    WriteParquet(session.FromTable(in_.table), file_, {.row_group_rows = rows, .page_rows = std::min<uint32_t>(rows, 500)});
#endif
  }

  // Of the groups by the first `keys` keys. Without any, all rows are one group.
  void Check(Question question, size_t keys, bool filtered, const std::vector<Limits>& all) {
    const auto& groups = Of(filtered, keys).all;
    // Without keys the rows of the one group have different values in this column.
    if (!keys) std::erase(question.aggregates, "any_value(c)");
    std::string by, select;
    std::vector<std::string> columns;
    for (size_t k = 0; k < keys; ++k) {
      columns.push_back("k" + std::to_string(k));
      by += (k ? ", " : "") + (shape_.computed.empty() ? columns.back() : shape_.computed[k]);
    }
    columns.insert(columns.end(), question.aggregates.begin(), question.aggregates.end());
    select = by;
    for (const auto& aggregate : question.aggregates) select += (select.empty() ? "" : ", ") + aggregate;
    auto sql = "SELECT " + select + " FROM t" + (filtered ? " WHERE i % 5 <> 3" : "") + (keys ? " GROUP BY " + by : "");
    std::optional<Int128> with;
    if (!question.having.empty()) {
      std::vector<Int128> all_values;
      for (const auto& [_, rows] : groups)
        if (const auto value = Answer(in_, question.aggregates[0], rows); !value.null) all_values.push_back(value.number);
      std::ranges::sort(all_values);
      // Only a few are below or above it, or half of them.
      const auto count = all_values.size();
      with = all_values[question.having == "<>" || question.having == "=" ? count / 2 : question.having[0] == '<' ? count / 99 : count - 1 - count / 99];
      auto digits = Show({false, *with});
      if (in_.table.schema().fields[in_.Find("d")].type.scale()) {
        digits.insert(0, digits.size() < 3 ? 3 - digits.size() : 0, '0');
        digits.insert(digits.size() - 2, ".");
        if (question.having == ">") digits += '0';  // A digit more than the sum has.
      }
      sql += " HAVING " + question.aggregates[0] + " " + question.having + " " + digits;
    }
    std::vector<std::string> expected;
    for (const auto& [key, rows] : groups) {
      std::string row = key;
      bool stays = true;
      for (const auto& aggregate : question.aggregates) {
        const auto value = Answer(in_, aggregate, rows);
        if (with && row.size() == key.size()) stays = !value.null && Holds(value.number, question.having, *with);
        row += Show(value) + " | ";
      }
      if (stays) expected.push_back(std::move(row));
    }
    Compare(sql, columns, std::move(expected), groups.size(), all);
  }

  // How many different rows of keys there are for the first ones.
  void CountTuples(const std::vector<Limits>& all) {
    const auto first = in_.keys() - 1;
    if (!first) return;
    std::map<std::string, int> counts;
    for (const auto& [_, rows] : Of(false, in_.keys()).all) {
      std::string key;
      for (size_t k = 0; k < first; ++k) key += Show(in_.columns[k][rows.front()]) + " | ";
      ++counts[key];
    }
    std::vector<std::string> expected;
    for (const auto& [key, count] : counts) expected.push_back(key + std::to_string(count) + " | ");
    std::string keys, inner;
    std::vector<std::string> columns;
    for (size_t k = 0; k < in_.keys(); ++k) (k < first ? keys : inner) += "k" + std::to_string(k) + ", ";
    for (size_t k = 0; k < first; ++k) columns.push_back("k" + std::to_string(k));
    columns.push_back("count(*)");
    inner.resize(inner.size() - 2);
    Compare("SELECT " + keys + "count(*) AS n FROM (SELECT DISTINCT " + keys + inner + " FROM t) x GROUP BY " + keys.substr(0, keys.size() - 2),
            columns, std::move(expected), Of(false, in_.keys()).all.size(), all);
  }

  size_t keys() const { return in_.keys(); }
  size_t cancelled_with_files = 0;

 private:
  const Groups& Of(bool filtered, size_t keys) {
    const auto [place, added] = groups_.try_emplace({filtered, keys});
    if (added) place->second = Groups(in_, filtered, keys);
    return place->second;
  }

  static bool Holds(Int128 a, const std::string& compares, Int128 b) {
    return a == b ? compares.ends_with('=') : compares == "<>" || compares[0] == (a < b ? '<' : '>');
  }

  void Compare(const std::string& sql, const std::vector<std::string>& columns, std::vector<std::string> expected, size_t groups, const std::vector<Limits>& all) {
    std::ranges::sort(expected);
    for (const auto& limits : all) {
      if (limits.file && file_.empty()) continue;  // Without Parquet.
      if (!limits.disk) {
        if (!Run(sql, columns, expected, limits)) Fail(sql, limits, "the memory is not enough");
        continue;
      }
      // Until it needs the disk. Then with far too little, which only may not leave anything.
      bool spilled = false;
      auto less = limits;
      for (int step = 4; !spilled;) {
        const auto bytes = Run(sql, columns, expected, less);
        if (!bytes && less.memory == limits.memory) Fail(sql, less, "the memory is not enough");
        if (!bytes && step == 2) break;
        if (!bytes) step = 2, less.memory *= 2;  // That was too much at once.
        else if (!(spilled = *bytes > 0)) less.memory /= step;
      }
      // The last limit was too small, and with twice as much everything fits. So those that need the disk are between them.
      if (groups > 400 && !limits.file) {  // To read a file can already take too much.
        for (const auto least = less.memory; !spilled && less.memory < 2 * least;) {
          less.memory += least / 4;
          spilled = Run(sql, columns, expected, less).value_or(0) > 0;
        }
        if (!spilled) Fail(sql, less, "nothing went to disk");
      }
      if (spilled && spills_++ % 3 == 0) Stop(sql, {limits.threads, less.memory, true});
      less.memory = 16 << 10;
      Run(sql, columns, expected, less);
    }
  }

  // The caller runs another query after each of the first batches. Meanwhile the threads of this one get ahead, and have to wait
  // for the caller. Then it wants no more, and there can be other groups on disk.
  void Stop(const std::string& sql, const Limits& limits) {
    const auto runtime = MakeTestRuntime({limits.threads, 2, uint64_t{2} << 30, disk_});
    Session session(runtime, limits.memory), other(runtime, kMuch);
    Register(session, limits);
    {
      auto stream = session.Sql(sql).Stream();
      try {
        for (int i = 0; i < 3 && stream.Next(); ++i) CHECK(other.Sql("SELECT max(i) FROM range(100000) AS r(i)").Collect().num_rows() == 1);
      } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
    }
    NothingIsLeft(sql, limits, runtime->stats());
    // Or it is cancelled while it still reads its input.
    Session cancelled(runtime, limits.memory);
    const auto rows = std::make_shared<CancelsWithFiles>(in_.table, *runtime, cancelled);
    cancelled.RegisterQuery("t", cancelled.FromSource(rows));
    try {
      cancelled.Sql(sql).Collect();
      if (rows->cancelled) Fail(sql, limits, "it was not cancelled");
    } catch (const EngineError& error) {
      if (error.code() != (rows->cancelled ? ErrorCode::Cancelled : ErrorCode::ResourceLimit)) throw;
    }
    cancelled_with_files += rows->cancelled;
    NothingIsLeft(sql, limits, runtime->stats());
  }

  void Register(Session& session, const Limits& limits) const {
#ifdef QUIXOTE_TEST_PARQUET
    if (limits.file) return RegisterParquet(session, "t", file_);
#endif
    session.RegisterTable("t", in_.table);
  }

  void NothingIsLeft(const std::string& sql, const Limits& limits, const MemoryStats& stats) const {
    if (stats.active_reserved_bytes || stats.working_live_bytes || stats.spilled_bytes || (std::filesystem::exists(disk_) && !std::filesystem::is_empty(disk_)))
      Fail(sql, limits, "something is left");
  }

  // How many bytes went to disk, or nothing if the memory was not enough.
  std::optional<uint64_t> Run(const std::string& sql, const std::vector<std::string>& columns, const std::vector<std::string>& expected, const Limits& limits) {
    PartitionedGroupingActivationGroups() = limits.partitions;
    const auto runtime = MakeTestRuntime({limits.threads, 2, uint64_t{2} << 30, limits.disk ? disk_ : std::filesystem::path()});
    Session session(runtime, limits.memory);
    Register(session, limits);
    const auto query = session.Sql(sql);
    bool enough = true;
    try {
      const auto input = session.Sql("SELECT * FROM t").schema();
      for (size_t c = 0; c < columns.size(); ++c)
        if (query.schema().fields.at(c).type != AnswerType(input, columns[c])) Fail(sql, limits, columns[c] + " has another type");
      auto stream = query.Stream();
      std::vector<std::string> got;
      while (const auto batch = stream.Next()) {
        for (uint64_t row = 0; row < batch->num_rows(); ++row) {
          std::string text;
          for (size_t c = 0; c < batch->schema().fields.size(); ++c) text += Show(Read(Columns(*batch)[c], batch->schema().fields[c].type, row)) + " | ";
          got.push_back(std::move(text));
        }
      }
      std::ranges::sort(got);
      for (size_t i = 0; i < std::max(got.size(), expected.size()); ++i)
        if (i >= got.size() || i >= expected.size() || got[i] != expected[i])
          Fail(sql, limits, std::to_string(got.size()) + " groups for " + std::to_string(expected.size()) + ", and the first difference is\n" +
                                (i < got.size() ? got[i].substr(0, 400) : "nothing") + "\nfor\n" + (i < expected.size() ? expected[i].substr(0, 400) : "nothing"));
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      enough = false;
    }
    const auto stats = runtime->stats();
    NothingIsLeft(sql, limits, stats);
    if (stats.peak_working_bytes > limits.memory) Fail(sql, limits, "it took " + std::to_string(stats.peak_working_bytes) + " bytes");
    return enough ? std::optional(stats.total_spilled_bytes) : std::nullopt;
  }

  [[noreturn]] void Fail(const std::string& sql, const Limits& limits, const std::string& what) const {
    throw std::runtime_error(shape_.name + ", " + std::to_string(limits.threads) + " threads, " + std::to_string(limits.memory >> 10) + " KiB" +
                             (limits.disk ? ", with a disk" : "") + (limits.file ? ", from a file" : "") + (limits.partitions ? ", in partitions" : "") +
                             ": " + what + "\n" + sql);
  }

  size_t spills_ = 0;
  const Shape shape_;
  const Rows in_;
  std::map<std::pair<bool, size_t>, Groups> groups_;
  const Directory folder_, files_;
  const std::filesystem::path disk_ = folder_.path / "not there" / "yet";
  std::string file_;
};

// Every question about every shape. All limits come up for each, but not all together with each question.
void SmallGroupings(size_t part, size_t parts) {
  const auto shapes = SmallShapes();
  size_t cancelled = 0;
  for (size_t s = part; s < shapes.size(); s += parts) {
    Checker checker(shapes[s]);
    const uint64_t little = shapes[s].rows < 100 ? 64 << 20 : 8 << 20;  // A few rows with long texts are already 7 MiB.
    for (size_t q = 0; q < kQuestions.size(); ++q) {
      const size_t turn = s + q;
      // Several threads always, and in turn one thread or partitions that start early. Each of them with a table and with a file.
      // Partitions take the least and the first value of a run of rows at once.
      const bool one = turn % 4 < 2 && q != 5 && q != 6;
      std::vector<Limits> all{{4, kMuch, false, turn % 2 == 1}, one ? Limits{1, kMuch, false, turn % 8 < 4} : Limits{4, kMuch, false, turn % 8 < 4, 64}};
      if (q == 1 || q == 2) all.push_back({32, kMuch, s % 8 == 0});  // More than 16 threads count in smaller arrays.
      const bool always = q == 3 || q == 7;  // The sums of every shape go to disk.
      if (always || turn % 3 == 0) all.push_back({turn % 2 ? size_t{4} : 1, little, true, turn % 4 == 1, turn % 5 == 0 ? size_t{64} : 0});
      auto question = kQuestions[q];
      if (!question.having.empty()) {
        question.having = kCompare[s % 3 + 3];
        checker.Check(question, checker.keys(), turn % 3 != 1, all);
        question.having = kCompare[s % 3];
      }
      checker.Check(question, checker.keys(), turn % 3 == 1, all);
      if (turn % 4 == 0 && !question.aggregates.empty()) checker.Check({question.aggregates}, 0, turn % 3 == 1, {{1, kMuch}, {4, kMuch, false, true}});
    }
    checker.Check(kInOrder, checker.keys(), false, {{1, kMuch}, {1, little, true, s % 2 == 0}});
    checker.CountTuples({{1, kMuch}, {4, kMuch, false, true}, {8, kMuch}, {4, kMuch, false, false, 64}, {4, little, true}});
    cancelled += checker.cancelled_with_files;
  }
  CHECK(cancelled);
}

// Some steps begin only with tens of thousands of groups.
void LargeGroupings(size_t part, size_t parts) {
  const std::vector<Question> some{{}, {{"count(*)", "max(t)"}}}, sums{{{"sum(d)"}, ">"}, {{"sum(d)"}, "<>"}}, few{{{"sum(d)"}, ">"}}, wide{{{"sum(w)"}}},
      set{kQuestions[9], kQuestions[10], kQuestions[11], {{"count(DISTINCT v)"}}}, sets{kQuestions[13]}, texts{{{"count(DISTINCT t)"}}}, rows{{{"count(DISTINCT i)", "sum(d)", "count(*)"}}},
      numbers{{}, kQuestions[4]}, counts{{{"count(*)"}}, {{"count(v)"}}}, each{{}, {{"count(*)"}}, {{"count(v)"}}}, any{{{"any_value(d)"}}}, none;
  std::vector<Question> many{{{"count(*)", "count(v)"}}};
  for (const std::string column : {"v", "x", "y", "f"})
    for (const std::string name : {"sum", "avg", "min", "max"}) many[0].aggregates.push_back(name + "(" + column + ")");
  const std::string shared = "repeat(chr(97 + i % 4), 2000)";
  const std::vector<Limits> memory{{4, kMuch}, {4, kMuch, false, true}}, disk{{4, kMuch, false, true}, {4, 32 << 20, true, true}, {1, 16 << 20, true, true}},
      table{{4, kMuch}, {4, kMuch, false, true}, {4, 8 << 20, true}}, merge{{4, 12 << 20, true, true}, {4, 8 << 20, true, true}};
  const struct { Shape shape; const std::vector<Question>& questions; std::vector<Limits> limits; } all[]{
      {{"many numbers and a text in order", 120000, "i // 2", "g // 4 AS k0, g % 31 AS k1, 's' || g % 411 AS k2"}, some, memory},
      {{"many numbers in order", 120000, "(i + 1) // 2", "CAST(g AS INTEGER) AS k0", kSmall}, sums, {{4, kMuch, false, true}, {4, 32 << 20, true, true}, {1, 3 << 20, true, true}}},
      {{"many large numbers in order", 120000, "(i + 1) // 2", "g + 4294967296 AS k0", kLarge}, sums, disk},
      {{"in order in each part of the file", 119994, "i % 17142 * 7 + i // 17142", "CAST(g AS INTEGER) AS k0", kSmall}, sums, merge},
      {{"in order, then a few again", 120000, "CASE WHEN i < 119000 THEN i // 3 ELSE i * 7 % 30000 END", "CAST(g AS INTEGER) AS k0", kSmall}, sums, {{8, kMuch}, {4, kMuch, false, true}, {1, 4 << 20, true, true}}},
      {{"in order, and some are NULL", 130000, "i // 3", "CASE WHEN g % 1400 <> 3 THEN CAST(g AS INTEGER) END AS k0", kSmall}, sums, {{1, kMuch, false, true}, {8, kMuch, false, true}}},
      {{"each number once, in order", 160000, "i", "CAST(g AS INTEGER) AS k0", kSmall}, sums, {{1, 4 << 20, true, true}}},
      // The first batches say little about how many keys there are, and how far apart.
      {{"squares", 60000, "(i * 7919 % 60000) * (i * 7919 % 60000) // 2400", "CAST(g - 400000 AS INTEGER) AS k0"}, each, {{1, kMuch}, {3, kMuch}, {32, kMuch}}},
      {{"small squares, and one is far", 60000, "CASE WHEN i = 31000 THEN 12000000 ELSE (i * 7919 % 60000) * (i * 7919 % 60000) // 12000 END", "g AS k0"}, each, {{1, kMuch}, {3, kMuch}, {32, kMuch}}},
      // The first batch is too small for arrays, and the second is not asked. The third gets them, and they need room for its keys.
      {{"squares, and an early one outside", 60000, "CASE WHEN i = 70 THEN 1800000 ELSE (i * 7919 % 60000) * (i * 7919 % 60000) // 2400 END", "g AS k0", kSmall, kSmall, {}, {61, 61, 8000, 8000}}, each, {{1, kMuch}, {3, kMuch}}},
      {{"squares, and an early one is very far", 60000, "CASE WHEN i = 70 THEN 120000000 ELSE (i * 7919 % 60000) * (i * 7919 % 60000) // 2400 END", "g AS k0", kSmall, kSmall, {}, {61, 61, 8000, 8000}}, each, {{1, kMuch}, {3, kMuch}}},
      {{"one number has many rows", 300000, "CASE WHEN i % 10 < 5 THEN 7 ELSE i * 7919 % 100000 END", "g AS k0"}, counts, {{1, kMuch}, {4, kMuch}, {4, kMuch, false, true}, {20, kMuch}}},
      {{"partial sums beyond 128 bits", 4000, "i % 2", "g AS k0", kSmall, Balanced(2)}, wide, {{1, kMuch}, {4, kMuch}}},
      {{"many different texts", 120000, "i", "'customer ' || g AS k0"}, some, {{4, kMuch, false, true}, {2, kMuch, false, false, 40000}, {1, 8 << 20, true}}},
      {{"numbers over a very wide range", 120000, "i * 7919 % 1500007", "g AS k0"}, numbers, {{4, kMuch, false, true}, {4, 1 << 30, true, false, 64}}},
      {{"runs of two keys, then of many", 240000, "CASE WHEN i < 120000 THEN i % 3 // 2 ELSE i // 4 END", "CAST(g - 1 AS INTEGER) AS k0"}, set, table},
      {{"runs of two large numbers", 120000, "i // 4 % 2", "g - 1099511627776 AS k0"}, set, {{2, kMuch}}},
      {{"runs of two small numbers", 120000, "i // 4 % 2", "CAST(g AS SMALLINT) AS k0"}, set, {{2, kMuch}}},
      {Computed("runs of two computed numbers", 120000, "i // 4", {"g % 2"}), set, {{2, kMuch}}},
      {{"decimals and texts", 60000, "i * 7919 % 50", "CAST(repeat('9', 30) || 1000 + g AS DECIMAL(38, 0)) AS k0, 'key ' || g AS k1"}, sets, disk},
      {{"one prefix for all", 140000, "i % 70001", "'same' AS k0, 9 AS k1, CASE WHEN g > 0 THEN g END AS k2"}, none, disk},
      {{"many groups on disk", 200000, "i", "g * 4294967296 AS k0"}, some, disk},
      // The limits of these are about a quarter above the most that they need, on busy cores too. There the threads share the rows
      // in any way, and the table that takes in the others can have to double while they are all still there.
      {{"a key takes a third of the memory", 34, "i % 17", "repeat(chr(97 + g), 700000) AS k0"}, counts, {{1, 2 << 20, true}, {1, 5 << 19, true}}},
      {{"one key has most of the texts", 100000, "CASE WHEN i % 10 < 7 THEN 0 ELSE i % 50 END", "'key ' || g AS k0"}, texts, {{4, 22 << 20}}},
      {{"few of the possible tuples", 32768, "i % 1023", "CAST(g AS INTEGER) AS k0, CAST(g % 7 AS INTEGER) AS k1, CAST(g % 7 AS INTEGER) AS k2"}, counts, {{1, 256 << 10}}},
      {{"large sets", 200000, "i % 50", "g AS k0"}, rows, {{2, 12 << 20}}},
      {{"large sets of a text", 200000, "i % 50", "'key ' || g AS k0"}, rows, {{2, 15 << 20}}},
      {{"most rows have the same keys", 120000, "CASE WHEN i < 64 THEN i ELSE 64 + i // 119999 END", "1 AS k0, 2 AS k1, g AS k2"}, none, {{2, 256 << 10}}},
      {{"sums in order, and few stay", 150000, "(i + 1) // 2", "CAST(g AS INTEGER) AS k0", kSmall}, few, {{1, 900 << 10, false, true}}},
      {{"a long key that many groups share", 20000, "i", "i AS k0, " + shared + " AS k1"}, counts, {{4, 3500 << 10}}},
      // Partitions would have every group twice for a time, and the long key in each of their buffers. That takes more than
      // 10 MiB, and tables take less than 6.
      {{"a long key, and early partitions", 40000, "i", "i AS k0, " + shared + " AS k1"}, counts, {{4, 8 << 20, false, false, 4096}}},
      {{"a long text that many groups share", 20000, "i", "g AS k0", shared}, any, {{4, 3 << 20}, {4, 512 << 10, true}}},
      {{"many aggregates", 20000, "i", "g AS k0"}, many, {{4, 2 << 20, true}}},
      {{"many aggregates of a number and a text", 10400, "i", "g AS k0, 'group ' || g || repeat('z', 48) AS k1"}, many, {{4, 1 << 20, true}}}};
  for (size_t s = part; s < std::size(all); s += parts) {
    Checker checker(all[s].shape);
    for (const auto& question : all[s].questions) checker.Check(question, checker.keys(), false, all[s].limits);
    if (&all[s].questions == &set) checker.Check(set[1], 0, false, all[s].limits);
    if (all[s].questions.empty()) checker.CountTuples(all[s].limits);
  }
}
}  // namespace

int main(int argc, char** argv) {
  try {
    // CTest runs the parts side by side.
    const std::string_view size = argc > 1 ? argv[1] : "";
    const size_t part = argc > 2 ? std::stoul(argv[2]) : 0, parts = argc > 3 ? std::stoul(argv[3]) : 1;
    if (size != "large") SmallGroupings(part, parts);
    if (size != "small") LargeGroupings(part, parts);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
