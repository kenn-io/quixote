// SPDX-License-Identifier: MIT
#pragma once
// Expressions over blocks of rows. Each has a rule of a line or two that gives its value for a row. The rows lie in memory in
// several ways and pass several filters. A row that has to fail is dropped by a filter, stands under a null, and is taken
// alone. A program that is built with QUIXOTE_ROWS_FROM_PARQUET has a file between the rows and the query. Then decimals come
// in 4 or 8 bytes, and texts with a dictionary.
#include "runtime_factory.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstring>
#include <ctime>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <numeric>
#include <random>
#include <string>
#include <variant>
#include <vector>

#include "array_fixture.h"
#include "batch.h"
#include "check.h"
#include "kernels_ext.h"
#include "nested.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#ifdef QUIXOTE_ROWS_FROM_PARQUET
#include <filesystem>

#include "quixote/parquet.h"
#include "test_platform.h"
#endif

namespace blocks {
using namespace quixote;
using namespace std::chrono;
using detail::Int128;
using UInt128 = unsigned __int128;

#ifdef QUIXOTE_ROWS_FROM_PARQUET
constexpr bool kFromParquet = true;
#else
constexpr bool kFromParquet = false;
#endif
// What a row has, or what an expression has to give for it.
struct Value {
  enum Kind { Null, Fails, Number, Real, Text } kind = Null;
  Int128 number = 0;
  double real = 0;
  std::string text{};
  int scale = 0;  // Of a decimal.
};
inline const Value null{}, fails{Value::Fails};
inline Value N(Int128 number, int scale = 0) { return {Value::Number, number, 0, {}, scale}; }
inline Value R(double real) { return {Value::Real, 0, real}; }
inline Value T(std::string text) { return {Value::Text, 0, 0, std::move(text)}; }
inline bool True(const Value& value) { return value.kind == Value::Number && value.number; }
inline Value NullIfFails(Value value) { return value.kind == Value::Fails ? null : value; }

inline Int128 Power10(int digits) { return digits ? 10 * Power10(digits - 1) : 1; }
inline double Double(const Value& value) {
  return value.kind == Value::Real ? value.real : static_cast<double>(value.number) / static_cast<double>(Power10(value.scale));
}

// Numbers by their value, whatever their scale. NaN is the largest DOUBLE and equal to itself.
inline int Compare(const Value& a, const Value& b) {
  if (a.kind == Value::Text) return a.text.compare(b.text);
  if (a.kind == Value::Real || b.kind == Value::Real) {
    const double x = Double(a), y = Double(b);
    return std::isnan(x) || std::isnan(y) ? std::isnan(x) - std::isnan(y) : (x > y) - (x < y);
  }
  const int scale = std::max(a.scale, b.scale);
  const auto x = a.number * Power10(scale - a.scale), y = b.number * Power10(scale - b.scale);
  return (x > y) - (x < y);
}

inline std::string Digits(Int128 number) {
  std::string text;
  for (auto rest = number < 0 ? -UInt128(number) : UInt128(number); rest || text.empty(); rest /= 10)
    text.insert(text.begin(), static_cast<char>('0' + static_cast<int>(rest % 10)));
  return number < 0 ? "-" + text : text;
}
inline std::string Decimal(Int128 number, int scale) {
  auto text = Digits(number < 0 ? -number : number);
  if (scale) {
    text.insert(0, static_cast<size_t>(std::max(scale + 1 - static_cast<int>(text.size()), 0)), '0');
    text.insert(text.size() - static_cast<size_t>(scale), ".");
  }
  return number < 0 ? "-" + text : text;
}

inline int64_t Floor(int64_t a, int64_t b) { return a / b - (a % b < 0); }
inline int64_t Rest(int64_t a, int64_t b) { return a - b * Floor(a, b); }
inline int64_t DayOf(int y, unsigned m, unsigned d) { return sys_days{year(y) / month(m) / day(d)}.time_since_epoch().count(); }
struct Day {  // From the days since 1970.
  int year, month, day;
  explicit Day(int64_t days) {
    const year_month_day date = sys_days{std::chrono::days{days}};
    year = int(date.year()), month = static_cast<int>(unsigned(date.month())), day = static_cast<int>(unsigned(date.day()));
  }
};
inline std::string Print(const char* format, int a, int b, int c) {
  char out[64];
  std::snprintf(out, sizeof out, format, a, b, c);
  return out;
}
inline std::string DateText(int64_t days) {
  const Day date(days);
  return Print("%04d-%02d-%02d", date.year, date.month, date.day);
}

inline bool Same(const Type& type, const detail::CellValue& got, const Value& want, bool nearly) {
  if (!got.valid || want.kind == Value::Null) return !got.valid && want.kind == Value::Null;
  if (want.kind == Value::Text) return got.text == want.text;
  if (want.kind == Value::Number)
    return !Compare(N(got.number, type.id() == TypeId::Decimal128 ? type.scale() : 0), want);
  const double x = detail::FloatValue(got.number, type), y = want.real;
  if (std::isnan(x) || std::isnan(y)) return std::isnan(x) && std::isnan(y);
  if (nearly && std::isfinite(y)) return std::abs(x - y) <= 1e-14 * std::abs(y);
  return x == y && std::signbit(x) == std::signbit(y);
}

struct Input {
  Type type;
  std::vector<Value> values;
  std::vector<bool> hidden{};  // A null that still has its value in memory.
  bool nullable = true;
};

struct Layout { size_t offset, shift, batch; };  // The first row of a buffer, bytes before it, rows of a batch.
inline const std::vector<Layout> kLayouts{{0, 0, 4096}, {3, 1, 301}, {13, 0, 64}};

// The rows from `first` on.
inline detail::Column MakeColumn(const std::shared_ptr<detail::MemoryLedger>& ledger, const Input& input, size_t first, size_t rows,
                          const Layout& at) {
  using namespace detail;
  const size_t width = input.type.has_byte_offsets() || input.type == Type::Boolean ? 0 : ValueBitWidth(input.type) / 8;
  const size_t total = at.offset + rows, shift = width ? at.shift : 0;
  auto data = std::make_shared<std::vector<std::byte>>(width ? total * width + shift : (total + 7) / 8);
  auto valid = std::make_shared<std::vector<std::byte>>((total + 7) / 8);
  const size_t wide = input.type.has_byte_offsets() ? input.type.offset_width() : 4;
  auto ends = std::make_shared<std::vector<std::byte>>((total + 1) * wide);
  if (input.type.has_byte_offsets()) data->clear();
  bool nulls = false;
  for (size_t i = 0; i < rows; ++i) {
    const auto& value = input.values[first + i];
    const auto place = at.offset + i;
    if (value.kind == Value::Null || (!input.hidden.empty() && input.hidden[first + i])) nulls = true;
    else (*valid)[place / 8] |= std::byte(1 << place % 8);
    auto lane = value.number;
    if (value.kind == Value::Real)
      lane = input.type == Type::Float32 ? Int128{std::bit_cast<uint32_t>(static_cast<float>(value.real))}
                                         : Int128{std::bit_cast<uint64_t>(value.real)};
    if (width) std::memcpy(data->data() + shift + place * width, &lane, width);
    else if (input.type == Type::Boolean) (*data)[place / 8] |= std::byte(lane != 0 ? 1 << place % 8 : 0);
    else for (const char c : value.text) data->push_back(std::byte(c));
    const auto end = static_cast<int64_t>(data->size());
    std::memcpy(ends->data() + (place + 1) * wide, &end, wide);
  }
  // What comes after a slice does not belong to it.
  for (size_t place = total; place % 8; ++place) (*valid)[place / 8] |= std::byte(1 << place % 8);
  const auto import = [&](const auto& bytes, size_t skip = 0) {
    return Buffer::Import(ledger, bytes, std::as_bytes(std::span(*bytes)).subspan(skip));
  };
  const auto validity = nulls ? import(valid) : Buffer();
  if (input.type.has_byte_offsets()) return {import(data), validity, at.offset, 0, import(ends), static_cast<uint8_t>(wide)};
  return {import(data, shift), validity, at.offset};
}

using Rule = std::function<Value(size_t)>;

// One expression, in C++ or in SQL, and its value for each row. `error` is a part of the message of a row that fails.
struct Case {
  std::variant<Expr, std::string> expression;
  Rule value;
  std::string error;
  bool nearly;
  Case(std::variant<Expr, std::string> expression, Rule value, std::string error = {}, bool nearly = false)
      : expression(std::move(expression)), value(std::move(value)), error(std::move(error)), nearly(nearly) {}
  Case(std::string sql, const Value& constant) : Case(std::move(sql), [constant](size_t) { return constant; }) {}
  Case(int64_t number) : Case(std::to_string(number), N(number)) {}
  const std::string& sql() const { return std::get<std::string>(expression); }
  std::string name() const { return expression.index() ? sql() : "an expression in C++"; }
};

// Expressions in SQL that are made of others. Each has the SQL and the value of a row side by side.
inline const Case none("NULL", null);
inline Case Text(const std::string& text) { return {"'" + text + "'", T(text)}; }
inline Case Dec(Int128 number, int scale) { return {Decimal(number, scale), N(number, scale)}; }
inline Case OnDay(int64_t days) { return {"DATE '" + DateText(days) + "'", N(days)}; }

inline std::string FirstError(const std::vector<Case>& parts) {
  for (const auto& part : parts) if (!part.error.empty()) return part.error;
  return "";
}
// It fails if one of the two does, and otherwise a null makes a null.
inline Case Both(const std::string& sql, const Case& a, const Case& b, const std::function<Value(const Value&, const Value&)>& rule,
          const std::string& error = "") {
  const auto value = [=](size_t r) {
    const auto x = a.value(r), y = b.value(r);
    return x.kind == Value::Fails || y.kind == Value::Fails ? fails : x.kind && y.kind ? rule(x, y) : null;
  };
  return {"(" + a.sql() + sql + b.sql() + ")", value, FirstError({a, b, {"", none.value, error}})};
}
inline Value Sum(const Value& x, const Value& y, int sign) {
  const int scale = std::max(x.scale, y.scale);
  return N(x.number * Power10(scale - x.scale) + sign * y.number * Power10(scale - y.scale), scale);
}
inline Case operator+(const Case& a, const Case& b) { return Both(" + ", a, b, [](auto& x, auto& y) { return Sum(x, y, 1); }); }
inline Case operator-(const Case& a, const Case& b) { return Both(" - ", a, b, [](auto& x, auto& y) { return Sum(x, y, -1); }); }
inline Case operator/(const Case& a, const Case& b) {
  return Both(" // ", a, b, [](auto& x, auto& y) { return y.number ? N(x.number / y.number) : fails; }, "division");
}
inline Case operator%(const Case& a, const Case& b) {
  return Both(" % ", a, b, [](auto& x, auto& y) { return y.number ? N(x.number % y.number) : fails; }, "modulo");
}
inline Case operator<(const Case& a, const Case& b) { return Both(" < ", a, b, [](auto& x, auto& y) { return N(Compare(x, y) < 0); }); }
inline Case operator>(const Case& a, const Case& b) { return Both(" > ", a, b, [](auto& x, auto& y) { return N(Compare(x, y) > 0); }); }
inline Case operator<=(const Case& a, const Case& b) { return Both(" <= ", a, b, [](auto& x, auto& y) { return N(Compare(x, y) <= 0); }); }
inline Case operator>=(const Case& a, const Case& b) { return Both(" >= ", a, b, [](auto& x, auto& y) { return N(Compare(x, y) >= 0); }); }
inline Case operator==(const Case& a, const Case& b) { return Both(" = ", a, b, [](auto& x, auto& y) { return N(!Compare(x, y)); }); }
inline Case operator!=(const Case& a, const Case& b) { return Both(" <> ", a, b, [](auto& x, auto& y) { return N(!!Compare(x, y)); }); }
inline Case operator!(const Case& a) {
  return {"(NOT " + a.sql() + ")", [a](size_t r) { const auto x = a.value(r); return x.kind ? N(!x.number) : null; }};
}
inline Case operator||(const Case& a, const Case& b) {  // One that is true decides, whatever the other one is.
  return {"(" + a.sql() + " OR " + b.sql() + ")", [=](size_t r) {
    const auto x = a.value(r), y = b.value(r);
    return True(x) || True(y) ? N(1) : x.kind && y.kind ? N(0) : null;
  }};
}
inline Case operator&&(const Case& a, const Case& b) { return {"(" + a.sql() + " AND " + b.sql() + ")", (!(!a || !b)).value}; }
inline Case Between(const Case& x, const Case& low, const Case& high) {
  return {"(" + x.sql() + " BETWEEN " + low.sql() + " AND " + high.sql() + ")", (low <= x && x <= high).value};
}
inline Case IsNull(const Case& a) { return {"(" + a.sql() + " IS NULL)", [a](size_t r) { return N(!a.value(r).kind); }}; }
inline std::string Join(const std::vector<Case>& parts) {
  std::string all;
  for (const auto& part : parts) all += (all.empty() ? "" : ", ") + part.sql();
  return "(" + all + ")";
}
inline Case In(const Case& x, const std::vector<Case>& list) {
  auto any = x == list[0];
  for (size_t i = 1; i < list.size(); ++i) any = any || x == list[i];
  return {"(" + x.sql() + " IN " + Join(list) + ")", any.value};
}
inline Case Coalesce(const std::vector<Case>& parts) {
  return {"coalesce" + Join(parts), [parts](size_t r) {
    for (const auto& part : parts) if (const auto x = part.value(r); x.kind) return x;
    return null;
  }, FirstError(parts)};
}
inline Case NullIf(const Case& a, const Case& b) {
  const auto same = a == b;
  return {"nullif" + Join({a, b}),
          [=](size_t r) { const auto x = same.value(r); return True(x) ? null : x.kind == Value::Fails ? x : a.value(r); },
          same.error};
}
inline Case Best(int sign, const std::vector<Case>& parts) {
  return {(sign > 0 ? "greatest" : "least") + Join(parts), [=](size_t r) {
    auto best = null;
    for (const auto& part : parts) {
      const auto x = part.value(r);
      if (x.kind == Value::Fails) return x;
      if (x.kind && (!best.kind || sign * Compare(x, best) > 0)) best = x;
    }
    return best;
  }, FirstError(parts)};
}
using Branches = std::vector<std::pair<Case, Case>>;
// CASE, and with an operand a chain of comparisons with it.
inline Case When(const Branches& branches, const Case& otherwise = none, const Case* operand = nullptr) {
  std::string sql = "CASE" + (operand ? " " + operand->sql() : ""), error = otherwise.error;
  Branches rules;
  for (const auto& [when, then] : branches) {
    sql += " WHEN " + when.sql() + " THEN " + then.sql();
    rules.emplace_back(operand ? *operand == when : when, then);
    if (error.empty()) error = FirstError({rules.back().first, then});
  }
  return {sql + " ELSE " + otherwise.sql() + " END", [=](size_t r) {
    for (const auto& [when, then] : rules)
      if (const auto x = when.value(r); True(x) || x.kind == Value::Fails) return x.number ? then.value(r) : x;
    return otherwise.value(r);
  }, error};
}
inline Case Switch(const Case& operand, const Branches& branches,
                   const Case& otherwise = none) { return When(branches, otherwise, &operand); }

class Rows {
 public:
  explicit Rows(size_t count) : count_(count), runtime_(MakeTestRuntime({2, 1, 1ULL << 30})), session_(runtime_, 256ULL << 20) {
    Add("k", Type::Int64, [](size_t row) { return N(static_cast<Int128>(row)); });
  }
  void Add(const std::string& name, const Type& type, const std::function<Value(size_t)>& make, bool nullable = true) {
    Input input{type, {}, {}, nullable};
    for (size_t row = 0; row < count_; ++row) input.values.push_back(make(row));
    inputs_.insert_or_assign(name, std::move(input));
  }
  // The same values, of which some are null and stay in memory.
  void Hide(const std::string& name, const std::string& from, const std::function<bool(size_t)>& hidden) {
    auto input = inputs_.at(from);
    input.nullable = true;
    for (size_t row = 0; row < count_; ++row) input.hidden.push_back(hidden(row));
    inputs_.insert_or_assign(name, std::move(input));
  }
  Value At(const std::string& name, size_t row) const {
    const auto& input = inputs_.at(name);
    return input.hidden.empty() || !input.hidden[row] ? input.values[row] : null;
  }
  Case operator[](const std::string& name) const { return {name, [this, name](size_t row) { return At(name, row); }}; }
  Session& session() { return session_; }
  Table Query(const std::string& sql, std::optional<uint64_t> memory = {}, std::optional<Layout> layout = {}) {
    return session_.Sql(sql,
                        {{"t", MakeSource(layout.value_or(Layout{0, 0, count_}))()}}).Collect({.memory_limit = memory, .max_contexts = 1});
  }
#ifdef QUIXOTE_ROWS_FROM_PARQUET
  quixote::Query File(uint32_t group, uint32_t page) {
    const auto path = (dir_ / (std::to_string(files_++) + ".parquet")).string();
    WriteParquet(session_.FromTable(MakeTable({0, 0, count_})), path, {.row_group_rows = group, .page_rows = page});
    return ScanParquet(session_, path);
  }
#endif
  // The rows that each condition keeps, in WHERE and in FILTER.
  void CheckWhere(const std::vector<Case>& conditions) {
    for (const auto& layout : kLayouts) {
      const auto source = MakeSource(layout);
      for (const auto& condition : conditions) {
        std::vector<Cell> want;
        for (size_t row = 0; row < count_; ++row) if (True(condition.value(row))) want.push_back(static_cast<int64_t>(row));
        const auto run = [&](const std::string& sql) { return session_.Sql(sql, {{"t", source()}}).Collect({.max_contexts = 1}); };
        const auto sum = std::accumulate(want.begin(), want.end(), int64_t{0}, [](int64_t all, Cell k) { return all + *k; });
        if (Values(run("SELECT k FROM t WHERE " + condition.sql())) != want ||
            Values(run("SELECT coalesce(sum(k) FILTER (WHERE " + condition.sql() + "), 0)::BIGINT + 1000000 * count(*) FILTER (WHERE " +
                       condition.sql() + ") AS x FROM t")) != std::vector<Cell>{sum + 1'000'000 * static_cast<int64_t>(want.size())})
          throw std::runtime_error("WHERE " + condition.sql() + " is wrong");
      }
    }
  }
  void CheckWhere(const Case& condition) { CheckWhere(std::vector{condition}); }

  // With `only`, in one layout and with one filter, which are others for each number.
  void Check(const std::vector<Case>& cases, std::optional<size_t> only = {}) {
    std::vector<std::vector<Value>> wanted;
    for (size_t c = 0; c < cases.size(); ++c) {
      auto& want = wanted.emplace_back();
      for (size_t row = 0; row < count_; ++row) want.push_back(cases[c].value(row));
      if (std::ranges::any_of(want, [](const Value& value) { return value.kind == Value::Fails; }))
        Add("ok" + std::to_string(c), Type::Boolean, [&](size_t row) { return N(want[row].kind != Value::Fails); });
    }
    const auto k = Col("k"), zero = Lit(int64_t{0});
    // All rows, a third, few that are apart, so that a batch can give one constant, and few that are not.
    const std::vector<std::pair<std::optional<Expr>, std::function<bool(size_t)>>> filters{
        {{}, [](size_t) { return true; }}, {k.Modulo(Lit(int64_t{3})).Equal(zero), [](size_t row) { return row % 3 == 0; }},
        {k.Modulo(Lit(int64_t{97})).Equal(Lit(int64_t{5})), [](size_t row) { return row % 97 == 5; }},
        {Lit(int64_t{250}).Less(k).And(k.Less(Lit(int64_t{270}))), [](size_t row) { return 250 < row && row < 270; }}};
    const auto check = [&](const Source& source, size_t f, const std::vector<size_t>& which) {
      const auto& [filter, passes] = filters[f];
      std::vector<size_t> safe;  // Those that no row fails are computed together.
      for (const auto c : which) {
        bool fail = false;
        for (size_t row = 0; row < count_; ++row) fail |= passes(row) && wanted[c][row].kind == Value::Fails;
        if (!fail) { safe.push_back(c); continue; }
        const auto ok = Col("ok" + std::to_string(c));
        Compare(source, filter ? filter->And(ok) : ok, {c}, cases, wanted,
                [&](size_t row) { return passes(row) && wanted[c][row].kind != Value::Fails; });
        CheckFails(source, filter, cases[c]);
      }
      Compare(source, filter, safe, cases, wanted, passes);
    };
    std::vector<size_t> all(cases.size());
    std::iota(all.begin(), all.end(), size_t{0});
    for (size_t l = 0; l < kLayouts.size(); ++l) {
      if (only && l != *only % kLayouts.size()) continue;
      const auto source = MakeSource(kLayouts[l]);
      for (size_t f = 0; f < filters.size(); ++f)
        if (only ? f == *only % filters.size() : !kFromParquet || f % kLayouts.size() == l) check(source, f, all);
      // Each is alone in a query, too. Beside others, it can share parts with them. And a scan gives decimals in 4 or 8 bytes
      // only if every expression can take them.
      // The filter that leaves few rows can make a batch of one constant, so every case meets it, whatever its place in the list.
      if (!only || kFromParquet)
        for (size_t c = l; c < cases.size(); c += kLayouts.size())
          for (const size_t f : {size_t{2}, c / kLayouts.size() % filters.size()}) check(source, f, {c});
    }
    // Every kind of row that fails does so alone.
    const auto source = MakeSource({0, 0, count_});
    for (size_t c = 0; c < cases.size(); ++c)
      for (size_t row = 0, left = only || kFromParquet ? 5 : 60; row < count_ && left; ++row)
        if (wanted[c][row].kind == Value::Fails) --left, CheckFails(source, k.Equal(Lit(static_cast<int64_t>(row))), cases[c]);
  }

  // What a query can read as a table, as often as it wants.
  using Source = std::function<quixote::Query()>;
  Source MakeSource(const Layout& layout) {
    const auto table = MakeTable(layout);
#ifdef QUIXOTE_ROWS_FROM_PARQUET
    const auto path = (dir_ / (std::to_string(files_++) + ".parquet")).string();
    const auto group = static_cast<uint32_t>(layout.batch);
    WriteParquet(session_.FromTable(table), path, {.row_group_rows = group, .page_rows = std::min(group, 200U)});
    return [this, path, fields = table.schema().fields] {
      const auto rows = ScanParquet(session_, path);
      std::vector<Expr> columns;
      for (size_t c = 0; c < fields.size(); ++c) {  // A file has no seconds.
        const auto x = Col(fields[c].name);
        columns.push_back(rows.schema().fields[c].type == fields[c].type ? x : x.Cast(fields[c].type).Alias(fields[c].name));
      }
      return rows.Select(columns);
    };
#else
    return [this, table] { return session_.FromTable(table); };
#endif
  }

 private:
  Table MakeTable(const Layout& layout) {
    auto ledger = std::make_shared<detail::MemoryLedger>();
    auto budget = std::make_shared<detail::QueryBudget>(ledger, 1ULL << 30);
    Schema schema;
    for (const auto& [name, input] : inputs_) schema.fields.push_back({name, input.type, input.nullable, {}});
    std::vector<Batch> batches;
    for (size_t first = 0; first < count_; first += layout.batch) {
      const auto rows = std::min(layout.batch, count_ - first);
      std::vector<detail::Column> columns;
      for (const auto& [_, input] : inputs_) columns.push_back(MakeColumn(ledger, input, first, rows, layout));
      batches.push_back(detail::MakeBatch(budget, schema, rows, columns));
    }
    return Table::FromBatches(schema, std::move(batches));
  }
  Table Run(const Source& source, const std::optional<Expr>& filter, const std::vector<const Case*>& cases) {
    auto rows = source();
    if (filter) rows = rows.Filter(*filter);
    if (std::holds_alternative<Expr>(cases[0]->expression)) {
      std::vector<Expr> select;
      for (const auto* c : cases) select.push_back(std::get<Expr>(c->expression).Alias("x" + std::to_string(select.size())));
      return rows.Select(select).Collect();
    }
    std::string sql;
    for (size_t i = 0; i < cases.size(); ++i)
      sql += (i ? ", " : "SELECT ") + std::get<std::string>(cases[i]->expression) + " AS x" + std::to_string(i);
    return session_.Sql(sql + " FROM t", {{"t", rows}}).Collect();
  }
  void Compare(const Source& source, const std::optional<Expr>& filter, const std::vector<size_t>& which, const std::vector<Case>& cases,
               const std::vector<std::vector<Value>>& wanted, const std::function<bool(size_t)>& passes) {
    if (which.empty()) return;
    std::vector<const Case*> run;
    for (const auto c : which) run.push_back(&cases[c]);
    const auto result = Run(source, filter, run);
    std::vector<size_t> rows;
    for (size_t row = 0; row < count_; ++row) if (passes(row)) rows.push_back(row);
    CHECK(result.num_rows() == rows.size());
    size_t first = 0;
    for (const auto& batch : result.batches()) {
      for (size_t c = 0; c < run.size(); ++c) {
        const auto& type = batch.schema().fields[c].type;
        const auto column = detail::ColumnVector(type, detail::Columns(batch)[c]);
        for (uint64_t i = 0; i < batch.num_rows(); ++i)
          if (const auto row = rows[first + i]; !Same(type, detail::CellAt(type, column, i), wanted[which[c]][row], run[c]->nearly))
            throw std::runtime_error("Case " + std::to_string(which[c]) + ", " + run[c]->name() + ", is wrong in row " +
                                     std::to_string(row) + " of type " + type.ToString());
      }
      first += batch.num_rows();
    }
  }
  void CheckFails(const Source& source, const std::optional<Expr>& filter, const Case& c) {
    try { (void)Run(source, filter, {&c}); }
    catch (const EngineError& error) {
      if (std::string_view(error.what()).find(c.error) != std::string_view::npos) return;
      throw std::runtime_error(c.name() + " has another error: " + error.what());
    }
    throw std::runtime_error(c.name() + " does not fail");
  }

  size_t count_;
  std::map<std::string, Input> inputs_;
#ifdef QUIXOTE_ROWS_FROM_PARQUET
  struct Directory {
    const std::filesystem::path path = MakeTestDirectory("quixote-expression-blocks");
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  };
  const Directory made_;
  const std::filesystem::path& dir_ = made_.path;
  int files_ = 0;
#endif
  std::shared_ptr<Runtime> runtime_;
  Session session_;
};
}  // namespace blocks
