// SPDX-License-Identifier: MIT
// Expressions over blocks of rows. Each has a rule of a line or two that gives its value for a row: arithmetic in 128 bits,
// <chrono>, or the exact digits of a number. The rows lie in memory in several ways and pass several filters. A row that has
// to fail is dropped by a filter, stands under a null, and is taken alone. The same program is built a second time with
// QUIXOTE_ROWS_FROM_PARQUET, where a file is between the rows and the query. Then decimals come in 4 or 8 bytes.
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

using namespace quixote;
using detail::Int128;
using UInt128 = unsigned __int128;
using namespace std::chrono;

namespace {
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
const Value null{}, fails{Value::Fails};
Value N(Int128 number, int scale = 0) { return {Value::Number, number, 0, {}, scale}; }
Value R(double real) { return {Value::Real, 0, real}; }
Value T(std::string text) { return {Value::Text, 0, 0, std::move(text)}; }
bool True(const Value& value) { return value.kind == Value::Number && value.number; }
Value NullIfFails(Value value) { return value.kind == Value::Fails ? null : value; }

Int128 Power10(int digits) { return digits ? 10 * Power10(digits - 1) : 1; }
double Double(const Value& value) {
  return value.kind == Value::Real ? value.real : static_cast<double>(value.number) / static_cast<double>(Power10(value.scale));
}

// Numbers by their value, whatever their scale. NaN is the largest DOUBLE and equal to itself.
int Compare(const Value& a, const Value& b) {
  if (a.kind == Value::Text) return a.text.compare(b.text);
  if (a.kind == Value::Real || b.kind == Value::Real) {
    const double x = Double(a), y = Double(b);
    return std::isnan(x) || std::isnan(y) ? std::isnan(x) - std::isnan(y) : (x > y) - (x < y);
  }
  const int scale = std::max(a.scale, b.scale);
  const auto x = a.number * Power10(scale - a.scale), y = b.number * Power10(scale - b.scale);
  return (x > y) - (x < y);
}

std::string Digits(Int128 number) {
  std::string text;
  for (auto rest = number < 0 ? -UInt128(number) : UInt128(number); rest || text.empty(); rest /= 10)
    text.insert(text.begin(), static_cast<char>('0' + static_cast<int>(rest % 10)));
  return number < 0 ? "-" + text : text;
}
std::string Decimal(Int128 number, int scale) {
  auto text = Digits(number < 0 ? -number : number);
  if (scale) {
    text.insert(0, static_cast<size_t>(std::max(scale + 1 - static_cast<int>(text.size()), 0)), '0');
    text.insert(text.size() - static_cast<size_t>(scale), ".");
  }
  return number < 0 ? "-" + text : text;
}

int64_t Floor(int64_t a, int64_t b) { return a / b - (a % b < 0); }
int64_t Rest(int64_t a, int64_t b) { return a - b * Floor(a, b); }
int64_t DayOf(int y, unsigned m, unsigned d) { return sys_days{year(y) / month(m) / day(d)}.time_since_epoch().count(); }
struct Day {  // From the days since 1970.
  int year, month, day;
  explicit Day(int64_t days) {
    const year_month_day date = sys_days{std::chrono::days{days}};
    year = int(date.year()), month = static_cast<int>(unsigned(date.month())), day = static_cast<int>(unsigned(date.day()));
  }
};
std::string Print(const char* format, int a, int b, int c) {
  char out[64];
  std::snprintf(out, sizeof out, format, a, b, c);
  return out;
}
std::string DateText(int64_t days) {
  const Day date(days);
  return Print("%04d-%02d-%02d", date.year, date.month, date.day);
}

bool Same(const Type& type, const detail::CellValue& got, const Value& want, bool nearly) {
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
};

struct Layout { size_t offset, shift, batch; };  // The first row of a buffer, bytes before it, rows of a batch.
const std::vector<Layout> kLayouts{{0, 0, 4096}, {3, 1, 301}, {13, 0, 64}};

// The rows from `first` on.
detail::Column MakeColumn(const std::shared_ptr<detail::MemoryLedger>& ledger, const Input& input, size_t first, size_t rows,
                          const Layout& at) {
  using namespace detail;
  const size_t width = input.type.has_byte_offsets() || input.type == Type::Boolean ? 0 : ValueBitWidth(input.type) / 8;
  const size_t total = at.offset + rows, shift = width ? at.shift : 0;
  auto data = std::make_shared<std::vector<std::byte>>(width ? total * width + shift : (total + 7) / 8);
  auto valid = std::make_shared<std::vector<std::byte>>((total + 7) / 8);
  auto ends = std::make_shared<std::vector<int32_t>>(total + 1);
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
    (*ends)[place + 1] = static_cast<int32_t>(data->size());
  }
  const auto import = [&](const auto& bytes, size_t skip = 0) {
    return Buffer::Import(ledger, bytes, std::as_bytes(std::span(*bytes)).subspan(skip));
  };
  const auto validity = nulls ? import(valid) : Buffer();
  if (input.type.has_byte_offsets()) return {import(data), validity, at.offset, 0, import(ends)};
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
const Case none("NULL", null);
Case Text(const std::string& text) { return {"'" + text + "'", T(text)}; }
Case Dec(Int128 number, int scale) { return {Decimal(number, scale), N(number, scale)}; }
Case OnDay(int64_t days) { return {"DATE '" + DateText(days) + "'", N(days)}; }

std::string FirstError(const std::vector<Case>& parts) {
  for (const auto& part : parts) if (!part.error.empty()) return part.error;
  return "";
}
// It fails if one of the two does, and otherwise a null makes a null.
Case Both(const std::string& sql, const Case& a, const Case& b, const std::function<Value(const Value&, const Value&)>& rule,
          const std::string& error = "") {
  const auto value = [=](size_t r) {
    const auto x = a.value(r), y = b.value(r);
    return x.kind == Value::Fails || y.kind == Value::Fails ? fails : x.kind && y.kind ? rule(x, y) : null;
  };
  return {"(" + a.sql() + sql + b.sql() + ")", value, FirstError({a, b, {"", none.value, error}})};
}
Value Sum(const Value& x, const Value& y, int sign) {
  const int scale = std::max(x.scale, y.scale);
  return N(x.number * Power10(scale - x.scale) + sign * y.number * Power10(scale - y.scale), scale);
}
Case operator+(const Case& a, const Case& b) { return Both(" + ", a, b, [](auto& x, auto& y) { return Sum(x, y, 1); }); }
Case operator-(const Case& a, const Case& b) { return Both(" - ", a, b, [](auto& x, auto& y) { return Sum(x, y, -1); }); }
Case operator/(const Case& a, const Case& b) {
  return Both(" // ", a, b, [](auto& x, auto& y) { return y.number ? N(x.number / y.number) : fails; }, "division");
}
Case operator%(const Case& a, const Case& b) {
  return Both(" % ", a, b, [](auto& x, auto& y) { return y.number ? N(x.number % y.number) : fails; }, "modulo");
}
Case operator<(const Case& a, const Case& b) { return Both(" < ", a, b, [](auto& x, auto& y) { return N(Compare(x, y) < 0); }); }
Case operator>(const Case& a, const Case& b) { return Both(" > ", a, b, [](auto& x, auto& y) { return N(Compare(x, y) > 0); }); }
Case operator<=(const Case& a, const Case& b) { return Both(" <= ", a, b, [](auto& x, auto& y) { return N(Compare(x, y) <= 0); }); }
Case operator>=(const Case& a, const Case& b) { return Both(" >= ", a, b, [](auto& x, auto& y) { return N(Compare(x, y) >= 0); }); }
Case operator==(const Case& a, const Case& b) { return Both(" = ", a, b, [](auto& x, auto& y) { return N(!Compare(x, y)); }); }
Case operator!=(const Case& a, const Case& b) { return Both(" <> ", a, b, [](auto& x, auto& y) { return N(!!Compare(x, y)); }); }
Case operator!(const Case& a) {
  return {"(NOT " + a.sql() + ")", [a](size_t r) { const auto x = a.value(r); return x.kind ? N(!x.number) : null; }};
}
Case operator||(const Case& a, const Case& b) {  // One that is true decides, whatever the other one is.
  return {"(" + a.sql() + " OR " + b.sql() + ")", [=](size_t r) {
    const auto x = a.value(r), y = b.value(r);
    return True(x) || True(y) ? N(1) : x.kind && y.kind ? N(0) : null;
  }};
}
Case operator&&(const Case& a, const Case& b) { return {"(" + a.sql() + " AND " + b.sql() + ")", (!(!a || !b)).value}; }
Case Between(const Case& x, const Case& low, const Case& high) {
  return {"(" + x.sql() + " BETWEEN " + low.sql() + " AND " + high.sql() + ")", (low <= x && x <= high).value};
}
Case IsNull(const Case& a) { return {"(" + a.sql() + " IS NULL)", [a](size_t r) { return N(!a.value(r).kind); }}; }
std::string Join(const std::vector<Case>& parts) {
  std::string all;
  for (const auto& part : parts) all += (all.empty() ? "" : ", ") + part.sql();
  return "(" + all + ")";
}
Case In(const Case& x, const std::vector<Case>& list) {
  auto any = x == list[0];
  for (size_t i = 1; i < list.size(); ++i) any = any || x == list[i];
  return {"(" + x.sql() + " IN " + Join(list) + ")", any.value};
}
Case Coalesce(const std::vector<Case>& parts) {
  return {"coalesce" + Join(parts), [parts](size_t r) {
    for (const auto& part : parts) if (const auto x = part.value(r); x.kind) return x;
    return null;
  }, FirstError(parts)};
}
Case NullIf(const Case& a, const Case& b) {
  const auto same = a == b;
  return {"nullif" + Join({a, b}),
          [=](size_t r) { const auto x = same.value(r); return True(x) ? null : x.kind == Value::Fails ? x : a.value(r); },
          same.error};
}
Case Best(int sign, const std::vector<Case>& parts) {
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
Case When(const Branches& branches, const Case& otherwise = none, const Case* operand = nullptr) {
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
Case Switch(const Case& operand, const Branches& branches, const Case& otherwise = none) { return When(branches, otherwise, &operand); }

class Rows {
 public:
  explicit Rows(size_t count) : count_(count), runtime_(MakeTestRuntime({2, 1, 1ULL << 30})), session_(runtime_, 256ULL << 20) {
    Add("k", Type::Int64, [](size_t row) { return N(static_cast<Int128>(row)); });
  }
  void Add(const std::string& name, const Type& type, const std::function<Value(size_t)>& make) {
    Input input{type, {}};
    for (size_t row = 0; row < count_; ++row) input.values.push_back(make(row));
    inputs_.insert_or_assign(name, std::move(input));
  }
  // The same values, of which some are null and stay in memory.
  void Hide(const std::string& name, const std::string& from, const std::function<bool(size_t)>& hidden) {
    auto input = inputs_.at(from);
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
  // The rows that a condition keeps.
  void CheckWhere(const Case& condition) {
    std::vector<Cell> want;
    for (size_t row = 0; row < count_; ++row) if (True(condition.value(row))) want.push_back(static_cast<int64_t>(row));
    for (const auto& layout : kLayouts)
      if (Values(Query("SELECT k FROM t WHERE " + condition.sql(), {}, layout)) != want)
        throw std::runtime_error("WHERE " + condition.sql() + " is wrong");
  }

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
      if (!only || kFromParquet)
        for (size_t c = l; c < cases.size(); c += kLayouts.size()) check(source, c / kLayouts.size() % filters.size(), {c});
    }
    // Every kind of row that fails does so alone.
    const auto source = MakeSource({0, 0, count_});
    for (size_t c = 0; c < cases.size(); ++c)
      for (size_t row = 0, left = only || kFromParquet ? 5 : 60; row < count_ && left; ++row)
        if (wanted[c][row].kind == Value::Fails) --left, CheckFails(source, k.Equal(Lit(static_cast<int64_t>(row))), cases[c]);
  }

 private:
  Table MakeTable(const Layout& layout) {
    auto ledger = std::make_shared<detail::MemoryLedger>();
    auto budget = std::make_shared<detail::QueryBudget>(ledger, 1ULL << 30);
    Schema schema;
    for (const auto& [name, input] : inputs_) schema.fields.push_back({name, input.type, true, {}});
    std::vector<Batch> batches;
    for (size_t first = 0; first < count_; first += layout.batch) {
      const auto rows = std::min(layout.batch, count_ - first);
      std::vector<detail::Column> columns;
      for (const auto& [_, input] : inputs_) columns.push_back(MakeColumn(ledger, input, first, rows, layout));
      batches.push_back(detail::MakeBatch(budget, schema, rows, columns));
    }
    return Table::FromBatches(schema, std::move(batches));
  }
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
            throw std::runtime_error(run[c]->name() + " is wrong in row " + std::to_string(row) + " of type " + type.ToString());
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

const std::vector<Type> integers{Type::Int8, Type::Int16, Type::Int32, Type::Int64, Type::UInt8, Type::UInt16, Type::UInt32, Type::UInt64};
struct Range {
  int bits;
  Int128 least, most;
  explicit Range(const Type& type)
      : bits(type.integer_bits()), least(type.is_unsigned_integer() ? 0 : -(Int128{1} << (bits - 1))),
        most(least + (Int128{1} << bits) - 1) {}
  Value Fits(Int128 value) const { return value < least || value > most ? fails : N(value); }
  Value Wrap(UInt128 value) const {
    auto low = static_cast<Int128>(value & ((UInt128{1} << bits) - 1));
    return N(low > most ? low - (Int128{1} << bits) : low);
  }
};

struct Operator {
  Expr (*build)(const Expr&, const Expr&);
  Value (*value)(Int128 a, Int128 b, const Range& range);  // `range` is that of the result.
  const char* error = "";
  bool unary = false;
};
using Operand = const Expr&;
const std::vector<Operator> operators{
    {[](Operand a, Operand b) { return a.Add(b); }, [](Int128 a, Int128 b, const Range& r) { return r.Fits(a + b); },
     "integer overflow: a result of +"},
    {[](Operand a, Operand b) { return a.Subtract(b); }, [](Int128 a, Int128 b, const Range& r) { return r.Fits(a - b); },
     "integer overflow: a result of -"},
    {[](Operand a, Operand b) { return a.Multiply(b); }, [](Int128 a, Int128 b, const Range& r) {
      Int128 product;
      return __builtin_mul_overflow(a, b, &product) ? fails : r.Fits(product); }, "integer overflow: a result of *"},
    {[](Operand a, Operand b) { return a.Modulo(b); }, [](Int128 a, Int128 b, const Range&) { return b ? N(a % b) : fails; },
     "invalid modulo: division by zero or operand overflow"},
    {[](Operand a, Operand b) { return a.IntDivide(b); }, [](Int128 a, Int128 b, const Range& r) { return b ? r.Fits(a / b) : fails; },
     "invalid integer division: division by zero or operand overflow"},
    {[](Operand a, Operand b) { return a.Divide(b); }, [](Int128 a, Int128 b, const Range&) {
      return R(b ? static_cast<double>(a) / static_cast<double>(b) : a ? std::copysign(HUGE_VAL, a > 0 ? 1.0 : -1.0) : NAN); }},
    {[](Operand a, Operand b) { return a.Less(b); }, [](Int128 a, Int128 b, const Range&) { return N(a < b); }},
    {[](Operand a, Operand b) { return a.LessEqual(b); }, [](Int128 a, Int128 b, const Range&) { return N(a <= b); }},
    {[](Operand a, Operand b) { return a.Equal(b); }, [](Int128 a, Int128 b, const Range&) { return N(a == b); }},
    {[](Operand a, Operand b) { return a.NotEqual(b); }, [](Int128 a, Int128 b, const Range&) { return N(a != b); }},
    {[](Operand a, Operand b) { return a.BitwiseAnd(b); }, [](Int128 a, Int128 b, const Range&) { return N(a & b); }},
    {[](Operand a, Operand b) { return a.BitwiseOr(b); }, [](Int128 a, Int128 b, const Range&) { return N(a | b); }},
    {[](Operand a, Operand b) { return a.BitwiseXor(b); }, [](Int128 a, Int128 b, const Range&) { return N(a ^ b); }},
    {[](Operand a, Operand b) { return a.ShiftLeft(b); }, [](Int128 a, Int128 b, const Range& r) {
      return a < 0 || b < 0 || (a && (b >= r.bits || UInt128(a) > UInt128(r.most) >> b)) ? fails : N(a ? a << b : 0); },
      "left shift out of range"},
    {[](Operand a, Operand b) { return a.ShiftRight(b); },
     [](Int128 a, Int128 b, const Range& r) { return N(0 <= b && b < r.bits ? a >> b : 0); }},
    {[](Operand a, Operand) { return a.BitwiseNot(); }, [](Int128 a, Int128, const Range& r) { return r.Wrap(~UInt128(a)); }, "", true},
    {[](Operand a, Operand) { return a.Abs(); }, [](Int128 a, Int128, const Range& r) { return r.Fits(a < 0 ? -a : a); }, "overflow", true},
    {[](Operand a, Operand) { return a.Sign(); }, [](Int128 a, Int128, const Range&) { return N((a > 0) - (a < 0)); }, "", true},
    {[](Operand a, Operand) { return a.Negate(); }, [](Int128 a, Int128, const Range& r) { return r.Fits(-a); },
     "integer overflow: a result of -", true}};

// First each two of the values at the ends of the type, around zero and around its width, and then others.
std::vector<Value> Operands(const Type& type, bool second, std::mt19937_64& random, size_t count) {
  const Range range(type);
  std::vector<Int128> edges{range.least, range.least + 1, range.most - 1, range.most, 0, 1, 2, 7, range.bits - 1, range.bits, 100};
  if (range.least) edges.insert(edges.end(), {-1, -2, -7});
  std::vector<Value> values;
  for (size_t i = 0; i < count; ++i) {
    const auto pair = second ? i / edges.size() : i;
    if (i < edges.size() * edges.size()) values.push_back(N(edges[pair % edges.size()]));
    else values.push_back(random() % 2 ? N(random() % 10) : range.Wrap(random()));
  }
  return values;
}

void Integers() {
  std::mt19937_64 random(1);
  size_t pair = 0;
  for (const auto& left : integers) {
    for (const auto& right : integers) {
      // No type has both all of the largest whole numbers and negative ones.
      if (left != right && (left == Type::UInt64 || right == Type::UInt64)) continue;
      const size_t count = left == right ? 1300 : 600;
      Rows rows(count);
      const auto a = Operands(left, false, random, count), b = Operands(right, true, random, count);
      rows.Add("a", left, [&](size_t row) { return a[row]; });
      rows.Add("b", right, [&](size_t row) { return b[row]; });
      rows.Hide("an", "a", [](size_t row) { return row % 7 == 2; });
      rows.Hide("bn", "b", [](size_t row) { return row % 5 == 3; });
      std::vector<Case> cases;
      const auto query = rows.session().FromTable(Table::FromBatches({{{"a", left, true}, {"b", right, true}}}, {}));
      for (size_t o = 0; o < operators.size(); ++o) {
        const auto& op = operators[o];
        if (op.unary && left != right) continue;
        if (o + 1 == operators.size() && left.is_unsigned_integer()) continue;  // They have no negative.
        const auto type = query.Select({op.build(Col("a"), Col("b")).Alias("x")}).schema().fields[0].type;
        const Range range(type.integer_bits() ? type : left);
        const auto value = [&, range](size_t row) { return op.value(a[row].number, b[row].number, range); };
        // Beside a null of either side, the other value and its result do not matter, and neither does what lies under it.
        auto on_a = std::string("an"), on_b = std::string("bn");
        if (*op.error) {
          on_a += std::to_string(o), on_b += std::to_string(o);
          rows.Hide(on_a, "a", [&](size_t row) { return value(row).kind == Value::Fails || row % 7 == 2; });
          rows.Hide(on_b, "b", [&](size_t row) { return value(row).kind == Value::Fails || row % 5 == 3; });
        }
        cases.push_back({op.build(Col("a"), Col("b")), value, op.error});
        const auto beside = [&, value](const std::string& x, const std::string& y) {
          return [&rows, value, x, y](size_t row) { return rows.At(x, row).kind && rows.At(y, row).kind ? value(row) : null; };
        };
        cases.push_back({op.build(Col(on_a), Col("b")), beside(on_a, "b")});
        if (*op.error) cases.push_back({op.build(Col("an"), Col("b")), beside("an", "b"), op.error});
        if (!op.unary) cases.push_back({op.build(Col(on_a), Col(on_b)), beside(on_a, on_b)});
      }
      if (left == right)
        for (const auto& to : integers) {
          const Range range(to);
          for (const std::string column : {"a", "an"}) {
            const Rule value = [=, &rows](size_t row) { const auto v = rows.At(column, row); return v.kind ? range.Fits(v.number) : null; };
            cases.push_back({Col(column).Cast(to), value, "overflow"});
            cases.push_back({Col(column).TryCast(to), [value](size_t row) { return NullIfFails(value(row)); }});
          }
        }
      if (left == right) cases.push_back({Col("a").Cast(Type::Float64), [&](size_t row) { return R(static_cast<double>(a[row].number)); }});
      rows.Check(cases, left == right ? std::nullopt : std::optional(pair++));
    }
    // A cast leaves what does not fit its type under a null, such as the smallest BIGINT in an INTEGER.
    const std::vector<Int128> edges{INT64_MIN, INT64_MIN + 1, INT64_MAX, Int128{1} << 62, INT32_MIN, Int128{1} << 32, -1, 0, 64, 300};
    Rows rows(301);
    rows.Add("wide", Type::Int64, [&](size_t row) { return N(row % 3 ? edges[row / 3 % 10] : 6); });
    rows.Add("other", Type::Int64, [&](size_t row) { return N(row % 3 ? edges[row / 30] : 2); });
    for (const auto* name : {"wide", "other"}) rows.Hide(name, name, [](size_t row) { return row % 3 != 0; });
    std::vector<Case> cases;
    for (const auto& op : operators)
      if (&op != &operators.back() || !left.is_unsigned_integer())
        for (const auto& b : {Col("other").Cast(left), Lit(int64_t{2}).Cast(left)})
          cases.push_back({op.build(Col("wide").Cast(left), b),
                           [&, left](size_t row) { return row % 3 ? null : op.value(6, 2, Range(left)); }});
    rows.Check(cases);
  }
}

// CASE, COALESCE, GREATEST, LEAST and NULLIF, which read each type in a way of its own.
void Choices() {
  static const double reals[]{0.0, -0.0, 1.5, -2.25, NAN, HUGE_VAL, -HUGE_VAL, 3.0};
  static const char* const texts[]{"", "a", "ab", "b", "a text of more than twelve bytes"};
  struct Kind {
    std::string name;
    Type type;
    Value (*value)(int64_t k);
  };
  const std::vector<Kind> kinds{
      {"i1", Type::Int8, [](int64_t k) { return N(k * 7 % 11 - 5); }},
      {"i2", Type::Int16, [](int64_t k) { return N(k * 31 % 601 - 300); }},
      {"i4", Type::Int32, [](int64_t k) { return N(k % 5 ? k * 13 % 21 - 10 : k % 3 == 0 ? INT32_MAX : k % 3 == 1 ? INT32_MIN : 3); }},
      {"i8", Type::Int64, [](int64_t k) { return N(k % 9 ? k * 17 % 23 - 11 : k % 2 ? INT64_MIN : INT64_MAX); }},
      {"u4", Type::UInt32, [](int64_t k) { return N(k % 4 ? k % 7 : UINT32_MAX - k % 3); }},
      {"u8", Type::UInt64, [](int64_t k) { return N(k % 4 ? Int128{k % 7} : Int128{UINT64_MAX} - k % 3); }},
      {"f4", Type::Float32, [](int64_t k) { return R(reals[k * 5 % 8]); }},
      {"f8", Type::Float64, [](int64_t k) { return R(reals[k * 3 % 8]); }},
      {"d2", Type::Decimal128(9, 2), [](int64_t k) { return N(k * 37 % 2001 - 1000, 2); }},
      {"d4", Type::Decimal128(12, 4), [](int64_t k) { return N(k * 41 % 90001 - 45000, 4); }},
      {"w2", Type::Decimal128(30, 2), [](int64_t k) { return N(k % 6 ? Int128{k * 37 % 2001 - 1000} : Power10(26), 2); }},
      {"b", Type::Boolean, [](int64_t k) { return N(k * k % 5 < 2); }},
      {"s", Type::Utf8, [](int64_t k) { return T(texts[k * 3 % 5]); }},
      {"t", Type::Date32, [](int64_t k) { return N(19723 + k * 11 % 28); }},
      {"ts", Type::TimestampUs(), [](int64_t k) { return N((19723 + k * 5 % 28) * 86'400'000'000 + k % 24 * 3'600'000'000); }}};
  // A column without nulls, one with some, whose name ends with n, and another without. In a row they are smaller, equal and larger.
  Rows rows(1100);
  for (const auto& kind : kinds) {
    rows.Add(kind.name, kind.type, [&](size_t row) { return kind.value(static_cast<int64_t>(row)); });
    rows.Add(kind.name + "z", kind.type, [&](size_t row) { return kind.value(static_cast<int64_t>(row % 7 ? 3 * row + 1 : row)); });
    rows.Hide(kind.name + "n", kind.name + "z", [](size_t row) { return row * 7 % 10 < 3; });
  }
  const Case k = rows["k"], i1 = rows["i1"], i1n = rows["i1n"], i4 = rows["i4"], i4n = rows["i4n"], i8 = rows["i8"], i8n = rows["i8n"],
             b = rows["b"], bn = rows["bn"], s = rows["s"], sn = rows["sn"], d2 = rows["d2"], d2n = rows["d2n"], d4 = rows["d4"],
             w2 = rows["w2"], u8 = rows["u8"], f8 = rows["f8"], t = rows["t"], tn = rows["tn"];
  for (const auto& kind : kinds) {
    const Case a = rows[kind.name], n = rows[kind.name + "n"], z = rows[kind.name + "z"];
    std::vector<Case> cases{
        // Two columns without nulls can be read where they lie, and so can a condition.
        When({{i1 > 0, a}}, z), When({{i8 > rows["i8z"], z}}, a), When({{b, a}, {i4 > rows["i4z"], z}}, a), NullIf(a, z),
        Coalesce({When({{b, a}}), z}), When({{i1 > 0, a}}, n), When({{i1n > 0, n}}, a), When({{bn, a}}),
        When({{i4 > i1 || s == Text("a"), n}}), When({{i1 < -2, a}, {i1 < 2, none}, {i1n < 4, n}}, a), Coalesce({n, a}), Coalesce({n, n}),
        Coalesce({When({{b, n}}), n, a}), NullIf(a, n), NullIf(n, a)};
    // Of two zeros of a DOUBLE either is right.
    const bool real = kind.type.is_floating();
    const Case x = real ? NullIf(a, 0) : a, y = real ? NullIf(n, 0) : n;
    for (const int sign : {1, -1}) {
      cases.insert(cases.end(), {Best(sign, {x, y}), Best(sign, {y, x}), Best(sign, {y, y})});
      if (!real) cases.push_back(Best(sign, {a, z}));
    }
    rows.Check(cases);
  }

  // Constants, decimals of other scales, and a value that fails in one row or in every eleventh.
  const Case bad("CAST(CASE WHEN k = 777 THEN 'x' ELSE '5' END AS INTEGER)", [](size_t r) { return r == 777 ? fails : N(5); },
                 "a string cannot be converted to int32");
  std::vector<Case> cases{
      When({{i1 > 0, d2}}, 0), When({{i1 > 0, d2n}}, Dec(15, 1)), When({{i1 > 0, 7}}, d4), When({{i1 > 0, w2}}, Dec(125, 3)),
      When({{i1 > 0, d2n}}, d4), When({{i1 > 0, d2}}, d4), When({{i1 > 0, d4}}, w2), When({{i1 > 0, d2}}, w2), Coalesce({d2n, w2}),
      When({{i1 > 0, d2 + 1}}, d2 - 1), When({{i1 > 0, u8}}, {"0::UBIGINT", N(0)}), When({{i1 > 0, Text("yes")}}, Text("no")),
      When({{i1 > 0, Text("yes")}}, sn), When({{i1 > 3, Text("high")}, {i1 > 0, Text("some")}, {i1 == 0, Text("")}}),
      Best(1, {d2n, Dec(125, 2)}), Best(-1, {i4n, 3}), Best(-1, {s, sn, Text("aa")}), Coalesce({d2n, 0}), Coalesce({sn, Text("none")}),
      NullIf(i4, 3), NullIf(d2, 0), NullIf(s, Text("")), NullIf(i1n, {"(SELECT min(i1) FROM t)", N(-5)}), When({{i1 != 0, 100 / i1}}, 0),
      Switch(i1, {{0, 0}}, 100 / i1), Coalesce({When({{i1 == 0, 0}}), 100 % i1}), When({{i1n >= 0, 100 / i1n}}), When({{k != 777, bad}}, 0),
      Switch(k, {{777, 0}}, bad), Coalesce({When({{k == 777, 1}}), bad}), When({{k == 777, 1}, {bad == 5, 2}}), When({{k > 5, bad}}, 0),
      When({{bad == 5, 1}}), Coalesce({bad, 1}), Coalesce({When({{k < 777, 1}}), bad}), Best(1, {1, bad}), NullIf(bad, 3), NullIf(3, bad),
      Switch(bad, {{1, 1}}), {"nullif(CASE WHEN k <> 777 THEN 1 END, " + bad.sql() + ")", [](size_t r) { return r == 777 ? null : N(1); }}};
  for (const auto& c : cases) {
    int64_t count = 0;
    bool fail = false;
    for (size_t r = 0; r < 1100; ++r) if (r != 777) count += c.value(r).kind != Value::Null, fail |= c.value(r).kind == Value::Fails;
    if (!fail) CHECK(Values(rows.Query("SELECT count(" + c.sql() + ") FROM t WHERE k <> 777")) == std::vector<Cell>{count});
  }
  const std::vector<std::vector<Case>> chains{  // An operand and what it is compared with.
      {i1n, 1, none, 4}, {i8, -3, INT64_MAX, 5}, {d2n, Dec(75, 2), Dec(-125, 2), 3}, {t, OnDay(19727), OnDay(19729), tn},
      {rows["f8n"], {"1.5", R(1.5)}, 0, {"'nan'::DOUBLE", R(NAN)}}, {sn, Text("a"), Text(""), Text("b")}, {i1 % 3, 0, 1, 2},
      {i4n, i1, i1n, 3}};
  const std::vector<std::vector<Case>> results{{10, 20, 30, 0}, {10, 20, 30, none}, {sn, Text("x"), s, Text("none")}, {d2n, none, d2, 0},
                                               {rows["d4n"], 5, d4, 0}};
  for (const auto& c : chains)
    for (const auto& r : results) cases.push_back(Switch(c[0], {{c[1], r[0]}, {c[2], r[1]}, {c[3], r[2]}}, r[3]));
  Branches many;
  for (int i = -20; i < 20; ++i) many.emplace_back(i, i * i);
  cases.push_back(Switch(i4n, many, -1));
  rows.Check(cases);

  // A condition is computed as a mask here. As a column it goes another way.
  auto parts = rows["i2n"] == -21;  // More parts than the engine tests at once.
  for (int i = -20; i < 0; ++i) parts = parts || rows["i2n"] == i;
  cases.clear();
  for (const Case& condition : std::vector<Case>{
           i4 < 3, i4n >= 3, 3 > i4n, !(i4n == 3), Between(i8n, -3, 4), !Between(i8, -3, 4), In(i1n, {1, 2, 5}), !In(i1n, {1, none}),
           IsNull(rows["i2"]), IsNull(rows["i2n"]), !IsNull(rows["i2n"]), d2 > Dec(125, 2), d2n <= 0, rows["w2n"] > 1, d4 == Dec(5, 1),
           t > OnDay(19734), tn < t, i4 < i4n, i8n <= i8, f8 > 1, rows["f4n"] <= rows["f4"], s == Text("ab"), sn > Text("a"), u8 > 3,
           rows["u4n"] == 5, bn, !b, {"true", N(1)}, {"NULL::BOOLEAN", null}, i1 > 0 && i4n < 5, i1n > 0 || d2n > 2,
           !(i1n > 0 && (t < tn || sn == Text("b"))), i1 + 1 > 2, Coalesce({bn, {"true", N(1)}}), parts})
    cases.insert(cases.end(), {condition, When({{condition, 1}}, 0), When({{condition, i8n}})}), rows.CheckWhere(condition);
  rows.Check(cases);

  // Only a value that is taken can be too large for the type of the result.
  Rows large(400);
  large.Add("a", Type::Decimal128(38, 4), [](size_t r) { return N(static_cast<Int128>(r), 4); });
  large.Add("w", Type::Decimal128(38, 0), [](size_t r) { return N(r == 300 ? Power10(37) : static_cast<Int128>(r)); });
  const auto to_300 = [&](size_t r) { return r == 300 ? fails : large.At("a", r); };
  const auto row = Col("k"), limit = Lit(int64_t{300}), a = Col("a"), w = Col("w");
  large.Check({{IfElse(Lit(int64_t{-1}).Less(row), a, w), large["a"].value},
               {IfElse(row.NotEqual(limit), a, w), to_300, "overflow"},
               {IfElse(row.NotEqual(limit), a, LitDecimal("1" + std::string(37, '0'))), to_300, "overflow"},
               {IfElse(row.Less(limit), a, w), [&](size_t r) { return r > 300 ? large.At("w", r) : to_300(r); }, "overflow"}});
}

// WHERE with bounds at and beyond the ends of each type, also with several for one column and for two.
void Bounds() {
  for (const auto& type : integers) {
    const Range range(type);
    const auto number = [](Int128 value) { return Case(Digits(value), N(value)); };
    const Case least = number(range.least), most = number(range.most);
    const Int128 values[]{range.least, range.most, 2, 1, range.most - 1, range.least + 1, 3};
    Rows rows(1000);
    rows.Add("all", type, [&](size_t r) { return N(values[(r + r / 64) % 7]); });
    rows.Hide("n", "all", [](size_t r) { return r % 64 > 60 || r % 11 == 5 || r / 64 == 3; });
    rows.Add("y", Type::UInt32, [](size_t r) { return r % 9 == 3 ? null : N(static_cast<Int128>(r * 5 % 4)); });
    const Case y = rows["y"];
    for (const auto& x : {rows["all"], rows["n"]})
      for (const auto& condition : {x < least, most < x, x <= most, least >= x, x != most, most == x, x > 1, Between(x, 1, 2),
                                    Between(x, 2, 1), Between(x, -1, 256), x > number(range.most + 1), x < 1 || (x > 2 && x < most),
                                    IsNull(x) || x >= most, !IsNull(x) && x < 3,
                                    Case(x.sql() + " BETWEEN SYMMETRIC 2 AND 1", Between(x, 1, 2).value),
                                    (Between(x, 0, 3) && y != 0) || (y == 1 || x >= 4)})
        rows.CheckWhere(condition);
  }
}

// All digits of a DOUBLE without its sign and its point, behind which are 1074.
std::string AllDigits(double x) {
  std::string all(1500, '\0');
  all.resize(static_cast<size_t>(std::snprintf(all.data(), all.size(), "%.1074f", std::abs(x))));
  if (std::isfinite(x)) all.erase(all.size() - 1075, 1);
  return all;
}

// A DOUBLE or FLOAT with `digits` digits after the point, half away from zero, from all of its digits.
double Places(double x, int digits, bool single) {
  if (!std::isfinite(x) || x == 0) return x;
  const auto all = AllDigits(x);
  const auto keep = static_cast<int64_t>(all.size()) - 1074 + digits;
  std::string kept = "0" + (keep > 0 ? all.substr(0, static_cast<size_t>(keep)) : "");
  if (keep >= 0 && static_cast<size_t>(keep) < all.size() && all[static_cast<size_t>(keep)] >= '5') {
    auto last = kept.rbegin();
    for (; *last == '9'; ++last) *last = '0';
    ++*last;
  }
  kept += "e" + std::to_string(-digits);
  return std::copysign(single ? std::strtof(kept.c_str(), nullptr) : std::strtod(kept.c_str(), nullptr), x);
}

// Numbers with 1 to `precision` digits, each about as often.
Int128 Any(std::mt19937_64& random, int precision) {
  return Int128((UInt128{random()} << 64 | random()) % UInt128(Power10(1 + static_cast<int>(random() % static_cast<uint64_t>(precision)))));
}

void Numbers() {
  constexpr size_t count = 1300;
  std::mt19937_64 random(7);
  const std::vector<double> special{0.0, -0.0, NAN, HUGE_VAL, -HUGE_VAL, 5e-324, 1.7976931348623157e308, 0x1p52, 0x1p52 - 0.5, 0x1p52 + 1,
                                    -0x1p52 - 3, 0x1p53, 0.49999999999999994, -0.49999999999999994, 0.5, -0.5, 1.5, -2.5, 2.675, 1.005,
                                    0.285, 1e15 + 0.3, 4503599627370495.5};
  std::vector<double> reals;
  for (size_t i = 0; i < count; ++i) {
    const double whole = static_cast<double>(random() % 10'000'000), sign = random() % 2 ? 1 : -1;
    reals.push_back(i < special.size() ? special[i]
                    : i % 4 == 0       ? sign * whole / 7
                    : i % 4 == 1       ? sign * (2 * whole + 1) / static_cast<double>(2ULL << random() % 11)  // A tie at some place,
                    : i % 4 == 2       ? sign * (whole + 0.5) / static_cast<double>(Power10(static_cast<int>(random() % 7)))  // or near.
                                       : std::bit_cast<double>(random()));
  }
  Rows rows(count);
  rows.Add("x", Type::Float64, [&](size_t r) { return R(reals[r]); });
  rows.Hide("n", "x", [](size_t r) { return r % 5 == 3; });
  rows.Add("f", Type::Float32,
           [&](size_t r) { return R(!std::isfinite(reals[r]) || std::abs(reals[r]) < 3e38 ? static_cast<float>(reals[r]) : 1.25); });
  const std::vector<std::pair<int, int>> decimals{{4, 2}, {9, 2}, {15, 2}, {18, 6}, {18, 18}, {18, 0}, {19, 3}, {25, 6}, {38, 10}};
  std::vector<Case> cases;
  for (const auto& [precision, scale] : decimals) {
    const auto top = Power10(precision) - 1;
    const std::vector<Int128> edges{0, 1, 5, 49, 50, 51, 95, 995, top, top - 1, top / 2};
    const auto name = "d" + std::to_string(precision) + "_" + std::to_string(scale);
    rows.Add("all" + name, Type::Decimal128(precision, scale), [&, scale = scale](size_t r) {
      const auto value = r < edges.size() ? std::min(edges[r], top) : Any(random, precision);
      return N(r % 2 ? -value : value, scale);
    });
    rows.Hide(name, "all" + name, [](size_t r) { return r % 9 == 4; });
    const auto add = [&, precision = precision, scale = scale](const Expr& expression, int digits,
                                                               Int128 (*round)(Int128 quotient, Int128 rest, Int128 unit)) {
      const auto unit = Power10(scale - std::min(scale, digits));
      const int left = std::clamp(digits, 0, scale);
      cases.push_back({expression, [=, &rows](size_t r) {
        const auto value = rows.At(name, r);
        if (!value.kind) return null;
        const auto result = round(value.number / unit, value.number % unit, unit) * unit / Power10(scale - left);
        return result <= -Power10(precision) || result >= Power10(precision) ? fails : N(result, left);
      }, "overflow"});
    };
    const auto x = Col(name);
    add(x.Abs(), scale, [](Int128 q, Int128, Int128) { return q < 0 ? -q : q; });
    add(x.Floor(), 0, [](Int128 q, Int128 rest, Int128) { return q - (rest < 0); });
    add(x.Ceil(), 0, [](Int128 q, Int128 rest, Int128) { return q + (rest > 0); });
    for (const int digits : {scale + 1, scale, scale - 1, scale / 2, 0, -1, -2})
      add(x.Round(digits), digits, [](Int128 q, Int128 rest, Int128 unit) { return q + (2 * rest >= unit) - (2 * rest <= -unit); });
    for (const int digits : {scale - 1, 0, -1}) add(x.Trunc(digits), digits, [](Int128 q, Int128, Int128) { return q; });
  }
  for (const auto* name : {"x", "n", "f"}) {
    const bool single = *name == 'f';
    const auto add = [&](const Expr& expression, const std::function<double(double)>& function) {
      cases.push_back({expression,
                       [=, &rows](size_t r) { const auto value = rows.At(name, r); return value.kind ? R(function(value.real)) : null; }});
    };
    const auto x = Col(name);
    add(x.Floor(), [](double v) { return std::floor(v); }), add(x.Ceil(), [](double v) { return std::ceil(v); });
    add(x.Trunc(), [](double v) { return std::trunc(v); }), add(x.Abs(), [](double v) { return std::abs(v); });
    for (const int digits : single ? std::vector{0, 1, 2, 5, 12, 13, -1, -2} : std::vector{0, 1, 2, 3, 7, 15, 22, 23, 40, -1, -3, -30})
      add(x.Round(digits), [=](double v) { return Places(v, digits, single); });
  }
  // Those that no arithmetic gives exactly, for each kind of number.
  for (const auto* name : {"n", "f", "k", "d15_2", "d38_10"}) {
    const auto add = [&](const Expr& expression, double (*function)(double)) {
      cases.push_back({expression, [=, &rows](size_t r) { const auto v = rows.At(name, r); return v.kind ? R(function(Double(v))) : null; },
                       "", true});
    };
    const auto x = Col(name);
    add(x.Sqrt(), [](double v) { return std::sqrt(v); }), add(x.Ln(), [](double v) { return std::log(v); });
    add(x.Log10(), [](double v) { return std::log10(v); });
    add(x.Atan(), [](double v) { return std::atan(v); }), add(x.Atan2(Lit(2.0)), [](double v) { return std::atan2(v, 2.0); });
    add(x.Exp(), [](double v) { return std::exp(v); }), add(x.Power(Lit(2.0)), [](double v) { return v * v; });
  }
  // An error of the exponent does not count beside a null.
  const auto bad = Lit(int64_t{100}).IntDivide(Col("k").Subtract(Lit(int64_t{3})));
  cases.push_back({Col("n").Power(bad).IsNull(), [](size_t r) { return N(r % 5 == 3); }});
  cases.push_back({bad.Sqrt().IsNull(), [](size_t r) { return r == 3 ? fails : N(0); }, "division"});
  rows.Check(cases);
}

// The months since the year 0 and the days of one.
int64_t Months(int64_t days) { return int64_t{Day(days).year} * 12 + Day(days).month - 1; }
int64_t FirstDay(int64_t months) { return DayOf(static_cast<int>(Floor(months, 12)), static_cast<unsigned>(Rest(months, 12) + 1), 1); }
int64_t FirstOfYear(int64_t days) { return FirstDay(Floor(Months(days), 12) * 12); }
// A shorter month ends on its last day.
int64_t Later(int64_t days, int64_t months) {
  const auto to = Months(days) + months;
  return std::min(FirstDay(to) + Day(days).day, FirstDay(to + 1)) - 1;
}
int64_t Thursday(int64_t days) { return 7 * Floor(days + 3, 7); }  // Of the same week, which begins on a Monday. Day 0 was a Thursday.

// The parts of the time of day in SQL. Milliseconds and microseconds count from the last minute.
void AddClock(std::vector<Case>& cases, const Rows& rows, const std::string& column, int64_t second) {
  struct Part { const char* name; int64_t by, seconds, to; };
  for (const auto& [name, by, seconds, to] : std::vector<Part>{
           {"hour", 1, 3600, 24}, {"minute", 1, 60, 60}, {"second", 1, 1, 60}, {"millisecond", 1000, 1, 60'000},
           {"microsecond", 1'000'000, 1, 60'000'000}})
    cases.push_back({name + ("(" + column + ")"), [=, &rows, by = by, unit = seconds * second, to = to](size_t r) {
      const auto t = rows.At(column, r);
      return t.kind ? N(Int128{Rest(static_cast<int64_t>(t.number), 86400 * second)} * by / unit % to) : null;
    }});
}

void Dates() {
  constexpr size_t count = 1300;
  constexpr int64_t kDay = 86400;
  std::mt19937_64 random(5);
  // Around the ends of a month, a year, a leap year, and of the two centuries with a shorter way. The second half of the
  // rows has blocks with a few dates of other centuries.
  const std::vector<int64_t> edges{DayOf(1900, 1, 1), DayOf(2099, 12, 31), DayOf(1900, 2, 28), DayOf(1900, 3, 1), DayOf(2000, 2, 29),
                                   DayOf(2000, 12, 31), DayOf(2004, 12, 31), DayOf(2021, 1, 3), DayOf(2024, 1, 31), 0, -1,
                                   DayOf(1999, 12, 31)};
  const std::vector<int64_t> outside{DayOf(1899, 12, 31), DayOf(2100, 1, 1), DayOf(2100, 2, 28), DayOf(2100, 12, 31), DayOf(2101, 1, 1),
                                     DayOf(1700, 3, 1), DayOf(2250, 6, 30)};
  struct Kind {
    std::string name;
    Type type;
    int64_t width;  // Ticks of a day.
  };
  const std::vector<Kind> kinds{{"d", Type::Date32, 1}, {"e", Type::Date64(), kDay * 1000}, {"s", Type::Timestamp(TimeUnit::Second), kDay},
                                {"ms", Type::Timestamp(TimeUnit::Milli), kDay * 1000}, {"us", Type::TimestampUs(), kDay * 1'000'000},
                                {"ns", Type::Timestamp(TimeUnit::Nano), kDay * 1'000'000'000}};
  Rows rows(count);
  for (const auto& kind : kinds) {
    rows.Add(kind.name, kind.type, [&](size_t r) {
      const auto days = r < edges.size()                                  ? edges[r]
                        : r > count / 2 && r % 97 < outside.size() ? outside[r % 97]
                                                                          : edges[0] + static_cast<int64_t>(random() % 73049);
      const auto any = static_cast<int64_t>(random() >> 1) % kind.width;
      const auto of_day = kind.type.is_date() || r % 3 == 0 ? 0 : r % 3 == 1 ? kind.width - 1 : any;
      return N(days * kind.width + of_day);
    });
    rows.Hide(kind.name + "n", kind.name, [](size_t r) { return r % 5 == 3; });
  }
  rows.Add("m", Type::Int32, [&](size_t r) { return r % 11 ? N(static_cast<int64_t>(random() % 81) - 40) : null; });

  using Units = std::vector<std::pair<const char*, int64_t>>;
  const Units months{{"year", 12}, {"quarter", 3}, {"month", 1}};
  const Units seconds{{"week", 7 * kDay}, {"day", kDay}, {"hour", 3600}, {"minute", 60}, {"second", 1}};
  std::vector<Case> cases, in_sql;
  for (const auto& [name, type, width] : kinds)
    for (const std::string& column : {name, name + "n"}) {
      const auto x = Col(column);
      // A rule for the days and the ticks since the last one began, or for all ticks and another column.
      const auto on_day = [&, column, width = width](const Expr& expression,
                                                     const std::function<int64_t(int64_t days, int64_t rest)>& value) {
        cases.push_back({expression, [=, &rows](size_t r) {
          const auto ticks = rows.At(column, r);
          const auto t = static_cast<int64_t>(ticks.number);
          return ticks.kind ? N(value(Floor(t, width), Rest(t, width))) : null;
        }});
      };
      const auto with = [&, column](const std::string& other, const Expr& expression,
                                    const std::function<int64_t(int64_t ticks, int64_t other)>& value) {
        cases.push_back({expression, [=, &rows](size_t r) {
          const auto a = rows.At(column, r), b = rows.At(other, r);
          return a.kind && b.kind ? N(value(static_cast<int64_t>(a.number), static_cast<int64_t>(b.number))) : null;
        }});
      };
      on_day(x.Year(), [](int64_t d, int64_t) { return Day(d).year; });
      on_day(x.Quarter(), [](int64_t d, int64_t) { return (Day(d).month + 2) / 3; });
      on_day(x.Month(), [](int64_t d, int64_t) { return Day(d).month; }), on_day(x.Day(), [](int64_t d, int64_t) { return Day(d).day; });
      on_day(x.Week(), [](int64_t d, int64_t) { return (Thursday(d) - FirstOfYear(Thursday(d))) / 7 + 1; });
      on_day(x.DayOfYear(), [](int64_t d, int64_t) { return d - FirstOfYear(d) + 1; });
      on_day(x.DayOfWeek(), [](int64_t d, int64_t) { return Rest(d + 4, 7); });
      on_day(x.IsoDayOfWeek(), [](int64_t d, int64_t) { return Rest(d + 3, 7) + 1; });
      if (!type.is_date()) AddClock(in_sql, rows, column, width / kDay);
      cases.push_back({x.Epoch(), [=, &rows, width = width](size_t r) {
        const auto ticks = rows.At(column, r);
        const auto number = static_cast<double>(ticks.number);
        return !ticks.kind ? null : R(width == 1 ? number * kDay : number / static_cast<double>(width / kDay));
      }});
      for (const auto& [unit, length] : months) {
        const auto later = [width = width](int64_t d, int64_t t, int64_t by) { return Later(d, by) * width + t; };
        on_day(x.DateTrunc(unit),
               [=, width = width, length = length](int64_t d, int64_t) { return FirstDay(Floor(Months(d), length) * length) * width; });
        // The year 2262 is the last one with nanoseconds, and 1677 the first.
        on_day(x.DateAddInterval(unit, Lit(11 / length)),
               [=, length = length](int64_t d, int64_t t) { return later(d, t, 11 / length * length); });
        if (name != "ns" && length == 1)
          on_day(x.DateAddInterval(unit, Lit(int64_t{2399})), [=](int64_t d, int64_t t) { return later(d, t, 2399); });
        with("m", x.DateAddInterval(unit, Col("m").Modulo(Lit(int64_t{7}))),
             [=, width = width, length = length](int64_t t, int64_t m) { return later(Floor(t, width), Rest(t, width), m % 7 * length); });
      }
      // Some begin before 1900, and one can be longer than the two centuries with a shorter way. They count from the year 2000.
      for (const int64_t bucket : {2, 5, 24, 1199, 2400, 2401})
        if (name != "e" && (name != "ns" || bucket < 1000))
          in_sql.push_back({"time_bucket('" + std::to_string(bucket) + " months', " + column + ")", [=, &rows, width = width](size_t r) {
            const auto t = rows.At(column, r);
            const auto month = Months(Floor(static_cast<int64_t>(t.number), width)) - 24000;
            return t.kind ? N(FirstDay(Floor(month, bucket) * bucket + 24000) * width) : null;
          }});
      for (const auto& [unit, length] : seconds) {
        // The time of day makes a timestamp of a date.
        const int64_t result = type.is_date() && length < kDay ? kDay * 1'000'000 : width;
        with("m", x.DateAddInterval(unit, Col("m")), [=, width = width, length = length](int64_t t, int64_t m) {
          return static_cast<int64_t>(Int128{t} * result / width + Int128{m} * length * result / kDay);
        });
      }
      for (const auto& [other, _, b] : kinds) {
        const auto diff = [&, a = width, b = b](const char* unit,
                                                const std::function<int64_t(int64_t days, int64_t rest, int64_t width)>& since,
                                                int64_t by = 1) {
          with(other + "n", x.DateDiff(unit, Col(other + "n")),
               [=](int64_t t, int64_t u) { return (since(Floor(t, a), Rest(t, a), a) - since(Floor(u, b), Rest(u, b), b)) / by; });
        };
        const auto days = [](int64_t d, int64_t, int64_t) { return d; };
        for (const auto& [unit, length] : months)
          diff(unit, [length = length](int64_t d, int64_t, int64_t) { return Floor(Months(d), length); });
        diff("day", days), diff("week", days, 7);  // Whole weeks between the days, not the starts of weeks.
        for (const auto& [unit, units] : Units{{"hour", 24}, {"second", kDay}, {"microsecond", kDay * 1'000'000}})
          diff(unit, [units = units](int64_t d, int64_t t, int64_t w) { return d * units + static_cast<int64_t>(Int128{t} * units / w); });
      }
    }
  in_sql.push_back({"e::DATE", [&](size_t r) { return N(Floor(static_cast<int64_t>(rows.At("e", r).number), kDay * 1000)); }});
  rows.Check(cases), rows.Check(in_sql);

  // A date for "no end" and a number without meaning under a null, in blocks of recent dates.
  Rows distant(600);
  distant.Add("all", Type::Date32, [&](size_t r) {
    for (const size_t at : {0, 31, 32, 255, 300, 301, 599}) if (r == at) return N(r % 2 ? DayOf(9999, 12, 31) : DayOf(1, 1, 1));
    return N(r % 100 == 50 ? INT32_MAX : DayOf(2020, 1, 31) + static_cast<int64_t>(r));
  });
  distant.Hide("d", "all", [](size_t r) { return r % 100 == 50; });
  const auto of = [&](const std::function<Value(int64_t days)>& value) {
    return [&distant, value](size_t r) { const auto d = distant.At("d", r); return d.kind ? value(static_cast<int64_t>(d.number)) : null; };
  };
  const auto text = of([](int64_t v) { return T(DateText(v)); });
  const auto d = Col("d");
  distant.Check({{d.Year(), of([](int64_t v) { return N(Day(v).year); })},
             {d.DayOfYear(), of([](int64_t v) { return N(v - FirstOfYear(v) + 1); })},
             {d.DateAddInterval("month", Lit(int64_t{-1})), of([](int64_t v) { return N(Later(v, -1)); })},
             {d.DateTrunc("month"), of([](int64_t v) { return N(FirstDay(Months(v))); })}, {d.Cast(Type::Utf8), text},
             {d.DateDiff("month", Lit(sys_days{std::chrono::days{DayOf(2020, 1, 1)}})),
              of([](int64_t v) { return N(Months(v) - 24240); })}});
  distant.Check({{"strftime('%Y-%m-%d', d::TIMESTAMP)", text},
                 {"last_day(d)", of([](int64_t v) { return N(FirstDay(Months(v) + 1) - 1); })},
             {"strftime(d, '%d.%m.%Y')", of([](int64_t v) { return T(Print("%02d.%02d.%04d", Day(v).day, Day(v).month, Day(v).year)); })}});

  // Only the rows that count can fail, also with a value under a null.
  for (const auto& [type, large, width] : std::vector<std::tuple<Type, int64_t, int64_t>>{
           {Type::Date32, INT32_MAX - 4, 1}, {Type::Date64(), 106751991167 * kDay * 1000, kDay * 1000},
           {Type::TimestampUs(), INT64_MAX - 4, kDay * 1'000'000},
           {Type::Timestamp(TimeUnit::Nano), INT64_MAX - 4, kDay * 1'000'000'000}}) {
    if (kFromParquet && type == Type::Date64()) continue;  // The largest ones are none of a file.
    Rows ends(400);
    const int64_t step = type.is_date() ? width : 1;
    ends.Add("x", type, [&, large = large](size_t r) { return N(r % 4 == 2 ? large : static_cast<int64_t>(r % 4) * step); });
    ends.Hide("n", "x", [](size_t r) { return r % 4 == 2; });
    std::vector<Case> late;
    for (const auto& [unit, by] : Units{{"year", 240}, {"quarter", 60}, {"month", 20}, {"week", 140}, {"day", 20}}) {
      const bool days = *unit == 'w' || *unit == 'd';
      const auto value = [&, days, by = by, width = width](size_t r) {
        const auto t = static_cast<int64_t>(ends.At("x", r).number), day = Floor(t, width);
        return r % 4 == 2 ? fails : N((days ? day + by : Later(day, by)) * width + Rest(t, width));
      };
      late.push_back({Col("x").DateAddInterval(unit, Lit(int64_t{20})), value, "overflow"});
      late.push_back({Col("n").DateAddInterval(unit, Lit(int64_t{20})), [=](size_t r) { return NullIfFails(value(r)); }});
    }
    late.push_back({Col("x").DateAddInterval("month", Lit(int64_t{1} << 62)), [](size_t) { return fails; }, "overflow"});
    ends.Check(late);
  }

  Rows times(count);
  cases.clear(), in_sql.clear();
  for (const auto& [name, unit, second] : std::vector<std::tuple<const char*, TimeUnit, int64_t>>{
           {"s", TimeUnit::Second, 1}, {"ms", TimeUnit::Milli, 1000}, {"us", TimeUnit::Micro, 1'000'000},
           {"ns", TimeUnit::Nano, 1'000'000'000}}) {
    times.Add(name, Type::Time(unit), [&, second = second](size_t r) {
      const int64_t of_day[]{0, 1, 59, 60, 3599, 3600, 43200, 86399};  // The first and the last tick of these seconds.
      const auto any = static_cast<int64_t>(random() >> 1) % (kDay * second);
      return r % 5 == 3 ? null : N(r < 16 ? (of_day[r / 2] + r % 2) * second - r % 2 : any);
    });
    AddClock(in_sql, times, name, second);
  }
  const auto diff = [&](const char* unit, int64_t a, int64_t b) {
    cases.push_back({Col("s").DateDiff(unit, Col("ns")), [=, &times](size_t r) {
      return r % 5 == 3 ? null : N(times.At("s", r).number * a / 3600 - times.At("ns", r).number / b);
    }});
  };
  diff("hour", 1, 3'600'000'000'000), diff("minute", 60, 60'000'000'000), diff("second", 3600, 1'000'000'000),
      diff("microsecond", 3'600'000'000, 1000);
  times.Check(cases), times.Check(in_sql);
}

void Ranges() {
  const auto numbers = [](std::initializer_list<Int128> values) {
    std::vector<Value> out;
    for (const auto value : values) out.push_back(N(value));
    return out;
  };
  // Five values of each type in ascending order.
  const std::vector<std::pair<Type, std::vector<Value>>> kinds{
      {Type::Int8, numbers({-128, -1, 0, 5, 127})}, {Type::Int32, numbers({INT32_MIN, -1, 0, 5, INT32_MAX})},
      {Type::Int64, numbers({INT64_MIN, -1, 0, 5, INT64_MAX})}, {Type::UInt32, numbers({0, 1, 5, 1LL << 31, UINT32_MAX})},
      {Type::UInt64, numbers({0, 1, 5, Int128{1} << 63, UINT64_MAX})}, {Type::Float32, {R(-HUGE_VAL), R(-0.5), R(0), R(HUGE_VAL), R(NAN)}},
      {Type::Float64, {R(-HUGE_VAL), R(-0.5), R(0), R(HUGE_VAL), R(NAN)}},
      {Type::Decimal128(12, 2), numbers({-999999999999, -1, 0, 1, 500})},
      {Type::Decimal128(38, 2), numbers({-Power10(37), -1, 0, 1, Power10(37)})}, {Type::Date32, numbers({-400, 0, 1, 2, 400})},
      {Type::TimestampUs(), numbers({-10'000'000'000'000, -1, 0, 1, 10'000'000'000'000})},
      {Type::Time(TimeUnit::Micro), numbers({0, 1, 5, 12, 86'340'000'000})}, {Type::Utf8, {T(""), T("a"), T("ab"), T("b"), T("\xc3\xa9")}}};
  constexpr size_t count = 641;
  for (const auto& [type, values] : kinds)
    for (const size_t places : {5, 6}) {  // The sixth one is a null.
      Rows rows(count);
      size_t step = 1;
      for (const auto* side : {"x", "low", "high"}) {
        rows.Add(side, type,
                 [&, values = values](size_t r) { const auto place = r / step % places; return place < 5 ? values[place] : null; });
        step *= places;
      }
      const auto inside = Between(rows["x"], rows["low"], rows["high"]);
      rows.Check({inside, !inside}), rows.CheckWhere(inside), rows.CheckWhere(!inside);
    }
  // The operands of one BETWEEN need not have the same width or scale.
  const std::vector<Type> several{Type::Int8, Type::Int64, Type::Int32, Type::Decimal128(9, 2), Type::Decimal128(12, 4), Type::Float64};
  const int64_t three[]{-3, 0, 100};
  Rows rows(270);
  size_t step = 1;
  for (const std::string side : {"x", "low", "high"}) {
    for (size_t i = 0; i < several.size(); ++i) {
      const int scale = several[i].id() == TypeId::Decimal128 ? several[i].scale() : 0;
      rows.Add(side + std::to_string(i), several[i], [&, i, scale](size_t r) {
        const auto value = three[r / step % 3];
        return several[i].is_floating() ? R(static_cast<double>(value)) : N(value * Power10(scale), scale);
      });
    }
    step *= 3;
  }
  std::vector<Case> cases;
  for (const std::string x : {"x0", "x1", "x2", "x3", "x4", "x5"})
    for (const std::string low : {"low0", "low1", "low2", "low3", "low4", "low5"})
      for (const std::string high : {"high0", "high1", "high2", "high3", "high4", "high5"})
        cases.push_back(Between(rows[x], rows[low], rows[high]));
  rows.Check(cases);
}

// Days between dates, and dates plus days.
void DaysBetween() {
  constexpr size_t count = 1100;
  std::mt19937_64 random(3);
  Rows rows(count);
  const auto add = [&](const char* name, const Type& type, const Range& range) {
    const Int128 edges[]{range.least, range.least + 1, -1, 0, 1, range.most, UINT32_MAX, Int128{UINT32_MAX} + 1, -Int128{UINT32_MAX},
                         -Int128{UINT32_MAX} - 1};
    const size_t known = range.bits == 64 ? 10 : 6;
    rows.Add(name, type, [&, known](size_t r) {
      return r < 100 ? N(edges[(*name == 'a' ? r : r / 10) % known]) : r % 3 ? N(Int128(random() % 40'000) - 20'000) : range.Wrap(random());
    });
  };
  const Range range(Type::Int32);
  add("a", Type::Date32, range), add("b", Type::Date32, range), add("i", Type::Int32, range), add("l", Type::Int64, Range(Type::Int64));
  // Far numbers lie under the nulls of n, so that a sum there is no date.
  rows.Add("far", Type::Int64, [](size_t r) { return N(r % 3 == 0 ? 5 : r % 2 ? INT64_MIN : INT64_MAX); });
  rows.Hide("n", "far", [](size_t r) { return r % 3 != 0; });
  rows.Add("c", Type::Date32, [](size_t r) { return N(static_cast<Int128>(r)); });
  const Case a = rows["a"], b = rows["b"], c = rows["c"], n = rows["n"];
  const auto plus = [&](const char* name) {
    return [&, name](size_t r) { return range.Fits(rows.At("a", r).number + rows.At(name, r).number); };
  };
  rows.Check({{Col("a").DateDiffDays(Col("b")), (a - b).value}, {Col("a").DateAddDays(Col("i")), plus("i"), "overflow"},
              {Col("a").DateAddDays(Col("l")), plus("l"), "overflow"}});
  rows.Check({c + n + 1, c + n - OnDay(-1), OnDay(1) - (c + n), Coalesce({c + n, c}) + 1, n + c, c - n, Case("NULL::DATE", null) + n,
              Case("NULL::DATE", null) - c, c + Case("NULL::BIGINT", null), OnDay(10) - c, c + 7 - OnDay(1), Case("c::DATE64", c.value) - b,
              When({{rows["k"] < 0, c + 3'000'000'000}}, c),
              {"DATE '9999-12-31' + (k + 2144550000)",
               [&](size_t r) { return range.Fits(Int128{2932896} + 2144550000 + static_cast<Int128>(r)); }, "overflow"}});
}

// DOUBLE and FLOAT, bit for bit. Which bits a NaN has is left open.
void Reals() {
  constexpr size_t count = 1800;
  std::mt19937_64 random(11);
  const std::vector<double> special{0.0, -0.0, HUGE_VAL, -HUGE_VAL, NAN, 1.0, -1.0, 0.5, -0.5, 1.5, 2.5, -2.5, 1e-310, 5e-324, 1.7e308,
                                    -1.7e308, 3e38, 1e-45, 0x1p31, -0x1p31, 0x1p31 - 1, 0x1p63, -0x1p63, 0x1p53 + 2, 0.1, 1e16, -1e-45,
                                    127.5, 126.5, -128.5, -128.51, -0.6, 0x1p32, 0x1p32 - 1, 0x1p63 - 1024, -0x1p63 - 2048,
                                    // The last one that becomes the largest FLOAT, and the first one that is too large.
                                    0x1.fffffeffffffffp127, -0x1.fffffeffffffffp127, 0x1.ffffffp127, -0x1.ffffffp127};
  const auto less = [](double x, double y) { return x < y || (std::isnan(y) && !std::isnan(x)); };
  for (const auto& type : {Type::Float64, Type::Float32}) {
    const bool single = type == Type::Float32;
    // A sum, product or quotient of two FLOAT rounds the same by way of DOUBLE.
    const auto narrow = [single](double x) { return single ? static_cast<double>(static_cast<float>(x)) : x; };
    Rows rows(count);
    for (const auto* name : {"a", "b"})
      rows.Add(name, type, [&](size_t r) {  // Each two of the special values, and then others.
        const auto at = (*name == 'a' ? r : r / special.size()) % special.size();
        return R(narrow(r < special.size() * special.size() ? special[at]
                        : r % 2                             ? static_cast<double>(random() % 41) / 2 - 10
                                                            : static_cast<double>(random() % 20'000'000'000) / 7 - 1e9));
      });
    rows.Hide("n", "a", [](size_t r) { return r % 3 == 1; });
    const auto a = [&](size_t r) { return rows.At("a", r).real; };
    const auto b = [&](size_t r) { return rows.At("b", r).real; };
    const auto x = Col("a"), y = Col("b");
    std::vector<Case> cases;
    // Also with nulls on the left side, beside which a division by zero does not fail.
    for (const std::string left : {"a", "n"}) {
      const auto add = [&](const Expr& expression, const std::function<Value(double, double)>& value, const char* error = "") {
        cases.push_back({expression, [=, &rows](size_t r) { const auto v = rows.At(left, r); return v.kind ? value(v.real, b(r)) : null; },
                         error});
      };
      const auto real = [&](const Expr& expression, const std::function<double(double, double)>& value) {
        add(expression, [=](double u, double v) { return R(narrow(value(u, v))); });
      };
      const auto whole = [&](const Expr& expression, const std::function<int(double, double)>& value) {
        add(expression, [=](double u, double v) { return N(value(u, v)); });
      };
      const auto z = Col(left);
      real(z.Add(y), [](double u, double v) { return u + v; }), real(z.Subtract(y), [](double u, double v) { return u - v; });
      real(z.Multiply(y), [](double u, double v) { return u * v; }), real(z.Divide(y), [](double u, double v) { return u / v; });
      real(z.Modulo(y), [](double u, double v) { return std::fmod(u, v); });
      real(z.Negate(), [](double u, double) { return -u; }), real(z.Abs(), [](double u, double) { return std::abs(u); });
      add(z.IntDivide(y), [=](double u, double v) { return v == 0 ? fails : R(narrow(u / v)); }, "division");
      whole(z.Less(y), less), whole(z.LessEqual(y), [=](double u, double v) { return !less(v, u); });
      whole(z.Equal(y), [=](double u, double v) { return !less(u, v) && !less(v, u); });
      whole(z.NotEqual(y), [=](double u, double v) { return less(u, v) || less(v, u); });
      whole(z.Sign(), [](double u, double) { return (u > 0) - (u < 0); });
    }
    // To the nearest whole number, and halves to an even one, or without the digits behind the point.
    for (const auto& to : integers)
      for (const auto rounding : {Rounding::Nearest, Rounding::Truncate}) {
        const auto cast = [range = Range(to), rounding](double x) {
          if (!std::isfinite(x) || std::abs(x) >= 0x1p100) return fails;
          return range.Fits(static_cast<Int128>(rounding == Rounding::Nearest ? std::nearbyint(x) : x));
        };
        for (const std::string column : {"a", "n"}) {
          const Rule value = [=, &rows](size_t r) { const auto v = rows.At(column, r); return v.kind ? cast(v.real) : null; };
          cases.push_back({Col(column).Cast(to, rounding), value, "overflow"});
          cases.push_back({Col(column).TryCast(to, rounding), [value](size_t r) { return NullIfFails(value(r)); }});
        }
      }
    // The first DOUBLE that is too large for a FLOAT is half a step above the largest one.
    const auto to_float = [=](double x) {
      return std::isfinite(x) && std::abs(x) >= 0x1.ffffffp127 ? fails : R(static_cast<double>(static_cast<float>(x)));
    };
    for (const std::string column : {"a", "n"}) {
      const Rule value = [=, &rows](size_t r) { const auto v = rows.At(column, r); return v.kind ? to_float(v.real) : null; };
      cases.push_back({Col(column).Cast(Type::Float32), value, "overflow"});
      cases.push_back({Col(column).TryCast(Type::Float32), [value](size_t r) { return NullIfFails(value(r)); }});
    }
    cases.push_back({x.Cast(Type::Float64), [=](size_t r) { return R(a(r)); }});
    rows.Check(cases);
    // SQL rounds to the nearest whole number, and halves to an even one.
    const auto even = [=](const Type& to, size_t r) {
      return std::isfinite(a(r)) && std::abs(a(r)) < 0x1p100 ? Range(to).Fits(static_cast<Int128>(std::nearbyint(a(r)))) : fails;
    };
    rows.Check({{"CAST(a AS BIGINT)", [=](size_t r) { return even(Type::Int64, r); }, "overflow"},
                {"CAST(a AS TINYINT)", [=](size_t r) { return even(Type::Int8, r); }, "overflow"},
                {"TRY_CAST(a AS UTINYINT)", [=](size_t r) { return NullIfFails(even(Type::UInt8, r)); }}});
  }
  // By way of DOUBLE, the last one would become the FLOAT below. With one rounding for two operations, a * a - b would not be 0.
  Rows rows(700);
  const int64_t wide[]{0, -1, (1 << 24) + 1, (1LL << 53) + 1, -(1LL << 53) - 1, INT64_MAX, INT64_MIN, (1LL << 62) + (1LL << 38) + 1};
  constexpr double a = 1 + 0x1p-27;
  rows.Add("i", Type::Int64, [&](size_t r) { return N(wide[r % 8]); });
  rows.Add("a", Type::Float64, [&](size_t) { return R(a); });
  rows.Add("b", Type::Float64, [&](size_t) { return R(a * a); });
  // With and without a sign, and with other bits, as a sum of two NaN can have.
  for (const auto& [type, f] : {std::pair(Type::Float64, ""), {Type::Float32, "f"}}) {
    for (const std::string name : {"x", "y"})
      rows.Add(name + f, type, [&](size_t r) {
        return R(std::bit_cast<double>((0x7ff8ULL << 48) | uint64_t{(r + (name == "y")) % 2} << 63 | uint64_t{r / 2 % 2} << 29));
      });
    rows.Add(std::string("z") + f, type, [](size_t) { return R(-0.0); });
  }
  std::vector<Case> cases{{"i::DOUBLE", [&](size_t r) { return R(static_cast<double>(wide[r % 8])); }},
                          {"i::FLOAT", [&](size_t r) { return R(static_cast<double>(static_cast<float>(wide[r % 8]))); }},
                          {"z::VARCHAR", T("-0.0")}, {"zf::VARCHAR", T("-0.0")}};
  for (const auto* zero : {"a * a - b", "b - a * a", "a * a + -b"}) cases.push_back({zero, R(0)});
  for (const std::string nan : {"x", "-x", "x + y", "x * y", "x - z", "z / z", "xf", "-xf", "xf + yf", "zf / zf"})
    cases.push_back({"(" + nan + ")::VARCHAR", T("nan")});
  rows.Check(cases);
  CHECK(Values(rows.Query("SELECT count(DISTINCT x + y) FROM t")) == std::vector<Cell>{1});
}

// Sums read a computed value in another way than a column. A row that fails counts only if the sum takes it.
void Totals() {
  std::mt19937_64 random(9);
  Rows rows(3000);
  const double sizes[]{1e16, 1.0, -1e16, 0.1, 3e-5};
  rows.Add("all", Type::Float64, [&](size_t) { return R(sizes[random() % 5] * static_cast<double>(random() % 9 + 1)); });
  rows.Hide("x", "all", [&](size_t) { return random() % 5 == 0; });
  rows.Add("y", Type::Float64, [&](size_t r) { const auto x = rows.At("x", r); return x.kind ? R(x.real * 1.5) : null; });
  rows.Add("half", Type::Float64, [](size_t) { return R(1.5); });
  rows.Add("d", Type::Int64, [](size_t r) { return N(static_cast<Int128>(r % 10)); });
  rows.Add("tiny", Type::Int8, [](size_t r) { return N(static_cast<Int128>(r % 7) - 3); });
  rows.Add("s", Type::Utf8, [](size_t r) { return r % 7 == 3 ? null : T(r % 10 ? std::to_string(r % 10) : "none"); });
  for (const bool filter : {false, true}) {
    // Row by row, as another order would round differently.
    double sum = 0, least = HUGE_VAL, most = -HUGE_VAL;
    int64_t count = 0, quotients = 0, chosen = 0, texts = 0, threes = 0, taken = 0;
    for (size_t r = 0; r < 3000; ++r) {
      if (filter && r % 3 == 1) continue;
      if (const auto y = rows.At("y", r); y.kind) sum += y.real, least = std::min(least, y.real), most = std::max(most, y.real), ++count;
      if (r % 10) quotients += 100 / static_cast<int64_t>(r % 10);
      if (r % 10 > 4) chosen += static_cast<int64_t>(r % 7) - 3;
      ++taken, threes += r % 10 == 3;
      if (r % 10 && r % 7 != 3) texts += static_cast<int64_t>(r % 10);
    }
    const std::string where = filter ? " FROM t WHERE k % 3 <> 1" : " FROM t";
    const auto bits = [](double value) { return Cell{std::bit_cast<int64_t>(value)}; };
    for (const std::string value : {"x * half", "y"}) {
      std::string sql = "SELECT 0";
      for (const std::string total : {"sum", "avg", "min", "max", "count"}) sql += ", " + total + "(" + value + ")";
      const auto table = rows.Query(sql + where);
      const Cell want[]{bits(sum), bits(sum / static_cast<double>(count)), bits(least), bits(most), count};
      for (size_t c = 0; c < 5; ++c) CHECK(Values(table, c + 1) == std::vector<Cell>{want[c]});
    }
    for (const auto& [sql, want] : std::vector<std::pair<std::string, int64_t>>{
             {"CASE WHEN d <> 0 THEN 100 // d ELSE 0 END", quotients}, {"CASE d WHEN 0 THEN 0 ELSE 100 // d END", quotients},
             {"CASE WHEN d > 4 THEN tiny ELSE 0 END", chosen}, {"CASE WHEN s <> 'none' THEN CAST(s AS INTEGER) END", texts}})
      CHECK(Values(rows.Query("SELECT sum(" + sql + ")::BIGINT" + where)) == std::vector<Cell>{want});
    CHECK(Values(rows.Query("SELECT (sum(100 // d) FILTER (WHERE d > 0))::BIGINT" + where)) == std::vector<Cell>{quotients});
    CHECK(Values(rows.Query("SELECT count(nullif(d, 3))" + where)) == std::vector<Cell>{taken - threes});
    CHECK(Values(rows.Query("SELECT count(CASE WHEN d = 3 THEN CAST(s AS INTEGER) ELSE 1 END)" + where + (filter ? " AND" : " WHERE")
                            + " k < 7"))
          == std::vector<Cell>{filter ? 4 : 6});
    for (const auto* sql : {"100 // d", "CASE WHEN d < 5 THEN 100 // d ELSE 0 END", "CAST(s AS INTEGER)"}) {
      bool failed = false;
      try { (void)rows.Query("SELECT sum(" + std::string(sql) + ")" + where); }
      catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
      CHECK(failed);
    }
  }
}

// The nearest DOUBLE to a fraction, from more digits than can matter.
double Nearest(Int128 above, Int128 below) {
  auto rest = above < 0 ? -above : above;
  std::string digits = Digits(rest / below) + ".";
  rest %= below;
  for (int i = 0; i < 400 && rest; ++i) rest *= 10, digits += static_cast<char>('0' + static_cast<int>(rest / below)), rest %= below;
  return std::copysign(std::strtod((digits + (rest ? "1" : "")).c_str(), nullptr), above < 0 ? -1.0 : 1.0);
}

// Decimals become the nearest DOUBLE, also in an average, and a DOUBLE becomes the decimal that its own digits give.
void Conversions() {
  constexpr size_t count = 1400;
  std::mt19937_64 random(13);
  const auto any = [&](int precision) { return Any(random, precision) * (random() % 2 ? 1 : -1); };
  using Decimals = std::vector<std::pair<int, int>>;
  for (const auto& [precision, scale] : Decimals{{9, 2}, {15, 15}, {16, 0}, {17, 1}, {18, 2}, {18, 18}, {25, 23}, {38, 0}, {38, 2},
                                                 {38, 20}, {38, 38}}) {
    const auto type = Type::Decimal128(precision, scale);
    Rows rows(count);
    rows.Add("x", type, [&, precision = precision, scale = scale](size_t r) {
      // Every second one is at or next to the middle between two DOUBLEs. There one unit decides, however many digits come before it.
      const bool middle = r % 2 && scale <= 20 && precision >= 16 + scale;
      if (!middle) return N(any(precision), scale);
      const auto halfway = Int128((random() >> 11 | 1ULL << 52) * 2 + 1) * Power10(scale) % Power10(precision);
      return N(halfway + static_cast<int>(random() % 3) - 1, scale);
    });
    rows.Add("y", type, [&, precision = precision, scale = scale](size_t) { return N(std::max<Int128>(1, any(precision)), scale); });
    const auto real = [&](const char* name) {
      return [&rows, name](size_t r) { const auto v = rows.At(name, r); return std::strtod(Decimal(v.number, v.scale).c_str(), nullptr); };
    };
    const auto x = real("x"), y = real("y");
    rows.Add("f", Type::Float64, [&](size_t r) { return R(x(r)); });
    rows.Check({{"x::DOUBLE", [=](size_t r) { return R(x(r)); }}, {"x = f", N(1)},
                {"abs(x)::DOUBLE", [=](size_t r) { return R(std::abs(x(r))); }},
                {"x / y", [=](size_t r) { return R(x(r) / y(r)); }}, {"x * 2.5::DOUBLE", [=](size_t r) { return R(x(r) * 2.5); }},
                {"sqrt(y)", [=](size_t r) { return R(std::sqrt(y(r))); }, "", true}});
    if (precision > 37) continue;  // Their sums need more digits.
    for (const size_t size : {1, 2, 3, 7, 1400}) {
      std::vector<Cell> means, all;
      for (size_t from = 0; from < count; from += size) {
        Int128 sum = 0;
        const auto end = std::min(from + size, count);
        for (size_t r = from; r < end; ++r) sum += rows.At("x", r).number;
        means.push_back(std::bit_cast<int64_t>(Nearest(sum, Power10(scale) * Int128(end - from))));
        all.insert(all.end(), end - from, means.back());
      }
      const auto group = "k // " + std::to_string(size);
      CHECK(Values(rows.Query("SELECT avg(x) FROM t GROUP BY " + group + " ORDER BY " + group)) == means);
      CHECK(Values(rows.Query("SELECT avg(x) OVER (PARTITION BY " + group + ") FROM t ORDER BY k")) == all);
    }
  }
  std::vector<Case> literals;
  for (const std::string text : {"0.9999999999999999", "9007199254740990.00000000", "9007199254740993.0", "9007199254740993",
                                 "-9007199254740995.00", "0.12345678901234567890", "1.00000000000000000000000",
                                 "9999999999999999999999999999999999999.9", "0.00000000000000000000000000000000000001", "0.3", "0"})
    literals.push_back({"CAST(" + text + " AS DOUBLE)", R(std::strtod(text.c_str(), nullptr))});
  Rows(3).Check(literals);

  for (const bool single : {false, true}) {
    // Numbers with few and with many bits, of all sizes, and halves of a unit at every scale.
    const auto uniform = [&] { return static_cast<double>(random() >> 11) * 0x1p-53; };
    std::vector<double> numbers{0.5, 0.75, 0.1, 0.29, 0.015, 2.675, 1.005, 0.125, 99.995, 26449232821398.973, 4263782314.9449997,
                                30258140.316671498, 0x1p52 - 0.5, 0x1p52 + 1, 0x1p53 + 2, 5e-324, 1e-39, 1e38, 9.999999999999998e37,
                                1.7e308, NAN, HUGE_VAL, 0};
    for (int size = -38; size < 39; ++size)
      for (int i = 0; i < 3; ++i) {
        numbers.push_back(uniform() * std::pow(10, size));
        numbers.push_back((static_cast<double>(random() % (1 << 20)) + 0.5) / std::pow(10, std::abs(size) / 2));
      }
    Rows rows(2 * numbers.size());
    rows.Add("x", single ? Type::Float32 : Type::Float64, [&](size_t r) {
      const auto x = r % 2 ? -numbers[r / 2] : numbers[r / 2];
      return R(single ? static_cast<double>(static_cast<float>(x)) : x);
    });
    std::vector<std::string> exact;
    for (size_t r = 0; r < 2 * numbers.size(); ++r) exact.push_back(AllDigits(rows.At("x", r).real));
    std::vector<Case> cases, in_sql;
    for (const int precision : {9, 18, 38})
      for (int scale = 0; scale <= precision; ++scale) {
        const auto value = [&rows, &exact, precision, scale](size_t r, bool rounds) {
          const auto x = rows.At("x", r).real;
          const auto& all = exact[r];
          const auto point = all.size() - std::min<size_t>(all.size(), 1074);
          if (!std::isfinite(x) || point > 39) return fails;
          // The DOUBLE 1e38 is a little less than 10^38. Rounded, it still does not fit DECIMAL(38, 0), as in DuckDB.
          if (rounds && std::abs(x) >= static_cast<double>(Power10(precision - scale))) return fails;
          Int128 digits = 0;
          for (size_t i = 0; i < point + static_cast<size_t>(scale); ++i) {
            if (digits >= Power10(37)) return fails;
            digits = 10 * digits + (all[i] - '0');
          }
          // As in DuckDB, a number that was written as a half with up to 15 digits is one if it is still a half times the power
          // of ten. So 2.675 becomes 2.68, but 1.005 becomes 1.00. A DOUBLE holds the powers up to 10^22.
          const double units = std::abs(x) * static_cast<double>(Power10(scale));
          const bool half = scale <= 22 && digits < Power10(14) && units - std::floor(units) == 0.5 &&
                            std::strtod(Decimal(10 * digits + 5, scale + 1).c_str(), nullptr) == std::abs(x);
          if (rounds) digits += half || all[point + static_cast<size_t>(scale)] >= '5';
          return digits >= Power10(precision) ? fails : N(x < 0 ? -digits : digits, scale);
        };
        const auto cast = "CAST(x AS DECIMAL(" + std::to_string(precision) + ", " + std::to_string(scale) + "))";
        const auto type = Type::Decimal128(precision, scale);
        cases.push_back({Col("x").TryCast(type), [=](size_t r) { return NullIfFails(value(r, true)); }});
        cases.push_back({Col("x").TryCast(type, Rounding::Truncate), [=](size_t r) { return NullIfFails(value(r, false)); }});
        in_sql.push_back({"TRY_" + cast, [=](size_t r) { return NullIfFails(value(r, true)); }});
        if (scale == 2) in_sql.push_back({cast, [=](size_t r) { return value(r, true); }, "overflow"});
      }
    rows.Check(cases, 0), rows.Check(in_sql, 4);
  }
}

// Numbers, dates and times as text. The C library writes the parts of a date, too.
void Texts() {
  constexpr size_t count = 1300;
  constexpr int64_t kSecond = 1'000'000'000, kDay = 86400 * kSecond;
  std::mt19937_64 random(11);
  Rows rows(count);
  std::vector<Case> cases;
  const auto add = [&](const std::string& name, const Type& type, const Rule& value, const std::function<std::string(Int128)>& text) {
    rows.Add("all" + name, type, value);
    rows.Hide(name, "all" + name, [](size_t r) { return r % 7 == 3; });
    for (const auto& column : {name, "all" + name})
      cases.push_back({column + "::VARCHAR",
                       [&rows, column, text](size_t r) { const auto v = rows.At(column, r); return v.kind ? T(text(v.number)) : null; }});
  };
  for (const auto& type : integers) {  // The ends of the type, and the numbers next to a power of ten.
    const Range range(type);
    add("i" + std::to_string(&type - integers.data()), type, [&](size_t r) {
      const auto value = r % 2 ? Power10(static_cast<int>(r / 6 % 20)) + static_cast<int>(r % 3) - 1 : Any(random, 19);
      return N(r == 0 ? range.least : r == 2 ? range.most : std::clamp(r % 5 ? value : -value, range.least, range.most));
    }, Digits);
  }
  for (const auto& [precision, scale] : std::vector<std::pair<int, int>>{
           {4, 2}, {9, 0}, {9, 9}, {15, 2}, {18, 9}, {18, 18}, {19, 1}, {25, 6}, {38, 0}, {38, 10}, {38, 38}})
    add("d" + std::to_string(precision) + "_" + std::to_string(scale), Type::Decimal128(precision, scale),
        [&, precision = precision, scale = scale](size_t r) {
      const auto top = Power10(precision) - 1, one = std::min(top, Power10(scale));
      const auto value = r == 0 ? top : r < 3 ? Int128(r - 1) : r == 3 ? one : Any(random, precision);
      return N(r % 2 ? -value : value, scale);
    }, [scale = scale](Int128 v) { return Decimal(v, scale); });
  add("b", Type::Boolean, [](size_t r) { return N(r % 3 == 1); }, [](Int128 v) { return std::string(v ? "true" : "false"); });

  const auto split = [](Int128 nanos) {  // Into days and the rest of the last one.
    const auto rest = static_cast<int64_t>((nanos % kDay + kDay) % kDay);
    return std::pair(static_cast<int64_t>((nanos - rest) / kDay), rest);
  };
  const auto clock = [](int64_t rest) {  // Without the zeros at the end of a fraction.
    const auto second = static_cast<int>(rest / kSecond);
    const auto whole = Print("%02d:%02d:%02d.", second / 3600, second / 60 % 60, second % 60);
    const auto text = whole + Digits(kSecond + rest % kSecond).substr(1);
    return text.substr(0, rest % kSecond ? text.find_last_not_of('0') + 1 : 8);
  };
  struct Kind {
    const char* name;
    Type type;
    int64_t tick;  // In nanoseconds.
  };
  for (const auto& [name, type, tick] : std::vector<Kind>{
           {"d", Type::Date32, kDay}, {"e", Type::Date64(), kDay / 86'400'000}, {"s", Type::Timestamp(TimeUnit::Second), kSecond},
           {"ms", Type::Timestamp(TimeUnit::Milli), 1'000'000}, {"us", Type::TimestampUs(), 1000},
           {"ns", Type::Timestamp(TimeUnit::Nano), 1}, {"z", Type::Timestamp(TimeUnit::Micro, "UTC"), 1000},
           {"time", Type::Time(TimeUnit::Micro), 1000}, {"nanos", Type::Time(TimeUnit::Nano), 1}}) {
    add(name, type, [&, tick = tick, type = type](size_t r) {
      // The second half has blocks with other centuries.
      const bool other = r > count / 2 && r % 20 < 3 && type != Type::Timestamp(TimeUnit::Nano);
      const auto days = other ? std::array{-719162, -25568, 2932896}[r % 20] : static_cast<int>(random() % 73049) - 25567;
      const int64_t fractions[]{0, 0, 500'000'000, static_cast<int64_t>(random() % kSecond),
                                static_cast<int64_t>(random() % 10'000) * 10'000};
      const auto rest = type.is_date() ? 0 : static_cast<int64_t>(random() % 86400) * kSecond + fractions[r % 5];
      return N((Int128{type.is_time() ? 0 : days} * kDay + rest - rest % tick) / tick);
    }, [=, tick = tick, type = type](Int128 v) {
      const auto [days, rest] = split(v * tick);
      const auto zone = type.timezone().empty() ? "" : "+00";
      return type.is_time() ? clock(rest) : DateText(days) + (type.is_date() ? "" : " " + clock(rest)) + zone;
    });
  }
  // The C library does not know those in angle brackets.
  const auto format = [&](const std::string& name, int64_t tick, const std::string& sql, const std::string& c) {
    const Rule value = [=, &rows](size_t r) {
      const auto v = rows.At(name, r);
      if (!v.kind) return null;
      const auto [days, rest] = split(v.number * tick);
      const auto nano = Digits(kSecond + rest % kSecond).substr(1);
      const Day date(days);
      std::tm parts{};
      parts.tm_year = date.year - 1900, parts.tm_mon = date.month - 1, parts.tm_mday = date.day;
      parts.tm_hour = static_cast<int>(rest / kSecond / 3600), parts.tm_min = static_cast<int>(rest / kSecond / 60 % 60);
      parts.tm_sec = static_cast<int>(rest / kSecond % 60);
      parts.tm_wday = static_cast<int>(Rest(days + 4, 7)), parts.tm_yday = static_cast<int>(days - FirstOfYear(days));
      std::string text = c, out(8000, '\0');
      const std::pair<std::string, std::string> places[]{
          {"<date>", DateText(days)}, {"<clock>", clock(rest).substr(0, 8)}, {"<nanos>", nano}, {"<micros>", nano.substr(0, 6)},
          {"<millis>", nano.substr(0, 3)}, {"<G>", Digits(10'000 + Day(Thursday(days)).year).substr(1)}, {"<d>", std::to_string(date.day)},
          {"<m>", std::to_string(date.month)}, {"<H>", std::to_string(parts.tm_hour)}, {"<M>", std::to_string(parts.tm_min)},
          {"<j>", std::to_string(parts.tm_yday + 1)}};
      for (const auto& [what, with] : places)
        for (size_t i; (i = text.find(what)) != std::string::npos;) text.replace(i, what.size(), with);
      out.resize(std::strftime(out.data(), out.size(), text.c_str(), &parts));
      return T(out);
    };
    cases.emplace_back("strftime(" + name + ", '" + sql + "')", value);
  };
  const auto repeat = [](const std::string& text, int times) {
    std::string all;
    for (int i = 0; i < times; ++i) all += text;
    return all;
  };
  for (const auto& [name, tick] : std::vector<std::pair<std::string, int64_t>>{{"d", kDay}, {"us", 1000}, {"ns", 1}}) {
    format(name, tick, "%a %A %w %u %d %b %h %B %m %H %I %p %M %S %j %U %W %V %X %%",
           "%a %A %w %u %d %b %b %B %m %H %I %p %M %S %j %U %W %V %H:%M:%S %%");
    format(name, tick, "%y %G %n %f %g %x %c %-d %-m %-H %-M %-j",
           "%y <G> <nanos> <micros> <millis> <date> <date> <clock> <d> <m> <H> <M> <j>");
    // Far longer than what is reserved for a block of rows, and with fields that may leave no text.
    format(name, tick, "%d" + repeat("%Z", 3000) + repeat("long ", 300) + "%m", "%d" + repeat("long ", 300) + "%m");
  }
  format("z", 1000, "%Z%z", "UTC+00");
  rows.Check(cases);

  if (kFromParquet) return;
  // The storage grows with the texts, and not with the longest that a number could have. A null needs none.
  Rows few(512);
  few.Add("x", Type::Float64, [](size_t r) { return R(static_cast<double>(r)); });
  few.Add("n", Type::Int64, [](size_t) { return null; });
  CHECK(Values(few.Query("SELECT max(length(x::VARCHAR)) FROM t", 40 << 10)) == std::vector<Cell>{5});
  CHECK(Values(few.Query("SELECT count(n::VARCHAR) FROM t", 10 << 10)) == std::vector<Cell>{0});
  const auto empty = "SELECT count(*) FROM t WHERE strftime('1970-01-01'::DATE + k, '" + repeat("%Z", 4096) + "') = ''";
  CHECK(Values(few.Query(empty, 1 << 20)) == std::vector<Cell>{512});
}

// A list counts its elements with 32 bits, and a query has less memory than that. Both are known before the list is made.
void LongLists() {
  Session session(MakeTestRuntime({2, 1, 128 << 20}), 64 << 20);
  (void)session.Execute("CREATE TABLE t AS SELECT id, CASE id % 100 WHEN 7 THEN 1099511627776 WHEN 8 THEN 1000000000 ELSE id % 5 END AS n "
                        "FROM range(200) AS r(id)");
  for (const std::string sql : {"range(2147483648)", "range(-9223372036854775808, 9223372036854775807)", "range(id, 4000000000)",
                                "range(1000000000)", "len(range(1000000000))", "range(id, id + 1000000000)",
                                "generate_series(1, 90000 * id)",
                                "generate_series(DATE '0001-01-01' + id::INTEGER, DATE '290000-01-01', INTERVAL 1 MONTH)", "range(n)",
                                "CASE WHEN n > 1 THEN range(n) END", "coalesce(range(n), range(5))[1] + len(range(n))"}) {
    bool refused = false;
    try { (void)session.Sql("SELECT " + sql + " FROM t").Collect(); }
    catch (const EngineError& error) { refused = error.code() == ErrorCode::ResourceLimit; }
    if (!refused) throw std::runtime_error(sql + " is not refused");
  }
  // The rows of a constant share one list, a condition keeps the others away, and the session goes on.
  CHECK(Values(session.Sql("SELECT sum(len(range(1000000)))::BIGINT FROM t").Collect()) == std::vector<Cell>{200'000'000});
  CHECK(Values(session.Sql("SELECT sum(CASE WHEN n < 100 THEN len(range(n)) END)::BIGINT FROM t").Collect()) == std::vector<Cell>{390});
}
}  // namespace

// With the name of a part, only this one runs.
int main(int argc, char** argv) {
  const std::pair<const char*, void (*)()> parts[]{
      {"Integers", Integers}, {"Choices", Choices}, {"Bounds", Bounds}, {"Numbers", Numbers}, {"Dates", Dates}, {"Ranges", Ranges},
      {"DaysBetween", DaysBetween}, {"Reals", Reals}, {"Totals", Totals}, {"Conversions", Conversions}, {"Texts", Texts},
      {"LongLists", LongLists}};
  int failed = 0;
  for (const auto& [name, test] : parts) {
    if (argc > 1 ? std::string_view(argv[1]) != name : kFromParquet && test == LongLists) continue;
    try { test(); }
    catch (const std::exception& error) { ++failed, std::cerr << name << ": " << error.what() << '\n'; }
  }
  if (!failed) std::cout << "expression block tests passed\n";
  return failed != 0;
}
