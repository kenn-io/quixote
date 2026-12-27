// SPDX-License-Identifier: MIT
// Aggregates over blocks of rows. Each has a rule of a line or two that gives its value for the rows of a group, with sums in 128 bits. The rows
// lie in memory in several ways, some values are under a null, and there are as many rows as fill a vector or a word of a bitmap, one more and
// one less. Filters, conditions and groups choose the rows. The same program is built a second time with QUIXOTE_ROWS_FROM_PARQUET, where a file
// is between the rows and the query. Then decimals come in 4 or 8 bytes.
#include "block_rows.h"
#include "run_test.h"
#include "show_row.h"

namespace blocks {
namespace {
constexpr Int128 kInt64Min = std::numeric_limits<int64_t>::min(), kInt64Max = std::numeric_limits<int64_t>::max();
constexpr Int128 kUInt64Max = std::numeric_limits<uint64_t>::max();

// An aggregate of an argument, and its value for the arguments of all rows in their order. A result that is rounded may be `off` by such a part.
struct Aggregate {
  std::string sql;
  Case argument;
  std::function<Value(const std::vector<Value>&)> rule;
  double off = 0;
  std::optional<Case> filter = {};  // Only the rows of this condition count.
};

std::vector<Value> Present(const std::vector<Value>& values) {
  std::vector<Value> out;
  for (const auto& value : values) if (value.kind != Value::Null) out.push_back(value);
  return out;
}
Value Total(const std::vector<Value>& values) {
  auto total = null;
  for (const auto& value : values)
    if (value.kind == Value::Real) total = R(Double(total) + value.real);
    else if (value.kind) total = total.kind == Value::Real ? R(total.real + Double(value)) : total.kind ? Sum(total, value, 1) : value;
  return total;
}
Value Extreme(const std::vector<Value>& values, int sign) {
  auto best = null;
  for (const auto& value : values) if (value.kind && (!best.kind || sign * Compare(value, best) > 0)) best = value;
  return best;
}

Aggregate Count(const Case& x) { return {"count(" + x.sql() + ")", x, [](auto& all) { return N(static_cast<Int128>(Present(all).size())); }}; }
Aggregate Rows_() { return {"count(*)", 1, [](auto& all) { return N(static_cast<Int128>(all.size())); }}; }
// The sum of integers has to fit into 64 bits, with a sign or without. No sum of a DECIMAL here gets too large.
enum class Adds { Signed, Unsigned, Others };
Aggregate Sum(const Case& x, Adds adds = Adds::Signed) {
  return {"sum(" + x.sql() + ")", x, [adds](auto& all) {
    const auto total = Total(all);
    if (adds == Adds::Others || !total.kind) return total;
    const Int128 least = adds == Adds::Signed ? kInt64Min : 0, most = adds == Adds::Signed ? kInt64Max : kUInt64Max;
    return least <= total.number && total.number <= most ? total : fails;
  }};
}
Aggregate Average(const Case& x) {
  return {"avg(" + x.sql() + ")", x, [](auto& all) {
    const auto total = Total(all);
    return total.kind ? R(Double(total) / static_cast<double>(Present(all).size())) : null;
  }, 1e-14};
}
Aggregate Least(const Case& x) { return {"min(" + x.sql() + ")", x, [](auto& all) { return Extreme(all, -1); }}; }
Aggregate Most(const Case& x) { return {"max(" + x.sql() + ")", x, [](auto& all) { return Extreme(all, 1); }}; }
Aggregate Bits(const std::string& name, const Case& x, const std::function<Int128(Int128, Int128)>& rule) {
  return {"bit_" + name + "(" + x.sql() + ")", x, [rule](auto& all) {
    auto bits = null;
    for (const auto& value : all) if (value.kind) bits = bits.kind ? N(rule(bits.number, value.number)) : value;
    return bits;
  }};
}
Aggregate Where(const Aggregate& a, const Case& condition) { return {a.sql + " FILTER (WHERE " + condition.sql() + ")", a.argument, a.rule, a.off, condition}; }
Case operator*(const Case& a, const Case& b) {
  return Both(" * ", a, b, [](auto& x, auto& y) {
    Int128 product;
    const bool wraps = __builtin_mul_overflow(x.number, y.number, &product);
    return wraps || product <= -Power10(38) || product >= Power10(38) ? fails : N(product, x.scale + y.scale);
  }, "decimal arithmetic overflow");
}

Aggregate Distinct(const Case& x) {
  return {"count(DISTINCT " + x.sql() + ")", x, [](auto& all) {
    auto values = Present(all);
    std::ranges::sort(values, [](const Value& a, const Value& b) { return Compare(a, b) < 0; });
    values.erase(std::unique(values.begin(), values.end(), [](const Value& a, const Value& b) { return !Compare(a, b); }), values.end());
    return N(static_cast<Int128>(values.size()));
  }};
}
// Variances and their roots from exact sums. The numbers have to be multiples of 1/8 or have a scale of 2.
Aggregate Spread(const std::string& name, const Case& x, double off = 1e-11) {
  return {name + "(" + x.sql() + ")", x, [sample = name.ends_with("samp"), root = name.starts_with("stddev")](auto& all) {
    Int128 n = 0, sum = 0, squares = 0;
    bool finite = true;
    double unit = 1;
    for (const auto& value : Present(all)) {
      ++n;
      if (value.kind == Value::Real && !std::isfinite(value.real)) { finite = false; continue; }
      const auto number = value.kind == Value::Real ? static_cast<Int128>(value.real * 8) : value.number;
      unit = value.kind == Value::Real ? 8 : static_cast<double>(Power10(value.scale));
      sum += number, squares += number * number;
    }
    if (n < (sample ? 2 : 1)) return null;
    if (n > 1 && !finite) return R(std::numeric_limits<double>::quiet_NaN());
    const auto variance = n == 1 ? 0 : static_cast<double>(n * squares - sum * sum) / static_cast<double>(n * (sample ? n - 1 : n)) / unit / unit;
    return R(root ? std::sqrt(variance) : variance);
  }, off};
}

struct Filter { std::string sql; std::function<bool(size_t)> passes; };
// All rows, a third, a few that are far apart, a run that begins and ends inside of a word of the bitmap, and none.
const std::vector<Filter> kFilters{
    {"", [](size_t) { return true; }}, {" WHERE k % 3 = 1", [](size_t row) { return row % 3 == 1; }}, {" WHERE k % 29 = 28", [](size_t row) { return row % 29 == 28; }},
    {" WHERE k >= 5 AND k < 67", [](size_t row) { return row >= 5 && row < 67; }}, {" WHERE k < 0", [](size_t) { return false; }}};
Filter Of(const Case& condition) { return {" WHERE " + condition.sql(), [condition](size_t row) { return True(condition.value(row)); }}; }
struct Groups { std::string key; std::function<int64_t(size_t)> of; };
// No groups, three with runs of rows, and one for every other row.
const std::vector<Groups> kGroups{{"", [](size_t) { return 0; }}, {"k // 7 % 3", [](size_t row) { return static_cast<int64_t>(row / 7 % 3); }},
                                  {"k // 2", [](size_t row) { return static_cast<int64_t>(row / 2); }}};

bool Near(const Type& type, const detail::CellValue& got, const Value& want, double off) {
  if (!off || !got.valid || want.kind != Value::Real || !std::isfinite(want.real)) return Same(type, got, want, false);
  return std::abs(detail::FloatValue(got.number, type) - want.real) <= off * std::abs(want.real);
}

// Rows, and the aggregates over them.
class Block {
 public:
  Block(size_t count, const std::function<std::vector<Aggregate>(Rows&, std::mt19937&)>& fill) : count_(count), rows_(count) {
    std::mt19937 random(static_cast<unsigned>(count));
    aggregates_ = fill(rows_, random);
    for (const auto& aggregate : aggregates_) {
      auto& values = arguments_.emplace_back();
      auto& counts = counts_.emplace_back();
      for (size_t row = 0; row < count; ++row) {
        counts.push_back(!aggregate.filter || True(aggregate.filter->value(row)));
        values.push_back(counts.back() ? aggregate.argument.value(row) : null);
      }
    }
    for (const auto& layout : kLayouts) sources_.push_back(rows_.MakeSource(layout));
  }
  size_t size() const { return aggregates_.size(); }

  // These aggregates in one query, or all of them.
  void Check(size_t layout, const Filter& filter, const Groups& groups, std::vector<size_t> which = {}) {
    if (which.empty()) which.resize(aggregates_.size()), std::iota(which.begin(), which.end(), size_t{0});
    std::map<int64_t, std::vector<size_t>> members;
    if (groups.key.empty()) members[0];
    for (size_t row = 0; row < count_; ++row) if (filter.passes(row)) members[groups.of(row)].push_back(row);
    const auto from = " FROM t" + filter.sql + (groups.key.empty() ? "" : " GROUP BY " + groups.key + " ORDER BY " + groups.key);
    const auto where = from + " over " + std::to_string(count_) + " rows in batches of " + std::to_string(kLayouts[layout].batch);
    const auto run = [&](const std::string& select) { return rows_.session().Sql("SELECT " + select + from, {{"t", sources_[layout]()}}).Collect(); };
    const auto wrong = [&](const std::string& sql, const std::string& what) { return std::runtime_error(sql + where + ": " + what); };
    std::string select;
    std::vector<size_t> columns;
    std::vector<std::vector<Value>> want;
    for (const auto a : which) {
      std::vector<Value> values;
      std::string error = "does not fit into 64 bits";
      bool fail = false;
      for (const auto& [_, of] : members) {
        std::vector<Value> group;
        for (const auto row : of) if (counts_[a][row]) group.push_back(arguments_[a][row]);
        const bool argument = std::ranges::any_of(group, [](const Value& value) { return value.kind == Value::Fails; });
        if (argument) error = aggregates_[a].argument.error;
        fail |= values.emplace_back(argument ? fails : aggregates_[a].rule(group)).kind == Value::Fails;
      }
      if (!fail) {
        select += (columns.empty() ? "" : ", ") + aggregates_[a].sql + " AS x" + std::to_string(a);
        columns.push_back(a), want.push_back(std::move(values));
        continue;
      }
      std::string found = "it does not fail";  // Alone, because the whole query fails.
      try { (void)run(aggregates_[a].sql); }
      catch (const EngineError& failure) { found = failure.what(); }
      if (found.find(error) == found.npos) throw wrong(aggregates_[a].sql, found);
    }
    if (columns.empty()) return;
    const auto result = [&] {
      try { return run(select); }
      catch (const EngineError& error) { throw wrong(select, error.what()); }
    }();
    CHECK(result.num_rows() == members.size());
    size_t first = 0;
    for (const auto& batch : result.batches()) {
      for (size_t c = 0; c < columns.size(); ++c) {
        const auto& type = batch.schema().fields[c].type;
        const auto& aggregate = aggregates_[columns[c]];
        const auto column = detail::ColumnVector(type, detail::Columns(batch)[c]);
        for (uint64_t i = 0; i < batch.num_rows(); ++i)
          if (const auto got = detail::CellAt(type, column, i); !Near(type, got, want[c][first + i], aggregate.off))
            throw wrong(aggregate.sql, "group " + std::to_string(first + i) + " has " + detail::Show(detail::Columns(batch)[c], type, i) + ", type " + type.ToString());
      }
      first += batch.num_rows();
    }
  }

 private:
  size_t count_;
  Rows rows_;
  std::vector<Aggregate> aggregates_;
  std::vector<std::vector<Value>> arguments_;
  std::vector<std::vector<bool>> counts_;
  std::vector<Rows::Source> sources_;
};

struct Numbers { std::string name; Type type; Int128 least, most; };
const std::vector<Numbers> kIntegers{
    {"i1", Type::Int8, -128, 127}, {"i2", Type::Int16, -32768, 32767}, {"i4", Type::Int32, std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max()},
    {"i8", Type::Int64, kInt64Min, kInt64Max}, {"u1", Type::UInt8, 0, 255}, {"u2", Type::UInt16, 0, 65535}, {"u4", Type::UInt32, 0, std::numeric_limits<uint32_t>::max()},
    {"u8", Type::UInt64, 0, kUInt64Max}};
const std::vector<Numbers> kDecimals{{"d9", Type::Decimal128(9, 2), -999'999'999, 999'999'999}, {"d18", Type::Decimal128(18, 2), -Power10(18) + 1, Power10(18) - 1},
                                     {"d38", Type::Decimal128(36, 4), -Power10(33), Power10(33)}};

// Each type without nulls, with some, which may still have a value in memory, and with nothing else.
std::vector<Aggregate> EveryType(Rows& rows, std::mt19937& random) {
  std::vector<Aggregate> all{Rows_()};
  const auto add = [&](const Numbers& numbers, const std::function<Value()>& make, bool integer) {
    const auto& name = numbers.name;
    rows.Add(name, numbers.type, [&](size_t) { return make(); });
    rows.Hide(name + "n", name, [&](size_t) { return random() % 5 == 0; });
    rows.Hide(name + "o", name, [](size_t row) { return row % 90 != 63; });
    for (const auto* end : {"", "n", "o"}) {
      const auto x = rows[name + end];
      all.insert(all.end(), {Count(x), Least(x), Most(x)});
      if (numbers.type != Type::Date32 && numbers.type != Type::TimestampUs()) all.insert(all.end(), {Sum(x, !integer ? Adds::Others : numbers.least ? Adds::Signed : Adds::Unsigned), Average(x)});
      if (integer) all.insert(all.end(), {Bits("and", x, std::bit_and<Int128>()), Bits("or", x, std::bit_or<Int128>()), Bits("xor", x, std::bit_xor<Int128>())});
    }
  };
  const auto draw = [&](const Numbers& n) {  // Often at an end of the type.
    switch (random() % 8) {
      case 0: return n.least;
      case 1: return n.most;
      default: return n.least + static_cast<Int128>((UInt128{random()} << 96 | UInt128{random()} << 64 | UInt128{random()} << 32 | random()) % static_cast<UInt128>(n.most - n.least + 1));
    }
  };
  for (const auto& numbers : kIntegers) add(numbers, [&] { return N(draw(numbers)); }, true);
  // Numbers of 64 bits whose sums fit.
  add({"s8", Type::Int64, -1, 0}, [&] { return N(static_cast<int64_t>(random()) - (int64_t{1} << 31)); }, true);
  for (const auto& numbers : kDecimals) add(numbers, [&] { return N(draw(numbers), numbers.type.scale()); }, false);
  // Sums of these are exact in any order.
  add({"f4", Type::Float32, 0, 0}, [&] { return R(static_cast<double>(random() % 4000) / 4 - 500); }, false);
  add({"f8", Type::Float64, 0, 0}, [&] { return R(static_cast<double>(random() % (1 << 30)) / 8 - 1e6); }, false);
  add({"n8", Type::Float64, 0, 0}, [&] { return R(random() % 9 ? 1.5 * (random() % 7) : std::numeric_limits<double>::quiet_NaN()); }, false);
  add({"dt", Type::Date32, 0, 0}, [&] { return N(static_cast<int64_t>(random() % 40000) - 20000); }, false);
  add({"ts", Type::TimestampUs(), 0, 0}, [&] { return N((static_cast<int64_t>(random()) - (int64_t{1} << 31)) * 1'000'003); }, false);
  return all;
}

// Up to two vectors of the smallest numbers and some, and around a word of a bitmap. The layouts and the filters take turns.
std::vector<size_t> Counts() {
  if (kFromParquet) return {1, 24, 65};
  std::vector<size_t> counts{0, 63, 64, 65, 70};
  for (size_t count = 1; count <= 34; ++count) counts.push_back(count);
  return counts;
}

void NumbersOfRows() {
  for (const auto count : Counts()) Block(count, EveryType).Check(count % kLayouts.size(), kFilters[count % kFilters.size()], kGroups[count / 5 % 2]);
}

// The loops that take several rows at once leave some to another loop.
void EveryLength() {
  for (const auto count : Counts()) {
    std::vector<Filter> filters{kFilters[0]};
    Block block(count, [&](Rows& rows, std::mt19937& random) {
      const auto few = [&](size_t) { return N(static_cast<int64_t>(random() % 10) - 3); };
      const auto large = [&](size_t) { return N((static_cast<int64_t>(random()) - (int64_t{1} << 31)) * (int64_t{1} << 29)); };
      rows.Add("m", Type::Int64, few, false), rows.Add("l", Type::Int64, large, false), rows.Add("r", Type::Int64, large, false);
      rows.Add("i", Type::Int32, few), rows.Add("s", Type::Int64, large);
      rows.Hide("in", "i", [&](size_t) { return random() % 3 == 0; }), rows.Hide("sn", "s", [&](size_t) { return random() % 3 == 0; }), rows.Hide("io", "i", [](size_t) { return true; });
      const auto m = rows["m"], i = rows["i"], in = rows["in"], sn = rows["sn"];
      for (const auto& condition : {m < 4, m == 3, IsNull(in), !IsNull(in)}) filters.push_back(Of(condition));
      return std::vector<Aggregate>{Sum(rows["l"] + rows["r"]), Sum(When({{m < 3, in}}, 0)), Sum(When({{m < 3, sn}}, 0)), Sum(When({{m < 9, rows["io"]}}, 0)), Sum(in * i), Count(in), Least(i), Sum(sn), Average(sn)};
    });
    size_t turn = count;
    for (const auto& filter : filters) for (size_t a = 0; a < block.size(); ++a) block.Check(turn++ % kLayouts.size(), filter, kGroups[0], {a});
  }
}

void ManyRows() {
  Block block(5000, EveryType);
  for (size_t layout = 0; layout < kLayouts.size(); ++layout) {
    for (size_t f = 0; f < kFilters.size(); ++f) block.Check(layout, kFilters[f], kGroups[(layout + f) % kGroups.size()]);
    // Beside others, an aggregate can share parts with them.
    for (size_t a = layout; a < block.size(); a += kLayouts.size()) block.Check(layout, kFilters[a % 3], kGroups[0], {a});
  }
}

// Sums that have a way of their own: of two columns under one comparison, of a part beside all, of products, and of a column that several aggregates
// read. Each filter and each few aggregates are a query.
void Shortcuts() {
  for (const size_t count : {size_t{1}, size_t{64}, size_t{130}, size_t{5000}}) {
    std::vector<Filter> filters{kFilters[0]};
    std::vector<std::vector<size_t>> queries;
    Block block(count, [&](Rows& rows, std::mt19937& random) {
      const auto number = [&](int64_t least, int64_t most) { return static_cast<int64_t>((uint64_t{random()} << 32 | random()) % static_cast<uint64_t>(most - least + 1)) + least; };
      for (const auto* name : {"m", "l", "r"})
        rows.Add(name, Type::Int64, [&](size_t) { return N(*name == 'm' ? number(-50, 49) : number(-(int64_t{1} << 61), int64_t{1} << 61)); }, false);
      // Two decimals of 4 bytes in a file, one of 8, and one whose products need more than 128 bits.
      rows.Add("a", Type::Decimal128(9, 2), [&](size_t) { return N(number(-9'999'999, 999'999'999), 2); });
      rows.Add("b", Type::Decimal128(9, 2), [&](size_t) { return N(number(-10, 10), 2); });
      rows.Add("c", Type::Decimal128(18, 2), [&](size_t row) { return N(row % 40 == 3 ? 999'999'999'999'999'999 : number(-999, 999), 2); });
      rows.Add("w", Type::Decimal128(30, 2), [&](size_t row) { return N(row % 50 == 2 ? Power10(29) : Int128{number(-99, 99)}, 2); });
      rows.Add("i", Type::Int32, [&](size_t) { return N(number(-5, 5)); });
      rows.Add("f", Type::Float64, [&](size_t) { return R(static_cast<double>(number(-4000, 4000)) / 8); });
      for (const std::string name : {"a", "b", "c", "i", "f"}) rows.Hide(name + "n", name, [&](size_t) { return random() % 6 == 0; });
      const auto m = rows["m"], a = rows["a"], b = rows["b"], c = rows["c"], w = rows["w"], an = rows["an"], bn = rows["bn"], cn = rows["cn"], i = rows["i"], in = rows["in"],
                 f = rows["f"], fn = rows["fn"];
      for (const auto& condition : {m < 7, m == 3, m < -50, a > Dec(50'000'000, 2) && b < Dec(5, 2), b >= Dec(-5, 2) && b <= Dec(5, 2) && m > -20, an < bn || IsNull(in), In(in, {1, 3, none}) })
        filters.push_back(Of(condition));
      std::vector<Aggregate> all;
      const auto query = [&](const std::vector<Aggregate>& aggregates) {
        auto& which = queries.emplace_back();
        for (const auto& aggregate : aggregates) which.push_back(all.size()), all.push_back(aggregate);
      };
      const auto Dollars = [](const Case& x) { return Sum(x, Adds::Others); };
      query({Sum(rows["l"] + rows["r"])});
      query({Sum(m + rows["k"])});
      for (const auto& [x, y, z] : {std::tuple{a, b, c}, std::tuple{an, bn, cn}, std::tuple{c, a, b}, std::tuple{w, w, a}, std::tuple{a, bn, w}}) {
        query({Dollars(x * y), Count(x), Dollars(x * (1 - y)), Dollars(x * (1 - y) * (1 + z)), Average(x), Dollars(y)});
        query({Dollars(a * (Dec(12 * Power10(35), 2) - y))});  // The constant fits, and most products do not.
        for (const auto& condition : {in < 0, i == 2, In(in, {-1, 4}) || y > Dec(3, 2)}) {
          query({Dollars(When({{condition, x * (1 - y)}}, 0)), Dollars(x * (1 - y))});
          query({Dollars(x * (1 - y)), Dollars(When({{condition, x * (1 - y)}}, 1))});
          query({Dollars(y), Dollars(When({{condition, y}}, 0))});
          query({Where(Dollars(x * y), condition), Dollars(x * y), Where(Count(z), condition), Where(Least(z), condition)});
        }
      }
      for (const auto& x : {i, in, m})
        query({Sum(x + 3), Sum(x), Average(x), Sum(x - 1), Count(x), Least(x + 1), Most(x), Sum(When({{x > 0, x}}, 0)), Count(When({{x > 0, 1}})), Rows_()});
      query({Least(i), Most(m), Least(in), Most(i), Least(m)});  // The least and the greatest number of one column take one loop, these do not.
      for (const auto& x : {f, fn}) query({Dollars(x), Average(x), Dollars(When({{i < 0, x}}, 0)), Dollars(When({{i < 0, 0}}, x)), Where(Most(x), in > 1), Where(Average(x), in > 9)});
      return all;
    });
    size_t turn = count;
    for (const auto& filter : filters)
      for (const auto& query : queries) ++turn, block.Check(turn % kLayouts.size(), filter, kGroups[turn % 7 == 0], query);
  }
}

// The value of the row whose key comes first. Equal keys have equal values here, so it does not matter which of their rows is taken.
void KeptValues() {
  std::vector<std::pair<Type, std::vector<Value>>> kinds;
  for (const auto& n : kIntegers) kinds.push_back({n.type, {N(0), N(1), N(2), N(100), N(n.least ? n.least : 3), N(n.most), N(n.most - 1)}});
  for (const auto& n : kDecimals) kinds.push_back({n.type, {N(0, n.type.scale()), N(-1, n.type.scale()), N(110, n.type.scale()), N(n.least, n.type.scale()), N(n.most, n.type.scale())}});
  const auto inf = std::numeric_limits<double>::infinity(), nan = std::numeric_limits<double>::quiet_NaN();
  for (const auto& type : {Type::Float32, Type::Float64}) kinds.push_back({type, {R(0), R(1.5), R(-1.5), R(inf), R(-inf), R(nan), R(0x1p100)}});
  kinds.push_back({Type::Boolean, {N(0), N(1)}});
  kinds.push_back({Type::Date32, {N(0), N(-1), N(19782), N(-719162), N(2932896)}});
  kinds.push_back({Type::TimestampUs(), {N(0), N(-60'000'000), N(1'709'168'523'000'004)}});
  std::vector<std::vector<size_t>> queries;
  Block block(1200, [&](Rows& rows, std::mt19937& random) {
    rows.Add("c", Type::Boolean, [&](size_t) { return random() % 5 ? N(random() % 4 != 0) : null; });
    std::vector<Aggregate> all;
    for (size_t key = 0; key < kinds.size(); ++key) {
      const auto name = "key" + std::to_string(key);
      std::vector<size_t> picks(1200);
      for (auto& pick : picks) pick = random() % 7 ? random() % kinds[key].second.size() : kinds[key].second.size();  // The last one is a null.
      rows.Add(name, kinds[key].first, [&](size_t row) { return picks[row] < kinds[key].second.size() ? kinds[key].second[picks[row]] : null; });
      auto& query = queries.emplace_back();
      for (size_t turn = 0; turn < 4; ++turn) {
        const auto& [type, values] = kinds[(key + 5 * turn) % kinds.size()];
        const auto value = name + "v" + std::to_string(turn);
        rows.Add(value, type, [&](size_t row) { return (picks[row] + turn) % 6 == 4 ? null : values[(picks[row] * 3 + turn) % values.size()]; });
        struct Call { std::string sql; bool descending, nulls_first, with_key, with_value; };
        for (const auto& [sql, descending, nulls_first, with_key, with_value] : std::vector<Call>{
                 {"arg_min(#, @)", false, false, true, true}, {"arg_max(#, @)", true, false, true, true}, {"first(# ORDER BY @ NULLS FIRST)", false, true, false, false},
                 {"first(# ORDER BY @ NULLS LAST)", false, false, false, false}, {"first(# ORDER BY @ DESC NULLS FIRST)", true, true, false, false},
                 {"last(# ORDER BY @ NULLS LAST)", true, true, false, false}, {"last(# ORDER BY @ DESC NULLS LAST)", false, true, false, false},
                 {"any_value(# ORDER BY @ DESC NULLS LAST)", true, false, false, true}}) {
          auto text = sql;
          text.replace(text.find('#'), 1, value), text.replace(text.find('@'), 1, name);
          const auto rule = [&rows, name, value, descending, nulls_first, with_key, with_value](auto& of) {
            std::optional<std::pair<Value, Value>> best;
            for (const auto& row : of) {
              const auto k = rows.At(name, static_cast<size_t>(row.number)), v = rows.At(value, static_cast<size_t>(row.number));
              if ((with_key && !k.kind) || (with_value && !v.kind)) continue;
              const auto before = [&](const Value& a, const Value& b) {
                if (!a.kind || !b.kind) return !a.kind && b.kind ? nulls_first : a.kind && !b.kind && !nulls_first;
                return descending ? Compare(a, b) > 0 : Compare(a, b) < 0;
              };
              if (!best || before(k, best->first)) best = {k, v};
            }
            return best ? best->second : null;
          };
          const Aggregate kept{text, {"", [](size_t row) { return N(static_cast<Int128>(row)); }}, rule};
          query.push_back(all.size()), all.push_back(random() % 4 ? kept : Where(kept, rows["c"]));
        }
      }
    }
    return all;
  });
  for (size_t q = 0; q < queries.size(); ++q)
    for (size_t turn = 0; turn < 6; ++turn)
      block.Check((q + turn) % kLayouts.size(), kFilters[turn / 3 * (1 + q % 2)], turn % 3 < 2 ? kGroups[turn % 3] : Groups{"k * 7919 % 250", [](size_t row) { return static_cast<int64_t>(row * 7919 % 250); }}, queries[q]);
}

void SpreadsAndDistinctCounts() {
  std::vector<std::vector<size_t>> queries;
  Block block(3000, [&](Rows& rows, std::mt19937& random) {
    std::vector<Aggregate> all;
    const auto add = [&](const std::string& name, const Type& type, const std::function<Value(size_t)>& make, bool spreads = true) {
      rows.Add(name, type, [&](size_t row) { return random() % 6 ? make(row) : null; });
      const auto x = rows[name];
      std::vector<size_t> query;
      const auto put = [&](const Aggregate& aggregate) { query.push_back(all.size()), all.push_back(aggregate); };
      if (spreads) for (const std::string spread : {"var_pop", "var_samp", "stddev_pop", "stddev_samp"}) put(Spread(spread, x, name == "far" ? 1e-5 : 1e-11));
      if (spreads) put(Average(x)), put(Where(Spread("var_samp", x, name == "far" ? 1e-5 : 1e-11), rows["k"] % 7 < 3));
      put(Distinct(x));
      queries.push_back({query.back()}), queries.push_back(query);
    };
    for (const auto& n : kIntegers)
      add(n.name, n.type, [&](size_t) { return N(n.least + static_cast<Int128>(random() % static_cast<uint64_t>(std::min<Int128>(n.most - n.least, 1 << 30) + 1))); }, n.type != Type::Int64);
    add("d9", Type::Decimal128(9, 2), [&](size_t) { return N(static_cast<int64_t>(random() % 2000) - 1000, 2); });
    add("f4", Type::Float32, [&](size_t) { return R(static_cast<double>(random() % 4000) / 8 - 250); });
    // Blocks of equal numbers far from zero: the difference between their means is all that there is. A mean of these is off by up to 1e-7.
    add("far", Type::Float64, [](size_t row) { return R(1e9 + static_cast<double>(row / 1000)); });
    add("infinite", Type::Float64, [](size_t row) { return R(row % 40 == 9 ? std::numeric_limits<double>::infinity() * (row % 80 == 9 ? 1 : -1) : row % 40 == 30 ? std::nan("") : 2.5); }, true);
    add("dt", Type::Date32, [&](size_t) { return N(random() % 900); }, false);
    add("s", Type::Utf8, [&](size_t) { return T(std::string(random() % 3 * 9, 'x') + std::to_string(random() % 300)); }, false);
    queries.push_back({0, 1, 6, 12, 13, 19});
    return all;
  });
  for (size_t q = 0; q < queries.size(); ++q)
    for (size_t layout = 0; layout < kLayouts.size(); ++layout)
      for (const auto& groups : kGroups) block.Check(layout, kFilters[(q + layout) % kFilters.size()], groups, queries[q]);
}

// Two numbers in blocks of their own, whose difference is no finite number, or whose squares are none.
void UndefinedSpreads() {
  const auto inf = std::numeric_limits<double>::infinity();
  for (const auto& [first, last] : std::vector<std::pair<double, double>>{{inf, 1}, {1, -inf}, {inf, -inf}, {-inf, -inf}, {1e308, -1e308}, {1e200, 0}})
    for (const size_t apart : {size_t{1}, size_t{60}, size_t{199}}) {
      Rows rows(200);
      rows.Add("x", Type::Float64, [&](size_t row) { return row == 0 ? R(first) : row == apart ? R(last) : null; });
      for (const std::string by : {"", " GROUP BY k // 1000"})
        for (const auto& layout : kLayouts)
          for (const std::string spread : {"var_pop", "var_samp", "stddev_pop", "stddev_samp"})
            if (Values(rows.Query("SELECT isnan(" + spread + "(x))::BIGINT FROM t" + by, {}, layout)) != std::vector<Cell>{1})
              throw std::runtime_error(spread + " of " + std::to_string(first) + " and " + std::to_string(last) + by);
    }
}
}  // namespace
}  // namespace blocks

// With `PART PARTS` only the tests of this part, so that parts can run side by side.
int main(int argc, char** argv) {
  using namespace blocks;
  const size_t part = argc > 2 ? std::stoul(argv[1]) : 0, parts = argc > 2 ? std::stoul(argv[2]) : 1;
  size_t test = 0;
  const auto mine = [&] { return test++ % parts == part; };
  try {
    if (mine()) RUN(ManyRows());
    if (mine()) RUN(Shortcuts());
    if (mine()) RUN(EveryLength());
    if (mine()) RUN(KeptValues());
    if (mine()) RUN(NumbersOfRows());
    if (mine()) RUN(SpreadsAndDistinctCounts());
    if (mine()) RUN(UndefinedSpreads());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
