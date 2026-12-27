// SPDX-License-Identifier: MIT
// Arithmetic between DECIMAL columns over blocks of rows, and sums of products. The engine computes in 64 bits where all
// numbers of a block fit, so there are columns of small and of large numbers, with and without nulls. The same program is
// built a second time with QUIXOTE_ROWS_FROM_PARQUET, where decimals come in 4 or 8 bytes.
#include <set>

#include "block_rows.h"

namespace blocks {
namespace {
const Int128 kMost = Power10(38);  // One more than the largest coefficient.
Value Fit(Int128 number, int scale) { return number > -kMost && number < kMost ? N(number, scale) : fails; }

// a and b with the larger of the two scales. That can take more than 128 bits, although the sum does not.
Value Add(const Value& x, const Value& y, int sign) {
  const Int128 half = Power10(19);
  const int scale = std::max(x.scale, y.scale);
  const auto up = Power10(scale - x.scale), down = Power10(scale - y.scale);
  auto high = x.number / half * up + sign * (y.number / half) * down;
  auto low = x.number % half * up + sign * (y.number % half) * down;
  high += low / half, low %= half;
  return high > half || high < -half ? fails : Fit(high * half + low, scale);
}
Value Multiply(const Value& x, const Value& y) {
  Int128 product;
  return __builtin_mul_overflow(x.number, y.number, &product) ? fails : Fit(product, x.scale + y.scale);
}
Case Plus(const Case& a, const Case& b) { return Both(" + ", a, b, [](auto& x, auto& y) { return Add(x, y, 1); }, "overflow"); }
Case Minus(const Case& a, const Case& b) { return Both(" - ", a, b, [](auto& x, auto& y) { return Add(x, y, -1); }, "overflow"); }
Case Product(const Case& a, const Case& b) { return Both(" * ", a, b, Multiply, "overflow"); }

struct Kind { std::string name; int precision, scale; Int128 most; bool nulls; };
const std::vector<Kind> kKinds{
    {"price", 15, 2, Power10(7), false}, {"rate", 6, 2, 200, false}, {"nullable", 15, 2, Power10(7), true},
    {"full", 18, 4, Power10(18), false}, {"whole", 18, 0, Power10(18), true}, {"wide", 20, 0, Power10(20), false},
    {"most", 38, 0, kMost, false}, {"tenths", 38, 1, kMost, true}};

void AddKinds(Rows& rows) {
  std::mt19937_64 random(17);
  for (const auto& [name, precision, scale, most, nulls] : kKinds)
    rows.Add(name, Type::Decimal128(precision, scale), [&, most = most, scale = scale, nulls = nulls](size_t r) {
      if (nulls && r % 11 == 3) return null;
      // The ends of the type, numbers that cancel each other in two scales, and others with few or many digits.
      const std::vector<Int128> ends{0, 1, -1, most - 1, 1 - most, most / 100 * 18, -(most / 100 * 9), most / 10};
      if (r % 5 == 0) return N(ends[r / 5 % ends.size()] * (r % 3 ? 1 : -1), scale);
      const auto bound = r % 2 ? most : std::min(most, Int128{100'000});
      const auto number = static_cast<Int128>((UInt128{random()} << 64 | random()) % static_cast<UInt128>(bound));
      return N(r % 7 < 3 ? -number : number, scale);
    });
}

void Pairs() {
  Rows rows(900);
  AddKinds(rows);
  std::vector<Case> cases;
  for (const auto& a : kKinds)
    for (const auto& b : kKinds) {
      const auto x = rows[a.name], y = rows[b.name];
      cases.insert(cases.end(), {Plus(x, y), Minus(x, y), Product(x, y)});
    }
  for (const auto& kind : kKinds) {
    const auto x = rows[kind.name];
    cases.insert(cases.end(),
                 {Plus(x, Dec(1, 1)), Minus(Dec(3, 0), x), Minus(x, Dec(1, 1)), Minus(1, x), Plus(1, x), Product(x, Dec(-25, 2)),
                  Product(2, x)});
    // To bring the number to the other scale takes 39 digits. The difference can fit.
    cases.push_back(Minus({"18000000000000000000000000000000000000", N(18 * Power10(36))}, x));
  }
  const auto price = rows["price"], rate = rows["rate"], nullable = rows["nullable"];
  cases.push_back(Product(Product(price, Minus(1, rate)), Plus(1, rate)));
  cases.push_back(Plus(Coalesce({nullable, price}), nullable));
  rows.Check(cases);
}

// The total of the rows that a filter keeps, alone and for each group.
void Totals() {
  Rows rows(1100);
  AddKinds(rows);
  const auto price = rows["price"], rate = rows["rate"], nullable = rows["nullable"], full = rows["full"], whole = rows["whole"],
      k = rows["k"];
  const Case one(1);
  const std::vector<Case> values{
      price, nullable, Product(price, rate), Product(price, Minus(one, rate)), Product(nullable, Minus(one, rate)),
      Product(price, Plus(one, rate)), Product(Product(price, Minus(one, rate)), Plus(one, rate)),
      Product(Plus(rate, one), Product(Minus(rate, one), price)), Product(Product(nullable, Minus(one, rate)), Plus(one, rate)),
      Product(full, one), Product(full, rate), Product(whole, Minus(one, rate)),
      Product(Product(whole, Minus(one, whole)), Plus(one, whole)), Plus(price, full), Minus(price, nullable),
      Product(Product(price, Minus(one, rate)), nullable), Product(Product(rate, Plus(one, rate)), Minus(one, nullable))};
  const std::vector<Case> filters{{"true", N(1)}, k % 3 == 1, k % 40 == 7, k < 300, k > 5000, k % 5 != 0 && k % 7 < 3};
  constexpr int groups = 5;
  for (const auto& value : values)
    for (const auto& filter : filters) {
      std::vector<Value> totals(groups + 1);  // The last one is that of all.
      std::set<int64_t> present;                // The groups that have a row, also if their total is null.
      bool fail = false;
      for (size_t r = 0; r < 1100; ++r) {
        const auto x = value.value(r);
        if (!True(filter.value(r))) continue;
        present.insert(static_cast<int64_t>(r % groups));
        if (!x.kind) continue;
        fail |= x.kind == Value::Fails;
        for (const auto g : {r % groups, size_t{groups}})
          if (x.kind != Value::Fails && totals[g].kind != Value::Fails) totals[g] = totals[g].kind ? Add(totals[g], x, 1) : x;
      }
      const auto from = " FROM t WHERE " + filter.sql(), sum = "sum(" + value.sql() + ")";
      for (const bool grouped : {false, true}) {
        const auto sql = grouped ? "SELECT k % 5 AS g, " + sum + " AS x" + from + " GROUP BY 1 ORDER BY 1" : "SELECT 0 AS g, " + sum
        + " AS x" + from;
        for (const auto& layout : kLayouts) {
          bool failed = false;
          std::map<int64_t, Value> got;
          try {
            const auto table = rows.Query(sql, {}, layout);
            for (const auto& batch : table.batches())
              for (uint64_t r = 0; r < batch.num_rows(); ++r) {
                const auto columns = detail::Columns(batch);
                const auto& type = batch.schema().fields[1].type;
                const auto x = detail::CellAt(type, columns[1], r);
                // No group comes twice.
                CHECK(got.emplace(detail::CellAt(Type::Int64, columns[0], r).number, x.valid ? N(x.number, type.scale()) : null).second);
              }
          } catch (const EngineError& error) {
            if (std::string_view(error.what()).find("overflow") == std::string_view::npos) throw;
            failed = true;
          }
          if (fail != failed) throw std::runtime_error(sql + (failed ? " fails" : " does not fail"));
          for (const auto& [g, x] : got) {
            const auto& want = totals[grouped ? static_cast<size_t>(g) : groups];
            if (x.kind != want.kind || (x.kind && blocks::Compare(x, want)))
              throw std::runtime_error(sql + " is wrong in group " + std::to_string(g));
          }
          std::set<int64_t> found;
          for (const auto& [g, _] : got) found.insert(g);
          if (!failed && found != (grouped ? present : std::set<int64_t>{0})) throw std::runtime_error(sql + " has other groups");
        }
      }
    }
}
}  // namespace
}  // namespace blocks

int main(int argc, char** argv) {
  using namespace blocks;
  int failed = 0;
  for (const auto& [name, test] : std::vector<std::pair<std::string_view, void (*)()>>{{"Pairs", Pairs}, {"Totals", Totals}}) {
    if (argc > 1 && argv[1] != name) continue;
    try { test(); }
    catch (const std::exception& error) { ++failed, std::cerr << name << ": " << error.what() << '\n'; }
  }
  if (!failed) std::cout << "decimal block tests passed\n";
  return failed != 0;
}
