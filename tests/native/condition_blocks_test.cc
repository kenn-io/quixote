// SPDX-License-Identifier: MIT
// Conditions over blocks of rows: numbers in lists, AND, OR and NOT with nulls and over several types, and operands so costly
// that they are computed only for the rows that need them. The same program is built a second time with
// QUIXOTE_ROWS_FROM_PARQUET, where the scan of the file tests a part of a WHERE.
#include "block_rows.h"

namespace blocks {
namespace {
// A number is looked up in one of three ways, by the size of the list and how far its numbers lie apart.
void NumbersInLists() {
  const int64_t first = DayOf(2024, 1, 1);
  const auto number = [](int64_t n) { return Case(n); };
  const auto moment = [=](int64_t n) { return Case("(TIMESTAMP '2024-01-01' + INTERVAL " + std::to_string(n) + " MICROSECONDS)",
                                                   N((Int128{first} * 86'400'000'000) + n)); };
  struct Kind { std::string name; Type type; std::function<Case(int64_t)> constant; };
  const std::vector<Kind> kinds{{"i64", Type::Int64, number}, {"i32", Type::Int32, number}, {"i16", Type::Int16, number},
                                {"u16", Type::UInt16, number}, {"u32", Type::UInt32, number}, {"u64", Type::UInt64, number},
                                {"day", Type::Date32, [=](int64_t n) { return OnDay(first + n); }},
                                {"moment", Type::TimestampUs(), moment}};
  const std::vector<std::optional<int64_t>> pool{0, 1, 2, 3, 5, 8, 9, 63, 64, 65, 100, 127, 128, 1000, 9000, {}, 9215, 9216, 30'000, 7, 4,
                                                 65};
  // Few close numbers, a bit for each number in between, just too far apart for that, and far apart.
  std::vector<std::vector<int64_t>> lists{{1, 3, 5, 8, 9, 64, 65, 100}, {0, 1, 3, 5, 8, 63, 64, 100, 128, 7000},
                                          {1, 2, 5, 8, 9, 64, 100, 128, 30'000}, {5, 5, 8, 8, 1, 1, 64, 64, 9, 9, 3, 3}, {},
                                          {6, 10, 11, 12, 13, 14, 15, 16, 17, 18}, {5}};
  for (int64_t n = 10'000; n < 29'000; n += 1000) lists[4].push_back(n);
  lists[4].push_back(5);
  Rows rows(700);
  for (const auto& [name, type, constant] : kinds)
    rows.Add(name, type,
             [&, constant = constant](size_t r) { const auto n = pool[r * 5 % pool.size()]; return n ? constant(*n).value(0) : null; });
  // The ends of 64 bits. As patterns, the numbers beyond a BIGINT look like the negative ones.
  const std::vector<int64_t> ends{INT64_MIN, INT64_MIN + 5, -1, 0, INT64_MAX};
  rows.Add("ends", Type::Int64, [&](size_t r) { return N(ends[r % 5]); });
  const auto k = rows["k"];
  std::vector<Case> cases, conditions;
  const auto add = [&](const Case& x, std::vector<Case> list) {
    const auto in = In(x, list);
    conditions.insert(conditions.end(), {in, !in, k % 3 == 1 && in, in || k == 1}), cases.insert(cases.end(), {in, !in});
    list.push_back(none);
    cases.push_back(In(x, list)), conditions.push_back(In(x, list));
  };
  for (const auto& [name, type, constant] : kinds)
    for (const auto& list : lists) {
      std::vector<Case> constants;
      for (const auto n : list) constants.push_back(constant(n));
      add(rows[name], constants);
    }
  // Some or all of the numbers do not fit the type of the column.
  for (const std::string name : {"i32", "i16", "u16"}) {
    std::vector<Case> wide{-70'000, 5, 64, 100'000, 3'000'000'000};
    add(rows[name], wide);
    for (int64_t n = 0; n < 9; ++n) wide.emplace_back(4'000'000'000 + n), wide.emplace_back(-4'000'000'000 - n);
    add(rows[name], wide), wide.erase(wide.begin() + 1, wide.begin() + 3), add(rows[name], wide);
  }
  std::vector<Case> beyond, low, all;
  for (int64_t i = 0; i < 10; ++i) {
    const auto n = (Int128{1} << 63) + i;
    beyond.emplace_back(Digits(n), N(n)), low.emplace_back(100 + i), all.emplace_back(100 + i);
  }
  add(rows["ends"], beyond);
  beyond.emplace_back(INT64_MAX), add(rows["ends"], beyond);
  // The least BIGINT has no literal of its own, because the minus sign is an operator.
  for (const auto end : ends) all.emplace_back(end == INT64_MIN ? "(-9223372036854775807 - 1)" : std::to_string(end), N(end));
  low.push_back(all[10]), low.push_back(all[11]);
  add(rows["ends"], low), add(rows["ends"], all);
  rows.Check(cases), rows.CheckWhere(conditions);
  // SQL compares with such numbers in another way than the method.
  std::vector<InValue> numbers;
  std::vector<Case> calls;
  for (uint64_t i = 0; i < 10; ++i) numbers.emplace_back((uint64_t{1} << 63) + i);
  calls.push_back({Col("ends").IsIn(numbers), [](size_t) { return N(0); }});
  numbers.emplace_back(INT64_MAX);
  calls.push_back({Col("ends").IsIn(numbers), [&](size_t r) { return N(ends[r % 5] == INT64_MAX); }});
  for (int64_t i = 100; i < 109; ++i) numbers.emplace_back(i);
  numbers.emplace_back(INT64_MIN), numbers.emplace_back(INT64_MIN + 5);
  calls.push_back({Col("ends").IsIn(numbers), [&](size_t r) { return N(ends[r % 5] != -1 && ends[r % 5] != 0); }});
  rows.Check(calls);
}

void ThreeValues() {
  Rows rows(700);
  rows.Add("a", Type::Boolean, [](size_t r) { return r / 3 % 3 == 2 ? null : N(r / 3 % 3); });
  rows.Add("b", Type::Boolean, [](size_t r) { return r % 3 == 2 ? null : N(r % 3); });
  const auto a = rows["a"], b = rows["b"], k = rows["k"];
  const Case yes("true", N(1)), no("false", N(0));
  std::vector<Case> cases;
  for (const auto& x : {a && b, a || b, !a, !(a && b), !(a || b), IsNull(a), !IsNull(b), no && a, yes || a, a && yes, b || no,
                        (a || b) && !a, IsNull(a && b), (a && b) == b, a != (a || b)})
    cases.push_back(x), cases.push_back(When({{x, 1}}, 0)), cases.push_back(When({{x, k}, {b, -1}}));
  std::vector<Case> conditions(cases.begin(), cases.end());
  std::erase_if(conditions, [](const Case& c) { return c.sql().starts_with("CASE"); });
  rows.Check(cases), rows.CheckWhere(conditions);
}

// A filter decides OR and AND over plain comparisons arm by arm: the right arm only sees rows that the left one left open.
void SeveralTypes() {
  constexpr size_t count = 1500;
  std::mt19937_64 random(7);
  const auto maybe = [&](const Value& value) { return random() % 10 ? value : null; };
  const auto below = [&](uint64_t end) { return static_cast<Int128>(random() % end); };
  const auto start = DayOf(1995, 1, 1);
  Rows rows(count);
  rows.Add("i", Type::Int64, [&](size_t) { return maybe(N(below(50))); });
  rows.Add("j", Type::Int64, [&](size_t) { return N(below(50)); });
  rows.Add("small", Type::Int32, [&](size_t) { return N(below(100)); });
  rows.Add("d", Type::Decimal128(15, 2), [&](size_t) { return maybe(N(below(5000), 2)); });
  rows.Add("w", Type::Decimal128(38, 0), [&](size_t) { return maybe(N((below(100) - 50) * Power10(25))); });
  rows.Add("day", Type::Date32, [&](size_t) { return maybe(N(start + below(400))); });
  rows.Add("s", Type::Utf8, [&](size_t) { return maybe(T(std::array{"a", "b", "c", "dd"}[random() % 4])); });
  rows.Add("b", Type::Boolean, [&](size_t) { return maybe(N(random() % 10 < 3)); });
  const auto i = rows["i"], j = rows["j"], percent = rows["small"], d = rows["d"], w = rows["w"], day = rows["day"], s = rows["s"],
      b = rows["b"], k = rows["k"];
  const auto big = Dec(Power10(26), 0), minus = Dec(-Power10(26), 0);
  const std::vector<Case> all{
      (s == Text("a") && i < 10) || (s == Text("b") && i > 40), (In(s, {Text("a"), Text("c")}) && percent > 50) || (s == Text("dd") && b),
      i <= 11 || i >= 40, (d >= 1 && d <= 11) || (d >= 10 && d <= 20) || (d >= 20 && d <= 30),
      (i < 10 || percent > 90) && (day < OnDay(start + 200) || s == Text("b")), i == 5 || d > 25 || s != Text("a"), w < minus || w > big,
      i < j || i == j, b || i < 3, i + 1 > 45 || j < 5, In(s, {Text("a"), Text("dd")}) || i > 45, !(i < 9 || IsNull(d)),
      (i < j || IsNull(i) || In(i, {1, 3, 3})) && !(percent <= 20), !(In(i, {1, none}) && i < j), !(In(i, {2, 7}) || i <= j),
      !(i < 0) && (IsNull(b) || i == j)};
  std::vector<Case> conditions;
  for (const auto& condition : all)
    conditions.push_back(condition), conditions.push_back(k % 3 != 0 && condition), conditions.push_back(condition && k % 40 == 7);
  rows.Check(all), rows.CheckWhere(conditions);
}

// An expensive operand of CASE, COALESCE, AND or OR is computed only for the rows that need it.
void CostlyOperands() {
  constexpr size_t count = 1500;
  Rows rows(count);
  rows.Add("s", Type::Utf8, [](size_t r) { return r % 11 ? T("path/" + std::to_string(r % 100) + "?q=" + std::to_string(r)) : null; });
  rows.Add("o", Type::Utf8, [](size_t r) { return r % 7 ? T("known " + std::to_string(r)) : null; });
  const auto s = rows["s"], o = rows["o"], k = rows["k"];
  const auto modulo = [&](int64_t divisor) { return Case((k % divisor).sql(), (k % divisor).value); };  // It cannot fail.
  const auto g = modulo(10), rest = modulo(100);
  const auto of = [](const Case& x, const std::string& before, const std::string& after,
                     const std::function<Value(const std::string&)>& rule, const std::string& error = "") {
    return Case(before + x.sql() + after, [=](size_t r) { const auto v = x.value(r); return v.kind ? rule(v.text) : null; }, error);
  };
  const auto upper = of(s, "upper(", ")",
                        [](std::string text) { for (auto& c : text) c = static_cast<char>(std::toupper(c)); return T(text); });
  const auto lower = of(o, "lower(", ")", [](const std::string& text) { return T(text); });
  const auto digits = of(s, "regexp_replace(", ", '[0-9]+', 'n', 'g')", [](const std::string& text) {
    std::string all;
    for (const char c : text) if (!std::isdigit(c)) all += c; else if (all.empty() || all.back() != 'n') all += 'n';
    return T(all);
  });
  const auto length = of(digits, "length(", ")", [](const std::string& text) { return N(static_cast<Int128>(text.size())); });
  // The number behind the slash, or the one behind the sign, has a 7.
  const auto seven = of(s, "regexp_matches(", ", '/[0-9]*7')",
                        [](const std::string& text) { return N(text.substr(0, text.find('?')).find('7') != std::string::npos); });
  const auto nine = of(s, "regexp_matches(", ", '9$')", [](const std::string& text) { return N(text.back() == '9'); });
  // Fails for the numbers below ten, whose text ends with a question mark.
  const auto bad = of(s, "CAST(substr(", ", 6, 2) AS INTEGER)",
                      [](const std::string& text) { return text[6] == '?' ? fails : N(std::stoi(text.substr(5, 2))); },
                      "cannot be converted to int32");
  const auto two = of(s, "regexp_matches(", ", '/[0-9][0-9]')", [](const std::string& text) { return N(text[6] != '?'); });
  std::vector<Case> cases;
  for (const int64_t divisor : {1, 2, 3, 10, 1000, 100'000}) {
    const auto taken = modulo(divisor) == divisor - 1;
    cases.insert(cases.end(),
                 {When({{taken, upper}}, o), When({{taken, o}}, digits), When({{taken, length}}), taken && seven, taken || seven,
                  seven && taken, seven || taken,
                               Coalesce({When({{taken, o}}), upper}), When({{g < divisor, digits}}, Text("none")),
                               When({{digits != Text("path/n?q=n"), Text("odd")}, {g < divisor, digits}})});
  }
  cases.push_back(When({{g == 1, upper}, {g == 2, When({{k > 700, upper}}, lower)}, {nine, Text("nine")}}, Coalesce({o, upper})));
  cases.push_back(When({{g == 0, digits}}, digits)), cases.push_back(digits);
  // Where the first side is null, the second one can still decide.
  const auto known = o < Text("known 5");
  cases.insert(cases.end(), {known && seven, known || seven, !known && nine, When({{known && seven, 1}, {known || nine, 2}}, 3)});
  cases.insert(cases.end(),
               {When({{Between(rest, 40, 41), bad}}), When({{rest == 3, bad}}), When({{rest != 3, 1}}, bad),
                Coalesce({When({{rest != 3, 1}}), bad})});
  // An error of one side of AND or OR counts only where the other side does not decide.
  struct Guarded { std::string sql; Case guard; bool conjunction; };
  for (const auto& [sql, guard, conjunction] : {Guarded{"# AND @", k < 0, true}, {"@ AND #", k < 0, true}, {"# OR @", k >= 0, false},
                                                {"# AND @", rest > 9, true}, {"@ AND #", rest > 9, true}, {"@ OR #", rest < 10, false},
                                                {"# AND @", modulo(2) == 0, true}, {"@ OR #", modulo(2) == 0, false},
                                                // These cost as much as the side that fails.
                                                {"@ AND #", two, true}, {"# AND @", two, true}, {"@ OR #", !two, false}, {"@ AND #", seven, true}}) {
    auto text = sql;
    text.replace(text.find('#'), 1, guard.sql());
    text.replace(text.find('@'), 1, bad.sql() + " = 13");
    cases.push_back({"(" + text + ")", [=, guard = guard, conjunction = conjunction](size_t r) {
      const auto x = bad.value(r), y = guard.value(r);
      if (y.kind && True(y) != conjunction) return N(!conjunction);
      if (x.kind == Value::Fails) return x;
      if (x.kind && (x.number == 13) != conjunction) return N(!conjunction);
      return x.kind && y.kind ? N(conjunction) : null;
    }, bad.error});
  }
  // Nothing can be said if one side of a comparison is null, so it hides the error of the other one.
  cases.push_back({"((" + bad.sql() + " = 3) = NULL::BOOLEAN)", none.value});
  const auto unknown = [=](size_t r) {
    const auto x = bad.value(r);
    return x.kind == Value::Fails ? x : x.kind && x.number != 3 ? N(0) : null;
  };
  cases.push_back({"(" + bad.sql() + " = 3 AND NULL::BOOLEAN)", unknown, bad.error});
  rows.Check(cases);
}

#ifdef QUIXOTE_ROWS_FROM_PARQUET
// The statistics of a file count for all conditions, also for those behind a costly one or one that can fail.
void LeftOutRows() {
  Rows rows(4000);
  rows.Add("mode", Type::Utf8, [](size_t r) { return T(std::array{"AIR", "RAIL", "SHIP", "TRUCK"}[r % 4]); });
  rows.Add("digits", Type::Utf8, [](size_t r) { return T(r % 5 ? std::to_string(r) : "none"); });
  const auto source = rows.File(500, 100);
  const auto run = [&](const std::string& where, int64_t found = 600) {
    const auto table = rows.session().Sql("SELECT count(*) AS n FROM t WHERE " + where, {{"t", source}}).Collect({.profile = true});
    const auto profile = table.profile();
    std::pair<uint64_t, uint64_t> pruned;
    for (const auto& op : profile->operators) pruned.first += op.row_groups_pruned, pruned.second += op.pages_pruned;
    CHECK(Values(table) == std::vector<Cell>{found});
    return pruned;
  };
  const auto first = run("k < 600 AND length(mode) > 2");
  CHECK(first.first == 6 && first.second > 0);
  for (const std::string costly : {"length(mode) > 2", "regexp_matches(mode, '[A-Z]+')", "upper(mode) <> 'x'"})
    CHECK(run(costly + " AND k < 600") == first && run("k < 600 AND " + costly) == first);
  // The cast fails for row 0 and none of the next four.
  const std::string cast = "CAST(digits AS INTEGER) >= 0";
  CHECK(run("k BETWEEN 1 AND 4 AND " + cast, 4).first == 7);
  (void)run(cast + " AND k BETWEEN 1 AND 4", 4);
  for (const auto& where : {cast + " AND k BETWEEN 0 AND 4", "k BETWEEN 0 AND 4 AND " + cast}) {
    bool failed = false;
    try { (void)run(where, 4); }
    catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
    CHECK(failed);
  }
}
#endif
}  // namespace
}  // namespace blocks

int main(int argc, char** argv) {
  using namespace blocks;
  const std::vector<std::pair<std::string_view, void (*)()>> parts{
      {"NumbersInLists", NumbersInLists}, {"ThreeValues", ThreeValues}, {"SeveralTypes", SeveralTypes}, {"CostlyOperands", CostlyOperands},
#ifdef QUIXOTE_ROWS_FROM_PARQUET
      {"LeftOutRows", LeftOutRows},
#endif
  };
  int failed = 0;
  for (const auto& [name, test] : parts) {
    if (argc > 1 && argv[1] != name) continue;
    try { test(); }
    catch (const std::exception& error) { ++failed, std::cerr << name << ": " << error.what() << '\n'; }
  }
  if (!failed) std::cout << "condition block tests passed\n";
  return failed != 0;
}
