// SPDX-License-Identifier: MIT
// A stage computes a part that repeats once and keeps its result. Here the same rows go through a
// scratch that keeps results and one that does not, and both must agree on every value and error.
#include "expression_reuse.h"

#include <algorithm>
#include <functional>
#include <iostream>
#include <numeric>
#include <optional>
#include <random>
#include <set>
#include <sstream>
#include <string>

#include "check.h"
#include "run_test.h"
#include "decimal.h"
#include "kernels.h"
#include "kernels_output.h"
#include "kernels_visit.h"
#include "quixote/error.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr size_t kRows = 97;

struct Fixture {
  explicit Fixture(uint64_t limit = 64 << 20)
      : budget(std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit)), resource(budget) {}
  std::shared_ptr<QueryBudget> budget;
  BudgetResource resource;
};

const Schema kSchema{{{"a", Type::Int64}, {"b", Type::Int64}, {"f", Type::Float64}, {"d", Type::Decimal128(12, 2)},
                      {"s", Type::Utf8}}};

// Every column has nulls. `a` and `b` have zeros, which make a division fail.
Batch Input(const std::shared_ptr<QueryBudget>& budget, std::mt19937& random, size_t kRows = ::kRows) {
  const auto pick = [&](int low, int high) { return std::uniform_int_distribution<int>(low, high)(random); };
  return BuildBatch(budget, kSchema, kRows, [&](size_t c) -> Column {
    std::vector<std::optional<int>> cells(kRows);
    for (auto& cell : cells) if (pick(0, 9)) cell = pick(-3, 12);
    if (c == 4) {
      std::vector<std::string> text(kRows);
      for (size_t i = 0; i < kRows; ++i) text[i] = std::string(pick(0, 5), static_cast<char>('a' + pick(0, 3))) + (pick(0, 1) ? " x" : "");
      return MakeStrings(budget, kRows, 4, [&](size_t i) { return cells[i] ? StringValue(text[i]) : std::nullopt; });
    }
    OutputColumn output(budget, kSchema.fields[c], kRows);
    const bool decimal = c == 3;
    for (size_t i = 0; i < kRows; ++i) {
      const int value = cells[i].value_or(0);
      if (decimal) { const Int128 lane = value * 25; std::memcpy(output.data + i * 16, &lane, 16); }
      else if (c == 2) { const double lane = value / 4.; std::memcpy(output.data + i * 8, &lane, 8); }
      else { const int64_t lane = value; std::memcpy(output.data + i * 8, &lane, 8); }
      if (output.valid) bits::SetBitTo(output.valid, i, cells[i].has_value());
    }
    return output.Finish();
  });
}

std::string Show(const Batch& batch) {
  std::string out;
  for (size_t c = 0; c < Columns(batch).size(); ++c) {
    const auto& type = batch.schema().fields[c].type;
    const auto vector = ColumnVector(type, Columns(batch)[c], 0);
    for (size_t i = 0; i < batch.num_rows(); ++i) {
      if (!IsValid(vector, i)) out += "null";
      else if (type.has_byte_offsets()) out += '"' + std::string(*ReadString(vector, i)) + '"';
      else out += std::to_string(static_cast<int64_t>(ReadLane(vector, i)));
      out += ' ';
    }
    out += '\n';
  }
  return out;
}

// Random expressions over the columns of the select below. Those of the first level are cheap or
// dear, and any of them can be used several times in the next one.
class Random {
 public:
  explicit Random(uint32_t seed) : random(seed) {}
  std::mt19937 random;
  int Pick(int low, int high) { return std::uniform_int_distribution<int>(low, high)(random); }

  Expr Number(int depth) {
    if (!depth || !Pick(0, 3)) return Pick(0, 5) ? Col(Pick(0, 1) ? "a" : "b") : Lit(int64_t{Pick(-2, 5)});
    const auto x = Number(depth - 1);
    switch (Pick(0, 9)) {
      case 0: return x.Add(Number(depth - 1));
      case 1: return x.Multiply(Number(depth - 1));
      case 2: return x.Subtract(x);
      case 3: return x.Modulo(Number(depth - 1));     // Can fail.
      case 4: return x.IntDivide(Number(depth - 1));  // Can fail.
      case 5: return IfElse(Condition(depth - 1), x, Number(depth - 1));
      case 6: return Coalesce({x, Number(depth - 1)});
      case 7: return NullIf(x, Number(depth - 1));
      case 8: return x.Abs().Add(x);
      default: return Text(depth - 1).Length();
    }
  }
  Expr Condition(int depth) {
    const auto x = Number(depth);
    switch (Pick(0, 4)) {
      case 0: return x.Less(Number(depth));
      case 1: return x.Equal(Number(depth));
      case 2: return x.IsNull();
      case 3: return x.Less(Lit(int64_t{4})).And(Number(depth).IsNotNull());
      default: return Text(depth).Equal(LitUtf8("a x"));
    }
  }
  Expr Float(int depth) {
    if (!depth) return Col("f");
    const auto x = Float(depth - 1);
    return Pick(0, 1) ? x.Multiply(x) : IfElse(Condition(depth - 1), x, x.Add(Float(depth - 1)));
  }
  Expr Decimal(int depth) {
    if (!depth) return Col("d");
    const auto x = Decimal(depth - 1);
    return Pick(0, 1) ? x.Add(x) : IfElse(Condition(depth - 1), x, Decimal(depth - 1));
  }
  // Some of these build new bytes, and others only point into those of their operand.
  Expr Text(int depth) {
    if (!depth || !Pick(0, 3)) return Pick(0, 4) ? Col("s") : LitUtf8("bb");
    const auto x = Text(depth - 1);
    switch (Pick(0, 5)) {
      case 0: return x.Upper();
      case 1: return x.Trim();
      case 2: return IfElse(Condition(depth - 1), x, Text(depth - 1));
      case 3: return Coalesce({x, Text(depth - 1)});
      case 4: return x.Lower().Trim();
      default: return NullIf(x, Text(depth - 1));
    }
  }
  std::vector<Expr> Select() {
    return {Number(3).Alias("a"), Number(2).Alias("b"), Float(2).Alias("f"), Decimal(1).Cast(Type::Decimal128(12, 2)).Alias("d"),
            Text(2).Alias("s")};
  }
};

std::string Outcome(const std::function<Batch()>& run) {
  try { return Show(run()); }
  catch (const EngineError& e) { return std::string("error: ") + e.what(); }
}

// The filter of a plan and its outputs, as a stage evaluates them for a batch. Without `same`, the outputs take nothing from the filter.
Batch RunStage(Fixture& f, KernelScratch& scratch, const BoundPlan& plan, const Batch& input, uint64_t begin, uint64_t count, bool same = true) {
  const KeptResults::SameColumns columns(scratch, same);
  std::pmr::vector<uint32_t> chosen(&f.resource);
  const auto rows = SelectRows(scratch, plan, Columns(input), begin, count, chosen, nullptr);
  return Project(f.budget, &f.resource, scratch, plan, Columns(input), begin, count, plan.predicates.empty() || rows.size() == count ? Selection{} : Selection{rows});
}

void SameRowsAndErrors() {
  size_t plans = 0, with_parts = 0, failed = 0, fewer = 0, filtered = 0, handed_on = 0, stages_failed = 0;
  for (uint32_t seed = 0; seed < 1500; ++seed) {
    Random random(seed);
    auto plan = BindInput(kSchema);
    for (int level = random.Pick(1, 3); level-- > 0;) plan = BindSelect(plan, random.Select());
    plan = BindFilter(plan, random.Condition(2));
    plan = BindSelect(plan, {Col("a"), Col("b"), Col("a").Add(Col("b")).Alias("c"), Col("f"), Col("d"), Col("s"), Col("s").Upper().Alias("t")});
    if (plan.upstream) continue;  // Already too long for one stage.
    ++plans;
    const auto parts = RepeatedParts::Find(plan);
    if (!parts) continue;
    ++with_parts;
    Fixture f;
    KernelScratch plain(&f.resource), keeping(&f.resource);
    const bool has_room = random.Pick(0, 3);
    keeping.reuse.reset(new KeptResults(*parts, &f.resource, f.budget->state(), has_room ? uint64_t{1} << 30 : 4096));
    // The same scratch for one batch after the other, as a thread uses it, also after an error.
    for (int batch = 0; batch < 4; ++batch) {
      const auto input = Input(f.budget, random.random);
      const auto begin = static_cast<uint64_t>(random.Pick(0, 9)), count = kRows - begin - random.Pick(0, 9);
      std::vector<uint32_t> rows;
      for (uint32_t i = 0; i < count; ++i) if (random.Pick(0, 2)) rows.push_back(i);
      const auto selection = random.Pick(0, 1) ? Selection{std::span<const uint32_t>(rows)} : Selection{};
      const auto project = [&](KernelScratch& scratch) {
        return Outcome([&] { return Project(f.budget, &f.resource, scratch, plan, Columns(input), begin, count, selection); });
      };
      const auto before = plain.evaluated, before_keeping = keeping.evaluated;
      const auto expected = project(plain);
      CHECK(project(keeping) == expected);
      failed += expected.starts_with("error");
      fewer += keeping.evaluated - before_keeping < plain.evaluated - before;

      std::pmr::vector<uint32_t> chosen(&f.resource), chosen_keeping(&f.resource);
      const auto filter = [&](KernelScratch& scratch, std::pmr::vector<uint32_t>& to) -> std::string {
        try {
          std::string all;
          for (const auto row : SelectRows(scratch, plan, Columns(input), begin, count, to, nullptr)) all += std::to_string(row) + ' ';
          return all;
        } catch (const EngineError& e) { return std::string("error: ") + e.what(); }
      };
      const auto kept = filter(plain, chosen);
      CHECK(filter(keeping, chosen_keeping) == kept);
      filtered += !kept.empty();

      const auto stage = [&](KernelScratch& scratch, bool same) {
        scratch.evaluated = 0;
        return Outcome([&] { return RunStage(f, scratch, plan, input, begin, count, same); });
      };
      const auto rows_of_stage = stage(plain, false);
      CHECK(stage(keeping, false) == rows_of_stage);
      const auto apart = keeping.evaluated;
      CHECK(stage(keeping, true) == rows_of_stage);
      CHECK(keeping.evaluated <= apart || !has_room);  // Without, one result can take the place of another.
      handed_on += keeping.evaluated < apart;
      stages_failed += rows_of_stage.starts_with("error");
    }
  }
  std::cout << plans << " plans, " << with_parts << " with repeated parts; of 4 batches each, " << failed << " failed, "
            << fewer << " took less work, " << filtered << " filters, " << handed_on << " of which handed values on, "
            << stages_failed << " stages failed\n";
  // The comparison means something only if all of this happens often.
  CHECK(with_parts > 500 && failed > 200 && fewer > 1000 && filtered > 1000 && handed_on > 300 && stages_failed > 200);
}

// A result must never serve other rows than those that it was computed for. Values outside of a
// selection are garbage.
void OtherRowsAreComputedAnew() {
  Fixture f;
  std::mt19937 random(1);
  const auto input = Input(f.budget, random);
  const auto dear = Col("a").Abs().Multiply(Col("b"));
  const auto plan = BindSelect(BindInput(kSchema), {dear.Alias("x"), dear.Alias("y"), dear.Alias("z")});
  const auto parts = RepeatedParts::Find(plan);
  CHECK(parts && parts->size() == 1);
  const auto& expr = *plan.values[0];
  std::vector<uint32_t> even, odd;
  for (uint32_t i = 0; i < kRows; ++i) (i % 2 ? odd : even).push_back(i);

  KernelScratch scratch(&f.resource), plain(&f.resource);
  scratch.reuse.reset(new KeptResults(*parts, &f.resource, f.budget->state(), uint64_t{1} << 30));
  const auto* columns = &input;
  const auto read = [&](KernelScratch& from, uint64_t begin, uint64_t count, std::span<const uint32_t> rows) {
    from.next = 0;
    const auto v = Evaluate(from, expr, Columns(*columns), begin, count, Selection{rows});
    std::string all;
    for (const auto row : rows) all += IsValid(v, row) ? std::to_string(static_cast<int64_t>(ReadLane(v, row))) + ' ' : "null ";
    return all;
  };
  {
    const ReuseScope scope(scratch, ReuseScope::Outputs(scratch), 0, kRows, Selection{even});
    CHECK(read(scratch, 0, kRows, even) == read(plain, 0, kRows, even));
    const auto once = scratch.evaluated;
    CHECK(read(scratch, 0, kRows, even) == read(plain, 0, kRows, even));
    CHECK(scratch.evaluated == once);  // This one was kept.
    CHECK(read(scratch, 0, kRows, odd) == read(plain, 0, kRows, odd));
    CHECK(scratch.evaluated > once);
    const auto shifted = std::span<const uint32_t>(even).first(even.size() - 2);
    CHECK(read(scratch, 3, kRows - 3, shifted) == read(plain, 3, kRows - 3, shifted));
  }
  // The next batch can have the same rows by number.
  const auto next = Input(f.budget, random);
  columns = &next;
  CHECK(read(scratch, 0, kRows, even) == read(plain, 0, kRows, even));
}

// What the filter computes for a batch serves the outputs for the same batch, whichever rows are left, and nobody else.
void OutputsReadWhatTheFilterComputed() {
  Fixture f;
  std::mt19937 random(6);
  const auto dear = Col("a").Abs(), text = Col("s").Upper();
  const auto filter = [&](const Expr& condition, std::vector<Expr> outputs) { return BindSelect(BindFilter(BindInput(kSchema), condition), outputs); };
  const auto none = dear.Less(Lit(int64_t{0})), some = dear.Less(Lit(int64_t{5}));
  const auto few = Col("b").Less(Lit(int64_t{7}));
  const auto two = [&](const Expr& one, const Expr& other) { return BindSelect(BindFilter(BindFilter(BindInput(kSchema), one), other), {dear.Alias("x")}); };
  auto again = filter(few.Or(some), {dear.Alias("x")});
  again.predicates.insert(again.predicates.begin(), again.predicates.front()->right);
  struct Case {
    BoundPlan plan;
    uint32_t saved;  // Evaluations in each batch.
  };
  for (const auto& [plan, saved] : std::initializer_list<Case>{
           {filter(dear.GreaterEqual(Lit(int64_t{0})), {dear.Alias("x")}), 1},
           // One of these is saved within the filter, or within the outputs.
           {filter(dear.GreaterEqual(Lit(int64_t{0})).Or(dear.IsNull()), {dear.Alias("x")}), 2},
           {filter(some, {dear.Alias("x"), dear.Add(Col("b")).Alias("y")}), 2},
           {filter(some, {dear.Alias("x"), Col("b").Alias("y")}), 1},
           // The outputs need nothing of a value that they get whole.
           {filter(dear.Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{1})), {dear.Modulo(Lit(int64_t{3})).Alias("x")}), 2},
           // A text can lie in the column or in what was computed.
           {filter(text.Trim().NotEqual(LitUtf8("A")), {text.Trim().Alias("x"), Col("s").Trim().Alias("y")}), 2},
           // The second condition sees only the rows that the first one leaves. So do the outputs.
           {two(few, some), 1},
           {two(some, few), 1},
           // The second arm of an OR does not see the rows that pass by the first one.
           {again, 1},
           // They have nothing in common.
           {filter(some, {Col("s").Lower().Alias("x")}), 0}}) {
    const auto parts = RepeatedParts::Find(plan);
    CHECK(!parts == !saved);
    if (!parts) continue;
    KernelScratch plain(&f.resource), keeping(&f.resource);
    keeping.reuse.reset(new KeptResults(*parts, &f.resource, f.budget->state(), uint64_t{1} << 30));
    for (int batch = 0; batch < 10; ++batch) {
      const auto input = Input(f.budget, random);
      CHECK(Show(RunStage(f, keeping, plan, input, 2, kRows - 3)) == Show(RunStage(f, plain, plan, input, 2, kRows - 3)));
      CHECK(plain.evaluated - keeping.evaluated == saved * (batch + 1));
    }
  }

  // No row is left of the one batch. The next rows with the same numbers are others, and come without a filter.
  const auto plan = filter(none, {dear.Alias("x"), dear.Alias("y")});
  const auto parts = RepeatedParts::Find(plan);
  KernelScratch plain(&f.resource), keeping(&f.resource);
  keeping.reuse.reset(new KeptResults(*parts, &f.resource, f.budget->state(), uint64_t{1} << 30));
  const auto first = Input(f.budget, random), second = Input(f.budget, random);
  CHECK(!RunStage(f, keeping, plan, first, 0, kRows).num_rows());
  CHECK(Show(Project(f.budget, &f.resource, keeping, plan, Columns(second), 0, kRows, {})) ==
        Show(Project(f.budget, &f.resource, plain, plan, Columns(second), 0, kRows, {})));
  // Nor do other rows of the same batch read them. A grouping comes back to the first ones after it has looked for runs.
  const KeptResults::SameColumns same(keeping);
  std::pmr::vector<uint32_t> chosen(&f.resource);
  CHECK(SelectRows(keeping, plan, Columns(first), 0, kRows - 9, chosen, nullptr).empty());
  const auto before = keeping.evaluated;
  for (const auto& [begin, count, evaluations] : {std::array<uint32_t, 3>{9, kRows - 9, 1}, {0, kRows, 2}, {0, kRows - 9, 2}, {3, 5, 3}, {0, kRows - 9, 3}}) {
    CHECK(Show(Project(f.budget, &f.resource, keeping, plan, Columns(first), begin, count, {})) ==
          Show(Project(f.budget, &f.resource, plain, plan, Columns(first), begin, count, {})));
    CHECK(keeping.evaluated - before == evaluations);
  }
}

// Trimmed text points into the bytes that UPPER has built. They must stay as long as the trimmed
// text does, also when nobody else reads them and another result needs their place.
void BorrowedTextStays() {
  Fixture f;
  std::mt19937 random(2);
  const auto upper = Col("s").Upper(), trimmed = upper.Trim(), other = Col("s").Replace("a", "zz");
  std::vector<Expr> outputs{trimmed.Alias("a"), upper.Alias("b"), other.Alias("c"), other.Upper().Alias("d"), trimmed.Alias("e"),
                            other.Alias("f"), trimmed.Alias("g")};
  const auto plan = BindSelect(BindInput(kSchema), outputs);
  const auto parts = RepeatedParts::Find(plan);
  CHECK(parts && parts->size() == 3);
  KernelScratch plain(&f.resource), keeping(&f.resource);
  keeping.reuse.reset(new KeptResults(*parts, &f.resource, f.budget->state(), uint64_t{1} << 30));
  for (int batch = 0; batch < 20; ++batch) {
    const auto input = Input(f.budget, random);
    CHECK(Show(Project(f.budget, &f.resource, keeping, plan, Columns(input), 0, kRows, {})) ==
          Show(Project(f.budget, &f.resource, plain, plan, Columns(input), 0, kRows, {})));
  }
  CHECK(keeping.evaluated < plain.evaluated);
}

// The arms of a CASE work on words of 64 rows and on blocks of 128 or 256. Any number of rows gives the same as every row
// on its own.
void ArmsForAnyNumberOfRows() {
  Fixture f;
  std::mt19937 random(3);
  const auto a = Col("a"), b = Col("b"), d = Col("d"), s = Col("s");
  const auto is = [&](const char* text) { return s.Equal(LitUtf8(text)); };
  const auto number = [](int64_t value) { return Lit(value); };
  const auto choose = [](const std::vector<std::pair<Expr, Expr>>& arms, Expr other) {
    for (auto arm = arms.rbegin(); arm != arms.rend(); ++arm) other = IfElse(arm->first, arm->second, other);
    return other;
  };
  const auto plan = BindSelect(BindInput(kSchema), {
      choose({{is(""), a}, {a.Less(number(3)), number(5)}, {s.IsIn({"b", "cc x", "a x"}), a.Add(b)}}, number(-7)).Alias("numbers"),
      choose({{b.IsNull(), d}, {is(" x"), LitDecimal("0.125")}, {a.Equal(number(4)), d.Add(d)}}, LitNull(Type::Decimal128(12, 2))).Alias("decimals"),
      choose({{is("dd"), s}, {is("a").Not(), s.Upper()}}, LitUtf8("none")).Alias("texts"),
      choose({{a.Less(number(0)), Col("f")}, {is("c").Or(b.Less(number(6))), LitNull(Type::Float64)}}, Col("f").Multiply(Col("f"))).Alias("floats"),
      // Its last value fails for a zero, which no row takes.
      choose({{b.Equal(number(0)), number(0)}, {is("d x"), number(1)}, {b.IsNull(), a}}, a.Modulo(b)).Alias("checked"),
  });
  KernelScratch scratch(&f.resource);
  std::vector<uint64_t> counts{255, 256, 257, 300};
  for (uint64_t count = 1; count <= 130; ++count) counts.push_back(count);
  for (const auto count : counts) {
    constexpr uint64_t kBegin = 3;
    const auto input = Input(f.budget, random, kBegin + count);
    std::vector<uint32_t> most, few;
    for (uint32_t i = 0; i < count; ++i) (i % 3 ? most : few).push_back(i);
    for (const auto* rows : std::initializer_list<const std::vector<uint32_t>*>{nullptr, &most, &few}) {
      const auto show = [&](uint64_t begin, uint64_t n, Selection selection) {
        return Show(Project(f.budget, &f.resource, scratch, plan, Columns(input), begin, n, selection));
      };
      std::vector<std::string> lines(plan.values.size());
      for (uint64_t i = 0; i < count; ++i) {
        if (rows && !std::ranges::binary_search(*rows, i)) continue;
        std::istringstream one(show(kBegin + i, 1, {}));
        for (auto& line : lines) { std::string cell; CHECK(std::getline(one, cell)); line += cell; }
      }
      std::string expected;
      for (const auto& line : lines) expected += line + '\n';
      CHECK(show(kBegin, count, rows ? Selection{std::span<const uint32_t>(*rows)} : Selection{}) == expected);
    }
  }
}

// Also if a query contains the text of a part twice, so that nothing of the two is shared.
void EqualPartsAreFound() {
  const auto input = BindInput(kSchema);
  const auto same = [&](const Expr& a, const Expr& b) {
    return RepeatedParts::Find(BindSelect(input, {a.Alias("x"), b.Alias("y")})) != nullptr;
  };
  const auto replace = [](const char* pattern, const char* with) { return Col("s").RegexpReplace(pattern, with); };
  CHECK(same(replace("a+", "b"), replace("a+", "b")));
  CHECK(!same(replace("a+", "b"), replace("a+", "c")) && !same(replace("a+", "b"), replace("a*", "b")));
  const auto in = [](std::vector<InValue> values) {
    return IfElse(Col("a").IsIn(std::move(values)), Lit(int64_t{1}), Lit(int64_t{0}));
  };
  CHECK(same(in({int64_t{1}, int64_t{5}, int64_t{9}}), in({int64_t{9}, int64_t{1}, int64_t{5}})));
  CHECK(!same(in({int64_t{1}, int64_t{5}, int64_t{9}}), in({int64_t{1}, int64_t{6}, int64_t{9}})));
  CHECK(same(Col("s").Upper(), Col("s").Upper()) && !same(Col("s").Upper(), Col("s").Lower()));
}

void CheapPartsAreNotKept() {
  const auto input = BindInput(kSchema);
  const auto twice = [&](const Expr& e) { return RepeatedParts::Find(BindSelect(input, {e.Alias("x"), e.Alias("y")})); };
  CHECK(!twice(Col("a")) && !twice(Lit(int64_t{1})));
  CHECK(!twice(Col("a").Add(Lit(int64_t{1}))));
  // As price * (1 - discount), which has a loop of its own.
  CHECK(!twice(Col("d").Multiply(LitDecimal("1.00").Subtract(Col("d")))));
  CHECK(twice(Col("a").Modulo(Lit(int64_t{7}))) && twice(Col("s").Upper()));
  // Once in each of a filter and an output is twice too.
  const auto dear = Col("a").Modulo(Lit(int64_t{7})), cheap = Col("a").Add(Lit(int64_t{1}));
  const auto in_both = [&](const Expr& e) { return RepeatedParts::Find(BindSelect(BindFilter(input, e.Less(Lit(int64_t{3}))), {e.Alias("x")})); };
  CHECK(in_both(dear) && !in_both(cheap));
  // The outputs take the whole value, so its parts need not stay as well.
  CHECK(in_both(dear.Abs())->size() == 1);
  CHECK(RepeatedParts::Find(BindFilter(input, dear.Less(dear.Add(Lit(int64_t{3}))))));
}

// Ten results that are all needed at the end. With a small limit the thread keeps some of them and
// computes the others again.
void KeepsNoMoreThanAllowed() {
  std::vector<Expr> outputs;
  for (int64_t i = 0; i < 10; ++i) outputs.push_back(Col("a").Modulo(Lit(i + 3)).Alias("x" + std::to_string(i)));
  for (int64_t i = 0; i < 10; ++i) outputs.push_back(Col("a").Modulo(Lit(i + 3)).Alias("y" + std::to_string(i)));
  const auto plan = BindSelect(BindInput(kSchema), outputs);
  const auto parts = RepeatedParts::Find(plan);
  CHECK(parts && parts->size() == 10);
  std::optional<std::string> expected;
  std::vector<uint32_t> work;
  for (const uint64_t limit : {uint64_t{0}, uint64_t{4000}, uint64_t{1} << 30}) {
    Fixture f;
    std::mt19937 random(3);
    const auto input = Input(f.budget, random);
    KernelScratch scratch(&f.resource);
    scratch.reuse.reset(new KeptResults(*parts, &f.resource, f.budget->state(), limit));
    const auto shown = Show(Project(f.budget, &f.resource, scratch, plan, Columns(input), 0, kRows, {}));
    if (!expected) expected = shown;
    CHECK(shown == *expected);
    work.push_back(scratch.evaluated);
  }
  CHECK(work[0] == 20 && work[1] < 20 && work[1] > 10 && work[2] == 10);
}

// A query that has just enough memory without kept results still has enough with them, also when
// its own output fills that memory. One percent is for small buffers that grow in other steps.
void NeedsNoMoreMemory() {
  constexpr size_t rows = 4096, batches = 6;
  const auto part = [](int64_t i, bool text) {
    return text ? Col("s").Replace("x", std::string(static_cast<size_t>(i + 1), 'y')) : Col("a").Modulo(Lit(i + 3));
  };
  const auto name = [](const char* first, int64_t i) { return first + std::to_string(i); };
  Fixture source;
  std::mt19937 random(4);
  const auto input = Input(source.budget, random, rows);
  for (const bool text : {false, true}) {
    std::vector<Expr> pairs, apart;
    for (int64_t i = 0; i < 10; ++i)
      for (const auto* first : {"x", "y"}) pairs.push_back(part(i, text).Alias(name(first, i)));
    for (const auto* first : {"x", "y"})
      for (int64_t i = 0; i < 10; ++i) apart.push_back(part(i, text).Alias(name(first, i)));
    for (const auto& outputs : {pairs, apart}) {
      const auto plan = BindSelect(BindInput(kSchema), outputs);
      const auto parts = RepeatedParts::Find(plan);
      CHECK(parts && parts->size() == 10);
      // Returns the most bytes in use and the number of evaluated expressions.
      const auto run = [&](uint64_t limit, bool keep) {
        Fixture f(limit);
        KernelScratch scratch(&f.resource);
        if (keep) scratch.reuse.reset(new KeptResults(*parts, &f.resource, f.budget->state(), KeptResultBytes(limit, 1)));
        std::vector<Batch> collected;
        for (size_t i = 0; i < batches; ++i)
          collected.push_back(Project(f.budget, &f.resource, scratch, plan, Columns(input), 0, rows, {}));
        return std::pair{f.budget->state()->ledger->peak_working.load(), scratch.evaluated};
      };
      const auto [enough, all] = run(uint64_t{1} << 30, false);
      uint32_t evaluated = 0;
      for (const uint64_t percent : {101, 105, 125, 150, 200, 300, 500, 1000, 2000})
        evaluated = run(enough * percent / 100, true).second;
      CHECK(all == 20 * batches && evaluated == 10 * batches);
    }
  }
}

// The list of the parts counts as memory of the query, and as a part of what a thread may keep. With thousands of
// parts it can take more than the results would save.
void TheListOfPartsIsCounted() {
  std::vector<Expr> outputs;
  for (int64_t i = 0; i < 2000; ++i)
    for (const auto* first : {"x", "y"}) outputs.push_back(Col("a").Modulo(Lit(i + 3)).Alias(first + std::to_string(i)));
  const auto parts = RepeatedParts::Find(BindSelect(BindInput(kSchema), outputs));
  CHECK(parts && parts->size() == 2000);
  for (const uint64_t limit : {uint64_t{8} << 20, uint64_t{1} << 30}) {
    Fixture f(limit);
    KernelScratch scratch(&f.resource);
    KeptResults::Attach(scratch, *parts, &f.resource, f.budget->state(), 4);
    const auto used = f.budget->state()->Used();
    CHECK(limit == uint64_t{1} << 30 ? scratch.reuse && used > parts->size() * sizeof(Vector) : !scratch.reuse && !used);
  }
}

// Projects batches with kept results in little more memory than that takes without them. That is measured with new
// buffers for each batch, because text takes less if it grows on in a block of the batch before.
void FitsLikeWithout(const std::vector<Expr>& outputs, const std::vector<Batch>& inputs, const std::optional<Expr>& filter = {}) {
  const auto plan = BindSelect(filter ? BindFilter(BindInput(kSchema), *filter) : BindInput(kSchema), outputs);
  const auto parts = RepeatedParts::Find(plan);
  CHECK(parts);
  const auto run = [&](uint64_t limit, bool keep) {
    Fixture f(limit);
    KernelScratch scratch(&f.resource);
    if (keep) scratch.reuse.reset(new KeptResults(*parts, &f.resource, f.budget->state(), KeptResultBytes(limit, 1)));
    uint32_t evaluated = 0;
    for (const auto& input : inputs) {
      RunStage(f, scratch, plan, input, 0, input.num_rows());
      evaluated += std::exchange(scratch.evaluated, 0);
      if (!keep) scratch = KernelScratch(&f.resource);
    }
    return std::pair{f.budget->state()->ledger->peak_working.load(), evaluated};
  };
  const auto [enough, all] = run(uint64_t{1} << 30, false);
  run(enough * 101 / 100, true);
  CHECK(run(uint64_t{1} << 30, true).second < all);
}

// A result is kept when most of the memory is free, and other outputs then take it all.
void KeptResultsGiveWayToOutputs() {
  Fixture source;
  std::mt19937 random(5);
  std::vector<Expr> outputs{Col("a").Modulo(Lit(int64_t{7})).Alias("first")};
  for (int64_t i = 0; i < 80; ++i) outputs.push_back(Col("a").Modulo(Lit(i + 8)).Alias("x" + std::to_string(i)));
  outputs.push_back(Col("a").Modulo(Lit(int64_t{7})).Alias("last"));
  const std::vector<Batch> inputs{Input(source.budget, random, 4096)};
  FitsLikeWithout(outputs, inputs);
  // The same for what the filter has computed.
  outputs.erase(outputs.begin());
  FitsLikeWithout(outputs, inputs, Col("a").Modulo(Lit(int64_t{7})).Less(Lit(int64_t{100})));
}

// The buffers of a batch can be of no use for the next one, which needs the memory for longer texts.
void KeptResultsGiveWayToTheNextBatch() {
  Fixture source;
  std::vector<Batch> inputs;
  for (const size_t length : {200, 3200})
    inputs.push_back(BuildBatch(source.budget, kSchema, 512, [&](size_t c) -> Column {
      if (c != 4) return OutputColumn(source.budget, {"", kSchema.fields[c].type, false, {}}, 512).Finish();
      const std::string all(length + 6, 'x');
      return MakeStrings(source.budget, 512, 4, [&](size_t i) { return StringValue(std::string_view(all).substr(i % 7)); });
    }));
  std::vector<Expr> outputs;
  // The largest texts come first, when nothing has looked at the memory yet.
  for (int64_t i = 5; i >= 0; --i) {
    const auto letter = Col("s").Replace("x", std::string(static_cast<size_t>(i + 1), 'y')).Substr(1, 1);
    outputs.push_back(letter.Alias("a" + std::to_string(i)));
    outputs.push_back(letter.Upper().Alias("b" + std::to_string(i)));
  }
  FitsLikeWithout(outputs, inputs);
}
}  // namespace

int main() {
  try {
    RUN(SameRowsAndErrors());
    RUN(OtherRowsAreComputedAnew());
    RUN(OutputsReadWhatTheFilterComputed());
    RUN(BorrowedTextStays());
    RUN(ArmsForAnyNumberOfRows());
    RUN(EqualPartsAreFound());
    RUN(CheapPartsAreNotKept());
    RUN(KeepsNoMoreThanAllowed());
    RUN(NeedsNoMoreMemory());
    RUN(TheListOfPartsIsCounted());
    RUN(KeptResultsGiveWayToOutputs());
    RUN(KeptResultsGiveWayToTheNextBatch());
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
  return 0;
}
