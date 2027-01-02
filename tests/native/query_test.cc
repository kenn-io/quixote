// SPDX-License-Identifier: MIT
#include "run_test.h"
#include "runtime_factory.h"
#include <algorithm>
#include <atomic>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <iostream>
#include <latch>
#include <limits>
#include <locale>
#include <numbers>
#include <future>
#include <thread>
#include <unordered_set>
#include "test_platform.h"

#include "array_fixture.h"
#include "collected.h"
#include "controlled_source.h"
#include "decimal.h"
#include "grouping.h"
#include "quixote/error.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "query.h"
#include "runtime.h"
#include "kernels.h"
#include "kernels_visit.h"
#include "nested.h"
#include "pipeline.h"
#include "plan_work.h"
#include "range_selection.h"
#include "set_ops.h"
#include "sort.h"
#include "string_ops.h"
#include "utf8.h"

using namespace quixote;
using namespace std::chrono_literals;

void CompletedCollectionDoesNotNeedAnotherWorker() {
  using namespace quixote::detail;
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{3, {}, 8}})}))
      .Select({Col("x").Sum()});
  auto collection = QueryAccess::StartCollect(query);
  CHECK(collection.WaitFor(2s));
  CHECK(runtime->stats().active_reserved_bytes == (1 << 20) && runtime->stats().held_bytes == 0);
  std::latch entered(1), release(1);
  auto busy = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    entered.count_down(); release.wait(); return InvokeResult::Finished;
  });
  entered.wait();
  std::packaged_task<Table()> finish([&] { return collection.Finish(); });
  auto result = finish.get_future();
  std::jthread consumer(std::move(finish));
  const bool completed = result.wait_for(2s) == std::future_status::ready;
  const auto handed_off = runtime->stats();
  // Always release the unrelated task, including when the old handshake fails.
  release.count_down(); busy->Wait(); consumer.join();
  CHECK(completed);
  CHECK(handed_off.active_reserved_bytes == (1 << 20) && handed_off.held_bytes > 0);
  CHECK(Values(result.get()) == (std::vector<Cell>{11}));
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

namespace {
using namespace quixote::detail;

struct MemoryInvocationGate {
  std::latch entered{1}, release{1};
  std::atomic<int> calls{0};
  bool failed = false;
  Invocation Gate(Invocation body) {
    return [this, body = std::move(body)](QueryState& state, std::size_t index) {
      const bool first = ++calls == 1;
      InvokeResult result;
      try { result = body(state, index); }
      catch (...) {
        if (first) { failed = true; entered.count_down(); release.wait(); }
        throw;
      }
      if (first) { entered.count_down(); release.wait(); }
      return result;
    };
  }
};

void FiniteScalarReductionFitsWideBudget() {
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  Schema schema;
  std::vector<Expr> sums;
  for (int i = 0; i < 512; ++i) {
    auto name = "c" + std::to_string(i);
    schema.fields.push_back({name, Type::Int64, true, {}});
    sums.push_back(Col(name).Sum());
  }
  auto owner = std::make_shared<QueryBudget>(RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), 1 << 20);
  const std::array<int64_t, 4> values{99, 3, 0, 8};
  const std::array validity{std::byte{0b00001010}};
  const auto data = Buffer::Copy(owner, std::as_bytes(std::span(values)));
  const auto bitmap = Buffer::Copy(owner, validity);
  auto batch = MakeBatch(owner, schema, 3, std::vector<Column>(512, Column{data, bitmap, 1}));
  ExportBatch(batch);
  owner->Close();
  auto query = session.FromTable(Table::FromBatches(schema, {batch})).Select(std::move(sums));
  auto result = query.Collect({.memory_limit = 128 << 10, .max_contexts = 1});
  bool exhausted = false;
  try { (void)query.Collect({.memory_limit = 16 << 10, .max_contexts = 1}); }
  catch (const EngineError& error) { exhausted = error.code() == ErrorCode::ResourceLimit; }
  CHECK(exhausted);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().imported_logical_bytes == 0);
  runtime->Close();
  CHECK(result.num_rows() == 1 && result.schema().fields.size() == 512);
  for (std::size_t i = 0; i < 512; ++i) CHECK(Values(result, i) == (std::vector<Cell>{11}));
}

void FiniteScalarPublishesInDataInvocation() {
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto input = std::make_shared<Input>(Table::FromBatches(schema,
      {FixtureBatch(schema, {{3, {}, 8}}, 3, true)}));
  auto plan = std::make_shared<BoundPlan>(BindSelect(BindInput(schema), {Col("x").Sum()}));
  auto output = std::make_shared<OutputState>();
  MemoryInvocationGate gate;
  auto query = RuntimeAccess::Start(session,
      gate.Gate(MakePipeline(input, plan, output, true, 1, 1 << 20).invoke), {}, [output] { output->Fail(); });
  gate.entered.wait();
  std::optional<Table> snapshot;
  {
    std::lock_guard lock(output->mutex);
    snapshot = output->table;
  }
  query->Cancel();
  gate.release.count_down();
  bool cancelled = false;
  try { query->Wait(); }
  catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && gate.calls == 1);
  CHECK(snapshot.has_value());
  CHECK(Values(*snapshot) == (std::vector<Cell>{11}));
  snapshot.reset();
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().held_bytes == 0);
}

void CancelledInitializationDoesNotStartADataBatch() {
  using namespace quixote::detail;
  const Schema schema{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 4 << 20);
  auto input = std::make_shared<Input>(Table::FromBatches(schema,
      {FixtureBatch(schema, {std::vector<Cell>(65536, 1), std::vector<Cell>(65536, 2)})}));
  auto plan = std::make_shared<BoundPlan>(BindSelect(
      BindFilter(BindInput(schema), Col("x").Less(Lit(int64_t{512}))),
      {Col("x").Add(Col("y")).Alias("value")}));
  auto output = std::make_shared<OutputState>();
  auto pipeline = MakePipeline(input, plan, output, true, 1, 4 << 20);
  std::latch entered(1), release(1);
  auto result = InvokeResult::Waiting;
  auto query = RuntimeAccess::Start(session,
      [body = std::move(pipeline.invoke), &entered, &release, &result](QueryState& state, std::size_t index) {
        entered.count_down();
        release.wait();
        result = body(state, index);
        return result;
      }, {}, [output] { output->Fail(); });
  entered.wait();
  query->Cancel();
  release.count_down();
  bool cancelled = false;
  try { query->Wait(); }
  catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && result == InvokeResult::Cancelled);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void BoundedMemoryWorkBeforeFault(bool empty, bool cancel) {
  const Schema schema{{{"x", Type::Decimal128(38, 0), false, {}}}, {}};
  std::vector<Batch> batches;
  if (empty) {
    for (int i = 0; i < 1000; ++i) batches.push_back(FixtureBatch(schema, {std::vector<Cell>{}}));
    batches.push_back(FixtureBatch(schema, {{2}}));
  } else {
    batches.push_back(FixtureBatch(schema, {std::vector<Cell>(20000, 1)}));
    std::vector<Cell> tail(20000, 1); tail[12768] = 2;
    batches.push_back(FixtureBatch(schema, {tail}));
  }
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 8 << 20);
  auto plan = std::make_shared<BoundPlan>(BindSelect(BindInput(schema), {
      Col("x").Multiply(LitDecimal("99999999999999999999999999999999999999"))}));
  auto output = std::make_shared<OutputState>();
  MemoryInvocationGate gate;
  auto query = RuntimeAccess::Start(session,
      gate.Gate(MakePipeline(std::make_shared<Input>(Table::FromBatches(schema, std::move(batches))),
          plan, output, true, 1, 8 << 20).invoke), {}, [output] { output->Fail(); });
  gate.entered.wait();
  const bool failed_in_first = gate.failed;
  if (cancel) query->Cancel();
  gate.release.count_down();
  bool expected_error = false;
  try { query->Wait(); }
  catch (const EngineError& e) {
    expected_error = e.code() == (cancel ? ErrorCode::Cancelled : ErrorCode::Invalid);
  }
  CHECK(!failed_in_first && expected_error);
  if (cancel) CHECK(gate.calls == 1);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// CASE and COALESCE read bitmaps that start at any bit, in buffers without a byte to spare.
void ChoicesInBlocks() {
  using detail::Op;
  const auto bit = [](const std::vector<uint8_t>& bits, uint64_t i) { return bits[i / 8] >> (i % 8) & 1; };
  detail::BoundExpr column{Op::Column, Type::Int64, true}, flag{Op::Column, Type::Boolean, true};
  detail::BoundExpr conditional{Op::IfElse, Type::Int64, true}, coalesce{Op::Coalesce, Type::Int64, true};
  conditional.left = std::make_shared<detail::BoundExpr>(flag);
  conditional.right = conditional.otherwise = coalesce.left = coalesce.right = std::make_shared<detail::BoundExpr>(column);
  for (const uint64_t rows : {1, 7, 8, 9, 63, 64, 65, 127, 129, 255, 256, 257, 300, 513}) {
    for (const uint64_t offset : {0, 1, 7, 13}) {
      const auto total = offset + rows;
      std::vector<int64_t> a(total), b(total);
      std::vector<uint8_t> valid_a((total + 7) / 8), valid_b = valid_a, take = valid_a, known = valid_a, errors((rows + 7) / 8);
      for (uint64_t i = 0; i < total; ++i) a[i] = static_cast<int64_t>(i), b[i] = -a[i] - 1;
      const auto fill = [](std::vector<uint8_t>& bits, unsigned seed) { for (auto& byte : bits) byte = static_cast<uint8_t>(seed = seed * 75 + 74); };
      fill(valid_a, 1), fill(valid_b, 2), fill(take, 3), fill(known, 4), fill(errors, 5);
      const auto bytes = [](const auto& values) { return reinterpret_cast<const std::byte*>(values.data()); };
      detail::Vector left{detail::Vector::Integers, bytes(a), valid_a.data(), offset}, right{detail::Vector::Integers, bytes(b), valid_b.data(), offset};
      right.errors = errors.data();
      const detail::Vector condition{detail::Vector::Bitmap, bytes(take), known.data(), offset};
      std::vector<uint32_t> odd;
      for (uint32_t i = 1; i < rows; i += 2) odd.push_back(i);
      for (const bool all : {true, false}) {
        const auto selection = all ? detail::Selection{} : detail::Selection{odd};
        for (const auto* expr : {&conditional, &coalesce}) {
          const bool decide = expr == &conditional;
          detail::KernelScratch::Slot out(std::pmr::new_delete_resource());
          detail::Vector result;
          CHECK(decide ? detail::EvaluateChoice(*expr, condition, left, right, rows, selection, out, result)
                       : detail::EvaluateChoice(*expr, left, right, {}, rows, selection, out, result));
          for (uint64_t i = all ? 0 : 1; i < rows; i += all ? 1 : 2) {
            const auto at = offset + i;
            const bool first = decide ? bit(take, at) && bit(known, at) : bit(valid_a, at);
            const bool failed = !first && bit(errors, i), valid = bit(first ? valid_a : valid_b, at);
            CHECK((result.errors && bits::GetBit(result.errors, i)) == failed);
            CHECK(detail::IsValid(result, i) == (valid || failed));
            if (valid && !failed) CHECK(detail::ReadLane(result, i) == (first ? a[at] : b[at]));
          }
        }
      }
    }
  }
}

}  // namespace

void LiteralQueries() {
  const Schema schema{{{"x", Type::Int64, true, {{"unit", "items"}}},
                        {"y", Type::Int64, true, {}}}, {{"source", "literal"}}};
  auto input = Table::FromBatches(schema, {FixtureBatch(schema,
      {{1, 600, {}, 3}, {10, 20, 30, {}}}, 3, true)});
  auto runtime = MakeTestRuntime();
  Session session(runtime);
  auto query = session.FromTable(input).Filter(Col("x").Less(Lit(int64_t{512})))
      .Select({Col("x").Add(Col("y")).Alias("z")});
  CHECK(Values(query.Collect()) == (std::vector<Cell>{11, {}}));
  CHECK(Values(query.Collect()) == (std::vector<Cell>{11, {}}));
  auto reduced = query.Select({Col("z").Sum().Alias("s"),
                               Col("z").Count().Alias("n"), CountRows().Alias("rows")}).Collect();
  CHECK(reduced.num_rows() == 1);
  CHECK(Values(reduced, 0) == (std::vector<Cell>{11}));
  CHECK(Values(reduced, 1) == (std::vector<Cell>{1}));
  CHECK(Values(reduced, 2) == (std::vector<Cell>{2}));
  CHECK(reduced.schema().metadata == schema.metadata);
  auto alias = session.FromTable(input).Select({Col("x").Alias("renamed")}).Collect();
  CHECK(alias.schema().fields[0].metadata == schema.fields[0].metadata);
  CHECK(alias.schema().fields[0].name == "renamed");
  CHECK(query.Collect().schema().fields[0].metadata.empty());
  auto chained = session.FromTable(input).Select({Col("x").Add(Lit(int64_t{1})).Alias("z")})
      .Filter(Col("z").Less(Lit(int64_t{5}))).Select({Col("z").Add(Lit(int64_t{10}))}).Collect();
  CHECK(Values(chained) == (std::vector<Cell>{12, 14}));
}

// All sizes of a DOUBLE at all scales. The Python tests compare the digits with exact fractions.
void FloatToDecimalSizes() {
  using namespace quixote::detail;
  for (int exponent = 0; exponent < 2047; ++exponent) {
    for (const uint64_t mantissa : {uint64_t{0}, uint64_t{1}, uint64_t{0x8000000000000}, uint64_t{0xfffffffffffff}}) {
      const auto number = std::bit_cast<double>(static_cast<uint64_t>(exponent) << 52 | mantissa);
      for (int scale = 0; scale <= 38; ++scale) {
        const auto type = Type::Decimal128(38, scale);
        Int128 cut = 0, rounded = 0, negative = 0;
        const bool fits = FloatToDecimal(number, type, false, cut);
        if (!fits || !FloatToDecimal(number, type, true, rounded)) {
          CHECK(number >= std::pow(10.0, 38 - scale) * 0.999999999999999);
          continue;
        }
        CHECK(number <= std::pow(10.0, 38 - scale));
        CHECK(rounded - cut == 0 || rounded - cut == 1);
        CHECK(FloatToDecimal(-number, type, true, negative) && negative == -rounded);
        if (!scale) CHECK(cut == static_cast<Int128>(number));
      }
    }
  }
}

void DecimalFloat32Limits() {
  using namespace quixote::detail;
  // Nearest binary32 values for coefficient / 10 and coefficient / 10^38.
  struct Case { Int128 coefficient; uint32_t tenths, scale38; };
  const Case cases[] = {
      {kInt128Min, 0xfd4ccccd, 0xbfd9c7dd},
      {kInt128Max, 0x7d4ccccd, 0x3fd9c7dd},
      {-DecimalPower(38), 0xfcf0bdc2, 0xbf800000},
  };
  for (const auto& test : cases) {
    CHECK(std::bit_cast<uint32_t>(DecimalToFloat32(test.coefficient, 1)) == test.tenths);
    CHECK(std::bit_cast<uint32_t>(DecimalToFloat32(test.coefficient, 38)) == test.scale38);
  }
}

void DecimalFloat64Limits() {
  using namespace quixote::detail;
  struct Case { Int128 coefficient; int scale; double nearest; };
  const Int128 odd = (Int128{1} << 53) + 1;  // Between two values of a double.
  const Case cases[] = {
      {odd * 10, 1, 0x1p53}, {odd * 10 + 1, 1, 0x1p53 + 2}, {odd * 10 - 1, 1, 0x1p53}, {-odd * 10 - 1, 1, -0x1p53 - 2},
      {odd * 5, 1, 0x1p52}, {(odd + 2) * 5, 1, 0x1p52 + 2}, {Int128{1} << 53, 22, 9.007199254740992e-07}, {Int128{1} << 53, 23, 9.007199254740992e-08},
      {DecimalPower(38) - 1, 0, 1e38}, {DecimalPower(38) - 1, 38, 1.}, {1, 38, 1e-38}, {0, 38, 0.},
      {kInt128Min, 0, -0x1p127}, {kInt128Max, 0, 0x1p127}, {kInt128Min, 1, -1.7014118346046923e37}, {kInt128Max, 38, 1.7014118346046923},
  };
  for (const auto& test : cases)
    CHECK(std::bit_cast<uint64_t>(DecimalToFloat64(test.coefficient, test.scale)) == std::bit_cast<uint64_t>(test.nearest));

  // A sum of more than 128 bits: 2^40 times the largest decimal, and the smallest.
  for (const bool negative : {false, true}) {
    DecimalSum sum;
    sum.Add(negative ? 1 - DecimalPower(38) : DecimalPower(38) - 1);
    for (int i = 0; i < 40; ++i) sum.Merge(DecimalSum{sum});
    CHECK(sum.Average(uint64_t{1} << 40, 0) == (negative ? -1e38 : 1e38));
    CHECK(sum.Average(uint64_t{1} << 40, 38) == (negative ? -1. : 1.));
  }
}

void MathKernelTests() {
  // Math kernels C++ entry points: Sqrt, Power, Ln, Log10, Log2, Exp, Sign, Trunc, IntDivide, decimal Modulo.
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  Schema schema{{{"i", Type::Int64, true}, {"j", Type::Int64, true}, {"dec", Type::Decimal128(10, 2), true}}};
  auto batch = FixtureBatch(schema, {
      {17, -17, 0, {}},
      {2, 2, 3, 2},
      {750, -750, 0, {}},
  });
  auto q = session.FromTable(Table::FromBatches(schema, {batch}))
      .Select({Col("i"), Col("j"), Col("dec"),
               Col("i").Cast(Type::Float64).Alias("d")});
  auto sgn_schema = q.Select({Col("i").Sign().Alias("sgn_i")}).schema();
  CHECK(sgn_schema.fields[0].type == Type::Int8);
  auto res = q.Select({
      Col("i").IntDivide(Col("j")).Alias("idiv"),
      Col("i").Sign().Cast(Type::Int64).Alias("sgn_i"),
      Col("d").Sign().Cast(Type::Int64).Alias("sgn_d"),
      Col("dec").Sign().Cast(Type::Int64).Alias("sgn_dec"),
      Col("dec").Trunc(1).Alias("t_dec"),
      Col("i").Trunc(-1).Alias("t_i"),
      Col("dec").Modulo(LitDecimal("2.00")).Alias("mod_dec"),
      Lit(4.0).Sqrt().Alias("sq"),
      Lit(2.0).Power(Lit(3.0)).Alias("pw"),
      Lit(1.0).Ln().Alias("ln1"),
      Lit(100.0).Log10().Alias("l10"),
      Lit(8.0).Log2().Alias("l2"),
      Lit(0.0).Exp().Alias("e0"),
  }).Collect();
  CHECK(Values(res, 0) == (std::vector<Cell>{8, -8, 0, {}}));
  CHECK(Values(res, 1) == (std::vector<Cell>{1, -1, 0, {}}));
  CHECK(Values(res, 2) == (std::vector<Cell>{1, -1, 0, {}}));
  CHECK(Values(res, 3) == (std::vector<Cell>{1, -1, 0, {}}));
  CHECK(Values(res, 4) == (std::vector<Cell>{75, -75, 0, {}}));
  CHECK(Values(res, 5) == (std::vector<Cell>{10, -10, 0, {}}));
  CHECK(Values(res, 6) == (std::vector<Cell>{150, -150, 0, {}}));
  CHECK(std::bit_cast<double>(*Values(res, 7)[0]) == 2.0);
  CHECK(std::bit_cast<double>(*Values(res, 8)[0]) == 8.0);
  CHECK(std::bit_cast<double>(*Values(res, 9)[0]) == 0.0);
  CHECK(std::bit_cast<double>(*Values(res, 10)[0]) == 2.0);
  CHECK(std::bit_cast<double>(*Values(res, 11)[0]) == 3.0);
  CHECK(std::bit_cast<double>(*Values(res, 12)[0]) == 1.0);
  // An integer keeps its type, and rounds to tens or more.
  const auto rounded = q.Select({Col("i").Round(), Col("i").Round(-1), Col("i").Cast(Type::Int8).Round(-2), Col("i").Floor()}).Collect();
  CHECK(rounded.schema().fields[1] == (Field{"round(i, -1)", Type::Int64, true, {}}) && rounded.schema().fields[2].type == Type::Int8);
  CHECK(Values(rounded, 0) == Values(q.Collect(), 0) && Values(rounded, 3) == Values(rounded, 0));
  CHECK(Values(rounded, 1) == (std::vector<Cell>{20, -20, 0, {}}) && Values(rounded, 2) == (std::vector<Cell>{0, 0, 0, {}}));
  // Division by zero and INT64_MIN // -1 fail.
  Schema edge_s{{{"a", Type::Int64, false}, {"b", Type::Int64, false}}};
  auto div0 = session.FromTable(Table::FromBatches(edge_s, {FixtureBatch(edge_s, {{7}, {0}})}));
  bool threw = false;
  try { (void)div0.Select({Col("a").IntDivide(Col("b"))}).Collect(); } catch (const EngineError&) { threw = true; }
  CHECK(threw);
  auto ovf = session.FromTable(Table::FromBatches(edge_s, {FixtureBatch(edge_s, {{INT64_MIN}, {-1}})}));
  threw = false;
  try { (void)ovf.Select({Col("a").IntDivide(Col("b"))}).Collect(); } catch (const EngineError&) { threw = true; }
  CHECK(threw);
  // So does a rounded number that leaves its type.
  threw = false;
  try { (void)ovf.Select({Col("a").Round(-1)}).Collect(); } catch (const EngineError& e) { threw = e.code() == ErrorCode::Invalid; }
  CHECK(threw);
}

void MathFunctionAndBitTests() {
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  Schema schema{{{"i", Type::Int64, true}, {"j", Type::Int64, true}}};
  auto q = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{12, -12, 0, {}}, {10, 3, 5, 1}})}));
  auto bits = q.Select({
      Col("i").BitwiseAnd(Col("j")).Alias("and"),
      Col("i").BitwiseOr(Col("j")).Alias("or"),
      Col("i").BitwiseXor(Col("j")).Alias("xor"),
      Col("i").BitwiseNot().Alias("not"),
      Col("i").ShiftRight(Col("j")).Alias("right"),
      Col("j").ShiftLeft(Lit(int64_t{4})).Alias("left"),
      Col("i").Gcd(Col("j")).Alias("gcd"),
      Col("i").Lcm(Col("j")).Alias("lcm"),
  }).Collect();
  CHECK(Values(bits, 0) == (std::vector<Cell>{8, 0, 0, {}}));
  CHECK(Values(bits, 1) == (std::vector<Cell>{14, -9, 5, {}}));
  CHECK(Values(bits, 2) == (std::vector<Cell>{6, -9, 5, {}}));
  CHECK(Values(bits, 3) == (std::vector<Cell>{-13, 11, -1, {}}));
  CHECK(Values(bits, 4) == (std::vector<Cell>{0, -2, 0, {}}));
  CHECK(Values(bits, 5) == (std::vector<Cell>{160, 48, 80, 16}));
  CHECK(Values(bits, 6) == (std::vector<Cell>{2, 3, 5, {}}));
  CHECK(Values(bits, 7) == (std::vector<Cell>{60, 12, 0, {}}));

  // Each function at a point where its value is known.
  const double half_pi = std::numbers::pi / 2;
  const std::vector<std::pair<Expr, double>> functions = {
      {Lit(half_pi).Sin(), 1}, {Lit(0.0).Cos(), 1}, {Lit(half_pi / 2).Tan(), 1}, {Lit(half_pi / 2).Cot(), 1},
      {Lit(1.0).Asin(), half_pi}, {Lit(0.0).Acos(), half_pi}, {Lit(1.0).Atan(), half_pi / 2},
      {Lit(1.0).Atan2(Lit(-1.0)), 3 * half_pi / 2}, {Lit(1.0).Sinh(), 1.1752011936438014},
      {Lit(1.0).Cosh(), 1.5430806348152437}, {Lit(1.0).Tanh(), 0.7615941559557649},
      {Lit(1.1752011936438014).Asinh(), 1}, {Lit(1.5430806348152437).Acosh(), 1}, {Lit(0.7615941559557649).Atanh(), 1},
      {Lit(-27.0).Cbrt(), -3}, {Lit(half_pi).Degrees(), 90}, {Lit(180.0).Radians(), 2 * half_pi}};
  for (const auto& [function, expected] : functions) {
    const auto result = q.Select({function.Alias("x")}).Collect();
    CHECK(result.schema().fields[0].type == Type::Float64);
    CHECK(std::abs(std::bit_cast<double>(*Values(result, 0)[0]) - expected) < 1e-12);
  }
  const auto infinity = Lit(std::numeric_limits<double>::infinity());
  const auto tests = q.Select({infinity.IsInfinite().Alias("a"), infinity.IsFinite().Alias("b"),
                               infinity.Subtract(infinity).IsNan().Alias("c")}).Collect();
  CHECK(Values(tests, 0)[0] == 1 && Values(tests, 1)[0] == 0 && Values(tests, 2)[0] == 1);

  // Bits that would be lost, and a result that is too large, are errors.
  for (const auto& bad : {Col("i").ShiftLeft(Lit(int64_t{1})), Lit(int64_t{1} << 62).ShiftLeft(Col("j")), Lit(int64_t{INT64_MAX}).Lcm(Col("j"))}) {
    bool threw = false;
    try { (void)q.Select({bad.Alias("x")}).Collect(); } catch (const EngineError&) { threw = true; }
    CHECK(threw);
  }
}

void GreatestLeastTests() {
  // Greatest / Least C++ entry points.
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  Schema schema{{{"a", Type::Int64, true}, {"b", Type::Int64, true}, {"c", Type::Int64, true}}};
  auto batch = FixtureBatch(schema, {
      {1, {}, {}, 10},
      {5, 2, {}, 4},
      {3, 7, {}, {}},
  });
  auto q = session.FromTable(Table::FromBatches(schema, {batch}));
  auto res = q.Select({
      Greatest({Col("a"), Col("b"), Col("c")}).Alias("g"),
      Least({Col("a"), Col("b"), Col("c")}).Alias("l"),
  }).Collect();
  CHECK(Values(res, 0) == (std::vector<Cell>{5, 7, {}, 10}));
  CHECK(Values(res, 1) == (std::vector<Cell>{1, 2, {}, 4}));
  bool threw = false;
  try { (void)Greatest({Col("a")}); } catch (const EngineError&) { threw = true; }
  CHECK(threw);
  threw = false;
  try { (void)Least({}); } catch (const EngineError&) { threw = true; }
  CHECK(threw);
}

void DateFunctionTests() {
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  Schema schema{{{"y", Type::Int64, true}, {"d", Type::Int64, false}}};
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{2024, 1969, {}}, {29, 28, 1}})}));
  const auto date = MakeDate(Col("y"), Lit(int64_t{2}), Col("d"));
  const auto stamp = MakeTimestamp(Col("y"), Lit(int64_t{2}), Col("d"), Lit(int64_t{23}), Lit(int64_t{59}), Lit(60.0));
  const auto time = MakeTime(Col("d").Modulo(Lit(int64_t{24})), Lit(int64_t{1}), Lit(2.5));
  const std::string iso = "%Y-%m-%d";
  auto result = query.Select({
      date.Strftime(iso).Equal(LitUtf8("2024-02-29")).Alias("formatted"),
      // 60 seconds after 23:59 on the last day of February is the first of March.
      stamp.Strftime("%j %H").Alias("text").Equal(LitUtf8("061 00")).Alias("rolled"),
      date.Strftime(iso).Strptime(iso).Cast(Type::Date32).Equal(date).Alias("parsed"),
      LitUtf8("x").TryStrptime(iso).IsNull().Alias("no_match"),
      time.DateDiff("millisecond", LitTicks(0, Type::Time(TimeUnit::Micro))).Alias("millis"),
  }).Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{1, 0, {}}));
  CHECK(Values(result, 1) == (std::vector<Cell>{1, 0, {}}));
  CHECK(Values(result, 2) == (std::vector<Cell>{1, 1, {}}));
  CHECK(Values(result, 3) == (std::vector<Cell>{1, 1, 1}));
  CHECK(Values(result, 4) == (std::vector<Cell>{18062500, 14462500, 3662500}));
  const auto fails = [&](auto&& build) {
    try { (void)query.Select({build()}).Collect(); } catch (const EngineError& e) { return e.code() == ErrorCode::Invalid; }
    return false;
  };
  CHECK(fails([] { return Col("y").Cast(Type::Date32).Strftime("%Q"); }));
  CHECK(fails([] { return LitUtf8("x").Strptime("%Y"); }));
  CHECK(fails([] { return MakeDate(Lit(int64_t{2023}), Lit(int64_t{2}), Lit(int64_t{29})); }));
  CHECK(fails([] { return MakeTime(Lit(int64_t{24}), Lit(int64_t{0}), Lit(0.0)); }));
}

void TryCastTests() {
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4 << 20);

  // Non-nullable Int64 -> Int8, nullable Int64 -> Int8, and Utf8 -> Int8 (truncating / strict integer text).
  Schema schema{{{"n", Type::Int64, false}, {"m", Type::Int64, true}, {"s", Type::Utf8, true}}};
  const std::array<int64_t, 4> n_vals{10, 1000, -129, -128};
  const std::array<int64_t, 4> m_vals{5, 0, 200, -1};
  const std::array<std::byte, 1> m_valid{std::byte{0b1101}};  // row 1 is null
  const std::array<StringValue, 4> s_vals{"42", "2.5", "bad", "999"};
  std::vector<Column> cols{
      Column{Buffer::Copy(budget, std::as_bytes(std::span(n_vals)))},
      Column{Buffer::Copy(budget, std::as_bytes(std::span(m_vals))),
             Buffer::Copy(budget, std::as_bytes(std::span(m_valid)))},
      MakeStrings(budget, 4, 4, [&](size_t i) { return s_vals[i]; }),
  };
  auto batch = MakeBatch(budget, schema, 4, cols);
  auto q = session.FromTable(Table::FromBatches(schema, {batch}));
  auto res = q.Select({
      Col("n").TryCast(Type::Int8).Cast(Type::Int64).Alias("c_n"),
      Col("m").TryCast(Type::Int8).Cast(Type::Int64).Alias("c_m"),
      Col("s").TryCast(Type::Int8).Cast(Type::Int64).Alias("c_s"),
  }).Collect();
  CHECK(res.schema().fields[0].nullable);
  CHECK(res.schema().fields[1].nullable);
  CHECK(res.schema().fields[2].nullable);
  CHECK(Values(res, 0) == (std::vector<Cell>{10, {}, {}, -128}));
  CHECK(Values(res, 1) == (std::vector<Cell>{5, {}, {}, -1}));
  CHECK(Values(res, 2) == (std::vector<Cell>{42, {}, {}, {}}));

  // Inner expression errors still propagate through TryCast.
  bool threw = false;
  try {
    (void)q.Select({Col("n").Modulo(Lit(int64_t{0})).TryCast(Type::Int8)}).Collect();
  } catch (const EngineError&) {
    threw = true;
  }
  CHECK(threw);
}

void CastsBetweenTextAndBytes() {
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  const std::array<StringValue, 4> bytes{"abc", std::string_view("\xff\0", 2), "\xc3\xa4 and more than twelve", ""};
  const Schema schema{{{"b", Type::Binary(), false}}};
  const std::vector columns{MakeStrings(budget, bytes.size(), 4, [&](size_t i) { return bytes[i]; })};
  const auto query = session.FromTable(Table::FromBatches(schema, {MakeBatch(budget, schema, bytes.size(), columns)}));
  for (const auto text : {Type::Utf8, Type::LargeUtf8()}) {
    const auto result = query.Select({Col("b").TryCast(text).Alias("s"), Col("b").TryCast(text).Cast(Type::Binary()).Alias("b"),
                                      Col("b").TryCast(text).IsNull().Alias("n")}).Collect();
    CHECK(result.schema().fields[0].type == text && result.schema().fields[0].nullable);
    CHECK(result.schema().fields[1].type == Type::Binary());
    CHECK(Values(result, 2) == (std::vector<Cell>{0, 1, 0, 0}));
    for (const size_t column : {0, 1})
      for (const size_t row : {0, 2, 3}) CHECK(StringAt(Columns(result.batches()[0])[column], row) == bytes[row]);
    bool threw = false;
    try {
      (void)query.Select({Col("b").Cast(text)}).Collect();
    } catch (const EngineError& error) {
      threw = std::string_view(error.what()).find("not valid UTF-8") != std::string_view::npos;
    }
    CHECK(threw);
  }
}

// A text or its bytes with 64-bit offsets, cast to 32-bit ones. The values point into memory that is only reserved, and
// what is too long is found from its offsets, so nobody reads or copies the 2 GiB.
void CastsToNarrowOffsets(bool binary) {
  const Type wide = binary ? Type::LargeBinary() : Type::LargeUtf8(), narrow = binary ? Type::Binary() : Type::Utf8;
  const auto literal = [&](std::string_view text) { return binary ? LitBinary(text) : LitUtf8(text); };
  constexpr int64_t kLong = int64_t{1} << 31;
  constexpr size_t kReserved = size_t{kLong} + 1;
  struct Reserved {
    ~Reserved() { munmap(data, kReserved); }
    void* data = mmap(nullptr, kReserved, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  };
  const auto reserved = std::make_shared<Reserved>();
  CHECK(reserved->data != MAP_FAILED);
  static_cast<char*>(reserved->data)[kLong] = 'x';
  // Long values get batches of their own unless there is far more memory. Nobody takes that much.
  const auto runtime = Runtime::Make({.cpu_threads = 1, .memory_limit = uint64_t{1} << 40, .kept_memory_limit = 0});
  Session session(runtime, uint64_t{1} << 39);
  // The rows from `first` on of a column with these offsets, beside whether each one is the last.
  const auto rows = [&](std::vector<int64_t> ends, std::vector<uint8_t> valid = {}, size_t first = 0) {
    const auto ledger = std::make_shared<MemoryLedger>();
    const auto own = [&](auto values) {
      const auto kept = std::make_shared<decltype(values)>(std::move(values));
      return Buffer::Import(ledger, kept, std::as_bytes(std::span(*kept)));
    };
    const size_t count = ends.size() - 1 - first;
    const Column texts{Buffer::Import(ledger, reserved, {static_cast<const std::byte*>(reserved->data), kReserved}),
                       valid.empty() ? Buffer{} : own(std::move(valid)), first, 0, own(std::move(ends)), 8};
    const Column last{own(std::vector<uint8_t>{static_cast<uint8_t>(1u << (count - 1))}), {}, 0};
    const Schema schema{{{"v", wide, true}, {"last", Type::Boolean, false}}};
    const auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
    return session.FromTable(Table::FromBatches(schema, {MakeBatch(budget, schema, count, std::vector{texts, last})}));
  };
  // The texts of a column with 32-bit offsets.
  const auto texts = [&](const Table& table, size_t column = 0) {
    CHECK(table.schema().fields[column].type == narrow);
    std::vector<std::optional<std::string>> out;
    for (const auto& batch : table.batches())
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        const auto text = StringAt(Columns(batch)[column], r);
        out.push_back(text ? std::optional<std::string>(*text) : std::nullopt);
      }
    return out;
  };
  using Texts = std::vector<std::optional<std::string>>;
  const auto cast = Col("v").Cast(narrow), try_cast = Col("v").TryCast(narrow);
  const auto error = [](const Query& query) -> std::string {
    try { (void)query.Collect(); } catch (const EngineError& e) { return e.what(); }
    return "none";
  };

  // A short value can lie behind 2 GiB.
  const auto behind = rows({0, kLong, kLong + 1}, {}, 1);
  CHECK(texts(behind.Select({cast}).Collect()) == Texts{"x"} && texts(behind.Select({try_cast}).Collect()) == Texts{"x"});
  // One that is too long is an error where its row is read, and NULL for TryCast. Its neighbors stay as they are.
  const auto both = rows({0, kLong, kLong + 1});
  CHECK(error(both.Select({cast})) == "byte data exceeds 32-bit offsets");
  CHECK(texts(both.Select({try_cast}).Collect()) == (Texts{{}, "x"}));
  CHECK(texts(rows({0, 0, 0, 0, kLong, kLong + 1, kLong + 1}, {0b011011}, 1).Select({try_cast}).Collect()) == (Texts{"", {}, {}, "x", {}}));
  const auto chosen = both.Select({IfElse(Col("last"), cast, literal("")).Alias("a"), Coalesce({literal("ok"), cast}).Alias("b")}).Collect();
  CHECK(texts(chosen, 0) == (Texts{"", "x"}) && texts(chosen, 1) == (Texts{"ok", "ok"}));
  // Also where nobody builds the narrow column.
  CHECK(error(both.Select({IfElse(Lit(true), cast, literal("ok")).ByteLength()})) == "cast overflow: a value does not fit " + narrow.ToString());
  // Each of these fits, and both together do not, whatever the memory.
  const auto halves = rows({0, kLong / 2, kLong});
  CHECK(texts(halves.Select({IfElse(Lit(false), cast, literal("ok"))}).Collect()) == (Texts{"ok", "ok"}));
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  std::string together;
  try { (void)MakeStrings(budget, 2, 4, [&](size_t) -> StringValue { return std::string_view(static_cast<const char*>(reserved->data), kLong / 2); }); }
  catch (const EngineError& e) { together = e.what(); }
  CHECK(together == "byte data exceeds 32-bit offsets");
  // A limit that gives each of two values a batch of its own avoids that. Here they are short.
  const auto batches = [&](uint64_t limit) {
    std::vector<uint64_t> out;
    auto stream = rows({0, 1 << 16, 2 << 16}).Select({try_cast}).Stream({.memory_limit = limit});
    while (const auto batch = stream.Next()) out.push_back(batch->num_rows());
    return out;
  };
  CHECK(batches(32 << 20) == std::vector<uint64_t>{2});
  CHECK(batches(1 << 20) == (std::vector<uint64_t>{1, 1}));
}

void CastsOfNestedValues() {
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  const std::array<StringValue, 5> words{"1", "300", {}, "x", "-7"};
  const std::array<int32_t, 5> ends{0, 2, 2, 4, 5};
  const auto from = Type::List(Type::Utf8);
  const Schema schema{{{"i", Type::Int64, false}, {"l", from, false}}};
  const std::array<int64_t, 4> rows{0, 1, 2, 3};
  Column lists;
  lists.offsets = Buffer::Copy(budget, std::as_bytes(std::span(ends)));
  lists.children = NestedColumns::Make(budget, from, words.size(), [&](size_t) {
    return MakeStrings(budget, words.size(), 4, [&](size_t i) { return words[i]; });
  });
  const std::vector columns{Column{Buffer::Copy(budget, std::as_bytes(std::span(rows)))}, lists};
  const auto query = session.FromTable(Table::FromBatches(schema, {MakeBatch(budget, schema, rows.size(), columns)}));

  // The lists are ['1', '300'], [], [NULL, 'x'] and ['-7'].
  const auto cast = Col("l").TryCast(Type::LargeList(Type::Int8));
  const auto result = query.Select({cast.Alias("cast"), cast.ListLength().Alias("size"), cast.ListElement(0).Cast(Type::Int64).Alias("first"),
                                    cast.ListElement(1).Cast(Type::Int64).Alias("second")}).Collect();
  CHECK(result.schema().fields[0].type == Type::LargeList(Type::Int8));
  CHECK(Values(result, 1) == (std::vector<Cell>{2, 0, 2, 1}));
  CHECK(Values(result, 2) == (std::vector<Cell>{1, {}, {}, -7}));
  CHECK(Values(result, 3) == (std::vector<Cell>{{}, {}, {}, {}}));

  // A value that does not fit only matters in a row that is read.
  const auto strict = Col("l").Cast(Type::List(Type::Int16));
  CHECK(Values(query.Filter(Col("i").NotEqual(Lit(int64_t{2}))).Select({strict.ListLength()}).Collect()) ==
        (std::vector<Cell>{2, 0, 1}));
  const auto fails = [&](const Expr& expr, std::string_view message) {
    try {
      (void)query.Select({expr}).Collect();
    } catch (const EngineError& error) {
      return std::string_view(error.what()).find(message) != std::string_view::npos;
    }
    return false;
  };
  CHECK(fails(strict, "a string cannot be converted to int16"));
  CHECK(fails(Col("l").Cast(Type::Int64), "cannot cast list"));
  CHECK(fails(Col("l").Cast(Type::Map(Type::Utf8, Type::Utf8)), "cannot cast list"));
  CHECK(fails(Col("l").Cast(Type::List({"item", Type::Utf8, false})), "'item' can be null"));
}

void ListsOfValues() {
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  const Schema schema{{{"x", Type::Int64, false}, {"y", Type::Int64, true}}};
  const auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1, 2, 3}, {10, {}, 30}})}));
  const auto pair = ListPack({Col("x"), Col("y")});
  const auto result = query.Select({pair.ListLength().Alias("n"), pair.ListElement(1).Alias("y"), pair.ListContains(Lit(int64_t{30})).Alias("has"),
                                    ListPack({pair, ListPack({Col("x")})}).ListElement(-1).ListElement(0).Alias("x"),
                                    IfElse(Col("x").Less(Lit(int64_t{3})), pair, ListPack({Col("x").Add(Lit(int64_t{5}))})).ListElement(-1).Alias("last")}).Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{2, 2, 2}) && Values(result, 1) == (std::vector<Cell>{10, {}, 30}));
  CHECK(Values(result, 2) == (std::vector<Cell>{0, 0, 1}) && Values(result, 3) == (std::vector<Cell>{1, 2, 3}));
  CHECK(Values(result, 4) == (std::vector<Cell>{10, {}, 8}));
  // A slice of a slice starts where that one does.
  const auto four = ListPack({Col("x"), Col("y"), Lit(int64_t{7}), Lit(int64_t{8})});
  const auto slices = query.Select({four.SliceRange(1, -1).ListLength(), four.SliceRange(Col("x").Subtract(Lit(int64_t{1}))).ListElement(0),
                                    four.SliceRange(1).SliceRange(1).ListElement(0),
                                    four.SliceRange(3, 3).ListLength()}).Collect();
  CHECK(Values(slices, 0) == (std::vector<Cell>{2, 2, 2}) && Values(slices, 1) == (std::vector<Cell>{1, {}, 7}));
  CHECK(Values(slices, 2) == (std::vector<Cell>{7, 7, 7}) && Values(slices, 3) == (std::vector<Cell>{0, 0, 0}));
  // No column of the input is a list. An aggregate of lists asks for their type nevertheless.
  const auto ends = query.Select({pair.Min().Alias("a"), pair.Max().Alias("b")})
                        .Select({Col("a").ListElement(1), Col("b").ListElement(0)}).Collect();
  CHECK(Values(ends, 0) == std::vector<Cell>{10} && Values(ends, 1) == std::vector<Cell>{3});
  // The parts of a string, from a computed one as well.
  using detail::ExprAccess;
  const auto text = ExprAccess::Split(Col("x").Cast(Type::Utf8).Concat(LitUtf8(",b,,")), LitUtf8(","));
  const auto parts = query.Select({text.ListLength(), text.ListElement(0).Cast(Type::Int64), text.ListElement(-1).ByteLength(),
                                   ExprAccess::Split(LitUtf8("abc"), LitUtf8("")).ListLength()}).Collect();
  CHECK(Values(parts, 0) == (std::vector<Cell>{4, 4, 4}) && Values(parts, 1) == (std::vector<Cell>{1, 2, 3}));
  CHECK(Values(parts, 2) == (std::vector<Cell>{0, 0, 0}) && Values(parts, 3) == (std::vector<Cell>{3, 3, 3}));
  // An error of an element counts only in a row that is read.
  const auto quotient = ListPack({Lit(int64_t{10}).IntDivide(Col("x").Subtract(Lit(int64_t{1})))}).ListElement(0);
  CHECK(Values(query.Filter(Lit(int64_t{1}).Less(Col("x"))).Select({quotient}).Collect()) == (std::vector<Cell>{10, 5}));
  bool threw = false;
  try { (void)query.Select({quotient}).Collect(); } catch (const EngineError&) { threw = true; }
  CHECK(threw);
  // No values give a list of Int32, which a cast makes any other.
  const auto none = query.Select({ListPack({}).Alias("a"), ListPack({}).Cast(Type::LargeList(Type::Utf8)).Alias("b")});
  CHECK(none.schema().fields[0].type == Type::List(Type::Int32) && none.schema().fields[1].type == Type::LargeList(Type::Utf8));
  CHECK(none.Collect().num_rows() == 3);
}

// Lists that a query makes, as columns of its result, which another query reads.
void ComputedListsAreColumns() {
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  const Schema schema{{{"x", Type::Int64, false}, {"y", Type::Int64, true}}};
  std::vector<Cell> xs, ys;
  for (int64_t x = 0; x < 100; ++x) xs.push_back(x), ys.push_back(x % 7 ? Cell{x + 1} : Cell{});
  const auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {xs, ys}, 3)}));
  const auto pair = ListPack({Col("x"), Col("y")});
  const auto text = detail::ExprAccess::Split(Col("x").Cast(Type::Utf8).Concat(LitUtf8(",,")).Concat(Col("y").Cast(Type::Utf8)), LitUtf8(","));
  for (const bool filtered : {false, true}) {
    const auto rows = filtered ? query.Filter(Col("x").Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{1}))) : query;
    const auto lists = rows.Select({pair.Alias("pair"), pair.Cast(Type::LargeList(Type::Int8)).Alias("narrow"), text.Alias("text"),
                                    pair.Cast(Type::List(Type::Utf8)).SliceRange(1).Alias("tail"),
                                    ListPack({Col("y").IsNull(), Lit(true)}).Alias("flags")}).Collect();
    const auto number = [](const Expr& value) { return value.Cast(Type::Int64); };
    std::vector<Expr> reads{
        Col("pair").ListElement(0), Col("pair").ListElement(1), number(Col("narrow").ListElement(0)), number(Col("narrow").ListElement(1)),
        Col("text").ListLength(), number(Col("text").ListElement(0)), number(Col("text").ListElement(2)), number(Col("tail").ListElement(0)),
        number(Col("flags").ListElement(0)), Col("tail").ListLength()};
    for (size_t i = 0; i < reads.size(); ++i) reads[i] = reads[i].Alias("c" + std::to_string(i));
    const auto back = session.FromTable(lists).Select(reads).Collect();
    std::vector<Cell> x, y, none, one, three;
    for (int64_t i = 0; i < 100; ++i) {
      if (filtered && i % 3 != 1) continue;
      x.push_back(i), y.push_back(ys[i]), none.push_back(!ys[i]), one.push_back(1);
      three.push_back(ys[i] ? Cell{3} : Cell{});  // A text with a NULL is NULL.
    }
    CHECK(Values(back, 0) == x && Values(back, 1) == y && Values(back, 2) == x && Values(back, 3) == y && Values(back, 4) == three);
    for (size_t i = 0; i < x.size(); ++i) CHECK(Values(back, 5)[i] == (y[i] ? x[i] : Cell{}));
    CHECK(Values(back, 6) == y && Values(back, 7) == y && Values(back, 8) == none && Values(back, 9) == one);
  }
}

// Structs and lists of lists that a query makes from stored and computed values, which another query reads.
void ComputedStructsAreColumns() {
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  const Schema schema{{{"x", Type::Int64, false}, {"y", Type::Int64, true}}};
  std::vector<Cell> xs, ys;
  for (int64_t x = 0; x < 100; ++x) xs.push_back(x), ys.push_back(x % 7 ? Cell{x + 1} : Cell{});
  const auto numbers = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {xs, ys}, 3)}));
  const auto text = Col("y").Cast(Type::Utf8);
  const auto pair = StructPack({{"a", Col("y")}, {"b", text}});
  // First the stored columns: a list, a struct, and a list of such structs.
  const auto stored = session.FromTable(numbers.Select({Col("x"), Col("y"), ListPack({Col("x"), Col("y"), Col("x")}).Alias("l"), pair.Alias("s"),
                                                        ListPack({pair, pair}).Alias("p")}).Collect());
  const auto even = Col("x").Modulo(Lit(int64_t{2})).Equal(Lit(int64_t{0}));
  for (const bool filtered : {false, true}) {
    const auto rows = filtered ? stored.Filter(Col("x").Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{1}))) : stored;
    const auto made = rows.Select({
        StructPack({{"a", Col("x")}, {"l", Col("l").SliceRange(1)}, {"s", pair}}).Alias("mixed"),
        ListPack({Col("l"), ListPack({Col("x").Add(Lit(int64_t{1}))})}).Alias("lists"),
        IfElse(even, Col("s"), pair).Alias("choice"),
        IfElse(even, Col("p"), ListPack({pair, Col("s")})).Alias("structs")}).Collect();
    std::vector<Expr> reads{
        Col("mixed").StructField("a"), Col("mixed").StructField("l").ListElement(0), Col("mixed").StructField("l").ListElement(1),
        Col("mixed").StructField("s").StructField("b").Cast(Type::Int64), Col("lists").ListElement(0).ListElement(1),
        Col("lists").ListElement(1).ListElement(0).Subtract(Lit(int64_t{1})), Col("choice").StructField("a"),
        Col("choice").StructField("b").Cast(Type::Int64), Col("structs").ListElement(0).StructField("a"),
        Col("structs").ListElement(1).StructField("b").Cast(Type::Int64)};
    for (size_t i = 0; i < reads.size(); ++i) reads[i] = reads[i].Alias("c" + std::to_string(i));
    const auto back = session.FromTable(made).Select(reads).Collect();
    std::vector<Cell> x, y;
    for (int64_t i = filtered; i < 100; i += filtered ? 3 : 1) x.push_back(i), y.push_back(ys[i]);
    const std::vector<bool> is_x{true, false, true, false, false, true, false, false, false, false};
    for (size_t i = 0; i < is_x.size(); ++i) CHECK(Values(back, i) == (is_x[i] ? x : y));
  }
}

// The lengths of a foreign list column whose first row is not at the start of a
// byte of the bitmap. No buffer has a byte more than its rows need, so a memory
// checker sees a read behind it, and the offsets are not aligned.
void LengthsOfAForeignListColumn() {
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({1, 1, 64ULL << 20});
  Session session(runtime, 16ULL << 20);
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4 << 20);
  const auto type = Type::List(Type::Int64);
  const Schema schema{{{"l", type, true}}};
  const auto import = [&](std::shared_ptr<std::vector<std::byte>> bytes, size_t skip) {
    return Buffer::Import(ledger, bytes, std::span(*bytes).subspan(skip));
  };
  for (const uint64_t first : {0, 3, 7}) {
    for (const uint64_t rows : {1, 5, 8, 61}) {
      const auto end = first + rows;
      auto bitmap = std::make_shared<std::vector<std::byte>>((end + 7) / 8);
      auto offsets = std::make_shared<std::vector<std::byte>>(1 + (end + 1) * sizeof(int32_t));
      std::vector<Cell> expected;
      int32_t elements = 0;
      for (uint64_t row = 0; row <= end; ++row) {
        std::memcpy(offsets->data() + 1 + row * sizeof(int32_t), &elements, sizeof(int32_t));
        if (row == end) break;
        const bool valid = row % 3 != 1;
        const int32_t length = row * 5 % 7;
        if (valid) (*bitmap)[row / 8] |= std::byte(1 << row % 8);
        if (row >= first) expected.push_back(valid ? Cell{length} : Cell{});
        elements += length;
      }
      Column lists;
      lists.offset = first;
      lists.validity = import(bitmap, 0);
      lists.offsets = import(offsets, 1);
      lists.children = NestedColumns::Make(budget, type, elements, [&](size_t) {
        return Column{MutableBuffer::Allocate(budget, elements * sizeof(int64_t)).Freeze()};
      });
      const auto query = session.FromTable(Table::FromBatches(schema, {MakeBatch(budget, schema, rows, std::vector{lists})}));
      CHECK(Values(query.Select({Col("l").ListLength()}).Collect()) == expected);
    }
  }
}

void DecimalQueries() {
  using namespace std::chrono;
  const auto decimal = Type::Decimal128(15, 2);
  const Schema schema{{{"quantity", decimal, true, {}}, {"price", decimal, true, {}},
                        {"discount", decimal, true, {}}, {"day", Type::Date32, true, {}}}, {}};
  auto batch = FixtureBatch(schema, {
      {2300, 100, 100, 100, 100, 100, 2400, {}, 100, 100, 100},
      {10000, 20000, 90000, 90000, 90000, 90000, 90000, 90000, {}, 90000, 90000},
      {5, 7, 6, 6, 4, 8, 6, 6, 6, {}, 6},
      {8766, 9130, 8765, 9131, 8766, 8766, 8766, 8766, 8766, 8766, {}}}, 3, true);
  auto runtime = MakeTestRuntime({2, 1, 16 << 20}); Session session(runtime, 4 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {batch}));
  auto selected = input.Filter(Lit(sys_days{year{1994}/1/1}).LessEqual(Col("day")))
      .Filter(Col("day").Less(Lit(sys_days{year{1995}/1/1})))
      .Filter(LitDecimal("0.05").LessEqual(Col("discount")))
      .Filter(Col("discount").LessEqual(LitDecimal("0.07")))
      .Filter(Col("quantity").Less(LitDecimal("24")));
  auto revenue = Col("price").Multiply(Col("discount"));
  auto result = selected.Select({revenue.Sum().Alias("revenue"), CountRows()}).Collect();
  CHECK(result.schema().fields[0].type == Type::Decimal128(38, 4));
  CHECK(Values(result) == (std::vector<Cell>{190000}) && Values(result, 1) == (std::vector<Cell>{3}));
  auto empty = selected.Filter(Col("quantity").Less(LitDecimal("-1")))
      .Select({revenue.Sum(), CountRows()}).Collect();
  CHECK(Values(empty) == (std::vector<Cell>{{}}) && Values(empty, 1) == (std::vector<Cell>{0}));
  auto grouped = selected.GroupBy({Col("day")}, {revenue.Sum()}).Collect();
  CHECK(grouped.schema().fields[1].type == Type::Decimal128(38, 4));
  auto days = Values(grouped), sums = Values(grouped, 1);
  CHECK(days.size() == 2);
  for (std::size_t i = 0; i < days.size(); ++i)
    CHECK((days[i] == 8766 && sums[i] == 50000) || (days[i] == 9130 && sums[i] == 140000));
  for (auto expression : {LitDecimal("99999999999999999999999999999999999999").Add(LitDecimal("1")),
                          LitDecimal("99999999999999999999999999999999999999").Multiply(LitDecimal("2"))}) {
    bool rejected = false;
    try { (void)input.Select({expression}).Collect(); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
    CHECK(rejected);
  }
  const auto large = LitDecimal("18000000000000000000000000000000000000");
  const auto cancel = LitDecimal("-9000000000000000000000000000000000000.0");
  for (auto expression : {large.Add(cancel), cancel.Add(large)}) {
    const auto sum = input.Select({expression}).Collect();
    CHECK(sum.schema().fields[0].type == Type::Decimal128(38, 1));
    detail::Int128 value; std::memcpy(&value, detail::Columns(sum.batches()[0])[0].values.data(), 16);
    CHECK(value == detail::Int128{9000000000000000000LL} * 10000000000000000000ULL);
  }
  // The magnitude of this number does not fit in a signed 64-bit integer.
  const Schema smallest{{{"x", Type::Decimal128(19, 0), false, {}}}, {}};
  const auto least = session.FromTable(Table::FromBatches(smallest, {FixtureBatch(smallest, {{INT64_MIN}})}));
  const auto magnitude = -detail::Int128{INT64_MIN};
  for (const auto& [expression, expected] : std::vector<std::pair<Expr, detail::Int128>>{
           {Col("x").Abs(), magnitude}, {Col("x").Floor(), -magnitude}, {Col("x").Ceil(), -magnitude},
           {Col("x").Round(-1), -magnitude - 2}, {Col("x").Trunc(-2), -magnitude + 8}}) {
    const auto rounded = least.Select({expression}).Collect();
    detail::Int128 value; std::memcpy(&value, detail::Columns(rounded.batches()[0])[0].values.data(), 16);
    CHECK(value == expected);
  }
  const Schema nullable{{{"y", Type::Decimal128(38, 0), true, {}}}, {}};
  auto null_input = session.FromTable(Table::FromBatches(nullable, {FixtureBatch(nullable, {{{}}}, 3, true)}));
  const auto overflow = LitDecimal("99999999999999999999999999999999999999").Multiply(LitDecimal("2"));
  for (auto expression : {overflow.Add(Col("y")), Col("y").Add(overflow)}) {
    CHECK(Values(null_input.Select({expression}).Collect()) == (std::vector<Cell>{{}}));
    CHECK(Values(null_input.Select({expression.Less(LitDecimal("0"))}).Collect()) == (std::vector<Cell>{{}}));
  }
}

void Dates() {
  using namespace std::chrono;
  const Schema schema{{{"day", Type::Date32, true, {}}, {"value", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 16 << 20});
  Session session(runtime, 4 << 20);
  auto batch = FixtureBatch(schema, {{-1, 8766, {}, 9130, 9131, 8766}, {9, 5, 7, 8, 10, 2}}, 3, true);
  auto query = session.FromTable(Table::FromBatches(schema, {batch}));
  auto selected = query.Filter(Lit(sys_days{year{1994}/1/1}).LessEqual(Col("day")))
      .Filter(Col("day").Less(Lit(sys_days{year{1995}/1/1})));
  auto dates = selected.Select({Col("day")}).Collect();
  CHECK(dates.schema().fields[0].type == Type::Date32);
  CHECK(Values(dates) == (std::vector<Cell>{8766, 9130, 8766}));
  CHECK(Values(selected.Select({Col("value").Sum()}).Collect()) == (std::vector<Cell>{15}));
  auto grouped = selected.GroupBy({Col("day")}, {Col("value").Sum()}).Collect();
  auto keys = Values(grouped), sums = Values(grouped, 1);
  CHECK(grouped.schema().fields[0].type == Type::Date32 && keys.size() == 2);
  for (std::size_t i = 0; i < keys.size(); ++i)
    CHECK((keys[i] == 8766 && sums[i] == 7) || (keys[i] == 9130 && sums[i] == 8));
  CHECK(Values(query.Select({Col("day").LessEqual(Lit(sys_days{}))}).Collect()) ==
        (std::vector<Cell>{1, 0, {}, 0, 0, 0}));
  CHECK(Values(query.Select({Lit(sys_days{days{-1}})}).Collect()) ==
        (std::vector<Cell>{-1, -1, -1, -1, -1, -1}));
  for (auto invalid : {Col("day").Sum(), Col("day").Add(Col("day")),
                       Col("day").Equal(Lit(int64_t{0}))}) {
    bool rejected = false;
    try { query.Select({invalid}); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Type; }
    CHECK(rejected);
  }
  if constexpr (sizeof(days::rep) > 4) {
    for (const int64_t outside : {-2147483649LL, 2147483648LL}) {
      bool rejected = false;
      try { (void)Lit(sys_days{days{outside}}); }
      catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
      CHECK(rejected);
    }
  }
  // Date32 <-> Timestamp, Timestamp -> Time, and Temporal <-> Utf8 casts.
  const Schema cast_schema{{{"d", Type::Date32, true, {}},
                            {"raw_ts", Type::Int64, true, {}}},
                           {}};
  auto cast_batch = FixtureBatch(cast_schema, {{-1, 0, {}, 19783}, {-1, 0, {}, 86400000000LL * 19783 + 3661500000LL}});
  auto cast_q = session.FromTable(Table::FromBatches(cast_schema, {cast_batch}));
  auto ts = Col("raw_ts").Cast(Type::TimestampUs());
  auto cast_res = cast_q.Select({
      ts.Cast(Type::Date32).Alias("ts_to_d"),
      Col("d").Cast(Type::TimestampUs()).Alias("d_to_ts"),
      ts.Cast(Type::Time(TimeUnit::Micro)).Alias("ts_to_tm"),
      Col("d").Cast(Type::Utf8).Cast(Type::Date32).Alias("d_rt"),
      ts.Cast(Type::Utf8).Cast(Type::TimestampUs()).Alias("ts_rt"),
  }).Collect();
  CHECK(Values(cast_res, 0) == (std::vector<Cell>{-1, 0, {}, 19783}));
  CHECK(Values(cast_res, 1) == (std::vector<Cell>{-86400000000LL, 0, {}, 86400000000LL * 19783}));
  CHECK(Values(cast_res, 2) == (std::vector<Cell>{86399999999LL, 0, {}, 3661500000LL}));
  CHECK(Values(cast_res, 3) == (std::vector<Cell>{-1, 0, {}, 19783}));
  CHECK(Values(cast_res, 4) == (std::vector<Cell>{-1, 0, {}, 86400000000LL * 19783 + 3661500000LL}));
  // Check formatted text directly, not only via round-trip.
  auto fmt_res = cast_q.Select({
      Col("d").Cast(Type::Utf8).Equal(LitUtf8("1969-12-31")).Alias("d_eq"),
      ts.Cast(Type::Utf8).Equal(LitUtf8("1969-12-31 23:59:59.999999")).Alias("ts_eq"),
  }).Collect();
  CHECK(Values(fmt_res, 0) == (std::vector<Cell>{1, 0, {}, 0}));
  CHECK(Values(fmt_res, 1) == (std::vector<Cell>{1, 0, {}, 0}));
  // Overflow on Date32 -> Timestamp(ns) fails.
  const Schema far_schema{{{"d", Type::Date32, false, {}}}, {}};
  auto far_q = session.FromTable(Table::FromBatches(far_schema, {FixtureBatch(far_schema, {{-719162}})}));
  bool overflowed = false;
  try { (void)far_q.Select({Col("d").Cast(Type::Timestamp(TimeUnit::Nano))}).Collect(); }
  catch (const EngineError& error) { overflowed = error.code() == ErrorCode::Invalid; }
  CHECK(overflowed);
  // Date parts (dow, isodow, doy, week, quarter, epoch) and week/quarter truncation.
  // Days: -1 = 1969-12-31 (Wed), 0 = 1970-01-01 (Thu), 19723 = 2024-01-01 (Mon), 20088 = 2024-12-31 (Tue, ISO week 1 of 2025).
  const Schema part_schema{{{"d", Type::Date32, true, {}}}, {}};
  auto part_q = session.FromTable(Table::FromBatches(part_schema, {FixtureBatch(part_schema, {{-1, 0, {}, 19723, 20088}})}));
  auto parts = part_q.Select({
      Col("d").DayOfWeek().Alias("dow"),
      Col("d").IsoDayOfWeek().Alias("isodow"),
      Col("d").DayOfYear().Alias("doy"),
      Col("d").Week().Alias("week"),
      Col("d").Quarter().Alias("q"),
      Col("d").Epoch().Alias("ep"),
      Col("d").DateTrunc("week").Alias("tw"),
      Col("d").DateTrunc("quarter").Alias("tq"),
  }).Collect();
  CHECK(Values(parts, 0) == (std::vector<Cell>{3, 4, {}, 1, 2}));
  CHECK(Values(parts, 1) == (std::vector<Cell>{3, 4, {}, 1, 2}));
  CHECK(Values(parts, 2) == (std::vector<Cell>{365, 1, {}, 1, 366}));
  CHECK(Values(parts, 3) == (std::vector<Cell>{1, 1, {}, 1, 1}));
  CHECK(Values(parts, 4) == (std::vector<Cell>{4, 1, {}, 1, 4}));
  CHECK(Values(parts, 5) == (std::vector<Cell>{std::bit_cast<int64_t>(-86400.0), std::bit_cast<int64_t>(0.0), {},
                                               std::bit_cast<int64_t>(19723.0 * 86400.0), std::bit_cast<int64_t>(20088.0 * 86400.0)}));
  CHECK(Values(parts, 6) == (std::vector<Cell>{-3, -3, {}, 19723, 20087}));
  CHECK(Values(parts, 7) == (std::vector<Cell>{-92, 0, {}, 19723, 19997}));
  // DateTrunc('week') / ('quarter') at INT32_MIN overflows cleanly.
  auto min_q = session.FromTable(Table::FromBatches(part_schema, {FixtureBatch(part_schema, {{INT32_MIN}})}));
  for (const char* u : {"week", "quarter"}) {
    bool overflowed = false;
    try { (void)min_q.Select({Col("d").DateTrunc(u)}).Collect(); }
    catch (const EngineError& error) { overflowed = error.code() == ErrorCode::Invalid; }
    CHECK(overflowed);
  }
}

void IntervalsAndDateDiff() {
  const Schema schema{{
      {"d", Type::Date32, true, {}},
      {"d2", Type::Date32, true, {}},
      {"raw_ts", Type::Int64, true, {}},
      {"raw_ts2", Type::Int64, true, {}},
  }, {}};
  auto runtime = MakeTestRuntime({2, 1, 16 << 20});
  Session session(runtime, 4 << 20);
  // 2024-01-31 = 19753, 2023-01-31 = 19388, 2024-02-29 = 19782, 1969-12-31 = -1.
  auto batch = FixtureBatch(
      schema,
      {{19753, 19388, 19782, -1, {}},
       {19782, 19416, 20147, 0, {}},
       {19753LL * 86400000000LL + 3600000000LL, 0, -1, 19782LL * 86400000000LL, {}},
       {19754LL * 86400000000LL, 5400000000LL, 1, 19782LL * 86400000000LL + 1000LL, {}}},
      0, true);
  auto q = session.FromTable(Table::FromBatches(schema, {batch}));
  auto ts = Col("raw_ts").Cast(Type::TimestampUs());
  auto ts2 = Col("raw_ts2").Cast(Type::TimestampUs());
  auto table = q.Select({
      Col("d").DateAddInterval("month", Lit(int64_t{1})).Alias("m1"),
      Col("d").DateAddInterval("year", Lit(int64_t{1})).Alias("y1"),
      Col("d").DateAddInterval("minute", Lit(int64_t{90})).Alias("min90"),
      ts.DateAddInterval("minute", Lit(int64_t{90})).Alias("ts_min90"),
      Col("d2").DateDiff("month", Col("d")).Alias("dm"),
      Col("d2").DateDiff("week", Col("d")).Alias("dw"),
      ts2.DateDiff("hour", ts).Alias("dh"),
      ts2.DateDiff("microsecond", ts).Alias("dus"),
  }).Collect();
  CHECK(table.schema().fields[0].type == Type::Date32);
  CHECK(table.schema().fields[2].type == Type::TimestampUs());
  CHECK(table.schema().fields[3].type == Type::TimestampUs());
  CHECK(Values(table, 0) == (std::vector<Cell>{19782, 19416, 19811, 30, {}}));
  CHECK(Values(table, 1) == (std::vector<Cell>{20119, 19753, 20147, 364, {}}));
  CHECK(Values(table, 4) == (std::vector<Cell>{1, 1, 12, 1, {}}));
  CHECK(Values(table, 5) == (std::vector<Cell>{4, 4, 52, 0, {}}));
  CHECK(Values(table, 6) == (std::vector<Cell>{23, 1, 1, 0, {}}));
  CHECK(Values(table, 7) == (std::vector<Cell>{82800000000LL, 5400000000LL, 2, 1000, {}}));

  // Non-literal Int32 count column via Cast, plus invalid unit and type errors.
  auto counts = q.Select({
      Col("d").DateAddInterval("month", Col("d2").DateDiff("month", Col("d")).Cast(Type::Int32)).Alias("dyn"),
  }).Collect();
  CHECK(Values(counts, 0) == (std::vector<Cell>{19782, 19416, 20147, 30, {}}));

  bool bad_unit = false;
  try { (void)Col("d").DateAddInterval("century", Lit(int64_t{1})); }
  catch (const EngineError& err) { bad_unit = err.code() == ErrorCode::Invalid; }
  CHECK(bad_unit);
  bool bad_diff_unit = false;
  try { (void)Col("d").DateDiff("decade", Col("d2")); }
  catch (const EngineError& err) { bad_diff_unit = err.code() == ErrorCode::Invalid; }
  CHECK(bad_diff_unit);
  bool bad_type = false;
  try { (void)q.Select({Col("raw_ts").DateAddInterval("day", Lit(int64_t{1}))}); }
  catch (const EngineError& err) { bad_type = err.code() == ErrorCode::Type; }
  CHECK(bad_type);
  bool bad_diff_type = false;
  try { (void)q.Select({Col("d").DateDiff("day", Col("raw_ts"))}); }
  catch (const EngineError& err) { bad_diff_type = err.code() == ErrorCode::Type; }
  CHECK(bad_diff_type);
}

void Multiplication() {
  const Schema schema{{{"x", Type::Int64, true, {}}, {"y", Type::Int64, true, {}},
                        {"b", Type::Boolean, false, {}}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 16 << 20});
  Session session(runtime, 4 << 20);
  // The largest product and the smallest one fit.
  constexpr auto quarter = int64_t{1} << 62;
  auto input = FixtureBatch(schema, {{2, {}, -3, 4, INT64_MIN, quarter - 3, 4294967296LL},
      {5, 9, -7, {}, 1, 2, -1073741824LL}, {1, 1, 1, 1, 1, 1, 1}}, 7, true);
  auto query = session.FromTable(Table::FromBatches(schema, {input}));
  auto product = Col("x").Multiply(Col("y"));
  CHECK(Values(query.Select({product}).Collect()) ==
        (std::vector<Cell>{10, {}, 21, {}, INT64_MIN, INT64_MAX - 5, -quarter}));
  CHECK(Values(query.Filter(product.Less(Lit(int64_t{20}))).Select({product}).Collect()) ==
        (std::vector<Cell>{10, INT64_MIN, -quarter}));
  CHECK(Values(query.Select({Col("x").Add(Lit(int64_t{1})).Multiply(Col("y"))
      .Add(Lit(int64_t{3}))}).Collect()) ==
        (std::vector<Cell>{18, {}, 17, {}, INT64_MIN + 4, INT64_MAX, -quarter - 1073741821LL}));
  CHECK(Values(query.Select({product.Sum()}).Collect()) ==
        (std::vector<Cell>{25 - quarter}));
  CHECK(Values(query.GroupBy({Col("b")}, {product.Sum()}).Collect(), 1) ==
        (std::vector<Cell>{25 - quarter}));
  bool rejected = false;
  try { query.Select({Col("b").Multiply(Col("b"))}); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::Type; }
  CHECK(rejected);
  bool overflow = false;
  try { query.Select({product.Multiply(Col("y"))}).Collect(); }
  catch (const EngineError& error) { overflow = error.code() == ErrorCode::Invalid; }
  CHECK(overflow);

  const Schema dense{{{"x", Type::Int64, false, {}}}, {}};
  for (const std::size_t rows : {0, 32769}) {
    auto batch = FixtureBatch(dense, {std::vector<Cell>(rows, 3)}, 1, true);
    auto output = session.FromTable(Table::FromBatches(dense, {batch}))
        .Select({Lit(int64_t{-7}).Multiply(Col("x"))}).Collect({{}, 2});
    CHECK(output.num_rows() == rows);
    for (auto value : Values(output)) CHECK(value == -21);
  }
}

void NullsOverflowAndBoundaries() {
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime();
  Session session(runtime);
  for (auto input : {std::vector<Cell>{}, std::vector<Cell>{{}, {}}}) {
    auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {input})}));
    auto result = query.Select({Col("x").Sum().Alias("s"), Col("x").Count().Alias("n")}).Collect();
    CHECK(Values(result, 0) == (std::vector<Cell>{{}}));
    CHECK(Values(result, 1) == (std::vector<Cell>{0}));
  }
  const auto most = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{INT64_MAX, 1}})}));
  for (const auto& value : {Col("x").Add(Lit(int64_t{1})), Col("x").Sum()}) {
    bool rejected = false;
    try { most.Select({value}).Collect(); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
    CHECK(rejected);
  }
  for (std::size_t rows : {0, 1, 32767, 32768, 32769}) {
    auto input = FixtureBatch(schema, {std::vector<Cell>(rows, 1)}, 1, true);
    auto query = session.FromTable(Table::FromBatches(schema, {input}))
        .Filter(Col("x").Equal(Lit(int64_t{1}))).Select({Col("x").Add(Lit(int64_t{2}))});
    auto result = query.Collect();
    CHECK(result.num_rows() == rows);
    for (const auto value : Values(result)) CHECK(value == 3);
  }
  const Schema boolean{{{"b", Type::Boolean, true, {}}, {"x", Type::Int64, false, {}}}, {}};
  auto data = FixtureBatch(boolean, {{1, 0, {}, 1, 0, 1, {}, 1, 0}, {7, 9, 11, 13, 15, 17, 19, 21, 23}}, 7, true);
  auto q = session.FromTable(Table::FromBatches(boolean, {data}));
  CHECK(Values(q.Filter(Col("b")).Select({Col("x")}).Collect()) == (std::vector<Cell>{7, 13, 17, 21}));
  CHECK(Values(q.Select({Col("b").Equal(Lit(true))}).Collect()) ==
        (std::vector<Cell>{1, 0, {}, 1, 0, 1, {}, 1, 0}));
  CHECK(Values(q.Select({Col("b").Count()}).Collect()) == (std::vector<Cell>{7}));
}

void NestedBatchExpressions() {
  // Both branches need temporaries. Slices, nulls and multiple morsels catch
  // incorrect scratch reuse, bitmap offsets and selection-index rebinding.
  const Schema schema{{{"x", Type::Int64, true, {}}, {"y", Type::Int64, true, {}},
                       {"b", Type::Boolean, true, {}}}, {}};
  const std::vector<std::vector<Cell>> pattern{
      {1, 2, {}, 4, 5, 6, 7, 8, 9}, {10, {}, 30, 40, 50, 60, {}, 80, 90},
      {1, 0, 1, {}, 0, 1, 0, 1, {}}};
  std::vector<std::vector<Cell>> columns(3);
  std::vector<Cell> expected_z, expected_b;
  for (int i = 0; i < 4097; ++i) {
    for (int c = 0; c < 3; ++c) columns[c].insert(columns[c].end(), pattern[c].begin(), pattern[c].end());
    expected_z.insert(expected_z.end(), {14, 47, 58, 69});
    expected_b.insert(expected_b.end(), {0, {}, 1, 0});
  }
  auto runtime = MakeTestRuntime({4, 1, 32 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns, 7, true)}));
  auto filtered = input.Filter(Col("x").Add(Lit(int64_t{1})).Less(Lit(int64_t{9})))
      .Filter(Col("y").Add(Lit(int64_t{2})).Less(Lit(int64_t{65})));
  auto z = Col("x").Add(Lit(int64_t{1})).Add(Col("y").Add(Lit(int64_t{2})));
  for (std::size_t contexts : {1, 4}) {
    auto result = filtered.Select({z.Alias("z"), Col("b").Equal(Lit(false)).Alias("b"),
                                  Lit(true).Alias("literal")}).Collect({.max_contexts = contexts});
    CHECK(Values(result, 0) == expected_z);
    CHECK(Values(result, 1) == expected_b);
    CHECK(Values(result, 2) == std::vector<Cell>(16388, 1));
    auto reduced = filtered.Select({z.Sum(), Col("b").Count(), CountRows()})
        .Collect({.max_contexts = contexts});
    CHECK(Values(reduced, 0) == (std::vector<Cell>{770236}));
    CHECK(Values(reduced, 1) == (std::vector<Cell>{12291}));
    CHECK(Values(reduced, 2) == (std::vector<Cell>{16388}));
  }
  auto small = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, pattern, 3, true)}));
  CHECK(Values(small.Select({Col("x").Less(Lit(int64_t{6})).Equal(Col("b"))}).Collect()) ==
        (std::vector<Cell>{1, 0, {}, {}, 0, 0, 1, 0, {}}));
  CHECK(Values(small.Filter(Lit(false)).Select({z.Sum()}).Collect()) == (std::vector<Cell>{{}}));
}

void RequiredFilterProjection() {
  using namespace quixote::detail;
  const auto low = std::numeric_limits<int64_t>::min();
  const auto high = std::numeric_limits<int64_t>::max();
  const Schema schema{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}},
                       {"p", Type::Int64, false, {}}}, {}};
  // The sum of the fourth row does not fit, but the filter leaves it out.
  const std::vector<std::vector<Cell>> input{
      {high - 1, 10, -30, low, 5, -9, 42, 0, high - 1, 10, -30, low, 5, -9, 42, 0, high - 1},
      {1, 3, 8, -1, 7, 9, -42, -5, 1, 3, 8, -1, 7, 9, -42, -5, 1},
      {-1, high, -1, high, -1, high, -1, high, -1, high, -1, high, -1, high, -1, high, -1}};
  const std::vector<Cell> wanted{high, -22, 12, 0, high, -22, 12, 0, high};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto owner = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  for (std::size_t offset = 0; offset < 8; ++offset) {
    for (std::size_t count = 0; count <= input[0].size(); ++count) {
      auto batch = FixtureBatch(schema, {
          {input[0].begin(), input[0].begin() + count},
          {input[1].begin(), input[1].begin() + count},
          {input[2].begin(), input[2].begin() + count}}, offset, true);
      auto columns = std::vector<Column>(Columns(batch).begin(), Columns(batch).end());
      // Most fixtures carry all-valid bitmaps even for required fields.
      for (auto& column : columns) column.validity = {};
      auto table = Table::FromBatches(schema, {MakeBatch(owner, schema, count, columns)});
      const std::vector<Cell> expected(wanted.begin(), wanted.begin() + (count + 1) / 2);
      for (const auto& predicate : {Col("p").Less(Lit(int64_t{0})), Col("p").Equal(Lit(int64_t{-1}))}) {
        auto query = session.FromTable(table).Filter(predicate)
            .Select({Col("y").Add(Col("x")).Alias("z")});
        CHECK(Values(query.Collect({{}, 1})) == expected);
        auto stream = query.Stream({{}, 1});
        std::vector<Batch> retained;
        while (auto next = stream.Next()) retained.push_back(std::move(*next));
        const auto output_schema = stream.schema();
        stream.Close();
        CHECK(Values(Table::FromBatches(output_schema, std::move(retained))) == expected);
      }
    }
  }
}

void IntegerSelectionMasks() {
  using namespace quixote::detail;
  const Schema schema{{{"x", Type::Int64, true, {}}, {"row", Type::Int64, false, {}}}, {}};
  const auto low = std::numeric_limits<int64_t>::min();
  auto runtime = MakeTestRuntime();
  Session session(runtime);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  for (bool nullable : {false, true}) {
    std::vector<Cell> values, rows, expected;
    // Every eight-row selection mask, including empty/full groups and signed extrema.
    for (unsigned mask = 0; mask < 256; ++mask) {
      for (unsigned lane = 0; lane < 8; ++lane) {
        const auto row = values.size();
        rows.push_back(row);
        if (nullable && row % 7 == 0) values.push_back({});
        else {
          const bool match = mask & (1U << lane);
          values.push_back(match ? low : std::numeric_limits<int64_t>::max());
          if (match) expected.push_back(row);
        }
      }
    }
    for (std::size_t offset : {0, 3}) {
      for (std::size_t tail = 0; tail < 8; ++tail) {
        const auto count = values.size() - tail;
        auto batch = FixtureBatch(schema,
            {std::vector<Cell>(values.begin(), values.begin() + count),
             std::vector<Cell>(rows.begin(), rows.begin() + count)}, offset, true);
        std::array<Column, 2> columns{Columns(batch)[0], Columns(batch)[1]};
        if (!nullable) columns[0].validity = {};
        auto input = session.FromTable(Table::FromBatches(schema,
            {MakeBatch(budget, schema, count, columns)}));
        const std::vector<Cell> wanted(expected.begin(),
            std::lower_bound(expected.begin(), expected.end(), Cell(count)));
        for (const auto& predicate : {Col("x").Less(Lit(int64_t{0})), Col("x").Equal(Lit(low))}) {
          auto query = input.Filter(predicate).Select({Col("row")});
          CHECK(Values(query.Collect()) == wanted);
          CHECK(Values(query.Filter(Col("row").Less(Lit(int64_t{16}))).Collect()) ==
                (std::vector<Cell>{8}));
        }
      }
    }
  }
}

void NullableSelectionTails() {
  using namespace quixote::detail;
  const auto low = std::numeric_limits<int64_t>::min();
  const auto high = std::numeric_limits<int64_t>::max();
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  const std::vector<Cell> pattern{{}, low, 0, {}, high, -1, 0, {}, low,
                                 {}, low, 0, {}, high, -1, 0, {}, low};
  const std::array<std::vector<uint32_t>, 2> matches{{{1, 2, 5, 6, 8, 10, 11, 14, 15, 17}, {2, 6, 11, 15}}};
  const std::array plans{BindFilter(BindInput(schema), Col("x").Less(Lit(int64_t{1}))),
                         BindFilter(BindInput(schema), Col("x").Equal(Lit(int64_t{0})))};
  // The fixture has exact-sized validity and unaligned value allocations.
  // Null payloads are zero, so both predicates require validity masking.
  // Every bit offset, short prefix/tail and partial final byte is exercised.
  for (std::size_t offset = 0; offset < 8; ++offset) {
    for (std::size_t begin = 0; begin < 8; ++begin) {
      for (std::size_t count = 0; count <= pattern.size() - begin; ++count) {
        auto batch = FixtureBatch(schema,
            {std::vector<Cell>(pattern.begin(), pattern.begin() + begin + count)}, offset, true);
        for (std::size_t p = 0; p < plans.size(); ++p) {
          KernelScratch scratch(std::pmr::get_default_resource());
          std::pmr::vector<uint32_t> selection;
          const auto actual = SelectRows(scratch, plans[p], Columns(batch), begin, count, selection, nullptr);
          std::vector<uint32_t> expected;
          for (auto row : matches[p])
            if (row >= begin && row < begin + count) expected.push_back(row - begin);
          CHECK(std::vector<uint32_t>(actual.begin(), actual.end()) == expected);
        }
      }
    }
  }
}

void SelectionAcrossBatches() {
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  for (bool nullable : {false, true}) {
    const Schema schema{{{"x", Type::Int64, nullable, {}}, {"row", Type::Int64, false, {}}}, {}};
    std::vector<Cell> rejected(32768, 600), sparse = rejected, rows(32768, 0);
    if (nullable) rejected[123] = sparse[123] = {};
    sparse.front() = 2; sparse.back() = 4;
    rows.front() = 21; rows.back() = 22;
    std::vector<Batch> batches{
        FixtureBatch(schema, {rejected, rows}),
        FixtureBatch(schema, {{1, 600, 3}, {11, 12, 13}}, 3, true),
        FixtureBatch(schema, {sparse, rows}),
        FixtureBatch(schema, {{600}, {31}}),
        FixtureBatch(schema, {{5}, {41}})};
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    if (!nullable) for (auto& batch : batches) {
      std::array<Column, 2> columns{Columns(batch)[0], Columns(batch)[1]};
      columns[0].validity = {};
      batch = MakeBatch(budget, schema, batch.num_rows(), columns);
    }
    auto query = session.FromTable(Table::FromBatches(schema, std::move(batches)))
        .Filter(Col("x").Less(Lit(int64_t{512}))).Select({Col("row")});
    // One context reuses its selection across large, small, sparse and empty batches.
    CHECK(Values(query.Collect({{}, 1})) == (std::vector<Cell>{11, 13, 21, 22, 41}));
    CHECK(Values(query.Filter(Col("row").Less(Lit(int64_t{30}))).Collect({{}, 1})) ==
          (std::vector<Cell>{11, 13, 21, 22}));
    CHECK(Values(query.Select({Col("row").Sum()}).Collect({{}, 1})) == (std::vector<Cell>{108}));
  }
}

void SelectionGrowthBudget() {
  auto runtime = MakeTestRuntime({1, 1, 1 << 20});
  Session session(runtime, 224 << 10);
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto input = Table::FromBatches(schema, {
      FixtureBatch(schema, {std::vector<Cell>(20000, 600)}),
      FixtureBatch(schema, {std::vector<Cell>(32768, 600)})});
  // The budget fits old and replacement scratch together during growth.
  auto result = session.FromTable(input).Filter(Col("x").Less(Lit(int64_t{512})))
      .Select({Col("x").Sum()}).Collect({{}, 1});
  CHECK(Values(result) == (std::vector<Cell>{{}}));
  CHECK(runtime->stats().working_live_bytes == 0);
}

void ExpressionScratchBudget() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 2 << 20});
  Session session(runtime, 1 << 20);
  auto input = Table::FromBatches(schema, {FixtureBatch(schema, {std::vector<Cell>(32768, 7)})});
  auto query = session.FromTable(input).Select({Col("x").Add(Lit(int64_t{1}))
      .Add(Col("x").Add(Lit(int64_t{2}))).Sum()});
  bool exhausted = false;
  try { query.Collect({.memory_limit = 65536}); }
  catch (const EngineError& error) { exhausted = error.code() == ErrorCode::ResourceLimit; }
  CHECK(exhausted);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().held_bytes == 0);
  CHECK(Values(query.Collect()) == (std::vector<Cell>{557056}));
}

class Source : public BatchSource {
 public:
  explicit Source(Batch batch, bool pause = false, bool fail = false)
      : batch_(std::move(batch)), pause_(pause), fail_(fail) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override {
    const auto call = calls.fetch_add(1);
    if (call == 0) {
      entered.count_down();
      if (pause_) release.wait();
      return batch_;
    }
    if (fail_) throw EngineError(ErrorCode::IO, "fixture source failure");
    return {};
  }
  void RequestCancel() noexcept override { ++cancel_calls; Release(); }
  void Release() noexcept { if (!released_.exchange(true)) release.count_down(); }
  std::atomic<int> calls{0};
  std::atomic<int> cancel_calls{0};
  std::latch entered{1};
 private:
  Batch batch_;
  bool pause_, fail_;
  std::latch release{1};
  std::atomic<bool> released_{false};
};

void UnionSourceLifetime() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto batch = FixtureBatch(schema, {{2, 3}});
  auto runtime = MakeTestRuntime({4, 2, 4 << 20});
  Session session(runtime, 1 << 20);
  auto first = session.FromTable(Table::FromBatches(schema, {batch}));
  auto source = std::make_shared<Source>(batch);
  auto tail = session.FromSource(source);
  CHECK(first.UnionAll(tail).Limit(0).Collect().num_rows() == 0);
  CHECK(Values(first.UnionAll(tail).Limit(2).Collect()) == (std::vector<Cell>{2, 3}));
  CHECK(source->calls == 0);
  CHECK(Values(tail.Filter(Col("x").Less(Lit(int64_t{3}))).UnionAll(tail).Collect())
        == (std::vector<Cell>{2, 2, 3}));
  CHECK(source->calls == 2);
  auto broken = std::make_shared<Source>(batch, false, true);
  try {
    (void)first.UnionAll(session.FromSource(broken)).Collect();
    CHECK(false);
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::IO);
  }
  CHECK(runtime->stats().active_reserved_bytes == 0);
  auto blocked = std::make_shared<Source>(batch, true);
  auto next = std::make_shared<Source>(batch);
  auto shared = session.FromSource(blocked);
  auto stream = shared.UnionAll(shared).UnionAll(session.FromSource(next)).Stream();
  blocked->entered.wait();
  session.Cancel();
  try {
    (void)stream.Next();
    CHECK(false);
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::Cancelled);
  }
  CHECK(blocked->cancel_calls == 1 && next->calls == 0 && next->cancel_calls == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

// Under a union, both sides of a join replay the stream batch by batch. It is not collected in front of them.
void SelfJoinOfAStreamUnderAUnion() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const auto batch = FixtureBatch(schema, {{2, 3}});
  auto runtime = MakeTestRuntime({4, 2, 4 << 20});
  Session session(runtime, 2 << 20);
  const auto stream = session.FromSource(std::make_shared<Source>(batch));
  const auto query = stream.Join(stream, {"x"}, {"x"}).Select({Col("x")})
                         .UnionAll(session.FromTable(Table::FromBatches(schema, {batch})));
  const auto result = query.Collect({.profile = true});
  auto values = Values(result);
  std::ranges::sort(values);
  CHECK(values == (std::vector<Cell>{2, 2, 3, 3}));
  const auto profile = result.profile();
  CHECK(std::ranges::count(profile->operators, "StreamScan", &OperatorProfile::name) == 2);
}

// A stream that gives its batch a few times (`ready`), and then nothing until it is released or cancelled. Then
// it gives the batch once more, or fails.
class WaitingSource final : public BatchSource {
 public:
  explicit WaitingSource(Batch batch, std::optional<ErrorCode> error = {}, int ready = 0)
      : batch_(std::move(batch)), error_(error), ready_(ready) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override {
    if (ready_ > 0) {
      --ready_;
      return batch_;
    }
    if (given_) return {};
    entered.count_down();
    free_.wait();
    if (cancels) throw EngineError(error_.value_or(ErrorCode::Cancelled), "the stream was stopped");
    given_ = true;
    return batch_;
  }
  void RequestCancel() noexcept override { ++cancels; Release(); }
  void Release() noexcept { if (!released_.exchange(true)) free_.count_down(); }
  std::latch entered{1};
  std::atomic<int> cancels{0};
 private:
  Batch batch_;
  std::optional<ErrorCode> error_;
  int ready_;
  bool given_ = false;
  std::atomic<bool> released_{false};
  std::latch free_{1};
};

struct SharedStream {
  explicit SharedStream(std::size_t workers) : runtime(MakeTestRuntime({workers, 2, 8 << 20})), session(runtime, 2 << 20) {
    rows.emplace(session.FromTable(Table::FromBatches(schema, {batch})));
  }
  static Query Semi(const Query& left, const Query& right) {
    return left.Join(right, {"x"}, {"x"}, JoinType::LeftSemi);
  }
  // The same rows, for which all of them are read and sorted first. Without a condition on the numbers nothing would sort them.
  static Query Numbered(const Query& rows) {
    return rows.Window({}, {{"x"}}, {RowNumber().Alias("n")}).Filter(Col("n").Greater(Lit(int64_t{0}))).Select({Col("x")});
  }
  // Two rows that need nothing of `part`, then two that need it twice, on the right side of joins. So `part`
  // runs once, in front of the query. The join above keeps the union from counting the rows itself.
  Query FirstRowsThen(const Query& part) const { return Semi(rows->UnionAll(Semi(Semi(*rows, part), part)), *rows); }
  void CheckIdle() const {
    const auto stats = runtime->stats();
    CHECK(stats.active_reserved_bytes == 0 && stats.working_live_bytes == 0 && stats.held_bytes == 0);
  }
  Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  Batch batch = FixtureBatch(schema, {{2, 3}});
  std::shared_ptr<Runtime> runtime;
  Session session;
  std::optional<Query> rows;
};
std::vector<Cell> Drain(ResultStream& stream, std::vector<Cell> values = {}) {
  while (auto next = stream.Next()) {
    const auto more = Values(Table::FromBatches(next->schema(), {*next}));
    values.insert(values.end(), more.begin(), more.end());
  }
  return values;
}

// The tables of most native tests have a few rows, and their joins and unions are to run on all threads, so that
// these race. Without the number that MakeTestRuntime sets, they would run on one, and all tests would still pass.
void ASharedKeyIsOneColumn() {
  const Session session(MakeTestRuntime({2, 1, 64 << 20}), 32 << 20);
  const auto rows = [&](const char* value, std::vector<std::vector<Cell>> cells) {
    const Schema schema{{{"k", Type::Int64, true, {}}, {value, Type::Int64, true, {}}}, {}};
    return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, cells)}));
  };
  const auto left = rows("v", {{1, 2, {}}, {10, 20, 30}}), right = rows("v", {{2, 3, {}}, {200, 300, 400}});
  const auto sorted = [](const Query& query) { return query.Sort({{"v"}, {"v_right"}}).Collect(); };
  for (const auto& [type, keys] : std::vector<std::pair<JoinType, std::vector<Cell>>>{
           {JoinType::Inner, {2}}, {JoinType::Left, {1, 2, {}}}, {JoinType::Right, {2, 3, {}}}, {JoinType::Full, {1, 2, {}, 3, {}}}}) {
    const auto once = sorted(left.JoinUsing(right, {"k"}, type)), both = sorted(left.Join(right, {"k"}, {"k"}, type));
    CHECK(once.schema().fields.size() == 3 && Values(once, 0) == keys);
    CHECK(Values(once, 1) == Values(both, 1) && Values(once, 2) == Values(both, 3));
  }
  CHECK(left.JoinUsing(right, {"k"}, JoinType::RightAnti).Sort({{"v"}}).Collect().num_rows() == 2);
}

void JoinsAndUnionsInTestsRunOnAllThreads() {
  auto runtime = MakeTestRuntime({4, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const auto three = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1, 2, 3}})}));
  for (const auto& query : {three.Join(three, {"x"}, {"x"}), three.UnionAll(three)})
    CHECK(detail::InputContexts(detail::QueryAccess::Data(query), {}) == 4);
}

void QueriesOverFewRowsTakeFewThreads() {
  auto runtime = MakeTestRuntime({8, 1, 64 << 20});
  const uint64_t in_tests = detail::RowsPerContext().exchange(detail::kRowsPerContext);
  Session session(runtime, 32 << 20);
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  // Only the number of rows matters, so the tables have no columns.
  const auto table = [&](size_t rows) {
    return session.FromTable(Table::FromBatches({}, {Batch::WithoutColumns({}, rows)})).Select({Lit(int64_t{1}).Alias("x")});
  };
  const auto contexts = [](const Query& query, ExecutionOptions options = {}) {
    return detail::InputContexts(detail::QueryAccess::Data(query), options);
  };
  const auto few = table(100), some = table(1000), many = table(40000), none = table(0);
  CHECK(contexts(few) == 1 && contexts(many) == 2 && contexts(none) == 1);

  // Every row can meet every other one.
  const auto join = [](const Query& a, const Query& b, JoinType type = JoinType::Inner) {
    return a.Join(b, {"x"}, {"x"}, type).Select({Col("x")});
  };
  const auto twenty = table(20000);
  CHECK(contexts(join(few, few)) == 1);
  // These can become 400 million rows. By the rows that the join reads, two threads would be enough.
  CHECK(contexts(join(twenty, twenty)) == 8);
  // But a join hands out its rows in pieces of 4096, and each of these tables is one piece.
  CHECK(contexts(join(some, some)) == 2 && contexts(join(join(some, some), some)) == 3 && contexts(join(twenty, some)) == 6);
  // What sorts the rows of a join has more to do than these pieces show, if they can be many. Groups are few.
  const auto numbered = [](const Query& rows) { return rows.Window({}, {{"x"}}, {RowNumber().Alias("n")}); };
  const auto groups = join(some, some).GroupBy({Col("x")}, {CountRows().Alias("c")});
  const ExecutionOptions up_to_30{.max_contexts = 30};
  CHECK(contexts(join(some, some).Sort({{"x"}}), up_to_30) == 8 && contexts(numbered(join(some, some)), up_to_30) == 8);
  CHECK(contexts(join(twenty, some).Sort({{"x"}}).Limit(1), up_to_30) == 24 && contexts(join(join(some, some).Sort({{"x"}}), few), up_to_30) == 9);
  CHECK(contexts(groups.Sort({{"x"}}), up_to_30) == 2 && contexts(numbered(groups), up_to_30) == 2);
  CHECK(contexts(numbered(join(some, some)).GroupBy({Col("n")}, {CountRows().Alias("m")}).Sort({{"n"}}), up_to_30) == 8);
  CHECK(contexts(join(some, few).Sort({{"x"}}), up_to_30) == 4 && contexts(join(few, few).Sort({{"x"}}), up_to_30) == 1);
  CHECK(contexts(some.UnionAll(some).Sort({{"x"}}), up_to_30) == 1);
  // The pieces are smaller if a condition is to be tested. Without keys, they hold a number of pairs.
  const auto less = Col("x").Less(Col("x_right"));
  CHECK(contexts(twenty.Join(some, {"x"}, {"x"}, JoinType::Inner, less)) == 8);
  CHECK(contexts(some.Join(some, {}, {}, JoinType::Inner, less)) == 8);
  CHECK(contexts(join(many, none)) == 2 && contexts(join(many, few).Limit(1)) == 8);
  // Rows without a partner stay in an outer join. A semi or anti join gives each row of one side at most once.
  CHECK(contexts(join(twenty, none, JoinType::Left)) == 1 && contexts(join(twenty, twenty, JoinType::Full)) == 8);
  CHECK(contexts(join(twenty, none, JoinType::Full).UnionAll(join(none, twenty, JoinType::Full))) == 2);
  for (const auto type : {JoinType::LeftSemi, JoinType::LeftAnti, JoinType::RightSemi, JoinType::RightAnti})
    CHECK(contexts(join(twenty, twenty, type)) == 1);
  CHECK(contexts(few.Join(twenty, {"x"}, {"x"}, JoinType::LeftSemi, less)) == 7);

  CHECK(contexts(few.UnionAll(few)) == 1 && contexts(twenty.UnionAll(twenty)) == 2 && contexts(twenty.Intersect(twenty)) == 2);
  // The arms of a union run one after another, so its largest arm says how many threads have something to do.
  const auto arms = [](Query query, int doublings) {
    while (doublings--) query = query.UnionAll(query);
    return query;
  };
  const auto small_arms = arms(some, 10), large_arms = arms(twenty, 6), million = arms(table(1'000'000), 0);
  CHECK(contexts(small_arms, up_to_30) == 1 && contexts(large_arms, up_to_30) == 5);
  // A step above works on the rows of all arms. But each change of the arm wakes all threads, which takes longer
  // than what more of them save if the arms are small.
  const auto counted = [](const Query& rows) { return rows.GroupBy({Col("x")}, {CountRows().Alias("c")}); };
  const auto above = [&](const Query& rows) {
    std::vector<size_t> threads;
    for (const auto& query : {rows.Sort({{"x"}}), counted(rows), rows.Distinct(), rows.Except(few),
                              rows.Select({Col("x").Add(Lit(int64_t{1})).Alias("y")}), rows.Filter(Col("x").Less(Lit(int64_t{5})))})
      threads.push_back(contexts(query, up_to_30));
    return threads;
  };
  CHECK(std::ranges::all_of(above(small_arms), [](size_t threads) { return threads >= 8 && threads <= 11; }));
  CHECK(above(large_arms) == std::vector<size_t>(6, 30));
  // A large arm beside many small ones: the fewer changes, the more threads.
  CHECK(contexts(million.UnionAll(few), up_to_30) == 30 && contexts(million.UnionAll(arms(few, 8)), up_to_30) == 16);
  // With a limit, the first arm can be the only one that runs, so nothing is known about the changes. A sort, or a group,
  // needs the rows of all arms.
  const auto mixed = million.UnionAll(arms(few, 8));
  CHECK(contexts(mixed.Limit(1), up_to_30) == 30 && contexts(counted(mixed.Limit(1)), up_to_30) == 30);
  CHECK(contexts(mixed.Sort({{"x"}}).Limit(1), up_to_30) < 30 && contexts(counted(mixed).Limit(1), up_to_30) < 30);

  // Nobody knows what a row costs in these: a function that goes row by row, a window, a join, in an arm or above.
  // They keep the threads that they have without this rule, one for each arm if there are enough.
  const auto matches = [](const Query& rows) { return rows.Select({Col("x").Cast(Type::Utf8).RegexpLike("1+").Alias("x")}); };
  const auto lower = [](const Query& rows) { return rows.Filter(Col("x").Cast(Type::Utf8).Lower().Equal(LitUtf8("a"))); };
  const auto pairs = [&](const Query& rows) { return rows.Join(some, {}, {}, JoinType::Inner, less).Select({Col("x")}); };
  const auto cross = [&](const Query& rows) { return rows.Join(some, {}, {}, JoinType::Cross).Select({Col("x")}); };
  const auto keyed = [&](const Query& rows) { return join(rows, some); };
  for (const auto& step : std::vector<std::function<Query(const Query&)>>{matches, lower, numbered, pairs, cross, keyed})
    CHECK(contexts(step(small_arms), up_to_30) == 30 && contexts(arms(step(some), 10).Distinct(), up_to_30) == 30);
  CHECK(contexts(matches(million).UnionAll(matches(arms(few, 8))), up_to_30) == 30);
  const auto structs = session.FromTable(Table::FromBatches({}, {Batch::WithoutColumns({}, 1000)})).Select({StructPack({{"a", Lit(int64_t{1})}}).Alias("l")}).Collect();
  CHECK(contexts(arms(session.FromTable(structs), 10).Distinct(), up_to_30) == 30);

  // An aggregate without keys gives one row, also for none, and so does a subquery that stands for a value.
  // A limit gives no more than it says. What they read counts.
  const auto sum = many.Select({Col("x").Sum().Alias("s")});
  CHECK(contexts(sum) == 2 && contexts(sum.Join(few, {}, {}, JoinType::Cross)) == 2);
  for (const auto& nothing : {none, many.Limit(0)}) {
    for (const auto& one : {nothing.Select({Col("x").Sum().Alias("s")}), detail::QueryAccess::SingleRow(nothing).Select({Col("x").Alias("s")})}) {
      const auto pairs = one.Join(twenty, {}, {}, JoinType::Cross).Select({Col("x").Alias("y")});
      CHECK(contexts(pairs.Join(twenty, {}, {}, JoinType::Cross)) == 8);
      CHECK(contexts(one.Limit(0).Join(twenty, {}, {}, JoinType::Cross).Select({Col("x").Alias("y")}).Join(few, {}, {}, JoinType::Cross)) <= 2);
    }
  }
  CHECK(contexts(join(some.Limit(10), some)) == 1 && contexts(join(some.Distinct(), some)) == 2);
  CHECK(contexts(join(few, few).GroupBy({Col("x")}, {CountRows().Alias("n")}).Sort({{"x"}})) == 1);

  // The numbers of rows can be too large to multiply. No tables hold so many, but joins can.
  auto wide = join(some, some);
  for (int i = 0; i < 8; ++i) wide = join(wide, some);
  CHECK(contexts(wide) == 8 && contexts(wide.UnionAll(wide)) == 8);
  // The option is an upper bound.
  CHECK(contexts(join(twenty, twenty), {.max_contexts = 3}) == 3 && contexts(join(few, few), {.max_contexts = 3}) == 1);

  // Nobody knows how many rows these have.
  const auto stream = session.FromSource(std::make_shared<WaitingSource>(FixtureBatch(schema, {{1}}))).Filter(Col("x").Less(Lit(int64_t{5})));
  const auto forever = detail::QueryAccess::Iterate(few, [](const Query& rows) { return rows; }, true);
  for (const auto& unknown : {stream, forever})
    CHECK(contexts(unknown) == 8 && contexts(join(few, unknown)) == 8 && contexts(unknown.UnionAll(few)) == 8);

  // Each level reads the one below twice, and there are no rows that would end the counting.
  auto twice = none;
  for (int i = 0; i < 60; ++i) twice = twice.UnionAll(twice);
  CHECK(contexts(twice) == 8);
  CHECK(join(few, few).Collect().num_rows() == 10000);
  detail::RowsPerContext() = in_tests;
}

// A step that only hands on columns takes a few microseconds, however many rows it has. More threads would only wake one
// another: with 64 of them, 60 million rows took ten times as long as with one.
void ColumnsThatAreHandedOnTakeOneThread() {
  auto runtime = MakeTestRuntime({8, 1, 64 << 20});
  const uint64_t in_tests = detail::RowsPerContext().exchange(detail::kRowsPerContext);
  Session session(runtime, 32 << 20);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
  // No query runs here, and only the number of rows matters. So the columns have one row, and the batches say more.
  constexpr size_t rows = 10 * detail::kRowsPerContext;
  const int64_t one = 1;
  const Column numbers{Buffer::Copy(budget, std::as_bytes(std::span(&one, 1)))};
  const auto texts = MakeStrings(budget, 1, 4, [](size_t) { return StringValue{"a"}; });
  const auto pair = [&](bool nullable) {
    const auto type = Type::Struct({{"n", Type::Int64, nullable, {}}});
    Column column;
    column.children = NestedColumns::Make(budget, type, 1, [&](size_t) { return numbers; });
    return std::pair{type, column};
  };
  const auto [loose, loose_pairs] = pair(true);
  const auto [strict, strict_pairs] = pair(false);
  const Schema schema{{{"n", Type::Int64, false, {}}, {"t", Type::Utf8, true, {}}, {"p", loose, true, {}}, {"q", strict, true, {}}, {"r", loose, false, {}}}, {}};
  const auto batch = MakeUncheckedBatch(budget, schema, rows, std::vector{numbers, texts, loose_pairs, strict_pairs, loose_pairs});
  const auto table = Table::FromBatches(schema, {batch});
  const auto threads = [&](const Query& query, bool collect = true) {
    return detail::InputContexts(detail::QueryAccess::Data(query), {}, collect);
  };
  const auto all = session.FromTable(table);
  for (const auto& query : {all.Select({Col("t"), Col("n").Alias("m")}), all.Select({Col("p")}), all.Select({Col("n")}).Limit(rows, 1)}) {
    CHECK(threads(query) == 1 && threads(query, false) == 2);
    CHECK(detail::InputContexts(detail::QueryAccess::Data(query), {.max_contexts = 1}, false) == 1);
  }
  // Each of these looks at the rows. The nulls of a required struct, or in one, are looked for row by row.
  const auto some = Col("n").Less(Lit(int64_t{5}));
  for (const auto& query : {all, all.Select({Col("q")}), all.Select({Col("r")}), all.Filter(some), all.Select({Col("t"), Col("n").Add(Col("n")).Alias("m")}),
                            all.Select({Col("n").Sum().Alias("s")}), all.Sort({{"n"}}), all.Select({Col("n")}).Distinct(),
                            all.Filter(some).Select({Col("t")}).Limit(rows)})
    CHECK(threads(query) == 8 && threads(query, false) == 8);
  CHECK(threads(session.FromTable(Table::FromBatches(schema, {})).Select({Col("n")}), false) == 1);
  // The offsets of a stream are still to be checked, also in a column that the query leaves out.
  const auto stream = [&](size_t columns) {
    const Schema first{{schema.fields.begin(), schema.fields.begin() + ptrdiff_t(columns)}, {}};
    return session.FromSource(std::make_shared<WaitingSource>(MakeUncheckedBatch(budget, first, rows, Columns(batch).first(columns))));
  };
  CHECK(threads(stream(1)) == 1 && threads(stream(1), false) == 2 && threads(stream(1).Filter(some)) == 8);
  CHECK(threads(stream(2)) == 8 && threads(stream(2).Select({Col("n")})) == 8 && threads(stream(3)) == 8);
  detail::RowsPerContext() = in_tests;
}

// A row can hold a whole document, and few of them can be much work. A batch of few rows goes to one thread.
void LongTextsTakeThreadsForFewRows() {
  auto runtime = MakeTestRuntime({8, 1, 64 << 20});
  const uint64_t in_tests = detail::RowsPerContext().exchange(detail::kRowsPerContext);
  Session session(runtime, 32 << 20);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
  const Schema schema{{{"x", Type::Int64, false}, {"s", Type::Utf8, true}}};
  const std::array<int64_t, 2> keys{1, 2};
  // Two rows in each batch. The first one has the text, the second one has none.
  const auto table = [&](size_t batches, uint64_t bytes) {
    const std::string text(bytes, 'a');
    const std::vector<Column> columns{Column{Buffer::Copy(budget, std::as_bytes(std::span(keys)))},
                                      MakeStrings(budget, 2, 4, [&](size_t i) { return i ? StringValue{} : StringValue{text}; })};
    return session.FromTable(Table::FromBatches(schema, std::vector<Batch>(batches, MakeBatch(budget, schema, 2, columns))));
  };
  const auto contexts = [](const Query& query, ExecutionOptions options = {}) {
    return detail::InputContexts(detail::QueryAccess::Data(query), options);
  };
  const auto one = table(1, detail::kTextPerContext), three = table(3, detail::kTextPerContext), small = table(3, 10);
  // One arm of a union after the other goes to the threads, but a step above can have the texts of all.
  const auto distinct = [](const Query& a, const Query& b) { return a.UnionAll(b).Distinct(); };
  CHECK(contexts(one.UnionAll(one)) == 1 && contexts(three.UnionAll(one)) == 3 && contexts(small.UnionAll(small)) == 1);
  CHECK(contexts(distinct(one, one)) == 2 && contexts(distinct(three, one)) == 4 && contexts(distinct(small, small)) == 1);
  CHECK(contexts(one.Join(small, {"x"}, {"x"})) == 1 && contexts(small.Join(three, {"x"}, {"x"}).Limit(1)) == 3);
  // One batch with much text is still work for one thread, and many batches with little are, too.
  const auto large = table(1, 3 * detail::kTextPerContext), quarters = table(4, detail::kTextPerContext / 4);
  CHECK(contexts(distinct(large, small)) == 1 && contexts(distinct(quarters, quarters)) == 2);
  CHECK(contexts(three.UnionAll(three), {.max_contexts = 2}) == 2);
  // Looking at very many batches would take longer than the threads save. Without texts there is nothing to look at.
  const auto numbers = session.FromTable(Table::FromBatches({}, std::vector<Batch>(5000, Batch::WithoutColumns({}, 2))));
  CHECK(contexts(table(5000, 10).UnionAll(small)) == 8 && contexts(numbers.UnionAll(numbers)) == 1);
  detail::RowsPerContext() = in_tests;
}

void LimitEndsTheReadsOfASharedPart(std::size_t workers) {
  // Gives the rows back once a read of the stream waits.
  struct OnceRead final : FunctionEvaluator {
    explicit OnceRead(std::shared_ptr<WaitingSource> source) : source(std::move(source)) {}
    Batch Evaluate(const Batch& rows) override { source->entered.wait(); return rows; }
    void RequestCancel() noexcept override {}
    const std::shared_ptr<WaitingSource> source;
  };
  SharedStream s(workers);
  // A single worker cannot hold the rows and open the stream.
  for (int run = 0; run < (workers > 1 ? 80 : 40); ++run) {
    auto source = std::make_shared<WaitingSource>(s.batch);
    // In the first half, the limit can be met before anyone reads the stream. With few cores it nearly always is.
    const bool once_read = run >= 40;
    // The stream itself, or a second part that is shared as well and reads it: which row it keeps is open.
    const auto stream = s.session.FromSource(source);
    const auto part = run % 8 < 4 ? stream : stream.GroupBy({Col("x")}, {Col("x").AnyValue().Alias("y")}).Select({Col("x")});
    auto rows = s.FirstRowsThen(part);
    if (once_read) {
      s.session.RegisterQuery("rows", rows);
      s.session.RegisterFunction("once_read", {{Type::Int64}, Type::Int64, [&](const CallRequest&) { return std::make_shared<OnceRead>(source); }});
      rows = s.session.Sql("SELECT once_read(x) AS x FROM rows");
    }
    const auto limited = rows.Limit(2);
    // The limit ends the query, or only a part of it. The sum needs the column, so the function above is called.
    const auto query = run % 4 < 2 ? limited : limited.Select({Col("x").Sum().Alias("x")});
    std::vector<Cell> values;
    if (run % 2) {
      values = Values(query.Collect());
    } else {
      auto result = query.Stream();
      values = Drain(result);
    }
    CHECK(values == (run % 4 < 2 ? std::vector<Cell>{2, 3} : std::vector<Cell>{5}));
    if (once_read || source->entered.try_wait()) CHECK(source->cancels > 0);
    s.session.UnregisterFunction("once_read");
  }
  s.CheckIdle();
}

// The join makes many rows of one, so its context still has some of them when the second input of the union
// opens. A part of that input runs in front of the query, because it numbers its rows, and reads a stream that
// goes silent after a few batches. The rows of the first input must not wait for it.
void RowsArriveWhileASharedPartReads(std::size_t workers) {
  SharedStream s(workers);
  const auto many = s.session.FromTable(Table::FromBatches(
      s.schema, {FixtureBatch(s.schema, {std::vector<Cell>(40000, Cell{2})})}));
  for (int run = 0; run < 40; ++run) {
    auto source = std::make_shared<WaitingSource>(s.batch, std::nullopt, 1 + run % 5);
    const auto part = SharedStream::Numbered(s.session.FromSource(source));
    const auto rows = s.rows->UnionAll(SharedStream::Semi(SharedStream::Semi(*s.rows, part), part));
    auto result = rows.Join(many, {"x"}, {"x"}, JoinType::Inner).Limit(40000).Stream();
    // Without a Cell for each value, which would take more time than the query.
    size_t count = 0;
    while (const auto next = result.Next()) {
      const auto& column = detail::Columns(*next)[0];
      const auto values = std::span(reinterpret_cast<const int64_t*>(column.values.data()), column.offset + next->num_rows()).subspan(column.offset);
      count += std::ranges::count(values, 2);
      CHECK(std::ranges::count(values, 2) == static_cast<int64_t>(values.size()));
    }
    CHECK(count == 40000);
  }
  s.CheckIdle();
}

// A limit has stopped some readers of the stream, and another one still needs all of its rows. The stream
// gives them only after the limit is met, and nothing may cancel it before.
void LimitLeavesWhatOthersRead(std::size_t workers) {
  SharedStream s(workers);
  const auto group = [](const Query& q) {
    return q.GroupBy({Col("x")}, {Col("x").AnyValue().Alias("y")}).Select({Col("x")});
  };
  for (int run = 0; run < 36; ++run) {
    auto source = std::make_shared<WaitingSource>(s.batch);
    const auto stream = s.session.FromSource(source);
    // What the limited side reads: the stream, a window or a grouping over it, each shared as well.
    const auto part = run % 3 == 0 ? stream : run % 3 == 1 ? SharedStream::Numbered(stream) : group(stream);
    const auto limited = s.FirstRowsThen(part).Limit(2);
    // The other reader: one that starts after the limit, one beside it, and one under a limit of its own that
    // needs the stream to be met.
    const auto kind = run / 3 % 3;
    const auto other = kind == 2 ? SharedStream::Semi(SharedStream::Semi(*s.rows, part), stream).Limit(2)
                                 : SharedStream::Semi(*s.rows, stream);
    const auto query = kind == 1 ? SharedStream::Semi(limited, other) : limited.UnionAll(other);
    auto result = query.Stream();
    std::vector<Cell> values;
    if (kind == 1) {
      source->entered.wait();
    } else {
      while (values.size() < 2) {
        const auto more = Values(Table::FromBatches(s.schema, {*result.Next()}));
        values.insert(values.end(), more.begin(), more.end());
      }
    }
    CHECK(source->cancels == 0);
    source->Release();
    values = Drain(result, std::move(values));
    std::ranges::sort(values);
    CHECK(values == (kind == 1 ? std::vector<Cell>{2, 3} : std::vector<Cell>{2, 2, 3, 3}));
    CHECK(source->cancels == 0);
  }
  s.CheckIdle();
}

// The limit, cancel() and an error of the stream can come at the same moment. The query ends each time, with
// its rows or with one of these errors.
void LimitCancelAndErrorAtOnce(std::size_t workers) {
  SharedStream s(workers);
  for (int run = 0; run < 60; ++run) {
    auto source = std::make_shared<WaitingSource>(s.batch, run % 3 == 0 ? std::optional(ErrorCode::IO) : std::nullopt);
    auto result = s.FirstRowsThen(s.session.FromSource(source)).Limit(2).Stream();
    std::thread other([&] { if (run % 2) s.session.Cancel(); });
    try {
      CHECK(Drain(result) == (std::vector<Cell>{2, 3}));
    } catch (const EngineError& error) {
      CHECK((run % 2 && error.code() == ErrorCode::Cancelled) || (run % 3 == 0 && error.code() == ErrorCode::IO));
    }
    other.join();
    result.Close();
  }
  s.CheckIdle();
}

void UnionRejectsPreviouslyExecutedSource() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto source = std::make_shared<Source>(FixtureBatch(schema, {{2, 3}}));
  auto runtime = MakeTestRuntime({4, 2, 4 << 20});
  Session session(runtime, 1 << 20);
  auto input = session.FromSource(source);
  CHECK(Values(input.Collect()) == (std::vector<Cell>{2, 3}));
  try {
    (void)input.UnionAll(input).Collect({.max_contexts = 4});
    CHECK(false);
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::Invalid);
    CHECK(std::string_view(error.what()) == "stream input has already been executed");
  }
  CHECK(source->calls == 2 && source->cancel_calls == 0);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// One scan context holds its working set while a sibling supplies the row
// that satisfies Limit. Each scan fits the grant, but two live scans do not.
struct UnionBudgetScan final : quixote::detail::ScanPlan {
  Batch row;
  std::shared_future<void> release;
  bool async_tail;
  mutable std::promise<uint64_t> opening_bytes;
  UnionBudgetScan(Batch row, std::shared_future<void> release = {}, bool async_tail = false)
      : row(std::move(row)), release(std::move(release)), async_tail(async_tail) {}
  const Schema& schema() const override { return row.schema(); }

  struct State final : quixote::detail::ScanState {
    const UnionBudgetScan& plan;
    MutableBuffer storage;
    std::atomic<bool> paused{false}, emitted{false};
    State(const UnionBudgetScan& plan, const std::shared_ptr<QueryBudget>& budget)
        : plan(plan), storage(MutableBuffer::Allocate(budget, 768 << 10)) {}
    ScanResult Next(QueryState& query, size_t context, uint64_t, ScanWork&) override {
      if (plan.release.valid() && !paused.exchange(true)) {
        auto wait = [release = plan.release] { CHECK(release.wait_for(3s) == std::future_status::ready); };
        if (plan.async_tail) query.StartIO(context, std::move(wait));
        else wait();
        return {plan.async_tail ? ScanStatus::Waiting : ScanStatus::Finished, {}, 0};
      }
      if (emitted.exchange(true)) return {ScanStatus::Finished, {}, 0};
      return {ScanStatus::Ready, Columns(plan.row), 1, 0};
    }
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override {
      throw std::logic_error("unexpected filtered scan");
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection&,
                                  size_t, std::span<const ScanKeyFilter>) const override {
    opening_bytes.set_value(budget->state()->ledger->stats().working_live_bytes);
    return std::make_unique<State>(*this, budget);
  }
};

void UnionDrainsBranchBeforeOpeningSuccessor(bool async_tail, bool cancel, bool nested) {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({4, 2, 4 << 20});
  Session session(runtime, 1 << 20);
  std::promise<void> release;
  auto first = std::make_shared<UnionBudgetScan>(FixtureBatch(schema, {{1}}), release.get_future().share(), async_tail);
  auto second = std::make_shared<UnionBudgetScan>(FixtureBatch(schema, {{2}}));
  auto opened = second->opening_bytes.get_future();
  auto scan = [&](const auto& plan) { return QueryAccess::Make(session, std::make_shared<Input>(plan)); };
  auto prefix = scan(first);
  if (nested) prefix = prefix.UnionAll(session.FromTable(Table::FromBatches(schema, {})));
  auto stream = prefix.Limit(1).UnionAll(scan(second)).Stream({.max_contexts = 4});
  auto row = stream.Next();
  CHECK(row && Values(Table::FromBatches(schema, {*row})) == (std::vector<Cell>{1}));
  const bool premature = opened.wait_for(50ms) == std::future_status::ready;
  if (cancel) session.Cancel();
  release.set_value();
  CHECK(!premature);
  if (cancel) {
    CHECK(stream.WaitFor(2s));
    try { (void)stream.Next(); CHECK(false); }
    catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
    CHECK(opened.wait_for(0s) == std::future_status::timeout);
  } else {
    row = stream.Next();
    CHECK(row && Values(Table::FromBatches(schema, {*row})) == (std::vector<Cell>{2}));
    CHECK(!stream.Next() && opened.get() < (256 << 10));
  }
  CHECK(runtime->stats().working_live_bytes == 0);
}

void SchemaInspectionDoesNotConsumeSource() {
  const Schema schema{{{"x", Type::Int64, true, {{"unit", "items"}}}},
                      {{"source", std::string("a\0b", 3)}}};
  auto source = std::make_shared<Source>(FixtureBatch(schema, {{1, {}, 3}}));
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto input = session.FromSource(source);
  auto renamed = input.Select({Col("x").Alias("renamed")});
  const Schema expected{{{"renamed", Type::Int64, true, {{"unit", "items"}}}}, schema.metadata};
  CHECK(renamed.schema() == expected);
  auto count = input.Select({CountRows().Alias("rows")});
  const Schema count_schema{{{"rows", Type::Int64, false, {}}}, schema.metadata};
  CHECK(count.schema() == count_schema);
  CHECK(source->calls == 0 && source->cancel_calls == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  auto result = renamed.Collect();
  CHECK(result.schema() == renamed.schema());
  CHECK(Values(result) == (std::vector<Cell>{1, {}, 3}));
  session.Close(); runtime->Close();
  CHECK(renamed.schema() == expected);
}

void SourcesBackpressureAndFailure() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto input = FixtureBatch(schema, {{5, 9}});
  auto runtime = MakeTestRuntime({1, 1, 1024 * 1024});
  Session session(runtime, 65536);
  auto source = std::make_shared<Source>(input, true);
  auto query = session.FromSource(source);
  auto copy = query;
  CHECK(!query.Explain().empty() && source->calls == 0);
  auto stream = query.Stream();
  source->entered.wait();
  CHECK(Values(session.FromTable(Table::FromBatches(schema, {input})).Collect()) ==
        (std::vector<Cell>{5, 9}));
  source->Release();
  CHECK(stream.WaitFor(1s));  // Leave the one-slot sink full.
  CHECK(Values(session.FromTable(Table::FromBatches(schema, {input})).Collect())[0] == 5);
  CHECK(source->calls == 1);
  auto batch = stream.Next();
  CHECK(batch && Values(Table::FromBatches(schema, {*batch})) == (std::vector<Cell>{5, 9}));
  CHECK(!stream.Next());
  bool rejected = false;
  try { copy.Collect(); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
  CHECK(rejected);

  auto failing = std::make_shared<Source>(input, false, true);
  auto failed_stream = session.FromSource(failing).Stream();
  auto retained = failed_stream.Next();
  CHECK(retained.has_value());
  rejected = false;
  try { failed_stream.Next(); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::IO; }
  CHECK(rejected && failing->calls == 2);
  failed_stream.Close();
  CHECK(Values(Table::FromBatches(schema, {*retained})) == (std::vector<Cell>{5, 9}));

  auto cancelled = session.FromTable(Table::FromBatches(schema, {input})).Stream();
  CHECK(cancelled.WaitFor(1s));
  session.Cancel();
  rejected = false;
  try { cancelled.Next(); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::Cancelled; }
  CHECK(rejected);
}

void FailedCollectionIsConsumed() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto input = FixtureBatch(schema, {{5, 9}});
  auto runtime = MakeTestRuntime({1, 1, 1 << 20});
  Session session(runtime, 65536);
  auto retry = session.FromTable(Table::FromBatches(schema, {input}));
  for (bool cancel : {false, true}) {
    auto query = cancel ? retry : session.FromSource(std::make_shared<Source>(input, false, true));
    auto collection = quixote::detail::QueryAccess::StartCollect(query);
    CHECK(collection.WaitFor(2s));
    if (cancel) session.Cancel();
    bool original = false;
    try { (void)collection.Finish(); }
    catch (const EngineError& error) {
      original = error.code() == (cancel ? ErrorCode::Cancelled : ErrorCode::IO) &&
          (cancel || std::string(error.what()) == "fixture source failure");
    }
    CHECK(original);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    CHECK(runtime->stats().held_bytes == 0);
    bool consumed = false;
    try { (void)collection.Finish(); }
    catch (const EngineError& error) { consumed = error.code() == ErrorCode::Invalid; }
    CHECK(consumed && collection.WaitFor(0ms));
    CHECK(Values(retry.Collect()) == (std::vector<Cell>{5, 9}));
  }
}

void CollectBudgetAndRetainedStream() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  for (int i = 0; i < 16; ++i) batches.push_back(FixtureBatch(schema, {std::vector<Cell>(64, 7)}));
  auto runtime = MakeTestRuntime({1, 1, 4096});
  Session session(runtime, 4096);
  auto query = session.FromTable(Table::FromBatches(schema, batches)).Select({Col("x").Add(Lit(int64_t{1}))});
  bool rejected = false;
  try { query.Collect(); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::ResourceLimit; }
  CHECK(rejected);
  CHECK(runtime->stats().held_bytes == 0 && runtime->stats().working_live_bytes == 0);
  std::vector<Batch> retained;
  auto stream = query.Stream();
  while (auto batch = stream.Next()) retained.push_back(*batch);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().held_bytes > 4096);
  CHECK(retained.size() == 16);
  auto result = Table::FromBatches(stream.schema(), std::move(retained));
  runtime->Close();
  CHECK(result.num_rows() == 1024);
  for (const auto value : Values(result)) CHECK(value == 8);
}

void RetainedSourceOwner() {
  using namespace quixote::detail;
  const Schema schema{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime();
  Session session(runtime);
  int releases = 0;
  std::weak_ptr<BatchSource> source_observer;
  std::optional<Batch> retained;
  const std::byte* original_address = nullptr;
  {
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 4096);
    auto owner = std::shared_ptr<int64_t>(new int64_t[2]{101, 103}, [&](int64_t* ptr) {
      delete[] ptr;
      ++releases;
    });
    auto buffer = Buffer::Import(ledger, owner,
        {reinterpret_cast<const std::byte*>(owner.get()), 16});
    original_address = buffer.data();
    const std::array columns{Column{buffer.Slice(0, 8), {}, 0}, Column{buffer.Slice(8, 8), {}, 0}};
    auto source = std::make_shared<Source>(MakeBatch(budget, schema, 1, columns));
    source_observer = source;
    auto stream = session.FromSource(source).Stream();
    retained = stream.Next();
    stream.Close();
  }
  runtime->Close();
  CHECK(source_observer.expired() && releases == 0);
  CHECK(runtime->stats().imported_logical_bytes == 16);
  CHECK(Columns(*retained)[0].values.data() == original_address);
  CHECK(Values(Table::FromBatches(schema, {*retained}), 0) == (std::vector<Cell>{101}));
  CHECK(Values(Table::FromBatches(schema, {*retained}), 1) == (std::vector<Cell>{103}));
  retained.reset();
  CHECK(releases == 1);
  CHECK(runtime->stats().imported_logical_bytes == 0);
}

void BindingErrors() {
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime();
  Session session(runtime);
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1}})}));
  int errors = 0;
  try { query.Select({Col("missing")}); } catch (const EngineError&) { ++errors; }
  try { query.Select({Col("x"), Col("x")}); } catch (const EngineError&) { ++errors; }
  try { query.Select({Col("x"), Col("x").Sum()}); } catch (const EngineError&) { ++errors; }
  try { query.Filter(Col("x")); } catch (const EngineError&) { ++errors; }
  try { query.Select({Col("x").Equal(Lit(true))}); } catch (const EngineError&) { ++errors; }
  CHECK(errors == 5);
}

void SourceAdmissionRetryAndCompetingExecution() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto batch = FixtureBatch(schema, {{5, 9}});
  {
    auto runtime = MakeTestRuntime({1, 1, 4096});
    Session session(runtime, 4096);
    std::optional<Table> held = session.FromTable(Table::FromBatches(schema, {batch}))
        .Select({Col("x").Add(Lit(int64_t{1}))}).Collect();
    auto source = std::make_shared<Source>(batch);
    auto query = session.FromSource(source);
    bool rejected = false;
    try { query.Collect(); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::ResourceLimit; }
    CHECK(rejected && source->calls == 0 && source->cancel_calls == 0);
    held.reset();
    CHECK(Values(query.Collect()) == (std::vector<Cell>{5, 9}));
  }
  {
    auto runtime = MakeTestRuntime();
    Session session(runtime, 65536);
    auto source = std::make_shared<Source>(batch, true);
    auto query = session.FromSource(source);
    auto first = query.Stream();
    source->entered.wait();
    auto second = session.FromSource(source).Stream();
    bool rejected = false;
    try { second.Next(); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
    const auto cancels = source->cancel_calls.load();
    source->Release();
    auto result = first.Next();
    CHECK(rejected && cancels == 0 && result.has_value());
    CHECK(Values(Table::FromBatches(schema, {*result})) == (std::vector<Cell>{5, 9}));
    CHECK(!first.Next());
  }
}

void TypedBitmapBoundaries() {
  const Schema schema{{{"x", Type::Int64, true, {}}, {"b", Type::Boolean, true, {}},
      {"day", Type::Date32, true, {}}, {"d", Type::Decimal128(15, 0), true, {}},
      {"keep", Type::Boolean, false, {}}}, {}};
  const std::vector<Cell> x{{}, 10, {}, 30, 40, {}, 60, 70, {}, 90,
                           100, {}, 120, {}, 140, 150, 160, {}, 180};
  const std::vector<Cell> b{{}, 0, 1, {}, 1, 0, {}, 1, 0, {}, 0, 1, 0, {}, 1, 0, {}, 1, 0};
  const std::vector<Cell> keep{1, 0, 1, 1, 0, 1, 0, 0, 1, 1, 0, 0, 1, 1, 0, 1, 0, 1, 1};
  const std::vector<Cell> plus_one{{}, 11, {}, 31, 41, {}, 61, 71, {}, 91,
                                 101, {}, 121, {}, 141, 151, 161, {}, 181};
  const std::vector<Cell> is_false{{}, 1, 0, {}, 0, 1, {}, 0, 1, {}, 1, 0, 1, {}, 0, 1, {}, 0, 1};
  const std::array<std::size_t, 11> selected{0, 2, 3, 5, 8, 9, 12, 13, 15, 17, 18};
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 4 << 20);
  for (std::size_t offset = 0; offset < 8; ++offset) {
    for (std::size_t count = 0; count <= x.size(); ++count) {
      const std::vector<Cell> values(x.begin(), x.begin() + count);
      auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema,
          {values, std::vector<Cell>(b.begin(), b.begin() + count), values, values,
           std::vector<Cell>(keep.begin(), keep.begin() + count)}, offset, true)}));
      for (bool sparse : {false, true}) {
        auto query = (sparse ? input.Filter(Col("keep")) : input).Select({
            Col("x").Add(Lit(int64_t{1})), Col("b").Equal(Lit(false)),
            Col("day"), Col("d").Add(LitDecimal("1"))});
        std::vector<Cell> wanted_x, wanted_b, wanted_day;
        if (sparse) {
          for (auto row : selected) if (row < count) {
            wanted_x.push_back(plus_one[row]); wanted_b.push_back(is_false[row]); wanted_day.push_back(x[row]);
          }
        } else {
          wanted_x.assign(plus_one.begin(), plus_one.begin() + count);
          wanted_b.assign(is_false.begin(), is_false.begin() + count); wanted_day=values;
        }
        auto result = query.Collect();
        CHECK(Values(result, 0) == wanted_x && Values(result, 1) == wanted_b);
        CHECK(Values(result, 2) == wanted_day && Values(result, 3) == wanted_x);
        CHECK(result.schema().fields[2].type == Type::Date32);
        CHECK(result.schema().fields[3].type == Type::Decimal128(16, 0));
        auto stream = query.Stream(); std::vector<Batch> held;
        while (auto batch = stream.Next()) held.push_back(std::move(*batch));
        auto retained = Table::FromBatches(result.schema(), std::move(held));
        CHECK(Values(retained, 0) == wanted_x && Values(retained, 1) == wanted_b);
        CHECK(Values(retained, 2) == wanted_day && Values(retained, 3) == wanted_x);
      }
    }
  }
  runtime->Close();
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void TypedProjectionBudgetAndCheckedNulls() {
  const auto decimal = Type::Decimal128(38, 0);
  const Schema schema{{{"d", decimal, true, {}}, {"x", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 32 << 20}); Session session(runtime, 4 << 20);
  auto input = session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {std::vector<Cell>(4096), std::vector<Cell>(4096, 7)}, 7, true)}));
  auto overflow = LitDecimal("99999999999999999999999999999999999999").Multiply(LitDecimal("2"));
  auto nulls = input.Select({Col("d").Add(overflow)}).Collect();
  CHECK(nulls.num_rows() == 4096);
  for (auto value : Values(nulls)) CHECK(!value);
  auto query = input.Select({Col("x").Add(Lit(int64_t{1})), Col("d").Add(LitDecimal("1"))});
  bool exhausted = false;
  try { query.Collect({uint64_t{32768}, 1}); }
  catch (const EngineError& e) { exhausted = e.code() == ErrorCode::ResourceLimit; }
  CHECK(exhausted && runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  auto result = query.Collect();
  CHECK(result.num_rows() == 4096);
  for (auto value : Values(result, 0)) CHECK(value == 8);
  for (auto value : Values(result, 1)) CHECK(!value);
}

void SubtractionAndInequality() {
  const auto low = std::numeric_limits<int64_t>::min() + 1;
  const auto high = std::numeric_limits<int64_t>::max() - 1;
  const Schema schema{{{"x", Type::Int64, true, {}}, {"y", Type::Int64, true, {}},
                       {"b", Type::Boolean, true, {}}, {"day", Type::Date32, true, {}}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema,
      {{low, high, 0, {}, 7}, {1, -1, low, 5, {}}, {1, 0, {}, 1, 0}, {-1, 0, 1, {}, 2}}, 7, true)}));
  const auto difference = Col("x").Subtract(Col("y"));
  auto result = input.Select({difference.Alias("difference"),
      Col("x").NotEqual(Col("y")).Alias("different"),
      Col("b").NotEqual(Lit(true)).Alias("flag"),
      Col("day").NotEqual(Lit(std::chrono::sys_days{})).Alias("day")}).Collect();
  CHECK(Values(result) == (std::vector<Cell>{low - 1, high + 1, high + 1, {}, {}}));
  CHECK(Values(result, 1) == (std::vector<Cell>{1, 1, 1, {}, {}}));
  CHECK(Values(result, 2) == (std::vector<Cell>{0, 1, {}, 0, 1}));
  CHECK(Values(result, 3) == (std::vector<Cell>{1, 0, 1, {}, 1}));
  auto summary = input.Filter(Col("x").NotEqual(Col("y")))
      .Select({difference.Max().Alias("most"), difference.Count().Alias("n")}).Collect();
  CHECK(Values(summary) == (std::vector<Cell>{high + 1}));
  CHECK(Values(summary, 1) == (std::vector<Cell>{3}));
  CHECK(input.Select({difference}).schema().fields[0].name == "(x - y)");
  CHECK(input.Select({Col("x").NotEqual(Lit(int64_t{1}))}).schema().fields[0].name == "(x != 1)");
  const Schema decimal_schema{{{"d", Type::Decimal128(7, 2), true, {}}}, {}};
  auto decimals = session.FromTable(Table::FromBatches(decimal_schema,
      {FixtureBatch(decimal_schema, {{123, -234, {}, 0}}, 3, true)}));
  auto projected = decimals.Select({Col("d").Subtract(LitDecimal("0.001")).Alias("value"),
      Col("d").NotEqual(LitDecimal("1.230")).Alias("different")}).Collect();
  CHECK(projected.schema().fields[0].type == Type::Decimal128(9, 3));
  CHECK(Values(projected) == (std::vector<Cell>{1229, -2341, {}, -1}));
  CHECK(Values(projected, 1) == (std::vector<Cell>{0, 1, {}, 1}));
  const auto overflow = LitDecimal("99999999999999999999999999999999999999").Subtract(LitDecimal("-1"));
  bool rejected = false;
  try { (void)decimals.Select({overflow}).Collect(); }
  catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
  CHECK(rejected);
  const Schema null_schema{{{"d", Type::Decimal128(38, 0), true, {}}}, {}};
  auto nulls = session.FromTable(Table::FromBatches(null_schema, {FixtureBatch(null_schema, {{{}}})}));
  CHECK(Values(nulls.Select({overflow.Subtract(Col("d"))}).Collect()) == (std::vector<Cell>{{}}));
  CHECK(Values(nulls.Select({overflow.NotEqual(Col("d"))}).Collect()) == (std::vector<Cell>{{}}));
}

void BooleanLogicAndCheckedErrors() {
  const Schema schema{{{"a", Type::Boolean, true, {}}, {"b", Type::Boolean, true, {}},
      {"n", Type::Boolean, true, {}}, {"d", Type::Decimal128(38, 0), true, {}}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 16 << 20}); Session session(runtime, 8 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema,
      {{0, 0, 0, 1, 1, 1, {}, {}, {}}, {0, 1, {}, 0, 1, {}, 0, 1, {}},
       std::vector<Cell>(9), std::vector<Cell>(9)}, 7, true)}));
  const auto a = Col("a"), b = Col("b");
  auto result = input.Select({a.And(b).Alias("and"), a.Or(b).Alias("or"), a.Not().Alias("not"),
      a.IsNull().Alias("null"), a.IsNotNull().Alias("present")}).Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{0, 0, 0, 0, 1, {}, 0, {}, {}}));
  CHECK(Values(result, 1) == (std::vector<Cell>{0, 1, {}, 1, 1, 1, {}, 1, {}}));
  CHECK(Values(result, 2) == (std::vector<Cell>{1, 1, 1, 0, 0, 0, {}, {}, {}}));
  CHECK(Values(result, 3) == (std::vector<Cell>{0, 0, 0, 0, 0, 0, 1, 1, 1}));
  CHECK(Values(result, 4) == (std::vector<Cell>{1, 1, 1, 1, 1, 1, 0, 0, 0}));
  CHECK(!result.schema().fields[3].nullable && !result.schema().fields[4].nullable);
  auto grouped = input.GroupBy({Col("d").IsNotNull()}, {CountRows()}).Collect();
  CHECK(Values(grouped) == (std::vector<Cell>{0}));
  CHECK(Values(grouped, 1) == (std::vector<Cell>{9}));
  const auto overflow = LitDecimal("99999999999999999999999999999999999999").Add(LitDecimal("1"));
  const auto predicate = overflow.Less(LitDecimal("0"));
  // An error does not count if the other side decides alone. NULL does not.
  auto decided = input.Limit(1).Select({Lit(false).And(predicate).Alias("and"), predicate.Or(Lit(true)).Alias("or")}).Collect();
  CHECK(Values(decided) == (std::vector<Cell>{0}) && Values(decided, 1) == (std::vector<Cell>{1}));
  for (auto expression : {Lit(true).And(predicate), Lit(false).Or(predicate),
                         predicate.And(Col("n")).Not(), overflow.IsNull()}) {
    bool rejected = false;
    try { (void)input.Select({expression}).Collect(); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
    CHECK(rejected && runtime->stats().working_live_bytes == 0);
  }
  auto masked = input.Select({predicate.And(Col("n")).Equal(Col("n")).Alias("masked"),
      overflow.Add(Col("d")).IsNull().Alias("known")}).Collect();
  CHECK(Values(masked) == std::vector<Cell>(9));
  CHECK(Values(masked, 1) == std::vector<Cell>(9, 1));
}

void StringFlushWriters() {
  using namespace quixote::detail;
  const auto path = MakeTestDirectory("quixote-string-flush");
  constexpr size_t limit = 256 << 20;
  const Schema schema{{{"t", Type::Int64, false}, {"k", Type::Utf8, false}}};
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit);
  enum class Mode { DirectSingleRow, ComputedPlusMultiRowMorsel, OversizedSingleKey };
  for (Mode mode : {Mode::DirectSingleRow, Mode::ComputedPlusMultiRowMorsel, Mode::OversizedSingleKey}) {
    const bool oversized = mode == Mode::OversizedSingleKey;
    const bool computed_morsel = mode == Mode::ComputedPlusMultiRowMorsel;
    std::vector<std::string> keys;
    std::vector<Batch> batches;
    if (computed_morsel) {
      // 4 batches x 24 rows x 64 KiB = 1.5 MiB per morsel (> 1 MiB parallel_key_bytes),
      // while every individual key stays at 64 KiB (< 1 MiB), paired with a computed
      // fixed-width key (t + 7). Must stay on parallel flush.
      for (size_t b = 0; b < 4; ++b) {
        constexpr size_t rows = 24;
        auto t_buf = MutableBuffer::Allocate(storage, rows * sizeof(int64_t));
        std::vector<std::string> batch_keys;
        batch_keys.reserve(rows);
        for (size_t r = 0; r < rows; ++r) {
          const size_t i = b * rows + r;
          const int64_t t = static_cast<int64_t>(i % 21);
          std::memcpy(t_buf.data() + r * sizeof(int64_t), &t, sizeof(t));
          auto& key = keys.emplace_back(64 << 10, 'k');
          key += std::to_string(i);
          batch_keys.push_back(key);
        }
        std::vector<Column> cols{
            Column(std::move(t_buf).Freeze()),
            MakeStrings(storage, rows, 4, [&](size_t r) -> StringValue { return batch_keys[r]; }),
        };
        batches.push_back(MakeBatch(storage, schema, rows, cols));
      }
    } else {
      for (size_t i = 0; i < 96; ++i) {
        auto t_buf = MutableBuffer::Allocate(storage, sizeof(int64_t));
        const int64_t t = static_cast<int64_t>(i % 21);
        std::memcpy(t_buf.data(), &t, sizeof(t));
        // For DirectSingleRow every key is 64 KiB (< 1 MiB); OversizedSingleKey adds one 1 MiB+ key.
        auto& key = keys.emplace_back((oversized && i == 4) ? 1 << 20 : 64 << 10, 'k');
        key += std::to_string(i);
        std::vector<Column> cols{
            Column(std::move(t_buf).Freeze()),
            MakeStrings(storage, 1, 4, [&](size_t) -> StringValue { return key; }),
        };
        batches.push_back(MakeBatch(storage, schema, 1, cols));
      }
    }
    auto repeated = batches;
    repeated.insert(repeated.end(), batches.begin(), batches.end());
    auto input = std::make_shared<Input>(Table::FromBatches(schema, std::move(repeated)));
    auto plan = computed_morsel
        ? std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("t").Add(Lit(int64_t{7})).Alias("m"), Col("k")}, {CountRows()}))
        : std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(input, plan, output, true, 2, limit).invoke;
    static Executor* cpu;
    auto runtime = RuntimeAccess::Make({2, 2, limit + (1 << 20), path}, [](size_t n) {
      auto pool = MakeTestExecutor(n);
      cpu = pool.get();
      return pool;
    });
    Session session(runtime, limit);
    std::array<ControlledCall, 2> io;
    auto blocker = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
      if (io[index].entered.try_wait()) return InvokeResult::Finished;
      state.StartIO(index, [&, index] { io[index](); });
      return InvokeResult::Ready;
    }, 1 << 20, {}, 2);
    for (auto& call : io) call.entered.wait();

    // Untouched upstream buffers put the two nonempty group tables under
    // pressure without filling the query's 256 MiB of physical memory.
    std::array<MutableBuffer, 2> upstream;
    std::latch seeded(2);
    auto query = RuntimeAccess::Start(session, [&, body = std::move(invoke), first = true]
        (QueryState& state, size_t index) mutable {
      if (!first && !seeded.try_wait()) return InvokeResult::Waiting;
      const auto result = body(state, index);
      if (first) {
        first = false;
        upstream[index] = MutableBuffer::Allocate(state.budget(), 120 << 20);
        seeded.count_down();
        if (seeded.try_wait()) state.Wake();
      }
      std::lock_guard lock(output->mutex);
      return output->table ? InvokeResult::Finished : result;
    }, {}, {}, 2);
    // Table input does no I/O. With both disk workers held, the first pending
    // requests can only be writes. Both frames must be ready for bounded keys.
    cpu->Drain();
    const bool first_writer = !query->IsTerminal() && query->HasOutstandingIO(0);
    const bool second_writer = !query->IsTerminal() && query->HasOutstandingIO(1);
    upstream = {};
    for (auto& call : io) call.release.count_down();
    blocker->Wait();
    query->Wait();
    CHECK(first_writer);
    CHECK(second_writer == !oversized);
    CHECK(output->table && output->table->num_rows() == keys.size());
    std::unordered_set<std::string_view> expected(keys.begin(), keys.end());
    const size_t key_col = computed_morsel ? 1 : 0;
    const size_t count_col = computed_morsel ? 2 : 1;
    for (const auto& batch : output->table->batches()) {
      for (uint64_t i = 0; i < batch.num_rows(); ++i)
        CHECK(expected.erase(StringAt(Columns(batch)[key_col], i).value()) == 1);
    }
    CHECK(expected.empty());
    for (auto count : Values(*output->table, count_col)) CHECK(count == 2);
    output->table.reset();
    const auto stats = runtime->stats();
    CHECK(stats.total_spilled_bytes > 0 && stats.peak_working_bytes <= limit);
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
    CHECK(stats.held_bytes == 0);
    CHECK(std::filesystem::is_empty(path));
  }
  CHECK(std::filesystem::remove(path));
}

void ParallelSpillPublishRetryPreservesSource() {
  using namespace quixote::detail;
  const auto path = MakeTestDirectory("quixote-parallel-spill-publish-retry");
  constexpr size_t limit = 20 << 20;
  constexpr size_t kTotalKeys = 40'000;
  constexpr size_t kWideKeys = 3'200;
  constexpr size_t kWideLen = 4096;
  const Schema schema{{{"k", Type::Int64, false}, {"v", Type::Utf8, false}}};
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  const std::string wide_pad(kWideLen, 'W');
  const std::string tiny_pad = "tiny";
  std::vector<Batch> batches;
  constexpr size_t kBatches = 4;
  constexpr size_t kRowsPerBatch = kTotalKeys / kBatches;
  for (size_t b = 0; b < kBatches; ++b) {
    auto k_buf = MutableBuffer::Allocate(storage, kRowsPerBatch * sizeof(int64_t));
    std::vector<std::string> vals;
    vals.reserve(kRowsPerBatch);
    for (size_t r = 0; r < kRowsPerBatch; ++r) {
      const int64_t key = static_cast<int64_t>(b * kRowsPerBatch + r);
      std::memcpy(k_buf.data() + r * sizeof(int64_t), &key, sizeof(key));
      vals.push_back(static_cast<size_t>(key) < kWideKeys
          ? std::to_string(key) + ":" + wide_pad
          : std::to_string(key) + ":" + tiny_pad);
    }
    std::vector<Column> cols{
        Column(std::move(k_buf).Freeze()),
        MakeStrings(storage, kRowsPerBatch, 4, [&](size_t r) -> StringValue { return vals[r]; }),
    };
    batches.push_back(MakeBatch(storage, schema, kRowsPerBatch, cols));
  }
  auto input = std::make_shared<Input>(Table::FromBatches(schema, std::move(batches)));
  auto plan = std::make_shared<BoundPlan>(
      BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").AnyValue().Alias("av")}));
  auto output = std::make_shared<OutputState>();
  output->ordered_output = true;
  output->max_buffered = 4;
  auto invoke = MakePipeline(input, plan, output, false, 4, limit).invoke;
  auto runtime = MakeTestRuntime({4, 2, limit + (2 << 20), path});
  Session session(runtime, limit);

  std::mutex consumer_mutex;
  std::vector<uint8_t> seen(kTotalKeys, 0);
  size_t seen_count = 0;
  size_t batches_seen = 0;
  MutableBuffer pressure;

  auto query = RuntimeAccess::Start(session,
      [invoke = std::move(invoke), output, &consumer_mutex, &seen, &seen_count,
       &batches_seen, &pressure, &wide_pad, &tiny_pad](QueryState& state, size_t index) {
        const auto res = invoke(state, index);
        if (output->sink_wake.exchange(false)) state.Wake();  // As the driver of a query does: context 0 takes the batches.
        if (index == 0) {
          while (true) {
            std::optional<Batch> taken;
            bool wake = false;
            bool done = false;
            {
              std::lock_guard lock(output->mutex);
              taken = output->TakeBatch(&wake);
              done = !taken && output->finished;
            }
            if (wake) state.Wake();
            if (!taken) {
              if (done) {
                std::lock_guard lock(consumer_mutex);
                pressure = {};
                state.Wake();
                return InvokeResult::Finished;
              }
              break;
            }
            std::lock_guard lock(consumer_mutex);
            ++batches_seen;
            const auto cols = Columns(*taken);
            for (uint64_t r = 0; r < taken->num_rows(); ++r) {
              int64_t key = 0;
              std::memcpy(&key, cols[0].values.data() + (cols[0].offset + r) * sizeof(key), sizeof(key));
              CHECK(key >= 0 && static_cast<size_t>(key) < kTotalKeys);
              CHECK(seen[static_cast<size_t>(key)] == 0);
              seen[static_cast<size_t>(key)] = 1;
              ++seen_count;
              const auto val = StringAt(cols[1], r);
              CHECK(val.has_value());
              const auto expected = std::to_string(key) + ":" +
                  (static_cast<size_t>(key) < kWideKeys ? wide_pad : tiny_pad);
              CHECK(*val == expected);
            }
            taken.reset();
            // Once parallel publish begins, inject allocation pressure so a
            // wide-string slice must hit ResourceLimit, retry smaller batches,
            // and requeue its remainder while sibling workers finish other
            // slices of the same replay partition concurrently.
            if (batches_seen == 1 || batches_seen == 8) {
              pressure = {};
              const auto& st = *state.budget()->state();
              size_t free_bytes = 0;
              {
                std::lock_guard guard(st.ledger->mutex);
                free_bytes = st.limit > st.Used() ? st.limit - st.Used() : 0;
              }
              if (free_bytes > (384 << 10)) {
                try {
                  pressure = MutableBuffer::Allocate(state.budget(), free_bytes - (256 << 10));
                } catch (const EngineError& error) {
                  if (error.code() != ErrorCode::ResourceLimit) throw;
                }
              }
            } else if (batches_seen == 6 || batches_seen == 14) {
              pressure = {};
            }
            state.Wake();
          }
        }
        {
          std::lock_guard lock(output->mutex);
          if (!output->batch && output->finished) {
            if (index == 0) state.Wake();
            return InvokeResult::Finished;
          }
        }
        return res;
      }, {}, {}, 4);
  query->Wait();
  pressure = {};
  CHECK(seen_count == kTotalKeys);
  const auto stats = runtime->stats();
  CHECK(stats.total_spilled_bytes > 0 && stats.peak_working_bytes <= limit);
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
  CHECK(stats.held_bytes == 0);
  CHECK(std::filesystem::is_empty(path));
  CHECK(std::filesystem::remove(path));
}

// Groups from disk leave in slices. When not even one row of a slice finds memory, the batches that
// wait in the output still hold some, so the slice has to wait for them. Without any such batch
// nothing gives memory back, and the query has to end with an error. With `alone` the other contexts
// sleep meanwhile. Otherwise they could go on in the place of one that waits for nothing, and hide it.
void SpillOutputWaitsForMemory(bool comes_back, bool alone) {
  using namespace quixote::detail;
  const auto path = MakeTestDirectory("quixote-spill-output-waits");
  constexpr size_t limit = 20 << 20, rows = 40'000, batch_rows = 10'000;
  const Schema schema{{{"k", Type::Int64, false}, {"v", Type::Utf8, false}}};
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  const auto text = [](size_t key) { return std::to_string(key) + std::string(key < 3'200 ? 4096 : 4, 'w'); };
  std::vector<Batch> batches;
  for (size_t begin = 0; begin < rows; begin += batch_rows) {
    auto keys = MutableBuffer::Allocate(storage, batch_rows * sizeof(int64_t));
    std::vector<std::string> values;
    for (size_t r = 0; r < batch_rows; ++r) {
      const auto key = static_cast<int64_t>(begin + r);
      std::memcpy(keys.data() + r * sizeof(key), &key, sizeof(key));
      values.push_back(text(begin + r));
    }
    const std::vector<Column> columns{Column(std::move(keys).Freeze()),
        MakeStrings(storage, batch_rows, 4, [&](size_t r) -> StringValue { return values[r]; })};
    batches.push_back(MakeBatch(storage, schema, batch_rows, columns));
  }
  auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").AnyValue().Alias("v")}));
  auto output = std::make_shared<OutputState>();
  output->max_buffered = 4;
  auto invoke = MakePipeline(std::make_shared<Input>(Table::FromBatches(schema, std::move(batches))), plan, output,
                             false, 4, limit).invoke;
  // One worker, so that contexts run in turn and the test decides what happens between two calls.
  auto runtime = MakeTestRuntime({1, 1, limit + (2 << 20), path});
  Session session(runtime, limit);
  std::vector<uint8_t> seen(rows);
  std::vector<MutableBuffer> ballast;
  size_t calls_with_ballast = 0;
  const auto take_all_memory = [&](QueryState& state) {
    for (size_t bytes = limit; bytes >= 64;) {
      try {
        ballast.push_back(MutableBuffer::Allocate(state.budget(), bytes));
      } catch (const EngineError&) {
        bytes /= 2;
      }
    }
  };
  const auto take_batches = [&](QueryState& state) {
    for (;;) {
      bool wake = false;
      std::optional<Batch> batch;
      {
        std::lock_guard lock(output->mutex);
        batch = output->TakeBatch(&wake);
      }
      if (wake) state.Wake();
      if (!batch) return;
      const auto keys = Values(Table::FromBatches(plan->schema, {*batch}), 0);
      for (uint64_t r = 0; r < keys.size(); ++r) {
        const auto key = size_t(*keys[r]);
        CHECK(StringAt(Columns(*batch)[1], r) == text(key) && !std::exchange(seen[key], 1));
      }
    }
  };
  std::optional<size_t> awake;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (awake && *awake != index) return InvokeResult::Waiting;
    const auto result = invoke(state, index);
    bool waiting, finished;
    {
      std::lock_guard lock(output->mutex);
      waiting = output->Count();
      finished = output->finished;
    }
    // From the first batch on nothing is free. The contexts get their turns while it is still there.
    if (waiting && !calls_with_ballast) {
      take_all_memory(state);
      if (!comes_back) {
        take_batches(state);
        take_all_memory(state);
      }
      if (alone) awake = index;
    }
    if (!ballast.empty() || calls_with_ballast) ++calls_with_ballast;
    if (comes_back && calls_with_ballast && calls_with_ballast < 12) {
      state.Wake();
      return InvokeResult::Ready;
    }
    if (comes_back) {
      ballast.clear();
      awake.reset();
    }
    // From here on only the engine wakes its contexts, also when a blocked output gets room. If it
    // left one waiting for nothing, the query would never end.
    take_batches(state);
    return finished ? InvokeResult::Finished : result;
  }, {}, {}, 4);
  bool refused = false;
  try {
    query->Wait();
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::ResourceLimit);
    refused = true;
  }
  ballast.clear();
  CHECK(calls_with_ballast > 0 && refused == !comes_back);
  if (comes_back) CHECK(std::ranges::count(seen, 1) == rows);
  query = {};
  invoke = {};
  const auto stats = runtime->stats();
  CHECK(stats.total_spilled_bytes > 0 && stats.peak_working_bytes <= limit);
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
  CHECK(std::filesystem::is_empty(path) && std::filesystem::remove(path));
}

void AggregateStages() {
  const Schema schema{{{"key", Type::Int64, true, {}}, {"value", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 16 << 20}); Session session(runtime, 8 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema,
      {{1, 1, 2, 2, {}, {}}, {10, {}, -1, -2, 4, 6}}, 3, true)}));
  auto grouped = input.GroupBy({Col("key")}, {Col("value").Sum().Alias("total")});
  auto query = grouped.Filter(Lit(int64_t{0}).LessEqual(Col("total")))
      .Select({Col("key").Alias("k"), Col("total").Add(Lit(int64_t{10})).Alias("shifted")});
  auto result = query.Collect();
  const auto keys = Values(result, 0), values = Values(result, 1);
  std::vector<std::pair<Cell, Cell>> rows;
  for (std::size_t i = 0; i < keys.size(); ++i) rows.emplace_back(keys[i], values[i]);
  std::sort(rows.begin(), rows.end());
  CHECK(rows == (std::vector<std::pair<Cell, Cell>>{{{}, 20}, {1, 20}}));
  auto reduced = query.Select({Col("shifted").Sum().Alias("sum"), CountRows().Alias("groups")}).Collect();
  CHECK(Values(reduced) == (std::vector<Cell>{40}));
  CHECK(Values(reduced, 1) == (std::vector<Cell>{2}));
  auto empty = input.Filter(Lit(false)).Select({Col("value").Sum().Alias("total"), CountRows().Alias("n")})
      .Filter(Col("total").IsNull()).Select({Col("n").Add(Lit(int64_t{1})).Alias("answer")}).Collect();
  CHECK(Values(empty) == (std::vector<Cell>{1}));
  auto stream = query.Stream();
  std::vector<Batch> retained;
  while (auto batch = stream.Next()) retained.push_back(std::move(*batch));
  CHECK(Table::FromBatches(query.schema(), std::move(retained)).num_rows() == 2);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void QuantilesOfGroups() {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{1, 1, 2, {}, 1}, {9, 1, {}, 4, 2}}, 3, true),
      FixtureBatch(schema, {{1, {}, 1, 3, 3}, {7, 8, {}, 5, 6}}, 1, true)}));
  const auto tenths = [](const char* name) {
    return Col(name).Multiply(Lit(10.0)).Round().Cast(Type::Int64).Alias(name);
  };
  const auto v = Col("v");
  auto result = query.GroupBy({Col("k")}, {v.Median().Alias("m"), v.Count().Alias("n"),
                                          v.QuantileCont(0.9).Alias("c"), v.QuantileDisc(0.5).Alias("d")})
                    .Select({Col("k"), tenths("m"), Col("n"), tenths("c"), Col("d")}).Sort({{"k"}}).Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{1, 2, 3, {}}));
  CHECK(Values(result, 1) == (std::vector<Cell>{45, {}, 55, 60}));
  CHECK(Values(result, 2) == (std::vector<Cell>{4, 0, 2, 2}));
  CHECK(Values(result, 3) == (std::vector<Cell>{84, {}, 59, 76}));
  CHECK(Values(result, 4) == (std::vector<Cell>{2, {}, 5, 4}));
  result = query.Select({v.QuantileDisc(1).Alias("top"), v.Sum().Alias("s")}).Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{9}));
  CHECK(Values(result, 1) == (std::vector<Cell>{42}));
  CHECK(Values(query.Limit(0).Select({v.QuantileDisc(0).Alias("low")}).Collect()) == (std::vector<Cell>{{}}));
  for (const double fraction : {-0.5, 1.5}) {
    bool rejected = false;
    try { (void)v.QuantileCont(fraction); } catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
    CHECK(rejected);
  }
}

void QuantileOfOverlappingSlices() {
  using namespace quixote::detail;
  const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime();
  Session session(runtime);
  auto owner = std::make_shared<QueryBudget>(RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), 1 << 20);
  const int64_t values[] = {-1, 5, 2, 90, 9, 8, 1};
  const auto data = Buffer::Copy(owner, std::as_bytes(std::span(values)));
  const auto part = [&](uint64_t start) { return MakeBatch(owner, schema, 2, std::array{Column{data, {}, start}}); };
  // The same allocation covers all six rows, but 90 is in the gap and 5 and 2 occur twice.
  auto table = Table::FromBatches(schema, {part(1), part(4), part(1)});
  const auto v = Col("v");
  auto result = session.FromTable(table).Select({v.QuantileDisc(1).Alias("top"), v.QuantileDisc(0.25).Alias("q")}).Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{9}));
  CHECK(Values(result, 1) == (std::vector<Cell>{2}));
}

// Leave space for one column of three values and its bookkeeping. The
// second column needs the space the partials of the first one occupied.
void MergeCollectedWithinBudget() {
  using namespace quixote::detail;
  constexpr size_t bytes = 16 << 10, limit = 1 << 20;
  const Schema schema{{{"s", Type::Utf8, false, {}}, {"t", Type::Utf8, false, {}}}, {}};
  auto storage = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit);
  std::vector<Batch> batches;
  for (char c : {'c', 'a', 'b'}) {
    batches.push_back(BuildBatch(storage, schema, 1, [&](size_t column) {
      const std::string text(bytes, column ? c + 3 : c);
      return MakeStrings(storage, 1, 4, [&](size_t) -> StringValue { return text; });
    }));
  }
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, limit);
  const auto table = Table::FromBatches(schema, std::move(batches));
  auto output = std::make_shared<OutputState>();
  auto plan = std::make_shared<BoundPlan>(BindSelect(BindInput(schema), {Col("s").Median(), CountRows(), Col("t").Median()}));
  const auto contexts = table.batches().size();
  auto invoke = MakePipeline(std::make_shared<Input>(table), plan, output, true, contexts, limit).invoke;
  size_t fed = 0;
  auto query = RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](QueryState& state, size_t index) {
    if (fed < contexts) {
      if (index != fed) return InvokeResult::Waiting;
      invoke(state, index);
      if (++fed == contexts) state.RestrictWorkingMemory(4 * bytes);
      state.Wake();
      return InvokeResult::Ready;
    }
    const auto result = output->table ? InvokeResult::Finished : invoke(state, index);
    if (!output->table) return result;
    state.Wake();
    return InvokeResult::Finished;
  }, {}, [output] { output->Fail(); }, contexts);
  query->Wait();
  CHECK(output->table && output->table->num_rows() == 1);
  CHECK(StringAt(Columns(output->table->batches()[0])[0], 0) == std::string(bytes, 'b'));
  CHECK(Values(*output->table, 1) == (std::vector<Cell>{3}));
  CHECK(StringAt(Columns(output->table->batches()[0])[2], 0) == std::string(bytes, 'e'));
}

// The group already occupies 256 bytes. With a sample of two, 128 bytes more suffice
// for the answer and the candidates, but cannot hold another copy of the group.
void QuantileWithLittleScratch() {
  using namespace quixote::detail;
  const auto v = Col("v");
  alignas(int64_t) std::byte storage[128];
  const auto evaluate = [&](const auto& numbers, Type type, Expr aggregate, bool little = true) {
    // One for each call, because release() of the standard library of Windows does not give `storage` back.
    std::pmr::monotonic_buffer_resource small(storage, sizeof(storage), std::pmr::null_memory_resource());
    const Schema schema{{{"v", type, false, {}}}, {}};
    const auto plan = BindSelect(BindInput(schema), {aggregate});
    Vector group;
    group.string_literal = {reinterpret_cast<const char*>(numbers.data()), sizeof(numbers)};
    KernelScratch::Slot out(little ? &small : std::pmr::get_default_resource());
    out.values.resize(1);
    out.validity.resize(1);
    EvaluateQuantile(*plan.values.front(), group, 1, {}, out, nullptr, 2);
    CHECK(out.validity[0] == 1);
    return std::bit_cast<double>(out.values[0]);
  };
  std::array<int64_t, 32> numbers;
  // Flip the low bit to change an unsampled value in the same half.
  const auto left = SampledRow(0, 16), right = SampledRow(1, 16);
  std::fill_n(numbers.begin(), 16, -2);
  std::fill_n(numbers.begin() + 16, 16, 9);
  CHECK(evaluate(numbers, Type::Int64, v.Median()) == 3.5);
  numbers[left ^ 1] = 5;
  numbers[right ^ 1] = 1;
  CHECK(evaluate(numbers, Type::Int64, v.Median()) == 3);
  // The last, unpaired row is the only value between the two bounds.
  std::array<int64_t, 33> odd;
  std::fill_n(odd.begin(), 16, -2);
  std::fill_n(odd.begin() + 16, 16, 9);
  odd.back() = 5;
  CHECK(evaluate(odd, Type::Int64, v.Median()) == 5);
  std::array<double, 32> floating;
  std::fill_n(floating.begin(), 16, -0.0);
  std::fill_n(floating.begin() + 16, 16, std::numeric_limits<double>::quiet_NaN());
  floating[right ^ 1] = 8.5;
  CHECK(evaluate(floating, Type::Float64, v.Median()) == 4.25);
  // Neither extreme occurs in the sample. The discrete result must be a value from the input.
  constexpr uint64_t nan = 0xfff8000000000421ULL;
  floating.fill(7);
  floating[left ^ 1] = -9;
  floating[right ^ 1] = std::bit_cast<double>(nan);
  CHECK(evaluate(floating, Type::Float64, v.QuantileCont(0)) == -9);
  CHECK(std::bit_cast<uint64_t>(evaluate(floating, Type::Float64, v.QuantileDisc(1))) == nan);

  // Both samples are -1. Only the lower of the two middle values is in range.
  std::fill_n(numbers.begin(), 16, -1);
  std::fill_n(numbers.begin() + 16, 16, 17);
  std::swap(numbers[left ^ 1], numbers[right]);
  CHECK(evaluate(numbers, Type::Int64, v.Median(), false) == 8);
  // All 30 other values lie between the samples, overflowing the candidate buffer.
  numbers.fill(17);
  numbers[left] = -1;
  numbers[right] = 80;
  CHECK(evaluate(numbers, Type::Int64, v.Median(), false) == 17);
}

void KeptRowsAndPairStatistics() {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{1, 1, 2, {}, 1}, {9, 1, {}, 4, 2}}, 3, true),
      FixtureBatch(schema, {{1, {}, 1, 3, 3}, {7, 8, {}, 5, 6}}, 1, true)}));
  const auto v = Col("v");
  const auto twice = v.Multiply(Lit(int64_t{2}));
  auto result = query.GroupBy({Col("k")}, {v.First({{"v", true, true}}).Alias("null_first"), v.First({{"v"}}).Alias("least"),
                                          twice.ArgMax(v).Alias("top"), twice.ArgMin(v).Alias("low"),
                                          twice.RegrSlope(v).Alias("slope"), v.CovarSamp(v).Alias("samp")})
                    .Select({Col("k"), Col("null_first"), Col("least"), Col("top"), Col("low"),
                             Col("slope").Cast(Type::Int64), Col("samp").Multiply(Lit(10.0)).Round().Cast(Type::Int64).Alias("samp")})
                    .Sort({{"k"}}).Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{1, 2, 3, {}}));
  CHECK(Values(result, 1) == (std::vector<Cell>{{}, {}, 6, 8}));
  CHECK(Values(result, 2) == (std::vector<Cell>{1, {}, 5, 4}));
  CHECK(Values(result, 3) == (std::vector<Cell>{18, {}, 12, 16}));
  CHECK(Values(result, 4) == (std::vector<Cell>{2, {}, 10, 8}));
  CHECK(Values(result, 5) == (std::vector<Cell>{2, {}, 2, 2}));
  CHECK(Values(result, 6) == (std::vector<Cell>{149, {}, 5, 80}));
  result = query.Select({v.CovarPop(v).Alias("pop"), v.Corr(twice).Alias("corr")})
               .Select({Col("pop").Round().Cast(Type::Int64),
                        Col("corr").Multiply(Lit(1000.0)).Round().Cast(Type::Int64)}).Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{7}));
  CHECK(Values(result, 1) == (std::vector<Cell>{1000}));
}

// Two partial states of one pair each. The product of their differences exceeds a double, half of it does not.
void MergedPairTotalsKeepLargeNumbers() {
  using namespace quixote::detail;
  struct Totals { uint64_t count; double mean_y, mean_x, yy, xx, yx; };
  const auto bytes = [](double value) {
    const Totals totals{1, value, value, 0, 0, 0};
    return std::string(reinterpret_cast<const char*>(&totals), sizeof(totals));
  };
  const BoundExpr aggregate{Op::CoMoments, Type::LargeBinary(), true};
  std::pmr::string state(bytes(0));
  MergeStored(aggregate, bytes(1.5e154), state);
  Totals merged;
  CHECK(state.size() == sizeof(merged));
  std::memcpy(&merged, state.data(), sizeof(merged));
  CHECK(merged.count == 2 && merged.mean_y == 7.5e153 && merged.mean_x == 7.5e153);
  for (const double total : {merged.yy, merged.xx, merged.yx}) CHECK(std::abs(total / 1.125e308 - 1) < 1e-12);
}

// One group can hold every row, and reading it takes one call. A cancelled query stops inside it.
void CancelledAggregateStops() {
  using namespace quixote::detail;
  const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
  const auto v = Col("v");
  std::string numbers(8 * 70000, '\0');
  for (int64_t i = 0; i < 70000; ++i) {
    const int64_t value = i * 7919 % 70001;
    std::memcpy(numbers.data() + 8 * i, &value, sizeof(value));
  }
  // Each row is its size, whether it is valid, and its value.
  std::string rows;
  for (int64_t i = 0; i < 5000; ++i) {
    const uint32_t size = 9;
    rows.append(reinterpret_cast<const char*>(&size), sizeof(size));
    rows.push_back(1);
    rows.append(reinterpret_cast<const char*>(&i), sizeof(i));
  }
  // Each string is its size and its bytes. So few are compared without a check, so only reading them can stop.
  std::string strings;
  for (int64_t i = 0; i < 5000; ++i) {
    const uint32_t size = 1;
    strings.append(reinterpret_cast<const char*>(&size), sizeof(size));
    strings.push_back('a');
  }
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  for (const auto& [aggregate, bytes] : {std::pair{v.Median(), &numbers}, std::pair{v.ListAgg(), &rows},
                                         std::pair{v.Cast(Type::Utf8).Median(), &strings}}) {
    const auto plan = BindSelect(BindInput(schema), {aggregate.Alias("o")});
    for (const bool cancel : {false, true}) {
      std::optional<ErrorCode> error;
      bool valid = false;
      auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
        BudgetResource resource(state.budget());
        const auto collected = MakeStrings(state.budget(), 1, 8, [&](size_t) { return StringValue(*bytes); });
        KernelScratch scratch(&resource);
        scratch.query = &state;
        if (cancel) session.Cancel();
        try {
          valid = IsValid(Evaluate(scratch, *plan.values.front(), {&collected, 1}, 0, 1, {}), 0);
        } catch (const EngineError& e) {
          error = e.code();
        }
        return cancel ? InvokeResult::Cancelled : InvokeResult::Finished;
      });
      try { query->Wait(); } catch (const EngineError&) {}
      CHECK(error == (cancel ? std::optional(ErrorCode::Cancelled) : std::nullopt));
      CHECK(valid == !cancel);
    }
  }
}

void OrderedLimits() {
  const Schema schema{{{"x", Type::Int64, true, {{"field", "keep"}}}}, {{"schema", "keep"}}};
  auto runtime = MakeTestRuntime({1, 1, 16 << 20}); Session session(runtime, 4 << 20);
  auto input = session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {{0, 1, 2, 3, {}, 5}}, 3, true)}));
  CHECK(Values(input.Limit(4).Filter(Lit(int64_t{2}).LessEqual(Col("x"))).Collect()) ==
        (std::vector<Cell>{2, 3}));
  CHECK(Values(input.Filter(Lit(int64_t{2}).LessEqual(Col("x"))).Limit(4).Collect()) ==
        (std::vector<Cell>{2, 3, 5}));
  CHECK(Values(input.Limit(2).Select({Col("x").Sum()}).Collect()) == (std::vector<Cell>{1}));
  CHECK(Values(input.Limit(UINT64_MAX, 3).Limit(2, 1).Collect()) == (std::vector<Cell>{{}, 5}));
  CHECK(input.Limit(1, UINT64_MAX).Collect().num_rows() == 0);
  CHECK(input.Limit(0).schema() == schema);
  CHECK(input.Limit(0).Collect().num_rows() == 0);
  CHECK(Values(input.Limit(0).Select({Col("x").Sum(), CountRows()}).Collect(), 0) ==
        (std::vector<Cell>{{}}));
  CHECK(Values(input.Limit(0).Select({CountRows()}).Collect()) == (std::vector<Cell>{0}));
  CHECK(input.Select({Col("x").Sum()}).Limit(0).Collect().num_rows() == 0);
  auto stream = input.Limit(UINT64_MAX).Limit(3).Stream({.max_contexts = 4});
  std::vector<Batch> held;
  while (auto batch = stream.Next()) held.push_back(*batch);
  CHECK(Values(Table::FromBatches(schema, std::move(held))) == (std::vector<Cell>{0, 1, 2}));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void LimitDrainsAcceptedSourceIO(uint64_t offset) {
  using namespace quixote::detail;
  struct TailSource final : BatchSource {
    TailSource(Batch value, bool failure) : batch(std::move(value)), fail(failure),
        entered(entered_promise.get_future().share()) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (++calls == 1) return batch;
      entered_promise.set_value();
      release.wait();
      throw EngineError(fail ? ErrorCode::IO : ErrorCode::Cancelled, "accepted tail read stopped");
    }
    void RequestCancel() noexcept override {
      ++cancels;
      if (!released.exchange(true)) release.count_down();
    }
    Batch batch;
    bool fail;
    std::promise<void> entered_promise;
    std::shared_future<void> entered;
    std::latch release{1};
    std::atomic<int> calls{0}, cancels{0};
    std::atomic<bool> released{false};
  };
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  for (bool fail : {false, true}) {
    auto runtime = MakeTestRuntime({1, 1, 8 << 20}); Session session(runtime, 4 << 20);
    auto source = std::make_shared<TailSource>(FixtureBatch(schema, {{1, 2, 3}}), fail);
    auto output = std::make_shared<OutputState>();
    // A moved-from std::function can still own its pipeline. Release all
    // submission-side captures before checking the runtime's drain.
    auto state = [&] {
      auto prepared = MakePipeline(std::make_shared<Input>(source),
          std::make_shared<BoundPlan>(BindLimit(BindInput(schema), 1, offset)), output, false, 4, 4 << 20);
      // One CPU worker makes the gate deterministic: after the first data quantum,
      // publishing its channel batch also submits the tail read. Hold that return
      // until the real I/O worker has entered Next, before allowing Limit to run.
      struct Gate { bool ready = false, gated = false; };
      auto gate = std::make_shared<Gate>();
      auto invocation = [body = std::move(prepared.invoke), source, gate](QueryState& query, std::size_t index) {
        const auto result = body(query, index);
        if (result == InvokeResult::Waiting && gate->ready && !gate->gated) {
          gate->gated = true;
          if (source->entered.wait_for(2s) != std::future_status::ready)
            throw EngineError(ErrorCode::Internal, "tail read did not start");
        }
        gate->ready |= result == InvokeResult::Ready;
        return result;
      };
      return RuntimeAccess::Start(RuntimeAccess::Bind(session), std::move(invocation), {},
          [output, cancel = prepared.cancel_sources] { output->Fail(); cancel(); },
          4, prepared.reservation);
    }();
    std::optional<Batch> retained;
    bool notified;
    {
      std::unique_lock lock(output->mutex);
      // An accepted I/O failure can reach QueryState before its hook clears
      // the queued batch. Observe the failure instead of racing that handoff.
      notified = output->changed.wait_for(lock, 3s, [&] {
        return output->failed || (!fail && output->batch.has_value());
      });
      if (notified && !output->failed) {
        state->TransferOutput(*output->batch);
        retained = std::move(output->batch); output->batch.reset();
      }
    }
    state->Wake();
    const bool drained = state->WaitFor(3s);
    if (!drained) state->Cancel();
    bool saw_io_error = false;
    try { state->Wait(); }
    catch (const EngineError& e) {
      saw_io_error = e.code() == ErrorCode::IO && std::string(e.what()) == "accepted tail read stopped";
      if (!saw_io_error) throw;
    }
    CHECK(notified && drained && source->calls == 2 && source->cancels >= 1);
    CHECK(saw_io_error == fail);
    if (!fail) {
      CHECK(retained && retained->num_rows() == 1);
      CHECK(Values(Table::FromBatches(schema, {*retained})) == (std::vector<Cell>{static_cast<int64_t>(offset + 1)}));
    }
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
}

void StagedSourceOwnershipAndCancellation() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const auto batch = FixtureBatch(schema, {{1, 1, 2}});
  auto runtime = MakeTestRuntime({1, 1, 8 << 20}); Session session(runtime, 4 << 20);
  auto source = std::make_shared<Source>(batch, true);
  auto query = session.FromSource(source).GroupBy({Col("x")}, {CountRows().Alias("n")})
      .Select({Col("n").Add(Lit(int64_t{1})).Alias("answer")});
  auto active = query.Stream();
  source->entered.wait();
  auto competing = query.Stream();
  CHECK(competing.WaitFor(2s));
  bool rejected = false;
  try { (void)competing.Next(); }
  catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
  const bool owner_untouched = source->cancel_calls == 0;
  source->Release();
  CHECK(rejected && owner_untouched);
  std::vector<Cell> values;
  while (auto output = active.Next()) {
    auto next = Values(Table::FromBatches(query.schema(), {*output}));
    values.insert(values.end(), next.begin(), next.end());
  }
  std::sort(values.begin(), values.end());
  CHECK(values == (std::vector<Cell>{2, 3}));
  auto failed = session.FromSource(std::make_shared<Source>(batch, false, true))
      .Select({Col("x").Sum().Alias("total")}).Select({Col("total").Add(Lit(int64_t{1}))}).Stream();
  CHECK(failed.WaitFor(2s));
  bool original = false;
  try { (void)failed.Next(); }
  catch (const EngineError& e) {
    original = e.code() == ErrorCode::IO && std::string(e.what()) == "fixture source failure";
  }
  CHECK(original);
  auto blocked = std::make_shared<Source>(batch, true);
  auto cancelled = session.FromSource(blocked).Select({Col("x").Sum().Alias("total")})
      .Select({Col("total").Add(Lit(int64_t{1}))}).Limit(1).Stream();
  blocked->entered.wait();
  auto stop = std::async(std::launch::async, [&] {
    session.Cancel();
    try { (void)cancelled.Next(); }
    catch (const EngineError& e) { return e.code() == ErrorCode::Cancelled; }
    return false;
  });
  const bool settled = stop.wait_for(2s) == std::future_status::ready;
  blocked->Release();  // Let a failed cancellation assertion unwind without hanging.
  CHECK(stop.get() && settled && blocked->cancel_calls == 1);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void StringSearchParity() {
  using namespace quixote::detail;
  const auto native = NativeByteSearch();
  for (size_t n = 0; n <= 128; ++n) {
    for (size_t k = 0; k <= n; ++k) {
      std::string storage(n + 1, 'a');
      if (k < n) storage[k + 1] = 'x';
      const auto text = std::string_view(storage).substr(1);
      CHECK(FindByteScalar(text, 'x') == k);
      CHECK(native(text, 'x') == k);
      for (auto needle : {"", "x", "ax", "xa", "xx", "aaaaa"}) {
        const bool found = text.find(needle) != text.npos;
        CHECK(ContainsString(text, needle, FindByteScalar) == found);
        CHECK(ContainsString(text, needle, native) == found);
      }
      const bool like = n >= 2 && k == n - 2;
      CHECK(LikeString(text, "%x_", FindByteScalar) == like);
      CHECK(LikeString(text, "%x_", native) == like);
    }
  }
}

// Walked as a tree, this expression has 2^60 nodes.
void RemappedColumnsKeepSharedParts() {
  using namespace quixote::detail;
  std::shared_ptr<const BoundExpr> expr = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Int64, false, 7});
  constexpr int levels = 60;
  for (int level = 0; level < levels; ++level)
    expr = std::make_shared<BoundExpr>(BoundExpr{Op::Add, Type::Int64, false, 0, 0, expr, expr});
  const auto copy = RemapColumns(expr, [](size_t column) { return column + 1; });
  const auto* node = copy.get();
  for (int level = 0; level < levels; ++level, node = node->left.get()) CHECK(node->left == node->right);
  CHECK(node->op == Op::Column && node->column == 8);
}

// A program can write an expression in a loop that uses the step before twice. Python and C++ keep each step once, but planning goes to a
// part as often as it stands there. So every call that takes expressions counts them first, and the limit is lowered here to see that.
void ExpressionsThatRepeatTheirPartsAreRefused() {
  const Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  const Schema schema{{{"k", Type::Int64, false, {}}, {"n", Type::Int64, false, {}}}, {}};
  const auto rows = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1, 2}, {3, 4}})}));
  const auto doubled = [](int times, Expr e) {
    for (int i = 0; i < times; ++i) e = e.Add(e);
    return e;
  };
  // Each call with an expression in every place that it has for one.
  using Call = std::function<Query(const std::function<Expr(Expr)>&)>;
  const auto n = Col("n"), other = Col("n_right");
  const std::vector<Call> calls{
      [&](const auto& make) { return rows.Filter(make(n).Greater(Lit(int64_t{0}))); },
      [&](const auto& make) { return rows.Select({Col("k"), make(n).Alias("n")}); },
      [&](const auto& make) { return rows.Select({make(n).Sum().Alias("n")}); },
      [&](const auto& make) { return rows.GroupBy({make(n).Alias("g")}, {CountRows().Alias("n")}); },
      [&](const auto& make) { return rows.GroupBy({Col("k")}, {make(n).Sum().Alias("n")}); },
      [&](const auto& make) { return rows.GroupBy({Col("k")}, {make(n.Sum()).Alias("n")}); },
      [&](const auto& make) { return rows.Join(rows, {"k"}, {"k"}, JoinType::Inner, make(n).LessEqual(make(other))); },
      [&](const auto& make) { return rows.Join(rows, {"k"}, {"k"}, JoinType::LeftAnti, make(n).Less(make(other))); },
      [&](const auto& make) { return rows.JoinUsing(rows, {"k"}, JoinType::Inner, make(n).LessEqual(make(other))); },
      [&](const auto& make) { return rows.JoinUsing(rows, {"k"}, JoinType::LeftSemi, make(n).LessEqual(make(other))); },
      [&](const auto& make) { return rows.Window({}, {{"k"}}, {make(n).Sum().Alias("s")}); },
      [&](const auto& make) { return rows.Window({}, {{"k"}}, {make(n.Sum()).Alias("s")}); },
      [&](const auto& make) { return rows.WindowJoin(rows, {}, {}, "k", "k", {make(n).Sum().Alias("s")}, {0, 0}); },
      [&](const auto& make) { return rows.WindowJoin(rows, {}, {}, "k", "k", {make(n.Sum()).Alias("s")}, {0, 0}); },
      [&](const auto& make) { return rows.WindowJoin(rows, {}, {}, "k", "k", {CountRows().Alias("s")}, {make(Col("k")), make(Col("k"))}); }};
  const struct Limit {
    explicit Limit(size_t most) { quixote::detail::max_plan_work = most; }
    ~Limit() { quixote::detail::max_plan_work = usual; }
    size_t usual = quixote::detail::max_plan_work;
  } limit(1000);
  for (const auto& call : calls) {
    CHECK(call([&](const Expr& e) { return doubled(7, e); }).Collect().num_rows() > 0);
    std::string message;
    try { (void)call([&](const Expr& e) { return doubled(10, e); }); }
    catch (const EngineError& e) { if (e.code() == ErrorCode::ResourceLimit) message = e.what(); }
    CHECK(message.find("repeats its parts") != std::string::npos);
  }
  // Several that fit alone can be too much together.
  const auto eight = doubled(8, n);
  CHECK(Values(rows.Select({eight.Alias("a")}).Collect(), 0) == (std::vector<Cell>{3 * 256, 4 * 256}));
  bool refused = false;
  try { (void)rows.Select({eight.Alias("a"), eight.Alias("b"), eight.Alias("c")}); }
  catch (const EngineError& e) { refused = e.code() == ErrorCode::ResourceLimit; }
  CHECK(refused);

  const auto refuses = [](const std::function<Query()>& call) {
    try { (void)call(); }
    catch (const EngineError& e) { return e.code() == ErrorCode::ResourceLimit && std::string(e.what()).find("repeats its parts") != std::string::npos; }
    return false;
  };
  // That also holds for the different places of one call.
  CHECK(rows.GroupBy({eight.Alias("g")}, {CountRows().Alias("n")}).Collect().num_rows() == 2);
  CHECK(refuses([&] { return rows.GroupBy({eight.Alias("g")}, {eight.Sum().Alias("n")}); }));
  CHECK(refuses([&] { return rows.WindowJoin(rows, {}, {}, "k", "k", {eight.Sum().Alias("s")}, {doubled(8, Col("k")), Col("k")}); }));
  // An end of the range without any column is searched for one. That is an error of another kind, unless it is refused before.
  const auto number = doubled(10, Lit(int64_t{0}));
  CHECK(refuses([&] { return rows.WindowJoin(rows, {}, {}, "k", "k", {CountRows().Alias("s")}, {number, 0}); }));
  CHECK(refuses([&] { return rows.WindowJoin(rows, {}, {}, "k", "k", {CountRows().Alias("s")}, {0, number}); }));

  // A BETWEEN of lists has its first part once, and compares it twice.
  const auto flag = [](bool value) { return ListPack({Lit(value)}); };
  const auto nested = [&](int times) {
    Expr e = ListPack({n.Greater(Lit(int64_t{3}))});
    for (int i = 0; i < times; ++i) e = ListPack({quixote::detail::ExprAccess::Between(e, flag(false), flag(true))});
    return e.ListLength();
  };
  CHECK(rows.Select({nested(3).Alias("n")}).Collect().num_rows() == 2);
  CHECK(refuses([&] { return rows.Select({nested(40).Alias("n")}); }));
  // Each of these fits alone, and the sum of them does not.
  CHECK(rows.Select({nested(5).Alias("n")}).Collect().num_rows() == 2);
  CHECK(refuses([&] { return rows.Select({doubled(4, nested(5)).Alias("n")}); }));
  // What a BETWEEN gives is no list. So a long row of them, each about the one before, repeats nothing.
  Expr chain = n.Greater(Lit(int64_t{3}));
  for (int i = 0; i < 40; ++i) chain = quixote::detail::ExprAccess::Between(chain, Lit(false), Lit(true));
  CHECK(rows.Filter(chain).Collect().num_rows() == 2);

  // An expression that is only long stays allowed, also if it uses some of its parts several times, and a short one that uses a part often.
  CHECK(Values(rows.Select({Greatest(std::vector(150, n.Add(n))).Alias("most")}).Collect(), 0) == (std::vector<Cell>{6, 8}));
  std::vector<Expr> different, shared, flags;
  for (int64_t i = 0; i < 400; ++i) different.push_back(n.Add(Lit(i)).Modulo(Lit(int64_t{7})));
  CHECK(rows.Select({Greatest(different).Alias("most")}).Collect().num_rows() == 2);
  for (int64_t i = 0; i < 400; ++i) flags.push_back(n.Greater(Lit(i)));
  CHECK(rows.Filter(quixote::detail::ExprAccess::Between(ListPack(flags), flag(false), ListPack(std::vector(5, Lit(true))))).Collect().num_rows() == 2);
  for (int i = 0; i < 4; ++i) shared.push_back(Greatest(different).Add(Lit(int64_t{i})));
  CHECK(Values(rows.Select({Greatest(shared).Alias("most")}).Collect(), 0) == (std::vector<Cell>{9, 9}));
}

// One row of an expression with 2^13 nodes. Without the check a cancelled query computes it all.
void CancelEndsALongExpression() {
  using namespace quixote::detail;
  Session session(Runtime::Make({.cpu_threads = 1, .io_threads = 1, .memory_limit = 1 << 20}), 1 << 20);
  std::shared_ptr<const BoundExpr> expr = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Int64, false});
  for (int level = 0; level < 12; ++level)
    expr = std::make_shared<BoundExpr>(BoundExpr{Op::Add, Type::Int64, false, 0, 0, expr, expr});
  BoundPlan plan{Schema{{{"n", Type::Int64, false}}}, {expr}};
  std::optional<int64_t> before;
  bool cancelled = false;
  const auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
    const auto budget = state.budget();
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    scratch.query = &state;
    const std::array<int64_t, 1> one{1};
    const std::array<Column, 1> input{Column{Buffer::Copy(budget, std::as_bytes(std::span(one)))}};
    const auto evaluate = [&] { return Project(budget, &resource, scratch, plan, input, 0, 1, {}); };
    int64_t value;
    std::memcpy(&value, Columns(evaluate())[0].values.data(), sizeof(value));
    before = value;
    state.Cancel();
    try { evaluate(); }
    catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
    return InvokeResult::Finished;
  });
  try { query->Wait(); }
  catch (const EngineError& e) { if (e.code() != ErrorCode::Cancelled) throw; }
  CHECK(before == 4096);
  CHECK(cancelled);
}

// A single text can have very many parts.
void CancelEndsTheSplitOfAText() {
  using namespace quixote::detail;
  Session session(Runtime::Make({.cpu_threads = 1, .io_threads = 1, .memory_limit = 1 << 20}), 1 << 20);
  for (const char* separator : {"", ","}) {
    const auto plan = BindSelect(BindInput(Schema{{{"s", Type::Utf8}}}), {ExprAccess::Split(Col("s"), LitUtf8(separator)).Alias("p")});
    uint64_t parts = 0;
    bool cancelled = false;
    const auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
      BudgetResource resource(state.budget());
      KernelScratch scratch(&resource);
      scratch.query = &state;
      const auto text = MakeStrings(state.budget(), 1, 4, [&](size_t) { return StringValue("a,b,c"); });
      const auto evaluate = [&] { return ListSize(CellAt(plan.values.front()->type, Evaluate(scratch, *plan.values.front(), {&text, 1}, 0, 1, {}), 0).nested); };
      parts = evaluate();
      state.Cancel();
      try { evaluate(); }
      catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
      return InvokeResult::Finished;
    });
    try { query->Wait(); }
    catch (const EngineError& e) { if (e.code() != ErrorCode::Cancelled) throw; }
    CHECK(parts == (*separator ? 3 : 5) && cancelled);
  }
}

void ConditionalStringScratchAcrossBatches() {
  using namespace quixote::detail;
  const Schema schema{{{"n", Type::Int64}, {"s", Type::Utf8}}};
  const auto condition = Col("n").Cast(Type::Int32).IsNotNull();
  const auto plan = BindSelect(BindInput(schema), {IfElse(condition, Col("s"), LitUtf8(""))});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  auto project_batch = [&](int64_t first, StringValue second) {
    const std::array<int64_t, 2> numbers{first, 0};
    const std::array<Column, 2> input{Column{Buffer::Copy(budget, std::as_bytes(std::span(numbers)))},
        MakeStrings(budget, 2, 4, [&](size_t i) { return i == 0 ? StringValue("first") : second; })};
    return Project(budget, &resource, scratch, plan, input, 0, 2, {});
  };

  // Each call releases its input buffers before the next batch uses the same slot.
  auto first = project_batch(1, "second");
  CHECK(StringAt(Columns(first)[0], 0) == "first" && StringAt(Columns(first)[0], 1) == "second");
  bool overflow = false;
  try { (void)project_batch(INT64_MAX, std::nullopt); }
  catch (const EngineError& error) { overflow = error.code() == ErrorCode::Invalid; }
  CHECK(overflow);
  const auto& strings = scratch.slots.front().strings;
  CHECK(strings.size() == 2);
  CHECK(strings[0].empty() && strings[1].empty());
}

void ConditionalProjection() {
  const Schema schema{{{"day", Type::Date32}, {"k", Type::Int64}}};
  auto runtime = MakeTestRuntime({2, 1, 4 << 20});
  Session session(runtime, 2 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{-1, 0, 10957}, {1, {}, 3}})}));
  auto year = Col("day").Year();
  auto test = Col("k").IsIn({int64_t{1}, std::monostate{}});
  auto text = IfElse(test, LitUtf8("日本"), LitUtf8("ice"));
  auto result = input.Select({IfElse(test, year, Lit(int64_t{-1})).Alias("year"),
      text.Substr(2, 1).Like("_").Alias("one"), text.StartsWith("日").Alias("jp"),
      text.EndsWith("ce").And(text.Contains("ic")).Alias("ice")}).Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{1969, -1, -1}));
  CHECK(Values(result, 1) == (std::vector<Cell>{1, 1, 1}));
  CHECK(Values(result, 2) == (std::vector<Cell>{1, 0, 0}));
  CHECK(Values(result, 3) == (std::vector<Cell>{0, 1, 1}));
}

void DateAndStringExpressions() {
  {
    const Schema schema{{{"d", Type::Date32, true}}};
    auto runtime = MakeTestRuntime({1, 1, 4 << 20});
    Session session(runtime, 2 << 20);
    auto dates = session.FromTable(Table::FromBatches(schema, {
        FixtureBatch(schema, {{INT32_MIN, -25202, {}, 0, 47846, INT32_MAX}}, 3, true)}));
    const auto d = Col("d");
    auto parts = dates.Select({d.Year(), d.Month().Cast(Type::Int64), d.Day().Cast(Type::Int64)}).Collect();
    CHECK(Values(parts, 0) == (std::vector<Cell>{-5877641, 1901, {}, 1970, 2100, 5881580}));
    CHECK(Values(parts, 1) == (std::vector<Cell>{6, 1, {}, 1, 12, 7}));
    CHECK(Values(parts, 2) == (std::vector<Cell>{23, 1, {}, 1, 31, 11}));
  }
  const Schema schema{{{"d", Type::Date32, true}, {"n", Type::Int64, true}}};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 2 << 20);
  auto q = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{-1, 0, 11016, {}}, {1, -1, {}, 2}})}));
  auto d = Col("d");
  auto s = LitUtf8("  a雪B ").Trim();
  auto out = q.Select({d.Month().Cast(Type::Int64), d.Day().Cast(Type::Int64),
      d.DateAddDays(Col("n")), d.DateDiffDays(Lit(std::chrono::sys_days{})),
      s.Lower().Concat(s.Upper()).Equal(LitUtf8("a雪bA雪B")),
      s.Length(), s.ByteLength()}).Collect();
  CHECK(Values(out, 0) == (std::vector<Cell>{12, 1, 2, {}}));
  CHECK(Values(out, 1) == (std::vector<Cell>{31, 1, 29, {}}));
  CHECK(Values(out, 2) == (std::vector<Cell>{0, -1, {}, {}}));
  CHECK(Values(out, 3) == (std::vector<Cell>{-1, 0, 11016, {}}));
  CHECK(Values(out, 4) == (std::vector<Cell>{1, 1, 1, 1}));
  CHECK(Values(out, 5) == (std::vector<Cell>{3, 3, 3, 3}));
  CHECK(Values(out, 6) == (std::vector<Cell>{5, 5, 5, 5}));
}

// A sanitizer build finds overflow here that a result does not show.
void DatesAtTheEndsOfTheirTypes() {
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 2 << 20);
  const auto x = Col("x");
  {
    // What a failed row leaves in storage goes through the next function, too.
    const Schema schema{{{"x", Type::Int64, false}, {"y", Type::Int64, false}}};
    const auto years = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{30'000'000'000'000'000}, {-30'000'000'000'000'000}})}));
    const auto one = Lit(int64_t{1});
    const auto days = MakeDate(x, one, one).DateDiff("day", MakeDate(Col("y"), one, one));
    bool failed = false;
    try { (void)years.Select({days}).Collect(); }
    catch (const EngineError& error) { failed = std::string_view(error.what()).find("make_date") != std::string_view::npos; }
    CHECK(failed);
  }
  {
    // Constants have no storage, also not for the rows after the first block.
    const Schema schema{{{"x", Type::Int64, false}}};
    const auto rows = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {std::vector<Cell>(600, 1)})}));
    const auto constant = LitTicks(86400'000'000 + 3723'000'000, Type::TimestampUs()), null = LitNull(Type::TimestampUs());
    for (const auto& [part, expected] : std::vector<std::pair<Expr, Cell>>{
             {constant.Hour(), 1}, {constant.Minute(), 2}, {constant.Second(), 3}, {constant.Day(), 2}, {null.Hour(), {}}, {null.Day(), {}}})
      CHECK(Values(rows.Select({part.Cast(Type::Int64)}).Collect()) == std::vector<Cell>(600, expected));
  }
  struct Case { Type type; int64_t least, greatest; std::vector<Cell> month, day, hour, minute, second; };
  for (const auto& test : std::vector<Case>{
           {Type::Date32, INT32_MIN, INT32_MAX, {6, 1, 7}, {23, 1, 11}, {}, {}, {}},
           {Type::Timestamp(TimeUnit::Second), INT64_MIN, INT64_MAX, {1, 1, 12}, {27, 1, 4}, {8, 0, 15}, {29, 0, 30}, {52, 0, 7}},
           {Type::Timestamp(TimeUnit::Milli), INT64_MIN, INT64_MAX, {5, 1, 8}, {16, 1, 17}, {16, 0, 7}, {47, 0, 12}, {4, 0, 55}},
           {Type::Timestamp(TimeUnit::Micro), INT64_MIN, INT64_MAX, {12, 1, 1}, {21, 1, 10}, {19, 0, 4}, {59, 0, 0}, {5, 0, 54}},
           {Type::Timestamp(TimeUnit::Nano), INT64_MIN, INT64_MAX, {9, 1, 4}, {21, 1, 11}, {0, 0, 23}, {12, 0, 47}, {43, 0, 16}}}) {
    const Schema schema{{{"x", test.type, false}}};
    const auto rows = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{test.least, 0, test.greatest}})}));
    const auto values = [&](const Expr& expression) { return Values(rows.Select({expression.Cast(Type::Int64)}).Collect()); };
    const auto fails = [&](const Expr& expression) {
      try { rows.Select({expression}).Collect(); }
      catch (const EngineError& error) { return std::string_view(error.what()) == "expression overflow"; }
      return false;
    };
    CHECK(values(x.Month()) == test.month);
    CHECK(values(x.Day()) == test.day);
    if (!test.hour.empty()) {
      CHECK(values(x.Hour()) == test.hour);
      CHECK(values(x.Minute()) == test.minute);
      CHECK(values(x.Second()) == test.second);
    }
    // The other parts exist for every value, too.
    rows.Select({x.Year(), x.Quarter(), x.Week(), x.DayOfWeek(), x.IsoDayOfWeek(), x.DayOfYear(), x.Epoch(), x.Cast(Type::Utf8)}).Collect();
    const auto year = x.Year().Cast(Type::Utf8), week = x.Week().Cast(Type::Utf8), day = x.DayOfYear().Cast(Type::Utf8);
    CHECK(values(x.Strftime("%-j").Equal(day)) == (std::vector<Cell>{1, 1, 1}));
    CHECK(values(x.Strftime("%Y %V").Equal(year.Concat(LitUtf8(" ")).Concat(week.LPad(Lit(int64_t{2}), LitUtf8("0"))))) == (std::vector<Cell>{1, 1, 1}));
    for (const auto* unit : {"year", "quarter", "month", "week", "day", "hour", "minute", "second", "millisecond", "microsecond"}) {
      CHECK(values(x.DateDiff(unit, x)) == (std::vector<Cell>{0, 0, 0}));
      CHECK(fails(x.DateAddInterval(unit, Lit(INT64_MAX))) && fails(x.DateAddInterval(unit, Lit(INT64_MIN))));
    }
    // The first of these months began before the range of the type.
    for (const auto* unit : {"year", "quarter", "month"}) CHECK(fails(x.DateTrunc(unit)));
  }
}

void FixedWidthIntegers() {
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  Schema schema{{{"n", Type::Int64, false}}};
  auto q = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1, 2}})}));
  const auto high = LitUInt64(UINT64_MAX);
  const auto match = high.IsIn({uint8_t{255}, uint16_t{65535}, uint32_t{0xffffffff}, UINT64_MAX});
  const std::vector<Cell> yes{1, 1};
  const auto overflows = [&](const Expr& value) {
    try { q.Select({value}).Collect(); }
    catch (const EngineError& e) { return e.code() == ErrorCode::Invalid; }
    return false;
  };
  CHECK(Values(q.Select({match}).Collect()) == yes);
  CHECK(Values(q.Select({high.Cast(Type::Utf8).Cast(Type::UInt64).Equal(high)}).Collect()) == yes);
  CHECK(Values(q.Select({high.Cast(Type::Decimal128(20, 0)).Cast(Type::UInt64).Equal(high)}).Collect()) == yes);
  CHECK(Values(q.Select({high.Greater(Lit(int64_t{-1}))}).Collect()) == yes);
  CHECK(overflows(high.Add(LitUInt64(1))));
  for (auto t : {Type::Int8, Type::Int16, Type::UInt8, Type::UInt16, Type::UInt32, Type::UInt64}) {
    const auto x = Col("n").Cast(t);
    CHECK(Values(q.Select({x.Multiply(x).Cast(Type::Int64)}).Collect()) == (std::vector<Cell>{1, 4}));
  }
  for (auto low : {LitInt8(INT8_MIN), LitInt16(INT16_MIN)}) CHECK(overflows(low.Negate()) && overflows(low.Abs()));
}

void NonfiniteStatisticalPartials() {
  auto runtime = MakeTestRuntime({2, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  const Schema schema{{{"d", Type::Int64, true}}};
  std::vector<Cell> divisors(32768);
  divisors.front() = 0;
  const auto data = Table::FromBatches(schema, {FixtureBatch(schema, {divisors}),
      FixtureBatch(schema, {std::vector<Cell>(32768, 2)})});
  const auto x = Lit(-1.).Divide(Col("d").Cast(Type::Float64));
  auto query = session.FromTable(data).Select({x.VarPop(), x.StddevPop(), x.VarSamp(), x.StddevSamp()});
  for (size_t contexts : {1, 2}) {
    auto result = query.Collect({.max_contexts = contexts});
    for (size_t c = 0; c < 4; ++c)
      CHECK(std::isnan(std::bit_cast<double>(Values(result, c).at(0).value())));
  }
}

void SetOperations() {
  const Schema schema{{{"x", Type::Int64, true}}};
  auto runtime = MakeTestRuntime({2, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  auto input = [&](std::vector<Cell> values) {
    return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})}));
  };
  auto l = input({{}, {}, 7, 7, 7, 9, 9});
  auto r = input({{}, 7, 7, 10});
  auto sorted = [](const Query& q) {
    auto values = Values(q.Collect());
    std::ranges::sort(values);
    return values;
  };
  CHECK(sorted(l.Intersect(r)) == (std::vector<Cell>{{}, 7}));
  CHECK(sorted(l.Intersect(r, true)) == (std::vector<Cell>{{}, 7, 7}));
  CHECK(sorted(l.Except(r)) == (std::vector<Cell>{9}));
  CHECK(sorted(l.Except(r, true)) == (std::vector<Cell>{{}, 7, 9, 9}));
}

void SetCountGroupOffsetLimits() {
  using namespace quixote::detail;
  const Schema schema{{{"text", Type::Utf8}, {"bytes", Type::Binary()}, {"id", Type::Int64}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("text"), Col("bytes"), Col("id")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  BudgetResource resource(budget);
  GroupState groups(&resource, plan, &resource);
  KernelScratch scratch(&resource);
  const std::string large(1 << 20, 'x');
  constexpr size_t chunk = 8;
  const auto data = MakeStrings(budget, chunk, 4, [&](size_t) -> StringValue { return large; });
  const auto nulls = MakeStrings(budget, chunk, 4, [](size_t) -> StringValue { return {}; });
  std::vector<Cell> ids(4096);
  for (size_t i = 0; i < ids.size(); ++i) ids[i] = i;
  const auto ordinals = FixtureBatch(Schema{{schema.fields.back()}}, {ids});
  for (size_t start = 0; start < ids.size(); start += chunk) {
    const bool text = start < 2048;
    std::array columns{text ? data : nulls, text ? nulls : data, Columns(ordinals)[0]};
    columns.back().offset = start;
    AccumulateGroups(scratch, plan, columns, 0, chunk, {}, groups);
  }
  CHECK(groups.size() == 4096);
  // Each half contains 2 GiB in one column. The middle slice fits one
  // remaining text group and 2047 binary groups in independent offset buffers.
  size_t start = 0;
  for (size_t expected : {2047, 2048, 1}) {
    const auto rows = SetCountBatchRows(groups, start, groups.size() - start, uint64_t{4} << 30);
    CHECK(rows == expected);
    start += rows;
  }
  CHECK(start == groups.size());
  // These rows have their payloads in different columns but share one budget.
  CHECK(SetCountBatchRows(groups, 2047, 3, 2 << 20) == 1);
  CHECK(SetCountBatchRows(groups, 2047, 3, (2 << 20) + 1024) == 2);
  const auto tail = ReduceGroups(budget, &resource, plan, groups, start - 1, 1);
  CHECK(!StringAt(Columns(tail)[0], 0) && StringAt(Columns(tail)[1], 0) == large);
}

void SetOperationOffsetLimits() {
  using namespace quixote::detail;
  const Schema schema{{{"text", Type::Utf8}, {"bytes", Type::Binary()},
                       {"left", Type::Int64}, {"total", Type::Int64}}};
  const Schema count_schema{{schema.fields[2], schema.fields[3]}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 8 << 20);
  const std::string large(1 << 20, 'x');
  const auto text = MakeStrings(budget, 2, 4, [&](size_t row) -> StringValue {
    return row == 0 ? std::string_view(large) : "short";
  });
  const auto binary = MakeStrings(budget, 2, 4, [&](size_t row) -> StringValue {
    return row == 1 ? std::string_view(large) : std::string_view("\0", 1);
  });
  for (auto kind : {SetKind::ExceptAll, SetKind::IntersectAll}) {
    const auto counts = FixtureBatch(count_schema, {{4096, 4098}, kind == SetKind::ExceptAll
        ? std::vector<Cell>{4096, 4100} : std::vector<Cell>{8192, 8194}});
    const std::array columns{text, binary, Columns(counts)[0], Columns(counts)[1]};
    const auto groups = MakeBatch(budget, schema, 2, columns);
    // Inspect the actual gather selections without materializing 8 GiB of output.
    SetRowCursor cursor;
    std::array<size_t, 2> copies{};
    std::pmr::vector<uint32_t> rows;
    bool finished;
    do {
      finished = cursor.Select(groups, kind, uint64_t{64} << 30, rows);
      CHECK(!rows.empty());
      std::array<uint64_t, 2> payload{};
      for (auto row : rows) {
        CHECK(row < copies.size());
        ++copies[row];
        CHECK(copies[row] <= 4096);
        for (size_t c = 0; c < payload.size(); ++c)
          payload[c] += StringAt(columns[c], row)->size();
      }
      for (auto bytes : payload) CHECK(bytes <= INT32_MAX);
    } while (!finished);
    CHECK(copies[0] == 4096 && copies[1] == 4096);
  }

  // The row spans 2 GiB across 2048 columns, each backed by the same 1 MiB value.
  Schema wide;
  std::vector<Column> columns(2048, text);
  for (size_t i = 0; i < columns.size(); ++i)
    wide.fields.push_back({std::to_string(i), Type::Utf8});
  auto wide_plan = BindInput(wide);
  wide_plan.keys.swap(wide_plan.values);
  wide_plan.aggregate = true;
  BudgetResource resource(budget);
  GroupState wide_groups(&resource, wide_plan, &resource);
  KernelScratch scratch(&resource);
  AccumulateGroups(scratch, wide_plan, columns, 0, 2, {}, wide_groups);
  CHECK(wide_groups.size() == 2 && SetCountBatchRows(wide_groups, 0, 2, uint64_t{4} << 30) == 2);
  CHECK(SetCountBatchRows(wide_groups, 0, 2, 4 << 20) == 1);
  const auto counts = FixtureBatch(count_schema, {{2}, {2}});
  wide.fields.insert(wide.fields.end(), count_schema.fields.begin(), count_schema.fields.end());
  columns.insert(columns.end(), Columns(counts).begin(), Columns(counts).end());
  const auto groups = MakeBatch(budget, wide, 1, columns);
  SetRowCursor cursor;
  std::pmr::vector<uint32_t> rows;
  CHECK(!cursor.Select(groups, SetKind::ExceptAll, uint64_t{64} << 30, rows));
  CHECK(rows.size() == 1 && rows[0] == 0);
  CHECK(cursor.Select(groups, SetKind::ExceptAll, uint64_t{64} << 30, rows));
  CHECK(rows.size() == 1 && rows[0] == 0);
}

void SetOperationSpill() {
  const Schema schema{{{"x", Type::Int64, false}}};
  auto directory = (std::filesystem::temp_directory_path() / "quixote-set-test-XXXXXX").string();
  CHECK(mkdtemp(directory.data()));
  auto runtime = MakeTestRuntime({1, 1, 16 << 20, std::filesystem::canonical(directory)});
  Session session(runtime, 4 << 20);
  std::vector<Cell> values(100000);
  for (size_t i = 0; i < values.size(); ++i) values[i] = i;
  auto rows = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})}));
  auto right = rows.Filter(Col("x").Less(Lit(int64_t{100})));
  for (bool all : {false, true}) {
    for (bool intersect : {false, true}) {
      auto stream = (intersect ? right.Intersect(rows, all) : rows.Except(right, all)).Stream();
      size_t count = 0;
      while (auto b = stream.Next()) count += b->num_rows();
      CHECK(count == (intersect ? 100 : 99900));
      CHECK(runtime->stats().spilled_bytes == 0);
    }
  }
  CHECK(runtime->stats().total_spilled_bytes > 0);
  {
    auto paused = std::make_shared<Source>(FixtureBatch(schema, {{1}}), true);
    auto stream = rows.Intersect(session.FromSource(paused), true).Stream({.profile = true});
    paused->entered.wait();
    const auto live = runtime->stats().spilled_bytes;
    session.Cancel();
    bool cancelled = false;
    try { (void)stream.Next(); }
    catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
    stream.Close();
    CHECK(live > 0 && cancelled);
    CHECK(stream.profile() && stream.profile()->total_spilled_bytes >= live);
  }
  CHECK(runtime->stats().spilled_bytes == 0);
  CHECK(std::filesystem::is_empty(directory));
  CHECK(std::filesystem::remove(directory));
}

void TraceIdIgnoresHostLocale() {
  struct GroupedHex : std::numpunct<char> {
    char do_thousands_sep() const override { return '_'; }
    std::string do_grouping() const override { return "\1"; }
  };
  struct RestoreLocale {
    std::locale original;
    ~RestoreLocale() { std::locale::global(original); }
  } restore;
  std::locale::global(std::locale(restore.original, new GroupedHex));
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto result = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1}})}))
      .Collect({.profile = true}).profile();
  CHECK(result && result->trace_id.size() == 32);
  CHECK(result->trace_id.find_first_not_of("0123456789abcdef") == std::string::npos);
  CHECK(result->ToOtelJson().find("\"traceId\":\"" + result->trace_id + "\"") != std::string::npos);
}

void FusedIntegerProfile() {
  const Schema schema{{{"p", Type::Int64, false, {}}, {"a", Type::Int64, false, {}},
                       {"b", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto fixture = FixtureBatch(schema, {{2, 0, 1}, {5, 7, 11}, {13, 17, 19}});
  auto views = Columns(fixture);
  std::vector<Column> columns(views.begin(), views.end());
  for (auto& column : columns) column.validity = {};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {MakeBatch(budget, schema, 3, columns)}));
  auto result = input.Filter(Col("p").Less(Lit(int64_t{2})))
      .Select({Col("a").Add(Col("b")).Sum()}).Collect({.profile = true});
  CHECK(Values(result) == (std::vector<Cell>{54}));
  auto profile = result.profile();
  auto fused = std::ranges::find(profile->operators, "FilterAggregate", &OperatorProfile::name);
  CHECK(fused != profile->operators.end() && fused->rows_in == 3 && fused->rows_out == 2);
  CHECK(fused->cpu_ns && fused->wall_ns && fused->parent_id);
  CHECK(profile->operators.at(*fused->parent_id).rows_out == 1);
  CHECK(std::ranges::any_of(profile->spans, [&](const TraceSpan& span) {
    return span.operator_id == fused->id && span.name == "FilterAggregate.PartialSum" && span.rows == 2;
  }));
}

void MaskedProjectionProfile() {
  constexpr size_t rows = 32768;
  const Schema schema{{{"p", Type::Int64, false, {}}, {"a", Type::Int64, false, {}},
                       {"b", Type::Int64, false, {}}}, {}};
  std::vector<Cell> p, a;
  for (size_t i = 0; i < rows; ++i) {
    p.emplace_back(i % 2 ? 3 : 1);
    a.emplace_back(i);
  }
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto input = session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {p, a, std::vector<Cell>(rows, 7)})}));
  auto result = input.Filter(Col("p").Less(Lit(int64_t{2})))
      .Select({Col("a").Add(Col("b"))}).Collect({.profile = true});
  const auto values = Values(result);
  CHECK(values.size() == rows / 2);
  for (size_t i = 0; i < values.size(); ++i) CHECK(values[i] == int64_t(2 * i + 7));

  const auto profile = result.profile();
  auto filter = std::ranges::find(profile->operators, "Filter", &OperatorProfile::name);
  CHECK(filter != profile->operators.end() && filter->rows_in == rows && filter->rows_out == values.size());
  CHECK(filter->wall_ns > 0 && filter->cpu_ns > 0 && filter->parent_id);
  const auto& project = profile->operators.at(*filter->parent_id);
  CHECK(project.name == "Project" && project.rows_in == values.size() && project.rows_out == values.size());
  CHECK(project.wall_ns > 0 && project.cpu_ns > 0);
  // The filter needs a bitmap. The projected values alone occupy 128 KiB.
  const auto output_bytes = values.size() * sizeof(int64_t);
  CHECK(filter->peak_working_bytes < output_bytes && project.peak_working_bytes >= output_bytes);
}

void ProfileStorageLifetime() {
  const uint64_t limit = 1 << 20;
  auto runtime = MakeTestRuntime({1, 1, limit});
  Session session(runtime, limit);
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1}})}));
  auto query = input.Select({Col("x").Sum()});
  std::optional<QueryProfile> snapshot;
  {
    auto table = query.Collect({.profile = true});
    const auto table_held = runtime->stats().held_bytes;
    snapshot = table.profile();
    CHECK(runtime->stats().held_bytes >= table_held + snapshot->operators.size() * sizeof(OperatorProfile));
    CHECK(snapshot->peak_working_bytes <= limit);
  }
  const auto retained = runtime->stats().held_bytes;
  CHECK(retained >= snapshot->spans.size() * sizeof(TraceSpan));
  { auto copy = *snapshot; CHECK(runtime->stats().held_bytes >= 2 * retained); }
  CHECK(runtime->stats().held_bytes == retained);
  snapshot.reset();
  CHECK(runtime->stats().held_bytes == 0 && runtime->stats().working_live_bytes == 0);

  // Occupy the whole admission grant. Closing a queued stream must not need
  // admission, and must release even the cancelled profile's retained storage.
  std::latch entered(1), release(1);
  auto blocker = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    entered.count_down(); release.wait(); return InvokeResult::Finished;
  });
  entered.wait();
  auto working = runtime->stats().working_live_bytes;
  {
    auto stream = query.Stream({.profile = true});
    const bool queued = runtime->stats().working_live_bytes == working;
    stream.Close();
    auto cancelled = stream.profile();
    release.count_down();
    blocker->Wait();
    CHECK(queued);
    CHECK(cancelled && cancelled->total_cpu_ns == 0 && cancelled->spans.size() == 1);
    CHECK(runtime->stats().held_bytes >= sizeof(QueryProfile));
  }
  CHECK(runtime->stats().peak_working_bytes <= limit);
  CHECK(runtime->stats().held_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

void BoundedProfileSpans() {
  for (const uint64_t limit : {1U << 20, 512U << 20}) {
    auto ledger = std::make_shared<MemoryLedger>();
    QueryProfiler profiler(ledger, 1, 1, 1, {});
    auto* op = profiler.Operator("TableScan");
    auto budget = std::make_shared<QueryBudget>(ledger, limit, limit, &profiler);
    CHECK(ledger->stats().working_live_bytes == 0);
    profiler.Admit(budget);
    const auto before = ledger->stats().working_live_bytes;
    CHECK(before < 16384);
    for (size_t i = 0; i < 66000; ++i) {
      op->Output(1);
      profiler.Span("scan", op->op.id, 1, 2, 1, 1, 0);
    }
    {
      ProfileScope outer(op);
      ProfileScope read(op, "scan", ProfilePhase::Read);
      read.bytes = 64;
      // Cross a tick of both clocks inside the read. The outer scope charges its CPU.
      const auto wall_start = profiler.Now();
      const auto cpu_start = QueryProfiler::ThreadCpu();
      for (int i = 0; i < 256; ++i) {
        if (profiler.Now() > wall_start && QueryProfiler::ThreadCpu() > cpu_start) break;
      }
    }
    CHECK(op->op.io_reads == 1 && op->op.io_bytes == 64 && op->op.io_ns > 0);
    CHECK(op->op.cpu_ns > 0 && op->op.wall_ns >= op->op.io_ns);
    const auto recording = ledger->stats().working_live_bytes;
    CHECK(recording > before && recording < limit);
    profiler.Seal();
    auto result = profiler.TakeSnapshot();
    CHECK(result->spans.size() > 1 && result->spans.size() + result->spans_dropped == 66002);
    if (limit == (1U << 20)) CHECK(result->spans.size() < 65537);
    else CHECK(result->spans.size() == 65537 && result->spans_dropped == 465);
    CHECK(result->operators.front().rows_out == 66000);
    CHECK(result->peak_working_bytes >= recording + (result->spans.size() - 1) * sizeof(TraceSpan));
    CHECK(result->peak_working_bytes <= limit && ledger->stats().working_live_bytes == 0);
    CHECK(ledger->stats().held_bytes >= result->spans.size() * sizeof(TraceSpan));
  }
}

void ProfileSnapshotUnderPressure() {
  constexpr uint64_t limit = 1 << 20;
  auto ledger = std::make_shared<MemoryLedger>();
  QueryProfiler profiler(ledger, 1, 1, 1, {});
  auto* op = profiler.Operator("TableScan");
  auto budget = std::make_shared<QueryBudget>(ledger, limit, limit, &profiler);
  profiler.Admit(budget);
  profiler.Span("TableScan.Read", op->op.id, 1, 2, 1, 1, 0);
  auto pinned = MutableBuffer::Allocate(budget, limit - ledger->stats().working_live_bytes);
  for (int i = 0; i < 256; ++i) profiler.Span("TableScan.Read", op->op.id, 1, 2, 1, 1, 0);
  profiler.Seal();
  {
    auto profile = profiler.TakeSnapshot();
    CHECK(profile->spans.size() == 1 && profile->spans_dropped == 257);
    CHECK(profile->operators.size() == 1 && profile->peak_working_bytes == limit);
    CHECK(ledger->stats().working_live_bytes == pinned.size() && ledger->stats().held_bytes > 0);
  }
  pinned = {};
  CHECK(ledger->stats().working_live_bytes == 0 && ledger->stats().held_bytes == 0);
}

void QueryProfiling() {
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{3, 1, 2}})}));
  auto query = input.Filter(Col("x").Less(Lit(int64_t{3}))).Select({Col("x").Alias("out")});
  CHECK(!query.Collect().profile());
  auto result = query.Collect({.profile = true});
  const auto profile = result.profile();
  CHECK(profile && profile->total_wall_ns && profile->total_cpu_ns);
  auto filter = std::ranges::find(profile->operators, "Filter", &OperatorProfile::name);
  CHECK(filter != profile->operators.end() && filter->rows_in == 3 && filter->rows_out == 2);
  auto stream = query.Stream({.profile = true});
  CHECK(!stream.profile());
  CHECK(stream.Next()->num_rows() == 2);
  stream.Close();
  CHECK(stream.profile()->total_wall_ns > 0);
}

void TypedNullBetweenInExprsSingleRowAndAssert() {
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({2, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  const Schema schema{{{"x", Type::Int64, true, {}}, {"y", Type::Int64, true, {}}}, {}};
  auto table = Table::FromBatches(schema, {FixtureBatch(schema, {{1, 2, {}, 5}, {0, 2, 3, 10}})});
  auto q = session.FromTable(table);

  // TypedNull: scalar, text, decimal, nested struct/list/map, COUNT(NULL), lower(NULL).
  auto null_struct = Type::Struct({{"a", Type::Int32, true, {}}, {"b", Type::Utf8, true, {}}});
  auto null_list = Type::List(Type::Int64);
  auto null_map = Type::Map(Type::Utf8, Type::Int32);
  auto nulls = q.Select({
      LitNull(Type::Int32).Alias("ni"),
      LitNull(Type::Utf8).Lower().Alias("ns"),
      LitNull(Type::Decimal128(10, 2)).Alias("nd"),
      LitNull(null_struct).Alias("nst"),
      LitNull(null_list).Alias("nl"),
      LitNull(null_map).Alias("nm"),
      LitNull(Type::Int32).IsNull().Alias("is_n"),
      LitNull(Type::Boolean).And(Lit(false)).Alias("null_and_f"),
      LitNull(Type::Boolean).Or(Lit(true)).Alias("null_or_t"),
  }).Collect();
  CHECK(nulls.num_rows() == 4);
  CHECK(Values(nulls, 0) == (std::vector<Cell>{{}, {}, {}, {}}));
  CHECK(Values(nulls, 6) == (std::vector<Cell>{1, 1, 1, 1}));
  CHECK(Values(nulls, 7) == (std::vector<Cell>{0, 0, 0, 0}));
  CHECK(Values(nulls, 8) == (std::vector<Cell>{1, 1, 1, 1}));
  auto count_null = q.Select({LitNull(Type::Int32).Count().Alias("c")}).Collect();
  CHECK(Values(count_null, 0) == (std::vector<Cell>{0}));
  // Empty input with TypedNull.
  auto empty_q = session.FromTable(Table::FromBatches(schema, {}));
  CHECK(empty_q.Select({LitNull(null_struct).Alias("s"), LitNull(Type::Utf8).Alias("t")}).Collect().num_rows() == 0);

  // Single-evaluation Between: 3VL, SYMMETRIC, and unselected CASE error suppression.
  auto b_null = q.Select({
      ExprAccess::Between(Lit(int64_t{1}), LitNull(Type::Int64), Lit(int64_t{0})).Alias("b1"),
      ExprAccess::Between(Lit(int64_t{1}), LitNull(Type::Int64), Lit(int64_t{5})).Alias("b2"),
      ExprAccess::Between(Lit(int64_t{5}), Lit(int64_t{10}), Lit(int64_t{1}), true).Alias("bsym"),
      ExprAccess::Between(Lit(int64_t{5}), Lit(int64_t{10}), Lit(int64_t{1}), false).Alias("bnorm"),
      ExprAccess::Between(Col("x"), Lit(int64_t{1}), Lit(int64_t{2})).Alias("bx"),
      IfElse(Col("x").Equal(Lit(int64_t{5})),
             ExprAccess::Between(Col("y").Modulo(Col("x")), Lit(int64_t{0}), Lit(int64_t{10})),
             Lit(true)).Alias("guarded"),
  }).Collect();
  CHECK(Values(b_null, 0) == (std::vector<Cell>{0, 0, 0, 0}));  // 1 BETWEEN NULL AND 0 -> false
  CHECK(Values(b_null, 1) == (std::vector<Cell>{{}, {}, {}, {}}));  // 1 BETWEEN NULL AND 5 -> NULL
  CHECK(Values(b_null, 2) == (std::vector<Cell>{1, 1, 1, 1}));  // 5 BETWEEN SYMMETRIC 10 AND 1 -> true
  CHECK(Values(b_null, 3) == (std::vector<Cell>{0, 0, 0, 0}));
  CHECK(Values(b_null, 4) == (std::vector<Cell>{1, 1, {}, 0}));
  CHECK(Values(b_null, 5) == (std::vector<Cell>{1, 1, 1, 1}));
  // Unselected CASE arm with modulo by zero inside Between must NOT fail.
  auto safe_case = q.Select({
      IfElse(Col("y").NotEqual(Lit(int64_t{0})),
             ExprAccess::Between(Col("x").Modulo(Col("y")), Lit(int64_t{0}), Lit(int64_t{10})),
             Lit(false)).Alias("ok")
  }).Collect();
  CHECK(Values(safe_case, 0) == (std::vector<Cell>{0, 1, {}, 1}));

  // InExprs: 2 IN (NULL, 2) -> true, 2 IN (NULL, 3) -> NULL, NULL IN (1, 2) -> NULL, empty -> false.
  auto in_res = q.Select({
      ExprAccess::InExprs(Col("x"), {LitNull(Type::Int64), Lit(int64_t{2})}).Alias("i1"),
      ExprAccess::InExprs(Col("x"), {Lit(int64_t{1}), Col("y")}).Alias("i2"),
      ExprAccess::InExprs(Col("x"), {}).Alias("iempty"),
  }).Collect();
  CHECK(Values(in_res, 0) == (std::vector<Cell>{{}, 1, {}, {}}));
  CHECK(Values(in_res, 1) == (std::vector<Cell>{1, 1, {}, 0}));
  CHECK(Values(in_res, 2) == (std::vector<Cell>{0, 0, 0, 0}));

  // Assert: passes when true, throws exact message when false, suppressed in unselected CASE arm.
  CHECK(q.Select({ExprAccess::Assert(Lit(true), "should not fire").Alias("a")}).Collect().num_rows() == 4);
  CHECK(q.Select({IfElse(Lit(false), ExprAccess::Assert(Lit(false), "dead arm"), Lit(true)).Alias("a")})
            .Collect().num_rows() == 4);
  bool assert_failed = false;
  try {
    (void)q.Select({ExprAccess::Assert(Col("x").Less(Lit(int64_t{3})), "custom assert msg").Alias("a")}).Collect();
  } catch (const EngineError& e) {
    CHECK(e.code() == ErrorCode::Invalid);
    CHECK(std::string_view(e.what()).find("custom assert msg") != std::string_view::npos);
    assert_failed = true;
  }
  CHECK(assert_failed);

  // OrNull and Fails: x is 1, 2, NULL and 5, and the sum does not fit for 5.
  const auto sum = Lit(std::numeric_limits<int64_t>::max() - 2).Add(Col("x"));
  auto kept = q.Select({ExprAccess::OrNull(sum).Subtract(Col("x")).Alias("v"), ExprAccess::Fails(sum).Alias("f"), ExprAccess::OrNull(Col("x")).Alias("x"), ExprAccess::OrNull(sum.Cast(Type::Utf8)).IsNull().Alias("t")}).Collect();
  CHECK(Values(kept, 0) == (std::vector<Cell>{std::numeric_limits<int64_t>::max() - 2, std::numeric_limits<int64_t>::max() - 2, {}, {}}));
  CHECK(Values(kept, 1) == (std::vector<Cell>{0, 0, 0, 1}));
  CHECK(Values(kept, 2) == (std::vector<Cell>{1, 2, {}, 5}));
  CHECK(Values(kept, 3) == (std::vector<Cell>{0, 0, 1, 1}));

  // SingleRow: 0 rows -> 1 NULL row, 1 row -> 1 row, >1 rows across batches -> Invalid error.
  auto s0 = QueryAccess::SingleRow(q.Filter(Lit(false))).Collect();
  CHECK(s0.num_rows() == 1);
  CHECK(s0.schema().fields[0].nullable && s0.schema().fields[1].nullable);
  CHECK(Values(s0, 0) == (std::vector<Cell>{{}}));
  CHECK(Values(s0, 1) == (std::vector<Cell>{{}}));

  auto s1 = QueryAccess::SingleRow(q.Filter(Col("x").Equal(Lit(int64_t{2})))).Collect();
  CHECK(s1.num_rows() == 1);
  CHECK(Values(s1, 0) == (std::vector<Cell>{2}));
  CHECK(Values(s1, 1) == (std::vector<Cell>{2}));

  // Two single-row batches must still fail SingleRow.
  auto two_batches = Table::FromBatches(schema, {
      FixtureBatch(schema, {{1}, {10}}),
      FixtureBatch(schema, {{2}, {20}}),
  });
  bool multi_failed = false;
  try {
    (void)QueryAccess::SingleRow(session.FromTable(two_batches)).Collect();
  } catch (const EngineError& e) {
    CHECK(e.code() == ErrorCode::Invalid);
    CHECK(std::string_view(e.what()).find("more than one row") != std::string_view::npos);
    multi_failed = true;
  }
  CHECK(multi_failed);
  // SingleRow followed by Limit(1) must still fail on 2 rows!
  bool limit_multi_failed = false;
  try {
    (void)QueryAccess::SingleRow(session.FromTable(two_batches)).Limit(1).Collect();
  } catch (const EngineError& e) {
    CHECK(e.code() == ErrorCode::Invalid);
    limit_multi_failed = true;
  }
  CHECK(limit_multi_failed);
  CHECK(QueryAccess::SingleRow(q).Explain().find("single row") != std::string::npos);
}

void BetweenRangeSelectionTests() {
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4 << 20);
  auto runtime = MakeTestRuntime({2, 1, 8 << 20});
  Session session(runtime, 4 << 20);

  // Build a batch with non-zero offset, nulls, and >64 rows to exercise SIMD vectors + tails.
  constexpr size_t n = 137;
  constexpr size_t offset = 5;
  Schema schema{{
      {"i32", Type::Int32, true, {}},
      {"i64", Type::Int64, true, {}},
      {"d32", Type::Date32, true, {}},
      {"dec", Type::Decimal128(15, 2), true, {}},
      {"s", Type::Utf8, true, {}},
  }, {}};

  auto make_int32 = [&](auto fn) {
    auto data = std::make_shared<std::vector<std::byte>>((offset + n) * 4);
    auto valid = std::make_shared<std::vector<std::byte>>((offset + n + 7) / 8);
    for (size_t i = 0; i < n; ++i) {
      if (auto v = fn(i)) {
        const int32_t x = *v;
        std::memcpy(data->data() + (offset + i) * 4, &x, 4);
        (*valid)[(offset + i) / 8] |= std::byte(1u << ((offset + i) % 8));
      }
    }
    return Column{Buffer::Import(ledger, data, *data), Buffer::Import(ledger, valid, *valid), offset};
  };
  auto make_int64 = [&](auto fn, uint8_t value_width = 0) {
    auto data = std::make_shared<std::vector<std::byte>>((offset + n) * 8);
    auto valid = std::make_shared<std::vector<std::byte>>((offset + n + 7) / 8);
    for (size_t i = 0; i < n; ++i) {
      if (auto v = fn(i)) {
        const int64_t x = *v;
        std::memcpy(data->data() + (offset + i) * 8, &x, 8);
        (*valid)[(offset + i) / 8] |= std::byte(1u << ((offset + i) % 8));
      }
    }
    return Column{Buffer::Import(ledger, data, *data), Buffer::Import(ledger, valid, *valid), offset, value_width};
  };
  auto make_dec16 = [&](auto fn) {
    auto data = std::make_shared<std::vector<std::byte>>((offset + n) * 16);
    auto valid = std::make_shared<std::vector<std::byte>>((offset + n + 7) / 8);
    for (size_t i = 0; i < n; ++i) {
      if (auto v = fn(i)) {
        const Int128 x = *v;
        std::memcpy(data->data() + (offset + i) * 16, &x, 16);
        (*valid)[(offset + i) / 8] |= std::byte(1u << ((offset + i) % 8));
      }
    }
    return Column{Buffer::Import(ledger, data, *data), Buffer::Import(ledger, valid, *valid), offset};
  };
  std::vector<Column> cols;
  cols.push_back(make_int32([](size_t i) -> std::optional<int32_t> {
    if (i % 11 == 0) return std::nullopt;
    if (i == 1) return INT32_MIN;
    if (i == 2) return INT32_MAX;
    return static_cast<int32_t>(i) - 50;
  }));
  cols.push_back(make_int64([](size_t i) -> std::optional<int64_t> {
    if (i % 13 == 0) return std::nullopt;
    if (i == 1) return INT64_MIN;
    if (i == 2) return INT64_MAX;
    return static_cast<int64_t>(i) * 10 - 500;
  }));
  cols.push_back(make_int32([](size_t i) -> std::optional<int32_t> {
    if (i % 9 == 0) return std::nullopt;
    return 19000 + static_cast<int32_t>(i);
  }));
  // Narrow 8-byte decimal column (as produced by Parquet scans) for BindRanges direct check.
  Column narrow_dec = make_int64([](size_t i) -> std::optional<int64_t> {
    if (i % 7 == 0) return std::nullopt;
    return static_cast<int64_t>(i % 20);
  }, 8);
  // Wide 16-byte decimal column for Table input (public Arrow layout).
  cols.push_back(make_dec16([](size_t i) -> std::optional<int64_t> {
    if (i % 7 == 0) return std::nullopt;
    return static_cast<int64_t>(i % 20);
  }));
  {
    auto offsets = std::make_shared<std::vector<std::byte>>((offset + n + 1) * 4);
    std::memset(offsets->data(), 0, offsets->size());
    cols.push_back(Column{{}, {}, offset, 0, Buffer::Import(ledger, offsets, *offsets), 4});
  }

  // Verify BindRanges accepts SIMD-eligible Between shapes and rejects unsupported ones.
  std::vector<Column> scan_cols = cols;
  scan_cols[3] = narrow_dec;
  auto bind_pred = [&](Expr pred) {
    return BindFilter(BindInput(schema), pred);
  };
  {
    // Widened Int32 -> Int64 BETWEEN (SQL pattern, e.g. p_size BETWEEN 1 AND 5).
    auto p = bind_pred(ExprAccess::Between(Col("i32").Cast(Type::Int64), Lit(int64_t{-10}), Lit(int64_t{25})));
    auto r = BindRanges(p, scan_cols, 3);
    CHECK(r.predicates == 1 && r.size == 1);
    CHECK(r.columns[0].width == 4 && r.columns[0].lower == -10 && r.columns[0].upper == 25);
  }
  {
    // Int64 BETWEEN and BETWEEN SYMMETRIC.
    auto p = bind_pred(ExprAccess::Between(Col("i64"), Lit(int64_t{200}), Lit(int64_t{-100}), true));
    auto r = BindRanges(p, scan_cols, 0);
    CHECK(r.predicates == 1 && r.size == 1);
    CHECK(r.columns[0].width == 8 && r.columns[0].lower == -100 && r.columns[0].upper == 200);

    auto p_empty = bind_pred(ExprAccess::Between(Col("i64"), Lit(int64_t{200}), Lit(int64_t{-100}), false));
    auto r_empty = BindRanges(p_empty, scan_cols, 0);
    CHECK(r_empty.predicates == 1 && r_empty.size == 1 && r_empty.columns[0].lower > r_empty.columns[0].upper);
  }
  {
    // Narrow Decimal128 BETWEEN with lower-scale integer decimal literals.
    auto p = bind_pred(ExprAccess::Between(Col("dec"), LitDecimal("0.05"), LitDecimal("0.07")));
    auto r = BindRanges(p, scan_cols, 0);
    CHECK(r.predicates == 1 && r.size == 1);
    CHECK(r.columns[0].width == 8 && r.columns[0].lower == 5 && r.columns[0].upper == 7);
  }
  {
    // Out-of-range Int32 literal bound and finer-scale decimal bound stay on the general evaluator.
    auto p_oor = bind_pred(ExprAccess::Between(Col("i32").Cast(Type::Int64), Lit(int64_t{0}), Lit(int64_t{5000000000LL})));
    CHECK(BindRanges(p_oor, scan_cols, 0).predicates == 0);
    auto p_fine = bind_pred(ExprAccess::Between(Col("dec"), LitDecimal("0.055"), LitDecimal("0.075")));
    CHECK(BindRanges(p_fine, scan_cols, 0).predicates == 0);
    auto p_wide = bind_pred(ExprAccess::Between(Col("dec"), LitDecimal("0.05"), LitDecimal("0.07")));
    CHECK(BindRanges(p_wide, cols, 0).predicates == 0);  // 16-byte wide decimal falls back
    auto p_str = bind_pred(ExprAccess::Between(Col("s"), LitUtf8("a"), LitUtf8("z")));
    CHECK(BindRanges(p_str, scan_cols, 0).predicates == 0);
    auto p_throw = bind_pred(ExprAccess::Between(Col("i64"), Lit(int64_t{10}), Lit(int64_t{5}))
                                 .And(Col("i64").Modulo(Lit(int64_t{0})).Equal(Lit(int64_t{0}))));
    CHECK(BindRanges(p_throw, scan_cols, 0).predicates == 0);
  }

  // End-to-end execution check: SIMD range selection must match explicit >= / <= semantics.
  Table tbl = Table::FromBatches(schema, {MakeBatch(budget, schema, n, cols)});
  auto q = session.FromTable(tbl);
  auto check_eq = [&](Expr between_pred, Expr ref_pred) {
    auto got = q.Filter(std::move(between_pred)).Select({Col("i64")}).Collect();
    auto want = q.Filter(std::move(ref_pred)).Select({Col("i64")}).Collect();
    CHECK(Values(got, 0) == Values(want, 0));
  };
  check_eq(ExprAccess::Between(Col("i32").Cast(Type::Int64), Lit(int64_t{-10}), Lit(int64_t{25})),
           Col("i32").Cast(Type::Int64).GreaterEqual(Lit(int64_t{-10})).And(
               Col("i32").Cast(Type::Int64).LessEqual(Lit(int64_t{25}))));
  check_eq(ExprAccess::Between(Col("i32").Cast(Type::Int64), Lit(int64_t{25}), Lit(int64_t{-10}), true),
           Col("i32").Cast(Type::Int64).GreaterEqual(Lit(int64_t{-10})).And(
               Col("i32").Cast(Type::Int64).LessEqual(Lit(int64_t{25}))));
  check_eq(ExprAccess::Between(Col("i32").Cast(Type::Int64), Lit(int64_t{25}), Lit(int64_t{-10}), false),
           Lit(false));
  check_eq(ExprAccess::Between(Col("i64"), Lit(INT64_MIN), Lit(INT64_MAX)),
           Col("i64").IsNotNull());
  check_eq(ExprAccess::Between(Col("i64"), Lit(int64_t{-200}), Lit(int64_t{300})),
           Col("i64").GreaterEqual(Lit(int64_t{-200})).And(Col("i64").LessEqual(Lit(int64_t{300}))));
  check_eq(ExprAccess::Between(Col("d32"), Lit(std::chrono::sys_days{std::chrono::days{19010}}),
                               Lit(std::chrono::sys_days{std::chrono::days{19080}})),
           Col("d32").GreaterEqual(Lit(std::chrono::sys_days{std::chrono::days{19010}})).And(
               Col("d32").LessEqual(Lit(std::chrono::sys_days{std::chrono::days{19080}}))));
  check_eq(ExprAccess::Between(Col("dec"), LitDecimal("0.05"), LitDecimal("0.12")),
           Col("dec").GreaterEqual(LitDecimal("0.05")).And(Col("dec").LessEqual(LitDecimal("0.12"))));

  // An empty BETWEEN leaves no row on which the other side of an AND could fail. A full one leaves them all.
  const auto modulo = Col("i64").Modulo(Lit(int64_t{0})).Equal(Lit(int64_t{0}));
  CHECK(q.Filter(modulo.And(ExprAccess::Between(Col("i64"), Lit(int64_t{10}), Lit(int64_t{5})))).Select({Col("i64")}).Collect().num_rows() == 0);
  bool threw = false;
  try {
    (void)q.Filter(ExprAccess::Between(Col("i64"), Lit(INT64_MIN), Lit(INT64_MAX)).And(modulo)).Select({Col("i64")}).Collect();
  } catch (const EngineError&) {
    threw = true;
  }
  CHECK(threw);
}

// The strings an expression builds for a batch stay where they are until the
// next batch, whatever their lengths, and the store gives its memory back.
void BuiltTextKeepsStringsUntilCleared() {
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 64 << 20);
  BudgetResource resource(budget);
  {
    BuiltText built(&resource);
    const auto text = [](size_t batch, size_t i) {
      // Empty strings, short ones, and now and then one longer than any block.
      if (i % 5000 == 77) return std::string((size_t{1} << 20) + batch + i % 3, char('A' + i % 26));
      return std::string((i * 7 + batch) % 90, char('a' + (i + batch) % 26));
    };
    for (size_t batch = 0; batch < 4; ++batch) {
      built.Clear();
      const size_t rows = batch == 2 ? 100 : 20000;
      std::vector<std::string_view> views;
      for (size_t i = 0; i < rows; ++i) {
        const auto value = text(batch, i);
        if (i % 2) {
          views.push_back(built.Copy(value));
        } else {
          auto* bytes = built.Allocate(value.size());
          std::memcpy(bytes, value.data(), value.size());
          views.emplace_back(bytes, value.size());
        }
      }
      for (size_t i = 0; i < rows; ++i) CHECK(views[i] == text(batch, i));
    }
    // Batches of one size reuse the block the store kept: its memory stops
    // growing, over more batches than one block could hold together.
    uint64_t settled = 0;
    for (size_t batch = 0; batch < 200; ++batch) {
      built.Clear();
      for (size_t i = 0; i < 1000; ++i) built.Copy("twenty bytes of text");
      if (batch == 2) settled = ledger->stats().working_live_bytes;
      if (batch > 2) CHECK(ledger->stats().working_live_bytes == settled);
    }
    // After a batch that ended on a long string, the store keeps no block of that size.
    built.Clear();
    built.Copy(std::string((size_t{4} << 20), 'x'));
    built.Clear();
    CHECK(ledger->stats().working_live_bytes < (size_t{1} << 20));
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

int main() {
  try {
    RUN(ChoicesInBlocks());
    RUN(BuiltTextKeepsStringsUntilCleared());
    RUN(TraceIdIgnoresHostLocale());
    RUN(FusedIntegerProfile());
    RUN(MaskedProjectionProfile());
    RUN(ProfileStorageLifetime());
    RUN(BoundedProfileSpans());
    RUN(ProfileSnapshotUnderPressure());
    RUN(QueryProfiling());
    RUN(SetOperations());
    RUN(SetCountGroupOffsetLimits());
    RUN(SetOperationOffsetLimits());
    RUN(SetOperationSpill());
    RUN(NonfiniteStatisticalPartials());
    RUN(RemappedColumnsKeepSharedParts());
    RUN(ExpressionsThatRepeatTheirPartsAreRefused());
    RUN(CancelEndsALongExpression());
  RUN(CancelEndsTheSplitOfAText());
    RUN(ConditionalStringScratchAcrossBatches());
    RUN(ConditionalProjection());
    RUN(DateAndStringExpressions());
    RUN(DatesAtTheEndsOfTheirTypes());
    RUN(StringSearchParity());
    RUN(CompletedCollectionDoesNotNeedAnotherWorker());
    RUN(FiniteScalarReductionFitsWideBudget());
    RUN(FiniteScalarPublishesInDataInvocation());
    RUN(CancelledInitializationDoesNotStartADataBatch());
    RUN(BoundedMemoryWorkBeforeFault(false, false));
    RUN(BoundedMemoryWorkBeforeFault(true, false));
    RUN(BoundedMemoryWorkBeforeFault(true, true));
    RUN(TypedBitmapBoundaries());
    RUN(TypedProjectionBudgetAndCheckedNulls());
    RUN(LiteralQueries());
    {
      auto runtime = MakeTestRuntime({1, 1, 4 << 20});
      Session session(runtime, 1 << 20);
      Schema schema{{{"n", Type::Int64, false}}};
      auto q = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{16777217}})}));
      auto rounded = Col("n").Cast(Type::Float32).Add(LitFloat32(1.f));
      CHECK(q.Select({rounded}).schema().fields[0].type == Type::Float32);
      CHECK(Values(q.Select({rounded.Cast(Type::Int64)}).Collect()) == (std::vector<Cell>{16777216}));
    }
    {
      auto runtime = MakeTestRuntime({2, 1, 8 << 20});
      Session session(runtime, 4 << 20);
      Schema schema{{{"x", Type::Int64, true}}};
      auto q = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1000000001, {}, 1000000002, 1000000003}})}));
      auto x = Col("x");
      auto stats = q.Select({x.StddevSamp(), x.VarPop(), x.AnyValue()}).Collect();
      CHECK(Values(stats, 0)[0] == std::bit_cast<int64_t>(1.));
      CHECK(Values(stats, 1)[0] == std::bit_cast<int64_t>(2./3));
      const auto pick = Values(stats, 2)[0].value();
      CHECK(pick >= 1000000001 && pick <= 1000000003);
      auto expr = NullIf(x.Modulo(Lit(int64_t{3})), Lit(int64_t{0}));
      CHECK(Values(q.Select({expr}).Collect()) == (std::vector<Cell>{2, {}, {}, 1}));
      Schema divisors{{{"n", Type::Int64, true}, {"d", Type::Int64, true}}};
      auto extremes = session.FromTable(Table::FromBatches(divisors, {
          FixtureBatch(divisors, {{INT64_MIN, {}, -7}, {-1, 0, 3}})}));
      CHECK(Values(extremes.Select({Col("n").Modulo(Col("d"))}).Collect()) == (std::vector<Cell>{0, {}, -1}));
      const auto word = LitUtf8("Σ😀");
      auto extracted = word.RegexpExtract("(?i)(σ)(.)", 2);
      auto replaced = word.RegexpReplace("(.)", R"(<\1>)", true);
      auto rows = q.Filter(word.RegexpLike("(?i)ς")).Select({
          extracted.Equal(LitUtf8("😀")), replaced.Equal(LitUtf8("<Σ><😀>"))}).Collect();
      CHECK(Values(rows, 0) == (std::vector<Cell>{1, 1, 1, 1}));
      CHECK(Values(rows, 1) == Values(rows, 0));
      auto line = LitUtf8("ax\na").RegexpExtract("(?m)(^a)+$", 1);
      auto text = std::string(257, 'a') + "😀";
      auto rewritten = LitUtf8(text).RegexpReplace("a.*z|a", "_", true);
      auto matches = q.Filter(line.Equal(LitUtf8("a"))).Select({
          rewritten.Equal(LitUtf8(std::string(257, '_') + "😀"))}).Collect();
      CHECK(Values(matches) == (std::vector<Cell>{1, 1, 1, 1}));
      auto field = LitUtf8("α:β:β").Replace("β", "γ").SplitPart(":", -1);
      CHECK(Values(q.Select({field.Equal(LitUtf8("γ"))}).Collect()) == (std::vector<Cell>{1, 1, 1, 1}));
      auto sliced = LitUtf8("café🎉");
      auto check_str = [&](Expr expr, std::string_view expected) {
        CHECK(Values(q.Select({expr.Equal(LitUtf8(expected))}).Collect()) == (std::vector<Cell>{1, 1, 1, 1}));
      };
      check_str(sliced.Left(Lit(int64_t{4})), "café");
      check_str(sliced.Left(Lit(int64_t{-1})), "café");
      check_str(sliced.Left(Lit(INT64_MIN)), "");
      check_str(sliced.Right(Lit(int64_t{2})), "é🎉");
      check_str(sliced.Right(Lit(int64_t{-2})), "fé🎉");
      check_str(sliced.Right(Lit(INT64_MIN)), "");
      check_str(LitUtf8("é").LPad(Lit(int64_t{4}), LitUtf8("🎉a")), "🎉a🎉é");
      check_str(LitUtf8("é").RPad(Lit(int64_t{4}), LitUtf8("🎉a")), "é🎉a🎉");
      check_str(LitUtf8("hi").LPad(Lit(int64_t{4})), "  hi");
      check_str(LitUtf8("hi").RPad(Lit(int64_t{4})), "hi  ");
      check_str(LitUtf8("é🎉").Repeat(Lit(int64_t{2})), "é🎉é🎉");
      check_str(LitUtf8("é🎉").Repeat(Lit(int64_t{-1})), "");
      check_str(sliced.Reverse(), "🎉éfac");
      check_str(sliced.SliceRange(1, -1), "afé");
      check_str(sliced.SliceRange(-2), "é🎉");
      check_str(sliced.Substr(-2, 1), "é");
      check_str(sliced.Substr(Lit(int64_t{-2})), "é🎉");
      check_str(sliced.Substr(Lit(int64_t{3}), Lit(int64_t{-2})), "ca");
      check_str(LitUtf8("é🎉xé").Trim(LitUtf8("éx")), "🎉");
      check_str(LitUtf8("xxa").LTrim(LitUtf8("x")).RTrim(LitUtf8("b")), "a");
      check_str(LitUtf8("é").Hex(), "C3A9");
      check_str(Lit(int64_t{-1}).Hex(), "FFFFFFFFFFFFFFFF");
      check_str(LitUtf8("abc").Md5(), "900150983cd24fb0d6963f7d28e17f72");
      auto expect_invalid = [&](Expr expr) {
        bool threw = false;
        try { (void)q.Select({expr}).Collect(); } catch (const EngineError& e) { threw = e.code() == ErrorCode::Invalid; }
        CHECK(threw);
      };
      expect_invalid(LitUtf8("hi").LPad(Lit(int64_t{5}), LitUtf8("")));
      expect_invalid(LitUtf8("hi").RPad(Lit(int64_t{5}), LitUtf8("")));
      expect_invalid(LitUtf8("ab").Repeat(Lit(INT64_MAX)));
      CHECK(Values(q.Select({LitUtf8("café🎉x").Strpos(LitUtf8("🎉"))}).Collect()) == (std::vector<Cell>{5, 5, 5, 5}));
      CHECK(Values(q.Select({LitUtf8("café🎉x").Strpos(LitUtf8("z"))}).Collect()) == (std::vector<Cell>{0, 0, 0, 0}));
      CHECK(Values(q.Select({LitUtf8("").Strpos(LitUtf8(""))}).Collect()) == (std::vector<Cell>{1, 1, 1, 1}));
      CHECK(Values(q.Select({LitUtf8("café🎉").Like(LitUtf8("caf_🎉"))}).Collect()) == (std::vector<Cell>{1, 1, 1, 1}));
      CHECK(Values(q.Select({LitUtf8("a%b").Like(LitUtf8("a!%b"), "!")}).Collect()) == (std::vector<Cell>{1, 1, 1, 1}));
      CHECK(Values(q.Select({LitUtf8("ÄK").ILike(LitUtf8("äk"))}).Collect()) == (std::vector<Cell>{1, 1, 1, 1}));
      bool bad_escape = false;
      try { (void)q.Select({LitUtf8("a").Like(LitUtf8("a!"), "!")}).Collect(); }
      catch (const EngineError& e) { bad_escape = e.code() == ErrorCode::Invalid; }
      CHECK(bad_escape);
      CHECK(Values(q.Select({LitUtf8("hello-world café").InitCap().Equal(LitUtf8("Hello-World Café"))}).Collect()) ==
            (std::vector<Cell>{1, 1, 1, 1}));
      auto ascii_q = q.Select({LitUtf8("🎉").Ascii()});
      CHECK(ascii_q.schema().fields[0].type == Type::Int32);
      CHECK(Values(q.Select({LitUtf8("🎉").Ascii().Cast(Type::Int64)}).Collect()) ==
            (std::vector<Cell>{127881, 127881, 127881, 127881}));
      CHECK(Values(q.Select({Lit(int64_t{127881}).Chr().Equal(LitUtf8("🎉"))}).Collect()) ==
            (std::vector<Cell>{1, 1, 1, 1}));
      CHECK(Values(q.Select({LitUtf8("café🎉").Translate(LitUtf8("é🎉"), LitUtf8("e!")).Equal(LitUtf8("cafe!"))}).Collect()) ==
            (std::vector<Cell>{1, 1, 1, 1}));
      bool bad_chr = false;
      try { (void)q.Select({Lit(int64_t{0xd800}).Chr()}).Collect(); }
      catch (const EngineError& e) { bad_chr = e.code() == ErrorCode::Invalid; }
      CHECK(bad_chr);
      auto expect_type_err = [&](Expr expr) {
        bool threw = false;
        try { (void)q.Select({expr}); } catch (const EngineError& e) { threw = e.code() == ErrorCode::Type; }
        CHECK(threw);
      };
      expect_type_err(LitUtf8("a").Chr());
      expect_type_err(Lit(int64_t{1}).Ascii());
      expect_type_err(Lit(int64_t{1}).Translate(LitUtf8("a"), LitUtf8("b")));
    }
    RUN(FixedWidthIntegers());
    RUN(FloatToDecimalSizes());
    RUN(DecimalFloat32Limits());
    RUN(DecimalFloat64Limits());
    RUN(DecimalQueries());
    RUN(MathKernelTests());
    RUN(MathFunctionAndBitTests());
    RUN(GreatestLeastTests());
    RUN(DateFunctionTests());
    RUN(TryCastTests());
    RUN(CastsBetweenTextAndBytes());
    RUN(CastsToNarrowOffsets(false));
    RUN(CastsToNarrowOffsets(true));
    RUN(CastsOfNestedValues());
    RUN(ListsOfValues());
  RUN(ComputedListsAreColumns());
  RUN(ComputedStructsAreColumns());
    RUN(LengthsOfAForeignListColumn());
    RUN(SubtractionAndInequality());
    RUN(BooleanLogicAndCheckedErrors());
    RUN(AggregateStages());
    RUN(QuantilesOfGroups());
    RUN(QuantileOfOverlappingSlices());
    RUN(MergeCollectedWithinBudget());
    RUN(QuantileWithLittleScratch());
    RUN(KeptRowsAndPairStatistics());
    RUN(MergedPairTotalsKeepLargeNumbers());
    RUN(CancelledAggregateStops());
    RUN(StringFlushWriters());
    RUN(ParallelSpillPublishRetryPreservesSource());
    RUN(SpillOutputWaitsForMemory(true, false));
    RUN(SpillOutputWaitsForMemory(true, true));
    RUN(SpillOutputWaitsForMemory(false, true));
    RUN(OrderedLimits());
    RUN(LimitDrainsAcceptedSourceIO(0));
    RUN(LimitDrainsAcceptedSourceIO(1));
    RUN(StagedSourceOwnershipAndCancellation());
    RUN(Dates());
    RUN(IntervalsAndDateDiff());
    RUN(Multiplication());
    RUN(NullsOverflowAndBoundaries());
    RUN(NestedBatchExpressions());
    RUN(RequiredFilterProjection());
    RUN(IntegerSelectionMasks());
    RUN(NullableSelectionTails());
    RUN(SelectionAcrossBatches());
    RUN(SelectionGrowthBudget());
    RUN(ExpressionScratchBudget());
    RUN(ASharedKeyIsOneColumn());
  RUN(JoinsAndUnionsInTestsRunOnAllThreads());
    RUN(QueriesOverFewRowsTakeFewThreads());
    RUN(ColumnsThatAreHandedOnTakeOneThread());
    RUN(LongTextsTakeThreadsForFewRows());
    RUN(UnionSourceLifetime());
    RUN(SelfJoinOfAStreamUnderAUnion());
    for (const std::size_t workers : {1, 2, 4}) RUN(RowsArriveWhileASharedPartReads(workers));
    for (const std::size_t workers : {1, 4}) {
      RUN(LimitEndsTheReadsOfASharedPart(workers));
      RUN(LimitLeavesWhatOthersRead(workers));
      RUN(LimitCancelAndErrorAtOnce(workers));
    }
    for (bool nested : {false, true})
      for (bool async_tail : {false, true})
        for (bool cancel : {false, true}) RUN(UnionDrainsBranchBeforeOpeningSuccessor(async_tail, cancel, nested));
    RUN(UnionRejectsPreviouslyExecutedSource());
    RUN(SchemaInspectionDoesNotConsumeSource());
    RUN(SourcesBackpressureAndFailure());
    RUN(FailedCollectionIsConsumed());
    RUN(CollectBudgetAndRetainedStream());
    RUN(RetainedSourceOwner());
    RUN(BindingErrors());
    RUN(SourceAdmissionRetryAndCompetingExecution());
    RUN(TypedNullBetweenInExprsSingleRowAndAssert());
    RUN(BetweenRangeSelectionTests());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
