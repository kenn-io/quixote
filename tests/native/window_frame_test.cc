// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "batches_source.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "runtime_factory.h"
#include "sort.h"
#include "window.h"
#include <algorithm>
#include <set>
#include <utility>

using namespace quixote;

namespace {
template <class T>
struct Scoped {
  T& target;
  T saved;
  Scoped(T& target, T value) : target(target), saved(std::exchange(target, value)) {}
  ~Scoped() { target = saved; }
};

std::vector<Cell> RunFrame(const Schema& schema, const std::vector<std::vector<Cell>>& columns,
                           std::vector<SortKey> order, Expr function, WindowFrame frame) {
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto result = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns, 3, true)}))
      .Window({}, std::move(order), {function.Alias("out")}, std::move(frame)).Collect();
  return Values(result, columns.size());
}
}  // namespace

void FramesFromCpp() {
  const Schema numbers{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const std::vector<std::vector<Cell>> rows{{1, 2, 2, 5, {}}, {10, 20, {}, 40, 50}};
  const auto run = [&](Expr function, WindowFrame frame) {
    return RunFrame(numbers, rows, {{"k"}}, std::move(function), std::move(frame));
  };
  using Unit = WindowFrame::Unit;
  using Exclude = WindowFrame::Exclude;
  CHECK(run(Col("v").Max(), {Unit::Rows, -1, 0}) == (std::vector<Cell>{10, 20, 20, 40, 50}));
  CHECK(run(Col("v").Count(), {Unit::Rows, {}, {}}) == (std::vector<Cell>{4, 4, 4, 4, 4}));
  CHECK(run(CountRows(), {Unit::Rows, -1, 1, Exclude::CurrentRow}) == (std::vector<Cell>{1, 2, 2, 2, 1}));
  CHECK(run(CountRows(), {Unit::Groups, -1, 0}) == (std::vector<Cell>{1, 3, 3, 3, 2}));
  CHECK(run(CountRows(), {Unit::Range, -1, Lit(3.5)}) == (std::vector<Cell>{3, 4, 4, 1, 1}));
  CHECK(run(CountRows(), {Unit::Range, LitDecimal("0.5"), {}}) == (std::vector<Cell>{4, 2, 2, 1, 1}));
  CHECK(run(Col("v").FirstValue(), {Unit::Rows, 1, 2}) == (std::vector<Cell>{20, {}, 40, 50, {}}));
  CHECK(run(Col("v").FirstValue(true), {Unit::Rows, 1, 2}) == (std::vector<Cell>{20, 40, 40, 50, {}}));
  CHECK(run(Col("v").LastValue(), {}) == (std::vector<Cell>{10, {}, {}, 40, 50}));
  CHECK(run(Col("v").NthValue(2, true), {}) == (std::vector<Cell>{{}, 20, 20, 20, 20}));
  CHECK(run(Col("v").Lag(1, Lit(int64_t{-1}), true), {}) == (std::vector<Cell>{-1, 10, 20, 20, 40}));

  // 31 January, 29 February, 1 March and 31 March 2024.
  const Schema dates{{{"d", Type::Date32, false, {}}}, {}};
  const std::vector<std::vector<Cell>> days{{19753, 19782, 19783, 19813}};
  CHECK(RunFrame(dates, days, {{"d"}}, CountRows(), {Unit::Range, {-1, "month"}, 0}) ==
        (std::vector<Cell>{1, 2, 2, 3}));
  CHECK(RunFrame(dates, days, {{"d", true}}, CountRows(), {Unit::Range, {-30, "day"}, 0}) ==
        (std::vector<Cell>{1, 2, 2, 3}));

  const auto rejects = [&](ErrorCode code, Expr function, std::vector<SortKey> order, WindowFrame frame) {
    try {
      (void)RunFrame(numbers, rows, std::move(order), std::move(function), std::move(frame));
    } catch (const EngineError& error) {
      return error.code() == code;
    }
    return false;
  };
  CHECK(rejects(ErrorCode::Type, CountRows(), {{"k"}}, {Unit::Rows, Lit(-1.5), 0}));
  CHECK(rejects(ErrorCode::Type, CountRows(), {{"k"}}, {Unit::Range, {-1, "day"}, 0}));
  CHECK(rejects(ErrorCode::Invalid, CountRows(), {{"k"}, {"v"}}, {Unit::Range, -1, 0}));
  CHECK(rejects(ErrorCode::Type, CountRows(), {{"k"}}, {Unit::Rows, Col("v"), 0}));
  CHECK(rejects(ErrorCode::Invalid, Col("v").NthValue(0), {{"k"}}, {}));
}

// Contexts evaluate ranges of whole partitions at once, and each range starts its frames
// afresh. Partial results are kept for four rows at a time, so the partition of 17 rows
// needs several blocks. The expected values come from scanning every frame.
void FramesAcrossPartitionRanges() {
  using namespace quixote::detail;
  Scoped steps(sort_step_rows, SortStepRows{.output = 5});
  Scoped block(window_frame_block_bits, 2U);
  const Schema schema{{{"p", Type::Int64, false, {}}, {"o", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  std::vector<Cell> partitions, positions, values;
  for (int64_t p = 0; p < 7; ++p) {
    for (int64_t i = 0; i < (p == 5 ? 17 : p == 2 ? 1 : 4); ++i) {
      partitions.push_back(p);
      positions.push_back(i);
      values.push_back((3 * p + i) % 5 == 0 ? Cell{} : Cell{(7 * i + 3 * p) % 11 - 4});
    }
  }
  const auto input = Table::FromBatches(schema, {FixtureBatch(schema, {partitions, positions, values}, 3, true)});
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  for (const auto& [start, end] : {std::pair<int64_t, int64_t>{-2, 0}, {-1, 1}, {-9, -1}, {1, 6}, {-100, 100}, {0, 100}}) {
    std::vector<Cell> count, sum, low, high, distinct, first;
    for (size_t row = 0; row < values.size(); ++row) {
      std::vector<int64_t> frame;
      Cell leading;
      bool started = false;
      for (size_t other = 0; other < values.size(); ++other) {
        const auto distance = *positions[other] - *positions[row];
        if (partitions[other] != partitions[row] || distance < start || distance > end) continue;
        if (!std::exchange(started, true)) leading = values[other];
        if (values[other]) frame.push_back(*values[other]);
      }
      count.push_back(int64_t(frame.size()));
      distinct.push_back(int64_t(std::set(frame.begin(), frame.end()).size()));
      first.push_back(leading);
      Cell total, least, most;
      for (const auto value : frame) {
        total = total.value_or(0) + value;
        least = std::min(least.value_or(value), value);
        most = std::max(most.value_or(value), value);
      }
      sum.push_back(total);
      low.push_back(least);
      high.push_back(most);
    }
    const auto v = Col("v");
    auto result = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({"p"}, {{"o"}},
                {v.Count().Alias("n"), v.Sum().Alias("s"), v.Cast(Type::Float64).Sum().Alias("f"), v.Min().Alias("lo"),
                 v.Max().Alias("hi"), v.CountDistinct().Alias("d"), v.FirstValue().Alias("first")},
                {WindowFrame::Unit::Rows, start, end})
        .Select({Col("p"), Col("o"), Col("n"), Col("s"), Col("f").Cast(Type::Int64).Alias("f"), Col("lo"), Col("hi"),
                 Col("d"), Col("first")})
        .Collect({.profile = true});
    CHECK(Values(result, 0) == partitions && Values(result, 1) == positions);
    CHECK(Values(result, 2) == count);
    CHECK(Values(result, 3) == sum);
    CHECK(Values(result, 4) == sum);
    CHECK(Values(result, 5) == low);
    CHECK(Values(result, 6) == high);
    CHECK(Values(result, 7) == distinct);
    CHECK(Values(result, 8) == first);
    // The ranges did run apart.
    const auto profile = result.profile();
    CHECK(profile && std::ranges::any_of(profile->spans, [](const TraceSpan& span) {
      return span.name == "Window.Partition";
    }));
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A distinct count numbers the values of a whole partition. When that does not fit the
// budget the query fails and gives everything back.
void DistinctFrameExceedsBudget() {
  const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
  std::vector<Cell> values;
  for (int64_t i = 0; i < 8192; ++i) values.push_back(i);
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})}));
  const auto run = [&](Expr function) {
    return query.Window({}, {}, {function.Alias("out")}, {WindowFrame::Unit::Rows, -1, 0})
        .Select({Col("out").Max()}).Collect({.memory_limit = 200 << 10});
  };
  CHECK(Values(run(Col("v").Count())) == (std::vector<Cell>{2}));
  bool exhausted = false;
  try {
    (void)run(Col("v").CountDistinct());
  } catch (const EngineError& error) {
    exhausted = error.code() == ErrorCode::ResourceLimit;
  }
  CHECK(exhausted);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

int main() {
  FramesFromCpp();
  FramesAcrossPartitionRanges();
  DistinctFrameExceedsBudget();
}
