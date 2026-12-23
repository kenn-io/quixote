// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "batches_source.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "runtime_factory.h"
#include "sort.h"
#include "window_frame.h"
#include <algorithm>
#include <array>
#include <bit>
#include <numeric>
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
  CHECK(run(CountRows(), {Unit::Range, -1, LitDecimal("3.5")}) == (std::vector<Cell>{3, 4, 4, 1, 1}));
  CHECK(run(CountRows(), {Unit::Range, LitDecimal("0.5"), {}}) == (std::vector<Cell>{4, 2, 2, 1, 1}));
  CHECK(run(Col("v").FirstValue(), {Unit::Rows, 1, 2}) == (std::vector<Cell>{20, {}, 40, 50, {}}));
  CHECK(run(Col("v").FirstValue(true), {Unit::Rows, 1, 2}) == (std::vector<Cell>{20, 40, 40, 50, {}}));
  CHECK(run(Col("v").LastValue(), {}) == (std::vector<Cell>{10, {}, {}, 40, 50}));
  CHECK(run(Col("v").NthValue(2, true), {}) == (std::vector<Cell>{{}, 20, 20, 20, 20}));
  CHECK(run(Col("v").Lag(1, Lit(int64_t{-1}), true), {}) == (std::vector<Cell>{-1, 10, 20, 20, 40}));

  // Unsigned bounds past the signed range still lie after the current row.
  CHECK(run(CountRows(), {Unit::Rows, 0, UINT64_MAX}) == (std::vector<Cell>{5, 4, 3, 2, 1}));
  CHECK(run(CountRows(), {Unit::Rows, 1U, 2U}) == (std::vector<Cell>{2, 2, 2, 1, 0}));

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
  CHECK(rejects(ErrorCode::Type, CountRows(), {{"k"}}, {Unit::Range, -1, Lit(3.5)}));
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

bool EvaluatedByRows(const std::optional<QueryProfile>& profile) {
  return profile && std::ranges::any_of(profile->spans, [](const TraceSpan& span) { return span.name == "Window.Rows"; });
}

// Without partitions contexts evaluate ranges of rows. Here a range has five rows and sees the
// rows around it that its frames need. The expected values come from scanning every frame.
void FramesAcrossRowRanges() {
  using namespace quixote::detail;
  Scoped steps(sort_step_rows, SortStepRows{.output = 5});
  const Schema schema{{{"o", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  const auto v = Col("v");
  // The last range is full, has one row, or is the only one.
  for (const int64_t rows : {40, 41, 3}) {
    std::vector<Cell> positions, values;
    for (int64_t i = 0; i < rows; ++i) {
      positions.push_back(i);
      values.push_back(i % 6 == 4 ? Cell{} : Cell{(7 * i) % 11 - 4});
    }
    const auto input = Table::FromBatches(schema, {FixtureBatch(schema, {positions, values}, 3, true)});
    for (const auto& [start, end] : {std::pair<int64_t, int64_t>{-2, 0}, {-1, 1}, {-5, -1}, {1, 4}, {0, 0}, {-3, -3}, {2, 1}}) {
      std::vector<Cell> count, sum, least, first, number, lag, lead;
      for (int64_t row = 0; row < rows; ++row) {
        int64_t present = 0;
        Cell total, low, leading;
        const auto from = std::max<int64_t>(0, row + start), to = std::min(rows - 1, row + end);
        for (auto other = from; other <= to; ++other) {
          const auto value = values[other];
          if (other == from) leading = value;
          if (!value) continue;
          ++present;
          total = total.value_or(0) + *value;
          low = std::min(low.value_or(*value), *value);
        }
        count.push_back(present);
        sum.push_back(total);
        least.push_back(low);
        first.push_back(leading);
        number.push_back(row + 1);
        lag.push_back(row < 4 ? Cell{} : values[row - 4]);
        lead.push_back(row + 2 < rows ? values[row + 2] : Cell{});
      }
      const auto result = session.FromSource(std::make_shared<BatchesSource>(input))
          .Window({}, {{"o"}}, {v.Count().Alias("n"), v.Sum().Alias("s"), v.Min().Alias("lo"), v.FirstValue().Alias("first"),
                                RowNumber().Alias("row"), v.Lag(4).Alias("lag"), v.Lead(2).Alias("lead")},
                  {WindowFrame::Unit::Rows, start, end})
          .Collect({.profile = true});
      CHECK(EvaluatedByRows(result.profile()));
      CHECK(Values(result, 0) == positions && Values(result, 1) == values);
      CHECK(Values(result, 2) == count);
      CHECK(Values(result, 3) == sum);
      CHECK(Values(result, 4) == least);
      CHECK(Values(result, 5) == first);
      CHECK(Values(result, 6) == number);
      CHECK(Values(result, 7) == lag);
      CHECK(Values(result, 8) == lead);
    }
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// The order of additions decides the last bits of a floating-point sum. Numbers that nearly
// cancel each other make every other order visible. Small ranges on four contexts must give the
// same bits as one range that holds all rows.
void RowRangesKeepFloatingPointBits() {
  using namespace quixote::detail;
  const Schema schema{{{"o", Type::Int64, false, {}}, {"v", Type::Float64, true, {}}}, {}};
  std::vector<Cell> positions, values;
  for (int64_t i = 0; i < 97; ++i) {
    const double pattern[] = {1e16, 1, -1e16, 0.1, -0.0, 3e8 / 7, -1};
    positions.push_back(i);
    values.push_back(i % 13 == 5 ? Cell{} : Cell{std::bit_cast<int64_t>(pattern[i % 7] * static_cast<double>(1 + i % 5))});
  }
  const auto input = Table::FromBatches(schema, {FixtureBatch(schema, {positions, values})});
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  const auto v = Col("v");
  for (const auto& [start, end] : {std::pair<int64_t, int64_t>{-3, 0}, {-2, 2}, {-9, -1}, {1, 4}, {-1, 0}, {-10, 0}}) {
    const auto run = [&](size_t range, size_t contexts) {
      Scoped steps(sort_step_rows, SortStepRows{.output = range});
      const auto result = session.FromSource(std::make_shared<BatchesSource>(input))
          .Window({}, {{"o"}}, {v.Sum().Alias("s"), v.Avg().Alias("a"), v.VarPop().Alias("p"), v.Min().Alias("lo")},
                  {WindowFrame::Unit::Rows, start, end})
          .Collect({.max_contexts = contexts, .profile = true});
      CHECK(EvaluatedByRows(result.profile()));
      return std::array{Values(result, 0), Values(result, 2), Values(result, 3), Values(result, 4), Values(result, 5)};
    };
    const auto whole = run(1000, 1);
    for (const size_t range : {11, 16, 40}) CHECK(run(range, 4) == whole);
  }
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

// A long partition is evaluated between checks for cancellation, whichever function reads it.
void CancelledFrameStops() {
  using namespace quixote::detail;
  const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t b = 0; b < 2; ++b) {
    std::vector<Cell> values;
    for (int64_t i = 0; i < 4500; ++i) values.push_back(b * 4500 + i);
    batches.push_back(FixtureBatch(schema, {values}));
  }
  const std::vector<size_t> starts{0, 4500};
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  const auto check = [&](const BoundPlan& plan, const std::vector<size_t>& peers) {
    const std::vector<size_t> partitions{0, peers.size() - 1};
    for (const bool cancel : {false, true}) {
      std::optional<ErrorCode> error;
      std::optional<size_t> bytes;
      auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
        auto resource = std::make_shared<BudgetResource>(state.budget());
        WindowFrames frames(resource, state.budget(), schema, *plan.window, 12);
        if (cancel) session.Cancel();
        try {
          bytes = frames.Evaluate(0, plan.schema.fields.back().type, {batches, starts, peers, partitions, 0}, 0, 1, state)
                      .values.size();
        } catch (const EngineError& e) {
          error = e.code();
        }
        return cancel ? InvokeResult::Cancelled : InvokeResult::Finished;
      });
      try { query->Wait(); } catch (const EngineError&) {}
      CHECK(error == (cancel ? std::optional(ErrorCode::Cancelled) : std::nullopt));
      CHECK(bytes.has_value() == !error.has_value());
    }
  };
  const auto v = Col("v");
  for (const auto& function : {v.Count().Alias("o"), v.Sum().Alias("o"), v.Min().Alias("o"), v.CountDistinct().Alias("o"),
                               v.FirstValue(true).Alias("o")})
    check(*BindWindow(BindInput(schema), {}, {}, {function}, {WindowFrame::Unit::Rows, -10000, 10000}).upstream, {0, 9000});
  // The function reads one row, but the frame's end passes every key to find it.
  std::vector<size_t> distinct(9001);
  std::iota(distinct.begin(), distinct.end(), size_t(0));
  check(*BindWindow(BindInput(schema), {}, {{"v"}}, {v.LastValue().Alias("o")}, {WindowFrame::Unit::Range, 0, 10000}).upstream,
        distinct);
}

int main() {
  CancelledFrameStops();
  FramesFromCpp();
  FramesAcrossPartitionRanges();
  FramesAcrossRowRanges();
  RowRangesKeepFloatingPointBits();
  DistinctFrameExceedsBudget();
}
