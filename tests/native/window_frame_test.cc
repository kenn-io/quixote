// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "batches_source.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "sort.h"
#include "test_platform.h"
#include "utf8.h"
#include "window_frame.h"
#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <limits>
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
bool HasSpan(const std::optional<QueryProfile>& profile, std::string_view name) {
  return profile && std::ranges::any_of(profile->spans, [&](const TraceSpan& span) { return span.name == name; });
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
  // Only up to the current row, or only after it. The two rows with k = 2 differ.
  CHECK(run(CountRows(), {Unit::Range, -1, 0, Exclude::Following}) == (std::vector<Cell>{1, 2, 3, 1, 1}));
  CHECK(run(CountRows(), {Unit::Range, {}, 0, Exclude::Following}) == (std::vector<Cell>{1, 2, 3, 4, 5}));
  CHECK(run(CountRows(), {Unit::Groups, -1, 0, Exclude::Following}) == (std::vector<Cell>{1, 2, 3, 3, 2}));
  CHECK(run(CountRows(), {Unit::Rows, -1, 1, Exclude::Following}) == (std::vector<Cell>{1, 2, 2, 2, 2}));
  CHECK(run(CountRows(), {Unit::Range, 0, 3, Exclude::Preceding}) == (std::vector<Cell>{2, 2, 1, 0, 0}));
  CHECK(run(Col("v").LastValue(), {Unit::Range, {}, 0, Exclude::Following}) == (std::vector<Cell>{10, 20, {}, 40, 50}));
  CHECK(run(Col("v").FirstValue(), {Unit::Rows, 1, 2}) == (std::vector<Cell>{20, {}, 40, 50, {}}));
  CHECK(run(Col("v").FirstValue(true), {Unit::Rows, 1, 2}) == (std::vector<Cell>{20, 40, 40, 50, {}}));
  CHECK(run(Col("v").LastValue(), {}) == (std::vector<Cell>{10, {}, {}, 40, 50}));
  // Frames that begin with the first row or end with the current one, but do not always have it.
  CHECK(run(Col("v").FirstValue(), {Unit::Rows, {}, -1}) == (std::vector<Cell>{{}, 10, 10, 10, 10}));
  CHECK(run(Col("v").FirstValue(), {Unit::Groups, {}, -1}) == (std::vector<Cell>{{}, 10, 10, 10, 10}));
  CHECK(run(Col("v").FirstValue(), {Unit::Rows, {}, 0, Exclude::CurrentRow}) == (std::vector<Cell>{{}, 10, 10, 10, 10}));
  CHECK(run(Col("v").FirstValue(true), {Unit::Rows, {}, 1, Exclude::Group}) == (std::vector<Cell>{20, 10, 10, 10, 10}));
  CHECK(run(Col("v").LastValue(), {Unit::Rows, {}, 0, Exclude::CurrentRow}) == (std::vector<Cell>{{}, 10, 20, {}, 40}));
  CHECK(run(Col("v").LastValue(), {Unit::Rows, 1, 0}) == (std::vector<Cell>{{}, {}, {}, {}, {}}));
  CHECK(run(Col("v").LastValue(), {Unit::Rows, -1, 0}) == (std::vector<Cell>{10, 20, {}, 40, 50}));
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

// The expected values are the sums of weight times value over the sums of weights, by hand.
void DecayedMeansFromCpp() {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const std::vector<std::vector<Cell>> rows{{1, 2, 2, 5, {}}, {10, 20, {}, 40, 50}};
  const auto check = [&](Expr mean, std::vector<std::optional<double>> expected) {
    const auto cells = RunFrame(schema, rows, {{"k"}}, std::move(mean), {});
    CHECK(cells.size() == expected.size());
    for (size_t i = 0; i < cells.size(); ++i) {
      CHECK(cells[i].has_value() == expected[i].has_value());
      if (cells[i]) CHECK(std::abs(std::bit_cast<double>(*cells[i]) - *expected[i]) < 1e-12);
    }
  };
  // Each row back halves the weight, also the row without a value.
  check(Col("v").EwmMean(0.5), {10, 25 / 1.5, 25 / 1.5, 46.25 / 1.375, 73.125 / 1.6875});
  check(Col("v").EwmMean(0.5, false), {10, 15, 15, (0.25 * 15 + 0.5 * 40) / 0.75, (95.0 / 3 + 50) / 2});
  // Each step of k halves it. Rows with equal k have equal weights, and no k has no distance.
  check(Col("v").EwmMeanByTime(1), {10, 25 / 1.5, 25 / 1.5, 43.125 / 1.1875, {}});
  for (const double alpha : {0.0, 1.5, std::nan("")}) {
    bool rejected = false;
    try {
      (void)Col("v").EwmMean(alpha);
    } catch (const EngineError& error) {
      rejected = error.code() == ErrorCode::Invalid;
    }
    CHECK(rejected);
  }
}

// Weights by the distance between times of every kind, against the definition: a weighted mean over all rows so far.
void DecayedMeansByTime() {
  constexpr double inf = std::numeric_limits<double>::infinity(), nan = std::numeric_limits<double>::quiet_NaN();
  const auto bits = [](const std::vector<double>& numbers) {
    std::vector<Cell> cells;
    for (const auto number : numbers) cells.push_back(std::bit_cast<int64_t>(number));
    return cells;
  };
  // `mean` over the rows in the order of `times`, with `distance` between two of them in half-lives.
  const auto check = [&](Type type, const std::vector<Cell>& times, const std::vector<Cell>& values, Expr mean, const auto& distance, bool descending = false) {
    const auto cells = RunFrame({{{"t", type, true, {}}, {"x", Type::Float64, true, {}}}, {}}, {times, values}, {{"t", descending}}, std::move(mean), {});
    CHECK(cells.size() == times.size());
    for (size_t row = 0; row < cells.size(); ++row) {
      double sum = 0, weights = 0;
      for (size_t other = 0; other <= row && times[row]; ++other) {
        const double weight = values[other] ? std::exp2(-distance(row, other)) : 0;
        if (weight > 0) sum += weight * std::bit_cast<double>(*values[other]), weights += weight;
      }
      CHECK(cells[row].has_value() == (weights > 0));
      if (cells[row]) CHECK(std::abs(std::bit_cast<double>(*cells[row]) - sum / weights) <= 1e-12 * (1 + std::abs(sum / weights)));
    }
  };
  // Irregular times with peers, one without a value, and one without a time.
  const std::vector<Cell> seconds{0, 10, 10, 25, 4000, 4001, {}};
  auto values = bits({1, 5, 9, 0, 2, 8, 3});
  values[3] = {};
  const auto twenty = [&](size_t a, size_t b) { return double(*seconds[a] - *seconds[b]) / 20; };
  for (const auto& [unit, ticks] : std::vector<std::pair<TimeUnit, int64_t>>{{TimeUnit::Second, 1}, {TimeUnit::Milli, 1000}, {TimeUnit::Micro, 1'000'000}, {TimeUnit::Nano, 1'000'000'000}}) {
    auto times = seconds;
    for (auto& time : times) if (time) *time *= ticks;
    check(Type::Timestamp(unit), times, values, Col("x").EwmMeanByTime(20, "second"), twenty);
    check(Type::Timestamp(unit), times, values, Col("x").EwmMeanByTime(20'000'000, "microsecond"), twenty);
    check(Type::Timestamp(unit), times, values, Col("x").EwmMeanByTime(20'000'000'000, "nanosecond"), twenty);
    // A half-life between two units of the time, such as 1.5 seconds.
    check(Type::Timestamp(unit), times, values, Col("x").EwmMeanByTime(1500, "millisecond"), [&](size_t a, size_t b) { return twenty(a, b) * 20 / 1.5; });
  }
  check(Type::Time(TimeUnit::Second), seconds, values, Col("x").EwmMeanByTime(1500, "millisecond"), [&](size_t a, size_t b) { return twenty(a, b) * 20 / 1.5; });
  check(Type::Date32, seconds, values, Col("x").EwmMeanByTime(36, "hour"), [&](size_t a, size_t b) { return twenty(a, b) * 20 / 1.5; });
  const std::vector<Cell> back{70, 60, 60, 20};
  check(Type::Int64, back, bits({1, 5, 9, 2}), Col("x").EwmMeanByTime(20), [&](size_t a, size_t b) { return double(*back[b] - *back[a]) / 20; }, true);
  // Nanoseconds that a double cannot tell apart are subtracted as whole numbers.
  const std::vector<Cell> late{1'800'000'000'000'000'000, 1'800'000'000'000'000'100};
  check(Type::Int64, late, bits({0, 1}), Col("x").EwmMeanByTime(100), [&](size_t a, size_t b) { return double(*late[a] - *late[b]) / 100; });
  // Equal times lie together, also infinite ones and NaNs, which come last. Every other time is endlessly far from these.
  const std::vector<double> numbers{-inf, -inf, 0, 1, inf, inf, nan, nan};
  check(Type::Float64, bits(numbers), bits({1, 3, 5, 8, 20, 30, 6, 7}), Col("x").EwmMeanByTime(1), [&](size_t a, size_t b) {
    if (numbers[a] == numbers[b] || (std::isnan(numbers[a]) && std::isnan(numbers[b]))) return 0.;
    return std::isfinite(numbers[a]) && std::isfinite(numbers[b]) ? numbers[a] - numbers[b] : inf;
  });

  // Values of very different size: a mean without weight is replaced, whatever it was, and no step on the way is too large for a double.
  const auto exactly = [&](const std::vector<Cell>& times, const std::vector<double>& x, Expr mean, const std::vector<double>& want) {
    CHECK(RunFrame({{{"t", Type::Int64, true, {}}, {"x", Type::Float64, true, {}}}, {}}, {times, bits(x)}, {{"t"}}, std::move(mean), {}) == bits(want));
  };
  exactly({0, 10'000'000, 10'000'001}, {1e16, 1, 3}, Col("x").EwmMean(1), {1e16, 1, 3});
  exactly({0, 10'000'000, 10'000'001}, {1e16, 1, 3}, Col("x").EwmMeanByTime(1), {1e16, 1, 3.5 / 1.5});
  exactly({0, 1, 2}, {1.5e308, -1.5e308, 1.5e308}, Col("x").EwmMean(0.5, false), {1.5e308, 0, 0.75e308});
  // The mean of equal values is that value, to the last bit.
  std::vector<Cell> fifty;
  for (int64_t i = 0; i < 50; ++i) fifty.push_back(i);
  const std::vector<double> tenths(50, 0.1);
  exactly(fifty, tenths, Col("x").EwmMean(0.3), tenths);
  // An infinity stays, also if only the last value counts.
  exactly({0, 1, 2}, {1, inf, 5}, Col("x").EwmMean(1), {1, inf, inf});
  const auto mixed = RunFrame({{{"t", Type::Int64, true, {}}, {"x", Type::Float64, true, {}}}, {}}, {{0, 1, 2, 3}, bits({1, inf, 5, -inf})}, {{"t"}}, Col("x").EwmMean(0.5), {});
  CHECK(std::vector(mixed.begin(), mixed.begin() + 3) == bits({1, inf, inf}) && std::isnan(std::bit_cast<double>(*mixed[3])));

  const auto refused = [&](Type type, Type value, std::vector<SortKey> order, const auto& mean) -> std::string {
    try {
      (void)RunFrame({{{"t", type, true, {}}, {"x", value, true, {}}}, {}}, {{0}, {0}}, std::move(order), mean(), {});
    } catch (const EngineError& error) { return error.what(); }
    return {};
  };
  const auto by_time = [](int64_t count, std::string unit) { return [=] { return Col("x").EwmMeanByTime(count, unit); }; };
  const auto has = [](const std::string& text, std::string_view part) { return text.find(part) != std::string::npos; };
  CHECK(refused(Type::Int64, Type::Decimal128(9, 2), {{"t"}}, by_time(1, "")).empty() && refused(Type::Int64, Type::Int8, {{"t"}}, by_time(1, "")).empty());
  CHECK(has(refused(Type::Int64, Type::Boolean, {{"t"}}, by_time(1, "")), "requires numbers"));
  CHECK(has(refused(Type::Int64, Type::Float64, {}, by_time(1, "")), "one order key") && has(refused(Type::Int64, Type::Float64, {{"t"}, {"x"}}, by_time(1, "")), "one order key"));
  CHECK(has(refused(Type::Date32, Type::Float64, {{"t"}}, by_time(1, "month")), "not months"));
  CHECK(has(refused(Type::Int64, Type::Float64, {{"t"}}, by_time(0, "")), "must be positive") && has(refused(Type::Int64, Type::Float64, {{"t"}}, by_time(-1, "")), "must be positive"));
  CHECK(!refused(Type::Int64, Type::Float64, {{"t"}}, by_time(1, "second")).empty());
}

// The default of lag() and lead() is a literal that becomes one of the column's type, or an error.
void DefaultsOfEveryType() {
  Session session(MakeTestRuntime({1, 1, 8 << 20}), 4 << 20);
  // What follows the last row of a column with such values, as text.
  const auto next = [&](const std::string& value, Expr fallback) -> std::string {
    try {
      const auto result = session.Sql("SELECT i AS t, " + value + " AS x FROM range(2) AS r(i)").Window({}, {{"t"}}, {Col("x").Lead(1, std::move(fallback)).Alias("next")});
      const auto last = session.Sql("SELECT next::VARCHAR AS next FROM q ORDER BY t DESC LIMIT 1", {{"q", result}}).Collect();
      return std::string(*detail::StringAt(detail::Columns(FirstBatch(last))[0], 0));
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Type);
      return "refused";
    }
  };
  for (const std::string type : {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "UBIGINT"}) CHECK(next("5::" + type, Lit(int64_t{9})) == "9");
  CHECK(next("5::TINYINT", Lit(int64_t{300})) == "refused" && next("5::UTINYINT", Lit(int64_t{-1})) == "refused");
  CHECK(next("5", Lit("two")) == "refused" && next("5", Lit(2.)) == "refused" && next("5", Col("t")) == "refused" && next("'a'", Lit(int64_t{2})) == "refused");
  CHECK(next("0::FLOAT", LitFloat32(2)) == "2.0" && next("0::FLOAT", Lit(2.)) == "2.0" && next("0::FLOAT", Lit(int64_t{2})) == "2.0" && next("0::DOUBLE", Lit(2.)) == "2.0");
  CHECK(next("true", Lit(false)) == "false" && next("'a'", Lit("two")) == "two");
  const auto day = Lit(std::chrono::sys_days{std::chrono::days{3}});
  CHECK(next("DATE '2024-01-01'", day) == "1970-01-04" && next("DATE '2024-01-01'::DATE64", day) == "1970-01-04" && next("TIMESTAMP '2024-01-01'", day) == "refused");
  // A decimal is rounded to the digits of the column, and must fit.
  CHECK(next("0.5::DECIMAL(5, 2)", LitDecimal("-1.235")) == "-1.24" && next("0.5::DECIMAL(5, 2)", LitDecimal("2")) == "2.00");
  CHECK(next("0.5::DECIMAL(5, 2)", LitDecimal("1000")) == "refused");
}

// A mean goes on where the last step of five rows ended, and starts afresh with each partition. The expected
// values come from the definition: a weighted mean over all rows of the partition so far.
void DecayedMeansAcrossRanges() {
  using namespace quixote::detail;
  Scoped steps(sort_step_rows, SortStepRows{.output = 5});
  const Schema schema{{{"p", Type::Int64, false, {}}, {"o", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  std::vector<Cell> partitions, positions, values;
  for (const auto& [partition, rows] : {std::pair<int64_t, int64_t>{0, 3}, {1, 17}, {2, 1}, {3, 4}}) {
    for (int64_t i = 0; i < rows; ++i) {
      partitions.push_back(partition);
      positions.push_back(int64_t(positions.size()));
      values.push_back((partition + i) % 4 == 0 ? Cell{} : Cell{(7 * i + 3 * partition) % 11 - 4});
    }
  }
  const auto input = Table::FromBatches(schema, {FixtureBatch(schema, {partitions, positions, values}, 3, true)});
  Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
  for (const bool partitioned : {true, false}) {
    const auto result = session.FromTable(input)
        .Window(partitioned ? std::vector<std::string>{"p"} : std::vector<std::string>{}, {{"o"}},
                {Col("v").EwmMean(0.5).Alias("mean"), Col("v").Count().Alias("n")})
        .Sort({{"o"}}).Collect();
    const auto means = Values(result, 3);
    CHECK(means.size() == values.size());
    for (size_t row = 0; row < values.size(); ++row) {
      double sum = 0, weights = 0;
      for (size_t other = 0; other <= row; ++other) {
        if (!values[other] || (partitioned && partitions[other] != partitions[row])) continue;
        const auto weight = std::exp2(double(other) - double(row));
        sum += weight * double(*values[other]);
        weights += weight;
      }
      CHECK(means[row].has_value() == (weights > 0));
      if (means[row]) CHECK(std::abs(std::bit_cast<double>(*means[row]) - sum / weights) < 1e-12);
    }
  }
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
  for (const auto& [start, end, exclude] : {std::tuple<int64_t, int64_t, bool>{-2, 0, false}, {-1, 1, false}, {-9, -1, false}, {1, 6, false},
                                            {-100, 100, false}, {0, 100, false}, {-9, 6, true}, {-100, 100, true}}) {
    std::vector<Cell> count, sum, low, high, distinct, first, middle;
    for (size_t row = 0; row < values.size(); ++row) {
      std::vector<int64_t> frame;
      Cell leading;
      bool started = false;
      for (size_t other = 0; other < values.size(); ++other) {
        const auto distance = *positions[other] - *positions[row];
        if (partitions[other] != partitions[row] || distance < start || distance > end || (exclude && other == row)) continue;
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
      std::ranges::sort(frame);
      middle.push_back(frame.empty() ? Cell{} : Cell{frame[(frame.size() - 1) / 2]});
    }
    const auto v = Col("v");
    // The order key counts the rows of a partition, so a distance in it is as many rows.
    for (const auto unit : {WindowFrame::Unit::Rows, WindowFrame::Unit::Range}) {
      auto result = session.FromSource(std::make_shared<BatchesSource>(input))
          .Window({"p"}, {{"o"}},
                  {v.Count().Alias("n"), v.Sum().Alias("s"), v.Cast(Type::Float64).Sum().Alias("f"), v.Min().Alias("lo"),
                   v.Max().Alias("hi"), v.CountDistinct().Alias("d"), v.FirstValue().Alias("first"), v.QuantileDisc(0.5).Alias("mid")},
                  {unit, start, end, exclude ? WindowFrame::Exclude::CurrentRow : WindowFrame::Exclude::None})
          .Select({Col("p"), Col("o"), Col("n"), Col("s"), Col("f").Cast(Type::Int64).Alias("f"), Col("lo"), Col("hi"),
                   Col("d"), Col("first"), Col("mid")})
          .Collect({.profile = true});
      CHECK(Values(result, 0) == partitions && Values(result, 1) == positions);
      CHECK(Values(result, 2) == count);
      CHECK(Values(result, 3) == sum);
      CHECK(Values(result, 4) == sum);
      CHECK(Values(result, 5) == low);
      CHECK(Values(result, 6) == high);
      CHECK(Values(result, 7) == distinct);
      CHECK(Values(result, 8) == first);
      CHECK(Values(result, 9) == middle);
      // The ranges did run apart.
      CHECK(HasSpan(result.profile(), "Window.Partition"));
    }
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

bool EvaluatedByRows(const std::optional<QueryProfile>& profile) {
  return HasSpan(profile, "Window.Rows");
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
      std::vector<Cell> count, sum, least, first, number, lag, lead, best;
      for (int64_t row = 0; row < rows; ++row) {
        int64_t present = 0;
        Cell total, low, leading, high, greatest;
        const auto from = std::max<int64_t>(0, row + start), to = std::min(rows - 1, row + end);
        for (auto other = from; other <= to; ++other) {
          const auto value = values[other];
          if (other == from) leading = value;
          if (!value) continue;
          ++present;
          total = total.value_or(0) + *value;
          low = std::min(low.value_or(*value), *value);
          if (!high || *value > *high) high = value, greatest = other;
        }
        best.push_back(greatest);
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
                                RowNumber().Alias("row"), v.Lag(4).Alias("lag"), v.Lead(2).Alias("lead"), Col("o").ArgMax(v).Alias("best")},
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
      CHECK(Values(result, 9) == best);
    }
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Running totals and ranks on ranges of five rows. Rows with equal keys share one value, also
// where a border would fall between them, and where they are more than a range.
void RunningTotalsAcrossRowRanges() {
  using namespace quixote::detail;
  Scoped steps(sort_step_rows, SortStepRows{.output = 5});
  const Schema schema{{{"k", Type::Int64, true, {}}, {"j", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  const auto v = Col("v");
  using Columns = std::vector<std::vector<Cell>>;
  // The sizes of the groups with equal keys. The first number of each list is the first key, the
  // last group has none.
  for (const auto& sizes : std::vector<std::vector<int64_t>>{
           {1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}, {4, 3, 2, 6, 1, 1, 5, 4, 4}, {5, 5, 5, 5}, {2, 23, 1, 1, 7}, {31}, {1, 30}, {3}}) {
    std::vector<Cell> keys, minor, values;
    std::vector<size_t> starts, ends;
    for (size_t group = 0; group < sizes.size(); ++group) {
      const auto start = keys.size();
      for (int64_t i = 0; i < sizes[group]; ++i) {
        const auto row = int64_t(keys.size());
        // Two groups share a first key, so the second key divides them.
        keys.push_back(group + 1 == sizes.size() && group ? Cell{} : Cell{int64_t(group / 2)});
        minor.push_back(int64_t(group));
        values.push_back(row % 6 == 4 ? Cell{} : Cell{(7 * row) % 11 - 4});
        starts.push_back(start);
        ends.push_back(start + size_t(sizes[group]));
      }
    }
    const auto rows = keys.size();
    struct Expected {
      std::vector<Cell> count, sum, least, most, rows;
    } peers, by_row;
    std::vector<Cell> rank, dense, previous;
    for (size_t row = 0; row < rows; ++row) {
      for (auto& [out, end] : {std::pair{&peers, ends[row]}, {&by_row, row + 1}}) {
        int64_t present = 0;
        Cell total, low, high;
        for (size_t other = 0; other < end; ++other) {
          if (!values[other]) continue;
          ++present;
          total = total.value_or(0) + *values[other];
          low = std::min(low.value_or(*values[other]), *values[other]);
          high = std::max(high.value_or(*values[other]), *values[other]);
        }
        out->count.push_back(present);
        out->sum.push_back(total);
        out->least.push_back(low);
        out->most.push_back(high);
        out->rows.push_back(int64_t(end));
      }
      rank.push_back(int64_t(starts[row] + 1));
      dense.push_back(*minor[row] + 1);
      previous.push_back(row < 3 ? Cell{} : values[row - 3]);
    }
    const auto input = Table::FromBatches(schema, {FixtureBatch(schema, {keys, minor, values}, 3, true)});
    const auto run = [&](std::vector<Expr> functions, WindowFrame frame, bool in_ranges) {
      std::vector<Expr> named;
      for (size_t f = 0; f < functions.size(); ++f) named.push_back(functions[f].Alias("f" + std::to_string(f)));
      const auto result = session.FromSource(std::make_shared<BatchesSource>(input))
          .Window({}, {{"k"}, {"j"}}, std::move(named), std::move(frame)).Collect({.profile = true});
      CHECK(EvaluatedByRows(result.profile()) == in_ranges);
      CHECK(Values(result, 0) == keys && Values(result, 1) == minor && Values(result, 2) == values);
      Columns out;
      for (size_t f = 0; f < functions.size(); ++f) out.push_back(Values(result, 3 + f));
      return out;
    };
    const WindowFrame by_rows{WindowFrame::Unit::Rows, {}, 0};
    CHECK(run({v.Count(), v.Sum(), v.Min(), v.Max(), CountRows(), Rank(), DenseRank(), v.Lag(3)}, {}, true) ==
          (Columns{peers.count, peers.sum, peers.least, peers.most, peers.rows, rank, dense, previous}));
    CHECK(run({v.Count(), v.Sum(), v.Min(), v.Max(), CountRows(), v.Lag(3)}, by_rows, true) ==
          (Columns{by_row.count, by_row.sum, by_row.least, by_row.most, by_row.rows, previous}));
    CHECK(run({Rank()}, {}, true) == Columns{rank});
    CHECK(run({DenseRank()}, {}, true) == Columns{dense});
    // The order of additions decides the last bits of such a sum, so one thread does them all.
    const auto bits = [](std::vector<Cell> cells) {
      for (auto& cell : cells)
        if (cell) cell = std::bit_cast<int64_t>(double(*cell));
      return cells;
    };
    const auto real = v.Cast(Type::Float64);
    CHECK(run({real.Count(), real.Sum()}, {}, false) == (Columns{peers.count, bits(peers.sum)}));
    CHECK(run({real.Sum()}, by_rows, false) == Columns{bits(by_row.sum)});
    CHECK(run({real.Min(), real.Max()}, {}, true) == (Columns{bits(peers.least), bits(peers.most)}));
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// The first and the last value of all rows so far, on ranges of five rows. Passing over nulls, a
// value can come from any range before, and there is none until the first row that has one.
void FirstAndLastValuesAcrossRowRanges() {
  using namespace quixote::detail;
  Scoped steps(sort_step_rows, SortStepRows{.output = 5});
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  const auto v = Col("v");
  using Columns = std::vector<std::vector<Cell>>;
  for (const auto& [group, first, step] : std::vector<std::array<size_t, 3>>{
           {1, 0, 1}, {1, 7, 3}, {3, 0, 2}, {3, 13, 11}, {8, 1, 9}, {8, 5, 1}, {41, 2, 40}, {1, 99, 1}}) {
    // Every `group` rows share a key. From row `first` on, one of `step` rows has a value.
    constexpr size_t rows = 41;
    std::vector<Cell> keys, values;
    for (size_t row = 0; row < rows; ++row) {
      keys.push_back(int64_t(row / group));
      values.push_back(row >= first && (row - first) % step == 0 ? Cell{int64_t(1000 + row)} : Cell{});
    }
    const auto scan = [&](bool last, bool ignore_nulls, bool by_row) {
      std::vector<Cell> out;
      for (size_t row = 0; row < rows; ++row) {
        const auto end = by_row ? row + 1 : std::min(rows, (row / group + 1) * group);
        Cell found;
        bool any = false;
        for (size_t other = 0; other < end; ++other) {
          if ((ignore_nulls && !values[other]) || (any && !last)) continue;
          found = values[other];
          any = true;
        }
        out.push_back(found);
      }
      return out;
    };
    const auto input = Table::FromBatches(schema, {FixtureBatch(schema, {keys, values}, 3, true)});
    const auto run = [&](std::vector<Expr> functions, WindowFrame frame) {
      std::vector<Expr> named;
      for (size_t f = 0; f < functions.size(); ++f) named.push_back(functions[f].Alias("f" + std::to_string(f)));
      const auto result = session.FromSource(std::make_shared<BatchesSource>(input))
          .Window({}, {{"k"}}, std::move(named), std::move(frame)).Collect({.profile = true});
      CHECK(EvaluatedByRows(result.profile()));
      CHECK(Values(result, 0) == keys && Values(result, 1) == values);
      Columns out;
      for (size_t f = 0; f < functions.size(); ++f) out.push_back(Values(result, 2 + f));
      return out;
    };
    const std::vector<Expr> all{v.FirstValue(), v.LastValue(), v.FirstValue(true), v.LastValue(true), v.AnyValue()};
    const Columns peers{scan(false, false, false), scan(true, false, false), scan(false, true, false),
                        scan(true, true, false), scan(false, true, false)};
    const Columns by_row{scan(false, false, true), scan(true, false, true), scan(false, true, true),
                         scan(true, true, true), scan(false, true, true)};
    CHECK(run(all, {}) == peers);
    CHECK(run(all, {WindowFrame::Unit::Rows, {}, 0}) == by_row);
    for (size_t f = 0; f < all.size(); ++f) {
      CHECK(run({all[f]}, {}) == Columns{peers[f]});
      CHECK(run({all[f]}, {WindowFrame::Unit::Rows, {}, 0}) == Columns{by_row[f]});
    }
    // The first value is the same wherever the frame ends, if that is not before the current row.
    CHECK(run({v.FirstValue()}, {WindowFrame::Unit::Rows, {}, 3}) == Columns{by_row[0]});
    CHECK(run({v.FirstValue()}, {WindowFrame::Unit::Range, {}, {}}) == Columns{by_row[0]});
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Ranges of five rows across partitions of any size. A partition can start and end in one range, go
// on through several, or start and end where a range does. What the rows before a range add up to
// counts for its first partition alone.
void PartitionsAcrossRowRanges() {
  using namespace quixote::detail;
  Scoped steps(sort_step_rows, SortStepRows{.output = 5});
  const Schema schema{{{"p", Type::Int64, true, {}}, {"o", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  const auto v = Col("v");
  using Columns = std::vector<std::vector<Cell>>;
  for (const auto& sizes : std::vector<std::vector<size_t>>{
           {41}, {17, 24}, {5, 5, 10, 5}, {1, 1, 1, 23, 1, 1, 1, 1, 1, 1}, {4, 6, 11, 3, 2, 12}, {1, 1, 1, 1, 1, 1, 1}, {16, 1, 15, 1}}) {
    for (const size_t peers : {1, 3, 8}) {
      std::vector<Cell> keys, order, values;
      Columns running(9), by_row(4), framed(3);
      for (size_t part = 0; part < sizes.size(); ++part) {
        const auto start = values.size(), end = start + sizes[part];
        for (auto row = start; row < end; ++row) {
          keys.push_back(part + 1 == sizes.size() ? Cell{} : Cell{int64_t(part)});  // NULLs come last.
          order.push_back(int64_t((row - start) / peers));
          values.push_back(row % 6 == 4 ? Cell{} : Cell{int64_t(7 * row) % 11 - 4});
        }
        for (auto row = start; row < end; ++row) {
          struct Total {
            int64_t count = 0;
            Cell sum, least, last;
          };
          const auto add_up = [&](size_t from, size_t to) {
            Total total;
            for (auto other = from; other < to; ++other) {
              if (!values[other]) continue;
              ++total.count;
              total.sum = total.sum.value_or(0) + *values[other];
              total.least = std::min(total.least.value_or(*values[other]), *values[other]);
              total.last = values[other];
            }
            return total;
          };
          const auto group = (row - start) / peers;
          const auto first = start + group * peers, next = std::min(end, first + peers);
          const auto all = add_up(start, next), here = add_up(start, row + 1);
          const auto around = add_up(std::max(start + 2, row) - 2, std::min(end, row + 2));
          size_t f = 0;
          for (const auto value : {Cell{all.count}, all.sum, all.least, Cell{int64_t(next - start)}, Cell{int64_t(first - start + 1)},
                                   Cell{int64_t(group + 1)}, values[start], values[next - 1], Cell{int64_t(row - start + 1)}})
            running[f++].push_back(value);
          f = 0;
          for (const auto value : {Cell{here.count}, here.sum, here.least, here.last}) by_row[f++].push_back(value);
          f = 0;
          for (const auto value : {around.sum, row >= start + 4 ? values[row - 4] : Cell{}, row + 3 < end ? values[row + 3] : Cell{}})
            framed[f++].push_back(value);
        }
      }
      const auto input = Table::FromBatches(schema, {FixtureBatch(schema, {keys, order, values}, 3, true)});
      const auto run = [&](std::vector<Expr> functions, WindowFrame frame) {
        std::vector<Expr> named;
        for (size_t f = 0; f < functions.size(); ++f) named.push_back(functions[f].Alias("f" + std::to_string(f)));
        const auto result = session.FromSource(std::make_shared<BatchesSource>(input))
            .Window({"p"}, {{"o"}}, std::move(named), std::move(frame)).Collect({.profile = true});
        CHECK(EvaluatedByRows(result.profile()));
        CHECK(Values(result, 0) == keys && Values(result, 1) == order && Values(result, 2) == values);
        Columns out;
        for (size_t f = 0; f < functions.size(); ++f) out.push_back(Values(result, 3 + f));
        return out;
      };
      const std::vector<Expr> functions{v.Count(), v.Sum(), v.Min(), CountRows(), Rank(), DenseRank(),
                                        v.FirstValue(), v.LastValue(), RowNumber()};
      CHECK(run(functions, {}) == running);
      for (size_t f = 0; f < functions.size(); ++f) CHECK(run({functions[f]}, {}) == Columns{running[f]});
      CHECK(run({v.Count(), v.Sum(), v.Min(), v.LastValue(true)}, {WindowFrame::Unit::Rows, {}, 0}) == by_row);
      CHECK(run({v.Sum(), v.Lag(4), v.Lead(3)}, {WindowFrame::Unit::Rows, -2, 1}) == framed);
      // A variance is folded in an order that starts with the partition, wherever a range starts.
      const auto variance = [&](size_t contexts) {
        const auto real = v.Cast(Type::Float64).Multiply(Lit(1e7 / 3)).Add(Lit(0.1));
        return Values(session.FromSource(std::make_shared<BatchesSource>(input))
            .Window({"p"}, {{"o"}}, {real.VarPop().Alias("f")}, {WindowFrame::Unit::Rows, -3, 1})
            .Collect({.max_contexts = contexts}), 3);
      };
      CHECK(variance(4) == variance(1));
    }
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Rows with so much text that a range of the usual length would not fit the budget. A sort that may
// spill then gives small batches, and ranges have to be as small. If an offset is longer than each partition,
// the ranges must not wait for so many rows, or keep them.
void WideRowsInShortMemory(int64_t offset, bool lead) {
  using namespace quixote::detail;
  Scoped steps(sort_step_rows, SortStepRows{.output = 100});
  const auto spill_dir = MakeTestDirectory("quixote-wide-windows-spill");
  {
    constexpr uint64_t kLimit = 8 << 20;
    constexpr size_t kRows = 200, kWidth = 64 << 10;
    auto source = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
    const Schema schema{{{"p", Type::Int64, false, {}}, {"o", Type::Int64, false, {}}, {"t", Type::Utf8, false, {}}}, {}};
    std::vector<Batch> batches;
    for (size_t from = 0; from < kRows; from += 10) {
      const auto numbers = [&](auto value) {
        auto buffer = MutableBuffer::Allocate(source, 10 * 8);
        for (size_t i = 0; i < 10; ++i) {
          const int64_t number = value(kRows - 1 - from - i);
          std::memcpy(buffer.data() + 8 * i, &number, 8);
        }
        return Column(std::move(buffer).Freeze());
      };
      const std::string text(kWidth, 'x');
      const std::vector<Column> columns{numbers([](size_t row) { return row / 4; }), numbers([](size_t row) { return row; }),
                                        MakeStrings(source, 10, 4, [&](size_t) { return StringValue(text); })};
      batches.push_back(MakeBatch(source, schema, 10, columns));
    }
    const auto input = Table::FromBatches(schema, std::move(batches));
    auto runtime = MakeTestRuntime({4, 1, 512 << 20, spill_dir});
    Session session(runtime, kLimit);
    auto stream = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({"p"}, {{"o"}}, {RowNumber().Alias("n"), (lead ? Col("t").Lead(offset) : Col("t").Lag(offset)).Alias("other")})
        .Select({Col("o"), Col("n"), Col("other").IsNull().Cast(Type::Int64).Alias("none")}).Stream();
    size_t row = 0;
    while (const auto batch = stream.Next()) {
      const auto table = Table::FromBatches(stream.schema(), {*batch});
      const auto order = Values(table, 0), number = Values(table, 1), none = Values(table, 2);
      for (size_t i = 0; i < order.size(); ++i, ++row)
        CHECK(order[i] == int64_t(row) && number[i] == int64_t(row % 4 + 1) && none[i] == int64_t((lead ? 3 - row % 4 : row % 4) < size_t(offset)));
    }
    CHECK(row == kRows);
  }
  std::filesystem::remove_all(spill_dir);
}

// Functions that ask about all rows, or about those from the current one on, on ranges of five rows.
// The sort before the window has added up every row, so no range has to see the others.
void TotalsOfAllRowsAcrossRowRanges() {
  using namespace quixote::detail;
  Scoped steps(sort_step_rows, SortStepRows{.output = 5});
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  const auto v = Col("v");
  using Unit = WindowFrame::Unit;
  // Every `group` rows share a key, and the first `present` rows have a value. So at the end, or
  // everywhere, no value is left to add up.
  for (const auto& [rows, group, present] : std::vector<std::array<int64_t, 3>>{
           {41, 1, 41}, {41, 2, 41}, {41, 3, 30}, {40, 8, 1}, {41, 50, 41}, {41, 1, 0}, {3, 1, 2}, {0, 1, 0}}) {
    std::vector<Cell> keys, values;
    for (int64_t row = 0; row < rows; ++row) {
      keys.push_back(row / group);
      values.push_back(row < present && row % 6 != 4 ? Cell{(7 * row) % 11 - 4} : Cell{});
    }
    struct Expected {
      std::vector<Cell> count, sum, rows;
    } all, peers, by_row;
    std::vector<Cell> least, most, row_number;
    for (int64_t row = 0; row < rows; ++row) {
      for (auto& [out, begin] : {std::pair{&all, int64_t{0}}, {&peers, row / group * group}, {&by_row, row}}) {
        int64_t count = 0;
        Cell total;
        for (auto other = begin; other < rows; ++other) {
          if (!values[other]) continue;
          ++count;
          total = total.value_or(0) + *values[other];
        }
        out->count.push_back(count);
        out->sum.push_back(total);
        out->rows.push_back(rows - begin);
      }
      Cell low, high;
      for (const auto value : values) {
        if (!value) continue;
        low = std::min(low.value_or(*value), *value);
        high = std::max(high.value_or(*value), *value);
      }
      least.push_back(low);
      most.push_back(high);
      row_number.push_back(row + 1);
    }
    // The input comes in the opposite order, so that the sort has work to do.
    auto input_keys = keys, input_values = values;
    std::ranges::reverse(input_keys);
    std::ranges::reverse(input_values);
    std::vector<Batch> batches;
    for (int64_t from = 0; from < rows || !from; from += 9) {
      const auto part = [&](const std::vector<Cell>& all) {
        return std::vector<Cell>(all.begin() + from, all.begin() + std::min(rows, from + 9));
      };
      batches.push_back(FixtureBatch(schema, {part(input_keys), part(input_values)}, 3, true));
    }
    const auto input = Table::FromBatches(schema, std::move(batches));
    const auto run = [&](std::vector<Expr> functions, WindowFrame frame, bool in_ranges = true) {
      std::vector<Expr> named;
      for (size_t f = 0; f < functions.size(); ++f) named.push_back(functions[f].Alias("f" + std::to_string(f)));
      const auto result = session.FromSource(std::make_shared<BatchesSource>(input))
          .Window({}, {{"k"}}, std::move(named), std::move(frame)).Collect({.profile = true});
      CHECK(!rows || EvaluatedByRows(result.profile()) == in_ranges);
      CHECK(Values(result, 0) == keys);
      std::vector<std::vector<Cell>> out;
      for (size_t f = 0; f < functions.size(); ++f) out.push_back(Values(result, 2 + f));
      return out;
    };
    using Columns = std::vector<std::vector<Cell>>;
    CHECK(run({v.Count(), v.Sum(), CountRows(), v.Min(), v.Max(), RowNumber()}, {Unit::Rows, {}, {}}) ==
          (Columns{all.count, all.sum, all.rows, least, most, row_number}));
    CHECK(run({v.Count(), v.Sum(), CountRows()}, {Unit::Range, 0, {}}) == (Columns{peers.count, peers.sum, peers.rows}));
    CHECK(run({v.Count(), v.Sum(), CountRows()}, {Unit::Groups, 0, {}}) == (Columns{peers.count, peers.sum, peers.rows}));
    CHECK(run({CountRows()}, {Unit::Rows, 0, {}}) == Columns{by_row.rows});
    const auto average = [](const std::vector<Cell>& sum, const std::vector<Cell>& count) {
      std::vector<Cell> out;
      for (size_t row = 0; row < sum.size(); ++row)
        out.push_back(sum[row] ? Cell{std::bit_cast<int64_t>(double(*sum[row]) / double(*count[row]))} : Cell{});
      return out;
    };
    CHECK(run({v.Avg()}, {Unit::Range, 0, {}}) == Columns{average(peers.sum, peers.count)});
    CHECK(run({v.Avg(), CountRows()}, {Unit::Rows, {}, {}}) == (Columns{average(all.sum, all.count), all.rows}));
    if (group == 1)
      CHECK(run({v.Count(), v.Sum()}, {Unit::Rows, 0, {}}) == (Columns{by_row.count, by_row.sum}));
    // An extremum cannot lose rows again, and the sum of floating-point numbers depends on their order.
    if (group == 1) CHECK(run({v.Min()}, {Unit::Rows, 0, {}}, false).size() == 1);
    CHECK(run({v.Cast(Type::Float64).Sum()}, {Unit::Rows, {}, {}}, false).size() == 1);
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// The sort adds up all rows only if the window reads that. With a list among its columns, one thread evaluates it.
void TotalsOnlyForWindowsThatReadThem() {
  using namespace quixote::detail;
  const auto totals = [](Type passing, Expr function) {
    const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}, {"passing", std::move(passing), true, {}}}, {}};
    return WindowTotals::For(schema, BindWindow(BindInput(schema), {}, {{"k"}}, {std::move(function)},
                                                {WindowFrame::Unit::Rows, {}, {}}).upstream) != nullptr;
  };
  const auto sum = Col("v").Sum().Alias("s");
  CHECK(totals(Type::Int64, sum));
  CHECK(!totals(Type::List(Type::Int64), sum));
  CHECK(!totals(Type::Int64, RowNumber().Alias("n")));
}

// The same behind a sort that writes several runs to disk. It takes in no more rows at once than fit
// its index, so it also splits each batch, and has to add up every part of it once.
void TotalsOfAllRowsBehindASpillingSort() {
  using namespace quixote::detail;
  const auto spill_dir = MakeTestDirectory("quixote-window-totals-spill");
  {
    constexpr uint64_t kLimit = 1 << 20;
    constexpr int64_t kBatch = 3 * kLimit / (8 * sizeof(SortRow)), kRows = 2 * kBatch;
    const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
    std::vector<Cell> values(kRows);
    std::vector<Batch> batches;
    for (int64_t from = 0; from < kRows; from += kBatch) {
      std::vector<Cell> k, v;
      for (int64_t i = from; i < from + kBatch; ++i) {
        k.push_back(i * 7919 % kRows);  // Each key once, in an order that is far from sorted.
        v.push_back(i % 5 ? Cell{i % 1000 - 300} : Cell{});
        values[size_t(*k.back())] = v.back();
      }
      batches.push_back(FixtureBatch(schema, {k, v}));
    }
    // From the last row back, what is left there.
    std::vector<Cell> count(kRows), sum(kRows), rows(kRows);
    int64_t present = 0, total = 0;
    for (auto row = kRows; row-- > 0;) {
      present += values[size_t(row)].has_value();
      total += values[size_t(row)].value_or(0);
      count[size_t(row)] = present;
      sum[size_t(row)] = present ? Cell{total} : Cell{};
      rows[size_t(row)] = kRows - row;
    }
    auto runtime = MakeTestRuntime({4, 1, 512 << 20, spill_dir});
    Session session(runtime, kLimit);
    const auto input = Table::FromBatches(schema, std::move(batches));
    const auto v = Col("v");
    for (const bool all : {false, true}) {
      WindowFrame frame{WindowFrame::Unit::Rows, 0, {}};
      if (all) frame.start = {};
      auto stream = session.FromSource(std::make_shared<BatchesSource>(input))
          .Window({}, {{"k"}}, {v.Count().Alias("n"), v.Sum().Alias("s"), CountRows().Alias("rows")}, frame)
          .Select({Col("k"), Col("n"), Col("s").Cast(Type::Int64).Alias("s"), Col("rows")}).Stream();
      size_t row = 0;
      while (const auto batch = stream.Next()) {
        const auto table = Table::FromBatches(stream.schema(), {*batch});
        const std::array columns{Values(table, 0), Values(table, 1), Values(table, 2), Values(table, 3)};
        for (size_t i = 0; i < columns[0].size(); ++i, ++row) {
          const auto from = all ? 0 : row;
          CHECK(columns[0][i] == int64_t(row) && columns[1][i] == count[from]);
          CHECK(columns[2][i] == sum[from] && columns[3][i] == rows[from]);
        }
      }
      CHECK(row == size_t(kRows));
    }
    CHECK(runtime->stats().total_spilled_bytes > 0);
  }
  std::filesystem::remove_all(spill_dir);
}

// Text as a key, as a column that passes through and as a result, on ranges of five rows. A
// function that can write one long string in every row must not do so on all contexts at once.
void TextAcrossRanges() {
  using namespace quixote::detail;
  using Text = std::optional<std::string>;
  Scoped steps(sort_step_rows, SortStepRows{.output = 5});
  const Schema schema{{{"k", Type::Utf8, true, {}}, {"o", Type::Int64, false, {}}, {"t", Type::Utf8, true, {}}}, {}};
  auto source = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  const auto texts = [](const Table& table, size_t column) {
    std::vector<Text> out;
    for (const auto& batch : table.batches())
      for (uint64_t row = 0; row < batch.num_rows(); ++row) {
        const auto value = StringAt(Columns(batch)[column], row);
        out.push_back(value ? Text(*value) : Text());
      }
    return out;
  };
  for (const size_t longest : {size_t{40}, size_t{8} << 20}) {
    std::vector<Text> keys, values, lag, lead, first, least;
    std::vector<size_t> starts;
    for (const auto& [key, rows] : std::vector<std::pair<Text, size_t>>{
             {"", 4}, {"a", 4}, {"aa", 3}, {"b", 17}, {"b, longer than the rest", 4}, {Text(), 4}}) {
      const size_t start = keys.size();
      for (size_t i = 0; i < rows; ++i) {
        keys.push_back(key);
        starts.push_back(start);
        values.push_back(i == 2 ? Text() : Text("t" + std::to_string(100 - start - i)));
      }
    }
    values[4] = std::string(longest, 'x');  // The first row of a partition.
    const auto rows = keys.size();
    std::vector<Cell> positions, numbers;
    for (size_t row = 0; row < rows; ++row) {
      const auto start = starts[row];
      positions.push_back(int64_t(row));
      numbers.push_back(int64_t(row - start + 1));
      lag.push_back(row >= start + 2 ? values[row - 2] : Text("none"));
      lead.push_back(row + 1 < rows && starts[row + 1] == start ? values[row + 1] : Text());
      first.push_back(values[start]);
      Text low;
      for (size_t other = start; other <= row; ++other)
        if (values[other] && (!low || *values[other] < *low)) low = values[other];
      least.push_back(low);
    }
    auto offsets = MutableBuffer::Allocate(source, rows * 8);
    for (size_t row = 0; row < rows; ++row) std::memcpy(offsets.data() + 8 * row, &*positions[row], 8);
    const auto column = [&](const std::vector<Text>& from) {
      return MakeStrings(source, rows, 4, [&](size_t i) { return from[i] ? StringValue(*from[i]) : StringValue(); });
    };
    const std::vector<Column> columns{column(keys), Column(std::move(offsets).Freeze()), column(values)};
    const auto input = Table::FromBatches(schema, {MakeBatch(source, schema, rows, columns)});
    const auto t = Col("t");
    const bool fits = longest < 100;

    const auto moved = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({"k"}, {{"o"}}, {RowNumber().Alias("n"), t.Lag(2, LitUtf8("none")).Alias("lag"), t.Lead().Alias("lead")})
        .Collect({.profile = true});
    CHECK(EvaluatedByRows(moved.profile()));
    CHECK(texts(moved, 0) == keys && Values(moved, 1) == positions && texts(moved, 2) == values);
    CHECK(Values(moved, 3) == numbers);
    CHECK(texts(moved, 4) == lag);
    CHECK(texts(moved, 5) == lead);

    const auto repeated = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({"k"}, {{"o"}}, {t.FirstValue().Alias("first"), t.Min().Alias("least")})
        .Collect({.profile = true});
    CHECK(HasSpan(repeated.profile(), "Window.Partition") == fits);
    CHECK(texts(repeated, 0) == keys && Values(repeated, 1) == positions && texts(repeated, 2) == values);
    CHECK(texts(repeated, 3) == first);
    CHECK(texts(repeated, 4) == least);

    const auto rows_only = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({}, {{"o"}}, {t.Lag(5).Alias("lag"), t.Count().Alias("n")}, {WindowFrame::Unit::Rows, -1, 0})
        .Collect({.profile = true});
    CHECK(EvaluatedByRows(rows_only.profile()));
    std::vector<Text> lagged(5);
    lagged.insert(lagged.end(), values.begin(), values.end() - 5);
    std::vector<Cell> present;
    for (size_t row = 0; row < rows; ++row) present.push_back(int64_t(bool(values[row])) + (row && values[row - 1]));
    CHECK(texts(rows_only, 0) == keys && texts(rows_only, 2) == values);
    CHECK(texts(rows_only, 3) == lagged);
    CHECK(Values(rows_only, 4) == present);

    // Without partitions there is no way back to one context, so such functions stay on one.
    const auto two = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({}, {{"o"}}, {t.FirstValue().Alias("first")}, {WindowFrame::Unit::Rows, -1, 0})
        .Collect({.profile = true});
    const auto latest = session.FromSource(std::make_shared<BatchesSource>(input))
        .Window({}, {{"o"}}, {t.ArgMax(Col("o")).Alias("last")}, {WindowFrame::Unit::Rows, -1, 0})
        .Collect({.profile = true});
    CHECK(!EvaluatedByRows(two.profile()) && !EvaluatedByRows(latest.profile()));
    std::vector<Text> before{values[0]};
    before.insert(before.end(), values.begin(), values.end() - 1);
    CHECK(texts(two, 3) == before);
    for (size_t row = 0; row < rows; ++row) if (values[row]) before[row] = values[row];
    CHECK(texts(latest, 3) == before);

    // The first string can go into every row too. The last one up to a row is that of the row itself.
    const auto so_far = [&](const Expr& function) {
      return session.FromSource(std::make_shared<BatchesSource>(input))
          .Window({}, {{"o"}}, {function.Alias("out")}, {WindowFrame::Unit::Rows, {}, 0}).Collect({.profile = true});
    };
    const auto same = so_far(t.FirstValue()), own = so_far(t.LastValue());
    CHECK(!EvaluatedByRows(same.profile()) && EvaluatedByRows(own.profile()));
    CHECK(texts(same, 3) == std::vector<Text>(rows, values[0]));
    CHECK(texts(own, 3) == values);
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
          .Window({}, {{"o"}}, {v.Sum().Alias("s"), v.Avg().Alias("a"), v.VarPop().Alias("p"), v.Min().Alias("lo"),
                                v.CovarPop(Col("o")).Alias("c"), Col("o").RegrSlope(v).Alias("slope"), Col("o").ArgMin(v).Alias("least")},
                  {WindowFrame::Unit::Rows, start, end})
          .Collect({.max_contexts = contexts, .profile = true});
      CHECK(EvaluatedByRows(result.profile()));
      std::array<std::vector<Cell>, 8> columns;
      for (size_t c = 0; c < columns.size(); ++c) columns[c] = Values(result, c ? c + 1 : 0);
      return columns;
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
  RUN(CancelledFrameStops());
  RUN(FramesFromCpp());
  RUN(DecayedMeansFromCpp());
  RUN(DecayedMeansByTime());
  RUN(DefaultsOfEveryType());
  RUN(DecayedMeansAcrossRanges());
  RUN(FramesAcrossPartitionRanges());
  RUN(FramesAcrossRowRanges());
  RUN(RunningTotalsAcrossRowRanges());
  RUN(FirstAndLastValuesAcrossRowRanges());
  RUN(PartitionsAcrossRowRanges());
  for (const int64_t offset : {1, 50}) for (const bool lead : {false, true}) RUN(WideRowsInShortMemory(offset, lead));
  RUN(TotalsOfAllRowsAcrossRowRanges());
  RUN(TotalsOfAllRowsBehindASpillingSort());
  RUN(TotalsOnlyForWindowsThatReadThem());
  RUN(TextAcrossRanges());
  RUN(RowRangesKeepFloatingPointBits());
  RUN(DistinctFrameExceedsBudget());
}
