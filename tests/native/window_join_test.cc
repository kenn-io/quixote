// SPDX-License-Identifier: MIT
#include <algorithm>
#include <atomic>
#include <bit>
#include <numeric>
#include <random>
#include <set>
#include <tuple>
#include "array_fixture.h"
#include "batches_source.h"
#include "expression.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "runtime_factory.h"
#include "sort.h"
#include "timeseries/series_probe.h"
#include "window_frame.h"

using namespace quixote;

namespace {
using Rows = std::vector<std::vector<Cell>>;
using V = std::vector<Cell>;

struct SmallSteps {
  SmallSteps(size_t probe, size_t build, unsigned block_bits) {
    detail::series_step_rows = {probe, build, probe % 2 ? 0U : 65536U};
    detail::window_frame_block_bits = block_bits;
    // So some of the left sides are few rows, and others are more than that.
    if (probe % 3) detail::FewRows().rows = 2 * probe;
  }
  ~SmallSteps() {
    detail::series_step_rows = {};
    detail::window_frame_block_bits = 12;
    detail::FewRows().rows = few;
  }
  const uint64_t few = detail::FewRows().rows;
};

const Schema kSchema{{{"sym", Type::Int64, true, {}}, {"ts", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};

Query Source(Session& session, const Rows& columns, size_t size) {
  std::vector<Batch> batches;
  for (size_t begin = 0; begin < columns[0].size(); begin += size) {
    Rows part;
    for (const auto& column : columns)
      part.emplace_back(column.begin() + begin, column.begin() + std::min(column.size(), begin + size));
    batches.push_back(FixtureBatch(kSchema, part, begin % 3));
  }
  return session.FromSource(std::make_shared<BatchesSource>(Table::FromBatches(kSchema, std::move(batches))));
}
std::vector<Expr> Everything() {
  return {CountRows().Alias("n"), Col("v").Sum().Alias("sum"), Col("v").Min().Alias("min"), Col("v").Max().Alias("max"),
          Col("v").FirstValue().Alias("first"), Col("v").LastValue().Alias("last"), Col("v").Count().Alias("count")};
}
// These look at the rows of a series before the first range, and only at those that the ranges need.
std::vector<Expr> Prepared() {
  return {Col("v").CountDistinct().Alias("kinds"), detail::ExprAccess::SumDistinct(Col("v")).Alias("sum of kinds"),
          Col("v").FirstValue(true).Alias("first value"), Col("v").LastValue(true).Alias("last value"),
          Col("v").QuantileDisc(0.5).Alias("middle")};
}
// These read two columns. Several rows can have the least or the largest value, and then the first of them counts.
std::vector<Expr> OfTwo() {
  const auto v = Col("v"), ts = Col("ts"), square = v.Multiply(v);
  return {v.ArgMax(ts).Alias("latest"), ts.ArgMax(v).Alias("time of largest"), ts.ArgMin(v).Alias("time of least"), v.ArgMax(square).Alias("farthest"),
          v.Add(ts).ArgMin(square).Alias("nearest and its time"), v.Max().Alias("max")};
}
// The mean over time, and that of the values which are not too small.
std::vector<Expr> OverTime() {
  const auto v = Col("v");
  return {v.TimeMean().Alias("mean"), IfElse(v.Greater(Lit(int64_t{-5})), v, LitNull(Type::Int64)).TimeMean().Alias("of some")};
}
// The aggregates of every left row, one column after the other.
Rows Aggregates(const Rows& left, const Rows& right, TimeRange range, size_t batch_rows = 2, size_t contexts = 4,
                const std::vector<Expr>& aggregates = Everything(), const std::string& left_time = "ts") {
  Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
  const auto result = Source(session, left, batch_rows)
      .WindowJoin(Source(session, right, batch_rows), {"sym"}, {"sym"}, left_time, "ts", aggregates, std::move(range))
      .Collect({.max_contexts = contexts});
  for (size_t c = 0; c < left.size(); ++c) CHECK(Values(result, c) == left[c]);
  Rows columns;
  for (size_t c = left.size(); c < left.size() + aggregates.size(); ++c) columns.push_back(Values(result, c));
  return columns;
}

void AroundEvents() {
  // Trades of series 1 at 5, 9, 10, 10 and 14, and one of series 2. The event at 10 has trades at its own time.
  const Rows trades{{1, 1, 1, 1, 1, 2}, {5, 9, 10, 10, 14, 10}, {3, 1, 7, {}, 5, 100}};
  const Rows events{{1, 1, 2, 3, 1}, {10, 100, 10, 10, {}}, {0, 1, 2, 3, 4}};
  // [ts - 5, ts), as before an event
  CHECK(Aggregates(events, trades, {-5, 0, true, false}) ==
        (Rows{{2, 0, 0, 0, 0}, {4, {}, {}, {}, {}}, {1, {}, {}, {}, {}}, {3, {}, {}, {}, {}}, {3, {}, {}, {}, {}},
              {1, {}, {}, {}, {}}, {2, 0, 0, 0, 0}}));
  // [ts, ts + 4), as from the event on. The last value is the null of the second trade at 10.
  CHECK(Aggregates(events, trades, {0, 4, true, false}) ==
        (Rows{{2, 0, 1, 0, 0}, {7, {}, 100, {}, {}}, {7, {}, 100, {}, {}}, {7, {}, 100, {}, {}}, {7, {}, 100, {}, {}},
              {{}, {}, 100, {}, {}}, {1, 0, 1, 0, 0}}));
  // (ts - 5, ts + 4], and everything up to the event.
  CHECK(Aggregates(events, trades, {-5, 4, false, true})[1] == (V{13, {}, 100, {}, {}}));
  CHECK(Aggregates(events, trades, {{}, 0})[0] == (V{4, 5, 1, 0, 0}));
  CHECK(Aggregates(events, trades, {1, {}})[0] == (V{1, 0, 0, 0, 0}));
}

// The row that was valid when a range begins, such as a quote that holds until the next one comes.
void ValidAtStart() {
  // Quotes of series 1 at 5, 9, 9, 12 and 14. The second one at 9 has no value.
  const Rows quotes{{1, 1, 1, 1, 1, 2}, {5, 9, 9, 12, 14, 30}, {50, 90, {}, 120, 140, 7}};
  const auto of = [&](V times, TimeRange range) {
    range.valid_at_start = true;
    const auto rows = times.size();
    const auto all = Aggregates({V(rows, 1), times, V(rows, 0)}, quotes, std::move(range));
    return Rows{all[0], all[1], all[4], all[5]};  // The number of rows, the sum, and the first and the last value.
  };
  // [ts - 2, ts]: 1 is before all quotes, and 5 has one exactly at its end. At 8 the quote of 5 is valid, and nothing comes. At 11 both
  // quotes of 9 stand exactly at the start, so none is added. At 12 the last of them is, whose value is missing.
  CHECK(of({1, 5, 8, 11, 12, 20}, {-2, 0}) == (Rows{{0, 1, 1, 2, 2, 1}, {{}, 50, 50, 90, 120, 140}, {{}, 50, 50, 90, {}, 140}, {{}, 50, 50, {}, 120, 140}}));
  // (ts - 2, ts]: of the quotes at the start only the last one is valid.
  CHECK(of({11}, {-2, 0, false, true}) == (Rows{{1}, {{}}, {{}}, {{}}}));
  // At most 3 old at the start: at 10 the quote of 5 is, and at 20 the one of 14 is not.
  TimeRange limited{-2, 0};
  limited.valid_for = 3;
  CHECK(of({8, 10, 17, 19, 20}, limited)[0] == (V{1, 3, 1, 1, 0}));
  // A range without any length has the one row that is valid then. If its end does not count, that is the last one before: at 12 the second quote of
  // 9, which has no value. A range that ends before it starts has none.
  for (const bool from : {false, true}) {
    CHECK(of({4, 12, 13}, {0, 0, from, true}) == (Rows{{0, 1, 1}, {{}, 120, 120}, {{}, 120, 120}, {{}, 120, 120}}));
    CHECK(of({4, 12, 13}, {0, 0, from, false}) == (Rows{{0, 1, 1}, {{}, {}, 120}, {{}, {}, 120}, {{}, {}, 120}}));
    CHECK(of({13}, {0, -1, from, true})[0] == V{0} && of({13}, {0, -1, from, false})[0] == V{0});
  }
  CHECK(of({13}, {0, {}})[0] == V{2} && of({20}, {0, {}})[0] == V{1});
  // Bounds between two times are compared and subtracted as they are, and not rounded first: half a unit before 9 the quote of 5 is valid. It is 3.5
  // old there, which is more than 3.25.
  const auto part = [](std::string_view number) { return FrameBound(LitDecimal(number)); };
  CHECK(of({9}, {part("-0.5"), part("-0.5")})[1] == V{50} && of({9}, {part("-0.5"), part("-0.25")})[1] == V{50} && of({9}, {part("-0.5"), part("-0.75")})[0] == V{0});
  TimeRange aged{part("-0.5"), 0, true, false};
  aged.valid_for = part("3.5");
  CHECK(of({9}, aged)[1] == V{50});
  aged.valid_for = part("3.25");
  CHECK(of({9}, aged)[0] == V{0});
  bool refused = false;
  aged.valid_for = part("0.1234567890123456789");
  try { of({9}, aged); } catch (const EngineError& e) { refused = e.code() == ErrorCode::NotImplemented; }
  CHECK(refused);
  const Rows ends{{1, 1}, {INT64_MIN, INT64_MAX}, {1, 2}};
  TimeRange first{0, 0}, before{-1, 0};
  first.valid_at_start = before.valid_at_start = true;
  CHECK(Aggregates({{1, 1}, {INT64_MIN, INT64_MAX}, {0, 0}}, ends, before)[1] == (V{1, 3}) && Aggregates({{1}, {INT64_MAX - 1}, {0}}, ends, first)[1] == V{1});
}

void ExtremeTimes() {
  const Rows right{{1, 1}, {INT64_MIN, INT64_MAX}, {1, 2}}, left{{1, 1}, {INT64_MIN, INT64_MAX}, {0, 0}};
  CHECK(Aggregates(left, right, {-1, 1})[1] == (V{1, 2}));
  CHECK(Aggregates(left, right, {1, {}})[0] == (V{1, 0}));
}

void AgreesWithAllPairs() {
  std::mt19937 random(11);
  const auto pick = [&](int64_t from, int64_t to) { return std::uniform_int_distribution<int64_t>(from, to)(random); };
  for (int round = 0; round < 180; ++round) {
    // Many rows of one to three series at once: the join takes those of a series in the order of their windows if that saves steps.
    const bool many = (round >= 80 && round < 100) || round >= 160;
    // From round 100 on an end can be a time of the left row: its value, or its time plus the value. So they come in any order, some are missing, and
    // some ranges end before they start.
    const int start_moment = round >= 100 ? int(pick(0, 2)) : 0, end_moment = round >= 100 ? int(pick(start_moment ? 0 : 1, 2)) : 0;
    const auto make = [&](size_t rows, int order) {
      std::vector<std::array<Cell, 3>> table(rows);
      for (auto& [sym, ts, v] : table) {
        sym = pick(0, many ? round % 3 : 4), ts = pick(-15, 15), v = pick(0, 6) ? Cell{pick(-9, 9)} : Cell{};
        if (order == 3 && !pick(0, 5)) (pick(0, 1) ? sym : ts) = {};
      }
      if (order == 1) std::ranges::stable_sort(table, {}, [](const auto& r) { return std::pair(r[0], r[1]); });
      if (order == 2) std::ranges::stable_sort(table, {}, [](const auto& r) { return r[1]; });
      Rows columns(3);
      for (const auto& row : table) for (size_t c = 0; c < 3; ++c) columns[c].push_back(row[c]);
      return columns;
    };
    const auto left = make(size_t(pick(1, 50)), round % 4), right = make(size_t(pick(1, 70)), round / 4 % 4);
    // All distances are in quarters of a unit. In some rounds a bound can lie between two times.
    const int64_t parts = round % 3 ? 4 : 1;
    const Cell after = pick(0, 4) ? Cell{pick(-32, 16) / parts * parts} : Cell{};
    const Cell until = pick(0, 4) ? Cell{(after.value_or(-32) + (pick(0, 2) ? pick(0, 40) : pick(-2, 2))) / parts * parts} : Cell{};
    const auto bound = [](int64_t quarters) {
      const auto hundredths = std::to_string(100 + std::abs(quarters) % 4 * 25).substr(1);
      return quarters % 4 ? FrameBound(LitDecimal((quarters < 0 ? "-" : "") + std::to_string(std::abs(quarters) / 4) + "." + hundredths)) : FrameBound(quarters / 4);
    };
    TimeRange range;
    if (after) range.start = bound(*after);
    if (until) range.end = bound(*until);
    const auto moment = [](int kind) { return kind == 1 ? Col("v") : Col("ts").Add(Col("v")); };
    if (start_moment) range.start = moment(start_moment);
    if (end_moment) range.end = moment(end_moment);
    const bool starts = start_moment || after, ends = end_moment || until;
    // Without any distance the time of the left rows says nothing.
    const bool timed = (!start_moment && after) || (!end_moment && until) || (!start_moment && !end_moment);
    range.include_start = pick(0, 1), range.include_end = pick(0, 1);
    range.valid_at_start = starts && pick(0, 1);
    const Cell age = range.valid_at_start && pick(0, 1) ? Cell{pick(0, 24) / parts * parts} : Cell{};
    if (age) range.valid_for = bound(*age);
    Rows expected(7), prepared(5), of_two(6), over_time(2);
    for (size_t i = 0; i < left[0].size(); ++i) {
      std::vector<std::pair<int64_t, size_t>> rows;
      std::optional<std::pair<int64_t, size_t>> valid;  // The last row up to the start.
      // The two ends, in quarters of a unit.
      const auto edge = [&](int kind, Cell distance) -> Cell {
        const auto ts = left[1][i], v = left[2][i];
        if (kind) return kind == 1 ? (v ? Cell{4 * *v} : v) : ts && v ? Cell{4 * (*ts + *v)} : Cell{};
        return ts && distance ? Cell{4 * *ts + *distance} : Cell{};
      };
      const auto from = edge(start_moment, after), to = edge(end_moment, until);
      const bool there = left[0][i] && (!timed || left[1][i]) && (!starts || from) && (!ends || to);
      for (size_t j = 0; there && j < right[0].size(); ++j) {
        if (!right[1][j] || left[0][i] != right[0][j]) continue;
        const auto time = 4 * *right[1][j];
        if (from && time <= *from && !(to && (range.include_end ? time > *to : time >= *to))) valid = std::max(valid.value_or(std::pair{*right[1][j], j}), std::pair{*right[1][j], j});
        if (from && (range.include_start ? time < *from : time <= *from)) continue;
        if (to && (range.include_end ? time > *to : time >= *to)) continue;
        rows.emplace_back(*right[1][j], j);
      }
      if (ends) {
        // Each row holds from its own time or the start until the next one or the end, in quarters of a unit.
        auto holding = rows;
        const bool any = from && to && *to >= *from;
        if (any && valid && std::ranges::find(rows, *valid) == rows.end()) holding.push_back(*valid);
        std::ranges::sort(holding);
        for (size_t c = 0; c < over_time.size(); ++c) {
          const auto value = [&](size_t k) {
            const auto cell = right[2][holding[k].second];
            return c && cell && *cell <= -5 ? Cell{} : cell;
          };
          int64_t total = 0, length = 0;
          const auto at = [&](size_t k) { return 4 * holding[k].first; };
          for (size_t k = 0; k < holding.size(); ++k) {
            const auto begin = std::max(at(k), from.value_or(at(k)));
            const auto end = std::min(k + 1 < holding.size() ? at(k + 1) : *to, age ? at(k) + *age : *to);
            if (value(k) && end > begin) total += *value(k) * (end - begin), length += end - begin;
          }
          const auto last = holding.size() - 1;
          std::optional<double> mean;
          if (length) mean = double(total) / double(length);
          else if (!holding.empty() && value(last) && (!age || at(last) + *age >= *to)) mean = double(*value(last));
          over_time[c].push_back(mean ? Cell{std::bit_cast<int64_t>(*mean + 0.0)} : Cell{});
        }
      }
      // It is not there yet if it lies before the start, or at a start that does not count.
      if (range.valid_at_start && valid && std::ranges::find(rows, *valid) == rows.end() && (!to || *to >= *from) && (!age || *from - 4 * valid->first <= *age)) rows.push_back(*valid);
      std::ranges::sort(rows);  // By time, and then in the order of the input.
      Cell sum, low, high;
      int64_t count = 0;
      std::vector<int64_t> values;
      for (const auto& [time, j] : rows) {
        const auto value = right[2][j];
        if (!value) continue;
        ++count;
        values.push_back(*value);
        sum = sum.value_or(0) + *value;
        low = std::min(low.value_or(*value), *value);
        high = std::max(high.value_or(*value), *value);
      }
      const V row{int64_t(rows.size()), sum, low, high, rows.empty() ? Cell{} : right[2][rows.front().second],
                  rows.empty() ? Cell{} : right[2][rows.back().second], count};
      for (size_t c = 0; c < row.size(); ++c) expected[c].push_back(row[c]);
      const std::set<int64_t> kinds(values.begin(), values.end());
      prepared[0].push_back(int64_t(kinds.size()));
      prepared[1].push_back(kinds.empty() ? Cell{} : Cell{std::accumulate(kinds.begin(), kinds.end(), int64_t{0})});
      prepared[2].push_back(values.empty() ? Cell{} : Cell{values.front()});
      prepared[3].push_back(values.empty() ? Cell{} : Cell{values.back()});
      std::array<std::pair<Cell, int64_t>, 5> chosen;  // Each result with what it is compared by.
      for (const auto& [time, j] : rows) {
        if (!right[2][j]) continue;
        const auto value = *right[2][j];
        const auto choose = [&](size_t c, int64_t result, int64_t by, bool largest) {
          auto& [best, best_by] = chosen[c];
          if (!best || (largest ? by > best_by : by < best_by)) best = result, best_by = by;
        };
        choose(0, value, time, true), choose(1, time, value, true), choose(2, time, value, false);
        choose(3, value, value * value, true), choose(4, value + time, value * value, false);
      }
      for (size_t c = 0; c < chosen.size(); ++c) of_two[c].push_back(chosen[c].first);
      of_two[5].push_back(high);
      std::ranges::sort(values);
      prepared[4].push_back(values.empty() ? Cell{} : Cell{values[(values.size() - 1) / 2]});
    }
    const auto batch = [&] { return many ? size_t{50} : size_t(pick(1, 7)); };
    const SmallSteps steps(many ? 50 : size_t(pick(1, 9)), size_t(pick(1, 9)), unsigned(pick(0, 3)));
    const std::string left_time = timed || pick(0, 1) ? "ts" : "";
    CHECK(Aggregates(left, right, range, batch(), size_t(pick(1, 4)), Everything(), left_time) == expected);
    CHECK(Aggregates(left, right, range, batch(), size_t(pick(1, 4)), Prepared(), left_time) == prepared);
    CHECK(Aggregates(left, right, range, batch(), size_t(pick(1, 4)), OfTwo(), left_time) == of_two);
    if (ends) CHECK(Aggregates(left, right, range, batch(), size_t(pick(1, 4)), OverTime(), left_time) == over_time);
  }
}

// The windows of a series are put in order if their rows come in any order, alone or in turn with those of other series. Rows
// in the order of time stay as they are, and so do windows that are so short that the order is no gain. It is one for a count of different
// values, which then need not look at the rows between the windows. A count of rows needs no order. It does not matter how long the series is
// beside the part with the windows.
void OrdersWindows() {
  constexpr int64_t kLeft = 60;
  std::atomic<size_t> ordered{0};
  const SmallSteps steps(kLeft, 300, 3);
  detail::series_step_rows.ordered = &ordered;
  for (const auto [series, length, rows] : {std::array<int64_t, 3>{1, 100, 300}, {2, 100, 300}, {3, 100, 300}, {1, 100, 6000}, {3, 100, 6000}, {1, 2, 300}, {1, 2, 6000}})
    for (const bool by_time : {false, true}) {
      Rows left(3), right(3), expected(2);
      for (int64_t i = 0; i < rows; ++i) right[0].push_back(i % series), right[1].push_back(i), right[2].push_back(i);
      for (int64_t i = 0; i < kLeft; ++i) {
        const auto sym = i % series, ts = by_time ? 5 * i : 5 * (i * 37 % kLeft);
        left[0].push_back(sym), left[1].push_back(ts), left[2].push_back(i);
        int64_t count = 0, sum = 0;
        for (auto at = std::max<int64_t>(0, ts - length); at <= ts; ++at)
          if (at % series == sym) ++count, sum += at;
        expected[0].push_back(count), expected[1].push_back(count ? Cell{sum} : Cell{});
      }
      ordered = 0;
      const std::vector<Expr> aggregates{CountRows().Alias("n"), Col("v").Sum().Alias("sum")};
      CHECK(Aggregates(left, right, {-length, 0}, size_t(rows), 1, aggregates) == expected);
      CHECK(ordered == (by_time || length == 2 ? 0 : size_t(series)));
      ordered = 0;
      CHECK(Aggregates(left, right, {-length, 0}, size_t(rows), 1, {CountRows().Alias("n")}) == Rows{expected[0]});
      CHECK(ordered == 0);
      CHECK(Aggregates(left, right, {-length, 0}, size_t(rows), 1, {CountRows().Alias("n"), Col("v").CountDistinct().Alias("different")}) == (Rows{expected[0], expected[0]}));
      CHECK(ordered == (by_time ? 0 : size_t(series)));
    }
}

// An end that is a column of the left rows needs nothing else of them: not their time, and none of the columns that the program leaves out.
void EndsThatAreColumns() {
  const Rows left{{1, 1}, {{}, 100}, {5, {}}}, right{{1, 1, 1}, {4, 5, 6}, {1, 2, 3}};
  const std::vector<Expr> count{CountRows().Alias("n")};
  CHECK(Aggregates(left, right, {Col("v"), {}}, 2, 1, count) == (Rows{{2, 0}}) && Aggregates(left, right, {{}, Col("v")}, 2, 1, count) == (Rows{{2, 0}}));
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  const auto alone = Source(session, left, 2).WindowJoin(Source(session, right, 2), {}, {}, "", "ts", count, {Col("v"), Col("v").Add(Lit(int64_t{1}))}).Select({Col("n")}).Collect();
  CHECK(Values(alone, 0) == (V{2, 0}));
}

// Two ends that move apart make windows of any length, one inside of the other. A function adds the rows of each window and takes them away again, or goes
// through them twice, and no more. A row that comes several times with the same ends costs nothing after the first time.
void StepsOfWindows() {
  struct Counter {
    std::atomic<uint64_t> rows{0};
    Counter() { detail::window_rows_moved = &rows; }
    ~Counter() { detail::window_rows_moved = nullptr; }
  } moved;
  constexpr int64_t kLeft = 90, kRight = 600;
  Rows right(3);
  for (int64_t i = 0; i < kRight; ++i) right[0].push_back(1), right[1].push_back(i), right[2].push_back(i * 7 % 50);
  const auto v = Col("v");
  const std::vector<Expr> functions{v.Sum(), v.Max(), v.CountDistinct(), v.QuantileDisc(0.5), v.ArgMax(Col("ts")), v.TimeMean()};
  // They come in no order. Every third window is a short one within a long one.
  const auto windows = [&](int64_t times) {
    Rows left(3);
    for (int64_t i = 0; i < times * kLeft; ++i) {
      const auto w = i * 37 % kLeft;
      left[0].push_back(1), left[1].push_back(3 * w), left[2].push_back(w % 3 ? kRight - 1 - 2 * w : 3 * w + 2);
    }
    return left;
  };
  const auto once = windows(1);
  uint64_t own = 0;
  for (size_t i = 0; i < size_t(kLeft); ++i) own += uint64_t(*once[2][i] - *once[1][i] + 1);
  for (const auto& function : functions) {
    const auto steps = [&](const Rows& left) {
      moved.rows = 0;
      (void)Aggregates(left, right, {Col("ts"), v}, left[0].size(), 1, {function.Alias("x")});
      return moved.rows.load();
    };
    const auto single = steps(once);
    CHECK(single > 0 && single <= 2 * own);
    CHECK(steps(windows(3)) == single);
  }
}

// One value can put several aggregates together, also with the row's own columns. Each aggregate is added once.
void ComposedValues() {
  Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
  const Rows left{{1, 1, 2, 3}, {10, 13, 10, 10}, {100, 200, 300, 400}}, right{{1, 1, 1, 2}, {8, 10, 12, 9}, {3, 5, 9, 4}};
  const auto v = Col("v");
  const auto joined = Source(session, left, 2).WindowJoin(Source(session, right, 2), {"sym"}, {"sym"}, "ts", "ts",
      {v.LastValue().Subtract(v.FirstValue()).Alias("move"), Col("v").Subtract(v.Sum()).Add(Col("sym")).Alias("own"),
       v.Sum().Multiply(CountRows()).Alias("product"), v.Sum().Alias("sum")}, {-3, 0});
  const auto result = joined.Collect();
  CHECK(Values(result, 2) == left[2]);  // The left rows keep their own `v`.
  CHECK(Values(result, 3) == (V{2, 4, 0, {}}) && Values(result, 4) == (V{93, 187, 298, {}}));
  CHECK(Values(result, 5) == (V{16, 28, 4, {}}) && Values(result, 6) == (V{8, 14, 4, {}}));
}

// Each function reads a column of its own below the join. They must stay together when some are not needed.
void PrunedFunctions() {
  Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
  const Rows left{{1, 2}, {10, 10}, {5, 6}}, right{{1, 1, 2}, {9, 10, 10}, {3, 4, 8}};
  const auto joined = [&] {
    return Source(session, left, 1).WindowJoin(Source(session, right, 2), {"sym"}, {"sym"}, "ts", "ts",
        {Col("v").Sum().Alias("a"), CountRows().Alias("b"), Col("v").Multiply(Lit(int64_t{10})).Max().Alias("c"),
         Col("v").Min().Alias("d")}, {-5, 0});
  };
  const auto some = joined().Select({Col("d"), Col("c")}).Collect({.max_contexts = 2});
  CHECK(Values(some, 0) == (V{3, 8}) && Values(some, 1) == (V{40, 80}));
  CHECK(Values(joined().Select({Col("b")}).Collect({.max_contexts = 2})) == (V{2, 1}));
  CHECK(Values(joined().Select({Col("v")}).Collect({.max_contexts = 2})) == (V{5, 6}));
  CHECK(Values(joined().Filter(Col("c").Greater(Lit(int64_t{50}))).Select({Col("v")}).Collect({.max_contexts = 2})) == (V{6}));

  // Some read a second column, and two of them the same one.
  const Rows trades{{1, 1, 1, 2}, {8, 9, 10, 10}, {5, 7, 4, 8}};
  const auto v = Col("v"), ts = Col("ts");
  const auto of_two = [&](std::vector<Expr> columns) {
    const auto result = Source(session, left, 1).WindowJoin(Source(session, trades, 2), {"sym"}, {"sym"}, "ts", "ts",
        {v.ArgMax(ts).Alias("a"), v.Sum().Alias("b"), ts.ArgMin(v.Multiply(Lit(int64_t{-1}))).Alias("c"), ts.ArgMin(v).Alias("d"), v.ArgMin(ts).Alias("e")}, {-5, 0})
        .Select(columns).Collect({.max_contexts = 2});
    Rows values;
    for (size_t c = 0; c < columns.size(); ++c) values.push_back(Values(result, c));
    return values;
  };
  CHECK(of_two({Col("a"), Col("b"), Col("c"), Col("d"), Col("e")}) == (Rows{{4, 8}, {16, 8}, {9, 10}, {10, 10}, {5, 8}}));
  CHECK(of_two({Col("e"), Col("c")}) == (Rows{{5, 8}, {9, 10}}) && of_two({Col("d")}) == (Rows{{10, 10}}));
  CHECK(of_two({Col("c"), Col("b")}) == (Rows{{9, 10}, {16, 8}}) && of_two({Col("b")}) == (Rows{{16, 8}}));
}

// A distinct count looks at right rows before the first range. It must not look at a whole series for each
// left row: these are in the order of time, so each one has another series than the one before it.
void PreparesFewRows() {
  struct Counter {
    std::atomic<uint64_t> rows{0};
    Counter() { detail::window_rows_prepared = &rows; }
    ~Counter() { detail::window_rows_prepared = nullptr; }
  };
  // Three series of 40 rows, and 24 left rows whose ranges have two rows each.
  Rows right(3), left(3);
  for (int64_t i = 0; i < 120; ++i) right[0].push_back(i % 3), right[1].push_back(i / 3), right[2].push_back(i);
  for (int64_t i = 0; i < 24; ++i) left[0].push_back(i % 3), left[1].push_back(i + 5), left[2].push_back(i);
  const auto prepared = [&](size_t batch_rows) {
    const Counter counter;
    CHECK(Aggregates(left, right, {-1, 0}, batch_rows, 1, {Col("v").CountDistinct().Alias("kinds")})[0] == V(24, 2));
    return counter.rows.load() / 24;
  };
  // For each left row at most a few rows and not all 40, whether they come one by one or all at once.
  CHECK(prepared(1) == 2);
  CHECK(prepared(5) <= 6);
  CHECK(prepared(24) <= 6);
  std::ranges::fill(left[0], 0);  // One series from its start to its end.
  CHECK(prepared(5) <= 6);

  // Long series, and windows that lie far apart. Nobody looks at the rows between them, also if the left rows come in another order than that of time.
  right = Rows(3);
  for (int64_t i = 0; i < 6000; ++i) right[0].push_back(i % 3), right[1].push_back(i / 3), right[2].push_back(i);
  for (const int64_t series : {1, 3})
    for (const bool mixed : {false, true}) {
      for (int64_t i = 0; i < 24; ++i) left[0][i] = i % series, left[1][i] = 80 * (mixed ? i * 7 % 24 : i) + 5;
      CHECK(prepared(24) == 2);
      CHECK(prepared(5) <= 6);  // To put so few in order is no gain.
    }
  // But two windows with common rows are looked at together.
  for (int64_t i = 0; i < 24; ++i) left[0][i] = 0, left[1][i] = 80 * (i / 2) + 5 + i % 2;
  CHECK(prepared(24) < 2);
}

// The planner runs a repeated input once and builds the join again on its result.
void SharedInput() {
  Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
  const auto rows = Source(session, {{1, 2, 1}, {10, 20, 30}, {5, 6, 7}}, 2).Filter(Col("v").Greater(Lit(int64_t{0})));
  const auto sums = rows.GroupBy({Col("ts").Alias("at")}, {Col("v").Sum().Alias("s")});
  const auto left = rows.Join(sums, {"ts"}, {"at"}, JoinType::Left);
  const auto right = Source(session, {{1, 1, 2}, {9, 10, 20}, {3, 4, 8}}, 2);
  const auto joined = left.WindowJoin(right, {"sym"}, {"sym"}, "ts", "ts", {CountRows().Alias("n"), Col("v").Sum().Alias("sum")}, {-5, 0});
  const auto result = joined.Select({Col("ts"), Col("s"), Col("n"), Col("sum")}).Sort({{"ts"}}).Collect({.max_contexts = 2});
  CHECK(Values(result, 1) == (V{5, 6, 7}) && Values(result, 2) == (V{2, 1, 0}) && Values(result, 3) == (V{7, 8, {}}));
}

// The right rows are not in order, so the join makes a copy that is. The sort can only begin to give rows when
// the join has ended, and it has many more to give when the first one is here.
void FinishedJoinHoldsNoRows() {
  struct OneRowEach {
    OneRowEach() { detail::sort_step_rows.output = 1; }
    ~OneRowEach() { detail::sort_step_rows = {}; }
  } one_row_each;
  const auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  constexpr int64_t kLeft = 500, kRight = 20'000;
  Rows left(3), right(3);
  for (int64_t i = 0; i < kLeft; ++i) left[0].push_back(i % 5), left[1].push_back(-i), left[2].push_back(i);
  for (int64_t i = 0; i < kRight; ++i) right[0].push_back(i % 5), right[1].push_back(-i), right[2].push_back(i);
  auto stream = Source(session, left, kLeft)
      .WindowJoin(Source(session, right, kRight), {"sym"}, {"sym"}, "ts", "ts", {Col("v").Min().Alias("low")}, {-10, 0})
      .Select({Col("v"), Col("low")}).Sort({{"v"}}).Stream();
  const auto first = stream.Next();
  CHECK(first && Values(Table::FromBatches(first->schema(), {*first}), 1) == V{0});
  CHECK(runtime->stats().working_live_bytes < kRight * sizeof(int64_t));
  size_t rows = first->num_rows();
  while (const auto next = stream.Next()) rows += next->num_rows();
  CHECK(rows == kLeft);
}

// A distance can lie between two values of the time's unit, or be longer than any distance between two times.
void DistancesOfOtherUnits() {
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  const auto counted = [&](Type type, const V& left, const V& right, TimeRange range) {
    const Schema schema{{{"t", type, true, {}}}, {}};
    const auto side = [&](const V& times) { return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {times})})); };
    const auto result = side(left).WindowJoin(side(right), {}, {}, "t", "t", {CountRows().Alias("n"), Col("t").Min().Alias("low"), Col("t").Max().Alias("high")}, std::move(range)).Collect();
    return Rows{Values(result, 1), Values(result, 2), Values(result, 3)};
  };
  const V seconds{8, 9, 10, 11, 12};
  const auto around = [&](FrameBound start, FrameBound end, bool from, bool to) { return counted(Type::Timestamp(TimeUnit::Second), {10}, seconds, {std::move(start), std::move(end), from, to}); };
  // Half a second lies between two rows, so it does not matter whether it counts.
  for (const bool counts : {false, true}) {
    CHECK(around(0, {500, "millisecond"}, true, counts) == (Rows{{1}, {10}, {10}}));
    CHECK(around({-1500, "millisecond"}, 0, counts, false) == (Rows{{1}, {9}, {9}}) && around({-1500, "millisecond"}, 0, counts, true) == (Rows{{2}, {9}, {10}}));
    CHECK(around({-500, "millisecond"}, {1500, "millisecond"}, counts, counts) == (Rows{{2}, {10}, {11}}));
  }
  CHECK(around(0, {1, "second"}, true, false) == (Rows{{1}, {10}, {10}}) && around({-1, "second"}, {1, "second"}, false, false) == (Rows{{1}, {10}, {10}}));
  CHECK(around({-1, "second"}, {1, "second"}, true, true) == (Rows{{3}, {9}, {11}}));
  // No row can stand exactly at a start between two units, so the one before it is valid there. Its age counts from the start.
  const auto valid = [&](FrameBound start, FrameBound valid_for) {
    TimeRange range{std::move(start), 0};
    range.valid_at_start = true, range.valid_for = std::move(valid_for);
    return counted(Type::Timestamp(TimeUnit::Second), {10}, seconds, std::move(range));
  };
  CHECK(valid({-1500, "millisecond"}, {}) == (Rows{{3}, {8}, {10}}) && valid({-1, "second"}, {}) == (Rows{{2}, {9}, {10}}));
  CHECK(valid({-1500, "millisecond"}, {1, "second"}) == (Rows{{3}, {8}, {10}}) && valid({-1500, "millisecond"}, {400, "millisecond"}) == (Rows{{2}, {9}, {10}}));
  for (const auto& [from, to, n] : std::vector<std::tuple<bool, bool, int64_t>>{{true, true, 2}, {true, false, 1}, {false, true, 1}, {false, false, 0}})
    CHECK(counted(Type::Date32, {20001}, {20000, 20001, 20002}, {{-1, "day"}, 0, from, to})[0] == V{n});
  // The first and the last nanosecond of a timestamp lie 18,446,744,073.7 seconds apart.
  const V ends{INT64_MIN, INT64_MAX};
  const auto apart = [&](FrameBound start, FrameBound end) { return counted(Type::Timestamp(TimeUnit::Nano), ends, ends, {std::move(start), std::move(end)})[0]; };
  CHECK(apart({18'446'744'073, "second"}, {}) == (V{1, 0}) && apart({18'446'744'074, "second"}, {}) == (V{0, 0}));
  CHECK(apart({300'000, "day"}, {}) == (V{0, 0}) && apart({}, {-18'446'744'074, "second"}) == (V{0, 0}) && apart({}, {-18'446'744'073, "second"}) == (V{0, 1}));
  std::optional<ErrorCode> code;
  try { (void)around({-1, "month"}, 0, true, true); }
  catch (const EngineError& error) { code = error.code(); }
  CHECK(code == ErrorCode::Invalid);
}

// The join has columns of its own for the keys and the values, whose names can also be those of the user.
void ColumnsMayHaveAnyName() {
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  Schema schema;
  for (const auto* name : {"key0", "key0_right", "key1", "value0", "value0_right", "value0_right_"}) schema.fields.push_back({name, Type::Int64, true, {}});
  const auto left = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, Rows(6, V{1}))}));
  const auto result = left.WindowJoin(Source(session, {{1}, {1}, {5}}, 1), {"key0"}, {"sym"}, "key1", "ts", {Col("v").Sum().Alias("volume")}, {0, 0}).Collect();
  CHECK(result.schema().fields.size() == 7 && Values(result, 6) == V{5});
  for (size_t c = 0; c < 6; ++c) CHECK(result.schema().fields[c].name == schema.fields[c].name && Values(result, c) == V{1});
  // The aggregates and what they read have names among the columns of the right input.
  const Schema taken{{{"aggregate0", Type::Int64, true, {}}, {"input of aggregate0", Type::Int64, true, {}}, {"input of aggregate0_", Type::Int64, true, {}}}, {}};
  const auto right = session.FromTable(Table::FromBatches(taken, {FixtureBatch(taken, {{1, 1}, {1, 1}, {5, 6}})}));
  const auto same = Source(session, {{1}, {1}, {9}}, 1).WindowJoin(right, {"sym"}, {"aggregate0"}, "ts", "input of aggregate0",
      {Col("input of aggregate0_").Multiply(Col("aggregate0")).Sum().Alias("sum"), Col("aggregate0").Count().Alias("count")}, {0, 0}).Collect();
  CHECK(Values(same, 3) == V{11} && Values(same, 4) == V{2});
}

void Rejects() {
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  const Rows rows{{1}, {1}, {1}};
  const auto code = [&](std::vector<Expr> aggregates, TimeRange range) -> std::optional<ErrorCode> {
    try {
      (void)Source(session, rows, 1).WindowJoin(Source(session, rows, 1), {"sym"}, {"sym"}, "ts", "ts", aggregates, range);
    } catch (const EngineError& error) { return error.code(); }
    return {};
  };
  CHECK(code({Col("v").Sum().Alias("x")}, {-1, 0}) == std::nullopt);
  CHECK(code({}, {-1, 0}) == ErrorCode::Invalid);
  CHECK(code({Col("v").Sum()}, {-1, 0}) == ErrorCode::Invalid);
  CHECK(code({Col("v").Sum().Alias("sym")}, {-1, 0}) == ErrorCode::Invalid);
  CHECK(code({Col("v").AnyValue().Alias("x"), Col("v").NthValue(2).Alias("y")}, {-1, 0}) == std::nullopt);
  for (const auto& other : {Col("v").Lag(), RowNumber(), Rank(), Col("v").EwmMean(0.5), Col("v").Add(Col("v")), Col("v")})
    CHECK(code({other.Alias("x")}, {-1, 0}) == ErrorCode::Invalid);
  CHECK(code({Col("v").ArgMin(Col("ts")).Alias("x"), Col("v").Corr(Col("ts")).Alias("y")}, {-1, 0}) == std::nullopt);
  CHECK(code({Col("v").ArgMin(Col("nope")).Alias("x")}, {-1, 0}) == ErrorCode::Invalid);
  CHECK(code({Col("v").ListAgg().Alias("x")}, {-1, 0}) == ErrorCode::NotImplemented);
  CHECK(code({Col("v").Sum().Alias("x")}, {{-1, "second"}, 0}) == ErrorCode::Type);
  TimeRange without_start{{}, 0}, negative{-1, 0};
  without_start.valid_at_start = negative.valid_at_start = true, negative.valid_for = -1;
  // An end that is a time of the left row has the type of the time on the right, and is one of its columns. Without the time of the row there is no distance.
  CHECK(code({CountRows().Alias("n")}, {Col("v"), Col("ts")}) == std::nullopt && code({CountRows().Alias("n")}, {Col("nope"), 0}) == ErrorCode::Invalid);
  CHECK(code({CountRows().Alias("n")}, {0, Col("v").Cast(Type::Float64)}) == ErrorCode::Type && code({CountRows().Alias("n")}, {Col("nope").Add(Col("v")), 0}) == ErrorCode::Invalid);
  const auto untimed = [&](TimeRange range) {
    try { (void)Aggregates(rows, rows, std::move(range), 1, 1, {CountRows().Alias("n")}, ""); } catch (const EngineError& error) { return error.code() == ErrorCode::Invalid; }
    return false;
  };
  CHECK(!untimed({Col("v"), {}}) && !untimed({{}, Col("v")}) && !untimed({Col("v"), Col("ts")}) && untimed({Col("v"), 0}) && untimed({-1, Col("v")}) && untimed({{}, {}}));
  CHECK(code({CountRows().Alias("n")}, without_start) == ErrorCode::Invalid && code({CountRows().Alias("n")}, negative) == ErrorCode::Invalid);
}
}  // namespace

int main() {
  AroundEvents();
  ValidAtStart();
  ExtremeTimes();
  AgreesWithAllPairs();
  OrdersWindows();
  EndsThatAreColumns();
  StepsOfWindows();
  ComposedValues();
  PrunedFunctions();
  PreparesFewRows();
  SharedInput();
  FinishedJoinHoldsNoRows();
  DistancesOfOtherUnits();
  ColumnsMayHaveAnyName();
  Rejects();
}
