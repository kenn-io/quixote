// SPDX-License-Identifier: MIT
#include <algorithm>
#include <filesystem>
#include <random>
#include <stdexcept>
#include <string>
#include "array_fixture.h"
#include "batches_source.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "sort.h"
#include "test_platform.h"
#include "timeseries/series_probe.h"

using namespace quixote;

namespace {
using Rows = std::vector<std::vector<Cell>>;

// Splits small inputs into many tasks for the queries that this thread starts.
struct SmallSteps {
  SmallSteps(size_t probe, size_t build, size_t hints = 65536) {
    detail::series_step_rows = {probe, build, hints};
    // So some of the left sides are few rows, and others are more than that.
    if (probe % 3) detail::FewRows().rows = 2 * probe;
  }
  ~SmallSteps() {
    detail::series_step_rows = {};
    detail::FewRows().rows = few;
  }
  const uint64_t few = detail::FewRows().rows;
};

Schema Series(bool nullable = true) {
  return {{{"sym", Type::Int64, nullable, {}}, {"ts", Type::Int64, nullable, {}}, {"v", Type::Int64, nullable, {}}}, {}};
}
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-asof-join");
};
// The columns as a source with batches of at most `size` rows.
Query Source(Session& session, const Schema& schema, const Rows& columns, size_t size) {
  std::vector<Batch> batches;
  for (size_t begin = 0; begin < columns[0].size(); begin += size) {
    // A source may hand over batches without rows.
    if (begin % 2) batches.push_back(FixtureBatch(schema, Rows(columns.size())));
    Rows part;
    for (const auto& column : columns)
      part.emplace_back(column.begin() + begin, column.begin() + std::min(column.size(), begin + size));
    batches.push_back(FixtureBatch(schema, part, begin % 3));
  }
  return session.FromSource(std::make_shared<BatchesSource>(Table::FromBatches(schema, std::move(batches))));
}
std::vector<Cell> Matches(const Rows& left, const Rows& right, AsofOptions options, size_t batch_rows = 2,
                          size_t contexts = 4) {
  static const Directory directory;
  static const auto runtime = MakeTestRuntime({4, 1, 64 << 20, directory.path});
  Session session(runtime, 32 << 20);
  std::vector<Cell> matches;
  // With an index, and by sorting.
  for (const bool spill : {false, true}) {
    const auto before = std::pair(detail::series_step_rows, detail::sort_step_rows);
    detail::series_step_rows.spill = spill;
    if (spill) detail::sort_step_rows = {.order = 7, .output = detail::series_step_rows.probe};
    auto result = Source(session, Series(), left, batch_rows)
        .AsofJoin(Source(session, Series(), right, batch_rows), {"sym"}, {"sym"}, "ts", "ts", options)
        .Collect({.max_contexts = contexts});
    std::tie(detail::series_step_rows, detail::sort_step_rows) = before;
    // The left rows come back unchanged and in their order.
    for (size_t c = 0; c < left.size(); ++c) CHECK(Values(result, c) == left[c]);
    auto found = Values(result, 5);
    CHECK(!spill || found == matches);
    matches = std::move(found);
  }
  return matches;
}

void PicksOneRow() {
  // Series 1 has two rows at 20, series 2 starts late, and series 3 is missing on the right.
  const Rows quotes{{1, 1, 1, 1, 2}, {10, 20, 20, 30, 25}, {100, 101, 102, 103, 200}};
  const Rows trades{{1, 1, 1, 1, 1, 2, 2, 3}, {9, 10, 20, 29, 99, 24, 25, 20}, {0, 1, 2, 3, 4, 5, 6, 7}};
  using V = std::vector<Cell>;
  CHECK(Matches(trades, quotes, {}) == (V{{}, 100, 102, 102, 103, {}, 200, {}}));
  CHECK(Matches(trades, quotes, {.strict = true}) == (V{{}, {}, 100, 102, 103, {}, {}, {}}));
  CHECK(Matches(trades, quotes, {.forward = true}) == (V{100, 100, 101, 103, {}, 200, 200, {}}));
  CHECK(Matches(trades, quotes, {.forward = true, .strict = true}) == (V{100, 101, 103, 103, {}, 200, {}, {}}));
  // A row at exactly the greatest distance still counts.
  CHECK(Matches(trades, quotes, {.within = 9}) == (V{{}, 100, 102, 102, {}, {}, 200, {}}));
  CHECK(Matches(trades, quotes, {.within = 8}) == (V{{}, 100, 102, {}, {}, {}, 200, {}}));
  CHECK(Matches(trades, quotes, {.within = 0}) == (V{{}, 100, 102, {}, {}, {}, 200, {}}));
  CHECK(Matches(trades, quotes, {.forward = true, .within = 1}) == (V{100, 100, 101, 103, {}, 200, 200, {}}));
}

// One and a half units reach one unit.
void DistancesFinerThanTheUnit() {
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  for (const auto& [type, within] : {std::pair{Type::Timestamp(TimeUnit::Second, "UTC"), FrameBound{1500, "millisecond"}}, {Type::Timestamp(TimeUnit::Milli), FrameBound{1500, "microsecond"}}, {Type::TimestampUs(), FrameBound{1500, "nanosecond"}}, {Type::Date32, FrameBound{36, "hour"}}}) {
    const Schema schema{{{"ts", type, true, {}}, {"v", Type::Int64, true, {}}}, {}};
    const auto rows = [&](const std::vector<Cell>& times) { return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {times, times})})); };
    for (const bool forward : {false, true})
      CHECK(Values(rows({10, 11, 12, 13}).AsofJoin(rows({11}), {}, {}, "ts", "ts", {.forward = forward, .within = within}).Collect(), 3) == (forward ? std::vector<Cell>{11, 11, {}, {}} : std::vector<Cell>{{}, 11, 11, {}}));
  }
}

void NullsMatchNothing() {
  // The null time and the null key on the right must hide neither the row before nor the one after them.
  const Rows quotes{{1, 1, {}, 1, 1}, {10, {}, 11, 12, 13}, {100, 101, 102, {}, 104}};
  const Rows trades{{1, {}, 1, 1, 1}, {11, 11, {}, 12, 13}, {0, 1, 2, 3, 4}};
  CHECK(Matches(trades, quotes, {}) == (std::vector<Cell>{100, {}, {}, {}, 104}));
}

void ExtremeTimes() {
  constexpr auto low = INT64_MIN, high = INT64_MAX;
  const Rows quotes{{1, 1}, {low, high}, {1, 2}};
  const Rows trades{{1, 1, 1}, {low, high - 1, high}, {0, 0, 0}};
  CHECK(Matches(trades, quotes, {}) == (std::vector<Cell>{1, 1, 2}));
  CHECK(Matches(trades, quotes, {.strict = true}) == (std::vector<Cell>{{}, 1, 1}));
  CHECK(Matches(trades, quotes, {.within = high}) == (std::vector<Cell>{1, {}, 2}));
}

void NoKeysAndEmptyInputs() {
  Session session(MakeTestRuntime({2, 1, 64 << 20}), 32 << 20);
  const Rows quotes{{7, 8}, {10, 20}, {100, 101}}, trades{{1, 2, 3}, {5, 15, 25}, {0, 0, 0}}, empty{{}, {}, {}};
  const auto run = [&](const Rows& left, const Rows& right) {
    return Values(Source(session, Series(), left, 2)
                      .AsofJoin(Source(session, Series(), right, 2), {}, {}, "ts", "ts").Collect(), 5);
  };
  CHECK(run(trades, quotes) == (std::vector<Cell>{{}, 100, 101}));
  CHECK(run(trades, empty) == (std::vector<Cell>{{}, {}, {}}));
  CHECK(run(empty, quotes).empty());
}

// The same answers however the rows arrive: each series in one piece, by time with the series mixed,
// shuffled, and with nulls. The expected row comes from a look at all pairs.
void AgreesWithAllPairs() {
  std::mt19937 random(7);
  const auto pick = [&](int64_t from, int64_t to) { return std::uniform_int_distribution<int64_t>(from, to)(random); };
  enum Order { Pieces, ByTime, Shuffled, WithNulls };
  for (int round = 0; round < 60; ++round) {
    const auto make = [&](size_t rows, Order order) {
      std::vector<std::array<Cell, 2>> keys(rows);
      for (auto& [sym, ts] : keys) sym = pick(0, 5), ts = pick(-20, 20);
      if (order == Pieces) std::ranges::sort(keys);
      if (order == ByTime) std::ranges::stable_sort(keys, {}, [](const auto& k) { return k[1]; });
      if (order == WithNulls) for (auto& key : keys) if (pick(0, 4) == 0) key[size_t(pick(0, 1))] = {};
      Rows columns(3);
      for (size_t i = 0; i < rows; ++i) {
        columns[0].push_back(keys[i][0]);
        columns[1].push_back(keys[i][1]);
        columns[2].push_back(int64_t(i));
      }
      return columns;
    };
    const auto left = make(size_t(pick(1, 60)), Order(round % 4)), right = make(size_t(pick(1, 60)), Order(round / 4 % 4));
    AsofOptions options{.forward = pick(0, 1) == 1, .strict = pick(0, 1) == 1};
    const Cell within = pick(0, 1) ? Cell{pick(0, 6)} : Cell{};
    if (within) options.within = *within;
    std::vector<Cell> expected;
    for (size_t i = 0; i < left[0].size(); ++i) {
      Cell best, best_distance;
      for (size_t j = 0; j < right[0].size(); ++j) {
        if (!left[0][i] || !left[1][i] || !right[1][j] || left[0][i] != right[0][j]) continue;
        const auto distance = options.forward ? *right[1][j] - *left[1][i] : *left[1][i] - *right[1][j];
        if (distance < 0 || (distance == 0 && options.strict) || (within && distance > *within)) continue;
        // Later rows win ties when looking back, earlier ones when looking forward.
        if (!best_distance || distance < *best_distance || (distance == *best_distance && !options.forward))
          best = right[2][j], best_distance = distance;
      }
      expected.push_back(best);
    }
    const SmallSteps steps(size_t(pick(1, 9)), size_t(pick(1, 9)), size_t(pick(0, 1) * 100));
    CHECK(Matches(left, right, options, size_t(pick(1, 7)), size_t(pick(1, 4))) == expected);
  }
}

// A stage above the join sees only the columns that it needs, and still the right rows.
void PrunedColumnsAndLimit() {
  Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
  Rows trades(3), quotes(3);
  for (int64_t i = 0; i < 100; ++i) {
    trades[0].push_back(i % 2), trades[1].push_back(i), trades[2].push_back(i * 10);
    quotes[0].push_back(i % 2), quotes[1].push_back(i * 2), quotes[2].push_back(i);
  }
  const SmallSteps steps(3, 5);
  const auto joined = [&] {
    return Source(session, Series(), trades, 7)
        .AsofJoin(Source(session, Series(), quotes, 7), {"sym"}, {"sym"}, "ts", "ts");
  };
  // Row i has a match at the even times 2j <= i, where j is as odd or even as i.
  const auto some = joined().Select({Col("v_right"), Col("v")}).Limit(6).Collect({.max_contexts = 4});
  CHECK(Values(some, 0) == (std::vector<Cell>{0, {}, 0, 1, 2, 1}));
  CHECK(Values(some, 1) == (std::vector<Cell>{0, 10, 20, 30, 40, 50}));
  const auto total = joined().Select({CountRows().Alias("n"), Col("v_right").Count().Alias("m")}).Collect({.max_contexts = 4});
  CHECK(Values(total, 0) == (std::vector<Cell>{100}) && Values(total, 1) == (std::vector<Cell>{99}));
}

// A source may leave out rows that find no match in a hash join. Here each left row counts, and a right row
// counts by its time, so neither side may hear a range. This source leaves out all that it may.
Query Skipping(Session& session, const Rows& columns, std::vector<size_t>& heard) {
  return session.FromSource(Series(), [&heard, columns](const ScanRequest& request) {
    Rows kept(request.columns.size());
    for (size_t row = 0; row < columns[0].size(); ++row) {
      const auto outside = [&](const auto& f) {
        const auto& cell = columns[f.column][row];
        return !cell || (f.min && *cell < f.min->value.as_int64()) || (f.max && *cell > f.max->value.as_int64());
      };
      if (std::ranges::any_of(request.filters, outside)) continue;
      for (size_t c = 0; c < kept.size(); ++c) kept[c].push_back(columns[request.columns[c]][row]);
    }
    heard.push_back(request.filters.size());
    const auto schema = request.Project(Series());
    return std::make_shared<BatchesSource>(Table::FromBatches(schema, {FixtureBatch(schema, kept)}));
  }, {.allow_join_bounds = true});
}
void SourcesHearNoRange() {
  const Rows trades{{1, 1, 2, 9}, {10, 30, 30, 30}, {0, 1, 2, 3}};
  const Rows quotes{{1, 1, 2, 7}, {5, 20, 90, 1}, {100, 101, 200, 700}};
  using V = std::vector<Cell>;
  Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
  std::vector<size_t> left, right;
  const auto joined = Skipping(session, trades, left)
      .AsofJoin(Skipping(session, quotes, right), {"sym"}, {"sym"}, "ts", "ts");
  auto result = joined.Collect();
  CHECK(Values(result, 2) == (V{0, 1, 2, 3}) && Values(result, 5) == (V{100, 101, {}, {}}));
  CHECK(left == std::vector<size_t>{0} && right == std::vector<size_t>{0});
  // A hash join above it looks for the source of its key, and must stop at the as-of join.
  const auto keys = Source(session, Series(), {{2, 9}, {0, 0}, {0, 0}}, 2).Select({Col("sym").Alias("key")});
  result = joined.Join(keys, {"sym"}, {"key"}).Sort({{"v"}}).Collect();
  CHECK(Values(result, 2) == (V{2, 3}) && Values(result, 5) == (V{{}, {}}));
  CHECK(left == (std::vector<size_t>{0, 0}) && right == (std::vector<size_t>{0, 0}));
  // One below it on the left side tells its source a range as always.
  result = Skipping(session, trades, left)
      .Join(Source(session, Series(), {{2}, {0}, {0}}, 2), {"sym"}, {"sym"}, JoinType::LeftSemi)
      .AsofJoin(Skipping(session, quotes, right), {"sym"}, {"sym"}, "ts", "ts", {.forward = true}).Collect();
  CHECK(Values(result, 2) == (V{2}) && Values(result, 5) == (V{200}) && left.back() == 1 && right.back() == 0);
}

void ReaderStopsEarly() {
  Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
  Rows rows(3);
  for (int64_t i = 0; i < 500; ++i) rows[0].push_back(1), rows[1].push_back(i), rows[2].push_back(i);
  const SmallSteps steps(4, 16);
  auto stream = Source(session, Series(), rows, 10)
      .AsofJoin(Source(session, Series(), rows, 10), {"sym"}, {"sym"}, "ts", "ts").Stream({.max_contexts = 4});
  int64_t next = 0;
  while (next < 40) {
    const auto batch = stream.Next();
    CHECK(batch);
    for (const auto value : Values(Table::FromBatches(batch->schema(), {*batch}), 5)) CHECK(value == next++);
  }
  stream.Close();
}

// A source that fails while other threads build must end the query, and not hang or crash it.
void ErrorWhileCollecting() {
  class Failing final : public BatchSource {
   public:
    const Schema& schema() const override { return schema_; }
    std::optional<Batch> Next() override {
      if (++calls_ > 20) throw EngineError(ErrorCode::IO, "no more quotes");
      return FixtureBatch(schema_, {{1, 1}, {calls_, calls_}, {1, 2}});
    }
    void RequestCancel() noexcept override {}

   private:
    const Schema schema_ = Series();
    int64_t calls_ = 0;
  };
  const SmallSteps steps(2, 2);
  for (int round = 0; round < 20; ++round) {
    Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
    std::optional<ErrorCode> code;
    try {
      (void)Source(session, Series(), {{1, 1, 1}, {1, 2, 3}, {1, 2, 3}}, 1)
          .AsofJoin(session.FromSource(std::make_shared<Failing>()), {"sym"}, {"sym"}, "ts", "ts").Collect({.max_contexts = 4});
    } catch (const EngineError& error) { code = error.code(); }
    CHECK(code == ErrorCode::IO);
  }
}

void MemoryLimit() {
  Session session(MakeTestRuntime({4, 1, 64 << 20}), 32 << 20);
  Rows quotes(3);
  for (int64_t i = 0; i < 20000; ++i) quotes[0].push_back(i % 7), quotes[1].push_back(-i), quotes[2].push_back(i);
  const Rows trades{{1, 2}, {0, -5}, {0, 0}};
  // Any limit either suffices for the right answer or gives an error.
  size_t failed = 0;
  for (uint64_t kib = 64; kib <= 8192; kib *= 2) {
    try {
      const auto result = Source(session, Series(), trades, 1)
          .AsofJoin(Source(session, Series(), quotes, 4096), {"sym"}, {"sym"}, "ts", "ts")
          .Collect({.memory_limit = kib << 10, .max_contexts = 4});
      CHECK(Values(result, 5) == (std::vector<Cell>{1, 9}));
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      ++failed;
    }
  }
  CHECK(failed > 0 && failed < 8);
}

// The left rows have a number that grows. Some keys are missing on the right, and some keys and times are NULL.
struct Tables {
  explicit Tables(const std::shared_ptr<Runtime>& runtime, size_t rows, size_t text) : session(runtime, 256 << 20) {
    const auto n = std::to_string(rows), half = std::to_string(rows / 2);
    left.emplace(session.Sql("SELECT i AS n, CASE WHEN i % 97 > 0 THEN 'key ' || i * 7919 % 40 END AS sym, i * 31 % 50 AS k, CASE WHEN i % 89 > 0 THEN i * 104729 % " + n +
                             " END AS ts, 'left ' || i AS a FROM generate_series(0, " + n + " - 1) AS g(i)").Collect());
    right.emplace(session.Sql("SELECT 'key ' || i * 13 % 37 AS sym, i * 17 % 50 AS k, i * 7919 % " + n + " AS ts, i AS m, repeat('r', " + std::to_string(text) +
                              " + i % 100) || i AS b FROM generate_series(0, " + half + " - 1) AS g(i)").Collect());
  }
  Query Join(std::vector<std::string> by, AsofOptions options) const {
    // Computed texts count toward the limit, as those from a file do.
    const auto quotes = session.FromTable(*right).Select({Col("sym"), Col("k"), Col("ts"), Col("m"), Col("b").Upper().Alias("b")});
    return session.FromTable(*left).AsofJoin(quotes, by, by, "ts", "ts", std::move(options));
  }
  Session session;
  std::optional<Table> left, right;
};
struct Outcome {
  detail::RowSums rows;
  bool grows = true;
  uint64_t spilled = 0;
};
std::optional<Outcome> Run(const Query& query, uint64_t limit, Runtime& runtime) {
  Outcome outcome;
  const auto before = runtime.stats().total_spilled_bytes;
  int64_t last = -1;
  try {
    auto stream = query.Stream({.memory_limit = limit});
    while (const auto batch = stream.Next()) {
      outcome.rows.Add(*batch);
      const auto& column = detail::Columns(*batch)[0];
      const auto* numbers = reinterpret_cast<const int64_t*>(column.values.data()) + column.offset;
      outcome.grows &= last < numbers[0] && std::is_sorted(numbers, numbers + batch->num_rows());
      last = numbers[batch->num_rows() - 1];
    }
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return {};
  }
  outcome.spilled = runtime.stats().total_spilled_bytes - before;
  return outcome;
}
// With less and less memory the same rows in the same order as with much.
void SameRowsWithLessMemory(size_t threads) {
  const Directory directory;
  const auto runtime = MakeTestRuntime({threads, 2, 1 << 30, directory.path});
  const Tables tables(runtime, 8000, 200);
  for (const auto& by : std::vector<std::vector<std::string>>{{}, {"sym"}, {"sym", "k"}})
    for (const bool forward : {false, true}) {
      const auto query = tables.Join(by, {.forward = forward, .strict = by.size() == 1, .within = by.size() == 2 ? FrameBound{4000} : FrameBound{}});
      const auto want = Run(query, 256 << 20, *runtime);
      CHECK(want && want->rows.rows == 8000 && want->grows && !want->spilled);
      for (const uint64_t kib : {2800, 1400, 700, 350}) {
        const auto got = Run(query, kib << 10, *runtime);
        CHECK(got && (kib > 2000 || got->spilled));
        CHECK(got->grows && got->rows.rows == want->rows.rows && got->rows.sum == want->rows.sum && got->rows.ordered == want->rows.ordered);
      }
    }
}

// If some memory is enough for a query, more of it is, too. With many columns, the lists of the columns take more than the rows.
void NoLargerLimitFails() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
  Session session(runtime, 32 << 20);
  std::string columns;
  for (int c = 0; c < 40; ++c) columns += ", (i * " + std::to_string(c) + " * 0.01)::DECIMAL(9, 2) AS d" + std::to_string(c);
  const auto right = session.Sql("SELECT i AS t" + columns + " FROM range(450) AS r(i)").Collect();
  const auto one = session.Sql("SELECT CAST(449 AS BIGINT) AS t").AsofJoin(session.FromTable(right), {}, {}, "t", "t");
  // Here the stage above the join makes lists of its own.
  auto some = session.Sql("SELECT i * 44 AS t, i AS n FROM range(10) AS r(i)").AsofJoin(session.FromTable(right), {}, {}, "t", "t");
  std::vector<Expr> doubled;
  for (const auto& field : some.schema().fields) doubled.push_back(field.name[0] == 'd' ? Col(field.name).Add(Col(field.name)).Alias(field.name) : Col(field.name));
  for (const auto& query : {one, some.Select(doubled)}) {
    size_t fail = 0, work = 0;
    for (uint64_t limit = 102 << 10; limit <= 180 << 10; limit += 6 << 10) {
      const auto got = Run(query, limit, *runtime);
      if (work && !got) throw std::runtime_error(std::to_string(limit) + " bytes are not enough, although less is");
      ++(got ? work : fail);
    }
    CHECK(fail && work);
  }
}

// A limit, a reader that has enough and a cancelled query leave nothing behind.
void StopsEarlyOnDisk() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({4, 2, 1 << 30, directory.path});
  const Tables tables(runtime, 8000, 200);
  const auto query = tables.Join({"sym"}, {});
  const auto want = Run(query.Limit(10), 256 << 20, *runtime), got = Run(query.Limit(10), 700 << 10, *runtime);
  CHECK(want && got && !want->spilled && got->spilled && got->rows.rows == 10 && got->rows.ordered == want->rows.ordered);
  for (const bool cancel : {false, true}) {
    auto stream = query.Stream({.memory_limit = 700 << 10});
    CHECK(stream.Next());
    if (cancel) detail::QueryAccess::CancelHandle(stream)();
  }
  CHECK(!runtime->stats().spilled_bytes && !runtime->stats().working_live_bytes && std::filesystem::is_empty(directory.path));
}

// Each thread needs memory of its own to look for matches. If that is not there for all of them at once, the join goes to disk
// before it begins. Otherwise it would fail if they happen to work at the same time.
void MemoryForAllThreads() {
  for (const size_t threads : {1, 8}) {
    const Directory directory;
    const auto runtime = MakeTestRuntime({threads, 2, 1 << 30, directory.path});
    const Tables tables(runtime, 8000, 200);
    const auto got = Run(tables.Join({"sym", "k"}, {}), 3400 << 10, *runtime);
    CHECK(got && got->rows.rows == 8000 && got->grows && (got->spilled > 0) == (threads == 8));
  }
}

// The right rows lie in a table that the query only borrows, so all that needs memory is the index.
void NoMemoryForTheIndex() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({4, 2, 1 << 30, directory.path});
  const Session session(runtime, 256 << 20);
  const auto rows = [&](const std::string& count, const std::string& time) {
    return session.Sql("SELECT i AS n, i % 7 AS sym, " + time + " AS ts FROM generate_series(0, " + count + " - 1) AS g(i)").Collect();
  };
  const auto left = rows("5000", "i * 7919 % 60000"), right = rows("60000", "i * 104729 % 60000");
  const auto query = session.FromTable(left).AsofJoin(session.FromTable(right), {"sym"}, {"sym"}, "ts", "ts");
  const auto want = Run(query, 256 << 20, *runtime);
  CHECK(want && want->rows.rows == 5000 && !want->spilled);
  for (const uint64_t kib : {1200, 1000}) {
    const auto got = Run(query, kib << 10, *runtime);
    CHECK(got && got->spilled && got->grows && got->rows.ordered == want->rows.ordered);
  }
}

// The same in memory if a single right row is long, and all others are short.
void OneLongMatch() {
  const auto runtime = MakeTestRuntime({4, 2, 1 << 30});
  const Session session(runtime, 256 << 20);
  const auto left = session.Sql("SELECT i AS n, i AS ts FROM generate_series(0, 2999) AS g(i)").Collect();
  const auto right = session.Sql("SELECT CASE WHEN i = 1000 THEN 500 ELSE 10000 + i END AS ts, CASE WHEN i = 1000 THEN repeat('r', 50000) ELSE 'r' END AS b "
                                 "FROM generate_series(0, 4999) AS g(i)").Collect();
  std::atomic<size_t> looked_up{0};
  detail::series_step_rows.looked_up = &looked_up;
  const auto got = Run(session.FromTable(left).AsofJoin(session.FromTable(right), {}, {}, "ts", "ts"), 4 << 20, *runtime);
  detail::series_step_rows = {};
  // A result has one or two of the 2,500 rows with the long match, but nobody looks for that match again.
  CHECK(got && got->grows && got->rows.rows == 3000 && looked_up == 3000);
}

// Columns of the user can have the names that the engine could use for its own.
void NamesOfTheUser() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({2, 1, 1 << 30, directory.path});
  const Session session(runtime, 256 << 20);
  const auto left = session.Sql("SELECT i AS number, i AS c0, i % 3 AS c1, i * 2 AS c2, i AS place, i AS ts FROM generate_series(0, 99) AS g(i)").Collect();
  const auto right = session.Sql("SELECT i AS c3, i AS c4, i % 3 AS c1, i AS time, i AS ts FROM generate_series(0, 99) AS g(i)").Collect();
  std::vector<std::string> names;
  detail::RowSums sums;
  for (const bool spill : {false, true}) {
    detail::series_step_rows.spill = spill;
    const auto result = session.FromTable(left).AsofJoin(session.FromTable(right), {"c1"}, {"c1"}, "ts", "ts").Collect();
    detail::series_step_rows = {};
    std::vector<std::string> got;
    for (const auto& field : result.schema().fields) got.push_back(field.name);
    detail::RowSums rows;
    for (const auto& batch : result.batches()) rows.Add(batch);
    CHECK(rows.rows == 100 && (!spill || (got == names && rows.ordered == sums.ordered)));
    names = got, sums = rows;
  }
}

// The nulls of rows without a match take memory as well.
void NothingToMatch() {
  const auto runtime = MakeTestRuntime({1, 1, 1 << 30});
  const Session session(runtime, 256 << 20);
  const auto left = session.Sql("SELECT i AS n, i AS ts FROM generate_series(0, 99999) AS g(i)").Collect();
  const auto right = session.Sql("SELECT i AS ts, i AS a, i AS b, i AS c, 'text' AS d FROM generate_series(0, 9) AS g(i) WHERE i > 9").Collect();
  const auto got = Run(session.FromTable(left).AsofJoin(session.FromTable(right), {}, {}, "ts", "ts"), 1 << 20, *runtime);
  CHECK(got && got->grows && got->rows.rows == 100000);
}

// Each match goes to many left rows, which together are far larger than the memory.
void LongMatches() {
  const Directory directory;
  const auto runtime = MakeTestRuntime({4, 2, 1 << 30, directory.path});
  const Session session(runtime, 256 << 20);
  const auto left = session.Sql("SELECT i AS n, i // 100 AS ts FROM generate_series(0, 2999) AS g(i)").Collect();
  const auto right = session.Sql("SELECT i AS ts, repeat('r', 10000) || i AS b FROM generate_series(0, 29) AS g(i)").Collect();
  detail::series_step_rows.spill = true;
  const auto got = Run(session.FromTable(left).AsofJoin(session.FromTable(right), {}, {}, "ts", "ts"), 2 << 20, *runtime);
  detail::series_step_rows = {};
  CHECK(got && got->spilled && got->grows && got->rows.rows == 3000);
}

void ASharedKeyIsOneColumn() {
  Session session(MakeTestRuntime({2, 1, 64 << 20}), 32 << 20);
  const Rows trades{{1, {}, 2}, {5, 5, 5}, {10, 11, 12}}, quotes{{1, 1, {}}, {3, 4, 5}, {20, 21, 22}};
  const auto left = Source(session, Series(), trades, 2), right = Source(session, Series(), quotes, 2);
  const auto names = [](const Schema& schema) {
    std::vector<std::string> names;
    for (const auto& field : schema.fields) names.push_back(field.name);
    return names;
  };
  // Without keys there is none to share.
  CHECK(names(left.AsofJoinUsing(right, {}, "ts", "ts").schema()) == names(left.AsofJoin(right, {}, {}, "ts", "ts").schema()));
  const auto result = left.AsofJoinUsing(right, {"sym"}, "ts", "ts").Collect();
  CHECK(names(result.schema()) == (std::vector<std::string>{"sym", "ts", "v", "ts_right", "v_right"}));
  CHECK(Values(result, 0) == (std::vector<Cell>{1, {}, 2}) && Values(result, 3) == (std::vector<Cell>{4, {}, {}}) && Values(result, 4) == (std::vector<Cell>{21, {}, {}}));
}

void Rejects() {
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  const Schema other{{{"sym", Type::Date32, true, {}}, {"ts", Type::Float64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const Rows rows{{1}, {1}, {1}};
  const auto left = Source(session, Series(), rows, 1), right = Source(session, Series(), rows, 1);
  const auto floating = Source(session, other, rows, 1);
  const auto code = [](auto run) -> std::optional<ErrorCode> {
    try { (void)run(); } catch (const EngineError& error) { return error.code(); }
    return {};
  };
  CHECK(code([&] { return left.AsofJoin(right, {"sym"}, {}, "ts", "ts"); }) == ErrorCode::Invalid);
  CHECK(code([&] { return left.AsofJoin(floating, {}, {}, "ts", "ts"); }) == ErrorCode::Invalid);
  CHECK(code([&] { return floating.AsofJoin(floating, {}, {}, "ts", "ts"); }) == ErrorCode::Type);
  CHECK(code([&] { return floating.AsofJoin(floating, {"ts"}, {"ts"}, "v", "v"); }) == ErrorCode::Type);
  CHECK(code([&] { return left.AsofJoin(right, {}, {}, "ts", "ts", {.within = -1}); }) == ErrorCode::Invalid);
  CHECK(code([&] { return left.AsofJoin(right, {}, {}, "ts", "ts", {.within = {1, "second"}}); }) == ErrorCode::Type);
  CHECK(code([&] { return floating.AsofJoin(floating, {}, {}, "sym", "sym", {.within = {1, "month"}}); }) == ErrorCode::Invalid);
}

}  // namespace

int main() {
  RUN(PicksOneRow());
  RUN(DistancesFinerThanTheUnit());
  RUN(NullsMatchNothing());
  RUN(ExtremeTimes());
  RUN(NoKeysAndEmptyInputs());
  RUN(AgreesWithAllPairs());
  RUN(PrunedColumnsAndLimit());
  RUN(SourcesHearNoRange());
  RUN(ReaderStopsEarly());
  RUN(ErrorWhileCollecting());
  RUN(MemoryLimit());
  for (const size_t threads : {1, 3, 8}) RUN(SameRowsWithLessMemory(threads));
  RUN(NoLargerLimitFails());
  RUN(StopsEarlyOnDisk());
  RUN(MemoryForAllThreads());
  RUN(NoMemoryForTheIndex());
  RUN(OneLongMatch());
  RUN(NamesOfTheUser());
  RUN(NothingToMatch());
  RUN(LongMatches());
  RUN(ASharedKeyIsOneColumn());
  RUN(Rejects());
}
