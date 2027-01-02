// SPDX-License-Identifier: MIT
// Windows over whole partitions, whose rows are grouped and not sorted. If that does not pay or there is no memory for it, the
// sort gets all rows, and until then nothing may have left the stage. So each test looks at when that happens.
#include "partition_totals.h"

#include <algorithm>
#include <bit>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "stands_at_wakes.h"
#include "quixote/query.h"
#include "runtime_factory.h"
#include "string_ops_view.h"
#include "test_platform.h"

using namespace quixote;

namespace {
constexpr int64_t kBatches = 12, kRows = 50;  // In each batch.

// Sets the limits for one query.
struct Limits {
  explicit Limits(size_t partitions, uint64_t failing_row = 0, uint64_t sample = 4096, uint64_t rows_for_each = 0) { Set(partitions, failing_row, sample, rows_for_each); }
  ~Limits() { Set(0, 0, 4096, 8); }
  Limits(const Limits&) = delete;
  Limits& operator=(const Limits&) = delete;

 private:
  static void Set(size_t partitions, uint64_t failing_row, uint64_t sample, uint64_t rows_for_each) {
    auto& limits = detail::TotalsLimits();
    limits.partitions = partitions;
    limits.failing_row = failing_row;
    limits.sample = sample;
    limits.rows_for_each = rows_for_each;
  }
};

const Schema kSchema{{{"i", Type::Int64, false, {}}, {"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};

// Half of the rows of each batch have a partition that no batch before had. The others have one of three, or none.
Table Input() {
  std::vector<Batch> batches;
  for (int64_t b = 0; b < kBatches; ++b) {
    std::vector<std::vector<Cell>> columns(3);
    for (int64_t r = 0; r < kRows; ++r) {
      const auto i = b * kRows + r;
      columns[0].push_back(i);
      columns[1].push_back(r % 2 ? Cell(100 + b) : r % 8 == 0 ? Cell() : Cell(r % 3));
      columns[2].push_back(i % 11 == 0 ? Cell() : Cell(i * 7 % 101 - 50));
    }
    batches.push_back(FixtureBatch(kSchema, columns, 3, true));
  }
  return Table::FromBatches(kSchema, std::move(batches));
}

struct Answer {
  std::vector<std::vector<Cell>> columns;
  uint64_t sorted = 0;  // The rows that the sort before the window got.
  bool operator==(const Answer& other) const { return columns == other.columns; }
};

// A session whose steps run one after another, in an order that a seed chooses.
struct Steps {
  explicit Steps(RuntimeOptions options, uint64_t limit = 32 << 20)
      : limit(limit), made(ChosenOrder::Make(options, ChosenOrder::Calls::AreSteps)), session(made.first, limit) {}
  const uint64_t limit;
  std::size_t workers = 1;  // that run the steps
  const std::pair<std::shared_ptr<Runtime>, ChosenOrder*> made;
  Session session;
  Query From(const Table& input) { return session.FromSource(std::make_shared<BatchesSource>(input)); }
};

Answer Ask(Steps& steps, const Table& input, std::vector<std::string> partition = {"k"}) {
  const auto query = steps.From(input).Window(partition, {}, {Col("v").Sum().Alias("sum"), Col("v").Count().Alias("count"), CountRows().Alias("rows"),
                                                              Col("v").Min().Alias("min"), Col("v").Max().Alias("max"), Col("v").Avg().Alias("avg")})
                         .Select({Col("i"), Col("k"), Col("sum").Cast(Type::Int64).Alias("sum"), Col("count"), Col("rows"), Col("min"), Col("max"), Col("avg")});
  auto stream = query.Stream(ExecutionOptions{.profile = true});
  std::vector<Batch> batches;
  for (;;) {
    steps.made.second->RunAll(steps.workers);
    if (!stream.WaitFor(std::chrono::milliseconds(0))) throw std::runtime_error("the query stands still");
    auto batch = stream.Next();
    if (!batch) break;
    batches.push_back(std::move(*batch));
  }
  steps.made.second->RunAll();
  const auto result = Table::FromBatches(query.schema(), std::move(batches));
  Answer answer;
  const auto profile = stream.profile();
  for (const auto& op : profile->operators)
    if (op.name == "Sort") answer.sorted += op.rows_in;
  // In the order of `i`. The rows of a sort come in another one than those of the groups, which keep that of the input.
  const auto places = Values(result, 0);
  CHECK(answer.sorted || std::ranges::is_sorted(places));
  std::vector<size_t> order(places.size());
  for (size_t at = 0; at < order.size(); ++at) order[at] = at;
  std::ranges::sort(order, {}, [&](size_t at) { return *places[at]; });
  for (size_t c = 0; c < 8; ++c) {
    const auto values = Values(result, c);
    auto& sorted = answer.columns.emplace_back();
    for (const auto at : order) sorted.push_back(values[at]);
  }
  return answer;
}

// The same from loops over the rows.
Answer Expected(const Table& input) {
  Answer answer;
  std::vector<Cell> places = Values(input, 0), keys = Values(input, 1), values = Values(input, 2);
  answer.columns.resize(8);
  for (size_t row = 0; row < places.size(); ++row) {
    int64_t sum = 0, count = 0, rows = 0, least = INT64_MAX, greatest = INT64_MIN;
    for (size_t other = 0; other < places.size(); ++other) {
      if (keys[other] != keys[row]) continue;
      ++rows;
      if (!values[other]) continue;
      ++count;
      sum += *values[other];
      least = std::min(least, *values[other]);
      greatest = std::max(greatest, *values[other]);
    }
    const auto some = [&](int64_t value) { return count ? Cell(value) : Cell(); };
    const Cell cells[]{places[row], keys[row], some(sum), count, rows, some(least), some(greatest),
                       some(std::bit_cast<int64_t>(static_cast<double>(sum) / static_cast<double>(count)))};
    for (size_t c = 0; c < 8; ++c) answer.columns[c].push_back(cells[c]);
  }
  return answer;
}

// Runs `test` with one and several threads, and with and without a place for a sort on disk.
template <class Test>
void EachRuntime(const Test& test) {
  const auto directory = MakeTestDirectory("quixote-partition-totals");
  for (const size_t threads : {1, 4})
    for (const bool spill : {false, true}) {
      Steps steps({threads, 1, 64 << 20, spill ? directory : std::filesystem::path()});
      for (uint64_t seed = 0; seed < (threads == 1 ? 1 : 4); ++seed) {
        steps.made.second->Seed(seed);
        // In some rounds, a step stands still after each wake until the others have gone as far as they can, for example with a batch in hand.
        steps.made.second->StandAtWakes(seed % 2);
        steps.workers = seed == 2 ? 4 : 1;  // And in one, several steps run at the same time.
        test(steps);
      }
    }
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
}

constexpr uint64_t kAll = kBatches * kRows;

void GroupsAreNotSorted() {
  const auto input = Input();
  const auto expected = Expected(input);
  EachRuntime([&](Steps& steps) {
    const auto answer = Ask(steps, input);
    CHECK(answer == expected && answer.sorted == 0);
  });
  // Several threads at the same time. One can be with the last batch when another finds no more.
  Steps steps({4, 1, 64 << 20});
  steps.workers = 4;
  for (int run = 0; run < 15; ++run) CHECK(Ask(steps, input) == expected);
}

// The sort takes over in the first batch, in each one after it, and in the last one.
void TooManyPartitions() {
  const auto input = Input();
  const auto expected = Expected(input);
  EachRuntime([&](Steps& steps) {
    // Twice the limit is too much.
    for (size_t limit = 1; limit <= 2 + kBatches / 2 + 1; ++limit) {
      const Limits limits(limit);
      const auto answer = Ask(steps, input);
      CHECK(answer == expected);
      // There are 16 partitions, but each of several threads can have found fewer.
      CHECK(answer.sorted == 0 || answer.sorted == kAll);
      if (limit <= 2) CHECK(answer.sorted == kAll);
      if (2 * limit > 4 + kBatches) CHECK(answer.sorted == 0);
    }
  });
}

void MemoryGetsShort() {
  const auto input = Input();
  const auto expected = Expected(input);
  EachRuntime([&](Steps& steps) {
    // At the first row, at others up to the last one, and when the groups of all threads come together.
    for (const uint64_t row : {uint64_t{1}, uint64_t{kRows}, uint64_t{kRows + 1}, kAll / 2, kAll - 1, kAll, UINT64_MAX}) {
      const Limits limits(0, row);
      const auto answer = Ask(steps, input);
      CHECK(answer == expected && answer.sorted == kAll);
    }
  });
}

// Rows 0, 1, 2 and so on, in batches of `batch_rows`, each with the partition that partition(row) says.
template <class Partition>
Table Rows(int64_t rows, int64_t batch_rows, const Partition& partition) {
  std::vector<Batch> batches;
  for (int64_t begin = 0; begin < rows; begin += batch_rows) {
    std::vector<std::vector<Cell>> columns(3);
    for (int64_t i = begin; i < std::min(rows, begin + batch_rows); ++i) for (size_t c = 0; c < 3; ++c) columns[c].push_back(c == 1 ? partition(i) : i);
    batches.push_back(FixtureBatch(kSchema, columns));
  }
  return Table::FromBatches(kSchema, std::move(batches));
}

// The first rows tell about how many partitions there are, also if they come in several batches.
void FirstRowsTell() {
  Steps steps({1, 1, 64 << 20});
  // All rows have a partition of their own, some partitions are repeated, and there are few. The stage may find 60. The sample ends in a batch.
  for (const auto& [partitions, sorted] : {std::pair<int64_t, uint64_t>{70, 70}, {40, 70}, {10, 0}})
    for (const int64_t batch_rows : {70, 20, 7}) {
      const auto input = Rows(70, batch_rows, [&](int64_t row) { return row * 7919 % partitions; });
      const auto expected = Expected(input);
      for (const uint64_t sample : {uint64_t{50}, uint64_t{71}}) {
        const Limits limits(60, 0, sample);
        const auto answer = Ask(steps, input);
        CHECK(answer == expected && answer.sorted == (sample == 50 ? sorted : 0));
      }
    }
}

// Many rows may have more partitions, but not if each has only a few of them. The first rows tell nothing here.
void FewRowsForEachPartition() {
  Steps steps({1, 1, 64 << 20});
  for (const auto& [rows_in_each, sorted] : {std::pair<int64_t, uint64_t>{1, 400}, {2, 400}, {16, 0}}) {
    const auto input = Rows(400, 50, [&](int64_t row) { return row / rows_in_each; });
    const auto expected = Expected(input);
    const Limits limits(5, 0, UINT64_MAX, 8);
    const auto answer = Ask(steps, input);
    CHECK(answer == expected && answer.sorted == sorted);
  }
}

void NoRows() {
  const auto input = Table::FromBatches(kSchema, {FixtureBatch(kSchema, {{}, {}, {}})});
  EachRuntime([&](Steps& steps) {
    for (const uint64_t row : {uint64_t{0}, UINT64_MAX}) {
      const Limits limits(0, row);
      CHECK(Ask(steps, input).columns[0].empty());
    }
  });
}

// A limit behind the window ends the query while the stage still has rows.
void NobodyWantsTheRest() {
  const auto input = Input();
  EachRuntime([&](Steps& steps) {
    for (const size_t partitions : {0, 1, 9}) {
      const Limits limits(partitions);
      auto stream = steps.From(input).Window({"k"}, {}, {CountRows().Alias("n")}).Limit(60).Stream();
      CHECK(steps.made.second->TakeAll(stream, steps.workers) == 60);
    }
  });
}

// The result of a partition can be a long text, which each of its rows gets: here 6 MB for 1 MB of memory. The caller takes a batch only
// when all threads sleep. Then one more wake must find nothing to do. There are more batches than can be under way at a time.
void LongTextsForASlowCaller() {
  constexpr uint64_t kLong = 10'000;
  constexpr int64_t kAll = 1'200;
  const auto made = Session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20).Sql("SELECT range AS i, range % 2 AS k, CASE WHEN range % 1000 = 7 THEN repeat('x', " + std::to_string(kLong) + ") ELSE 'a' END AS t FROM range(" + std::to_string(kAll) + ")").Collect();
  std::vector<Batch> batches;
  for (const auto& batch : made.batches())
    for (uint64_t row = 0; row < batch.num_rows(); row += 200) {
      std::vector<detail::Column> columns(detail::Columns(batch).begin(), detail::Columns(batch).end());
      for (auto& column : columns) column.offset += row;
      batches.push_back(detail::MakeBatch(std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 20), batch.schema(), std::min<uint64_t>(200, batch.num_rows() - row), columns));
    }
  const auto input = Table::FromBatches(made.schema(), std::move(batches));
  for (const size_t threads : {2, 4}) {
    Steps steps({threads, 1, 64 << 20}, 1 << 20);
    for (uint64_t seed = 0; seed < 2; ++seed) {
      steps.made.second->Seed(seed);
      const auto query = [&] { return steps.From(input).Window({"k"}, {}, {Col("t").Max().Alias("m")}).Select({Col("i"), Col("m")}); };  // A source can be read once.
      CHECK(steps.made.second->RunForASlowCaller(steps.session, query(), steps.limit, 1 + seed) == uint64_t{kAll});
      CHECK(steps.made.first->stats().working_live_bytes == 0);
      // The rows stay in order over all pieces of a batch, and each has the text of its partition.
      auto stream = query().Stream();
      int64_t row = 0;
      for (;;) {
        steps.made.second->RunAll();
        const auto batch = stream.Next();
        if (!batch) break;
        const auto columns = detail::Columns(*batch);
        const detail::StringColumnView texts(columns[1]);
        for (uint64_t at = 0; at < batch->num_rows(); ++at, ++row) {
          int64_t number;
          std::memcpy(&number, columns[0].values.data() + (columns[0].offset + at) * sizeof(number), sizeof(number));
          CHECK(number == row && texts.Get(at)->size() == (row % 2 ? kLong : 1));
        }
      }
      CHECK(row == kAll);
    }
  }
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"groups", GroupsAreNotSorted}, {"partitions", TooManyPartitions}, {"memory", MemoryGetsShort},
      {"first rows", FirstRowsTell}, {"few rows for each", FewRowsForEachPartition}, {"no rows", NoRows}, {"limit", NobodyWantsTheRest}, {"long texts", LongTextsForASlowCaller},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
