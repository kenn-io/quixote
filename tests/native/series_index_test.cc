// SPDX-License-Identifier: MIT
#include <algorithm>
#include <atomic>
#include <numeric>
#include <thread>
#include "array_fixture.h"
#include "timeseries/series_index.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
using Rows = std::vector<std::vector<Cell>>;
const Schema kSchema{{{"sym", Type::Int64, true, {}}, {"ts", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};

struct Built {
  std::shared_ptr<QueryBudget> budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  std::shared_ptr<BudgetResource> resource = std::make_shared<BudgetResource>(budget);
  SeriesIndex index;
  Built(const std::vector<Rows>& batches, size_t task_rows, size_t threads,
        size_t lookup_rows = SeriesIndex::Lookup::rows)
      : index(resource, kSchema, {{0}, 1}, task_rows, lookup_rows) {
    for (const auto& batch : batches) index.Append(budget, FixtureBatch(kSchema, batch, 1));
    const auto stopped = [] { return false; };
    while (const auto tasks = index.NextPhase(stopped)) {
      // The last task first: they may not depend on their order. The end of the block waits for all threads.
      std::atomic<size_t> left = tasks;
      std::vector<std::jthread> others;
      const auto work = [&] {
        for (auto task = left.load(); task > 0;)
          if (left.compare_exchange_weak(task, task - 1)) index.RunTask(task - 1, stopped), task = left.load();
      };
      for (size_t i = 1; i < threads; ++i) others.emplace_back(work);
      work();
    }
  }
  // The column v of the rows of a series, in the order of their positions.
  std::vector<Cell> Series(int64_t sym) {
    const auto keys = FixtureBatch(kSchema, {{sym}, {0}, {0}});
    const std::vector<size_t> columns{0};
    const std::vector<uint64_t> rows{0};
    std::vector<uint32_t> found(1);
    const auto lookup = std::make_unique<SeriesIndex::Lookup>(std::pmr::get_default_resource());
    index.Find(columns, Columns(keys), rows, found, *lookup);
    if (found[0] == SeriesIndex::none) return {};
    const auto [begin, end] = index.range(found[0]);
    CHECK(std::is_sorted(index.times().begin() + begin, index.times().begin() + end));
    std::vector<uint32_t> positions(end - begin);
    std::iota(positions.begin(), positions.end(), begin);
    std::vector<SeriesIndex::Row> located(positions.size());
    index.Locate(positions, located);
    const std::vector<Column> values{index.Gather(budget, 2, located)};
    const Schema one{{kSchema.fields[2]}, {}};
    return Values(Table::FromBatches(one, {MakeBatch(budget, one, located.size(), values)}));
  }
};

void KeepsRowsThatAreInOrder(size_t threads) {
  // Series 5 goes on in the next batch, and the series themselves have no order.
  Built built({{{9, 5, 5}, {1, 3, 3}, {10, 11, 12}}, {{5, 7}, {4, 0}, {13, 14}}}, 2, threads);
  CHECK(!built.index.distributed() && built.index.series() == 3);
  CHECK(built.Series(9) == (std::vector<Cell>{10}));
  CHECK(built.Series(5) == (std::vector<Cell>{11, 12, 13}));
  CHECK(built.Series(7) == (std::vector<Cell>{14}) && built.Series(8).empty());
}

void DistributesOtherRows(size_t threads) {
  // By time with the series mixed. Rows with equal times keep their order.
  Built mixed({{{1, 2, 1, 2}, {1, 1, 2, 2}, {10, 11, 12, 13}}, {{1, 1, 3}, {2, 5, 5}, {14, {}, 16}}}, 3, threads);
  CHECK(mixed.index.distributed() && mixed.index.series() == 3);
  CHECK(mixed.Series(1) == (std::vector<Cell>{10, 12, 14, {}}));
  CHECK(mixed.Series(2) == (std::vector<Cell>{11, 13}) && mixed.Series(3) == (std::vector<Cell>{16}));
  // Two sorted pieces of a series, as from one file for each day, but the later one first.
  Built pieces({{{1, 1, 2}, {8, 9, 8}, {10, 11, 12}}, {{1, 1, 2}, {3, 8, 1}, {13, 14, 15}}}, 8, threads);
  CHECK(pieces.Series(1) == (std::vector<Cell>{13, 10, 14, 11}));
  CHECK(pieces.Series(2) == (std::vector<Cell>{15, 12}));
  // A null key or time leaves the row out and changes nothing for the others.
  Built nulls({{{1, {}, 1, 1}, {1, 2, {}, 3}, {10, 11, 12, 13}}}, 2, threads);
  CHECK(nulls.index.series() == 1 && nulls.Series(1) == (std::vector<Cell>{10, 13}));
}

void NumbersKeysAcrossLookups(size_t threads) {
  // Four keys are looked up together. Ten series, once in order and once backward with a second round of five.
  Rows forward(3), backward(3);
  for (int64_t i = 0; i < 10; ++i) {
    forward[0].push_back(i * 7), forward[1].push_back(i), forward[2].push_back(i);
    backward[0].push_back((9 - i) % 5), backward[1].push_back(-i), backward[2].push_back(i);
  }
  Built in_order({forward}, 3, threads, 4);
  CHECK(!in_order.index.distributed() && in_order.index.series() == 10);
  for (int64_t i = 0; i < 10; ++i) CHECK(in_order.Series(i * 7) == (std::vector<Cell>{i}));
  CHECK(in_order.Series(1).empty());
  Built mixed({backward}, 3, threads, 4);
  CHECK(mixed.index.distributed() && mixed.index.series() == 5);
  for (int64_t sym = 0; sym < 5; ++sym) CHECK(mixed.Series(sym) == (std::vector<Cell>{9 - sym, 4 - sym}));
}

void HandlesNoRows(size_t threads) {
  Built empty({}, 4, threads);
  CHECK(empty.index.series() == 0 && empty.Series(1).empty());
  // Series 1 has a row but no time.
  Built nothing({{{{}, 1}, {1, {}}, {1, 2}}}, 4, threads);
  CHECK(nothing.index.series() == 1 && nothing.Series(1).empty());
}

// A thread looks up one batch after the other with the same Lookup. A null key must not read the string that was in
// its place in a batch that is gone.
void FindsStringsAfterTheLastBatchIsGone() {
  const Schema schema{{{"sym", Type::Utf8, true, {}}, {"ts", Type::Int64, true, {}}}, {}};
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const auto resource = std::make_shared<BudgetResource>(budget);
  const auto batch = [&](std::vector<StringValue> texts) {
    const Schema times{{schema.fields[1]}, {}};
    const auto ts = FixtureBatch(times, {std::vector<Cell>(texts.size(), 1)});
    const auto sym = MakeStrings(budget, texts.size(), 4, [&](size_t i) { return texts[i]; });
    return MakeBatch(budget, schema, texts.size(), std::vector{sym, Columns(ts)[0]});
  };
  SeriesIndex index(resource, schema, {{0}, 1}, 8);
  index.Append(budget, batch({"the first symbol", "the second symbol", "the first symbol"}));
  const auto stopped = [] { return false; };
  while (auto tasks = index.NextPhase(stopped))
    while (tasks > 0) index.RunTask(--tasks, stopped);
  CHECK(index.series() == 2);
  SeriesIndex::Lookup lookup(resource.get());
  const auto find = [&](std::vector<StringValue> texts) {
    const auto left = batch(texts);
    std::vector<uint64_t> rows(texts.size());
    std::iota(rows.begin(), rows.end(), 0);
    std::vector<uint32_t> found(texts.size());
    index.Find(std::vector<size_t>{0}, Columns(left), rows, found, lookup);
    return found;
  };
  const auto first = find({"the second symbol", "the first symbol", "another symbol"});
  CHECK(first[0] < 2 && first[1] == 1 - first[0] && first[2] == SeriesIndex::none);
  CHECK(find({{}, {}, "the first symbol"}) == (std::vector{SeriesIndex::none, SeriesIndex::none, first[1]}));
}

// The bits of 0, 2^63 - 1, 2^63 and 2^64 - 1, which order differently as signed numbers.
void ReadsUnsignedTimes() {
  const auto batch = FixtureBatch({{kSchema.fields[1]}, {}}, {{0, INT64_MAX, INT64_MIN, INT64_MIN, -1}}, 1);
  std::vector<int64_t> times(5);
  ReadTimes(Type::UInt64, Columns(batch)[0], 0, times);
  CHECK(std::ranges::is_sorted(times) && times[2] == times[3]);
  const auto distance = [&](size_t a, size_t b) { return static_cast<uint64_t>(times[b]) - static_cast<uint64_t>(times[a]); };
  CHECK(distance(0, 1) == INT64_MAX && distance(1, 2) == 1 && distance(0, 4) == UINT64_MAX);
  CHECK(SearchTime<false>(times.data(), 0, 5, times[2], 0) == 4 && SearchTime<true>(times.data(), 0, 5, times[2], 4) == 2);
}

void SearchesFromAnyHint() {
  const std::vector<int64_t> times{INT64_MIN, 1, 3, 3, 3, 7, 7, 9, INT64_MAX};
  for (uint32_t begin = 0; begin <= times.size(); ++begin)
    for (uint32_t end = begin; end <= times.size(); ++end)
      for (uint32_t hint = 0; hint <= times.size() + 1; ++hint)
        for (const int64_t time : {INT64_MIN, int64_t{0}, int64_t{3}, int64_t{7}, int64_t{8}, INT64_MAX}) {
          const auto from = times.begin() + begin, to = times.begin() + end;
          CHECK(SearchTime<true>(times.data(), begin, end, time, hint) == std::lower_bound(from, to, time) - times.begin());
          CHECK(SearchTime<false>(times.data(), begin, end, time, hint) == std::upper_bound(from, to, time) - times.begin());
        }
}
}  // namespace

int main() {
  for (const size_t threads : {1, 4}) {
    KeepsRowsThatAreInOrder(threads);
    DistributesOtherRows(threads);
    NumbersKeysAcrossLookups(threads);
    HandlesNoRows(threads);
  }
  FindsStringsAfterTheLastBatchIsGone();
  ReadsUnsignedTimes();
  SearchesFromAnyHint();
}
