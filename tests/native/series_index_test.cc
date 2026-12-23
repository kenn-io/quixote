// SPDX-License-Identifier: MIT
#include <algorithm>
#include <numeric>
#include "array_fixture.h"
#include "timeseries/series_index.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
using Rows = std::vector<std::vector<Cell>>;
const Schema kSchema{{{"sym", Type::Int64, true, {}}, {"ts", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};

struct Built {
  std::shared_ptr<QueryBudget> budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  std::shared_ptr<BudgetResource> resource = std::make_shared<BudgetResource>(budget);
  SeriesIndex index;
  Built(const std::vector<Rows>& batches, size_t task_rows) : index(resource, kSchema, {{0}, 1}, task_rows) {
    for (const auto& batch : batches) index.Append(budget, FixtureBatch(kSchema, batch, 1));
    const auto stopped = [] { return false; };
    // The last task first: they may not depend on their order.
    while (const auto tasks = index.NextPhase(stopped))
      for (size_t task = tasks; task-- > 0;) index.RunTask(task, stopped);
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

void KeepsRowsThatAreInOrder() {
  // Series 5 goes on in the next batch, and the series themselves have no order.
  Built built({{{9, 5, 5}, {1, 3, 3}, {10, 11, 12}}, {{5, 7}, {4, 0}, {13, 14}}}, 2);
  CHECK(!built.index.distributed() && built.index.series() == 3);
  CHECK(built.Series(9) == (std::vector<Cell>{10}));
  CHECK(built.Series(5) == (std::vector<Cell>{11, 12, 13}));
  CHECK(built.Series(7) == (std::vector<Cell>{14}) && built.Series(8).empty());
}

void DistributesOtherRows() {
  // By time with the series mixed. Rows with equal times keep their order.
  Built mixed({{{1, 2, 1, 2}, {1, 1, 2, 2}, {10, 11, 12, 13}}, {{1, 1, 3}, {2, 5, 5}, {14, {}, 16}}}, 3);
  CHECK(mixed.index.distributed() && mixed.index.series() == 3);
  CHECK(mixed.Series(1) == (std::vector<Cell>{10, 12, 14, {}}));
  CHECK(mixed.Series(2) == (std::vector<Cell>{11, 13}) && mixed.Series(3) == (std::vector<Cell>{16}));
  // Two sorted pieces of a series, as from one file for each day, but the later one first.
  Built pieces({{{1, 1, 2}, {8, 9, 8}, {10, 11, 12}}, {{1, 1, 2}, {3, 8, 1}, {13, 14, 15}}}, 8);
  CHECK(pieces.Series(1) == (std::vector<Cell>{13, 10, 14, 11}));
  CHECK(pieces.Series(2) == (std::vector<Cell>{15, 12}));
  // A null key or time leaves the row out and changes nothing for the others.
  Built nulls({{{1, {}, 1, 1}, {1, 2, {}, 3}, {10, 11, 12, 13}}}, 2);
  CHECK(nulls.index.series() == 1 && nulls.Series(1) == (std::vector<Cell>{10, 13}));
}

void HandlesNoRows() {
  Built empty({}, 4);
  CHECK(empty.index.series() == 0 && empty.Series(1).empty());
  Built nothing({{{{}, 1}, {1, {}}, {1, 2}}}, 4);
  CHECK(nothing.Series(1).empty());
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
  KeepsRowsThatAreInOrder();
  DistributesOtherRows();
  HandlesNoRows();
  SearchesFromAnyHint();
}
