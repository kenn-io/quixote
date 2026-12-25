// SPDX-License-Identifier: MIT
// Groupings of rows whose equal keys stand together: a run is hashed, looked up and handed to a partition once.
#include "array_fixture.h"
#include "check.h"
#include "grouping.h"
#include "kernels_ext.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "radix_group.h"
#include <functional>
#include <iostream>
#include <map>
#include <random>

using namespace quixote;
using namespace quixote::detail;
namespace {
struct Memory {
  std::shared_ptr<QueryBudget> budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource{budget};
};
constexpr size_t kPartitions = 16, kChunkRows = 64;

// The groups of the input after the partitions, by key, and how many rows were staged for them.
struct Partitioned {
  std::map<std::vector<Cell>, std::vector<Cell>> groups;
  size_t staged = 0;
};
Partitioned Partition(const BoundPlan& plan, const Schema& schema, const std::vector<std::vector<Cell>>& columns,
                      Selection selection = {}) {
  Memory memory;
  KernelScratch scratch(&memory.resource);
  // No row is drained before the count.
  RadixGroupState radix(&memory.resource, &memory.resource, memory.budget, plan, 2, kPartitions, kChunkRows, 64 << 20);
  const auto input = FixtureBatch(schema, columns);
  CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, columns[0].size(), selection, 0).empty());
  Partitioned out{.staged = radix.PendingRows()};
  for (size_t worker = 0; worker < 2; ++worker) radix.FinishWorkerFlush(worker);
  for (size_t p = 0; p < kPartitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
  const auto keys = plan.keys.size();
  for (const auto& target : radix.targets()) {
    if (!target.state || !target.state->size()) continue;
    const auto batch = ReduceGroups(memory.budget, &memory.resource, plan, *target.state, 0, target.state->size());
    for (size_t r = 0; r < batch.num_rows(); ++r) {
      std::vector<Cell> cells;
      for (size_t c = 0; c < plan.schema.fields.size(); ++c) {
        const auto v = ColumnVector(plan.schema.fields[c].type, Columns(batch)[c], 0);
        cells.push_back(IsValid(v, r) ? Cell{static_cast<int64_t>(ReadLane(v, r))} : Cell{});
      }
      CHECK(out.groups.emplace(std::vector<Cell>(cells.begin(), cells.begin() + keys),
                               std::vector<Cell>(cells.begin() + keys, cells.end())).second);
    }
  }
  return out;
}

const Schema kSchema{{{"k", Type::Int64, true}, {"m", Type::Int32, true}, {"v", Type::Int64, true}, {"d", Type::Decimal128(18, 0), true}}};
int64_t Bits(double value) { return std::bit_cast<int64_t>(value); }

// Every aggregate that a staged row can carry for a run, against a plain loop over the rows.
void RunsAndNulls() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("m")},
      {CountRows(), Col("v").Count(), Col("v").Min(), Col("v").Max(), Col("d").Sum()});
  for (uint32_t seed = 0; seed < 200; ++seed) {
    std::mt19937 random(seed);
    const auto pick = [&](int64_t low, int64_t high) { return std::uniform_int_distribution<int64_t>(low, high)(random); };
    const size_t rows = pick(1, 5000), longest = pick(1, 3) == 1 ? 1500 : pick(1, 12);
    const bool nulls = pick(0, 1);
    std::vector<std::vector<Cell>> columns(4);
    while (columns[0].size() < rows) {
      const Cell k = pick(0, 9) ? Cell{pick(-50, 50)} : Cell{}, m = pick(0, 9) ? Cell{pick(0, 3)} : Cell{};
      // NULLs come one by one or in stretches of their own.
      for (int64_t n = pick(1, longest); n && columns[0].size() < rows; --n) {
        const bool present = !nulls || pick(0, 3);
        columns[0].push_back(k);
        columns[1].push_back(m);
        columns[2].push_back(present ? Cell{pick(INT64_MIN, INT64_MAX)} : Cell{});
        columns[3].push_back(pick(0, 5) ? Cell{pick(-1000, 1000)} : Cell{});
      }
    }
    std::vector<uint32_t> some;
    for (uint32_t i = 0; i < rows; ++i) if (pick(0, 3)) some.push_back(i);
    if (some.empty()) continue;
    const auto selection = pick(0, 1) ? Selection(some) : Selection{};
    std::map<std::vector<Cell>, std::vector<Cell>> expected;
    for (size_t i = 0; i < (selection ? some.size() : rows); ++i) {
      const auto r = selection ? some[i] : i;
      auto& group = expected.try_emplace({columns[0][r], columns[1][r]}, std::vector<Cell>{0, 0, {}, {}, {}}).first->second;
      ++*group[0];
      if (const auto v = columns[2][r]) {
        ++*group[1];
        group[2] = std::min(*v, group[2].value_or(*v));
        group[3] = std::max(*v, group[3].value_or(*v));
      }
      if (const auto d = columns[3][r]) group[4] = group[4].value_or(0) + *d;
    }
    CHECK(Partition(plan, kSchema, columns, selection).groups == expected);
  }
}

void ARunIsOneStagedRow() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k"), Col("m")}, {CountRows(), Col("v").Max()});
  // Eight rows for each key. A run ends with the 1,024 rows that are taken at once, and holds at most 256 rows.
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 4096; ++i) for (auto& column : columns) column.push_back(i / 8);
  const auto runs = Partition(plan, kSchema, columns);
  CHECK(runs.groups.size() == 512 && runs.staged == 512);
  CHECK(runs.groups.at({3, 3}) == (std::vector<Cell>{8, 3}));
  for (auto& column : columns) std::ranges::fill(column, 7);
  const auto one = Partition(plan, kSchema, columns);
  CHECK(one.staged == 16 && one.groups.at({7, 7}) == (std::vector<Cell>{4096, 7}));
  // Without runs each row is staged. The maximum keeps rows with the same key apart.
  for (int64_t i = 0; i < 4096; ++i) for (auto& column : columns) column[i] = i % 512;
  CHECK(Partition(plan, kSchema, columns).staged == 4096);
}

// The digits of a float sum depend on the order of the additions, so its rows stay single.
void FloatSumsStaySingle() {
  const Schema schema{{{"k", Type::Int64, false}, {"x", Type::Float64, false}}};
  std::vector<std::vector<Cell>> columns(2);
  for (int64_t i = 0; i < 2048; ++i) {
    columns[0].push_back(i / 16);
    columns[1].push_back(Bits(i % 3 ? 0.1 : 1e16));
  }
  const auto sum = BindGroupBy(BindInput(schema), {Col("k")}, {Col("x").Sum()});
  CHECK(Partition(sum, schema, columns).staged == 2048);
  // The least and the greatest are the same in any order.
  const auto least = Partition(BindGroupBy(BindInput(schema), {Col("k")}, {Col("x").Min(), Col("x").Max()}), schema, columns);
  CHECK(least.staged == 128 && least.groups.at({5}) == (std::vector<Cell>{Bits(0.1), Bits(1e16)}));
}

// A staged decimal sum has 64 bits. Runs that need more are added row by row.
void DecimalRunsBeyond64Bits() {
  const auto plan = BindGroupBy(BindInput(kSchema), {Col("k")}, {Col("d").Sum(), CountRows()});
  std::vector<std::vector<Cell>> columns(4);
  for (int64_t i = 0; i < 1024; ++i) {
    for (auto& column : columns) column.push_back(i / 32);
    columns[3][i] = i < 32 ? 999'999'999'999'999'999 : 1;
  }
  Memory memory;
  KernelScratch scratch(&memory.resource);
  RadixGroupState radix(&memory.resource, &memory.resource, memory.budget, plan, 2, kPartitions, kChunkRows, 64 << 20);
  const auto input = FixtureBatch(kSchema, columns);
  CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, 1024, {}, 0).empty());
  for (size_t worker = 0; worker < 2; ++worker) radix.FinishWorkerFlush(worker);
  for (size_t p = 0; p < kPartitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
  Int128 all = 0;
  size_t groups = 0;
  for (const auto& target : radix.targets()) {
    if (!target.state || !target.state->size()) continue;
    const auto batch = ReduceGroups(memory.budget, &memory.resource, plan, *target.state, 0, target.state->size());
    const auto v = ColumnVector(plan.schema.fields[1].type, Columns(batch)[1], 0);
    for (size_t r = 0; r < batch.num_rows(); ++r) all += ReadLane(v, r);
    groups += batch.num_rows();
  }
  CHECK(groups == 32 && all == Int128{999'999'999'999'999'999} * 32 + 992);
}
}  // namespace

int main() {
  try {
    ARunIsOneStagedRow();
    RunsAndNulls();
    FloatSumsStaySingle();
    DecimalRunsBeyond64Bits();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
