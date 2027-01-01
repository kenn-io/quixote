// SPDX-License-Identifier: MIT
// Partitions whose rows wait until the input ends, and which only count the rows of each number.
#include "array_fixture.h"
#include "check.h"
#include "grouping.h"
#include "kernels.h"
#include "number_counts.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "radix_group.h"
#include "run_test.h"
#include <algorithm>
#include <iostream>
#include <map>
#include <random>
#include <set>

using namespace quixote;
using namespace quixote::detail;
namespace {
// The table begins with room for one number and has to grow many times.
void ATableGrows() {
  std::mt19937_64 random(1);
  std::pmr::monotonic_buffer_resource memory;
  NumberCounts counts(&memory, 1);
  std::map<int64_t, uint64_t> expected;
  for (int step = 0; step < 100; ++step) {
    counts.Expect(1000);
    for (int i = 0; i < 1000; ++i) {
      const auto number = static_cast<int64_t>(random() % 3 ? random() : random() % 50);
      const uint64_t count = random() % 8 ? 1 : random() % 1000 + 1;
      counts.Add(NumberCounts::Hash(number), number, count);
      expected[number] += count;
    }
  }
  CHECK(counts.size() == expected.size());
  std::map<int64_t, uint64_t> found;
  size_t at = 0, steps = 1;
  while (counts.Each(at, 1000, 1, [&](int64_t number, uint64_t count) { CHECK(found.emplace(number, count).second); })) ++steps;
  CHECK(found == expected && steps > expected.size() / 1000);
  size_t many = 0;
  at = 0;
  CHECK(!counts.Each(at, SIZE_MAX, 100, [&](int64_t number, uint64_t count) { ++many; CHECK(count >= 100 && expected.at(number) == count); }));
  NumberCounts::ByCount by_count{}, numbers{};
  for (at = 0; counts.CountNumbers(at, 1000, by_count);) {}
  for (const auto& [number, count] : expected) ++numbers[std::min<uint64_t>(count, numbers.size() - 1)];
  by_count[0] = 0;  // Free slots.
  CHECK(by_count == numbers);
  CHECK(many == size_t(std::ranges::count_if(expected, [](const auto& entry) { return entry.second >= 100; })));
}

// The last place of the table is taken, so the next number with that hash goes to the first one.
void TheTableIsARing() {
  std::pmr::monotonic_buffer_resource memory;
  NumberCounts counts(&memory, 1);
  for (int64_t number = 0; number < 5; ++number) counts.Add(UINT32_MAX, number, number + 1);
  counts.Add(UINT32_MAX, 4, 10);
  counts.Add(0, 7, 1);
  std::map<int64_t, uint64_t> found;
  size_t at = 0;
  counts.Each(at, SIZE_MAX, 1, [&](int64_t number, uint64_t count) { found[number] = count; });
  CHECK((found == std::map<int64_t, uint64_t>{{0, 1}, {1, 2}, {2, 3}, {3, 4}, {4, 15}, {7, 1}}));
}

// NULL must not belong to the first partition, which is the sample.
constexpr size_t kPartitions = 16, kBatchRows = 2048, kBatches = 16;

// Counts the rows of each key as a query does, and compares that with a plain count. All contexts have rows, and the first
// one has groups of its own from before. Returns how many groups the partitions made, without the first one: that is the
// sample, which groups its rows at once. After the input so much memory is `free`.
size_t Counts(const Type& type, const std::vector<Expr>& values, std::optional<GroupTopK> limit, const std::vector<Cell>& keys,
              std::optional<size_t> free = {}, size_t contexts = 2) {
  const Schema schema{{{"k", type, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, values);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 8 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  RadixGroupState radix(&resource, &resource, budget, plan, contexts, kPartitions, 64, 64 << 10);
  // UBIGINT has the same rows and no table of counts.
  CHECK(radix.layout().counts_of_number == (type != Type::UInt64));
  radix.Defer(keys.size());
  std::map<Cell, uint64_t> expected;
  for (const auto& key : keys) ++expected[key];
  for (size_t first = 0; first < keys.size(); first += kBatchRows) {
    const auto input = FixtureBatch(schema, {{keys.begin() + first, keys.begin() + std::min(keys.size(), first + kBatchRows)}});
    if (!first) {
      GroupContext own;
      own.Init(&resource, plan);
      AccumulateGroups(scratch, plan, Columns(input), 0, input.num_rows(), {}, *own.state);
      CHECK(radix.FlushLocalGroupState(0, own));
    } else {
      CHECK(radix.ScatterBatch(first / kBatchRows % contexts, scratch, Columns(input), 0, input.num_rows(), {}, 4 * kBatchRows).empty());
    }
  }
  CHECK(radix.Deferring());
  for (size_t worker = 0; worker < contexts; ++worker) radix.FinishWorkerFlush(worker);
  std::pmr::vector<std::byte> held(&resource);
  if (free) held.reserve(budget->state()->Room() - *free);
  // The best groups first. Without a limit all are as good.
  const auto better = [&](const std::pair<Cell, uint64_t>& a, const std::pair<Cell, uint64_t>& b) {
    if (!limit) return false;
    if (limit->having && limit->having.Accepts(a.second) != limit->having.Accepts(b.second)) return limit->having.Accepts(a.second);
    if (limit->column) return limit->descending ? a.second > b.second : a.second < b.second;
    if (!a.first || !b.first) return a.first && !b.first;
    return limit->descending ? *a.first > *b.first : *a.first < *b.first;
  };
  size_t made = 0;
  std::vector<std::pair<Cell, uint64_t>> kept;
  for (size_t p = 0; p < kPartitions; ++p) {
    // In steps that are smaller than the table and than the groups from before.
    while (!radix.DrainPartitionFinal(p, 50, limit ? &*limit : nullptr)) {}
    auto& state = *radix.targets()[p].state;
    if (p) made += state.size();
    // Only numbers that can be among the best become groups, and the arrays have room for just these. If they grew, the last
    // ones would lie beside the table for a time.
    const bool only_best = limit && limit->column && limit->descending && !limit->having && !free;
    if (p && only_best && type != Type::UInt64) CHECK(state.ReservedBytes() <= (state.size() + 1) * (sizeof(int64_t) + 1 + sizeof(Accumulator)));
    while (limit && !state.KeepTopK(*limit)) {}
    if (limit) state.ShrinkToFit();
    for (size_t id = 0; id < state.size(); ++id) {
      const Cell key = state.Valid(id)[0] ? Cell(state.Key(id)[0]) : Cell();
      for (size_t a = 0; a < values.size(); ++a) CHECK(state.accumulators()[id * values.size() + a].count == expected.at(key));
      kept.emplace_back(key, expected.at(key));
    }
  }
  std::vector<std::pair<Cell, uint64_t>> all(expected.begin(), expected.end());
  CHECK((std::set(kept.begin(), kept.end()).size() == kept.size()));
  std::ranges::stable_sort(all, better);
  std::ranges::stable_sort(kept, better);
  size_t rows = limit ? std::min<size_t>(limit->rows, all.size()) : all.size();
  if (limit && limit->keep_ties) while (rows < all.size() && !better(all[rows - 1], all[rows])) ++rows;
  CHECK(kept.size() >= rows);
  // Of groups that are as good any may be kept.
  for (size_t i = 0; i < rows; ++i) CHECK(!better(all[i], kept[i]) && !better(kept[i], all[i]));
  if (limit && limit->keep_ties)
    for (size_t i = 0; i < rows; ++i) CHECK(std::ranges::find(kept, all[i]) != kept.end());
  return made;
}

// Most rows have a number of their own. The others share a few hundred, among them the least and the greatest one, and NULL.
std::vector<Cell> Keys(int64_t least, int64_t greatest, uint64_t seed) {
  std::mt19937_64 random(seed);
  std::vector<Cell> keys;
  for (size_t i = 0; i < kBatches * kBatchRows; ++i) {
    const auto frequent = static_cast<int64_t>(random() % (random() % 300 + 1));
    keys.push_back(random() % 4 ? Cell(static_cast<int64_t>(random() % 2'000'000'000)) : frequent == 0 ? Cell()
                   : frequent == 1 ? least : frequent == 2 ? greatest : frequent);
  }
  return keys;
}

void NumbersOfEachType() {
  const auto keys = [](int64_t least, int64_t greatest) { return Keys(least, greatest, 7); };
  const std::vector<Expr> count{CountRows()};
  CHECK(Counts(Type::Int64, count, {}, keys(INT64_MIN, INT64_MAX)) > kBatches * kBatchRows / 2);
  Counts(Type::Int32, count, {}, keys(INT32_MIN, INT32_MAX));
  Counts(Type::UInt32, count, {}, keys(0, UINT32_MAX));
  Counts(Type::Date32, count, {}, keys(INT32_MIN, INT32_MAX));
  Counts(Type::Timestamp(TimeUnit::Micro), count, {}, keys(INT64_MIN + 1, INT64_MAX));
  Counts(Type::Int64, {}, {}, keys(INT64_MIN, INT64_MAX));  // SELECT DISTINCT
}

// The partitions make few more groups than the query keeps, if it keeps those with the most rows.
void OnlyTheBestBecomeGroups() {
  const auto keys = Keys(INT64_MIN, INT64_MAX, 11);
  const std::vector<Expr> count{CountRows()};
  const size_t all = Counts(Type::Int64, count, {}, keys);
  const GroupTopK most{.column = 1, .rows = 10, .descending = true, .nulls_first = false};
  CHECK(Counts(Type::Int64, count, most, keys) <= kPartitions * (most.rows + 1u));
  auto other = most;
  other.rows = 100;  // Each partition has fewer groups than that with more than one row.
  CHECK(Counts(Type::Int64, count, other, keys) <= kPartitions * (other.rows + 1u));
  other = most;
  other.keep_ties = true;
  CHECK(Counts(Type::Int64, count, other, keys) < all / 10);
  // The others need all groups.
  other.rows = 100;
  CHECK(Counts(Type::Int64, count, other, keys) == all);
  other = most;
  other.descending = false;
  CHECK(Counts(Type::Int64, count, other, keys) == all);
  other = most;
  other.column = 0;
  CHECK(Counts(Type::Int64, count, other, keys) == all);
  other = most;
  other.having = {.constant = 5, .aggregate = 0};
  CHECK(Counts(Type::Int64, count, other, keys) == all);
}

// The table of counts takes more memory than the other one. If there is little, a partition does without it, and so it makes
// all of its groups. Where that begins, and where even that does not fit, depends on how the arrays of the platform grow.
void LittleMemoryIsEnough() {
  const auto keys = Keys(INT64_MIN, INT64_MAX, 5);
  const GroupTopK most{.column = 1, .rows = 10, .descending = true, .nulls_first = false};
  CHECK(Counts(Type::Int64, {CountRows()}, most, keys) < 1000);
  size_t without = 0;
  try {
    for (size_t free = 400 << 10; free; free -= 50 << 10) without = std::max(without, Counts(Type::Int64, {CountRows()}, most, keys, free));
  } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
  CHECK(without > 1000);
}

// More numbers have hundreds of rows than the query keeps. The table does not tell such counts apart when it looks for the
// least one that is needed, so all of them become groups.
void ManyNumbersAreFrequent() {
  std::vector<Cell> keys;
  for (int64_t number = 0; number < kBatches * kBatchRows / 2; ++number) keys.push_back(1'000'000 + number);
  for (int64_t number = 0; number < 60; ++number)
    for (int64_t row = 0; row < 300 + number * 7 % 60 * 4; ++row) keys.push_back(number);
  Counts(Type::Int64, {CountRows()}, GroupTopK{.column = 1, .rows = 2, .descending = true, .nulls_first = false}, keys);
}

// Partitions differ. After the first quarter of the rows, those of the sampled one all have the same number here, and all others
// go on with new ones. So the tables of the others begin far too small.
void ATableCanBeginTooSmall() {
  std::vector<Cell> keys;
  int64_t last = 0;
  for (int64_t number = 1; keys.size() < kBatches * kBatchRows; ++number) {
    const bool sampled = MixRadixHash64(RadixStepHash(0, RadixNumericLaneHash(number, true))) >> 60 == 0;
    if (sampled && keys.size() < kBatches * kBatchRows / 4) last = number;
    keys.push_back(sampled ? last : number);
  }
  Counts(Type::Int64, {CountRows()}, {}, keys);
  // The table grows then, for which it needs a second one. And where all numbers become groups, these lie beside it. The query
  // must not need more memory for that than if all rows become groups with the other lookup.
  PartitionHooks().group_all = true;
  const GroupTopK most{.column = 1, .rows = 10, .descending = true, .nulls_first = false};
  const GroupTopK first{.column = 0, .rows = 10, .descending = true, .nulls_first = false};
  for (const auto& [counts, limit] : {std::pair{1, most}, {4, first}, {0, first}}) {
    std::vector<Expr> values;
    for (int i = 0; i < counts; ++i) values.push_back(CountRows().Alias("n" + std::to_string(i)));
    for (const size_t contexts : {1, 2}) {
      const auto least = [&](const Type& type) {
        size_t free = 300'000;  // More than enough.
        try {
          for (; free > 1000; free = free / 6 * 5) Counts(type, values, limit, keys, free, contexts);
        } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
        return free;
      };
      CHECK(least(Type::Int64) <= least(Type::UInt64));
    }
  }
  PartitionHooks().group_all = false;
}
}  // namespace

int main() try {
  RUN(ATableGrows());
  RUN(TheTableIsARing());
  RUN(NumbersOfEachType());
  RUN(OnlyTheBestBecomeGroups());
  RUN(LittleMemoryIsEnough());
  RUN(ManyNumbersAreFrequent());
  RUN(ATableCanBeginTooSmall());
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
