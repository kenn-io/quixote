// SPDX-License-Identifier: MIT
#include "group_choice.h"
#include "array_fixture.h"
#include "expression.h"
#include "quixote/query.h"
#include <random>
#include <set>

using namespace quixote;
using namespace quixote::detail;

namespace {
// A scan may skip a row, a page or a row group for a key only if no finished
// group with that key passes. Otherwise the group is returned without them.
void ScanKeepsEveryKeyThatPasses(size_t groups, int64_t stride) {
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  BudgetResource resource(budget);
  GroupChoice choice(&resource, plan.keys, groups, 1);
  choice.BindScan(0);
  KernelScratch scratch(&resource);
  std::mt19937_64 random(groups);
  auto draw = [&](size_t rows) {
    std::vector<Cell> keys(rows);
    for (auto& key : keys) key = static_cast<int64_t>(random() % 40'000'000) * stride;
    return keys;
  };
  const auto first = draw(4096);
  const auto chosen = choice.Select(0, scratch, Columns(FixtureBatch(schema, {first})), 0, first.size(), {});
  CHECK(chosen && chosen->size() >= groups);
  const auto& filter = *choice.ScanFilters().front().filter;
  size_t passed = 0;
  for (int batch = 0; batch < 100; ++batch) {
    const auto keys = draw(8192);
    const auto rows = choice.Select(0, scratch, Columns(FixtureBatch(schema, {keys})), 0, keys.size(), {});
    for (const auto row : *rows) CHECK(filter.Contains(*keys[row]) && filter.MayMatchRange(*keys[row], *keys[row]));
    passed += rows->size();
  }
  // Few other keys pass.
  CHECK(passed < 100 * 8192 / 500);
}
}  // namespace

int main() {
  for (const size_t groups : {2u, 10u, 64u, 1000u})
    for (const int64_t stride : {int64_t{1}, int64_t{1000}, int64_t{200'000'000'000}}) ScanKeepsEveryKeyThatPasses(groups, stride);
}
