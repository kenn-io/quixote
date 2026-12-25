// SPDX-License-Identifier: MIT
// When a grouping makes its partitions before a context holds as many groups as its limit.
#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "quixote/query.h"
#include "radix_group.h"
#include "runtime_factory.h"
#include <algorithm>
#include <iostream>

using namespace quixote;
using namespace quixote::detail;
namespace {
constexpr double kManyRows = 1e9;

void TheFirstRowsPredictTheGroups() {
  // 32,768 draws from 40,000 groups hit about 22,400 of them, from 30,000 groups about 19,900.
  CHECK(RadixGroupState::PartitionEarly(22'400, 32'768, kManyRows));
  CHECK(!RadixGroupState::PartitionEarly(19'900, 32'768, kManyRows));
  CHECK(RadixGroupState::PartitionEarly(32'768, 32'768, kManyRows));
  // The same groups never look like more, however many rows repeat them.
  for (uint64_t rows = 65'536; rows < uint64_t{1} << 40; rows *= 2)
    CHECK(!RadixGroupState::PartitionEarly(20'000, rows, kManyRows));
  // Too few groups to tell.
  CHECK(!RadixGroupState::PartitionEarly(16'384, 16'384, kManyRows));
}

void SmallInputsDoNotRepayPartitions() {
  const double enough = RadixGroupState::kEarlyContextRows;
  CHECK(RadixGroupState::PartitionEarly(32'768, 32'768, enough));
  CHECK(!RadixGroupState::PartitionEarly(32'768, 32'768, enough - 1));
}

// Groups `rows` rows by one of `groups` keys on two contexts, checks every
// group, and returns whether the grouping made partitions. `keep` is the share
// of the rows, in percent, that a filter keeps. A source does not say how many rows it has.
bool Partitions(int64_t rows, int64_t groups, int64_t keep = 100, bool source = false) {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"p", Type::Int64, false, {}}}, {}};
  constexpr int64_t batch_rows = 8192, step = 1'000'003;
  // A stride without a common factor visits every key in turn, far from its neighbors.
  const auto key = [&](int64_t row) { return row * 7919 % groups; };
  const auto kept = [&](int64_t row) { return row * 37 % 100 < keep; };
  std::vector<Batch> batches;
  std::vector<int64_t> expected(groups);
  for (int64_t first = 0; first < rows; first += batch_rows) {
    std::vector<Cell> k, p;
    for (int64_t row = first; row < std::min(rows, first + batch_rows); ++row) {
      k.push_back(key(row) * step);
      p.push_back(row * 37 % 100);
      expected[key(row)] += kept(row);
    }
    batches.push_back(FixtureBatch(schema, {k, p}));
  }
  auto runtime = MakeTestRuntime({2, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  const auto table = Table::FromBatches(schema, std::move(batches));
  auto query = source ? session.FromSource(std::make_shared<BatchesSource>(table)) : session.FromTable(table);
  if (keep < 100) query = query.Filter(Col("p").Less(Lit(keep)));
  const auto result = query.GroupBy({Col("k")}, {CountRows().Alias("n")}).Collect({.max_contexts = 2, .profile = true});
  const auto keys = Values(result, 0), counts = Values(result, 1);
  CHECK(keys.size() == size_t(std::ranges::count_if(expected, [](int64_t n) { return n > 0; })));
  for (size_t i = 0; i < keys.size(); ++i) {
    auto& n = expected[*keys[i] / step];
    CHECK(n > 0 && *counts[i] == n);
    n = 0;  // A group comes once.
  }
  const auto profile = result.profile();
  return std::ranges::any_of(profile->spans, [](const TraceSpan& span) { return span.name == "GroupBy.RadixBuild"; });
}

void QueriesPartitionWhenItPays() {
  // The limit of two contexts is 131,072 groups, more than either holds here.
  CHECK(Partitions(200'000, 199'999));
  CHECK(!Partitions(200'000, 17'011));
  CHECK(!Partitions(100'000, 99'991));
  // The rows that a filter drops do not count.
  CHECK(!Partitions(200'000, 199'999, 70));
  CHECK(!Partitions(200'000, 199'999, 100, true));
}
}  // namespace

int main() try {
  TheFirstRowsPredictTheGroups();
  SmallInputsDoNotRepayPartitions();
  QueriesPartitionWhenItPays();
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
