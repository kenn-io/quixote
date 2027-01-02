// SPDX-License-Identifier: MIT
// Groups over keys that are in order but for a few rows. The few go to groups of their own, and after the input to the others.
#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "late_rows.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif

using namespace quixote;
using namespace quixote::detail;
namespace {
// Each thread gets a batch, which is as large as a thread takes at once.
constexpr int64_t kBatchRows = 2'000, kRows = 6 * kBatchRows;
struct Small {
  explicit Small(size_t groups = 100) { PartitionedGroupingActivationGroups() = groups; }
  ~Small() {
    PartitionedGroupingActivationGroups() = 0;
    ReadAheadSettings().step_rows = rows;
  }
  const uint64_t rows = ReadAheadSettings().step_rows.exchange(kBatchRows);
};
using Keys = std::vector<Cell>;

// The keys in order, each so often, with some changes.
Keys InOrder(int64_t rows = kRows, int64_t each = 3) {
  Keys keys;
  for (int64_t r = 0; r < rows; ++r) keys.push_back(r / each * 2 - 1'000);
  return keys;
}
struct Kind {
  const char* name;
  std::function<void(Keys&)> change;
  bool stays;  // Whether the groups stay in order.
};
void MoveSome(Keys& keys, size_t one_in) {
  std::mt19937_64 random(7);
  for (size_t n = keys.size() / one_in / 2; n--;) std::swap(keys[random() % keys.size()], keys[random() % keys.size()]);
}
const std::vector<Kind> kKinds{
    {"two rows swapped", [](Keys& keys) { std::swap(keys[1'111], keys[9'876]); }, true},
    {"one in a hundred moved", [](Keys& keys) { MoveSome(keys, 100); }, true},
    {"at both ends of the batches", [](Keys& keys) { for (size_t b = 0; b + kBatchRows <= keys.size(); b += kBatchRows) keys[b] = -5'000, keys[b + kBatchRows - 1] = 1 << 30, std::swap(keys[b + 500], keys[b + 510]); }, true},
    {"two high ones after each other", [](Keys& keys) { keys[3'000] = keys[3'001] = keys[3'002] = 1 << 30; }, true},
    {"one key in many places", [](Keys& keys) { for (size_t r = 50; r < keys.size(); r += 97) keys[r] = 501; }, true},
    {"keys that nobody else has", [](Keys& keys) { for (size_t r = 50; r < keys.size(); r += 97) keys[r] = static_cast<int64_t>(r % 11) * 1'000 - 20'001; }, true},
    {"two times in order", [](Keys& keys) { for (size_t r = keys.size() / 2; r < keys.size(); ++r) keys[r] = keys[r - keys.size() / 2]; }, false},
    {"the halves swapped", [](Keys& keys) { std::ranges::rotate(keys, keys.begin() + static_cast<ptrdiff_t>(keys.size() / 2)); }, false},
    {"one in ten moved", [](Keys& keys) { MoveSome(keys, 10); }, false},
    {"no order", [](Keys& keys) { std::ranges::shuffle(keys, std::mt19937_64(3)); }, false}};

// The values depend on the row, so that one in the wrong group shows. Sums of these numbers are exact.
Table Rows(const Keys& keys, Type type, int64_t batch_rows = kBatchRows, size_t first = 0) {
  const bool missing = std::ranges::any_of(keys, [](const Cell& key) { return !key; });
  const Schema schema{{{"k", type, missing, {}}, {"v", Type::Int64, false, {}}, {"some", Type::Int64, true, {}}, {"d", Type::Decimal128(12, 2), false, {}}}, {}};
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  std::vector<Batch> batches;
  for (size_t at = 0; at < keys.size(); at += static_cast<size_t>(batch_rows)) {
    std::vector<std::vector<Cell>> cells(4);
    for (size_t r = at; r < std::min(keys.size(), at + static_cast<size_t>(batch_rows)); ++r) {
      const auto v = static_cast<int64_t>((first + r) * 7'919 % 100'003);
      cells[0].push_back(keys[r]), cells[1].push_back(v), cells[2].push_back(v % 3 ? Cell(v % 1'000) : Cell()), cells[3].push_back(v % 777 - 300);
    }
    const auto batch = FixtureBatch(schema, cells);
    std::vector<Column> columns(Columns(batch).begin(), Columns(batch).end());
    for (const size_t c : {0, 1, 3}) if (c || !missing) columns[c].validity = {};
    batches.push_back(MakeBatch(budget, schema, batch.num_rows(), columns));
  }
  return Table::FromBatches(schema, std::move(batches));
}

std::multiset<std::string> Lines(const Table& table) {
  std::multiset<std::string> lines;
  for (const auto& batch : table.batches()) for (uint64_t row = 0; row < batch.num_rows(); ++row) lines.insert(ShowRow(batch, row));
  return lines;
}
bool Did(const Table& result, std::string_view step) {
  return std::ranges::any_of(result.profile()->spans, [&](const TraceSpan& span) { return span.name == step; });
}

const std::vector<std::string> kAggregates{
    "sum(d) AS s", "count(*) AS n", "sum(v) AS s, count(some) AS n", "avg(d) AS a, min(v) AS low, max(some) AS high", "avg(v) AS a, max(v % 100 / 4.0) AS high, sum(some) AS s",
    "min(v::VARCHAR) AS low, max('a long text before ' || v) AS high", "median(v) AS m, count(*) AS n", "round(stddev_pop(v % 64), 6) AS s", "first(v ORDER BY v) AS f", "max(d) AS high, sum(d) AS s"};
const std::vector<std::string> kConditions{"", " HAVING sum(d) > 1", " HAVING sum(d) < 0", " HAVING count(*) > 3", " HAVING avg(d) >= 1 AND count(*) <> 3"};

std::string Sql(const std::string& from, const std::string& aggregates, const std::string& condition = "") {
  return "SELECT k, " + aggregates + " FROM " + from + " GROUP BY k" + condition;
}

// Four contexts take their steps in an order that the seed chooses.
struct Steps {
  Steps() : made(ChosenOrder::Make({4, 1, 512 << 20}, ChosenOrder::Calls::AreSteps)), session(made.first, 384 << 20) {}
  Table Run(const std::string& sql) {
    made.second->Seed(seed++);
    auto query = QueryAccess::StartCollect(session.Sql(sql), {.max_contexts = 4, .profile = true});
    made.second->RunAll();
    auto result = query.Finish();
    made.second->RunAll();
    return result;
  }
  const std::pair<std::shared_ptr<Runtime>, ChosenOrder*> made;
  Session session;
  uint64_t seed = 0;
};

// The late rows go to the others, and no thread merges all groups. If too many are late, or whole parts come again, the groups are divided.
void WhichKeysCountAsInOrder() {
  const Small small;
  Steps steps;
  Session one(MakeTestRuntime({1, 1, 512 << 20}), 384 << 20);
  for (const auto& [name, change, stays] : kKinds)
    for (const auto& type : {Type::Int64, Type::Int32}) {
      auto keys = InOrder();
      change(keys);
      // Counts of keys that are near each other have arrays instead, in which every key has its place.
      if (type == Type::Int64) for (auto& key : keys) *key *= 100'003;
      const auto rows = Rows(keys, type);
      steps.session.RegisterTable("t", rows), one.RegisterTable("t", rows);
      for (const auto& aggregates : {kAggregates[0], kAggregates[3], kAggregates[1]}) {
        if (type == Type::Int32 && aggregates == kAggregates[1]) continue;
        for (int i = 0; i < 4; ++i) {
          const auto sql = Sql("t", aggregates);
          const auto result = steps.Run(sql);
          if (Lines(result) != Lines(one.Sql(sql).Collect())) throw std::runtime_error(std::string("other groups: ") + name);
          if (stays && (!Did(result, "GroupBy.LateRows") || Did(result, "GroupBy.Merge") || Did(result, "GroupBy.RadixBuild"))) throw std::runtime_error(std::string("not in order: ") + name);
          if (!stays && !Did(result, "GroupBy.RadixBuild")) throw std::runtime_error(std::string("no partitions: ") + name);
        }
      }
    }
}

// Groups in order need no merge, also if the batches overlap a little as the files of some days do, and whatever is reduced. With a few
// thousand groups one thread merges them sooner than all can look at them.
void ManyGroupsNeedNoMerge() {
  const Small small(1'000'000);
  ReadAheadSettings().step_rows = 20'000;
  Steps steps;
  Session one(MakeTestRuntime({1, 1, 512 << 20}), 384 << 20);
  for (const int64_t overlap : {0, 800, 10'000}) {
    auto keys = InOrder(120'000, 1);
    for (size_t r = 0; r < keys.size(); ++r) *keys[r] -= static_cast<int64_t>(r) / 20'000 * overlap;
    const auto rows = Rows(keys, Type::Int64, 20'000);
    steps.session.RegisterTable("t", rows), one.RegisterTable("t", rows);
    for (const auto& aggregates : {kAggregates[0], kAggregates[3], kAggregates[5]})
      for (int i = 0; i < 2; ++i) {
        const auto sql = Sql("t", aggregates);
        const auto result = steps.Run(sql);
        if (Lines(result) != Lines(one.Sql(sql).Collect())) throw std::runtime_error("other groups with " + std::to_string(overlap) + ": " + sql);
        if ((Did(result, "GroupBy.LateRows") && !Did(result, "GroupBy.Merge")) != (overlap < 10'000)) throw std::runtime_error(std::to_string(overlap) + ": " + sql);
      }
  }
}

// Of a source nobody knows the order. Here two batches after each other have half of their keys in common, and the next two go on behind them. So
// a context can meet its keys in order although the groups of all have to be merged. Their batches show it in time for partitions.
void BatchesOfASourceShowThatTheyOverlap() {
  const Small small(1'500);
  Steps steps;
  Keys keys;
  for (int64_t r = 0; r < 12 * kBatchRows; ++r) keys.push_back(r / (2 * kBatchRows) * 2 * kBatchRows + r / kBatchRows % 2 * kBatchRows / 2 + r % kBatchRows);
  const auto rows = Rows(keys, Type::Int64);
  Session one(MakeTestRuntime({1, 1, 512 << 20}), 384 << 20);
  one.RegisterTable("t", rows);
  const auto expected = Lines(one.Sql(Sql("t", kAggregates[3])).Collect());
  for (int i = 0; i < 20; ++i) {
    steps.session.RegisterQuery("s", steps.session.FromSource(std::make_shared<BatchesSource>(rows)));
    const auto result = steps.Run(Sql("s", kAggregates[3]));
    CHECK(Lines(result) == expected);
    if (!Did(result, "GroupBy.RadixBuild")) throw std::runtime_error("no partitions, run " + std::to_string(i));
  }
}

void EveryAggregate() {
  const Small small;
  Steps steps;
  Session one(MakeTestRuntime({1, 1, 512 << 20}), 384 << 20);
  for (const auto& kind : kKinds) {
    auto keys = InOrder();
    kind.change(keys);
    const auto rows = Rows(keys, Type::Int64);
    steps.session.RegisterTable("t", rows), one.RegisterTable("t", rows);
    for (const auto& aggregates : kAggregates)
      for (const auto& condition : kConditions) {
        if (!condition.empty() && &aggregates != &kAggregates[0] && &aggregates != &kAggregates[3]) continue;
        const auto sql = Sql("t", aggregates, condition);
        if (Lines(steps.Run(sql)) != Lines(one.Sql(sql).Collect())) throw std::runtime_error(std::string(kind.name) + ": " + sql);
      }
  }
}

#ifdef QUIXOTE_TEST_PARQUET
// Sums from a file are in eight bytes, and groups in order keep them so. Some contexts can have such groups and late rows while another one has
// met its keys in no order. Then all of them go into tables after all.
void FromAFile() {
  const auto directory = MakeTestDirectory("quixote-late-rows");
  const auto file = (directory / "rows.parquet").string();
  auto kinds = kKinds;
  // The row groups have no keys in common, so that groups can be dropped as soon as one ends. A sum can still miss a late row then.
  kinds.push_back({"rows moved inside of their row groups", [](Keys& keys) { for (size_t r = 100; r + 900 < keys.size(); r += 150) if (r / kBatchRows == (r + 900) / kBatchRows) std::swap(keys[r], keys[r + 900]); }, true});
  kinds.push_back({"one batch in no order", [](Keys& keys) { std::swap(keys[700], keys[5'000]), std::ranges::shuffle(keys.end() - kBatchRows, keys.end(), std::mt19937_64(3)); }, false});
  for (const size_t groups : {100, 1'000'000}) {
    const Small small(groups);
    Steps steps;
    Session one(MakeTestRuntime({1, 1, 512 << 20}), 384 << 20);
    EnableParquetSql(steps.session), EnableParquetSql(one);
    for (const auto& kind : kinds) {
      auto keys = InOrder();
      kind.change(keys);
      WriteParquet(one.FromTable(Rows(keys, Type::Int64)), file, {.row_group_rows = kBatchRows, .page_rows = kBatchRows});
      for (const auto& condition : kConditions)
        for (int i = 0; i < 3; ++i) {
          const auto sql = Sql("'" + file + "'", kAggregates[0], condition);
          if (Lines(steps.Run(sql)) != Lines(one.Sql(sql).Collect())) throw std::runtime_error(std::string(kind.name) + ", partitions from " + std::to_string(groups) + ": " + sql);
        }
      CHECK(std::filesystem::remove(file));
    }
  }
  // Each row group has all keys in order, and two batches of them are in one. So only the threads can find that they have the same keys.
  {
    const Small small(300);
    Steps steps;
    EnableParquetSql(steps.session);
    Session one(MakeTestRuntime({1, 1, 512 << 20}), 384 << 20);
    EnableParquetSql(one);
    Keys keys;
    for (int64_t r = 0; r < 4 * kRows; ++r) keys.push_back(r % (2 * kBatchRows) * 5);
    WriteParquet(one.FromTable(Rows(keys, Type::Int64)), file, {.row_group_rows = 2 * kBatchRows, .page_rows = kBatchRows});
    for (const auto& aggregates : {kAggregates[0], kAggregates[3]}) {
      const auto result = steps.Run(Sql("'" + file + "'", aggregates));
      CHECK(Lines(result) == Lines(one.Sql(Sql("'" + file + "'", aggregates)).Collect()));
      CHECK(Did(result, "GroupBy.RadixBuild") && !Did(result, "GroupBy.Merge"));
    }
    CHECK(std::filesystem::remove(file));
  }
  // The sum of a key and its late row can need more than eight bytes.
  {
    const Small small;
    Steps steps;
    EnableParquetSql(steps.session);
    Session one(MakeTestRuntime({1, 1, 512 << 20}), 384 << 20);
    EnableParquetSql(one);
    const std::string large = "(SELECT CASE WHEN r % 1000 = 7 THEN (r + 5000) % 12000 // 10 ELSE r // 10 END AS k, (CASE WHEN r // 4000 % 2 = 0 THEN 1 ELSE -1 END * 950000000000000000)::DECIMAL(18, 0) AS d FROM (SELECT range AS r FROM range(12000)) AS q) AS t";
    WriteParquet(one.Sql("SELECT k, d FROM " + large), file, {.row_group_rows = kBatchRows, .page_rows = kBatchRows});
    for (const std::string condition : {"", " HAVING sum(d) > 9000000000000000000", " HAVING sum(d) < -9000000000000000000"}) {
      const auto sql = Sql("'" + file + "'", kAggregates[0], condition);
      const auto result = steps.Run(sql);
      CHECK(Lines(result) == Lines(one.Sql(sql).Collect()) && result.num_rows() > 0);
    }
    CHECK(std::filesystem::remove(file));
  }
  CHECK(std::filesystem::remove(directory));
}
#endif

Keys RandomKeys(std::mt19937_64& random) {
  const auto upto = [&](int64_t n) { return static_cast<int64_t>(random() % static_cast<uint64_t>(n + 1)); };
  auto keys = InOrder(1 + upto(kRows), 1 + upto(6));
  const auto any = [&] { return static_cast<size_t>(upto(static_cast<int64_t>(keys.size()) - 1)); };
  for (auto changes = upto(3); changes--;)
    switch (random() % 8) {
      case 0: MoveSome(keys, 20 + random() % 300); break;
      case 1: std::swap(keys[any()], keys[any()]); break;
      case 2: keys[any()] = upto(1) ? INT32_MAX : INT32_MIN; break;
      case 3: for (size_t r = any(), key = any(), step = 20 + random() % 200; r < keys.size(); r += step) keys[r] = keys[key]; break;
      case 4: if (const auto from = any(), to = any(); from < to) std::ranges::reverse(keys.begin() + static_cast<ptrdiff_t>(from), keys.begin() + static_cast<ptrdiff_t>(std::min(to, from + 40))); break;
      case 5: if (const auto from = any(); upto(3) == 0) std::ranges::rotate(keys, keys.begin() + static_cast<ptrdiff_t>(from)); break;
      case 6: if (upto(3) == 0) for (auto r = any(); r < keys.size(); ++r) *keys[r] -= upto(1) * 200; break;
      default: if (upto(3) == 0) keys[any()] = {};
    }
  return keys;
}

void RandomRowsHaveTheirGroups() {
#ifdef QUIXOTE_TEST_PARQUET
  const auto directory = MakeTestDirectory("quixote-late-rows");
#endif
  size_t late = 0;
  for (uint64_t seed = 0; seed < 150; ++seed) try {
    std::mt19937_64 random(seed);
    const Small small(1 + random() % 400);
    const auto type = random() % 2 ? Type::Int64 : Type::Int32;
    const auto contexts = 2 + random() % 5;
    auto keys = RandomKeys(random);
    Session many(MakeTestRuntime({contexts, 1, 512 << 20}), 256 << 20), one(MakeTestRuntime({1, 1, 512 << 20}), 256 << 20);
    const auto batch_rows = static_cast<int64_t>(random() % 3 ? kBatchRows : 50 + random() % 1'000);
    std::string from = "t";
    for (auto* session : {&many, &one}) session->RegisterTable("t", Rows(keys, type, batch_rows));
#ifdef QUIXOTE_TEST_PARQUET
    const auto files = random() % 4;
    for (size_t f = 0; f < files; ++f) {
      const auto begin = f * keys.size() / files, end = (f + 1) * keys.size() / files;
      const auto group_rows = static_cast<uint32_t>(300 + random() % 3'000);
      WriteParquet(one.FromTable(Rows(Keys(keys.begin() + static_cast<ptrdiff_t>(begin), keys.begin() + static_cast<ptrdiff_t>(end)), type, kBatchRows, begin)),
                   (directory / (std::to_string(f) + ".parquet")).string(), {.row_group_rows = group_rows, .page_rows = std::min<uint32_t>(group_rows, 1'000)});
    }
    if (files) {
      from = "'" + (directory / "*.parquet").string() + "'";
      EnableParquetSql(many), EnableParquetSql(one);
    }
#endif
    if (random() % 4 == 0) from += " WHERE v % 50 <> 0";
    for (int i = 0; i < 6; ++i) {
      const auto sql = Sql(from, kAggregates[random() % kAggregates.size()], kConditions[random() % kConditions.size()]);
      const auto result = many.Sql(sql).Collect({.max_contexts = contexts, .profile = true});
      if (Lines(result) != Lines(one.Sql(sql).Collect())) throw std::runtime_error("other groups: " + sql);
      late += Did(result, "GroupBy.LateRows");
    }
#ifdef QUIXOTE_TEST_PARQUET
    for (size_t f = 0; f < files; ++f) CHECK(std::filesystem::remove(directory / (std::to_string(f) + ".parquet")));
#endif
  } catch (const std::exception& e) {
    throw std::runtime_error("seed " + std::to_string(seed) + ": " + e.what());
  }
  CHECK(late > 100);
#ifdef QUIXOTE_TEST_PARQUET
  CHECK(std::filesystem::remove(directory));
#endif
}

// What the smallest and the largest keys of row groups say.
void WhatRangesSay() {
  using Ranges = std::vector<std::pair<int64_t, int64_t>>;
  const auto no_order = [](const Ranges& ranges) { return LateRows::FarFromOrder(ranges, std::pmr::get_default_resource()); };
  Ranges sorted, again, overlap, wide;
  for (int64_t g = 0; g < 32; ++g) {
    sorted.push_back({g * 100, g * 100 + 100});
    again.push_back({g % 8 * 100, g % 8 * 100 + 99});
    overlap.push_back({g * 100, g * 100 + 108});
    wide.push_back({g, 3'000 + g});
  }
  CHECK(!no_order({}) && !no_order(sorted) && !no_order(overlap));
  CHECK(no_order(again));
  CHECK(!no_order(wide));  // One row in each is enough for that.
  auto two_wide = sorted;
  two_wide[3].second = 2'500, two_wide[25].first = 300;
  CHECK(!no_order(two_wide));
  std::ranges::rotate(sorted, sorted.begin() + 16);
  CHECK(no_order(sorted));
  CHECK(!no_order({{INT64_MIN, INT64_MAX}, {0, 1}, {2, 3}}) && no_order({{INT64_MIN, INT64_MIN}, {2, 3}, {0, 1}, {INT64_MAX, INT64_MAX}}));
}
}  // namespace

int main() try {
  RUN(WhatRangesSay());
  RUN(WhichKeysCountAsInOrder());
  RUN(ManyGroupsNeedNoMerge());
  RUN(BatchesOfASourceShowThatTheyOverlap());
  RUN(EveryAggregate());
#ifdef QUIXOTE_TEST_PARQUET
  RUN(FromAFile());
#endif
  RUN(RandomRowsHaveTheirGroups());
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
