// SPDX-License-Identifier: MIT
#include <string_view>
#include <map>
#include <set>
#include "array_fixture.h"
#include "batches_source.h"
#include "utf8.h"
#include "give_way.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "quixote/query.h"
#include "quixote/error.h"
#include "pipeline.h"
#include "query.h"
#include "kernels_ext.h"
#include "grouping.h"
#include "distinct_group.h"
#include "radix_group.h"
#include "text_hash.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <latch>
#include <limits>
#include <numeric>
#include <optional>
#include <thread>
#include <tuple>
#include <unordered_set>
#include "test_platform.h"

using namespace quixote;
using Rows = std::vector<std::vector<Cell>>;
Rows SortedRows(const Table& table) {
  Rows rows(table.num_rows());
  for (std::size_t c = 0; c < table.schema().fields.size(); ++c) {
    auto values = Values(table, c);
    for (std::size_t r = 0; r < values.size(); ++r) rows[r].push_back(values[r]);
  }
  std::sort(rows.begin(), rows.end());
  return rows;
}

std::vector<std::vector<std::string>> SortedTextRows(const Table& table);

void NullableTuplesAndExpressions() {
  const Schema schema{{{"k", Type::Int64, true, {{"unit", "key"}}},
                        {"b", Type::Boolean, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const std::vector<std::vector<Cell>> pattern{
      {1, 1, 2, {}, {}, 0, 1, 2}, {1, 1, 0, 0, 0, {}, 0, 0},
      {10, {}, 7, 3, 4, 5, 20, {}}};
  std::vector<std::vector<Cell>> columns(3);
  for (int i = 0; i < 10001; ++i)
    for (int c = 0; c < 3; ++c) columns[c].insert(columns[c].end(), pattern[c].begin(), pattern[c].end());
  auto runtime = MakeTestRuntime({4, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns, 5, true)}));
  auto grouped = query.GroupBy({Col("k").Alias("key"), Col("b")},
      {Col("v").Sum().Alias("s"), Col("v").Count().Alias("n"), CountRows().Alias("rows")});
  const Rows expected{{{}, 0, 70007, 20002, 20002}, {0, {}, 50005, 10001, 10001},
                      {1, 0, 200020, 10001, 10001}, {1, 1, 100010, 10001, 20002},
                      {2, 0, 70007, 10001, 20002}};
  for (std::size_t contexts : {1, 4}) {
    auto result = grouped.Collect({.max_contexts = contexts});
    CHECK(SortedRows(result) == expected);
    CHECK(result.schema().fields[0].metadata == schema.fields[0].metadata);
  }
  auto computed = query.Select({Col("k").Add(Lit(int64_t{1})).Alias("x"), Col("v")})
      .Filter(Col("x").Less(Lit(int64_t{3})))
      .GroupBy({Col("x")}, {Col("v").Add(Lit(int64_t{1})).Sum().Alias("s")});
  CHECK(SortedRows(computed.Collect()) == (Rows{{1, 60006}, {2, 320032}}));
  CHECK(SortedRows(query.GroupBy({Col("k")}, {}).Collect()) == (Rows{{{}}, {0}, {1}, {2}}));
  CHECK(query.Filter(Lit(false)).GroupBy({Col("k")}, {Col("v").Sum()}).Collect().num_rows() == 0);
  CHECK(SortedRows(query.GroupBy({Lit(true).Alias("key")}, {CountRows()}).Collect()) ==
        (Rows{{1, 80008}}));
}

void GroupTopKTiesAcrossSteps() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64}, {"v", Type::Int64}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows(), Col("v").Sum()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  GroupState groups(&resource, plan, &resource);
  auto input = FixtureBatch(schema, {{4, 1, 3, 6, 5, 2, 1, 3, 2, 2}, {0, 10, 9, 0, 0, 1, 11, 9, -1, 2}});
  AccumulateGroups(scratch, plan, Columns(input), 0, input.num_rows(), {}, groups);
  groups.DropLookup();
  // Key 2 wins in the tail. Key 1 then displaces key 3 on the earlier tie.
  const GroupTopK top{1, 2, true, false};
  CHECK(!groups.KeepTopK(top, 2));
  CHECK(groups.KeepTopK(top, 2));
  auto result = Table::FromBatches(plan.schema, {ReduceGroups(budget, &resource, plan, groups, 0, groups.size())});
  CHECK(Values(result, 0) == (std::vector<Cell>{1, 2}));
  CHECK(Values(result, 1) == (std::vector<Cell>{2, 3}));
  CHECK(Values(result, 2) == (std::vector<Cell>{21, 2}));

  groups.Reset();
  AccumulateGroups(scratch, plan, Columns(input), 0, input.num_rows(), {}, groups);
  groups.DropLookup();
  const GroupTopK tied{1, 2, true, false, true};
  while (!groups.KeepTopK(tied, 2)) {}
  auto candidates = Table::FromBatches(plan.schema, {ReduceGroups(budget, &resource, plan, groups, 0, groups.size())});
  CHECK(Values(candidates, 0) == (std::vector<Cell>{1, 3, 2}));
  CHECK(Values(candidates, 2) == (std::vector<Cell>{21, 18, 2}));
}

void NullEmptyOverflowAndBinding() {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime();
  Session session(runtime);
  auto input = session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {{{}, {}, 0, 0}, {{}, {}, std::numeric_limits<int64_t>::max(), 1}})}));
  const auto most = std::numeric_limits<int64_t>::max();
  auto query = input.GroupBy({Col("k")}, {Col("v").Subtract(Lit(int64_t{1})).Sum(), Col("v").Count(), CountRows()});
  CHECK(SortedRows(query.Collect()) == (Rows{{{}, {}, 0, 2}, {0, most - 1, 2, 2}}));
  auto empty = session.FromTable(Table::FromBatches(schema, {})).GroupBy({Col("k")}, {CountRows()});
  CHECK(empty.Collect().num_rows() == 0);
  CHECK(empty.Stream().schema().fields.size() == 2);
  auto rejected = [&](auto operation, ErrorCode code) {
    bool failed = false;
    try { operation(); } catch (const EngineError& e) { CHECK(e.code() == code); failed = true; }
    CHECK(failed);
  };
  rejected([&] { input.GroupBy({Col("k")}, {Col("v").Sum()}).Collect(); }, ErrorCode::Invalid);
  rejected([&] { input.GroupBy({}, {}); }, ErrorCode::Invalid);
  rejected([&] { input.GroupBy({}, {Col("v")}); }, ErrorCode::Invalid);
  rejected([&] { input.GroupBy({}, {CountRows(), Col("v")}); }, ErrorCode::Invalid);
  rejected([&] { input.GroupBy({}, {Lit(int64_t{1})}); }, ErrorCode::Invalid);
  // Without keys all rows are one group, also when there are none.
  const std::vector<Expr> totals{CountRows().Alias("n"), Col("v").Count().Alias("c"), Col("v").Max().Alias("m"), Col("v").CountDistinct().Alias("d")};
  const auto none = session.FromTable(Table::FromBatches(schema, {}));
  for (const auto& of : {std::vector<Expr>(totals.begin(), totals.end() - 1), totals}) {
    std::vector<Cell> all{4, 2, std::numeric_limits<int64_t>::max()}, nothing{0, 0, {}};
    if (of.size() == 4) all.push_back(2), nothing.push_back(0);
    for (const auto& grouped : {input.GroupBy({}, of), input.Select(of)}) CHECK(SortedRows(grouped.Collect()) == Rows{all});
    for (const auto& grouped : {none.GroupBy({}, of), input.Limit(0).GroupBy({}, of), input.Filter(Lit(false)).GroupBy({}, of), none.Select(of)})
      CHECK(SortedRows(grouped.Collect()) == Rows{nothing});
  }
  rejected([&] { input.GroupBy({Col("missing")}, {CountRows()}); }, ErrorCode::Invalid);
  rejected([&] { input.GroupBy({Col("k")}, {Col("v")}); }, ErrorCode::Invalid);
  rejected([&] { input.GroupBy({Col("k").Sum()}, {CountRows()}); }, ErrorCode::Invalid);
  rejected([&] { input.GroupBy({Col("k")}, {CountRows().Alias("k")}); }, ErrorCode::Invalid);
  CHECK(SortedRows(query.Select({Col("k")}).Collect()) == (Rows{{{}}, {0}}));
}

void FilteredMinibatchTail() {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"keep", Type::Boolean, false, {}}}, {}};
  std::vector<Cell> keys, keep;
  for (int i = 0; i < 4106; ++i) {
    keep.push_back(i % 2 == 0);
    if (i % 2) keys.push_back(-17);
    else if (i == 2048 || i == 4098) keys.push_back({});
    else if (i == 2050 || i == 4100) keys.push_back(int64_t{7} << 32);
    else if (i == 4104) keys.push_back(8);
    else keys.push_back(7);
  }
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys, keep}, 5, true)}));
  const auto result = input.Filter(Col("keep")).GroupBy({Col("k")}, {CountRows()}).Collect();
  CHECK(SortedRows(result) == (Rows{{{}, 2}, {7, 2048}, {8, 1}, {int64_t{7} << 32, 2}}));
}

void LargeIntegerGroupsWithNulls() {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}}, {}};
  constexpr int groups = 65536;
  std::vector<Cell> keys, values;
  Rows expected{{{}, 21}, {std::numeric_limits<int64_t>::min(), 9}};
  for (int round = 0; round < 3; ++round) {
    for (int i = 0; i < groups; ++i) {
      keys.push_back((i * 1031) % groups - groups / 2);
      values.push_back(round + 1);
    }
    // Null and zero have the same hash and different group IDs.
    keys.insert(keys.end(), {{}, 0, std::numeric_limits<int64_t>::min()});
    values.insert(values.end(), {7, 1, 3});
  }
  for (int key = -groups / 2; key < groups / 2; ++key) expected.push_back({key, key == 0 ? 9 : 6});
  auto runtime = MakeTestRuntime({2, 1, 96 << 20});
  Session session(runtime, 64 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys, values})}));
  CHECK(SortedRows(input.GroupBy({Col("k")}, {Col("v").Sum()}).Collect()) == expected);
}

// More than eight contexts hold every key, so the merge has one destination
// for each of them and each context frees its own merged input.
void MergeAcrossManyContexts() {
  const Schema schema{{{"a", Type::Int64, false, {}}, {"b", Type::Int64, false, {}},
                       {"v", Type::Int64, false, {}}}, {}};
  constexpr int groups = 8192, batches = 48, contexts = 12;
  std::vector<Batch> input;
  for (int batch = 0; batch < batches; ++batch) {
    std::vector<Cell> a, b, v;
    for (int i = 0; i < groups; ++i) {
      // Each batch visits the keys in a different order.
      const int key = (i * 1031 + batch * 4099) % groups;
      a.push_back(key);
      b.push_back(int64_t{key} * 7 - 3);
      v.push_back(batch + 1);
    }
    input.push_back(FixtureBatch(schema, {a, b, v}));
  }
  Rows expected;
  for (int key = 0; key < groups; ++key)
    expected.push_back({key, int64_t{key} * 7 - 3, batches * (batches + 1) / 2, batches});
  auto runtime = MakeTestRuntime({contexts, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, std::move(input)))
      .GroupBy({Col("a"), Col("b")}, {Col("v").Sum(), CountRows()});
  CHECK(SortedRows(query.Collect({.max_contexts = contexts})) == expected);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A distinct prefix count whose stream is closed after its first batch. The
// merge keeps a second state for each destination; all of it must be released.
void DistinctPrefixStreamClosedEarly() {
  const Schema schema{{{"a", Type::Int64, true, {}}, {"b", Type::Int64, false, {}},
                       {"c", Type::Int64, false, {}}, {"d", Type::Int64, false, {}}}, {}};
  constexpr int n = 90001, rows = 4093;
  std::vector<std::array<Cell, 4>> keys;
  for (int i = 0; i < n; ++i)
    keys.push_back({i % 13 == 0 ? Cell{} : Cell{i % 541}, i % 113, i % 7, i});
  // Change from distinct keys to one repeated key, then revisit the first keys.
  for (int i = 0; i < n; ++i) keys.push_back(keys[17]);
  for (int i = n; i-- > 0;) keys.push_back(keys[i]);
  std::vector<Batch> input;
  for (size_t begin = 0; begin < keys.size(); begin += rows) {
    std::vector<Cell> a, b, c, d;
    for (size_t i = begin; i < std::min(keys.size(), begin + rows); ++i) {
      a.push_back(keys[i][0]); b.push_back(keys[i][1]); c.push_back(keys[i][2]); d.push_back(keys[i][3]);
    }
    input.push_back(FixtureBatch(schema, {a, b, c, d}));
  }
  auto runtime = MakeTestRuntime({8, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  auto query = [&] {
    return session.FromTable(Table::FromBatches(schema, input))
        .Select({Col("a").Cast(Type::Utf8).Alias("a"), Col("b"), Col("c"), Col("d")})
        .GroupBy({Col("a"), Col("b"), Col("c"), Col("d")}, {})
        .GroupBy({Col("a"), Col("b"), Col("c")}, {CountRows()});
  };
  for (int round = 0; round < 8; ++round) {
    {
      auto stream = query().Stream({.max_contexts = 8});
      CHECK(stream.Next());
    }
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  uint64_t groups = 0;
  auto stream = query().Stream({.max_contexts = 8});
  while (auto batch = stream.Next()) groups += batch->num_rows();
  CHECK(groups > 0);
}

// One key, the null one, holds most rows, or 40 keys hold the same number, or most keys come once.
// The tuples of a large key spread over several partitions. Each partition counts some of them and
// the counts must add up. The types decide whether a tuple is packed, hashed or partitioned.
void DistinctCountsOfSkewedKeys() {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"x", Type::Int64, true, {}}, {"y", Type::Int64, true, {}}}, {}};
  enum class Keys { Skewed, Even, Many };
  // COUNT(x) and COUNT(*) over the distinct (k, x), and COUNT(x) and COUNT(y) over (k, x, y).
  using Counts = std::array<int64_t, 4>;
  struct Types { bool text_key, text_value; int64_t offset = 0; size_t pad = 0; };
  auto& activation = quixote::detail::PartitionedGroupingActivationGroups();
  const size_t saved = activation;
  for (const auto keys : {Keys::Skewed, Keys::Even, Keys::Many}) {
    const int64_t rows = keys == Keys::Even ? 12000 : 40000;
    std::vector<Batch> input;
    std::map<Cell, Counts> counts;
    std::set<std::tuple<Cell, Cell>> pairs;
    std::set<std::tuple<Cell, Cell, Cell>> triples;
    for (int64_t begin = 0; begin < rows; begin += 1000) {
      std::vector<Cell> k, x, y;
      for (int64_t i = begin; i < begin + 1000; ++i) {
        k.push_back(keys == Keys::Many ? Cell{i % 36000} : keys == Keys::Skewed && i % 10 < 7 ? Cell{} : Cell{i % 40});
        // One value in nine is null, and all of key 39. One in eight repeats an earlier one.
        x.push_back(i % 9 == 0 || i % 40 == 39 ? Cell{} : Cell{i % 8 == 0 ? i / 80 * 40 + i % 40 : i});
        y.push_back(i % 5 ? Cell{i % 3} : Cell{});
        auto& count = counts[k.back()];
        if (pairs.emplace(k.back(), x.back()).second) { count[0] += x.back().has_value(); ++count[1]; }
        if (triples.emplace(k.back(), x.back(), y.back()).second) { count[2] += x.back().has_value(); count[3] += y.back().has_value(); }
      }
      input.push_back(FixtureBatch(schema, {k, x, y}));
    }
    const auto run = [&](const Types& types) {
      std::array<std::vector<std::vector<std::string>>, 4> expected;
      for (const auto& [key, count] : counts)
        for (size_t n = 0; n < count.size(); ++n)
          expected[n].push_back({!key ? "<NULL>" : (types.text_key ? "S:" : "I:") + std::to_string(*key), "I:" + std::to_string(count[n])});
      for (auto& answer : expected) std::sort(answer.begin(), answer.end());
      // Texts must be in the input: an expression as a key is not packed.
      auto writer = MakeTestRuntime({1, 1, 256 << 20});
      Session texts(writer, 192 << 20);
      auto value = types.text_value ? Col("x").Cast(Type::Utf8) : Col("x").Add(Lit(types.offset));
      if (types.pad) value = value.Concat(LitUtf8(std::string(types.pad, 'x')));
      const auto table = texts.FromTable(Table::FromBatches(schema, input))
          .Select({types.text_key ? Col("k").Cast(Type::Utf8).Alias("k") : Col("k"), value.Alias("x"), Col("y")}).Collect();
      for (const bool spill : {false, true}) {
        const auto spill_dir = MakeTestDirectory("quixote-skewed-counts-spill");
        {
          auto runtime = MakeTestRuntime({4, 1, 256 << 20, spill ? spill_dir : ""});
          // The limit of 96 MiB is small enough that the skewed key fills more than one partition.
          // With 16 MiB the partitions on disk are read back in parallel.
          Session session(runtime, !spill ? 96 << 20 : types.pad ? 16 << 20 : rows / 10'000 << 20);
          for (const size_t groups : {size_t{0}, size_t{16}}) {
            if (groups && (types.offset || types.pad)) continue;
            activation = groups;
            const auto count = [&](std::vector<Expr> distinct, Expr counted) {
              // A source is read by all four contexts. A table of this size would have two.
              return SortedTextRows(session.FromSource(std::make_shared<BatchesSource>(table)).GroupBy(distinct, {})
                                        .GroupBy({Col("k")}, {counted.Alias("n")}).Collect({.max_contexts = 4}));
            };
            CHECK(count({Col("k"), Col("x")}, Col("x").Count()) == expected[0]);
            CHECK((runtime->stats().total_spilled_bytes > 0) == spill);
            if (types.pad || types.offset || (spill && !types.text_key)) continue;
            CHECK(count({Col("k"), Col("x")}, CountRows()) == expected[1]);
            if (spill || !types.text_key || keys == Keys::Many) continue;
            CHECK(count({Col("k"), Col("x"), Col("y")}, Col("x").Count()) == expected[2]);
            CHECK(count({Col("k"), Col("x"), Col("y")}, Col("y").Count()) == expected[3]);
          }
          const auto stats = runtime->stats();
          CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
        }
        std::filesystem::remove_all(spill_dir);
      }
    };
    run({true, false});
    if (keys == Keys::Many) run({true, true, 0, 400});
    if (keys != Keys::Skewed) continue;
    run({false, false});
    run({true, false, int64_t{1} << 40});
  }
  activation = saved;
}

// A distinct count beside a sum keeps each distinct (key, value) once: here one a row, 200,000 in
// all. They fit a limit of 10 MiB in one run, collected or streamed, and never sort. Grouping by
// (key, value) with an accumulator for each group took 16 MiB for the same rows.
void DistinctCountBesideSumFitsTightMemoryInOneRun() {
  auto runtime = MakeTestRuntime({2, 1, 1 << 30});
  Session session(runtime, 512 << 20);
  const Schema schema{{{"k", Type::Int64, true, {}}, {"x", Type::Int64, true, {}}}, {}};
  constexpr int64_t rows = 200000, keys = 50;
  constexpr uint64_t tight = 10 << 20;
  std::vector<Cell> k, x;
  for (int64_t i = 0; i < rows; ++i) {
    k.push_back(i % keys);
    x.push_back(i);
  }
  const auto table = Table::FromBatches(schema, {FixtureBatch(schema, {k, x})});
  const auto grouped = [&](Session& from, const Table& input) {
    return from.FromTable(input).GroupBy({Col("k")},
        {Col("x").CountDistinct().Alias("dx"), Col("x").Sum().Alias("total"), CountRows().Alias("n")});
  };
  auto query = grouped(session, table);
  const auto check = [&](const Table& result) {
    CHECK(result.num_rows() == keys);
    const auto key = Values(result, 0), distinct = Values(result, 1), total = Values(result, 2);
    for (size_t r = 0; r < key.size(); ++r) {
      CHECK(distinct[r] == Cell{rows / keys});
      // The values of key j are j, j + 50, ..., j + 199950.
      CHECK(total[r] == Cell{(rows / keys) * *key[r] + keys * (rows / keys) * (rows / keys - 1) / 2});
    }
  };
  const auto drain = [&](ResultStream& stream) {
    std::vector<Batch> batches;
    while (auto batch = stream.Next()) batches.push_back(std::move(*batch));
    return Table::FromBatches(query.schema(), std::move(batches));
  };
  check(query.Collect({.max_contexts = 2}));
  check(query.Collect({.memory_limit = tight, .max_contexts = 2}));
  {
    auto stream = query.Stream({.memory_limit = tight, .max_contexts = 2});
    // A caller may keep the stream's schema while it reads the stream.
    const Schema& kept = stream.schema();
    const auto result = drain(stream);
    CHECK(kept.fields.size() == 4 && kept.fields[1].name == "dx" && kept.fields[3].name == "n");
    check(result);
  }
  {
    // A wait with time to spare ends when there is a result.
    auto stream = query.Stream({.memory_limit = tight, .max_contexts = 2});
    CHECK(stream.WaitFor(std::chrono::hours{1}));
    check(drain(stream));
    auto collection = detail::QueryAccess::StartCollect(query, {.memory_limit = tight, .max_contexts = 2});
    CHECK(collection.WaitFor(std::chrono::hours{1}));
    check(collection.Finish());
  }
  {
    // The single-pass native distinct plan fits inside the entire runtime budget without sorting.
    auto small = MakeTestRuntime({2, 1, tight});
    Session all(small, tight);
    const auto res = grouped(all, table).Collect({.max_contexts = 2, .profile = true});
    check(res);
    CHECK(res.profile().has_value());
    CHECK(std::ranges::none_of(res.profile()->operators, [](const auto& op) { return op.name == "Sort"; }));
    CHECK(small->stats().working_live_bytes == 0 && small->stats().active_reserved_bytes == 0);
  }
  {
    // A stream releases its input table on Close, not waiting for destruction.
    auto input = session.FromTable(table).Select({Col("k"), Col("x")}).Collect();
    const auto held = runtime->stats().held_bytes;
    CHECK(held > 0);
    auto stream = grouped(session, input).Stream({.max_contexts = 2});
    input = Table::FromBatches(schema, {});
    CHECK(stream.Next());
    stream.Close();
    CHECK(runtime->stats().held_bytes < held);
  }
  // A budget too small for the distinct table still reports ResourceLimit.
  try {
    (void)query.Collect({.memory_limit = 1 << 20, .max_contexts = 2});
    CHECK(false);
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::ResourceLimit);
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void NativePartitionedCountDistinct() {
  using namespace quixote::detail;
  auto has_span = [](const std::optional<QueryProfile>& profile, std::string_view name) {
    if (!profile) return false;
    return std::ranges::any_of(profile->spans, [&](const TraceSpan& s) { return s.name == name; });
  };
  auto has_op = [](const std::optional<QueryProfile>& profile, std::string_view name) {
    if (!profile) return false;
    return std::ranges::any_of(profile->operators, [&](const OperatorProfile& o) { return o.name == name; });
  };

  // 1. Multi-operand high-cardinality COUNT(DISTINCT) (global and grouped),
  //    covering partitioned SwissTable transition (> 8,192 per context by pigeonhole),
  //    L1 duplicate filtering on skewed values, nullable keys/values, strings, and
  //    regular aggregates (Sum, Avg, VarSamp, AnyValue).
  {
    const Schema schema{{
        {"k", Type::Int64, true, {}},
        {"a", Type::Int64, true, {}},
        {"b", Type::Utf8, true, {}},
        {"v", Type::Float64, true, {}},
    }, {}};
    // Even after nulls, the first 12 batches have more than 4 * 8,192 distinct integers.
    constexpr size_t kBatches = 16, kPerBatch = 4096, kDistinctA = 50000, kDistinctB = 45000;
    auto src_ledger = std::make_shared<MemoryLedger>();
    auto src_budget = std::make_shared<QueryBudget>(src_ledger, 128 << 20);
    std::vector<Batch> batches;
    batches.reserve(kBatches);
    for (size_t b = 0; b < kBatches; ++b) {
      auto kbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
      auto kval = MutableBuffer::Allocate(src_budget, (kPerBatch + 7) / 8);
      auto abuf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
      auto aval = MutableBuffer::Allocate(src_budget, (kPerBatch + 7) / 8);
      auto vbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
      auto vval = MutableBuffer::Allocate(src_budget, (kPerBatch + 7) / 8);
      std::memset(kbuf.data(), 0, kbuf.size());
      std::memset(kval.data(), 0, kval.size());
      std::memset(abuf.data(), 0, abuf.size());
      std::memset(aval.data(), 0, aval.size());
      std::memset(vbuf.data(), 0, vbuf.size());
      std::memset(vval.data(), 0, vval.size());
      std::vector<std::optional<std::string>> bs(kPerBatch);
      for (size_t r = 0; r < kPerBatch; ++r) {
        const size_t idx = b * kPerBatch + r;
        const size_t grp = idx % 6;  // 0..4 non-null, 5 = NULL; grp==4 has all-null `a`
        if (grp != 5) {
          const int64_t kv = static_cast<int64_t>(grp);
          std::memcpy(kbuf.data() + r * 8, &kv, 8);
          kval.data()[r / 8] |= std::byte(1u << (r % 8));
        }
        if (grp != 4 && idx % 11 != 0) {
          // Skew the last four batches to exercise the duplicate filter.
          const int64_t av = (b >= 12 && idx % 5 != 0)
              ? int64_t{777}
              : static_cast<int64_t>((idx * 100003ULL) % kDistinctA);
          std::memcpy(abuf.data() + r * 8, &av, 8);
          aval.data()[r / 8] |= std::byte(1u << (r % 8));
        }
        if (idx % 13 != 0) {
          bs[r] = "str-" + std::to_string((idx * 65537ULL) % kDistinctB);
        }
        if (idx % 7 != 0) {
          const double vv = static_cast<double>(static_cast<int64_t>(idx % 23) - 11) * 0.25;
          std::memcpy(vbuf.data() + r * 8, &vv, 8);
          vval.data()[r / 8] |= std::byte(1u << (r % 8));
        }
      }
      auto bcol = MakeStrings(src_budget, kPerBatch, 4, [&](size_t r) -> StringValue {
        return bs[r] ? StringValue(*bs[r]) : std::nullopt;
      });
      std::vector<Column> cols{
          {std::move(kbuf).Freeze(), std::move(kval).Freeze()},
          {std::move(abuf).Freeze(), std::move(aval).Freeze()},
          std::move(bcol),
          {std::move(vbuf).Freeze(), std::move(vval).Freeze()},
      };
      batches.push_back(MakeBatch(src_budget, schema, kPerBatch, cols));
    }
    auto table = Table::FromBatches(schema, std::move(batches));
    auto runtime = MakeTestRuntime({4, 1, 256 << 20});
    Session session(runtime, 192 << 20);

    // Global multi-distinct (K == 0)
    auto make_global = [&] {
      return session.FromTable(table).GroupBy({}, {
          Col("a").CountDistinct().Alias("da"),
          Col("b").CountDistinct().Alias("db"),
          Col("v").Avg().Alias("av"),
          Col("v").VarSamp().Alias("vv"),
          CountRows().Alias("n"),
      });
    };
    const auto g_ref = make_global().Collect({.max_contexts = 1});
    const auto g_par = make_global().Collect({.max_contexts = 4, .profile = true});
    CHECK(has_span(g_par.profile(), "Distinct.Build"));
    CHECK(has_span(g_par.profile(), "Distinct.Drain"));
    CHECK(!has_op(g_par.profile(), "Sort"));
    CHECK(Values(g_par, 0) == Values(g_ref, 0));
    CHECK(Values(g_par, 1) == Values(g_ref, 1));
    CHECK(Values(g_par, 4) == Values(g_ref, 4));

    // Grouped multi-distinct (K == 1, including NULL key and all-null distinct group)
    auto make_grouped = [&] {
      return session.FromTable(table).GroupBy({Col("k")}, {
          Col("a").CountDistinct().Alias("da"),
          Col("b").CountDistinct().Alias("db"),
          Col("v").Sum().Alias("sv"),
          Col("v").VarSamp().Alias("vv"),
          CountRows().Alias("n"),
      });
    };
    const auto ref = make_grouped().Collect({.max_contexts = 1});
    const auto par = make_grouped().Collect({.max_contexts = 4, .profile = true});
    CHECK(has_span(par.profile(), "Distinct.Build"));
    CHECK(has_span(par.profile(), "Distinct.Drain"));
    CHECK(!has_op(par.profile(), "Sort"));
    CHECK(par.num_rows() == 6 && ref.num_rows() == 6);
    auto by_key = [](const Table& t) {
      std::map<std::optional<int64_t>, std::tuple<int64_t, int64_t, int64_t>> m;
      const auto ks = Values(t, 0), das = Values(t, 1), dbs = Values(t, 2), ns = Values(t, 5);
      for (size_t i = 0; i < ks.size(); ++i) m[ks[i]] = {*das[i], *dbs[i], *ns[i]};
      return m;
    };
    const auto par_map = by_key(par);
    CHECK(par_map == by_key(ref));
    CHECK(std::get<0>(par_map.at(int64_t{4})) == 0);  // all-null `a` group has count_distinct = 0
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }

  // 2. Single-run disk spill for BOTH global (K == 0) and grouped (K == 1) multi-COUNT(DISTINCT).
  {
    const auto spill_dir = MakeTestDirectory("quixote-distinct-spill");
    const Schema schema{{
        {"k", Type::Int64, false, {}},
        {"s1", Type::Utf8, false, {}},
        {"s2", Type::Utf8, false, {}},
        {"v", Type::Int64, false, {}},
    }, {}};
    constexpr size_t kBatches = 16, kPerBatch = 4096, kDistinct1 = 40000, kDistinct2 = 20000;
    auto src_ledger = std::make_shared<MemoryLedger>();
    auto src_budget = std::make_shared<QueryBudget>(src_ledger, 128 << 20);
    std::vector<Batch> batches;
    batches.reserve(kBatches);
    for (size_t b = 0; b < kBatches; ++b) {
      auto kbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
      auto vbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
      std::vector<std::string> s1s(kPerBatch), s2s(kPerBatch);
      for (size_t r = 0; r < kPerBatch; ++r) {
        const size_t idx = b * kPerBatch + r;
        const int64_t kv = static_cast<int64_t>(idx % 4);
        const int64_t vv = static_cast<int64_t>(idx % 19);
        std::memcpy(kbuf.data() + r * 8, &kv, 8);
        std::memcpy(vbuf.data() + r * 8, &vv, 8);
        s1s[r] = "distinct-spill-primary-value-" + std::to_string((idx * 100003ULL) % kDistinct1);
        s2s[r] = "distinct-spill-second-value-" + std::to_string((idx * 65537ULL) % kDistinct2);
      }
      auto c1 = MakeStrings(src_budget, kPerBatch, 4, [&](size_t r) -> StringValue { return s1s[r]; });
      auto c2 = MakeStrings(src_budget, kPerBatch, 4, [&](size_t r) -> StringValue { return s2s[r]; });
      std::vector<Column> cols{{std::move(kbuf).Freeze()}, std::move(c1), std::move(c2), {std::move(vbuf).Freeze()}};
      batches.push_back(MakeBatch(src_budget, schema, kPerBatch, cols));
    }
    auto table = Table::FromBatches(schema, std::move(batches));
    auto runtime = MakeTestRuntime({2, 1, 128 << 20, spill_dir});
    Session session(runtime, 96 << 20);

    // Global spill (K == 0)
    auto make_global = [&] {
      return session.FromTable(table).GroupBy({}, {
          Col("s1").CountDistinct().Alias("d1"),
          Col("s2").CountDistinct().Alias("d2"),
          Col("v").Sum().Alias("sv"),
          CountRows().Alias("n"),
      });
    };
    const auto g_ref = make_global().Collect({.memory_limit = 96 << 20, .max_contexts = 1});
    const auto g_spilled = make_global().Collect({.memory_limit = 5 << 20, .max_contexts = 2, .profile = true});
    CHECK(g_spilled.profile() && g_spilled.profile()->total_spilled_bytes > 0);
    CHECK(Values(g_spilled, 0) == Values(g_ref, 0));
    CHECK(Values(g_spilled, 1) == Values(g_ref, 1));
    CHECK(Values(g_spilled, 2) == Values(g_ref, 2));
    CHECK(Values(g_spilled, 3) == Values(g_ref, 3));
    CHECK(runtime->stats().spilled_bytes == 0 && std::filesystem::is_empty(spill_dir));

    // Grouped spill (K == 1)
    auto make_grouped = [&] {
      return session.FromTable(table).GroupBy({Col("k")}, {
          Col("s1").CountDistinct().Alias("d1"),
          Col("s2").CountDistinct().Alias("d2"),
          Col("v").Sum().Alias("sv"),
          CountRows().Alias("n"),
      });
    };
    const auto ref = make_grouped().Collect({.memory_limit = 96 << 20, .max_contexts = 1});
    const auto spilled = make_grouped().Collect({.memory_limit = 6 << 20, .max_contexts = 2, .profile = true});
    CHECK(spilled.profile() && spilled.profile()->total_spilled_bytes > 0);
    CHECK(SortedRows(spilled) == SortedRows(ref));
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    CHECK(runtime->stats().spilled_bytes == 0 && std::filesystem::is_empty(spill_dir));
    std::filesystem::remove_all(spill_dir);
  }
}

// On a single CPU, another query can cancel a reduction partway through
// its set. Submit it after two turns of reduction, before the tail of the
// 20,011 distinct values in this batch can contribute to the result.
void CancelDuringDistinctReduction(const Batch& input) {
  using namespace quixote::detail;
  const GiveWayAtOnce at_once;
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session large(runtime, 8 << 20), small(runtime, 1 << 20);
  auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(input.schema()), {},
      {ExprAccess::SumDistinct(Col("x")), CountRows()}));
  auto channel = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  channel->PushBatch(input);
  channel->finished = true;
  auto invoke = MakePipeline(std::make_shared<Input>(input.schema(), channel), plan, output, false, 1, 8 << 20).invoke;
  std::shared_ptr<QueryState> other;
  size_t calls = 0;
  auto query = RuntimeAccess::Start(large, [&, invoke = std::move(invoke)](QueryState& state, size_t index) {
    const auto result = invoke(state, index);
    // Input, EOF, worker flush and two reduction steps.
    if (++calls == 5) {
      other = RuntimeAccess::Start(small, [&](QueryState&, size_t) {
        large.Cancel();
        return InvokeResult::Finished;
      });
    }
    return output->batch ? InvokeResult::Finished : result;
  });
  bool cancelled = false;
  try { query->Wait(); }
  catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
  CHECK(other);
  other->Wait();
  CHECK(cancelled && !output->batch && calls == 5);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// SUM and AVG of distinct values are reduced from the sets the counts use. Every group
// sees each of 20,011 values twice, so the results have closed forms. The sets are split
// across four contexts in one run and spilled under a tight limit in another, with keys
// and without. The float operand is an expression, and a decimal of 30 digits is kept by
// reference in the sets.
void DistinctSumsAndAveragesSplitAndSpilled() {
  using namespace quixote::detail;
  constexpr int64_t distinct = 20011, keys = 2, rows = 2 * keys * distinct;
  const Schema schema{{{"k", Type::Int64, true, {}}, {"x", Type::Int64, true, {}},
                       {"w", Type::Decimal128(30, 0), true, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t first = 0; first < rows; first += distinct) {
    std::vector<Cell> k, x, w;
    for (int64_t i = first; i < first + distinct; ++i) {
      const int64_t value = i % distinct;
      k.push_back(i % keys);
      x.push_back(value);
      w.push_back(value);
    }
    batches.push_back(FixtureBatch(schema, {k, x, w}));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));
  CancelDuringDistinctReduction(table.batches().front());
  const std::vector<Expr> aggregates{
      ExprAccess::SumDistinct(Col("x")).Alias("sx"), ExprAccess::AvgDistinct(Col("x")).Alias("ax"),
      Col("x").CountDistinct().Alias("cx"),
      ExprAccess::SumDistinct(Col("x").Cast(Type::Float64)).Alias("sf"),
      ExprAccess::AvgDistinct(Col("x").Cast(Type::Float64)).Alias("af"),
      ExprAccess::SumDistinct(Col("w")).Alias("sw"), ExprAccess::AvgDistinct(Col("w")).Alias("aw"),
      Col("x").Sum().Alias("plain"), CountRows().Alias("n")};
  constexpr int64_t total = distinct * (distinct - 1) / 2;
  // The fixture reads a float column as its bits.
  const auto bits = [](double value) { return Cell{std::bit_cast<int64_t>(value)}; };
  const auto check = [&](const Table& result, size_t groups, const Table& reference) {
    CHECK(result.num_rows() == groups);
    const size_t first = groups == 1 ? 0 : 1;
    const int64_t copies = groups == 1 ? 2 * keys : 2;
    for (size_t r = 0; r < groups; ++r) {
      CHECK(Values(result, first)[r] == Cell{total});
      CHECK(Values(result, first + 1)[r] == bits(static_cast<double>(distinct - 1) / 2));
      CHECK(Values(result, first + 2)[r] == Cell{distinct});
      CHECK(Values(result, first + 3)[r] == bits(static_cast<double>(total)));
      CHECK(Values(result, first + 4)[r] == bits(static_cast<double>(distinct - 1) / 2));
      CHECK(Values(result, first + 6)[r] == bits(static_cast<double>(distinct - 1) / 2));
      CHECK(Values(result, first + 7)[r] == Cell{copies * total});
      CHECK(Values(result, first + 8)[r] == Cell{copies * distinct});
    }
    // The wide decimal sum has the same value in every group and in every run.
    CHECK(Values(result, first + 5) == std::vector<Cell>(groups, Values(reference, first + 5)[0]));
  };
  const auto spill_dir = MakeTestDirectory("quixote-distinct-sums-spill");
  {
    auto runtime = MakeTestRuntime({4, 1, 256 << 20, spill_dir});
    Session session(runtime, 128 << 20);
    for (const bool grouped : {false, true}) {
      const auto query = session.FromTable(table).GroupBy(grouped ? std::vector<Expr>{Col("k")} : std::vector<Expr>{},
                                                          aggregates);
      const size_t groups = grouped ? keys : 1;
      const auto reference = query.Collect({.max_contexts = 1});
      check(reference, groups, reference);
      check(query.Collect({.max_contexts = 4}), groups, reference);
      const auto spilled = query.Collect({.memory_limit = 6 << 20, .max_contexts = 2, .profile = true});
      CHECK(spilled.profile() && spilled.profile()->total_spilled_bytes > 0);
      check(spilled, groups, reference);
      CHECK(runtime->stats().spilled_bytes == 0 && std::filesystem::is_empty(spill_dir));
    }
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  std::filesystem::remove_all(spill_dir);
}

// A partition of (k, x) fits, but most tuples need their own group with
// three reductions. Replaying a smaller partition must count every value
// once, including when its duplicate was written in a later flush.
void DistinctSpillWithMostlyUniqueGroups(const std::filesystem::path& spill_dir) {
  using namespace quixote::detail;
  // Use the spill encoder to select just one busy bucket. The hash of
  // the encoded pair depends on the platform's standard library.
  constexpr size_t keys = 1088, fanout = 16, candidates = fanout * keys;
  const Schema schema{{{"k", Type::Int64}, {"x", Type::Int64}}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 8 << 20);
  BudgetResource resource(budget);
  DistinctTable pairs(&resource, std::array{Type::Int64, Type::Int64}, 1);
  std::vector<int64_t> lanes;
  std::vector<uint32_t> hashes;
  for (size_t i = 0; i < candidates; ++i) {
    lanes.insert(lanes.end(), 2, i);
    hashes.push_back(static_cast<uint32_t>(MixDistinctHash64(i)));
  }
  pairs.InsertBatch(lanes, std::vector<uint8_t>(lanes.size(), 1), hashes);
  GroupState::Buckets buckets(fanout, &resource);
  size_t offset = 0;
  const auto frame = pairs.EncodeKeyFrame(budget, GroupState::SpillSchema(BindInput(schema)), offset,
                                          candidates, SIZE_MAX);
  GroupState::PartitionPartials(frame, 0, buckets);
  const auto& bucket = *std::ranges::max_element(buckets, {}, [](const auto& b) { return b.size(); });
  CHECK(bucket.size() >= keys);
  std::vector<Cell> values;
  for (size_t i = 0; i < keys; ++i) values.push_back(pairs.keys()[2 * bucket[i]]);
  for (size_t i = 0; i < keys; i += 64) values.push_back(values[i]);
  std::map<Cell, int64_t> expected;
  for (auto k : values) ++expected[k];
  auto runtime = MakeTestRuntime({1, 1, 16 << 20, spill_dir});
  Session session(runtime, 384 << 10);
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values, values})}))
      .GroupBy({Col("k")}, {Col("x").CountDistinct(), ExprAccess::SumDistinct(Col("x")),
                            ExprAccess::AvgDistinct(Col("x")), CountRows()});
  auto stream = query.Stream({.max_contexts = 1});
  while (auto batch = stream.Next()) {
    auto rows = Table::FromBatches(query.schema(), {*batch});
    auto k = Values(rows, 0), count = Values(rows, 1), sum = Values(rows, 2);
    auto average = Values(rows, 3), plain = Values(rows, 4);
    for (size_t i = 0; i < k.size(); ++i) {
      CHECK(k[i] && plain[i] == expected.at(k[i]));
      expected.erase(k[i]);
      CHECK(count[i] == Cell{1} && sum[i] == k[i]);
      CHECK(average[i] == Cell{std::bit_cast<int64_t>(static_cast<double>(*k[i]))});
    }
  }
  stream.Close();
  CHECK(expected.empty());
  const auto stats = runtime->stats();
  CHECK(stats.total_spilled_bytes > 0 && stats.spilled_bytes == 0);
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  CHECK(std::filesystem::is_empty(spill_dir));
}

// A set that was written out is reduced by group when it is read back, and each group goes
// to the group partitions as a partial with a slot for every aggregate of the plan. With
// 64 other aggregates those partials are many times the size of the set, so they are made
// a number of groups at a time. Made all at once, they did not fit the limit that the same
// query without the distinct count runs in.
void DistinctSetsReadBackBesideManyAggregates(const std::filesystem::path& spill_dir) {
  constexpr int64_t keys = 4000, rows = 2 * keys, pairs = 32;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"x", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t first = 0; first < rows; first += 4000) {
    std::vector<Cell> k, x, v;
    for (int64_t i = first; i < first + 4000; ++i) {
      k.push_back(i % keys);
      x.push_back(i / 2);  // the two rows of a key have two values
      v.push_back(i % 1000);
    }
    batches.push_back(FixtureBatch(schema, {k, x, v}));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));
  std::vector<Expr> aggregates{Col("x").CountDistinct().Alias("dx")};
  for (int64_t j = 0; j < pairs; ++j) {
    aggregates.push_back(Col("v").Add(Lit(j)).Sum().Alias("s" + std::to_string(j)));
    aggregates.push_back(Col("v").Add(Lit(j)).Avg().Alias("a" + std::to_string(j)));
  }
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, spill_dir});
  Session session(runtime, 32 << 20);
  const auto query = session.FromTable(table).GroupBy({Col("k")}, aggregates);
  auto stream = query.Stream({.memory_limit = 2 << 20, .max_contexts = 1});
  std::vector<Batch> out;
  while (auto batch = stream.Next()) out.push_back(std::move(*batch));
  stream.Close();
  const auto result = Table::FromBatches(query.schema(), std::move(out));
  CHECK(result.num_rows() == keys);
  const auto key = Values(result, 0), distinct = Values(result, 1);
  // The two rows of key k have v = k % 1000.
  for (const int64_t j : {int64_t{0}, pairs - 1}) {
    const auto sum = Values(result, 2 + 2 * j), average = Values(result, 3 + 2 * j);
    for (size_t r = 0; r < key.size(); ++r) {
      const int64_t value = *key[r] % 1000 + j;
      CHECK(distinct[r] == Cell{2} && sum[r] == Cell{2 * value});
      CHECK(average[r] == Cell{std::bit_cast<int64_t>(static_cast<double>(value))});
    }
  }
  const auto stats = runtime->stats();
  CHECK(stats.total_spilled_bytes > 0 && stats.spilled_bytes == 0);
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  CHECK(std::filesystem::is_empty(spill_dir));
}

// A context can ask for a finalization task after the last context flushed its
// rows and before that context has listed the tasks. Such a request must not
// use up a task: the query would wait for a task that no context runs.
void DistinctFinalTaskClaimAndResume() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, true, {}}, {"x", Type::Int64, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("x").CountDistinct(), CountRows()});
  // The binder may put the grouping stage below a projection of its results.
  std::shared_ptr<const BoundPlan> group = std::make_shared<BoundPlan>(plan);
  while (group && !DistinctState::HasDistinct(*group)) group = group->upstream;
  CHECK(group);
  const auto storage = DistinctStoragePlan(group);
  const auto operands = DistinctOperands(*group, *storage);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  BudgetResource resource(budget);
  DistinctState distinct(&resource, budget, *group, operands, 2);
  KernelScratch scratch(&resource);
  const auto first = FixtureBatch(schema, {{1, 2, 3}, {10, 20, 30}});
  const auto second = FixtureBatch(schema, {{1, 2, 4, 5, 1}, {10, 21, 40, 50, 11}});
  distinct.IngestBatch(0, scratch, Columns(first), 0, first.num_rows(), {});
  distinct.IngestBatch(1, scratch, Columns(second), 0, second.num_rows(), {});
  for (auto worker = distinct.ClaimEofWorker(); worker != SIZE_MAX; worker = distinct.ClaimEofWorker()) {
    CHECK(distinct.FinishWorkerFlush(worker));
    distinct.MarkWorkerFlushedEof();
  }
  CHECK(distinct.AllEofWorkersFlushed());
  CHECK(distinct.ClaimFinalTask(1) == SIZE_MAX);
  distinct.PrepareFinalTasks();
  distinct.FinalClaim(1) = distinct.ClaimFinalTask(1);
  CHECK(distinct.FinalClaim(1) != SIZE_MAX);
  // The owner merges five tuples, reduces seven distinct pairs and folds
  // five groups. A second claimant must never receive the unfinished task.
  GroupState target(&resource, *storage, &resource);
  size_t turns = 0;
  for (;;) {
    const size_t before = target.size();
    const bool done = distinct.RunFinalStep(1, &target, {}, {}, 2);
    CHECK(target.size() <= before + 2);
    ++turns;
    if (done) break;
    CHECK(distinct.ClaimFinalTask(1) == SIZE_MAX);
  }
  CHECK(turns >= 9 && distinct.MarkFinalTaskDone());
  CHECK(distinct.ClaimFinalTask(1) == SIZE_MAX);
  const auto result = ReduceGroups(budget, &resource, *storage, target, 0, target.size());
  CHECK(SortedRows(Table::FromBatches(result.schema(), {result})) ==
        (Rows{{1, 2, 0}, {2, 2, 0}, {3, 1, 0}, {4, 1, 0}, {5, 1, 0}}));
}

// The inputs of the merge are freed before the first group is emitted, also
// when the merge has fewer destinations than contexts and feeds another stage.
void MergeInputsFreedBeforeOutput() {
  const Schema schema{{{"a", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  // Twelve contexts with 6,000 groups each merge into nine destinations. A
  // key takes about 260 bytes, so each context's input holds about 1.6 MB.
  constexpr int groups = 6000, batches = 48, contexts = 12, key_bytes = 260;
  std::vector<Batch> input;
  for (int batch = 0; batch < batches; ++batch) {
    std::vector<Cell> a, v;
    for (int i = 0; i < groups; ++i) {
      a.push_back((i * 1031 + batch * 4099) % groups);
      v.push_back(1);
    }
    input.push_back(FixtureBatch(schema, {a, v}));
  }
  auto runtime = MakeTestRuntime({contexts, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  uint64_t live = 0;
  {
    auto key = LitUtf8(std::string(key_bytes - 4, 'x')).Concat(Col("a").Cast(Type::Utf8)).Alias("k");
    auto stream = session.FromTable(Table::FromBatches(schema, input))
        .Select({key, Col("v")})
        .GroupBy({Col("k")}, {Col("v").Sum().Alias("total")})
        .Select({Col("k"), Col("total")}).Stream({.max_contexts = contexts});
    CHECK(stream.Next());
    live = runtime->stats().working_live_bytes;
  }
  // The merged groups and the output in flight hold the keys at most about
  // twice. The twelve inputs together hold them twelve times.
  CHECK(live < uint64_t{3} * groups * key_bytes);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void GroupJoinedLabelsAndDecimalPartials() {
  const Schema facts{{{"key", Type::Int64, false, {}}, {"origin", Type::Boolean, true, {}},
                      {"amount", Type::Decimal128(12, 2), false, {}}}, {}};
  const Schema dimension{{{"id", Type::Int64, false, {}}, {"destination", Type::Boolean, false, {}}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  auto movements = session.FromTable(Table::FromBatches(facts, {FixtureBatch(facts,
      {{7, 9, 8, 7, 8, 99}, {0, 0, 1, 1, {}, 1}, {125, -25, 75, 50, -5, 999}}, 7, true)}));
  auto places = session.FromTable(Table::FromBatches(dimension, {
      FixtureBatch(dimension, {{7, 8}, {1, 0}}, 3), FixtureBatch(dimension, {{9}, {1}}, 9)}));

  auto crossing = movements.Join(places, {"key"}, {"id"}, JoinType::Inner)
      .Filter(Col("origin").NotEqual(Col("destination")))
      .GroupBy({Col("destination")}, {Col("amount").Sum()}).Collect();
  CHECK(SortedRows(crossing) == (Rows{{0, 75}, {1, 100}}));

  auto partials = movements.GroupBy({Col("key")}, {Col("amount").Sum().Alias("subtotal")});
  auto totals = partials.Join(places, {"key"}, {"id"}, JoinType::Inner)
      .GroupBy({IfElse(Col("destination"), LitUtf8("east"), LitUtf8("west")).Alias("label")},
               {Col("subtotal").Sum().Alias("total")})
      .Select({Col("label").Equal(LitUtf8("east")).Alias("east"), Col("total")}).Collect();
  CHECK(SortedRows(totals) == (Rows{{0, 70}, {1, 150}}));
}

void SingleKeyGroupingFitsSmallBudget() {
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  std::vector<Cell> keys(32768, 7);
  keys.push_back(8);
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto input = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys})}));
  const auto result = input.GroupBy({Col("k")}, {CountRows()})
      .Collect({.memory_limit = 224 << 10, .max_contexts = 1});
  CHECK(SortedRows(result) == (Rows{{7, 32768}, {8, 1}}));
  CHECK(runtime->stats().working_live_bytes == 0);
}

void DenseCountsUnderBudget() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  auto input = FixtureBatch(schema, {{0, 1, 2, 3, 4, 65535, 131072, 131073, 131074}}, 3, true);
  auto keys = Columns(input)[0];
  keys.validity = {};
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 128 << 10);
  BudgetResource resource(budget);
  {
    GroupState groups(&resource, plan, &resource);
    CHECK(groups.AccumulateDense({&keys, 1}, 0, input.num_rows(), {}, 1 << 20, 64));
    // The middle block has no keys. Merging it must not allocate counters.
    GroupState peer(&resource, plan, &resource);
    CHECK(peer.AccumulateDense({&keys, 1}, 0, input.num_rows(), {}, 1 << 20, 64));
    groups.MergeDistinctWords(peer, GroupState::kDenseBlockWords, GroupState::kDenseBlockWords);
    const auto batch = groups.EmitDistinct(budget, 0, groups.DistinctWords());
    CHECK(SortedRows(Table::FromBatches(batch.schema(), {batch})) ==
          (Rows{{0, 1}, {1, 1}, {2, 1}, {3, 1}, {4, 1}, {65535, 1}, {131072, 1}, {131073, 1}, {131074, 1}}));
    // A repeat must still respect the budget if another operator has
    // claimed the remaining space since the first batch.
    std::pmr::vector<std::byte> held(budget->state()->Available(), &resource);
    bool failed = false;
    try { groups.AccumulateDense({&keys, 1}, 1, 5, {}, 1 << 20, 64); }
    catch (const EngineError& e) { CHECK(e.code() == ErrorCode::ResourceLimit); failed = true; }
    CHECK(failed);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

void DenseCountPartials() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  BudgetResource resource(budget);
  GroupState a(&resource, plan, &resource), b(&resource, plan, &resource);
  auto batch = FixtureBatch(schema, {{0, 1, 65535, 65536, 65537, 120000, 65535, 65536}});
  auto keys = Columns(batch)[0];
  keys.validity = {};
  CHECK(a.AccumulateDense({&keys, 1}, 0, batch.num_rows(), {}, 1 << 20, 64));
  CHECK(b.AccumulateDense({&keys, 1}, 0, batch.num_rows(), {}, 1 << 20, 64));
  // One block switches to counters during input. Its neighbor still has
  // repeats when the writer and the range merge read it.
  auto hot = FixtureBatch(schema, {std::vector<Cell>(256, 1)});
  auto key = Columns(hot)[0];
  key.validity = {};
  for (size_t i = 0; i < 256; ++i)
    CHECK(a.AccumulateDense({&key, 1}, 0, hot.num_rows(), {}, 1 << 20, 64));

  const auto& frame = GroupState::SpillSchema(plan);
  GroupState replay(&resource, plan, &resource);
  size_t position = 0;
  while (position < a.SpillExtent())
    replay.MergePartials(a.EncodePartials(budget, frame, position, 32768, 4096));
  auto rows = ReduceGroups(budget, &resource, plan, replay, 0, replay.size());
  CHECK(SortedRows(Table::FromBatches(rows.schema(), {rows})) ==
        (Rows{{0, 1}, {1, 65537}, {65535, 2}, {65536, 2}, {65537, 1}, {120000, 1}}));

  // Split through the middle of each block. No repeat belongs to two claims.
  b.MergeDistinctWords(a, 0, 512);
  b.MergeDistinctWords(a, 512, 1024);
  b.MergeDistinctWords(a, 1536, 512);
  auto result = b.EmitDistinct(budget, 0, b.DistinctWords());
  CHECK(SortedRows(Table::FromBatches(result.schema(), {result})) ==
        (Rows{{0, 2}, {1, 65538}, {65535, 4}, {65536, 4}, {65537, 2}, {120000, 2}}));
}

// A batch with few rows can have too few groups for its range. They move into arrays with the next large batch.
void DenseCountsAfterASmallBatch() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false}, {"v", Type::Int64, true}}};
  for (const size_t contexts : {1, 64}) for (const bool nulls : {false, true}) {
    const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {nulls ? Col("v").Count() : CountRows()});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    GroupState groups(&resource, plan, &resource);
    const auto add = [&](std::vector<Cell> keys, std::vector<Cell> values) {
      const size_t rows = keys.size();
      const auto batch = FixtureBatch(schema, {std::move(keys), std::move(values)});
      auto columns = std::vector<Column>(Columns(batch).begin(), Columns(batch).end());
      columns[0].validity = {};
      if (groups.AccumulateDense(columns, 0, rows, {}, 8 << 20, contexts)) return true;
      AccumulateGroups(scratch, plan, columns, 0, rows, {}, groups);
      return false;
    };
    // Key 7 has only a NULL, and key 280,000 comes again below.
    CHECK(!add({280'000, 7, 280'000}, {1, {}, 1}));
    CHECK(!add({279'000, 9}, {1, 1}));
    CHECK(groups.size() == 4 && !groups.DistinctWords());
    std::vector<Cell> keys, values;
    for (int64_t i = 0; i < 1200; ++i) {
      keys.push_back(i * 233 + 100);
      values.push_back(1);
    }
    keys.push_back(280'000);
    values.push_back(1);
    CHECK(add(keys, values));
    CHECK(groups.size() == 1204 && groups.DistinctWords());
    CHECK(add({7, 9}, {1, 1}));
    Rows expected{{280'000, 3}, {279'000, 1}, {7, nulls ? 1 : 2}, {9, 2}};
    for (int64_t i = 0; i < 1200; ++i) expected.push_back({i * 233 + 100, 1});
    std::sort(expected.begin(), expected.end());
    const auto batch = groups.EmitDistinct(budget, 0, groups.DistinctWords());
    CHECK(SortedRows(Table::FromBatches(batch.schema(), {batch})) == expected);
  }
}

// Later keys can lie outside of the arrays. These become wider at either end, as long as there are enough groups for the
// new range, and lose no row. Then they still take the narrow arrays of another context.
void DenseCountsGrowWithTheRange() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false}, {"v", Type::Int64, true}}};
  struct Step { int64_t first, step, keys; };
  // The first range is small, and its keys lie in one block of 65,536 or across two, or it already has several blocks.
  for (const Step first : {Step{1'000'074'000, 1, 8000}, {1'000'074'000, 25, 8000}, {60, 1, 8000}, {60, 25, 8000}}) {
    for (const size_t contexts : {1, 64}) for (const int aggregates : {0, 1, 2}) {
      const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, aggregates == 0 ? std::vector<Expr>{} :
          std::vector<Expr>{aggregates == 1 ? CountRows() : Col("v").Count()});
      const auto ledger = std::make_shared<MemoryLedger>();
      auto budget = std::make_shared<QueryBudget>(ledger, 64 << 20);
      BudgetResource resource(budget);
      {
        GroupState groups(&resource, plan, &resource), narrow(&resource, plan, &resource);
        std::map<int64_t, int64_t> expected;
        // The keys come in no order. Each third value is NULL.
        const auto add = [&](GroupState& to, const Step& s, int times = 1) {
          std::vector<Cell> keys, values;
          for (int64_t i = 0; i < s.keys; ++i) {
            keys.push_back(s.first + i * 607 % s.keys * s.step);
            values.push_back(i % 3 == 2 ? Cell{} : Cell{1});
            expected[*keys.back()] += aggregates == 2 && i % 3 == 2 ? 0 : times;
          }
          const auto batch = FixtureBatch(schema, {std::move(keys), std::move(values)});
          auto columns = std::vector<Column>(Columns(batch).begin(), Columns(batch).end());
          columns[0].validity = {};
          for (int i = 0; i < times; ++i)
            CHECK(to.AccumulateDense(columns, 0, s.keys, {}, 16 << 20, contexts));
        };
        for (auto* to : {&groups, &narrow}) {
          add(*to, first);
          // One key has more rows than 16 bits can count.
          add(*to, {first.first, 0, 100}, 1500);
        }
        const auto words = groups.DistinctWords();
        add(groups, {first.first + 200'000, 20, 8009});
        const auto wider = groups.DistinctWords();
        add(groups, {first.first - 150'000, 16, 7993});
        add(groups, first);
        CHECK(words < wider && wider < groups.DistinctWords() && groups.size() == expected.size());
        CHECK(groups.CoversDistinct(narrow) && !narrow.CoversDistinct(groups));
        groups.MergeDistinctWords(narrow, 0, 3000);
        groups.MergeDistinctWords(narrow, 3000, groups.DistinctWords() - 3000);
        const auto batch = groups.EmitDistinct(budget, 0, groups.DistinctWords());
        Rows rows;
        for (const auto& [key, count] : expected) rows.push_back(aggregates ? std::vector<Cell>{key, count} : std::vector<Cell>{key});
        CHECK(SortedRows(Table::FromBatches(batch.schema(), {batch})) == rows);
      }
      CHECK(ledger->stats().working_live_bytes == 0);
    }
  }
}

// Wider arrays must be worth their memory, and there must be room for them. Without them every group is still there.
void DenseCountsStayNarrow() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  for (const size_t contexts : {1, 64}) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 8 << 20);
    BudgetResource resource(budget);
    // Starts arrays for 8,000 keys from `from`, and says whether they take the others.
    const auto takes = [&](int64_t from, const std::vector<Cell>& others, uint64_t wider_limit = 4 << 20, size_t held = 0) {
      GroupState groups(&resource, plan, &resource);
      const auto add = [&](const std::vector<Cell>& keys, uint64_t limit, std::optional<uint64_t> wider = {}) {
        const auto batch = FixtureBatch(schema, {keys});
        auto column = Columns(batch)[0];
        column.validity = {};
        return groups.AccumulateDense({&column, 1}, 0, keys.size(), {}, limit, contexts, 0, wider);
      };
      std::vector<Cell> keys;
      for (int64_t i = 0; i < 8000; ++i) keys.push_back(from + i * 607 % 8000 * 25);
      // The limit for arrays that start is just enough for these.
      CHECK(add(keys, 600 << 10) && groups.size() == 8000);
      const auto words = groups.DistinctWords();
      bool taken = false;
      {
        std::pmr::vector<std::byte> block(held, &resource);
        try { taken = add(others, 600 << 10, wider_limit); }
        catch (const EngineError& e) { CHECK(held && e.code() == ErrorCode::ResourceLimit); }
      }
      CHECK(taken ? groups.DistinctWords() > words : groups.DistinctWords() == words && groups.size() == 8000);
      if (!taken) {
        const auto batch = groups.EmitDistinct(budget, 0, words);
        CHECK(batch.num_rows() == 8000);
      }
      return taken;
    };
    CHECK(takes(0, {300'001, 300'000}) && takes(0, {-1, 5}));
    // The keys only grow. Contexts that append them need no arrays and no merge.
    CHECK(!takes(0, {300'000, 300'000, 300'001}));
    // Too few keys for the range are not worth it, and neither are two of them far away.
    CHECK(!takes(0, {1'040'001, 1'040'000}) && !takes(0, {100'000'000'000, 5}));
    CHECK(!takes(0, {INT64_MAX, INT64_MIN}) && !takes(INT64_MAX - 200'000, {5, 4}));
    CHECK(!takes(0, {300'001, 300'000}, 1 << 20));
    // The memory can also be gone before the arrays get it.
    CHECK(!takes(0, {300'001, 300'000}, 4 << 20, budget->state()->Available() - (contexts == 1 ? 700 << 10 : 40 << 10)));
  }
}

// Arrays take memory for every key in the range. Two keys far apart must not get any, however many rows they have. Keys
// that go on filling a range get them as soon as there are enough, but only if there are enough rows too.
void DenseCountsNeedEnoughGroups() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false}}};
  for (const bool count : {true, false}) {
    const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, count ? std::vector<Expr>{CountRows()} : std::vector<Expr>{});
    const auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 1 << 30);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    GroupState sparse(&resource, plan, &resource), filling(&resource, plan, &resource), once(&resource, plan, &resource);
    const auto add = [&](GroupState& groups, const std::vector<Cell>& keys, uint64_t input_rows = 0, size_t contexts = 1) {
      const auto batch = FixtureBatch(schema, {keys});
      auto column = Columns(batch)[0];
      column.validity = {};
      if (groups.AccumulateDense({&column, 1}, 0, keys.size(), {}, 512 << 20, contexts, input_rows)) return true;
      AccumulateGroups(scratch, plan, {&column, 1}, 0, keys.size(), {}, groups);
      return false;
    };
    for (const size_t rows : {2, 8192, 8192, 8192}) {
      std::vector<Cell> two;
      for (size_t i = 0; i < rows; ++i) two.push_back(i % 2 ? 100'000'000 : 0);
      CHECK(!add(sparse, two));
    }
    CHECK(sparse.size() == 2 && ledger->stats().peak_working_bytes < 1 << 20);
    // A thousand new keys in each batch, in a range that needs nearly two thousand. It also needs 7,700 rows with counters
    // and 7,500 without. If each key comes once, there are 5,000.
    std::vector<bool> arrays;
    for (int64_t batch = 0; batch < 5; ++batch) {
      std::vector<Cell> keys, often;
      for (int64_t i = 0; i < 1000; ++i) keys.push_back((batch * 1000 + i) * 7919 % 5000 * (count ? 200 : 1600));
      for (const auto& key : keys) often.insert(often.end(), 32, key);
      arrays.push_back(add(filling, often));
      CHECK(!add(once, keys));
    }
    CHECK(arrays == (std::vector<bool>{false, false, true, true, true}) && filling.size() == 5000 && filling.DistinctWords());
    // So many different keys in the first rows promise enough groups, if enough rows are to come.
    // Many contexts have no counters at first and need fewer groups and rows for them.
    std::vector<Cell> keys;
    for (int64_t i = 0; i < 1000; ++i) keys.push_back(i * (count ? 1000 : 8000));
    const auto at_once = [&](uint64_t input_rows, size_t contexts) {
      GroupState groups(&resource, plan, &resource);
      return add(groups, keys, input_rows, contexts);
    };
    CHECK(!at_once(7'000, 1) && at_once(8'000, 1));
    CHECK(!count || (!at_once(20'000, 16) && at_once(21'000, 16)));
    CHECK(at_once(0, 17) == count);
    // The same promise is worth nothing if the keys come in turn: the next batch lies beyond the range.
    for (const int64_t stride : {1237, 1}) {
      keys.clear();
      for (int64_t i = 0; i < 4096; ++i) keys.push_back(i * stride % 4096 * (count ? 1000 : 8000));
      CHECK(at_once(10'000'000, 1) == (stride != 1));
    }
    keys.resize(1000);
    // Two rows promise nothing, whatever is to come. Arrays for the range between them would be too small for the rest.
    GroupState late(&resource, plan, &resource);
    CHECK(!add(late, {304'000, 600'000}, 1'000'000) && add(late, keys, 1'000'000) && late.size() == 1000);
  }
}

// The arrays have no place for a NULL key, which is a group of its own beside zero.
void DenseCountsNeverTakeANullKey() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, true}}};
  for (const bool count : {false, true}) {
    const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, count ? std::vector<Expr>{CountRows()} : std::vector<Expr>{});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    GroupState groups(&resource, plan, &resource);
    const auto add = [&](const std::vector<Cell>& keys) {
      const auto batch = FixtureBatch(schema, {keys});
      auto column = Columns(batch)[0];
      if (std::ranges::none_of(keys, [](const Cell& key) { return !key; })) column.validity = {};
      if (groups.AccumulateDense({&column, 1}, 0, keys.size(), {}, 8 << 20, 1)) return true;
      AccumulateGroups(scratch, plan, {&column, 1}, 0, keys.size(), {}, groups);
      return false;
    };
    // The one with the NULL is smaller than the first, which has too few groups for its range.
    CHECK(!add({280'000, 5, 270'000}));
    CHECK(!add({{}, 0}));
    std::vector<Cell> many;
    for (int64_t i = 0; i < 1200; ++i) many.push_back(i * 233);
    CHECK(!add(many));
    CHECK(groups.size() == 3 + 2 + 1199 && !groups.DistinctWords());
    const auto rows = SortedRows(Table::FromBatches(plan.schema, {ReduceGroups(budget, &resource, plan, groups, 0, groups.size())}));
    CHECK(std::ranges::count_if(rows, [](const auto& row) { return !row[0]; }) == 1);
    if (count) CHECK(std::ranges::find(rows, std::vector<Cell>{0, 2}) != rows.end());
  }
}

// A count of more than 16 bits would need memory beside the arrays, so its hash table stays.
void DenseCountsNeverTakeALargeCount() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  for (const int64_t batches : {728, 729}) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    GroupState groups(&resource, plan, &resource);
    const auto add = [&](const std::vector<Cell>& keys) {
      const auto batch = FixtureBatch(schema, {keys});
      auto column = Columns(batch)[0];
      column.validity = {};
      if (groups.AccumulateDense({&column, 1}, 0, keys.size(), {}, 8 << 20, 1)) return true;
      AccumulateGroups(scratch, plan, {&column, 1}, 0, keys.size(), {}, groups);
      return false;
    };
    // Two groups are too few for this range, and 90 of the 91 rows have the same key.
    std::vector<Cell> few(91, 5), many;
    few[0] = 280'000;
    for (int64_t i = 0; i < batches; ++i) CHECK(!add(few));
    for (int64_t i = 0; i < 1200; ++i) many.push_back(i * 233 + 1);
    const bool fits = batches * 90 <= UINT16_MAX;
    CHECK(add(many) == fits && (groups.DistinctWords() != 0) == fits);
    CHECK(groups.size() == 1202);
    const auto rows = fits ? groups.EmitDistinct(budget, 0, groups.DistinctWords())
                           : ReduceGroups(budget, &resource, plan, groups, 0, groups.size());
    const auto sorted = SortedRows(Table::FromBatches(rows.schema(), {rows}));
    CHECK(sorted[0] == (std::vector<Cell>{1, 1}) && sorted[1] == (std::vector<Cell>{5, batches * 90}));
    CHECK(sorted.back() == (std::vector<Cell>{280'000, batches}));
  }
}

// At the end, a context that only had small batches gives its groups to the arrays of another.
void DenseCountsTakeAHashTable() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, true}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  for (const size_t contexts : {1, 64}) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    const auto hashed = [&](const std::vector<Cell>& keys, int times) {
      auto state = std::make_unique<GroupState>(&resource, plan, &resource);
      const auto batch = FixtureBatch(schema, {keys});
      for (int i = 0; i < times; ++i) AccumulateGroups(scratch, plan, Columns(batch), 0, keys.size(), {}, *state);
      return state;
    };
    GroupState dense(&resource, plan, &resource);
    std::vector<Cell> many(12, 140000);
    many[0] = 5000;
    many[1] = many[2] = 5001;
    const auto batch = FixtureBatch(schema, {many});
    auto keys = Columns(batch)[0];
    keys.validity = {};
    CHECK(dense.AccumulateDense({&keys, 1}, 0, batch.num_rows(), {}, 8 << 20, contexts));
    // The array starts at zero and has 2^18 places.
    for (const std::vector<Cell>& outside : {std::vector<Cell>{5000, {}}, {-1}, {1 << 18}})
      CHECK(!dense.FitsDense(*hashed(outside, 1)));
    const auto few = hashed({5001, 262143, 0}, 65535);
    CHECK(dense.FitsDense(*few));
    dense.AddToDense(*few);
    dense.AddToDense(*few);
    const auto result = dense.EmitDistinct(budget, 0, dense.DistinctWords());
    CHECK(SortedRows(Table::FromBatches(result.schema(), {result})) ==
          (Rows{{0, 131070}, {5000, 1}, {5001, 131072}, {140000, 9}, {262143, 131070}}));
  }
}

// A block of counters takes 128 KiB. A group that comes from a hash table with one row needs only its bit, and the block
// lists a few further rows.
void DenseCountsListTheRowsOfAHashTable() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false}, {"v", Type::Int64, true}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").Count()});
  const auto add = [&](size_t limit, const std::vector<Cell>& keys, const std::vector<Cell>& values, int times) {
    auto input_budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    BudgetResource input_resource(input_budget);
    KernelScratch scratch(&input_resource);
    GroupState hashed(&input_resource, plan, &input_resource);
    const auto rows = FixtureBatch(schema, {keys, values});
    for (int i = 0; i < times; ++i) AccumulateGroups(scratch, plan, Columns(rows), 0, keys.size(), {}, hashed);

    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit);
    BudgetResource resource(budget);
    GroupState dense(&resource, plan, &resource);
    const auto first = FixtureBatch(schema, {{0, 65536, 131072, 262143}, {1, 1, 1, 1}});
    auto columns = std::vector<Column>(Columns(first).begin(), Columns(first).end());
    columns[0].validity = {};
    CHECK(dense.AccumulateDense(columns, 0, first.num_rows(), {}, 8 << 20, 64) && dense.FitsDense(hashed));
    dense.AddToDense(hashed);
    CHECK(dense.AccumulateDense(columns, 0, first.num_rows(), {}, 8 << 20, 64));
    const auto result = dense.EmitDistinct(input_budget, 0, dense.DistinctWords());
    return SortedRows(Table::FromBatches(result.schema(), {result}));
  };
  // Each of the four blocks gets a group, but there is only memory for the counters of one, which the result needs.
  CHECK(add(256 << 10, {0, 0, 0, 70000, 131072, 200000, 200000}, {1, 1, 1, 1, 1, 1, 1}, 1) ==
        (Rows{{0, 5}, {65536, 2}, {70000, 1}, {131072, 3}, {200000, 2}, {262143, 2}}));
  // A group without a value is no row, and its bit would count as one. A block lists 16,384 rows at most.
  CHECK(add(1 << 20, {0, 5, 65537, 131072, 200000}, {{}, {}, {}, 1, 1}, 16384) ==
        (Rows{{0, 2}, {5, 0}, {65536, 2}, {65537, 0}, {131072, 16386}, {200000, 16384}, {262143, 2}}));
}

void DenseDistinctAcrossWideBatches() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  std::vector<Cell> keys(32768);
  for (size_t batch = 0; batch < 16; ++batch) {
    for (size_t i = 0; i < keys.size(); ++i)
      keys[i] = int64_t((i * 47 + batch) % 131071) * 11 - 770000;
    auto fixture = FixtureBatch(schema, {keys});
    auto column = Columns(fixture).front();
    column.validity = {};
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    batches.push_back(MakeBatch(budget, schema, keys.size(), {&column, 1}));
  }
  auto runtime = MakeTestRuntime({4, 1, 32 << 20});
  Session session(runtime, 12 << 20);
  const auto query = session.FromTable(Table::FromBatches(schema, batches)).GroupBy({Col("k")}, {});
  {
    auto stream = query.Stream({.max_contexts = 4});
    const auto first = stream.Next();
    CHECK(first && first->num_rows() > 0 && first->num_rows() <= 32768);
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  auto actual = Values(query.Collect({.max_contexts = 4}));
  std::sort(actual.begin(), actual.end());
  std::vector<Cell> expected;
  for (const auto& batch : batches) {
    const auto values = Values(Table::FromBatches(schema, {batch}));
    expected.insert(expected.end(), values.begin(), values.end());
  }
  std::sort(expected.begin(), expected.end());
  expected.erase(std::unique(expected.begin(), expected.end()), expected.end());
  CHECK(actual == expected);
}

// The arrays hand on their keys in order, in batches of 32,768 at most. A wide range with few keys gives no more batches
// than its keys need.
void DenseBatchesFollowTheKeys() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  // 40,000 keys in a row, and then one in 100 up to a million. The rows have them in no order.
  std::vector<int64_t> expected;
  for (int64_t k = 0; k < 40'000; ++k) expected.push_back(k);
  for (int64_t k = 40'000; k < 1'000'000; k += 100) expected.push_back(k);
  std::vector<Batch> batches;
  for (size_t first = 0; first < 4; ++first) {
    std::vector<Cell> keys;
    for (size_t i = first; i < expected.size(); i += 4) keys.push_back(expected[i * 7919 % expected.size()]);
    const auto fixture = FixtureBatch(schema, {keys});
    auto column = Columns(fixture)[0];
    column.validity = {};
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    batches.push_back(MakeBatch(budget, schema, keys.size(), {&column, 1}));
  }
  auto runtime = MakeTestRuntime({4, 1, 64 << 20});
  Session session(runtime, 48 << 20);
  const auto input = session.FromTable(Table::FromBatches(schema, batches));
  for (const size_t contexts : {1, 2}) {
    for (const bool count : {false, true}) {
      auto stream = input.GroupBy({Col("k")}, count ? std::vector<Expr>{CountRows()} : std::vector<Expr>{})
                        .Stream({.max_contexts = contexts});
      std::vector<size_t> sizes;
      std::vector<int64_t> keys;
      while (const auto batch = stream.Next()) {
        sizes.push_back(batch->num_rows());
        const auto table = Table::FromBatches(batch->schema(), {*batch});
        for (const auto& key : Values(table)) keys.push_back(key.value());
        CHECK(!count || Values(table, 1) == std::vector<Cell>(batch->num_rows(), 1));
      }
      CHECK(keys == expected);
      // 32,768 numbers always make a batch. After that it goes on up to 16,384 keys, in steps of so many numbers with one
      // context, and of twice as many with several.
      CHECK(sizes == (contexts == 1 ? std::vector<size_t>{32'768, 16'335, 497} : std::vector<size_t>{32'768, 7'488, 9'344}));
    }
  }
  // With little memory a batch takes fewer keys. This is enough for 8,192 of them, but not for 16,384.
  std::vector<Cell> sparse;
  for (int64_t k = 0; k < 20'000; ++k) sparse.push_back(4 * k);
  const auto fixture = FixtureBatch(schema, {sparse});
  auto column = Columns(fixture)[0];
  column.validity = {};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  auto stream = session.FromTable(Table::FromBatches(schema, {MakeBatch(budget, schema, sparse.size(), {&column, 1})}))
                    .GroupBy({Col("k")}, {}).Stream({.memory_limit = 130 << 10, .max_contexts = 1});
  size_t rows = 0;
  while (const auto batch = stream.Next()) rows += batch->num_rows();
  CHECK(rows == 20'000);
}

void GrowthStreamingAndBudget() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  std::vector<Batch> input;
  for (int batch = 0; batch < 17; ++batch) {
    std::vector<Cell> keys, values;
    const auto count = batch == 16 ? 1 : 4096;
    for (int i = 0; i < count; ++i) {
      keys.push_back(int64_t(batch * 4096 + i) << 32);
      values.push_back(1);
    }
    input.push_back(FixtureBatch(schema, {keys, values}));
  }
  std::vector<Batch> held;
  Schema result_schema;
  {
    auto runtime = MakeTestRuntime({1, 1, 32 << 20});
    Session session(runtime, 24 << 20);
    auto source = session.FromTable(Table::FromBatches(schema, input));
    auto query = source.GroupBy({Col("k")}, {Col("v").Sum(), CountRows()});
    CHECK(Values(source.Select({Col("v").Sum()}).Collect({.memory_limit = 256 << 10})) ==
          (std::vector<Cell>{65537}));
    bool failed = false;
    try { query.Collect({.memory_limit = 256 << 10}); }
    catch (const EngineError& e) { CHECK(e.code() == ErrorCode::ResourceLimit); failed = true; }
    CHECK(failed && runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
    auto stream = query.Stream({.max_contexts = 4});
    result_schema = stream.schema();
    while (auto batch = stream.Next()) {
      CHECK(batch->num_rows() <= 32768);
      held.push_back(*batch);
      // Progress while grouped output waits for this caller's next pull.
      CHECK(Values(source.Select({CountRows()}).Collect({.memory_limit = 1 << 20})) ==
            (std::vector<Cell>{65537}));
    }
    CHECK(held.size() >= 3);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  auto rows = SortedRows(Table::FromBatches(result_schema, std::move(held)));
  CHECK(rows.size() == 65537);
  for (std::size_t i = 0; i < rows.size(); ++i)
    CHECK(rows[i] == (std::vector<Cell>{int64_t(i) << 32, 1, 1}));
}

class PausedSource : public BatchSource {
 public:
  explicit PausedSource(Batch batch, bool fail) : batch_(std::move(batch)), fail_(fail) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override {
    if (calls_++ == 0) return batch_;
    if (fail_) throw EngineError(ErrorCode::IO, "grouping source failed");
    entered.count_down();
    release_.wait();
    return {};
  }
  void RequestCancel() noexcept override { if (!cancelled_.exchange(true)) release_.count_down(); }
  std::latch entered{1};
 private:
  Batch batch_;
  bool fail_;
  int calls_ = 0;
  std::latch release_{1};
  std::atomic<bool> cancelled_{false};
};

void FailureAndCancellation() {
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  for (bool fail : {false, true}) {
    Session session(runtime, 1 << 20);
    auto source = std::make_shared<PausedSource>(FixtureBatch(schema, {{1, 2, 1}}), fail);
    auto stream = session.FromSource(source).GroupBy({Col("k")}, {CountRows()}).Stream();
    if (!fail) { source->entered.wait(); session.Cancel(); }
    bool failed = false;
    try { stream.Next(); }
    catch (const EngineError& e) {
      CHECK(e.code() == (fail ? ErrorCode::IO : ErrorCode::Cancelled)); failed = true;
    }
    CHECK(failed);
    stream.Close();
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
}

// A query with distinct aggregates that fails or is cancelled while its input is open gives
// up its sets and its groups. With a spill directory the sets allocate from the spill's
// memory, so they must go before it: a sanitizer run reports the sets freed after it.
void DistinctFailureAndCancellation(const std::filesystem::path& spill_dir) {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"x", Type::Int64, false, {}}}, {}};
  for (const bool spill : {false, true}) {
    auto runtime = spill ? MakeTestRuntime({1, 1, 8 << 20, spill_dir}) : MakeTestRuntime({1, 1, 8 << 20});
    for (const bool keys : {false, true}) {
      for (const bool fail : {false, true}) {
        Session session(runtime, 4 << 20);
        auto source = std::make_shared<PausedSource>(FixtureBatch(schema, {{1, 1, 2}, {10, 10, 20}}), fail);
        auto stream = session.FromSource(source)
            .GroupBy(keys ? std::vector<Expr>{Col("k")} : std::vector<Expr>{},
                     {Col("x").CountDistinct().Alias("dx"), detail::ExprAccess::SumDistinct(Col("x")).Alias("sx"),
                      Col("x").Sum().Alias("total")})
            .Stream({.max_contexts = 1});
        // The first batch has been grouped when the source is asked for the second.
        if (!fail) { source->entered.wait(); session.Cancel(); }
        bool failed = false;
        try { stream.Next(); }
        catch (const EngineError& e) {
          CHECK(e.code() == (fail ? ErrorCode::IO : ErrorCode::Cancelled)); failed = true;
        }
        CHECK(failed);
        stream.Close();
        const auto stats = runtime->stats();
        CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
      }
    }
    CHECK(!spill || std::filesystem::is_empty(spill_dir));
  }
}

// Without keys, a context keeps the strings and the moments of its aggregates beside its
// accumulators. A distinct count beside them writes its sets to disk in the middle of the
// input, and the other aggregates must still hold what they had when more rows arrive.
void ScalarAggregatesKeepTheirStorageWhenDistinctSetsSpill(const std::filesystem::path& spill_dir) {
  using namespace quixote::detail;
  const Schema numbers{{{"x", Type::Int64, false, {}}, {"m", Type::Int64, false, {}}}, {}};
  const Schema schema{{{"x", Type::Int64, false, {}}, {"m", Type::Int64, false, {}}, {"s", Type::Utf8, false, {}}}, {}};
  constexpr int64_t kBatches = 24, kPerBatch = 4096, kRows = kBatches * kPerBatch;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 64 << 20);
  const auto name = [](int64_t i) {
    auto digits = std::to_string((i * 31) % 997);
    return "name-" + std::string(4 - digits.size(), '0') + digits;
  };
  std::vector<Batch> batches;
  double sum = 0, squares = 0;
  for (int64_t b = 0; b < kBatches; ++b) {
    std::vector<Cell> x, m;
    for (int64_t i = b * kPerBatch; i < (b + 1) * kPerBatch; ++i) {
      x.push_back(i);  // every row has its own value: the set is what outgrows the limit
      m.push_back(i % 101);
      sum += static_cast<double>(i % 101);
      squares += static_cast<double>((i % 101) * (i % 101));
    }
    const auto fixed = FixtureBatch(numbers, {x, m});
    const auto text = MakeStrings(budget, kPerBatch, 4, [&](size_t r) -> StringValue {
      static thread_local std::string held;
      held = name(b * kPerBatch + static_cast<int64_t>(r));
      return StringValue(held);
    });
    std::vector<Column> columns{Columns(fixed)[0], Columns(fixed)[1], text};
    batches.push_back(MakeBatch(budget, schema, kPerBatch, columns));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));
  const double variance = (squares - sum * sum / kRows) / (kRows - 1);
  auto runtime = MakeTestRuntime({2, 1, 256 << 20, spill_dir});
  Session session(runtime, 128 << 20);
  const auto query = session.FromTable(table).GroupBy({},
      {Col("x").CountDistinct().Alias("dx"), Col("m").Cast(Type::Float64).VarSamp().Alias("var"),
       Col("s").Min().Alias("lo"), Col("s").Max().Alias("hi"), Col("s").AnyValue().Alias("any"),
       CountRows().Alias("n")});
  const auto check = [&](const Table& result) {
    CHECK(result.num_rows() == 1);
    CHECK(Values(result, 0) == std::vector<Cell>{kRows} && Values(result, 5) == std::vector<Cell>{kRows});
    const double var = std::bit_cast<double>(*Values(result, 1)[0]);
    CHECK(std::abs(var - variance) <= 1e-9 * variance);
    const auto& columns = Columns(result.batches()[0]);
    CHECK(StringAt(columns[2], 0) == StringValue("name-0000"));
    CHECK(StringAt(columns[3], 0) == StringValue("name-0996"));
    const auto any = StringAt(columns[4], 0);
    CHECK(any && any->size() == 9 && any->starts_with("name-"));
  };
  check(query.Collect({.max_contexts = 1}));
  for (const size_t contexts : {1, 2}) {
    const auto spilled = query.Collect({.memory_limit = 3 << 20, .max_contexts = contexts, .profile = true});
    CHECK(spilled.profile() && spilled.profile()->total_spilled_bytes > 0);
    check(spilled);
  }
  const auto stats = runtime->stats();
  CHECK(stats.spilled_bytes == 0 && stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  CHECK(std::filesystem::is_empty(spill_dir));
}

// Two contexts scan the same keys. Additional contexts have no input rows.
struct MergeInput : quixote::detail::ScanPlan {
  Batch batch;
  mutable std::atomic<int> finished{0};
  explicit MergeInput(Batch value) : batch(std::move(value)) {}
  const Schema& schema() const override { return batch.schema(); }
  struct State : quixote::detail::ScanState {
    const MergeInput& input;
    std::array<uint64_t, 2> positions{};
    std::array<quixote::detail::Column, 2> columns;
    explicit State(const MergeInput& input) : input(input) {}
    std::optional<std::span<const quixote::detail::Column>> BorrowOutput(std::size_t, uint32_t) override {
      return {};
    }
    quixote::detail::ScanResult Next(quixote::detail::QueryState&, std::size_t index, uint64_t max_rows, quixote::detail::ScanWork&) override {
      using namespace quixote::detail;
      if (index >= positions.size()) { ++input.finished; return {ScanStatus::Finished, {}, 0, 0}; }
      auto& position = positions[index];
      if (position == input.batch.num_rows()) { ++input.finished; return {ScanStatus::Finished, {}, 0, 0}; }
      const auto rows = std::min(max_rows, input.batch.num_rows() - position);
      columns[index] = Columns(input.batch)[0];
      columns[index].offset += position;
      const auto ordinal = index * input.batch.num_rows() + position;
      position += rows;
      return {ScanStatus::Ready, {&columns[index], 1}, rows, ordinal};
    }
    quixote::detail::ScanOutput Hydrate(std::size_t, uint32_t, std::span<const uint32_t>) override {
      throw std::runtime_error("unfiltered grouping requested hydration");
    }
  };
  std::unique_ptr<quixote::detail::ScanState> Open(std::shared_ptr<quixote::detail::QueryBudget>,
      const quixote::detail::ScanProjection&, std::size_t contexts,
      std::span<const quixote::detail::ScanKeyFilter>) const override {
    CHECK(contexts >= 2);
    return std::make_unique<State>(*this);
  }
};

// Hold the input distribution fixed and take memory away only after both
// contexts finish scanning. The first spill frame must still fit.
void SpillAtGroupMerge() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  constexpr int64_t sums = 8;
  std::vector<Expr> aggregates;
  for (int64_t j = 0; j < sums; ++j)
    aggregates.push_back(Col("k").Add(Lit(j)).Sum().Alias("s" + std::to_string(j)));
  std::vector<Cell> keys;
  Rows expected;
  // Just over a power of two, so the projected merge needs another doubling.
  for (int64_t i = 0; i < 257; ++i) {
    const auto key = i << 20;
    keys.emplace_back(key);
    expected.push_back({key});
    for (int64_t j = 0; j < sums; ++j) expected.back().push_back(2 * (key + j));
  }
  const auto path = MakeTestDirectory("quixote-group-merge");
  constexpr size_t limit = 1 << 20, headroom = 96 << 10;
  for (bool pressure : {false, true}) {
    // One worker runs both contexts, so only one invocation can see the transition.
    auto runtime = MakeTestRuntime({1, 1, 8 << 20, path});
    Session session(runtime, limit);
    auto input = std::make_shared<MergeInput>(FixtureBatch(schema, {keys}));
    auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, aggregates));
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(input), plan, output, true, 2, limit).invoke;
    bool merging = false;
    auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
      MutableBuffer held;
      if (!merging && input->finished == 2) {
        merging = true;
        CHECK(runtime->stats().total_spilled_bytes == 0);
        if (pressure) {
          const auto used = state.budget()->state()->Used();
          CHECK(used + headroom < limit);
          held = MutableBuffer::Allocate(state.budget(), limit - used - headroom);
        }
      }
      const auto result = invoke(state, index);
      return output->table ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, 2);
    query->Wait();
    CHECK(merging && output->table && SortedRows(*output->table) == expected);
    CHECK((runtime->stats().total_spilled_bytes > 0) == pressure);
    CHECK(runtime->stats().spilled_bytes == 0 && std::filesystem::is_empty(path));
  }
  CHECK(std::filesystem::remove(path));
}

// Each context scans one batch of its own. The first one gets it in large pieces, and the others in small ones.
struct BatchPerContext : quixote::detail::ScanPlan {
  static constexpr uint64_t small_rows = 12, all_rows = UINT64_MAX;
  std::vector<Batch> batches;
  const uint64_t later_rows;  // at once, for all contexts but the first
  mutable std::atomic<size_t> finished{0};
  explicit BatchPerContext(std::vector<Batch> value, uint64_t later_rows = small_rows) : batches(std::move(value)), later_rows(later_rows) {}
  const Schema& schema() const override { return batches[0].schema(); }
  struct State : quixote::detail::ScanState {
    const BatchPerContext& input;
    std::vector<uint64_t> positions;
    std::vector<std::vector<quixote::detail::Column>> columns;
    const std::vector<size_t> outputs;  // the columns to hand out, in this order
    State(const BatchPerContext& input, std::vector<size_t> outputs)
        : input(input), positions(input.batches.size()), columns(input.batches.size()), outputs(std::move(outputs)) {}
    std::optional<std::span<const quixote::detail::Column>> BorrowOutput(std::size_t, uint32_t) override { return {}; }
    quixote::detail::ScanResult Take(std::size_t index, uint64_t rows) {
      columns[index].clear();
      for (const auto c : outputs) {
        columns[index].push_back(quixote::detail::Columns(input.batches[index])[c]);
        columns[index].back().offset += positions[index];
      }
      const auto first = std::exchange(positions[index], positions[index] + rows);
      return {quixote::detail::ScanStatus::Ready, columns[index], rows, (index << 32) + first};
    }
    quixote::detail::ScanResult Next(quixote::detail::QueryState&, std::size_t index, uint64_t max_rows,
                                     quixote::detail::ScanWork&) override {
      using namespace quixote::detail;
      const auto& batch = input.batches[index];
      auto& position = positions[index];
      if (position == batch.num_rows()) { ++input.finished; return {ScanStatus::Finished, {}, 0, 0}; }
      return Take(index, std::min(index ? std::min(max_rows, input.later_rows) : max_rows, batch.num_rows() - position));
    }
    quixote::detail::ScanOutput Hydrate(std::size_t, uint32_t, std::span<const uint32_t>) override {
      throw std::runtime_error("unfiltered grouping requested hydration");
    }
  };
  std::unique_ptr<quixote::detail::ScanState> Open(std::shared_ptr<quixote::detail::QueryBudget>,
      const quixote::detail::ScanProjection& projection, std::size_t contexts,
      std::span<const quixote::detail::ScanKeyFilter>) const override {
    CHECK(contexts == batches.size());
    return std::make_unique<State>(*this, projection.outputs);
  }
};

// One context has a batch that is large enough for arrays, and each of the others small ones. Their groups go into
// those arrays at the end, whose keys come out in order. With many contexts that takes blocks of counters for 65,536
// keys each, and each group can need an entry for a count that has more than 16 bits. If there is no memory for all
// that, the groups are written to disk instead.
void SmallBatchesAtGroupMerge() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const auto path = MakeTestDirectory("quixote-small-batches");
  constexpr size_t limit = 96 << 20, headroom = 96 << 10;
  struct Case { size_t contexts, small_batches; bool to_disk; };
  for (const auto [contexts, small_batches, to_disk] : {Case{3, 1, false}, Case{3, 48, true}, Case{24, 1, true}}) {
    std::vector<Batch> batches;
    std::map<int64_t, int64_t> counts;
    for (size_t context = 0; context < contexts; ++context) {
      std::vector<Cell> keys(context ? small_batches * BatchPerContext::small_rows : 8000);
      for (size_t i = 0; i < keys.size(); ++i) {
        // Both ends of the range are in the first batch, so that a small one has too few rows for it.
        keys[i] = i == 0 ? 1 : i == 1 ? 300'000 : int64_t((i * 7919 + context * 104'729) % 300'000 + 1);
        ++counts[*keys[i]];
      }
      const auto fixture = FixtureBatch(schema, {keys});
      auto column = Columns(fixture)[0];
      column.validity = {};
      auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
      batches.push_back(MakeBatch(budget, schema, keys.size(), {&column, 1}));
    }
    Rows expected;
    for (const auto& [key, count] : counts) expected.push_back({key, count});
    for (const bool pressure : {false, true}) {
      auto runtime = MakeTestRuntime({1, 1, 128 << 20, path});
      Session session(runtime, limit);
      auto input = std::make_shared<BatchPerContext>(batches);
      auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
      auto output = std::make_shared<OutputState>();
      auto invoke = MakePipeline(std::make_shared<Input>(input), plan, output, true, contexts, limit).invoke;
      bool merging = false;
      auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
        MutableBuffer held;
        if (!merging && input->finished == contexts) {
          merging = true;
          const auto used = state.budget()->state()->Used();
          CHECK(used + headroom < limit);
          if (pressure) held = MutableBuffer::Allocate(state.budget(), limit - used - headroom);
        }
        const auto result = invoke(state, index);
        return output->table ? InvokeResult::Finished : result;
      }, {}, [output] { output->Fail(); }, contexts);
      query->Wait();
      CHECK(merging && output->table);
      CHECK(SortedRows(*output->table) == expected);
      Rows unsorted;  // Only arrays give their keys in order.
      for (const auto& batch : output->table->batches()) {
        const auto k = ColumnVector(Type::Int64, Columns(batch)[0], 0), c = ColumnVector(Type::Int64, Columns(batch)[1], 0);
        for (uint64_t r = 0; r < batch.num_rows(); ++r)
          unsorted.push_back({static_cast<int64_t>(ReadLane(k, r)), static_cast<int64_t>(ReadLane(c, r))});
      }
      CHECK((runtime->stats().total_spilled_bytes > 0) == (pressure && to_disk));
      if (!pressure || !to_disk) CHECK(unsorted == expected);
      CHECK(runtime->stats().spilled_bytes == 0 && std::filesystem::is_empty(path));
    }
  }
  CHECK(std::filesystem::remove(path));
}

// Each context scans keys that fit arrays. Then all get a key at the same time that does not. If `mixed`, only every second
// context has such keys. The others begin when these have arrays, and have keys for a hash table. They take many small batches,
// and ask after each whether to start partitions, also while the arrays meet their late key. Nobody waits after the first
// batches, because with little memory a context can have to write its groups to disk, and then it waits for all others.
struct LateKeys : BatchPerContext {
  mutable std::latch late, arrays;
  const bool mixed;
  LateKeys(std::vector<Batch> value, bool mixed)
      : BatchPerContext(std::move(value)), late(static_cast<ptrdiff_t>(batches.size())), arrays(static_cast<ptrdiff_t>(batches.size() / 2)), mixed(mixed) {}
  struct State : BatchPerContext::State {
    const LateKeys& keys;
    std::vector<size_t> calls;
    State(const LateKeys& input, std::vector<size_t> outputs)
        : BatchPerContext::State(input, std::move(outputs)), keys(input), calls(input.batches.size()) {}
    quixote::detail::ScanResult Next(quixote::detail::QueryState&, std::size_t index, uint64_t max_rows,
                                     quixote::detail::ScanWork&) override {
      using namespace quixote::detail;
      const auto& batch = input.batches[index];
      auto& position = positions[index];
      if (position == batch.num_rows()) { ++input.finished; return {ScanStatus::Finished, {}, 0, 0}; }
      const bool sparse = keys.mixed && index % 2;
      const auto before = sparse ? 0 : batch.num_rows() - 1;
      if (keys.mixed && !sparse && ++calls[index] == 2) keys.arrays.arrive_and_wait();
      if (sparse && !position) keys.arrays.wait();
      if (position == before && !keys.mixed) keys.late.arrive_and_wait();
      return Take(index, position < before ? std::min(max_rows, before - position) : std::min({max_rows, uint64_t{10}, batch.num_rows() - position}));
    }
  };
  std::unique_ptr<quixote::detail::ScanState> Open(std::shared_ptr<quixote::detail::QueryBudget>,
      const quixote::detail::ScanProjection& projection, std::size_t contexts,
      std::span<const quixote::detail::ScanKeyFilter>) const override {
    CHECK(contexts == batches.size());
    return std::make_unique<State>(*this, projection.outputs);
  }
};

// Arrays that meet a key outside of their range become a hash table many times their size, or they go to disk. If all
// contexts decide at the same time, each sees the same free memory, and it is not enough for all of them. In the mixed cases
// the other contexts want to start partitions meanwhile, which must wait while a context has arrays or puts them aside.
void LateKeysShareTheMemory() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const auto path = MakeTestDirectory("quixote-late-keys");
  constexpr size_t contexts = 4;
  constexpr int64_t groups = 40'000;
  std::vector<Batch> batches, all_dense;
  for (size_t context = 0; context < 2 * contexts; ++context) {
    // First those of the mixed cases.
    const bool sparse = context < contexts && context % 2;
    std::vector<Cell> keys;
    for (int64_t i = 0; i < groups; ++i) keys.push_back(sparse ? i * 7919 % 5000 << 20 : i * 7919 % groups * 4);
    keys.push_back(int64_t{1} << 40);
    const auto fixture = FixtureBatch(schema, {keys});
    auto column = Columns(fixture)[0];
    column.validity = {};
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    (context < contexts ? batches : all_dense).push_back(MakeBatch(budget, schema, keys.size(), {&column, 1}));
  }
  struct Case { bool count; size_t mib; bool mixed = false; };
  // With less memory there would be no arrays, and the groups would go to disk before all contexts have their late key.
  for (const auto [count, mib, mixed] : {Case{false, 4}, {false, 5}, {false, 6}, {false, 8}, {false, 64}, {true, 8}, {true, 10}, {true, 12}, {true, 64},
                                         {false, 2, true}, {false, 3, true}, {false, 6, true}, {false, 64, true}, {true, 6, true}, {true, 12, true}}) {
    const auto saved = PartitionedGroupingActivationGroups().exchange(mixed ? 64 : 0);
    auto runtime = MakeTestRuntime({contexts, 1, 128 << 20, path});
    Session session(runtime, mib << 20);
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(std::make_shared<LateKeys>(mixed ? batches : all_dense, mixed)),
        std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, count ? std::vector<Expr>{CountRows()} : std::vector<Expr>{})), output, true, contexts, mib << 20).invoke;
    auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      std::lock_guard lock(output->mutex);
      return output->table ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, contexts);
    query->Wait();
    PartitionedGroupingActivationGroups() = saved;
    CHECK(output->table && output->table->num_rows() == groups + 1 + (mixed ? 4999 : 0));  // The others have the key 0, too.
    if (count && !mixed) CHECK(Values(*output->table, 1) == std::vector<Cell>(groups + 1, contexts));
    if (count && mixed) {
      const auto counts = Values(*output->table, 1);
      CHECK(std::accumulate(counts.begin(), counts.end(), int64_t{0}, [](int64_t sum, Cell n) { return sum + *n; }) == static_cast<int64_t>(contexts) * (groups + 1));
    }
    if (mib == 64) CHECK(runtime->stats().total_spilled_bytes == 0);
    CHECK(runtime->stats().spilled_bytes == 0 && std::filesystem::is_empty(path));
  }
  CHECK(std::filesystem::remove(path));
}

// The sums of keys in order take little memory, and a table of them several times as much. Here all contexts meet a key out of order
// at the same time, and there is no memory for four tables. Before that, all sums together take 5 MB at most while their arrays double,
// so nobody goes to disk too early and waits there for the others.
void KeysOutOfOrderShareTheMemory() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"d", Type::Decimal128(12, 2), false, {}}}, {}};
  const auto path = MakeTestDirectory("quixote-keys-out-of-order");
  constexpr size_t contexts = 4;
  constexpr int64_t groups = 32'000;
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  auto keys = MutableBuffer::Allocate(budget, (groups + 1) * sizeof(int64_t)), cents = MutableBuffer::Allocate(budget, (groups + 1) * sizeof(int64_t));
  for (int64_t i = 0; i <= groups; ++i) {
    const int64_t key = i < groups ? i : -1;
    std::memcpy(keys.data() + i * sizeof(key), &key, sizeof(key));
    std::memcpy(cents.data() + i * sizeof(key), &i, sizeof(i));
  }
  const std::array columns{Column(std::move(keys).Freeze()), Column(std::move(cents).Freeze(), {}, 0, sizeof(int64_t))};
  const std::vector<Batch> batches(contexts, MakeSinkBatch(budget, schema, groups + 1, columns));
  for (const size_t mib : {14, 64}) {
    const auto runtime = MakeTestRuntime({contexts, 1, 128 << 20, path});
    Session session(runtime, mib << 20);
    session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<LateKeys>(batches, false))));
    const auto sums = session.Sql("SELECT k, sum(d) AS s FROM t GROUP BY k HAVING sum(d) <> 0.04").Collect();
    CHECK(sums.num_rows() == groups);  // All but the key 1, and one that comes late.
    session.RegisterTable("sums", sums);
    const auto wrong = session.Sql("SELECT count(*) AS n FROM sums WHERE s * 100 <> 4 * CASE WHEN k < 0 THEN 32000 ELSE k END").Collect();
    CHECK(Values(wrong, 0) == std::vector<Cell>{0});
    CHECK((runtime->stats().total_spilled_bytes == 0) == (mib == 64));
    CHECK(runtime->stats().spilled_bytes == 0 && std::filesystem::is_empty(path));
  }
  CHECK(std::filesystem::remove(path));
}

// The first 40,000 rows all start a group with a long text, and later rows bring each text twice more. The table of every
// context would get a copy of most texts. So the partitions have to start, although their buffers take much memory as well.
void TextsThatComeBackNeedPartitions() {
  auto runtime = MakeTestRuntime({4, 1, 128 << 20});
  Session session(runtime, 30 << 20);
  const auto table = session.Sql("SELECT count(*) AS n, CAST(sum(c) AS BIGINT) AS c, CAST(sum(length(k)) AS BIGINT) AS l FROM"
                                 " (SELECT rpad(CAST(i % 40000 AS VARCHAR), 300, 'x') AS k, count(*) AS c FROM range(120000) AS r(i) GROUP BY 1) q").Collect();
  CHECK(Values(table, 0) == std::vector<Cell>{40'000} && Values(table, 1) == std::vector<Cell>{120'000} && Values(table, 2) == std::vector<Cell>{12'000'000});
}

void MergeYieldsAndCancels(bool cancel) {
  using namespace quixote::detail;
  const GiveWayAtOnce at_once;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  std::vector<Cell> keys;
  for (int64_t i = 0; i < 98304; ++i) keys.push_back(i);
  auto input = std::make_shared<MergeInput>(FixtureBatch(schema, {keys}));
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 24 << 20);
  auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
  auto output = std::make_shared<OutputState>();
  auto body = MakePipeline(std::make_shared<Input>(input), plan, output, false, 2, 24 << 20).invoke;
  std::latch merged(1), release(1), published(1);
  std::atomic<int> merges{0};
  auto query = RuntimeAccess::Start(session, [&, body = std::move(body)](QueryState& state, std::size_t index) {
    const bool finalizing = index == 0 && input->finished == 2;
    auto status = body(state, index);
    if (finalizing && ++merges == 1) { merged.count_down(); release.wait(); }
    if (finalizing) {
      std::lock_guard lock(output->mutex);
      if (output->batch && !published.try_wait()) published.count_down();
    }
    return status;
  }, {}, [output] { output->Fail(); }, 2);
  merged.wait();
  auto short_query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    CHECK(merges == 1);
    if (cancel) query->Cancel();
    return InvokeResult::Finished;
  }, 1 << 20);
  release.count_down();
  short_query->Wait();
  if (!cancel) {
    published.wait();
    CHECK(merges >= 4);  // Three merge morsels precede the first output batch.
    {
      std::lock_guard lock(output->mutex);
      const auto counts = Values(Table::FromBatches(output->batch->schema(), {*output->batch}), 1);
      CHECK(!counts.empty() && counts.size() <= 32768 &&
            std::all_of(counts.begin(), counts.end(), [](Cell n) { return n == 2; }));
    }
    query->Cancel();
  }
  bool cancelled = false;
  try { query->Wait(); } catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && (!cancel || merges == 1));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// The next stage leaves what the grouping holds out of account when it asks whether memory is short. So the grouping says
// this from its first group on, and less when it has freed them.
void SaysWhatItsGroupsHold(size_t contexts) {
  using namespace quixote::detail;
  constexpr size_t kGroups = 50'000;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  std::vector<Cell> keys(kGroups);
  for (size_t i = 0; i < kGroups; ++i) keys[i] = i;
  auto runtime = MakeTestRuntime({contexts, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
  auto output = std::make_shared<OutputState>();
  output->internal_sink = true;
  auto body = MakePipeline(std::make_shared<Input>(Table::FromBatches(schema, {FixtureBatch(schema, {keys})})), plan, output,
                           false, contexts, 32 << 20).invoke;
  uint64_t first = 0, last = UINT64_MAX;
  size_t rows = 0;
  auto query = RuntimeAccess::Start(session, [&, body = std::move(body)](QueryState& state, size_t index) {
    const auto result = body(state, index);
    std::lock_guard lock(output->mutex);
    if (output->batch) {
      if (!rows) first = output->Held();
      rows += output->batch->num_rows();
      output->batch.reset();
      output->producer_blocked = false;
      output->Notify();
      state.Wake();
      return InvokeResult::Ready;
    }
    // With several contexts, another one can have said it already and still make the first batch.
    CHECK(rows || contexts > 1 || !output->Held());
    if (!output->finished && result != InvokeResult::Finished) return result == InvokeResult::OutputBlocked ? InvokeResult::Ready : result;
    last = std::min(last, output->Held());
    state.Wake();
    return InvokeResult::Finished;
  }, {}, [output] { output->Fail(); }, contexts);
  query->Wait();
  CHECK(rows == kGroups && first >= kGroups * sizeof(int64_t) && last < first / 10);
}

// A median collects the numbers of each group. If several contexts have more of them than fit in one batch, one context copies
// batch after batch without holding a lock, so that the next stage can work on the batch before. That stage takes a batch here
// when the grouping has to wait for it, and keeps them all. The query can be cancelled while more are to come.
void NumbersMergedInSeveralBatches(bool cancel) {
  using namespace quixote::detail;
  constexpr size_t contexts = 3, limit = 192 << 20;
  constexpr int64_t groups = 100, rows = 180'000;  // 4.3 million bytes of numbers. One batch would have at most 4 MiB.
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t first = 0; first < int64_t{contexts} * rows; first += rows) {
    std::vector<Cell> keys, values;
    for (int64_t i = 0; i < rows; ++i) { keys.push_back(i % groups); values.push_back(first + i); }
    batches.push_back(FixtureBatch(schema, {keys, values}));
  }
  auto runtime = MakeTestRuntime({contexts, 1, limit});
  Session session(runtime, limit);
  auto input = std::make_shared<BatchPerContext>(batches, BatchPerContext::all_rows);
  auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {ExprAccess::Store(Op::Collect, Col("v"), 0)}));
  auto output = std::make_shared<OutputState>();
  auto body = MakePipeline(std::make_shared<Input>(input), plan, output, false, contexts, limit).invoke;
  std::vector<Batch> taken;
  std::atomic<bool> stop{false};
  std::latch two_taken(1), cancelled(1);
  auto query = RuntimeAccess::Start(session, [&, body = std::move(body)](QueryState& state, size_t index) {
    if (stop) cancelled.wait();  // Any context may go on with the next batch.
    const auto result = body(state, index);
    {
      std::lock_guard lock(output->mutex);
      if (result != InvokeResult::OutputBlocked || !output->batch) return output->finished ? InvokeResult::Finished : result;
      CHECK(output->producer_blocked);
      taken.push_back(std::move(*output->batch));
      output->batch.reset();
      output->producer_blocked = false;
      output->Notify();
      if (cancel && taken.size() == 2) {
        stop = true;
        two_taken.count_down();
      }
    }
    state.Wake();
    return result;
  }, {}, [output] { output->Fail(); }, contexts);
  if (cancel) {
    two_taken.wait();
    query->Cancel();
    cancelled.count_down();
  }
  bool stopped = false;
  try { query->Wait(); } catch (const EngineError& error) { stopped = error.code() == ErrorCode::Cancelled; }
  CHECK(stopped == cancel);
  CHECK(cancel ? taken.size() >= 2 && taken.size() < 10 : taken.size() > 10);

  // What was taken stays as it was after the contexts are gone.
  std::set<int64_t> seen;
  for (const auto& batch : taken) {
    const auto keys = Values(Table::FromBatches(batch.schema(), {batch}), 0);
    for (size_t i = 0; i < keys.size(); ++i) {
      const auto bytes = StringAt(Columns(batch)[1], i);
      CHECK(bytes && seen.insert(*keys[i]).second);
      std::vector<int64_t> values(bytes->size() / sizeof(int64_t));
      std::memcpy(values.data(), bytes->data(), bytes->size());
      std::ranges::sort(values);
      CHECK(values.size() == contexts * rows / groups);
      for (size_t n = 0; n < values.size(); ++n) CHECK(values[n] == *keys[i] + static_cast<int64_t>(n) * groups);
    }
  }
  CHECK(cancel || seen.size() == groups);
  taken.clear();
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Park the destination owners after they partition their input. The 32,768
// groups to merge have nine destinations, so one of ten contexts is idle.
void IdleMergeContextSleeps() {
  using namespace quixote::detail;
  static Executor* cpu;
  auto runtime = RuntimeAccess::Make({1, 1, 32 << 20}, [](size_t workers) {
    auto pool = MakeTestExecutor(workers);
    cpu = pool.get();
    return pool;
  });
  Session session(runtime, 24 << 20);
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  std::vector<Cell> keys;
  for (int64_t i = 0; i < 32768; ++i) keys.push_back(i);
  auto input = std::make_shared<MergeInput>(FixtureBatch(schema, {keys}));
  auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
  auto output = std::make_shared<OutputState>();
  constexpr size_t contexts = 10;
  auto invoke = MakePipeline(std::make_shared<Input>(input), plan, output, true, contexts, 24 << 20).invoke;
  std::array<bool, contexts> partitioned{};
  bool paused = true;
  int idle_visits = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (paused && partitioned[index]) {
      if (index + 1 < contexts) return InvokeResult::Waiting;
      // Count a spurious dispatch, then let the executor drain in that case too.
      if (++idle_visits > 1) return InvokeResult::Waiting;
    }
    const bool finalizing = input->finished == contexts;
    const auto result = invoke(state, index);
    if (finalizing && result == InvokeResult::Ready) partitioned[index] = true;
    return output->table ? InvokeResult::Finished : result;
  }, {}, {}, contexts);
  cpu->Drain();
  CHECK(idle_visits == 1);
  paused = false;
  query->Wake();
  query->Wait();
  CHECK(output->table && output->table->num_rows() == keys.size());
  const auto counts = Values(*output->table, 1);
  CHECK(std::ranges::all_of(counts, [](Cell count) { return count == 2; }));
}

// Exercises the lock-free grouped scan path across Skipped/Yield statuses,
// predicate filtering, mid-scan radix activation (with an already-finished
// context and an in-flight context), COUNT(DISTINCT), mid-scan I/O error,
// cancellation, and re-invocation of an already-finished context.
void DirectScanGroupHandlesTransitions() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};

  // Subcase 1: Filtered grouped scan with Skipped and Yield steps across 4 contexts.
  {
    constexpr size_t contexts = 4;
    constexpr int64_t kGroups = 32;
    std::vector<Batch> batches;
    for (size_t c = 0; c < contexts; ++c) {
      std::vector<Cell> keys, vals;
      for (int64_t i = 0; i < 640; ++i) {
        keys.push_back((i + static_cast<int64_t>(c)) % kGroups);
        // Half positive, half non-positive (filtered out by v > 0).
        vals.push_back((i % 2 == 0) ? (i % 7 + 1) : -1);
      }
      batches.push_back(FixtureBatch(schema, {keys, vals}));
    }
    struct SkippingScan : BatchPerContext {
      explicit SkippingScan(std::vector<Batch> b) : BatchPerContext(std::move(b), 64) {}
      struct State : BatchPerContext::State {
        std::vector<size_t> filters;
        std::vector<std::vector<Column>> filter_cols, hydrated_cols;
        std::vector<size_t> steps;
        std::vector<uint64_t> last_begin;
        State(const SkippingScan& in, ScanProjection proj)
            : BatchPerContext::State(in, std::move(proj.outputs)),
              filters(proj.filtering ? std::move(proj.filters) : outputs),
              filter_cols(in.batches.size()),
              hydrated_cols(in.batches.size()),
              steps(in.batches.size()),
              last_begin(in.batches.size()) {}
        ScanResult Next(QueryState&, std::size_t index, uint64_t max_rows, ScanWork&) override {
          const auto step = steps[index]++;
          if (step == 1) return {ScanStatus::Skipped, {}, 16, 0};
          if (step == 3) return {ScanStatus::Yield, {}, 0, 0};
          const auto& batch = input.batches[index];
          if (positions[index] == batch.num_rows()) {
            ++input.finished;
            return {ScanStatus::Finished, {}, 0, 0};
          }
          const auto rows = std::min<uint64_t>(max_rows, std::min<uint64_t>(64, batch.num_rows() - positions[index]));
          last_begin[index] = positions[index];
          filter_cols[index].clear();
          for (const size_t c : filters) {
            filter_cols[index].push_back(Columns(batch)[c]);
            filter_cols[index].back().offset += positions[index];
          }
          const auto first = std::exchange(positions[index], positions[index] + rows);
          return {ScanStatus::Ready, filter_cols[index], rows, (index << 32) + first};
        }
        ScanOutput Hydrate(std::size_t index, uint32_t, std::span<const uint32_t>) override {
          const auto& batch = input.batches[index];
          hydrated_cols[index].clear();
          for (const size_t c : outputs) {
            hydrated_cols[index].push_back(Columns(batch)[c]);
            hydrated_cols[index].back().offset += last_begin[index];
          }
          return {hydrated_cols[index], false};
        }
      };
      std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection& projection,
                                      std::size_t contexts, std::span<const ScanKeyFilter>) const override {
        CHECK(contexts == batches.size());
        return std::make_unique<State>(*this, projection);
      }
    };
    auto runtime = MakeTestRuntime({contexts, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    auto filtered = BindFilter(BindInput(schema), Lit(int64_t{0}).Less(Col("v")));
    auto plan = std::make_shared<BoundPlan>(BindGroupBy(filtered, {Col("k")}, {CountRows(), Col("v").Sum()}));
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(std::make_shared<SkippingScan>(batches)),
                               plan, output, true, contexts, 32 << 20).invoke;
    auto query = RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      return output->complete.load(std::memory_order_acquire) ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, contexts);
    query->Wait();
    CHECK(output->table && output->table->num_rows() == kGroups);
    const auto counts = Values(*output->table, 1);
    const auto sums = Values(*output->table, 2);
    int64_t total_count = 0, total_sum = 0;
    for (const auto& c : counts) total_count += *c;
    for (const auto& s : sums) total_sum += *s;
    // Each context has 320 positive rows: i = 0, 2, ..., 638; sum of (i % 7 + 1).
    int64_t expected_sum = 0;
    for (int64_t i = 0; i < 640; i += 2) expected_sum += (i % 7 + 1);
    CHECK(total_count == static_cast<int64_t>(contexts) * 320);
    CHECK(total_sum == static_cast<int64_t>(contexts) * expected_sum);
    output->table.reset();
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }

  // Subcase 2: Mid-scan radix activation handoff with an already-finished context
  // (context 0), an activating context (context 1), an in-flight context (context 2),
  // and a context delivering batches before and after activation (context 3).
  {
    constexpr size_t contexts = 4;
    struct ThresholdGuard {
      size_t saved;
      explicit ThresholdGuard(size_t value) : saved(PartitionedGroupingActivationGroups().exchange(value)) {}
      ~ThresholdGuard() { PartitionedGroupingActivationGroups().store(saved); }
    } threshold_guard(32);

    std::vector<Batch> batches;
    std::unordered_map<int64_t, int64_t> expected_counts, expected_sums;
    for (size_t c = 0; c < contexts; ++c) {
      std::vector<Cell> keys, vals;
      // Context 0 has only 1 batch (30 rows) and finishes early before radix activates.
      // Contexts 1-3 have sparse keys spanning 128 distinct groups across 4 batches each
      // so radix activates after batch 2.
      const int64_t n = (c == 0) ? 30 : 256;
      for (int64_t i = 0; i < n; ++i) {
        const int64_t k = (static_cast<int64_t>(c) * 1000 + (i % 128)) << 16;
        const int64_t v = static_cast<int64_t>(c) + 1;
        keys.push_back(k);
        vals.push_back(v);
        expected_counts[k] += 1;
        expected_sums[k] += v;
      }
      batches.push_back(FixtureBatch(schema, {keys, vals}));
    }
    struct RadixHandoffScan : BatchPerContext {
      mutable std::latch c0_done{1}, c2_inflight{1}, c1_activated{1};
      explicit RadixHandoffScan(std::vector<Batch> b) : BatchPerContext(std::move(b), 64) {}
      struct State : BatchPerContext::State {
        const RadixHandoffScan& scan;
        std::vector<size_t> calls;
        State(const RadixHandoffScan& in, std::vector<size_t> out)
            : BatchPerContext::State(in, std::move(out)), scan(in), calls(in.batches.size()) {}
        ScanResult Next(QueryState&, std::size_t index, uint64_t max_rows, ScanWork&) override {
          const auto& batch = input.batches[index];
          auto& pos = positions[index];
          const auto call = calls[index]++;
          if (index == 0) {
            if (pos == batch.num_rows()) {
              ++input.finished;
              scan.c0_done.count_down();
              return {ScanStatus::Finished, {}, 0, 0};
            }
            return Take(index, std::min<uint64_t>(max_rows, batch.num_rows() - pos));
          }
          if (index == 1) {
            // Wait until context 0 has finished and context 2 is parked mid-Next,
            // then deliver batches 0 and 1 (activating radix on batch 1), then release context 2.
            if (call == 0) {
              scan.c0_done.wait();
              scan.c2_inflight.wait();
            }
            if (call == 2) scan.c1_activated.count_down();
          } else if (index == 2 && call == 1) {
            // Context 2 sits inside Next() while context 1 activates radix_.
            scan.c2_inflight.count_down();
            scan.c1_activated.wait();
          }
          if (pos == batch.num_rows()) {
            ++input.finished;
            return {ScanStatus::Finished, {}, 0, 0};
          }
          return Take(index, std::min<uint64_t>(max_rows, std::min<uint64_t>(64, batch.num_rows() - pos)));
        }
      };
      std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection& projection,
                                      std::size_t contexts, std::span<const ScanKeyFilter>) const override {
        CHECK(contexts == batches.size());
        return std::make_unique<State>(*this, projection.outputs);
      }
    };
    auto runtime = MakeTestRuntime({contexts, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows(), Col("v").Sum()}));
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(std::make_shared<RadixHandoffScan>(batches)),
                               plan, output, true, contexts, 32 << 20).invoke;
    auto query = RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      return output->complete.load(std::memory_order_acquire) ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, contexts);
    query->Wait();
    CHECK(output->table && output->table->num_rows() == expected_counts.size());
    const auto ks = Values(*output->table, 0);
    const auto cs = Values(*output->table, 1);
    const auto ss = Values(*output->table, 2);
    for (size_t i = 0; i < ks.size(); ++i) {
      CHECK(expected_counts.at(*ks[i]) == *cs[i]);
      CHECK(expected_sums.at(*ks[i]) == *ss[i]);
    }
    output->table.reset();
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }

  // Subcase 3: Grouped COUNT(DISTINCT v) + SUM(v) through direct scan group path.
  {
    constexpr size_t contexts = 4;
    std::vector<Batch> batches;
    for (size_t c = 0; c < contexts; ++c) {
      std::vector<Cell> keys, vals;
      for (int64_t i = 0; i < 200; ++i) {
        keys.push_back(i % 10);
        // Each key sees all 20 values 0..19 in every context (repeated across contexts).
        vals.push_back(((i / 10) + static_cast<int64_t>(c) * 5) % 20);
      }
      batches.push_back(FixtureBatch(schema, {keys, vals}));
    }
    auto runtime = MakeTestRuntime({contexts, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    auto plan = std::make_shared<BoundPlan>(
        BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").CountDistinct(), Col("v").Sum()}));
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(std::make_shared<BatchPerContext>(batches, 50)),
                               plan, output, true, contexts, 32 << 20).invoke;
    auto query = RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      return output->complete.load(std::memory_order_acquire) ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, contexts);
    query->Wait();
    CHECK(output->table && output->table->num_rows() == 10);
    const auto dcounts = Values(*output->table, 1);
    const auto dsums = Values(*output->table, 2);
    for (const auto& dc : dcounts) CHECK(*dc == 20);
    for (const auto& ds : dsums) CHECK(*ds == static_cast<int64_t>(contexts) * 190);
    output->table.reset();
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }

  // Subcase 4: Mid-scan I/O error while sibling contexts are active drains cleanly.
  {
    constexpr size_t contexts = 4;
    std::vector<Batch> batches;
    for (size_t c = 0; c < contexts; ++c) {
      std::vector<Cell> keys(128, Cell(static_cast<int64_t>(c)));
      std::vector<Cell> vals(128, Cell(int64_t{1}));
      batches.push_back(FixtureBatch(schema, {keys, vals}));
    }
    struct FailingScan : BatchPerContext {
      mutable std::latch started{static_cast<ptrdiff_t>(contexts)};
      explicit FailingScan(std::vector<Batch> b) : BatchPerContext(std::move(b), 32) {}
      struct State : BatchPerContext::State {
        const FailingScan& scan;
        std::vector<size_t> calls;
        State(const FailingScan& in, std::vector<size_t> out)
            : BatchPerContext::State(in, std::move(out)), scan(in), calls(in.batches.size()) {}
        ScanResult Next(QueryState&, std::size_t index, uint64_t max_rows, ScanWork&) override {
          const auto call = calls[index]++;
          if (call == 0) scan.started.arrive_and_wait();
          if (index == 1 && call == 1) throw EngineError(ErrorCode::IO, "injected grouped scan error");
          const auto& batch = input.batches[index];
          if (positions[index] == batch.num_rows()) {
            ++input.finished;
            return {ScanStatus::Finished, {}, 0, 0};
          }
          return Take(index, std::min<uint64_t>(max_rows, std::min<uint64_t>(32, batch.num_rows() - positions[index])));
        }
      };
      std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection& projection,
                                      std::size_t contexts, std::span<const ScanKeyFilter>) const override {
        CHECK(contexts == batches.size());
        return std::make_unique<State>(*this, projection.outputs);
      }
    };
    auto runtime = MakeTestRuntime({contexts, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(std::make_shared<FailingScan>(batches)),
                               plan, output, true, contexts, 32 << 20).invoke;
    auto query = RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      return output->complete.load(std::memory_order_acquire) ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, contexts);
    bool got_io = false;
    try { query->Wait(); } catch (const EngineError& e) { got_io = e.code() == ErrorCode::IO; }
    CHECK(got_io);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }

  // Subcase 5: Mid-scan cancellation drains cleanly with zero leaked memory.
  {
    constexpr size_t contexts = 4;
    std::vector<Batch> batches;
    for (size_t c = 0; c < contexts; ++c) {
      std::vector<Cell> keys(256, Cell(static_cast<int64_t>(c)));
      std::vector<Cell> vals(256, Cell(int64_t{1}));
      batches.push_back(FixtureBatch(schema, {keys, vals}));
    }
    struct PausingScan : BatchPerContext {
      mutable std::latch entered{1}, resume{1};
      explicit PausingScan(std::vector<Batch> b) : BatchPerContext(std::move(b), 32) {}
      struct State : BatchPerContext::State {
        const PausingScan& scan;
        std::vector<size_t> calls;
        State(const PausingScan& in, std::vector<size_t> out)
            : BatchPerContext::State(in, std::move(out)), scan(in), calls(in.batches.size()) {}
        ScanResult Next(QueryState&, std::size_t index, uint64_t max_rows, ScanWork&) override {
          const auto call = calls[index]++;
          if (index == 0 && call == 1) {
            scan.entered.count_down();
            scan.resume.wait();
          }
          const auto& batch = input.batches[index];
          if (positions[index] == batch.num_rows()) {
            ++input.finished;
            return {ScanStatus::Finished, {}, 0, 0};
          }
          return Take(index, std::min<uint64_t>(max_rows, std::min<uint64_t>(32, batch.num_rows() - positions[index])));
        }
      };
      std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection& projection,
                                      std::size_t contexts, std::span<const ScanKeyFilter>) const override {
        CHECK(contexts == batches.size());
        return std::make_unique<State>(*this, projection.outputs);
      }
    };
    auto scan = std::make_shared<PausingScan>(batches);
    auto runtime = MakeTestRuntime({contexts, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, true, contexts, 32 << 20).invoke;
    auto query = RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      return output->complete.load(std::memory_order_acquire) ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, contexts);
    scan->entered.wait();
    query->Cancel();
    scan->resume.count_down();
    bool got_cancel = false;
    try { query->Wait(); } catch (const EngineError& e) { got_cancel = e.code() == ErrorCode::Cancelled; }
    CHECK(got_cancel);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }

  // Subcase 6: Re-invoking an already-finished context before EOF returns Waiting
  // without re-calling scan_->Next(), and re-invoking after EOF transitions to merge.
  {
    constexpr size_t contexts = 3;
    std::vector<Batch> batches;
    for (size_t c = 0; c < contexts; ++c) {
      std::vector<Cell> keys, vals;
      const int64_t n = (c == 0) ? 16 : 64;
      for (int64_t i = 0; i < n; ++i) {
        keys.push_back(i % 8);
        vals.push_back(1);
      }
      batches.push_back(FixtureBatch(schema, {keys, vals}));
    }
    struct CountedScan : BatchPerContext {
      mutable std::atomic<size_t> c0_calls_after_finish{0};
      explicit CountedScan(std::vector<Batch> b) : BatchPerContext(std::move(b), 32) {}
      struct State : BatchPerContext::State {
        const CountedScan& scan;
        bool c0_finished = false;
        State(const CountedScan& in, std::vector<size_t> out)
            : BatchPerContext::State(in, std::move(out)), scan(in) {}
        ScanResult Next(QueryState&, std::size_t index, uint64_t max_rows, ScanWork&) override {
          if (index == 0 && c0_finished) {
            scan.c0_calls_after_finish.fetch_add(1, std::memory_order_relaxed);
            return {ScanStatus::Finished, {}, 0, 0};
          }
          const auto& batch = input.batches[index];
          if (positions[index] == batch.num_rows()) {
            if (index == 0) c0_finished = true;
            ++input.finished;
            return {ScanStatus::Finished, {}, 0, 0};
          }
          return Take(index, std::min<uint64_t>(max_rows, std::min<uint64_t>(32, batch.num_rows() - positions[index])));
        }
      };
      std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection& projection,
                                      std::size_t contexts, std::span<const ScanKeyFilter>) const override {
        CHECK(contexts == batches.size());
        return std::make_unique<State>(*this, projection.outputs);
      }
    };
    auto scan = std::make_shared<CountedScan>(batches);
    auto runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, true, contexts, 32 << 20).invoke;
    bool rechecked = false;
    auto query = RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      // After context 0 finishes while contexts 1-2 still have work, invoke context 0 again directly.
      if (index == 0 && result == InvokeResult::Waiting && !rechecked && scan->finished < contexts) {
        rechecked = true;
        CHECK(invoke(state, 0) == InvokeResult::Waiting);
      }
      return output->complete.load(std::memory_order_acquire) ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, contexts);
    query->Wait();
    CHECK(rechecked && scan->c0_calls_after_finish.load() == 0);
    CHECK(output->table && output->table->num_rows() == 8);
    const auto counts = Values(*output->table, 1);
    int64_t total = 0;
    for (const auto& c : counts) total += *c;
    CHECK(total == 16 + 64 + 64);
    output->table.reset();
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
}

void FinalGroupWakeCanFailTheQuery() {
  using namespace quixote::detail;
  static thread_local OutputState* publishing;
  // Run one context at a time until the table appears. Its publishing worker
  // then sees a second slot, whose submission fails inside Wake().
  class RejectPublication final : public Executor {
   public:
    std::size_t capacity() const noexcept override { return publishing && publishing->table ? 2 : 1; }
    bool Submit(std::function<void()> task) override {
      if (publishing && publishing->table) return false;
      return pool_->Submit(std::move(task));
    }
    std::size_t metadata_bytes() const noexcept override { return sizeof(*this) + pool_->metadata_bytes(); }
    bool IsWorker() const noexcept override { return pool_->IsWorker(); }
    void Drain() override { pool_->Drain(); }
    void Close() override { pool_->Close(); }
   private:
    std::unique_ptr<Executor> pool_ = MakeTestExecutor(1);
  };
  auto runtime = RuntimeAccess::Make({2, 1, 32 << 20}, [](size_t) -> std::unique_ptr<Executor> {
    return std::make_unique<RejectPublication>();
  });
  Session session(runtime, 24 << 20);
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  std::vector<Cell> keys;
  for (int64_t i = 0; i < 32768; ++i) keys.push_back(i);
  auto input = std::make_shared<MergeInput>(FixtureBatch(schema, {keys}));
  auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
  auto output = std::make_shared<OutputState>();
  auto invoke = MakePipeline(std::make_shared<Input>(input), plan, output, true, 2, 24 << 20).invoke;
  bool dropped = false;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    publishing = output.get();
    const auto result = invoke(state, index);
    publishing = nullptr;
    return output->table ? InvokeResult::Finished : result;
  }, {}, [&] {
    // The hook waits for the end of the task, and finds the table that it published.
    dropped = !publishing && output->table && output->table->num_rows() == keys.size();
    output->Fail();
  }, 2);
  bool rejected = false;
  try { query->Wait(); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::Internal; }
  CHECK(rejected && dropped);
  CHECK(output->failed && !output->table);
  invoke = {};
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A physical int64 input starts one byte past alignment and one row into its buffer.
void NarrowDecimalBoundaries() {
  using namespace quixote::detail;
  const auto decimal = Type::Decimal128(19, 0);
  const auto operand = std::make_shared<BoundExpr>(BoundExpr{Op::Column, decimal, false});
  BoundExpr expr{Op::Multiply, Type::Decimal128(38, 0), false};
  expr.left = expr.right = operand;
  std::array<int64_t, 6> values{999, -7, INT32_MIN, INT32_MAX, 0, INT64_MAX};
  std::array<std::byte, 1 + sizeof(values)> bytes;
  std::memcpy(bytes.data() + 1, values.data(), sizeof(values));
  Vector left{Vector::Decimal64, bytes.data() + 1, nullptr, 1};
  Vector right{.kind = Vector::DecimalScalar, .decimal = -1};
  KernelScratch::Slot slot(std::pmr::get_default_resource());
  CHECK(TryDecimal64(expr, left, right, 5, slot));
  CHECK(std::ranges::equal(slot.values, std::array<int64_t, 5>{7, 2147483648, -2147483647, 0, -INT64_MAX}));
  right.decimal = 2;
  CHECK(!TryDecimal64(expr, left, right, 5, slot));
  expr.op = Op::Add;
  CHECK(!TryDecimal64(expr, left, right, 5, slot));
  expr.op = Op::Subtract;
  right.decimal = -1;
  CHECK(!TryDecimal64(expr, left, right, 5, slot));

  std::array<Int128, 6> wide{123, INT64_MIN, INT64_MAX, -1, 4, Int128(INT64_MAX) + 1};
  std::array<int32_t, 4> small{0, 0, 2, -5};
  left = {Vector::Decimal128, reinterpret_cast<const std::byte*>(wide.data()), nullptr, 1};
  right = {Vector::Decimal32, reinterpret_cast<const std::byte*>(small.data())};
  expr.type = Type::Decimal128(38, 0);
  expr.op = Op::Add;
  CHECK(TryDecimal64(expr, left, right, 4, slot));
  CHECK(std::ranges::equal(slot.values, std::array<int64_t, 4>{INT64_MIN, INT64_MAX, 1, -1}));
  left.offset = 2;
  CHECK(!TryDecimal64(expr, left, right, 4, slot));
}

template <class T>
void DecimalGroupPartials() {
  using namespace quixote::detail;
  const auto type = Type::Decimal128(38, 0);
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", type, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").Sum()});
  auto* resource = std::pmr::get_default_resource();
  for (unsigned groups : {1U, 4U, 16U}) {
    for (bool nullable : {false, true}) {
      GroupState state(resource, plan, resource);
      for (unsigned g = 0; g < groups; ++g) {
        CHECK(state.FindOne(g, 1) == g);
      }
      std::array<Int128, 16> sums{};
      std::array<unsigned, 16> counts{};
      for (int block = 0; block < 5; ++block) {
        std::array<uint32_t, 512> ids;
        std::array<T, 512> values;
        std::array<uint8_t, 64> bits{};
        const auto rows = std::span(ids).first(ids.size() - block % 4);
        for (size_t i = 0; i < rows.size(); ++i) {
          auto id = ids[i] = (i * 7 + i / 19) % groups;
          if (block == 0) values[i] = std::numeric_limits<T>::min();
          else if (block == 1) values[i] = std::numeric_limits<T>::max();
          else {
            constexpr int bits = sizeof(T) == 8 ? 44 : 28;
            values[i] = i % 3 ? -(T{1} << bits) : (T{1} << bits) - 1;
          }
          if (!nullable || (id != 15 && i % 5)) {
            bits[i / 8] |= uint8_t(1U << (i % 8));
            sums[id] += values[i];
            ++counts[id];
          }
        }
        constexpr auto kind = sizeof(T) == 8 ? Vector::Decimal64 : Vector::Decimal32;
        state.AddDecimals(0, {kind, reinterpret_cast<const std::byte*>(values.data()),
                              nullable ? bits.data() : nullptr}, rows);
        for (unsigned id = 0; id < groups; ++id) {
          Int128 actual;
          CHECK(state.Decimal(id, 0).Get(type, actual) && actual == sums[id]);
          CHECK(state.accumulators()[id].count == counts[id]);
        }
      }
    }
  }
}

void SharedInputReleasedBeforeGroupedOutput(const std::filesystem::path& path) {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const size_t limit = 1 << 20;
  auto runtime = MakeTestRuntime({1, 1, 8 << 20, path});
  Session session(runtime, limit);
  auto shared = std::make_shared<SharedResult>();
  auto input = std::make_shared<Input>(schema, shared);
  auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
  auto output = std::make_shared<OutputState>();
  auto invoke = MakePipeline(input, plan, output, false, 1, limit).invoke;
  std::weak_ptr<std::pmr::memory_resource> key_storage;
  auto running = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (!shared->output->finished) {
      // Publish a sealed table on the consuming query's budget. Only its
      // keys retain the upstream allocator once this scope exits.
      auto storage = std::make_shared<std::pmr::monotonic_buffer_resource>();
      key_storage = storage;
      constexpr size_t rows = 32768;
      auto keys = MutableBuffer::Allocate(state.budget(), rows * sizeof(int64_t), 64, storage);
      auto* data = reinterpret_cast<int64_t*>(keys.data());
      for (size_t i = 0; i < rows; ++i) data[i] = int64_t(i) << 32;
      Column column{std::move(keys).Freeze(), {}};
      shared->output->table = Table::FromBatches(schema, {MakeBatch(state.budget(), schema, rows, {&column, 1})});
      shared->output->finished = true;
    }
    const auto result = invoke(state, index);
    if (!output->batch) return result;
    CHECK(runtime->stats().spilled_bytes > 0);
    CHECK(key_storage.expired());
    return InvokeResult::Finished;
  });
  running->Wait();
  CHECK(output->batch && output->batch->num_rows() > 0);
}

void SpillWideNestedWinners(const std::filesystem::path& path) {
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, path});
  Session session(runtime, 32 << 20);
  const Schema schema{{{"k", Type::Int64}}};
  std::vector<Cell> keys;
  Rows expected;
  for (int64_t i = 0; i < 200; ++i) {
    keys.emplace_back(i);
    expected.push_back({i, i, 64 * 1024});
  }
  // With enough memory for all of these rows in one batch.
  auto writer = MakeTestRuntime({1, 1, 1 << 30});
  Session wide(writer, 512 << 20);
  auto input = wide.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys})}));
  auto payload = StructPack({{"id", Col("k")}, {"s", LitUtf8(std::string(64 * 1024, 'x'))}});
  auto batch = input.Select({Col("k"), payload.Alias("v")}).Collect();
  CHECK(batch.batches().size() == 1);
  auto result = session.FromTable(batch).GroupBy({Col("k")}, {Col("v").AnyValue().Alias("v")})
      .Select({Col("k"), Col("v").StructField("id"), Col("v").StructField("s").ByteLength()})
      .Collect({.memory_limit = 8 << 20});
  CHECK(SortedRows(result) == expected);
  const auto stats = runtime->stats();
  CHECK(stats.total_spilled_bytes > 0 && stats.spilled_bytes == 0 && stats.working_live_bytes == 0);
  CHECK(std::filesystem::is_empty(path));
}

void SpilledCountsAndCancellation() {
  const auto path = MakeTestDirectory("quixote-grouping");
  SpillWideNestedWinners(path);
  SharedInputReleasedBeforeGroupedOutput(path);
  const Schema schema{{{"k", Type::Int64, true, {}}}, {}};
  std::vector<Cell> keys(48001);
  for (size_t i = 1; i < keys.size(); ++i) keys[i] = static_cast<int64_t>(i) << 20;
  auto batch = FixtureBatch(schema, {keys});
  for (size_t threads : {1, 8}) {
    auto runtime = MakeTestRuntime({threads, 1, 32 << 20, path});
    Session session(runtime, 2 << 20);
    auto source = session.FromTable(Table::FromBatches(schema, {batch, batch}));
    auto query = source.GroupBy({Col("k")}, {CountRows()});
    auto stream = query.Stream({.max_contexts = threads});
    std::vector<Cell> actual;
    while (auto out = stream.Next()) {
      auto table = Table::FromBatches(stream.schema(), {*out});
      auto values = Values(table);
      actual.insert(actual.end(), values.begin(), values.end());
      for (auto count : Values(table, 1)) CHECK(count == 2);
    }
    std::sort(actual.begin(), actual.end());
    CHECK(actual == keys);
    CHECK(runtime->stats().total_spilled_bytes > 0);
    CHECK(runtime->stats().spilled_bytes == 0);
    CHECK(runtime->stats().peak_working_bytes <= 2 << 20);

    // The source pauses after its first batch. All its rows have been
    // consumed, but EOF has not been delivered and the runs are still live.
    auto paused = std::make_shared<PausedSource>(batch, false);
    auto pending = session.FromSource(paused).GroupBy({Col("k")}, {CountRows()}).Stream({.max_contexts = 1});
    paused->entered.wait();
    CHECK(runtime->stats().spilled_bytes > 0);
    session.Cancel();
    try { pending.Next(); CHECK(false); }
    catch (const EngineError& e) { CHECK(e.code() == ErrorCode::Cancelled); }
    pending.Close();
    CHECK(runtime->stats().spilled_bytes == 0);

    Session failing_session(runtime, 2 << 20);
    auto failing = std::make_shared<PausedSource>(batch, true);
    auto failure = failing_session.FromSource(failing).GroupBy({Col("k")}, {CountRows()})
        .Stream({.max_contexts = 1});
    try { failure.Next(); CHECK(false); }
    catch (const EngineError& e) {
      CHECK(e.code() == ErrorCode::IO);
      CHECK(std::string_view(e.what()) == "grouping source failed");
    }
    failure.Close();
    CHECK(runtime->stats().spilled_bytes == 0);
    CHECK(std::filesystem::is_empty(path));
  }
  // With two contexts and one CPU worker, cancellation can run between frame
  // merges. The second context must actually participate in disk reduction.
  {
    using namespace quixote::detail;
    auto runtime = MakeTestRuntime({1, 1, 16 << 20, path});
    Session session(runtime, 3 << 20);
    const auto binding = RuntimeAccess::Bind(session);
    auto profiler = std::make_shared<QueryProfiler>(RuntimeAccess::Ledger(binding), 1, 1, 1, std::nullopt);
    auto input = std::make_shared<MergeInput>(batch);
    auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
    auto output = std::make_shared<OutputState>();
    output->profiler = profiler.get();
    auto pipeline = MakePipeline(std::make_shared<Input>(input), plan, output, false, 2, 3 << 20);
    bool cancelled_in_replay = false;
    auto running = RuntimeAccess::Start(binding, [&, body = std::move(pipeline.invoke)](QueryState& state, size_t index) {
      auto result = body(state, index);
      if (index == 1 && result == InvokeResult::Ready && std::atomic_ref(output->op->op.spill_bytes_read).load())
        cancelled_in_replay = true;
      if (cancelled_in_replay || output->batch) state.Cancel();
      return result;
    }, {}, [output] { output->Fail(); }, 2, {}, false, profiler);
    try { running->Wait(); CHECK(false); }
    catch (const EngineError& e) { CHECK(e.code() == ErrorCode::Cancelled); }
    CHECK(cancelled_in_replay);
    CHECK(runtime->stats().spilled_bytes == 0);
  }
  // A decrease after EOF marks the release of a repartitioned parent.
  // Four more invocations put the executor in its child's read/merge loop.
  for (bool merge : {false, true}) {
    using namespace quixote::detail;
    auto runtime = MakeTestRuntime({1, 1, 8 << 20, path});
    Session session(runtime, 256 << 10);
    auto input = std::make_shared<MergeInput>(batch);
    auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()}));
    auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(input), plan, output, false, 2, 256 << 10).invoke;
    bool cancelled_during_write = false;
    uint64_t previous = 0;
    size_t child_steps = 0;
    auto running = RuntimeAccess::Start(session, [&, body = std::move(invoke)](QueryState& state, size_t index) {
      const auto result = body(state, index);
      if (index != 0) return result;
      const auto stats = runtime->stats();
      if (child_steps || (input->finished == 2 && stats.spilled_bytes < previous))
        ++child_steps;
      // Before EOF this scan only does I/O to write a partition. A fast
      // write can finish between the invocation and its observer.
      if (!merge && !input->finished && stats.spilled_bytes &&
          (state.HasOutstandingIO(0) || stats.spilled_bytes > previous))
        cancelled_during_write = true;
      previous = stats.spilled_bytes;
      if (cancelled_during_write || child_steps == 4 || output->batch) state.Cancel();
      return result;
    }, {}, [output] { output->Fail(); }, 2);
    try { running->Wait(); CHECK(false); }
    catch (const EngineError& e) { CHECK(e.code() == ErrorCode::Cancelled); }
    CHECK(merge ? child_steps == 4 : cancelled_during_write);
    CHECK(runtime->stats().peak_spilled_bytes > 0);
    CHECK(runtime->stats().spilled_bytes == 0);
  }
  CHECK(std::filesystem::remove(path));
}

std::vector<std::optional<__int128_t>> DecimalKeys(const Table& table, std::size_t column) {
  std::vector<std::optional<__int128_t>> out;
  for (const auto& batch : table.batches()) {
    const auto& data = detail::Columns(batch)[column];
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      const auto i = data.offset + r;
      if (data.validity.size() && !(std::to_integer<unsigned>(data.validity.data()[i / 8]) & (1U << (i % 8)))) {
        out.push_back(std::nullopt);
        continue;
      }
      __int128_t value;
      std::memcpy(&value, data.values.data() + i * 16, 16);
      out.push_back(value);
    }
  }
  return out;
}

void Decimal128GroupingKeysAndAggregates(const std::filesystem::path& spill) {
  using namespace quixote::detail;
  // Keys k * 1e19 (scale 2, so stored values reach 1e21) need the high 64 bits.
  const __int128_t big = static_cast<__int128_t>(10000000000000000000ULL) * 100;
  {
    auto runtime = MakeTestRuntime({4, 1, 32 << 20});
    Session session(runtime, 16 << 20);
    std::vector<Cell> ids, labels, vals;
    std::map<std::pair<std::optional<int64_t>, int64_t>, int64_t> expected_sum;
    for (int i = 0; i < 60; ++i) {
      const auto id = i % 4 == 0 ? Cell{} : Cell{(i % 4) - 2};  // NULL, -1, 0, 1
      ids.push_back(id);
      labels.push_back(i % 2);
      vals.push_back(i % 5);
      expected_sum[{id, i % 2}] += i % 5;
    }
    const Schema base_schema{{{"k", Type::Int64, true, {}}, {"lbl", Type::Int64, true, {}},
                              {"v", Type::Int64, true, {}}}, {}};
    auto base = session.FromTable(Table::FromBatches(base_schema, {FixtureBatch(base_schema, {ids, labels, vals})}));
    auto dec_key = Col("k").Cast(Type::Decimal128(38, 2))
        .Multiply(LitDecimal("10000000000000000000.00"))
        .Cast(Type::Decimal128(38, 2)).Alias("dk");
    auto q = base.Select({dec_key, Col("lbl").Cast(Type::Utf8).Alias("tag"), Col("lbl"), Col("v")});
    for (size_t ctx : {1u, 4u}) {
      auto grouped = q.GroupBy({Col("dk"), Col("tag")},
          {Col("lbl").AnyValue().Alias("l"), Col("v").Sum().Alias("s"), CountRows().Alias("c"),
           Col("v").CountDistinct().Alias("cd")})
          .Collect({.max_contexts = ctx});
      CHECK(grouped.schema().fields[0].type == Type::Decimal128(38, 2));
      CHECK(grouped.schema().fields[1].type == Type::Utf8);
      CHECK(grouped.num_rows() == expected_sum.size());
      const auto keys = DecimalKeys(grouped, 0);
      const auto tags = Values(grouped, 2);
      const auto sums = Values(grouped, 3);
      const auto counts = Values(grouped, 4);
      const auto distincts = Values(grouped, 5);
      for (size_t r = 0; r < keys.size(); ++r) {
        std::optional<int64_t> id;
        if (keys[r]) {
          CHECK(*keys[r] % big == 0);
          id = static_cast<int64_t>(*keys[r] / big);
        }
        const auto it = expected_sum.find({id, *tags[r]});
        CHECK(it != expected_sum.end());
        CHECK(sums[r] == Cell{it->second});
        CHECK(counts[r] == Cell{15});
        CHECK(distincts[r] == Cell{5});
        // The UTF-8 key column carries the label it was grouped on.
        const auto tag = detail::StringAt(detail::Columns(grouped.batches()[0])[1], r);
        CHECK(grouped.batches().size() == 1 && tag && *tag == std::to_string(*tags[r]));
      }
    }
  }
  // Many distinct wide keys under a small query budget must spill and restore every key.
  const Schema schema{{{"k", Type::Int64, true, {}}}, {}};
  std::vector<Cell> raw(4000);
  for (size_t i = 0; i < raw.size(); ++i) raw[i] = static_cast<int64_t>(i) - 2000;
  auto batch = FixtureBatch(schema, {raw});
  auto runtime = MakeTestRuntime({4, 1, 32 << 20, spill});
  Session session(runtime, 256 << 10);
  auto source = session.FromTable(Table::FromBatches(schema, {batch, batch}));
  auto keyed = source.Select({Col("k").Cast(Type::Decimal128(38, 2)).Multiply(LitDecimal("10000000000000000000.00"))
                                  .Cast(Type::Decimal128(38, 2)).Alias("dk")});
  auto stream = keyed.GroupBy({Col("dk")}, {CountRows().Alias("c")}).Stream({.max_contexts = 4});
  std::vector<__int128_t> seen;
  while (auto out = stream.Next()) {
    auto table = Table::FromBatches(stream.schema(), {*out});
    for (const auto& key : DecimalKeys(table, 0)) seen.push_back(*key);
    for (auto count : Values(table, 1)) CHECK(count == Cell{2});
  }
  std::sort(seen.begin(), seen.end());
  CHECK(seen.size() == raw.size());
  for (size_t i = 0; i < raw.size(); ++i) CHECK(seen[i] == static_cast<__int128_t>(*raw[i]) * big);
  CHECK(runtime->stats().total_spilled_bytes > 0);
}

// A state stops looking strings up when nearly every row brings a new one,
// then holds a key once for each row that carried it. One merge into a new
// state leaves one group per key again.
void AppendedGroupsMergeToOnePerKey() {
  using namespace quixote::detail;
  const Schema schema{{{"id", Type::Int64, true, {}}, {"name", Type::Utf8, true, {}},
                       {"tag", Type::Utf8, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("id"), Col("name"), Col("tag")},
                                {Col("v").Sum(), CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  GroupState state(&resource, plan, &resource);
  state.AllowAppending();
  state.MergeIsCertain();
  KernelScratch scratch(&resource);
  using Key = std::tuple<std::optional<int64_t>, std::optional<std::string>, std::string>;
  std::map<Key, std::pair<int64_t, int64_t>> expected;
  constexpr size_t rows = 4096, distinct = 32768;
  const Schema numbers{{{"id", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}}, {}};
  std::string tag_prefix = "tag-";
  int tag_count = 3;
  auto feed = [&](size_t first, auto id_at) {
    std::vector<Cell> ids, values;
    std::vector<std::optional<std::string>> names;
    std::vector<std::string> tags;
    for (size_t i = 0; i < rows; ++i) {
      const int64_t id = id_at(first + i);
      const std::optional<int64_t> key = id % 97 ? std::optional<int64_t>(id) : std::nullopt;
      ids.push_back(key ? Cell{*key} : Cell{});
      values.push_back(id % 11);
      names.push_back(id % 89 ? std::optional("customer-" + std::to_string(id) + "-with-a-long-name") : std::nullopt);
      tags.push_back(tag_prefix + std::to_string(id % tag_count));
      auto& total = expected[{key, names.back(), tags.back()}];
      total.first += id % 11;
      ++total.second;
    }
    const auto fixed = FixtureBatch(numbers, {ids, values});
    const auto name = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue {
      return names[i] ? StringValue(*names[i]) : StringValue();
    });
    const auto tag = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue { return tags[i]; });
    std::array columns{Columns(fixed)[0], name, tag, Columns(fixed)[1]};
    AccumulateGroups(scratch, plan, columns, 0, rows, {}, state);
  };
  // Every key arrives on two adjacent rows, as from a join. Each pair is one
  // run, and every run brings a new name.
  for (size_t first = 0; first < 2 * distinct; first += rows) feed(first, [](size_t i) { return i / 2; });
  CHECK(state.Appending() && state.HasAppended());
  // `name` appends; `tag` has three values and stays interned.
  CHECK(state.AppendsText(0) && !state.AppendsText(1));
  // An appended row joins the row before it when their keys are equal.
  CHECK(state.size() == expected.size());
  // Two keys that are not sampled, on alternate rows. No sampled key arrives
  // to show that the rows repeat, so only the missing sample can stop the
  // state from storing every row as a group.
  std::array<int64_t, 2> hot{};
  {
    GroupState probe(&resource, plan, &resource);
    std::vector<Cell> ids, values(64, Cell{0});
    std::vector<std::string> names, tags;
    for (int64_t id = 100003; ids.size() < 64; id += 2) {
      if (id % 97 == 0 || id % 89 == 0) continue;
      ids.push_back(id);
      names.push_back("customer-" + std::to_string(id) + "-with-a-long-name");
      tags.push_back("tag-" + std::to_string(id % 3));
    }
    const auto fixed = FixtureBatch(numbers, {ids, values});
    const auto name = MakeStrings(budget, 64, 4, [&](size_t i) -> StringValue { return names[i]; });
    const auto tag = MakeStrings(budget, 64, 4, [&](size_t i) -> StringValue { return tags[i]; });
    std::array columns{Columns(fixed)[0], name, tag, Columns(fixed)[1]};
    AccumulateGroups(scratch, plan, columns, 0, 64, {}, probe);
    size_t found = 0;
    for (size_t id = 0; id < probe.size() && found < hot.size(); ++id)
      if (!GroupState::Sampled(probe.KeyHash(id))) hot[found++] = probe.Key(id)[0];
    CHECK(found == hot.size());
  }
  const auto before_hot = state.size();
  for (size_t first = 0; first < 8 * rows; first += rows) feed(first, [&](size_t i) { return hot[i % 2]; });
  CHECK(!state.Appending());
  CHECK(state.size() - before_hot <= rows);
  // New keys start it appending again. They arrive with two tags it has not
  // seen. Every new group carries one of them, but they are two new strings,
  // not one per group: the tag column must stay interned, in the batch that
  // is looked up and in the appended ones after it.
  tag_prefix = "a-new-tag-that-is-long-enough-to-matter-if-it-were-copied-for-every-row-";
  tag_count = 2;
  for (size_t first = 0; first < 4 * rows; first += rows) {
    feed(first, [](size_t i) { return 200000 + i / 2; });
    CHECK(!state.AppendsText(1));
  }
  CHECK(state.Appending() && state.AppendsText(0));
  tag_prefix = "tag-";
  tag_count = 3;
  // The same keys again, far from their first rows. Appended rows repeat
  // them until the sampled keys show that most rows are no longer new.
  for (size_t first = 0; first < distinct; first += rows)
    feed(first, [](size_t i) { return (i * 7919) % distinct; });
  CHECK(!state.Appending());
  CHECK(state.size() > expected.size() && state.size() < 2 * expected.size());

  GroupState merged(&resource, plan, &resource);
  merged.Merge(state, 0, state.size());
  CHECK(merged.size() == expected.size());
  for (size_t id = 0; id < merged.size(); ++id) {
    const auto key = merged.Key(id);
    const auto valid = merged.Valid(id);
    CHECK(valid[2]);
    const auto found = expected.find({valid[0] ? std::optional<int64_t>(key[0]) : std::nullopt,
        valid[1] ? std::optional(std::string(merged.strings.Get(key[1]))) : std::nullopt,
        std::string(merged.strings.Get(key[2]))});
    CHECK(found != expected.end());
    CHECK(merged.accumulators()[id * 2].sum == static_cast<uint64_t>(found->second.first));
    CHECK(merged.accumulators()[id * 2 + 1].count == static_cast<uint64_t>(found->second.second));
    expected.erase(found);
  }
  CHECK(expected.empty());
}

// ANY_VALUE stores a text once for the groups that keep it, while the column
// has few enough kinds for its table. Whatever the table does, each call
// returns a string equal to the text it was given.
void AnyValueStringsAreShared() {
  using namespace quixote::detail;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  BudgetResource resource(budget);
  const int few_column = 0, some_column = 0, many_column = 0, twin_column = 0;
  struct Storage {
    explicit Storage(std::pmr::memory_resource* resource) : strings(resource), kept(resource) {}
    std::pmr::vector<std::pmr::string> strings;
    KeptStrings kept;
    size_t Keep(const std::string& text, const void* column) {
      const auto index = kept.Keep(strings, text, column);
      CHECK(std::string_view(strings[index]) == text);
      return index;
    }
  };
  {
    Storage storage(&resource);
    for (int i = 0; i < 100000; ++i) storage.Keep("kind-" + std::to_string(i % 5), &few_column);
    CHECK(storage.strings.size() == 5);
    CHECK(storage.Keep("", &few_column) == storage.Keep("", &few_column));
  }
  {
    // The table grows several times on the way to 3,000 kinds, in any order of arrival.
    Storage storage(&resource);
    constexpr int kinds = 3000, rounds = 40;
    for (int i = 0; i < kinds * rounds; ++i) storage.Keep("Clerk#" + std::to_string((i * 7919) % kinds), &some_column);
    CHECK(storage.strings.size() == kinds);
    // A column of more kinds than its table may hold stops looking: its texts
    // are stored again. Another column's table is not disturbed.
    const auto before = storage.strings.size();
    for (int i = 0; i < 20000; ++i) storage.Keep("name-" + std::to_string(i), &many_column);
    CHECK(storage.strings.size() == before + 20000);
    for (int i = 0; i < 20000; ++i) storage.Keep("name-" + std::to_string(i), &many_column);
    CHECK(storage.strings.size() == before + 40000);
    for (int i = 0; i < kinds; ++i) storage.Keep("Clerk#" + std::to_string(i), &some_column);
    CHECK(storage.strings.size() == before + 40000);
  }
  {
    // Texts that differ only in the middle are different kinds.
    Storage storage(&resource);
    const std::string left = "aaaaaaaa-left-bbbbbbbb", right = "aaaaaaaa-rght-bbbbbbbb";
    const auto first = storage.Keep(left, &twin_column);
    CHECK(storage.Keep(left, &twin_column) == first);
    CHECK(storage.Keep(right, &twin_column) != first);
    CHECK(std::string_view(storage.strings[first]) == left);
  }
}

// A pool gives equal strings one ID, keeps every string's bytes where it
// first put them however large it grows, and returns all its memory.
void StringPoolKeepsStringsInPlace() {
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 64 << 20);
  BudgetResource resource(budget);
  {
    StringPool pool(&resource, &resource);
    const auto text = [](size_t i) {
      // Lengths from 0 to 40 bytes, and one string longer than a block.
      if (i == 777) return std::string((size_t{1} << 20) + 3, 'z');
      return std::string(i % 41, char('a' + i % 7)) + std::to_string(i);
    };
    constexpr size_t count = 100000;
    std::vector<std::string_view> first;
    for (size_t i = 0; i < count; ++i) {
      const auto value = text(i);
      CHECK(pool.Intern(value) == int64_t(i));
      first.push_back(pool.Get(i));
    }
    CHECK(pool.size() == count);
    for (size_t i = 0; i < count; ++i) {
      const auto value = text(i);
      CHECK(pool.Intern(value) == int64_t(i));
      CHECK(pool.Get(i) == value && pool.Get(i).data() == first[i].data());
      CHECK(pool.HashOf(i) == HashText(value));
    }
    CHECK(pool.size() == count);
    CHECK(pool.Intern("") == pool.Intern(std::string_view{}));
    // Strings with one hash are still told apart, and found again, whatever their lengths.
    const auto a = pool.Intern("left", 42), b = pool.Intern("right", 42), c = pool.Intern("lift", 42);
    CHECK(a != b && a != c && pool.Intern("left", 42) == a && pool.Intern("right", 42) == b);
    CHECK(pool.Intern("lift", 42) == c);
    // So is a string from one that begins with it.
    const auto longer = pool.Intern("prefixed", 7), shorter = pool.Intern("prefix", 7);
    CHECK(longer != shorter && pool.Intern("prefixed", 7) == longer && pool.Intern("prefix", 7) == shorter);
    // An appended string is stored without a lookup, and a later lookup does not find it.
    const auto appended = pool.Append("left", 42);
    CHECK(appended != a && pool.Get(appended) == "left" && pool.Intern("left", 42) == a);
    const auto unseen = pool.Append("appended only", 9);
    CHECK(pool.Intern("appended only", 9) != unseen);
    // Another pool takes a string with its hash.
    StringPool other(&resource, &resource);
    CHECK(other.Intern(pool, 5) == 0 && other.Get(0) == text(5) && other.HashOf(0) == pool.HashOf(5));
    // A moved pool keeps its strings where they are.
    StringPool moved(std::move(pool));
    CHECK(moved.size() == count + 9 && moved.Get(3).data() == first[3].data() && moved.Intern(text(9)) == 9);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

// Crossing the tagged-ID boundary clears slot hash tags while keeping existing
// IDs, colliding strings, unindexed Append() entries, and later Grow() intact.
void StringPoolWidensIdsAcrossTagBoundary() {
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 64 << 20);
  BudgetResource resource(budget);
  constexpr uint32_t kSmallTagMask = 0xfffffff0u;  // 4-bit IDs (1..15), 28-bit tags.

  // Force the same probe chain through a full block, an oversized key and
  // ID widening. The last byte and length both distinguish colliding keys.
  {
    auto pool = StringPool::WithTagMaskForTest(&resource, &resource, kSmallTagMask);
    const std::string prefix(65534, 'x');
    const std::vector<std::string> keys{
        "", prefix, "a", "b", prefix + 'a', prefix + 'b', prefix + "aa", prefix + "ab",
        std::string("a\0b", 3), "雪", "c", "d", "e", "f", "g", std::string((1 << 20) + 1, 'z'), "h"};
    std::vector<std::string_view> views;
    for (size_t i = 0; i < keys.size(); ++i) {
      CHECK(pool.Intern(keys[i], 123) == static_cast<int64_t>(i));
      views.push_back(pool.Get(i));
    }
    for (size_t i = 0; i < keys.size(); ++i) {
      CHECK(pool.Intern(keys[i], 123) == static_cast<int64_t>(i));
      CHECK(pool.Get(i) == keys[i] && views[i] == keys[i]);
    }
  }

  // Scenario 1: cross the boundary directly via Intern(), including colliding
  // hashes (same slot & same tag, and same slot & different tag) and later Grow().
  {
    auto pool = StringPool::WithTagMaskForTest(&resource, &resource, kSmallTagMask);
    CHECK(pool.tag_mask_for_test() == kSmallTagMask);
    struct Expected {
      std::string text;
      size_t hash;
      int64_t id;
    };
    std::vector<Expected> indexed;
    // Two colliding keys with identical hash, plus a third sharing low slot bits
    // but differing in tag bits.
    constexpr size_t kSharedHash = 0x12345605ull;
    constexpr size_t kSameSlotDiffTag = 0x9abcde05ull;
    indexed.push_back({"collide-a", kSharedHash, pool.Intern("collide-a", kSharedHash)});
    indexed.push_back({"collide-b", kSharedHash, pool.Intern("collide-b", kSharedHash)});
    indexed.push_back({"same-slot", kSameSlotDiffTag, pool.Intern("same-slot", kSameSlotDiffTag)});
    // Add one unindexed appended string before widening.
    const auto appended_before = pool.Append("append-before", kSharedHash);
    CHECK(appended_before == 3);
    // Fill up to size_ == 15 (still tagged: IDs 1..15 fit in 4 bits).
    while (pool.size() < 15) {
      std::string s = "pre-" + std::to_string(pool.size());
      const size_t h = HashText(s);
      indexed.push_back({s, h, pool.Intern(s, h)});
    }
    CHECK(pool.size() == 15);
    CHECK(pool.tag_mask_for_test() == kSmallTagMask);
    pool.PrefetchCandidate(kSharedHash);
    pool.PrefetchCandidate(kSameSlotDiffTag);

    // Next Intern crosses ~tag_mask_ == 15 and widens IDs (clears tag_mask_).
    const auto cross_id = pool.Intern("cross-via-intern", kSharedHash);
    CHECK(cross_id == 15);
    CHECK(pool.tag_mask_for_test() == 0);
    indexed.push_back({"cross-via-intern", kSharedHash, cross_id});

    // Existing indexed entries keep their IDs; appended-only entry stays unindexed.
    for (const auto& item : indexed) {
      pool.PrefetchCandidate(item.hash);
      CHECK(pool.Intern(item.text, item.hash) == item.id);
      CHECK(pool.Get(static_cast<size_t>(item.id)) == item.text);
    }
    CHECK(pool.Get(static_cast<size_t>(appended_before)) == "append-before");
    const auto re_interned = pool.Intern("append-before", kSharedHash);
    CHECK(re_interned != appended_before && re_interned == 16);
    indexed.push_back({"append-before", kSharedHash, re_interned});

    // Force multiple Grow() passes after widening (32 -> 64 -> 128 -> 256 -> 512).
    const auto appended_after = pool.Append("append-after-widen", 0x77777705ull);
    for (size_t i = 0; i < 200; ++i) {
      std::string s = "post-grow-" + std::to_string(i);
      const size_t h = (i % 17 == 0) ? kSharedHash : HashText(s);
      indexed.push_back({s, h, pool.Intern(s, h)});
    }
    CHECK(pool.tag_mask_for_test() == 0);
    for (const auto& item : indexed) {
      CHECK(pool.Intern(item.text, item.hash) == item.id);
      CHECK(pool.Get(static_cast<size_t>(item.id)) == item.text);
      CHECK(pool.HashOf(static_cast<size_t>(item.id)) == item.hash);
    }
    // Appended-after entry must still be unindexed after Grow()!
    CHECK(pool.Get(static_cast<size_t>(appended_after)) == "append-after-widen");
    CHECK(pool.Intern("append-after-widen", 0x77777705ull) != appended_after);
  }

  // Scenario 2: cross the boundary via Append() while indexed entries exist,
  // both between grows (mask 0xfffffff0, 4 indexed) and coinciding with Grow()
  // (mask 0xffffffe0, 20 indexed filling the initial 32 slots to 5/8).
  for (const auto [mask, initial_indexed, target_size] :
       std::initializer_list<std::tuple<uint32_t, size_t, size_t>>{
           {kSmallTagMask, 4, 20},
           {0xffffffe0u, 20, 36},
       }) {
    auto pool = StringPool::WithTagMaskForTest(&resource, &resource, mask);
    std::vector<std::pair<std::string, int64_t>> indexed;
    for (size_t i = 0; i < initial_indexed; ++i) {
      std::string s = "idx-" + std::to_string(i);
      indexed.emplace_back(s, pool.Intern(s));
    }
    CHECK(pool.tag_mask_for_test() == mask);
    std::vector<std::pair<std::string, int64_t>> appended;
    while (pool.size() < target_size) {
      std::string s = "app-" + std::to_string(pool.size());
      appended.emplace_back(s, pool.Append(s, HashText(s)));
    }
    // Tag mask is still non-zero until the next Insert().
    CHECK(pool.tag_mask_for_test() == mask);
    for (const auto& [s, id] : indexed) CHECK(pool.Intern(s) == id);
    const auto trigger_id = pool.Intern("trigger-after-append");
    CHECK(trigger_id == static_cast<int64_t>(target_size));
    CHECK(pool.tag_mask_for_test() == 0);
    indexed.emplace_back("trigger-after-append", trigger_id);

    // Grow further and re-verify indexed and unindexed separation.
    for (size_t i = 0; i < 64; ++i) {
      std::string s = "more-" + std::to_string(i);
      indexed.emplace_back(s, pool.Intern(s));
    }
    for (const auto& [s, id] : indexed) {
      CHECK(pool.Intern(s) == id);
      CHECK(pool.Get(static_cast<size_t>(id)) == s);
    }
    for (const auto& [s, id] : appended) {
      CHECK(pool.Get(static_cast<size_t>(id)) == s);
      CHECK(pool.Intern(s) != id);
    }
  }

  // Scenario 3: Append() crosses boundary before any Intern() (empty slots_).
  {
    auto pool = StringPool::WithTagMaskForTest(&resource, &resource, kSmallTagMask);
    for (size_t i = 0; i < 18; ++i) {
      CHECK(pool.Append("only-append-" + std::to_string(i), i) == int64_t(i));
    }
    const auto first_intern = pool.Intern("first-intern", 123);
    CHECK(first_intern == 18);
    CHECK(pool.tag_mask_for_test() == 0);
    CHECK(pool.Intern("first-intern", 123) == 18);
    CHECK(pool.Intern("only-append-0", 0) != 0);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

void HashTextUsesEveryByte() {
  using namespace quixote::detail;
  CHECK(HashText(std::string_view{}) == HashText(""));
  // All lengths up to a few of the largest steps. Each text ends where its memory ends, so ASan sees a read
  // that goes too far.
  std::vector<uint64_t> zeros;
  for (size_t size = 0; size <= 160; ++size) {
    zeros.push_back(HashText(std::string(size, '\0')));
    const auto exact = std::make_unique<char[]>(size);
    for (size_t i = 0; i < size; ++i) exact[i] = static_cast<char>(i * 31 + 7);
    const std::string_view text(exact.get(), size);
    const auto hash = HashText(text);
    // It does not matter where the text lies.
    std::string moved(size + 8, '\xff');
    for (size_t offset = 0; offset < 8; ++offset) {
      if (size) std::memcpy(moved.data() + offset, exact.get(), size);
      CHECK(HashText(std::string_view(moved.data() + offset, size)) == hash);
    }
    for (size_t i = 0; i < size; ++i)
      for (const int bit : {0x01, 0x80}) {
        exact[i] ^= static_cast<char>(bit);
        CHECK(HashText(text) != hash);
        exact[i] ^= static_cast<char>(bit);
      }
  }
  std::ranges::sort(zeros);
  CHECK(std::ranges::adjacent_find(zeros) == zeros.end());

  // Texts of more than 48 bytes are read in three parts side by side. This one takes that step just once, so
  // nothing after it hides that two words, or two parts, could change places.
  std::string text;
  for (const char letter : {'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H'}) text.append(8, letter);
  const auto hash = HashText(text);
  for (size_t a = 0; a < 8; ++a)
    for (size_t b = 0; b < a; ++b)
      for (const size_t words : {1, 2}) {
        if (words == 2 && (a % 2 || b % 2)) continue;
        auto other = text;
        std::swap_ranges(other.begin() + 8 * a, other.begin() + 8 * (a + words), other.begin() + 8 * b);
        CHECK(HashText(other) != hash);
      }
}

// Callers take slots from the low bits and partitions from the high ones. Similar texts must spread over both
// as if by chance: 65,536 of them over 256 places are 256 each, give or take 16.
void HashTextSpreadsSimilarTexts() {
  using namespace quixote::detail;
  const auto spreads = [](const auto& text) {
    std::vector<uint64_t> hashes;
    std::array<int, 256> low{}, high{};
    for (uint32_t i = 0; i < 65536; ++i) {
      const auto hash = hashes.emplace_back(HashText(text(i)));
      ++low[hash & 255];
      ++high[hash >> 56];
    }
    std::ranges::sort(hashes);
    const auto even = [](const auto& places) {
      return std::ranges::all_of(places, [](int count) { return count > 128 && count < 384; });
    };
    return std::ranges::adjacent_find(hashes) == hashes.end() && even(low) && even(high);
  };
  const auto padded = [](uint32_t i) { auto digits = std::to_string(i); return std::string(9 - digits.size(), '0') + digits; };
  CHECK(spreads([](uint32_t i) { return std::to_string(i); }));
  CHECK(spreads([&](uint32_t i) { return "Customer#" + padded(i); }));
  CHECK(spreads([&](uint32_t i) { return "https://example.com/a/long/path/to/a/page?number=" + padded(i); }));
  CHECK(spreads([&](uint32_t i) { return padded(i) + ".example.com/a/long/path/to/a/page/that/ends/the/same"; }));
  // Decimals are hashed by their bytes. Bits far apart, and only a few of them, differ here.
  CHECK(spreads([](uint32_t i) { return std::string(reinterpret_cast<const char*>(&i), sizeof(i)) + std::string(12, '\0'); }));
  CHECK(spreads([](uint32_t i) {
    std::string bits(16, '\0');
    for (size_t b = 0; b < 16; ++b) if (i >> b & 1) bits[b] = 0x10;
    return bits;
  }));
}

// Rows that start groups wait in the queues, also if they arrive one partition after the
// other, as the groups of another partitioned grouping do. The partition that serves as
// the sample comes last here, so each of the others first has far more rows than it. A
// key that many rows share is grouped, and no other partition with it. BIT_XOR keeps
// rows with the same key apart until they are grouped.
void RowsOfNewGroupsWaitInAnyOrder() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").BitXor(), CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  constexpr size_t partitions = 16, chunk_rows = 64, batch_rows = 4096, keys = 32 * batch_rows;
  auto feed = [&](RadixGroupState& radix, const std::vector<Cell>& rows) {
    for (size_t first = 0; first < rows.size(); first += batch_rows) {
      const std::vector<Cell> batch(rows.begin() + first, rows.begin() + std::min(rows.size(), first + batch_rows));
      const auto input = FixtureBatch(schema, {batch, batch});
      CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, batch.size(), {}, 4 * batch.size()).empty());
    }
  };
  auto finish = [&](RadixGroupState& radix) {
    for (size_t worker = 0; worker < 2; ++worker) radix.FinishWorkerFlush(worker);
    for (size_t p = 0; p < partitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
  };
  auto grouped = [&](RadixGroupState& radix) {
    size_t groups = 0;
    for (const auto& target : radix.targets()) groups += target.state ? target.state->size() : 0;
    return groups;
  };
  std::vector<Cell> all;
  for (size_t i = 0; i < keys; ++i) all.push_back(int64_t(i * 7919));
  RadixGroupState usual(&resource, &resource, budget, plan, 2, partitions, chunk_rows, 64 << 10);
  feed(usual, all);
  finish(usual);
  CHECK(grouped(usual) == keys);

  // A small budget makes small blocks, so that a partition has a dozen of them.
  auto tight = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  RadixGroupState radix(&resource, &resource, tight, plan, 2, partitions, chunk_rows, 64 << 10);
  radix.Defer();
  for (size_t p = partitions; p-- > 0;) {
    std::vector<Cell> rows;
    for (size_t i = 0; i < usual.targets()[p].state->size(); ++i) rows.push_back(usual.targets()[p].state->Key(i)[0]);
    feed(radix, rows);
  }
  // The sample is grouped, and a few blocks of each other partition.
  CHECK(grouped(radix) < keys / 2);
  const size_t before = grouped(radix), queued = radix.queued_bytes();
  feed(radix, std::vector<Cell>(keys, usual.targets()[3].state->Key(0)[0]));
  CHECK(radix.queued_bytes() < queued + queued / 4);
  CHECK(grouped(radix) < before + keys / 8);
  finish(radix);
  CHECK(grouped(radix) == keys);
}

// Whether the rows of all partitions wait depends on a sample of one. If the context that groups the sample loses its
// processor, here because it may not drain anything, its rows go on arriving. The other partitions must then find out
// for themselves that their rows repeat few keys. The minimum keeps rows with the same key apart until they are
// grouped.
void RowsDoNotWaitForALateSample() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").Min(), CountRows()});
  constexpr size_t partitions = 16, chunk_rows = 64, batch_rows = 4096, batches = 64, few = 4000;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  auto feed = [&](RadixGroupState& radix, size_t worker, const std::vector<Cell>& rows, size_t drain_rows) {
    const auto input = FixtureBatch(schema, {rows, rows});
    CHECK(radix.ScatterBatch(worker, scratch, Columns(input), 0, rows.size(), {}, drain_rows).empty());
  };
  auto finish = [&](RadixGroupState& radix) {
    for (size_t worker = 0; worker < 2; ++worker) radix.FinishWorkerFlush(worker);
    for (size_t p = 0; p < partitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
    size_t groups = 0;
    for (const auto& target : radix.targets()) groups += target.state ? target.state->size() : 0;
    return groups;
  };
  for (const bool repeat : {false, true}) {
    const size_t keys = repeat ? few : batches * batch_rows;
    std::vector<Cell> all;
    for (size_t i = 0; i < keys; ++i) all.push_back(int64_t(i * 7919));
    RadixGroupState usual(&resource, &resource, budget, plan, 2, partitions, chunk_rows, 64 << 10);
    feed(usual, 0, all, SIZE_MAX);
    CHECK(finish(usual) == keys);
    std::unordered_set<int64_t> sampled;
    for (size_t i = 0; i < usual.targets()[0].state->size(); ++i) sampled.insert(usual.targets()[0].state->Key(i)[0]);

    RadixGroupState radix(&resource, &resource, budget, plan, 2, partitions, chunk_rows, 64 << 10);
    radix.Defer();
    for (size_t batch = 0; batch < batches; ++batch) {
      std::vector<Cell> late, others;
      for (size_t i = 0; i < batch_rows; ++i) {
        const auto key = int64_t((batch * batch_rows + i) % keys * 7919);
        (sampled.contains(key) ? late : others).push_back(key);
      }
      feed(radix, 0, late, 0);
      feed(radix, 1, others, 4 * others.size());
    }
    const size_t bytes = batches * batch_rows * radix.layout().row_stride;
    if (repeat) CHECK(radix.queued_bytes() < bytes / 4);
    else CHECK(radix.queued_bytes() > bytes / 4);
    CHECK(finish(radix) == keys);
  }
}

// Rows with few groups do not wait: the groups take less memory. But only the beginning of an input of known length
// decides that. If the rows start to repeat groups later, those that waited have taken the memory already, and only one
// pass over all of them repays it. The minimum keeps rows with the same key apart until they are grouped.
void TheBeginningDecidesWhetherRowsWait() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").Min(), CountRows()});
  constexpr size_t partitions = 4, chunk_rows = 16, batch_rows = 1024, batches = 32, rows = batches * batch_rows;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  // The share of all rows that wait at the end of input, if the keys repeat after so many. One partition is the sample,
  // whose rows never wait.
  const auto waiting = [&](size_t keys, std::optional<uint64_t> input_rows) {
    KernelScratch scratch(&resource);
    RadixGroupState radix(&resource, &resource, budget, plan, 1, partitions, chunk_rows, 64 << 10);
    radix.Defer(input_rows);
    for (size_t first = 0; first < rows; first += batch_rows) {
      std::vector<Cell> batch;
      for (size_t i = first; i < first + batch_rows; ++i) batch.push_back(int64_t(i % keys * 7919));
      const auto input = FixtureBatch(schema, {batch, batch});
      CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, batch_rows, {}, 4 * batch_rows).empty());
    }
    const auto queued = radix.queued_bytes();
    radix.FinishWorkerFlush(0);
    size_t groups = 0, counted = 0;
    for (size_t p = 0; p < partitions; ++p) {
      while (!radix.DrainPartitionFinal(p)) {}
      const auto& group = *radix.targets()[p].state;
      groups += group.size();
      for (size_t id = 0; id < group.size(); ++id) counted += group.accumulators()[id * 2 + 1].count;
    }
    CHECK(groups == keys && counted == rows);
    return double(queued) / double(rows * radix.layout().row_stride);
  };
  CHECK(waiting(rows, rows) > 0.6);
  CHECK(waiting(rows / 4, rows) > 0.6);   // The first quarter has a new key in each row.
  CHECK(waiting(rows / 16, rows) < 0.2);  // It has each key four times.
  // If nobody knows how far the input goes on, its rows wait only as long as they need no more than their groups.
  CHECK(waiting(rows / 4, {}) < 0.2);
  // So it is if more rows come than were expected.
  CHECK(waiting(rows / 8, rows / 2) < 0.2);
}

// A pass over few rows finds little of a large table in the cache. So the rows of a partition wait until there are
// enough for one: 768 KiB with their text, or fewer if the free memory could not take a group for each.
void PartitionsCollectRowsForAPass() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, false, {}}, {"n", Type::Int64, false, {}}}, {}}, numbers{{{"n", Type::Int64, false, {}}}, {}};
  constexpr size_t partitions = 4, chunk_rows = 64, batch_rows = 2000, rows = 10 * batch_rows;
  // The most rows that wait after a batch of new keys, which spread evenly.
  const auto most = [&](const char* key, size_t group_bytes, size_t held_bytes, bool hand_over = false) {
    const auto plan = BindGroupBy(BindInput(schema), {Col(key)}, {CountRows()});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    const auto held = MutableBuffer::Allocate(budget, held_bytes);
    RadixGroupState radix(&resource, &resource, budget, plan, 1, partitions, chunk_rows, 8 << 20, group_bytes);
    GroupContext own;
    const size_t padding = std::string_view(key) == "k" ? 200 : 0;
    size_t waiting = 0, groups = 0;
    for (size_t first = 0; first < rows; first += batch_rows) {
      std::vector<Cell> values;
      std::vector<std::string> texts;
      for (size_t i = 0; i < batch_rows; ++i) {
        values.push_back(int64_t((first + i) * 7919));
        texts.push_back(std::to_string(*values.back()) + std::string(padding, 'x'));
      }
      const auto fixed = FixtureBatch(numbers, {values});
      const auto text = MakeStrings(budget, batch_rows, 4, [&](size_t i) -> StringValue { return texts[i]; });
      const std::array columns{text, Columns(fixed)[0]};
      if (hand_over && !first) {
        own.Init(&resource, plan);
        AccumulateGroups(scratch, plan, columns, 0, 1000, {}, *own.state);
        CHECK(radix.FlushLocalGroupState(0, own) && radix.PartialBytes());
      }
      CHECK(radix.ScatterBatch(0, scratch, columns, 0, batch_rows, {}, SIZE_MAX).empty());
      waiting = std::max(waiting, radix.PendingRows());
    }
    radix.FinishWorkerFlush(0);
    for (size_t p = 0; p < partitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
    for (const auto& target : radix.targets()) groups += target.state->size();
    CHECK(groups == rows);
    return waiting;
  };
  const size_t few = partitions * (RadixGroupState::kFewestPassRows + chunk_rows);
  CHECK(most("n", 64, 0) == rows);  // 5,000 rows of a number for each partition are far from 768 KiB.
  CHECK(most("n", 64, 32 << 20) == rows);
  CHECK(most("n", 640, 0) <= few);  // An eighth of 64 MiB would take 3,276 such groups in each partition,
  CHECK(most("n", 320, 40 << 20) <= few);  // and what is left here fewer still.
  CHECK(most("k", 64, 0) <= few);  // As many texts of 200 bytes fill 768 KiB.
  CHECK(most("n", 64, 0, true) <= few);  // Groups that a context handed over do not wait for more rows.
}

// Once nearly all contexts have nothing left to read, the rows of the last ones wait in the queues, and all contexts group
// them. That goes for full queues too, but not for rows that need more than an eighth of the free memory with their groups.
void RowsWaitForTheEndOfTheInput() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, false, {}}, {"n", Type::Int64, false, {}}}, {}}, numbers{{{"n", Type::Int64, false, {}}}, {}};
  constexpr size_t partitions = 4, chunk_rows = 8, batch_rows = 128, rows = 4 * batch_rows;
  struct Case { const char* key; size_t group_bytes; bool input_ends = true, hand_over = false; };
  const auto all_wait = [&](const Case& c) {
    const auto plan = BindGroupBy(BindInput(schema), {Col(c.key)}, {CountRows()});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    RadixGroupState radix(&resource, &resource, budget, plan, 1, partitions, chunk_rows, 1 << 10, c.group_bytes);
    if (c.input_ends) radix.InputEnds();
    GroupContext own;
    size_t waiting = 0, groups = 0;
    for (size_t first = 0; first < rows; first += batch_rows) {
      std::vector<Cell> values;
      std::vector<std::string> texts;
      for (size_t i = 0; i < batch_rows; ++i) {
        values.push_back(int64_t((first + i) * 7919));
        texts.push_back(std::to_string(*values.back()) + std::string(1000, 'x'));
      }
      const auto fixed = FixtureBatch(numbers, {values});
      const auto text = MakeStrings(budget, batch_rows, 4, [&](size_t i) -> StringValue { return texts[i]; });
      const std::array columns{text, Columns(fixed)[0]};
      if (c.hand_over && !first) {
        own.Init(&resource, plan);
        AccumulateGroups(scratch, plan, columns, 0, batch_rows / 2, {}, *own.state);
        CHECK(radix.FlushLocalGroupState(0, own) && radix.PartialBytes());
      }
      CHECK(radix.ScatterBatch(0, scratch, columns, 0, batch_rows, {}, SIZE_MAX).empty());
      waiting = std::max(waiting, radix.PendingRows());
    }
    radix.FinishWorkerFlush(0);
    for (size_t p = 0; p < partitions; ++p) while (!radix.DrainPartitionFinal(p)) {}
    for (const auto& target : radix.targets()) groups += target.state ? target.state->size() : 0;
    CHECK(groups == rows);
    return waiting >= rows;  // Groups that were handed over count as well.
  };
  CHECK(all_wait({"n", 64}));
  CHECK(!all_wait({.key = "n", .group_bytes = 64, .input_ends = false}));
  CHECK(!all_wait({"n", 2048}));
  CHECK(!all_wait({"k", 64}));  // The texts take more than the share.
  CHECK(!all_wait({.key = "n", .group_bytes = 64, .hand_over = true}));  // Such groups take more memory than in a table.
}

// One context at a time groups a partition's queued rows. A context that
// cannot do so, here because it may drain nothing, must not queue a key that
// most of its rows share without limit. It groups those rows itself, and they
// join the partition's groups at end of input. BIT_XOR keeps rows with the
// same key apart until they are grouped.
void PartitionThatFillsFasterThanItDrainsIsGroupedByItsContext() {
  using namespace quixote::detail;
  const Schema schema{{{"s", Type::Utf8, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const Schema numbers{{{"v", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("s")}, {Col("v").Sum(), CountRows(), Col("v").BitXor()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget), results(budget);
  constexpr size_t partitions = 16, chunk_rows = 64, queue_bytes = 64 << 10, batch_rows = 4096;
  RadixGroupState radix(&resource, &results, budget, plan, 2, partitions, chunk_rows, queue_bytes);
  KernelScratch scratch(&resource);
  std::array<GroupContext, 2> own;
  std::map<std::string, std::pair<int64_t, int64_t>> expected;
  // One row of `every` takes one of 6,000 keys in turn. The others share a key.
  auto feed = [&](size_t worker, size_t first, size_t rows, size_t every, size_t drain_rows) {
    std::vector<Cell> values;
    std::vector<std::string> keys;
    for (size_t i = first; i < first + rows; ++i) {
      keys.push_back(i % every ? "the key most rows share" : "key-" + std::to_string(i / every % 6000));
      values.push_back(int64_t(i % 5));
      auto& total = expected[keys.back()];
      total.first += int64_t(i % 5);
      ++total.second;
    }
    const auto fixed = FixtureBatch(numbers, {values});
    const auto text = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue { return keys[i]; });
    std::array columns{text, Columns(fixed)[0]};
    const auto own_rows = radix.ScatterBatch(worker, scratch, columns, 0, rows, {}, drain_rows);
    if (!own_rows.empty()) {
      if (!own[worker].state) own[worker].Init(&resource, plan);
      AccumulateGroups(scratch, plan, columns, 0, rows, own_rows, *own[worker].state);
    }
    return own_rows.size();
  };
  size_t kept = 0;
  for (size_t batch = 0; batch < 16; ++batch) {
    kept = feed(0, batch * batch_rows, batch_rows, 8, 0);
    // The limit is twice the target and one more chunk for each partition.
    // Queued without limit, these batches would hold over 5 MiB.
    CHECK(radix.queued_bytes() <= 4 * queue_bytes);
  }
  // By now the context keeps every row of the shared key.
  CHECK(kept >= batch_rows / 8 * 7);
  // A context that may drain one chunk's rows queues one chunk of the shared
  // key. It takes one chunk from the queue and leaves the rest of it.
  const size_t queued = radix.queued_bytes(), pending = radix.PendingRows();
  CHECK(feed(1, 1, chunk_rows, SIZE_MAX, chunk_rows) == 0);
  CHECK(radix.PendingRows() == pending);
  CHECK(radix.queued_bytes() >= queued - queued / 8);
  // A context that drains its share queues the same keys and takes none back.
  for (size_t batch = 0; batch < 4; ++batch)
    CHECK(feed(1, batch * batch_rows, batch_rows, 8, 4 * batch_rows) == 0);
  // The rows not yet grouped are the queued ones and those this context has
  // staged for the partitions.
  CHECK(radix.PendingBytes() > radix.queued_bytes());
  CHECK(radix.PendingRows() > 0 && radix.PendingRows() <= 20 * batch_rows);
  // End of input goes in steps, as the pipeline takes them between returns
  // to the scheduler.
  for (size_t worker = 0; worker < 2; ++worker) {
    size_t steps = 1;
    while (!radix.FlushLocalGroupState(worker, own[worker], 1000)) ++steps;
    if (worker == 0) CHECK(steps > 1);
    radix.FinishWorkerFlush(worker);
  }
  size_t drain_steps = 0;
  for (size_t p = 0; p < partitions; ++p) {
    do ++drain_steps; while (!radix.DrainPartitionFinal(p, 100));
  }
  // The pipeline takes the partitions as its result by a swap with its own
  // vector, which needs the two to allocate from one resource. The tables
  // stay on the other.
  std::pmr::vector<GroupContext> result(&results);
  CHECK(radix.targets().get_allocator() == result.get_allocator());
  result.swap(radix.targets());
  for (size_t p = 0; p < partitions; ++p) {
    if (!result[p].state) continue;
    const auto& groups = *result[p].state;
    for (size_t id = 0; id < groups.size(); ++id) {
      // Each key is in one partition only, so it is found once.
      const auto found = expected.find(std::string(groups.strings.Get(groups.Key(id)[0])));
      CHECK(found != expected.end());
      CHECK(groups.accumulators()[id * 3].sum == static_cast<uint64_t>(found->second.first));
      CHECK(groups.accumulators()[id * 3 + 1].count == static_cast<uint64_t>(found->second.second));
      expected.erase(found);
    }
  }
  CHECK(expected.empty());
  CHECK(drain_steps > partitions);
  CHECK(radix.queued_bytes() == 0 && radix.PendingBytes() == 0 && radix.PendingRows() == 0);
}

// Short and full partials for the same key can arrive in either order, in
// both the handover to a partition and the replay of a spilled partition.
void MixedNumericPartials() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")},
      {CountRows(), Col("v").Sum().Alias("s"), Col("v").Avg().Alias("a")});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 8 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  GroupState source(&resource, plan, &resource);
  const auto input = FixtureBatch(schema, {{1, 2, 3, 1}, {INT32_MIN, {}, INT32_MAX, {}}});
  AccumulateGroups(scratch, plan, Columns(input), 0, input.num_rows(), {}, source);
  const auto& frame = GroupState::SpillSchema(plan);
  size_t pos = 0;
  const auto small = source.EncodePartials(budget, frame, pos, 3, 96);
  CHECK(small.num_rows() == 3 && pos == 3);
  // A count above 32 bits, an ordinary sum out of range, and a wide total
  // with the same low bits as a small one all need the full representation.
  for (size_t id = 0; id < source.size(); ++id) {
    const auto key = source.Key(id)[0];
    if (key == 1) source.accumulators()[id * 3].count = uint64_t{1} << 32;
    if (key == 2) source.accumulators()[id * 3 + 1] = {.sum = uint64_t{1} << 32, .count = 1};
    if (key == 3) source.Decimal(id, 2).high = 1;
  }
  const auto full = source.EncodeSelectedPartials(budget, frame, std::array<uint32_t, 3>{2, 0, 1});
  for (bool partition : {false, true}) {
    GroupState target(&resource, plan, &resource);
    if (partition) {
      SwissTable table(&resource);
      swiss_util::TempVectorStack stack(&resource, 8 * SwissTable::kMiniBatchLength);
      target.MergePartialsWithSwiss(full, table, stack);
      target.MergePartialsWithSwiss(small, table, stack);
    } else {
      target.MergePartials(small);
      target.MergePartials(full);
    }
    CHECK(target.size() == 3);
    for (size_t id = 0; id < target.size(); ++id) {
      const auto key = target.Key(id)[0];
      const auto acc = target.accumulators().subspan(id * 3, 3);
      const auto& total = target.Decimal(id, 2);
      if (key == 1) {
        CHECK(acc[0].count == (uint64_t{1} << 32) + 2);
        CHECK(ExactTotal(acc[1]) == 2LL * INT32_MIN);
        CHECK(acc[2].count == 2 && total.low == UInt128(2LL * INT32_MIN) && total.high == ~UInt128{0});
      } else if (key == 2) {
        CHECK(acc[0].count == 2);
        CHECK(ExactTotal(acc[1]) == int64_t{1} << 32);
        CHECK(acc[2].count == 0 && total.low == 0 && total.high == 0);
      } else {
        CHECK(key == 3 && acc[0].count == 2);
        CHECK(ExactTotal(acc[1]) == 2LL * INT32_MAX);
        CHECK(acc[2].count == 2 && total.low == 2ULL * INT32_MAX && total.high == 1);
      }
    }
  }
}

// A spill can begin while a context has handed over only some of its groups.
// The partitions hold those, and the spill writes them from there, so it must
// write the context's other groups only: every group reaches the disk once.
void WorkerHalfHandedOverSpillsTheRest() {
  using namespace quixote::detail;
  const Schema schema{{{"s", Type::Utf8, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const Schema numbers{{{"v", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("s")}, {Col("v").Sum(), CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  constexpr size_t partitions = 16, rows = 4096, handed = 1500;
  RadixGroupState radix(&resource, &resource, budget, plan, 1, partitions, 64, 64 << 10);
  KernelScratch scratch(&resource);
  GroupContext own;
  own.Init(&resource, plan);
  std::map<std::string, std::pair<int64_t, int64_t>> expected;
  for (size_t batch = 0; batch < 2; ++batch) {
    std::vector<Cell> values;
    std::vector<std::string> keys;
    for (size_t i = batch * rows; i < (batch + 1) * rows; ++i) {
      keys.push_back("key-" + std::to_string(i % 6000));
      values.push_back(int64_t(i % 5));
      auto& total = expected[keys.back()];
      total.first += int64_t(i % 5);
      ++total.second;
    }
    const auto fixed = FixtureBatch(numbers, {values});
    const auto text = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue { return keys[i]; });
    std::array columns{text, Columns(fixed)[0]};
    AccumulateGroups(scratch, plan, columns, 0, rows, {}, *own.state);
  }
  CHECK(!radix.FlushLocalGroupState(0, own, handed));
  CHECK(!radix.WorkerLocalFlushed(0) && radix.LocalFlushPosition(0) == handed);
  // What the spill writes: the context's groups from that position on, and
  // the partial batches queued for each partition.
  GroupState written(&resource, plan, &resource);
  const auto& frame = GroupState::SpillSchema(plan);
  for (size_t position = radix.LocalFlushPosition(0); position < own.state->SpillExtent();)
    written.MergePartials(own.state->EncodePartials(budget, frame, position, 1000, 1 << 20));
  for (size_t p = 0; p < partitions; ++p) {
    while (auto batch = radix.PopPartials(p)) written.MergePartials(*batch);
  }
  CHECK(written.size() == expected.size());
  for (size_t id = 0; id < written.size(); ++id) {
    const auto found = expected.find(std::string(written.strings.Get(written.Key(id)[0])));
    CHECK(found != expected.end());
    CHECK(written.accumulators()[id * 2].sum == static_cast<uint64_t>(found->second.first));
    CHECK(written.accumulators()[id * 2 + 1].count == static_cast<uint64_t>(found->second.second));
  }
}

// A partial repeats every string of its group. With long keys the groups of
// one step would take far more memory encoded than a step may use, so a step
// that is given a byte limit hands over fewer groups. The keys of the first
// groups are the longest, and later long and short ones alternate, so no step
// can go by the size of the groups before it.
void HandoverStepsAreBoundedByBytes() {
  using namespace quixote::detail;
  const Schema schema{{{"s", Type::Utf8, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const Schema numbers{{{"v", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("s")}, {Col("v").Sum(), CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  constexpr size_t partitions = 16, rows = 2048, key_bytes = 32 << 10, step_bytes = 256 << 10;
  RadixGroupState radix(&resource, &resource, budget, plan, 1, partitions, 64, 64 << 10);
  KernelScratch scratch(&resource);
  GroupContext own;
  own.Init(&resource, plan);
  std::vector<Cell> values(rows, Cell{1});
  std::vector<std::string> keys;
  size_t bytes = 0;
  for (size_t i = 0; i < rows; ++i) {
    keys.push_back(std::string(i < 64 || i / 200 % 2 ? key_bytes : 8, 'k') + std::to_string(i));
    bytes += keys.back().size();
  }
  const auto fixed = FixtureBatch(numbers, {values});
  const auto text = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue { return keys[i]; });
  std::array columns{text, Columns(fixed)[0]};
  AccumulateGroups(scratch, plan, columns, 0, rows, {}, *own.state);
  // All 2,048 groups are within the row limit and encode to over 30 MiB.
  size_t steps = 0, handed = 0;
  for (bool done = false; !done; ++steps) {
    done = radix.FlushLocalGroupState(0, own, 32768, step_bytes);
    size_t step = 0, encoded = 0;
    for (size_t p = 0; p < partitions; ++p) {
      while (auto batch = radix.PopPartials(p)) {
        step += batch->num_rows();
        encoded += Columns(*batch)[0].values.size();
      }
    }
    CHECK(step && encoded <= step_bytes);
    // A step is only smaller if the next group would not fit.
    CHECK(done || encoded + key_bytes + 64 > step_bytes);
    handed += step;
  }
  CHECK(handed == rows && steps > bytes / step_bytes);
  CHECK(!radix.PartialBytes());

  // A group that is larger than a step goes alone.
  own.Init(&resource, plan);
  AccumulateGroups(scratch, plan, columns, 0, 3, {}, *own.state);
  for (size_t group = 0; group < 3; ++group) {
    CHECK(radix.FlushLocalGroupState(0, own, 32768, 100) == (group == 2));
    CHECK(radix.PartialBytes() > key_bytes);
    size_t groups = 0;
    for (size_t p = 0; p < partitions; ++p)
      while (auto batch = radix.PopPartials(p)) groups += batch->num_rows();
    CHECK(groups == 1);
  }
}

// Groups that share a string take little memory in a table and much more once
// they are encoded. Merged into their partitions they share it again. The
// bytes that wait are counted, a call merges about as many as it is asked for,
// and nothing is lost or counted twice.
void PartialsThatWaitMergeIntoTheirPartitions() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"s", Type::Utf8, false, {}}}, {}};
  const Schema numbers{{{"k", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k"), Col("s")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  BudgetResource resource(budget);
  constexpr size_t partitions = 16, contexts = 2, rows = 1000, shared_bytes = 20 << 10;
  RadixGroupState radix(&resource, &resource, budget, plan, contexts, partitions, 64, 64 << 10);
  KernelScratch scratch(&resource);
  const std::string shared(shared_bytes, 's');
  // Both contexts have the same groups, which would take 40 MB encoded.
  for (size_t context = 0; context < contexts; ++context) {
    GroupContext own;
    own.Init(&resource, plan);
    std::vector<Cell> keys;
    for (size_t i = 0; i < rows; ++i) keys.push_back(int64_t(i));
    const auto fixed = FixtureBatch(numbers, {keys});
    const auto text = MakeStrings(budget, rows, 4, [&](size_t) -> StringValue { return shared; });
    std::array columns{Columns(fixed)[0], text};
    AccumulateGroups(scratch, plan, columns, 0, rows, {}, *own.state);
    for (bool done = false; !done;) {
      done = radix.FlushLocalGroupState(context, own, 32768, 1 << 20);
      const auto waits = radix.PartialBytes();
      CHECK(waits > shared_bytes && waits <= 1 << 20);
      radix.DrainPartials(context, 1);  // One batch at least.
      CHECK(radix.PartialBytes() && radix.PartialBytes() < waits);
      radix.DrainPartials(context, SIZE_MAX);
      CHECK(!radix.PartialBytes());
    }
  }
  size_t groups = 0;
  for (size_t p = 0; p < partitions; ++p) {
    CHECK(radix.DrainPartitionFinal(p));
    const auto& target = radix.targets()[p].state;
    if (!target) continue;
    groups += target->size();
    for (size_t id = 0; id < target->size(); ++id) {
      CHECK(target->accumulators()[id].count == contexts);
      CHECK(target->strings.Get(target->Key(id)[1]) == shared);
    }
  }
  CHECK(groups == rows);
}

// Single-text-key handover merges directly into the partition without building
// a temporary GroupState, preserving null keys, staged overlaps, and extended
// aggregates (MIN(string), AVG).
void DirectTextKeyHandoverMergesNullAndExtendedAggregates() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, true, {}}, {"v", Type::Int64, true, {}}, {"s", Type::Utf8, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")},
                                {CountRows(), Col("v").Sum(), Col("v").Avg(), Col("s").Min()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  BudgetResource resource(budget);
  constexpr size_t partitions = 16;
  RadixGroupState radix(&resource, &resource, budget, plan, 2, partitions, 1, 1);
  KernelScratch scratch(&resource);

  auto make_input = [&](std::span<const std::optional<std::string_view>> keys,
                        std::span<const Cell> vals,
                        std::span<const std::optional<std::string_view>> strs) {
    const Schema numbers{{{"v", Type::Int64, true, {}}}, {}};
    const auto fixed = FixtureBatch(numbers, {{vals.begin(), vals.end()}});
    auto make_str = [&](std::span<const std::optional<std::string_view>> items) {
      return MakeStrings(budget, items.size(), 4, [&](size_t i) -> StringValue {
        return items[i] ? StringValue(*items[i]) : StringValue{};
      });
    };
    std::array cols{make_str(keys), Columns(fixed)[0], make_str(strs)};
    return MakeSinkBatch(budget, schema, keys.size(), cols);
  };

  // Worker 0 stages rows first (so partitions already hold keys including null),
  // then worker 1 hands over local groups overlapping those keys plus new ones.
  const std::array<std::optional<std::string_view>, 4> staged_k{std::nullopt, "alpha", "beta", "alpha"};
  const std::array<Cell, 4> staged_v{Cell{10}, Cell{20}, Cell{30}, Cell{40}};
  const std::array<std::optional<std::string_view>, 4> staged_s{"z", "m", "q", "b"};
  const auto staged_batch = make_input(staged_k, staged_v, staged_s);
  CHECK(radix.ScatterBatch(0, scratch, Columns(staged_batch), 0, 4, {}, 1024).empty());
  radix.FinishWorkerFlush(0);
  size_t staged_groups = 0;
  for (size_t p = 0; p < partitions; ++p) {
    if (radix.targets()[p].state) staged_groups += radix.targets()[p].state->size();
  }
  CHECK(staged_groups == 3);

  GroupContext own;
  own.Init(&resource, plan);
  const std::array<std::optional<std::string_view>, 4> local_k{std::nullopt, "alpha", "gamma", "gamma"};
  const std::array<Cell, 4> local_v{Cell{5}, Cell{60}, Cell{7}, Cell{9}};
  const std::array<std::optional<std::string_view>, 4> local_s{"a", "d", "k", "c"};
  const auto local_batch = make_input(local_k, local_v, local_s);
  AccumulateGroups(scratch, plan, Columns(local_batch), 0, 4, {}, *own.state);
  while (!radix.FlushLocalGroupState(1, own, 32768)) {}
  radix.FinishWorkerFlush(1);

  for (size_t p = 0; p < partitions; ++p) {
    while (!radix.DrainPartitionFinal(p, 1024)) {}
  }

  struct Expected { uint64_t count; int64_t sum; std::string min_s; };
  std::map<std::optional<std::string>, Expected> observed;
  for (size_t p = 0; p < partitions; ++p) {
    const auto& ctx = radix.targets()[p];
    if (!ctx.state) continue;
    const auto& st = *ctx.state;
    for (size_t id = 0; id < st.size(); ++id) {
      std::optional<std::string> key;
      if (st.Valid(id)[0]) key = std::string(st.strings.Get(st.Key(id)[0]));
      const auto* acc = st.accumulators().data() + id * 4;
      Int128 avg_sum = 0;
      CHECK(st.Decimal(id, 2).Get(Type::Decimal128(38, 0), avg_sum));
      CHECK(acc[2].count == acc[0].count);
      CHECK(static_cast<int64_t>(avg_sum) == static_cast<int64_t>(acc[1].sum));
      const std::string min_s(st.aggregate_storage.strings[acc[3].sum]);
      CHECK(observed.emplace(std::move(key), Expected{acc[0].count, static_cast<int64_t>(acc[1].sum), min_s}).second);
    }
  }
  CHECK(observed.size() == 4);
  CHECK(observed.at(std::nullopt).count == 2 && observed.at(std::nullopt).sum == 15 && observed.at(std::nullopt).min_s == "a");
  CHECK(observed.at("alpha").count == 3 && observed.at("alpha").sum == 120 && observed.at("alpha").min_s == "b");
  CHECK(observed.at("beta").count == 1 && observed.at("beta").sum == 30 && observed.at("beta").min_s == "q");
  CHECK(observed.at("gamma").count == 2 && observed.at("gamma").sum == 16 && observed.at("gamma").min_s == "c");
}

std::vector<Batch> DrainAll(quixote::detail::RadixGroupState& radix, const quixote::detail::BoundPlan& plan,
                            const std::shared_ptr<quixote::detail::QueryBudget>& budget,
                            quixote::detail::BudgetResource& resource, bool spill = false) {
  radix.FinishWorkerFlush(0);
  std::vector<Batch> out;
  for (size_t p = 0; p < radix.num_partitions(); ++p) {
    while (spill && radix.DrainSpillSlice(p, 1)) {}
    while (!radix.DrainPartitionFinal(p, 1)) {}
    auto& groups = radix.targets()[p].state;
    if (groups) out.push_back(quixote::detail::ReduceGroups(budget, &resource, plan, *groups, 0, groups->size()));
  }
  CHECK(radix.queued_bytes() == 0 && radix.PendingRows() == 0 && radix.PendingBytes() == 0);
  return out;
}

// A row joins the staged row of its key if the same columns are null, also
// from a later batch and with other keys in between.
void RepeatedKeysShareAStagedRow() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")},
                                {Col("v").Sum(), Col("v").Count(), CountRows(), Col("v").Cast(Type::Int16).Avg()});
  for (const bool spill : {false, true}) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
    BudgetResource resource(budget);
    RadixGroupState radix(&resource, &resource, budget, plan, 1, 16, 64, 64 << 10);
    KernelScratch scratch(&resource);
    const auto input = FixtureBatch(schema, {{7, 42, 42, 42, 1713, 42, 2177, 42, {}, 12},
                                            {2,  1,  2, {},    4,  5,   {},  7,  8,  9}});
    CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, 10, {}, 0).empty());
    // 7, 42 with a value, 42 without one, 1713, 2177, null and 12.
    CHECK(radix.PendingRows() == 7);
    CHECK(radix.PendingBytes() == 7 * radix.layout().row_stride);
    const auto later = FixtureBatch(schema, {{1713, 5, 1713, 1713, 1713}, {1, 6, 2, 3, 4}});
    CHECK(radix.ScatterBatch(0, scratch, Columns(later), 0, 5, {}, 0).empty());
    CHECK(radix.PendingRows() == 8);
    CHECK(SortedRows(Table::FromBatches(plan.schema, DrainAll(radix, plan, budget, resource, spill))) ==
          (Rows{{{}, 8, 1, 1, std::bit_cast<int64_t>(8.0)}, {5, 6, 1, 1, std::bit_cast<int64_t>(6.0)},
                {7, 2, 1, 1, std::bit_cast<int64_t>(2.0)}, {12, 9, 1, 1, std::bit_cast<int64_t>(9.0)},
                {42, 15, 4, 5, std::bit_cast<int64_t>(3.75)}, {1713, 14, 5, 5, std::bit_cast<int64_t>(2.8)},
                {2177, {}, 0, 1, {}}}));
  }
}

// The tuples of a partition are counted some at a time. Each call goes on where the last one ended.
// If nearly every tuple has a key of its own, the first call stops and the tuples stay.
void PartitionCountsItsTuplesInSteps() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, true, {}}, {"x", Type::Int64, true, {}}}, {}};
  const auto tuples = BindGroupBy(BindInput(schema), {Col("k"), Col("x")}, {});
  const auto count = BindGroupBy(tuples, {Col("k")}, {Col("x").Count()});
  for (const int64_t keys : {3, 900}) {
    const auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 8 << 20);
    std::map<std::string, int64_t> counts;
    {
      BudgetResource resource(budget);
      RadixGroupState radix(&resource, &resource, budget, tuples, 1, 16, 64, 64 << 10);
      KernelScratch scratch(&resource);
      std::vector<std::string> names;
      std::vector<Cell> x;
      for (int64_t i = 0; i < 900; ++i) {
        names.push_back("key " + std::to_string(i % keys));
        x.push_back(i < 3 ? Cell{} : Cell{i / 2});
      }
      const auto text = MakeStrings(budget, 900, 4, [&](size_t i) -> StringValue { return i % keys ? StringValue(names[i]) : std::nullopt; });
      const auto numbers = FixtureBatch(Schema{{schema.fields[1]}, {}}, {x});
      const std::array columns{text, Columns(numbers)[0]};
      CHECK(radix.ScatterBatch(0, scratch, columns, 0, 900, {}, 0).empty());
      radix.FinishWorkerFlush(0);
      size_t calls = 0;
      for (size_t p = 0; p < radix.num_partitions(); ++p) {
        while (!radix.DrainPartitionFinal(p)) {}
        do { ++calls; } while (!radix.CountPrefixes(p, count, 10));
        const auto& state = radix.targets()[p].state;
        if (!state) continue;
        const bool counted = &state->plan == &count;
        CHECK(counted == (keys == 3) && (!counted || state->size() <= 3));
        const auto rows = SortedTextRows(Table::FromBatches(count.schema,
            {counted ? ReduceGroups(budget, &resource, count, *state, 0, state->size())
                     : ReduceTuples(budget, &resource, count, *state, 0, state->size())}));
        for (const auto& row : rows) counts[row[0]] += std::stoll(row[1].substr(2));
      }
      CHECK(keys == 3 ? calls > 2 * radix.num_partitions() : calls == radix.num_partitions());
    }
    CHECK(ledger->stats().working_live_bytes == 0);
    // The first three rows have no value.
    CHECK(counts.size() == size_t(keys) && counts["<NULL>"] == 900 / keys - 1 && counts["S:key 2"] == 900 / keys - 1);
    CHECK(counts[keys == 3 ? "S:key 1" : "S:key 899"] == (keys == 3 ? 299 : 1));
  }
}

// What it takes to finish the partitions is known before, also if a frequent key sends most tuples to further partitions. At the end some
// rows still wait, for which the arrays and the lookups may have to grow. That depends on how many there are.
void FurtherPartitionsCountUntilTheEnd() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"x", Type::Int64, false, {}}}, {}};
  const auto tuples = BindGroupBy(BindInput(schema), {Col("k"), Col("x")}, {});
  constexpr size_t kBatch = 1000, kPartitions = 16;
  size_t seen_at_the_end = 0;
  for (size_t batches = 20; batches < 120; batches += 4) {
    const auto ledger = std::make_shared<MemoryLedger>();
    const auto budget = std::make_shared<QueryBudget>(ledger, 256 << 20);
    BudgetResource resource(budget);
    RadixGroupState radix(&resource, &resource, budget, tuples, 1, kPartitions, 64, 64 << 10);
    {
      GroupState seen(&resource, tuples, &resource);
      for (int64_t i = 0; i < 1000; ++i) {
        const std::array<int64_t, 2> key{i % 2 ? 7 : i, i};
        const std::array<uint8_t, 2> valid{1, 1};
        seen.FindOrInsert(key, valid, HashGroupKey(HashGroupKey(0, key[0], 1), key[1], 1));
      }
      radix.DivideByPrefix(1, seen, 256 << 20);
    }
    CHECK(radix.targets().size() > kPartitions);
    PartitionHooks().crowd_groups = 100;
    KernelScratch scratch(&resource);
    for (size_t batch = 0; batch < batches; ++batch) {
      std::vector<Cell> k, x;
      for (int64_t i = 0; i < int64_t{kBatch}; ++i) k.push_back(i % 10 ? 7 : i), x.push_back(int64_t(batch * kBatch) + i);
      CHECK(radix.ScatterBatch(0, scratch, Columns(FixtureBatch(schema, {k, x})), 0, kBatch, {}, SIZE_MAX).empty());
    }
    PartitionHooks().crowd_groups = 0;
    radix.FinishWorkerFlush(0);
    const auto before = ledger->stats().working_live_bytes, to_come = radix.BytesToFinish();
    const auto peak_before = ledger->stats().peak_working_bytes;
    while (!radix.LookedUp()) while (!radix.RunLookup(radix.ClaimLookup(), SIZE_MAX).done) {}
    size_t groups = 0;
    for (size_t p = 0; p < radix.targets().size(); ++p) {
      while (!radix.DrainPartitionFinal(p)) {}
      if (const auto& state = radix.targets()[p].state) groups += state->size();
    }
    CHECK(groups == batches * kBatch && PartitionHooks().crowded_partitions);
    // Only a new peak shows what the end took.
    const auto peak = ledger->stats().peak_working_bytes;
    if (peak == peak_before) continue;
    ++seen_at_the_end;
    if (peak > before + to_come) throw std::runtime_error("the end took " + std::to_string(peak - before) + " bytes and not " + std::to_string(to_come));
  }
  CHECK(seen_at_the_end);
}

// A Float64 cell as SortedTextRows writes it: its bits.
std::string FloatCell(double value) { return "F:" + std::to_string(std::bit_cast<int64_t>(value)); }

std::vector<std::vector<std::string>> StageAndDrain(const Schema& schema, const Batch& input, const std::vector<Expr>& keys,
                                                    const std::vector<Expr>& values, size_t staged_rows,
                                                    size_t partitions = 16) {
  using namespace quixote::detail;
  const auto plan = BindGroupBy(BindInput(schema), keys, values);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  BudgetResource resource(budget);
  RadixGroupState radix(&resource, &resource, budget, plan, 1, partitions, 64, 1 << 20);
  KernelScratch scratch(&resource);
  CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, input.num_rows(), {}, 0).empty());
  CHECK(radix.PendingRows() == staged_rows);
  return SortedTextRows(Table::FromBatches(plan.schema, DrainAll(radix, plan, budget, resource)));
}

// Every key is compared in full. The first two tuples have hashes that agree in
// all the bits that find a staged row.
void StagedRowsCompareWholeKeys() {
  using TextRows = std::vector<std::vector<std::string>>;
  const Schema pair{{{"a", Type::Int64, false, {}}, {"b", Type::Int64, false, {}}}, {}};
  const auto tuples = FixtureBatch(pair, {{1, 1, 1, 1}, {4572982, 13544497, 13544497, 4572982}});
  CHECK((StageAndDrain(pair, tuples, {Col("a"), Col("b")}, {CountRows()}, 3) ==
         TextRows{{"I:1", "I:13544497", "I:2"}, {"I:1", "I:4572982", "I:2"}}));
  // An Int32 takes half a word of the row, here after a whole one and alone.
  const Schema half{{{"a", Type::Int64, false, {}}, {"b", Type::Int32, false, {}}}, {}};
  CHECK((StageAndDrain(half, FixtureBatch(half, {{1, 1, 1, 1}, {4572982, 13544497, 13544497, 4572982}}), {Col("a"), Col("b")},
                       {CountRows()}, 3) == TextRows{{"I:1", "I:13544497", "I:2"}, {"I:1", "I:4572982", "I:2"}}));
  CHECK((StageAndDrain(half, FixtureBatch(half, {{1, 1, 1, 1}, {9165096, 52079762, 52079762, 9165096}}), {Col("b")},
                       {CountRows()}, 3) == TextRows{{"I:52079762", "I:2"}, {"I:9165096", "I:2"}}));
  // Both zeros are one key, and so are all NaNs.
  const Schema wide{{{"d", Type::Decimal128(38, 0), false, {}}, {"a", Type::Int64, false, {}},
                     {"b", Type::Int64, false, {}}}, {}};
  const auto floats = FixtureBatch(wide, {{10, 10, 11, 10, 10, 10}, {0, 0, 0, 0, 0, 3}, {1, -1, 1, 0, 0, 1}});
  CHECK((StageAndDrain(wide, floats, {Col("d"), Col("a").Divide(Col("b"))}, {CountRows()}, 4) ==
         TextRows{{"D:0:10", FloatCell(0), "I:2"}, {"D:0:10", FloatCell(3), "I:1"}, {"D:0:10", FloatCell(std::nan("")), "I:2"},
                  {"D:0:11", FloatCell(0), "I:1"}}));
}

// The repeat count takes the byte that a second byte of validity bits needs.
void RowsWithTwoValidityBytesAreNotMerged() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  const auto input = FixtureBatch(schema, {{1, 1, 1, 1}, {5, {}, 6, 7}});
  std::vector<Expr> counts;
  for (int i = 0; i < 8; ++i) counts.push_back(Col("v").Count().Alias("n" + std::to_string(i)));
  CHECK((StageAndDrain(schema, input, {Col("k")}, counts, 4) ==
         std::vector<std::vector<std::string>>{{"I:1", "I:3", "I:3", "I:3", "I:3", "I:3", "I:3", "I:3", "I:3"}}));
}

// A staged row stands for at most 256 input rows, and its decimal sums must
// fit their storage.
void StagedRowsSplitBeforeTheyOverflow() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"d", Type::Decimal128(18, 0), false, {}}}, {}};
  constexpr int64_t value = 999'999'999'999'999'999;
  const auto input = FixtureBatch(schema, {std::vector<Cell>(600, 5), std::vector<Cell>(600, value)});
  for (const bool sums : {false, true}) {
    // A row that does not fit leaves the sum before it as it was.
    const auto plan = BindGroupBy(BindInput(schema), {Col("k")},
                                  sums ? std::vector<Expr>{CountRows(), Col("k").Sum(), Col("d").Sum()}
                                       : std::vector<Expr>{CountRows()});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
    BudgetResource resource(budget);
    RadixGroupState radix(&resource, &resource, budget, plan, 1, 16, 256, 64 << 10);
    KernelScratch scratch(&resource);
    CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, 600, {}, 0).empty());
    // Nine values of 18 nines fit 64 bits, and ten do not.
    CHECK(radix.PendingRows() == (sums ? 67 : 3));
    const auto out = DrainAll(radix, plan, budget, resource);
    CHECK(out.size() == 1 && out[0].num_rows() == 1);
    CHECK(ReadLane(ColumnVector(Type::Int64, Columns(out[0])[1]), 0) == 600);
    if (!sums) continue;
    CHECK(ReadLane(ColumnVector(Type::Int64, Columns(out[0])[2]), 0) == 3000);
    CHECK(ReadLane(ColumnVector(plan.schema.fields[3].type, Columns(out[0])[3]), 0) == Int128{600} * value);
  }
}

// Each kind of sum in a staged row, at the ends of its range.
void StagedSumsAreExact() {
  using TextRows = std::vector<std::vector<std::string>>;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}},
                       {"d", Type::Decimal128(19, 0), false, {}}, {"e", Type::Decimal128(19, 0), false, {}}}, {}};
  const auto sum = [&](const Expr& value, const std::vector<Cell>& v, size_t staged_rows,
                       const std::vector<Cell>& e = {}) {
    const auto input = FixtureBatch(schema, {std::vector<Cell>(v.size(), 1), v, v, e.empty() ? v : e});
    return StageAndDrain(schema, input, {Col("k")}, {value}, staged_rows);
  };
  // 256 of the largest unsigned values take 40 bits.
  CHECK((sum(Col("v").Cast(Type::UInt32).Avg(), std::vector<Cell>(256, UINT32_MAX), 1) ==
         TextRows{{"I:1", FloatCell(4294967295.0)}}));
  // Two rows whose sum does not fit stay apart, and the third one brings the total back.
  CHECK((sum(Col("v").Sum(), {INT64_MAX, 5, -9}, 2) == TextRows{{"I:1", "I:9223372036854775803"}}));
  const auto twice = Col("v").Cast(Type::UInt64).Add(Col("v").Cast(Type::UInt64));
  CHECK((sum(twice.Avg(), {INT64_MAX, INT64_MAX}, 1) == TextRows{{"I:1", FloatCell(18446744073709551616.0)}}));
  // The average of a wide integer adds in 64 bits while that fits.
  CHECK((sum(Col("v").Avg(), {INT64_MAX, INT64_MAX, INT64_MAX}, 3) == TextRows{{"I:1", FloatCell(9223372036854775808.0)}}));
  CHECK((sum(Col("v").Avg(), {INT64_MIN, INT64_MIN, INT64_MAX}, 2) == TextRows{{"I:1", FloatCell(-3074457345618258432.0)}}));
  // Two values of 81 * 10^36 fit 128 bits, and three do not. The sum of all five
  // fits a decimal again, and the sum of the first three does not.
  constexpr int64_t big = 9'000'000'000'000'000'000;
  const auto product = Col("d").Multiply(Col("e"));
  CHECK((sum(product.Sum(), std::vector<Cell>(5, big), 2, {big, big, big, -big, -big}) ==
         TextRows{{"I:1", "D:4391018798566292957:13469514488231231488"}}));
  CHECK((sum(product.Avg(), std::vector<Cell>(4, big), 1, {big, big, -big, -big}) == TextRows{{"I:1", FloatCell(0)}}));
  bool rejected = false;
  try {
    sum(product.Sum(), std::vector<Cell>(3, big), 2);
  } catch (const EngineError& error) {
    rejected = error.code() == ErrorCode::Invalid;
  }
  CHECK(rejected);
}

// Text keys are the same only if each of them is, null and empty apart. A key
// too long for a shared chunk is staged each time. It also sends the chunk of
// its partition on, so it comes last: platforms hash text differently, and any
// other key can be in that partition.
void RepeatedTextKeysShareAStagedRow() {
  using namespace quixote::detail;
  const Schema schema{{{"a", Type::Utf8, true, {}}, {"b", Type::Utf8, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("a"), Col("b")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  BudgetResource resource(budget);
  RadixGroupState radix(&resource, &resource, budget, plan, 1, 16, 64, 1 << 20);
  KernelScratch scratch(&resource);
  const std::string large(40'000, 'x');
  const std::vector<std::pair<StringValue, StringValue>> keys{
      {"a", "bc"}, {"ab", "c"}, {"a", "bc"}, {{}, "bc"}, {"", "bc"}, {"a", {}}, {"a", ""},
      {{}, "bc"}, {"", "bc"}, {"a", {}}, {"a", "bc"}, {"a", ""}, {"ab", "c"}, {"a", "bd"}, {large, "y"}, {large, "y"}};
  std::array columns{MakeStrings(budget, keys.size(), 4, [&](size_t i) { return keys[i].first; }),
                     MakeStrings(budget, keys.size(), 4, [&](size_t i) { return keys[i].second; })};
  const auto input = MakeSinkBatch(budget, schema, keys.size(), columns);
  CHECK(radix.ScatterBatch(0, scratch, Columns(input), 0, keys.size(), {}, 0).empty());
  CHECK(radix.PendingRows() == 9);
  const auto rows = SortedTextRows(Table::FromBatches(plan.schema, DrainAll(radix, plan, budget, resource)));
  CHECK((rows == std::vector<std::vector<std::string>>{
      {"<NULL>", "S:bc", "I:2"}, {"S:", "S:bc", "I:2"}, {"S:a", "<NULL>", "I:2"}, {"S:a", "S:", "I:2"},
      {"S:a", "S:bc", "I:3"}, {"S:a", "S:bd", "I:1"}, {"S:ab", "S:c", "I:2"}, {"S:" + large, "S:y", "I:2"}}));
  // With one text key a staged row keeps its hash in place of its length, and
  // the next row says where the string ends. Two partitions hold five keys, so
  // some rows have a next one.
  const Schema one{{{"a", Type::Utf8, true, {}}}, {}};
  const std::vector<StringValue> single{"a", "", {}, "b", "a", "", {}, "b", "ab", "a", large, large};
  std::array column{MakeStrings(budget, single.size(), 4, [&](size_t i) { return single[i]; })};
  const auto texts = MakeSinkBatch(budget, one, single.size(), column);
  // The two long ones stand together. In a column they are one row.
  for (const auto& [key, staged] : {std::pair(Col("a"), 6), std::pair(Col("a").Lower(), 7)})
    CHECK((StageAndDrain(one, texts, {key}, {CountRows()}, staged, 2) == std::vector<std::vector<std::string>>{
        {"<NULL>", "I:2"}, {"S:", "I:2"}, {"S:a", "I:3"}, {"S:ab", "I:1"}, {"S:b", "I:2"}, {"S:" + large, "I:2"}}));
}

// With MIN and MAX of texts a row joins a staged row whose texts are the answer for both. Bytes compare unsigned.
void RowsJoinIfTheStagedTextsStay() {
  using namespace quixote::detail;
  using TextRows = std::vector<std::vector<std::string>>;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}, {"a", Type::Utf8, true, {}},
                       {"b", Type::Utf8, true, {}}}, {}};
  const Schema numbers{{schema.fields[0], schema.fields[1]}, {}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  struct Row { int64_t k; Cell v; StringValue a, b; };
  const auto run = [&](const std::vector<Row>& rows, const std::vector<Expr>& values, size_t staged_rows) {
    std::vector<Cell> k, v;
    for (const auto& row : rows) { k.push_back(row.k); v.push_back(row.v); }
    const auto fixed = FixtureBatch(numbers, {k, v});
    const std::array columns{Columns(fixed)[0], Columns(fixed)[1],
                             MakeStrings(budget, rows.size(), 4, [&](size_t i) { return rows[i].a; }),
                             MakeStrings(budget, rows.size(), 4, [&](size_t i) { return rows[i].b; })};
    return StageAndDrain(schema, MakeSinkBatch(budget, schema, rows.size(), columns), {Col("k")}, values, staged_rows);
  };
  const auto a = Col("a"), b = Col("b");
  // Equal texts and larger ones join for MIN. The beginning of a text is smaller than the text.
  const std::vector<Row> beginnings{{1, 1, "ab", {}}, {1, 2, "ab", {}}, {1, 3, "abc", {}}, {1, 4, "a", {}}, {1, 5, "ab", {}},
                                    {1, 6, "", {}},   {1, 7, "a", {}},  {2, 8, "z", {}}};
  CHECK((run(beginnings, {a.Min()}, 4) == TextRows{{"I:1", "S:"}, {"I:2", "S:z"}}));
  CHECK((run(beginnings, {a.Max()}, 3) == TextRows{{"I:1", "S:abc"}, {"I:2", "S:z"}}));
  // As signed bytes, 0xC3 would be smaller than an ASCII letter.
  const std::vector<Row> high{{1, 1, "z", {}}, {1, 1, "\xC3\xA9", {}}, {1, 1, "z", {}}, {1, 1, "\xC3\xA9", {}}};
  CHECK((run(high, {a.Min()}, 1) == TextRows{{"I:1", "S:z"}}));
  CHECK((run(high, {a.Max()}, 2) == TextRows{{"I:1", "S:\xC3\xA9"}}));
  // Two texts have to stay both. One row can be right for `a` and wrong for `b`.
  const std::vector<Row> both{{1, 1, "m", "m"}, {1, 2, "n", "l"}, {1, 3, "l", "n"}, {1, 4, "n", "n"}, {1, 5, "z", "a"}, {1, 6, "m", "m"}};
  CHECK((run(both, {a.Min(), b.Max(), Col("v").Sum(), CountRows()}, 2) == TextRows{{"I:1", "S:l", "S:n", "I:21", "I:6"}}));
  CHECK((run(both, {a.Min(), b.Min(), Col("v").Count(), Col("v").Cast(Type::Int16).Avg()}, 5) ==
         TextRows{{"I:1", "S:l", "S:a", "I:6", FloatCell(3.5)}}));
  // A null joins only another one, and an empty text is no null.
  const std::vector<Row> nulls{{1, 1, {}, "x"}, {1, {}, "b", "x"}, {1, 3, {}, "x"}, {1, 4, "", "x"}, {1, 5, {}, "x"}, {1, {}, "c", "x"},
                               {2, 7, {}, {}},  {2, 8, {}, {}}};
  CHECK((run(nulls, {a.Min(), a.Max(), b.Max(), CountRows()}, 5) ==
         TextRows{{"I:1", "S:", "S:c", "S:x", "I:6"}, {"I:2", "<NULL>", "<NULL>", "<NULL>", "I:2"}}));
  // Texts that fall for MIN never let a row join. A text too long for a shared chunk is staged each time.
  std::vector<std::string> names;
  for (int i = 0; i < 300; ++i) names.push_back(std::to_string(999 - i));
  std::vector<Row> falling;
  for (const auto& name : names) falling.push_back({1, 1, name, {}});
  CHECK((run(falling, {a.Min(), CountRows()}, 300) == TextRows{{"I:1", "S:700", "I:300"}}));
  CHECK((run(falling, {a.Max(), CountRows()}, 2) == TextRows{{"I:1", "S:999", "I:300"}}));
  const std::string large(70'000, 'x');
  CHECK((run({{1, 1, large, {}}, {1, 1, large, {}}, {1, 1, "y", {}}, {1, 1, "z", {}}}, {a.Min(), CountRows()}, 3) ==
         TextRows{{"I:1", "S:" + large, "I:4"}}));
  // A sum that does not fit leaves both rows as they were.
  CHECK((run({{1, INT64_MAX, "a", {}}, {1, INT64_MAX, "b", {}}, {1, -1, "c", {}}}, {a.Min(), Col("v").Avg()}, 2) ==
         TextRows{{"I:1", "S:a", FloatCell(6148914691236517205.0)}}));
}

// If few rows of a call join, the next one does not look for rows to join, and the one after it does again.
void RowsLookAgainAfterACallWithoutJoins() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"a", Type::Utf8, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("a").Min(), CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  BudgetResource resource(budget);
  RadixGroupState radix(&resource, &resource, budget, plan, 1, 16, 64, 1 << 20);
  KernelScratch scratch(&resource);
  const std::vector<Cell> keys(4, 1);
  const auto fixed = FixtureBatch(Schema{{schema.fields[0]}, {}}, {keys});
  size_t staged = 0;
  const auto stage = [&](const std::array<std::string_view, 4>& texts, size_t added) {
    const std::array columns{Columns(fixed)[0], MakeStrings(budget, 4, 4, [&](size_t i) -> StringValue { return texts[i]; })};
    CHECK(radix.ScatterBatch(0, scratch, columns, 0, 4, {}, 0).empty());
    CHECK(radix.PendingRows() == (staged += added));
  };
  stage({"f", "e", "d", "c"}, 4);
  stage({"x", "x", "x", "x"}, 4);
  stage({"b", "x", "x", "x"}, 1);
  stage({"x", "x", "x", "x"}, 0);
  CHECK((SortedTextRows(Table::FromBatches(plan.schema, DrainAll(radix, plan, budget, resource))) ==
         std::vector<std::vector<std::string>>{{"I:1", "S:b", "I:16"}}));
}

class PeakResource final : public std::pmr::memory_resource {
 public:
  size_t live = 0, peak = 0;

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    peak = std::max(peak, live += bytes);
    return std::pmr::new_delete_resource()->allocate(bytes, alignment);
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override {
    live -= bytes;
    std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

// A query decides from this estimate whether its table can take another batch,
// so no batch may allocate more. Every row here starts a group. Batches of
// different sizes make arrays double once, several times or not at all.
void GrowthBytesCoverTheNextBatch() {
  using namespace quixote::detail;
  const Schema schema{{{"s", Type::Utf8, false, {}}, {"v", Type::Int64, false, {}},
                       {"d", Type::Decimal128(30, 2), false, {}}, {"t", Type::Utf8, false, {}}}, {}};
  const Schema numbers{{schema.fields[1], schema.fields[2]}, {}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  constexpr size_t text_bytes = 100;
  const auto s = Col("s"), v = Col("v");
  for (const auto& keys : {std::vector<Expr>{v}, {v, v, v, v, v}, {s}, {s, v}, {s, v, Col("t")}, {s, v, s, v, s}}) {
    std::vector<Expr> named;
    for (size_t i = 0; i < keys.size(); ++i) named.push_back(keys[i].Alias("k" + std::to_string(i)));
    const auto plan = BindGroupBy(BindInput(schema), named, {CountRows(), Col("d").Sum(), Col("v").Max()});
    const size_t texts = std::ranges::count_if(plan.keys, [](const auto& key) { return key->type.has_byte_offsets(); });
    PeakResource resource;
    KernelScratch scratch(std::pmr::new_delete_resource());
    GroupContext groups;
    groups.Init(&resource, plan);
    size_t next = 0;
    for (const size_t rows : {1, 3, 700, 16, 9000, 500, 500, 500, 500, 500, 500, 500, 500, 500, 500, 500, 20'000}) {
      std::vector<Cell> values;
      std::vector<std::string> names;
      for (size_t i = 0; i < rows; ++i) {
        values.push_back(int64_t(next++ * 7919 % 40'009));
        names.push_back(std::to_string(*values.back()));
        names.back().resize(text_bytes, 'x');
      }
      const auto fixed = FixtureBatch(numbers, {values, values});
      const auto text = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue { return names[i]; });
      const auto other = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue {
        return std::string_view(names[i]).substr(0, text_bytes / 2);
      });
      const std::array columns{text, Columns(fixed)[0], Columns(fixed)[1], other};
      const auto growth = groups.state->GrowthBytes(rows);
      CHECK(growth);
      const auto before = resource.peak = resource.live;
      AccumulateGroups(scratch, plan, columns, 0, rows, {}, *groups.state);
      CHECK(groups.state->size() == next);
      // A block of text holds 64 KiB, and the last one can stay almost empty.
      const size_t text_growth = texts ? (2 * rows * text_bytes >> 16) + 2 << 16 : 0;
      CHECK(resource.peak - before <= *growth + text_growth);
    }
  }
}

// Fails the allocation it is told to, as a query at its memory limit does.
class FailingResource final : public std::pmr::memory_resource {
 public:
  explicit FailingResource(std::pmr::memory_resource* upstream) : upstream_(upstream) {}
  size_t allocations = 0;
  size_t fail_at = SIZE_MAX;

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (++allocations == fail_at) throw EngineError(ErrorCode::ResourceLimit, "memory limit exceeded");
    return upstream_->allocate(bytes, alignment);
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override { upstream_->deallocate(p, bytes, alignment); }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  std::pmr::memory_resource* upstream_;
};

// Arrays of counts turn into a hash table before a merge. Without the memory for that they stay as
// they are.
void CountsStayWithoutMemoryForATable() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  BudgetResource resource(budget);
  std::vector<Cell> keys;
  for (int64_t i = 0; i < 3000; ++i) keys.push_back(i % 1000);
  const auto input = FixtureBatch(schema, {keys});
  auto column = Columns(input)[0];
  column.validity = {};
  size_t failures = 0;
  for (size_t fail_at = 1;; ++fail_at) {
    FailingResource failing(&resource);
    GroupState groups(&failing, plan, &resource);
    CHECK(groups.AccumulateDense({&column, 1}, 0, input.num_rows(), {}, 1 << 20, 64));
    const auto words = groups.DistinctWords();
    CHECK(words && groups.size() == 1000);
    failing.allocations = 0;
    failing.fail_at = fail_at;
    bool failed = false;
    try { groups.MaterializeDistinct(); }
    catch (const EngineError&) { failed = true; }
    failing.fail_at = SIZE_MAX;
    if (failed) {
      ++failures;
      CHECK(groups.DistinctWords() == words && groups.size() == 1000);
      groups.MaterializeDistinct();
    }
    CHECK(!groups.DistinctWords() && groups.size() == 1000);
    for (size_t id = 0; id < groups.size(); ++id) CHECK(groups.Valid(id)[0] && groups.accumulators()[id].count == 3);
    if (!failed) break;
  }
  CHECK(failures > 0);
}

// A context that runs out of memory while it adds groups to a partition can
// stop after it stored their keys and before it made their aggregate slots.
// The query has failed, but other contexts are still in their batches. None
// of them may add to that partition or read it.
void PartitionLeftHalfGroupedIsNotUsedAgain() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").Sum(), CountRows()});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  constexpr size_t partitions = 16, rows = 1024;
  auto batch = [&](int64_t first) {
    std::vector<Cell> keys, values;
    for (int64_t i = first; i < first + int64_t(rows); ++i) {
      keys.push_back(i << 20);
      values.push_back(i % 7);
    }
    return FixtureBatch(schema, {keys, values});
  };
  const std::array input{batch(0), batch(rows), batch(2 * rows)};
  const auto later = batch(3 * rows);
  size_t half_grouped = 0;
  // Fail each allocation in turn, until a run needs fewer than that.
  for (size_t fail_at = 1;; ++fail_at) {
    FailingResource failing(&resource);
    RadixGroupState radix(&failing, &resource, budget, plan, 2, partitions, 64, 4 << 10);
    KernelScratch scratch(&resource);
    failing.allocations = 0;
    failing.fail_at = fail_at;
    bool failed = false;
    try {
      for (const auto& b : input) CHECK(radix.ScatterBatch(0, scratch, Columns(b), 0, rows, {}, 4 * rows).empty());
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      failed = true;
    }
    if (failing.allocations < fail_at) break;
    // The search for neighbors with the same key goes without the memory that it does not get.
    if (!failed) continue;
    failing.fail_at = SIZE_MAX;
    std::array<size_t, partitions> groups{};
    std::array<bool, partitions> half{};
    for (size_t p = 0; p < partitions; ++p) {
      const auto& target = radix.targets()[p].state;
      if (!target) continue;
      groups[p] = target->size();
      half[p] = target->accumulators().size() != target->size() * 2;
      half_grouped += half[p];
    }
    // Another context, still in its batch, brings keys for every partition.
    // It may keep some rows for its own groups; the query has failed and
    // nothing reads them.
    (void)radix.ScatterBatch(1, scratch, Columns(later), 0, rows, {}, 4 * rows);
    for (size_t p = 0; p < partitions; ++p) {
      if (half[p]) CHECK(radix.targets()[p].state->size() == groups[p]);
    }
  }
  // The allocation that fails between the keys and the slots is among them.
  CHECK(half_grouped > 0);
}

// A query that meets its memory limit while contexts share partitions reports
// that limit and gives back all it holds.
void PartitionedGroupingReportsTheMemoryLimit() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  std::vector<Batch> input;
  constexpr int64_t distinct = 100000;
  for (int64_t batch = 0; batch < 40; ++batch) {
    std::vector<Cell> keys, values;
    for (int64_t i = batch * 4096; i < (batch + 1) * 4096; ++i) {
      keys.push_back((i * 7919 % distinct) << 20);
      values.push_back(i % 13);
    }
    input.push_back(FixtureBatch(schema, {keys, values}));
  }
  auto runtime = MakeTestRuntime({4, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, input))
      .GroupBy({Col("k")}, {Col("v").Sum(), Col("v").Avg(), CountRows()});
  const auto expected = SortedRows(query.Collect({.max_contexts = 1}));
  CHECK(expected.size() == size_t(distinct));
  size_t failed = 0, finished = 0;
  for (const uint64_t limit : {8u << 20, 44u << 20}) {
    try {
      CHECK(SortedRows(query.Collect({.memory_limit = limit, .max_contexts = 4})) == expected);
      ++finished;
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      ++failed;
    }
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  CHECK(failed && finished);
}

constexpr bool kPartitionedGrouping = true;

// The pipeline tests below make a grouping partitioned at this many groups in a context, so
// that a few thousand rows go through the handover and the partitions. The spill tests keep
// the ordinary thresholds.
constexpr size_t kTestActivationGroups = 512;

std::vector<std::vector<std::string>> SortedTextRows(const Table& table) {
  using namespace quixote::detail;
  std::vector<std::vector<std::string>> rows(table.num_rows());
  const auto& fields = table.schema().fields;
  size_t row_base = 0;
  for (const auto& batch : table.batches()) {
    const auto cols = Columns(batch);
    for (size_t r = 0; r < batch.num_rows(); ++r) {
      auto& out = rows[row_base + r];
      out.reserve(fields.size());
      for (size_t c = 0; c < fields.size(); ++c) {
        const auto type = fields[c].type;
        const auto v = ColumnVector(type, cols[c]);
        if (v.validity && !bits::GetBit(v.validity, v.offset + r)) {
          out.push_back("<NULL>");
        } else if (type.has_byte_offsets()) {
          out.push_back("S:" + std::string(*ReadString(v, r)));
        } else if (type == Type::Float64) {
          const double d = FloatValue(ReadLane(v, r), type);
          out.push_back("F:" + std::to_string(FloatKey(d)));
        } else if (type.id() == TypeId::Decimal128) {
          const Int128 x = ReadLane(v, r);
          out.push_back("D:" + std::to_string(static_cast<int64_t>(x >> 64)) + ":" +
                        std::to_string(static_cast<uint64_t>(x)));
        } else {
          out.push_back("I:" + std::to_string(static_cast<int64_t>(ReadLane(v, r))));
        }
      }
    }
    row_base += batch.num_rows();
  }
  std::sort(rows.begin(), rows.end());
  return rows;
}

bool HasSpan(const std::optional<QueryProfile>& profile, std::string_view name) {
  if (!profile) return false;
  return std::ranges::any_of(profile->spans, [&](const TraceSpan& s) { return s.name == name; });
}

// Narrow, signed and unsigned words merge between the partitions of two contexts.
void PartitionedBitAggregates() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const std::array<StringValue, 8> keys{"a", "b", "a", {}, "b", "c", "a", {}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  const auto key = MakeStrings(budget, keys.size(), 4, [&](size_t i) { return keys[i]; });
  const auto values = FixtureBatch({{schema.fields[1]}, {}}, {{12, 7, 10, -1, {}, {}, 9, 5}});
  const auto batch = MakeBatch(budget, schema, keys.size(), std::array{key, Columns(values)[0]});
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 48 << 20);
  const auto v = Col("v");
  const auto high = v.TryCast(Type::UInt64).Multiply(LitUInt64(uint64_t{1} << 60));
  const auto result = session.FromSource(std::make_shared<BatchesSource>(Table::FromBatches(schema, {batch, batch, batch})))
      .GroupBy({Col("k"), Col("k").Lower().Alias("again")},
               {v.Cast(Type::Int8).BitAnd().Alias("a"), v.BitOr().Alias("o"), high.BitXor().Alias("x")})
      .Collect({.max_contexts = 2, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixBuild"));
  // Three equal batches leave the XOR of one. It is 15, 7 and 5 in the top four bits, and -1 has no unsigned value.
  CHECK(SortedTextRows(result) == (std::vector<std::vector<std::string>>{
      {"<NULL>", "<NULL>", "I:5", "I:-1", "I:5764607523034234880"}, {"S:a", "S:a", "I:8", "I:15", "I:-1152921504606846976"},
      {"S:b", "S:b", "I:7", "I:7", "I:8070450532247928832"}, {"S:c", "S:c", "<NULL>", "<NULL>", "<NULL>"}}));
}

// A worker's numbers can fit inside its string. Growing the key table while
// mapping later workers must not lose them or change which group owns them.
void MergedQuantileValues() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {ExprAccess::Store(Op::Collect, Col("v"), 0)});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  std::array<GroupContext, 4> groups;
  for (auto& group : groups) group.Init(&resource, plan);
  const auto add = [&](size_t worker, const Batch& input) {
    AccumulateGroups(scratch, plan, Columns(input), 0, input.num_rows(), {}, *groups[worker].state);
  };
  add(1, FixtureBatch(schema, {{4, 2, {}, 7}, {{}, 11, 12, {}}}, 3, true));
  add(0, FixtureBatch(schema, {{2, 2, {}, 9, 4}, {13, 14, {}, 15, 16}}));
  add(3, FixtureBatch(schema, {{7, 2, {}, 6}, {{}, 17, 18, {}}}));
  CHECK(!GroupNumberMerge::BatchBytes(groups, 31));  // One key alone exceeds the limit.
  auto& target = *groups[1].state;
  std::vector<Batch> batches;
  {
    GroupNumberMerge merge(&resource, groups, target, 32, nullptr);
    for (size_t begin = 0; begin < target.size();) {
      // The four values of key 2 take a whole batch by themselves.
      batches.push_back(merge.Output(budget, &resource, target, begin, nullptr));
      CHECK(batches.back().num_rows() > 0);
      begin += batches.back().num_rows();
    }
  }
  for (auto& group : groups) group.Reset();
  auto table = Table::FromBatches(plan.schema, batches);
  CHECK(Values(table, 0) == (std::vector<Cell>{4, 2, {}, 7, 9, 6}));
  CHECK(batches.size() == 3);
  const std::vector<std::vector<int64_t>> expected{{16}, {11, 13, 14, 17}, {12, 18}, {}, {15}, {}};
  size_t next = 0;
  for (const auto& batch : batches) {
    for (uint64_t i = 0; i < batch.num_rows(); ++i) {
      const auto bytes = StringAt(Columns(batch)[1], i);
      const auto& want = expected.at(next++);
      if (want.empty()) CHECK(!bytes);
      else {
        CHECK(bytes && bytes->size() == want.size() * sizeof(int64_t));
        CHECK(std::memcmp(bytes->data(), want.data(), bytes->size()) == 0);
      }
    }
  }

  // Just over the limit, the first batch used to copy nearly the entire
  // collection while every worker still held the same numbers.
  for (auto& group : groups) group.Init(&resource, plan);
  std::vector<Cell> keys;
  for (int64_t i = 0; i < 32; ++i) keys.push_back(i);
  auto input = FixtureBatch(schema, {keys, keys});
  add(0, input);
  add(1, input);
  const auto total = 2 * keys.size() * sizeof(int64_t);
  CHECK(!GroupNumberMerge::BatchBytes(groups, total));
  const auto bytes = GroupNumberMerge::BatchBytes(groups, total - sizeof(int64_t));
  CHECK(bytes);
  auto& first = *groups[0].state;
  GroupNumberMerge merge(&resource, groups, first, bytes, nullptr);
  auto batch = merge.Output(budget, &resource, first, 0, nullptr);
  CHECK(batch.num_rows() > 0 && batch.num_rows() < keys.size() / 2);
}

// Each group gets some of its numbers in a partial and the rest as staged
// rows. Narrow integers, decimals and nulls must agree across the two layouts.
void PartitionedQuantiles() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t i = 0; i < 12; ++i)
    batches.push_back(FixtureBatch(schema, {{1, 2, 1, 3}, {i, -1 - i, {}, {}}}, 3, true));
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 48 << 20);
  const auto v = Col("v");
  const auto wide = [](const Expr& e) {
    return e.Cast(Type::Decimal128(18, 0)).Multiply(LitDecimal("36893488147419103232"));
  };
  const auto table = Table::FromBatches(schema, std::move(batches));
  const auto result = session.FromSource(std::make_shared<BatchesSource>(table))
      .GroupBy({Col("k")}, {v.QuantileDisc(0.75).Alias("q"), v.Cast(Type::Int16).QuantileDisc(0.25).Alias("s"),
                            v.Cast(Type::Decimal128(12, 2)).QuantileDisc(0.5).Alias("d"), wide(v).QuantileDisc(0.75).Alias("w")})
      .Select({Col("k"), Col("q"), Col("s").Cast(Type::Int64).Alias("small"), Col("d").Cast(Type::Int64).Alias("middle"),
               Col("w").Equal(wide(Col("q"))).Alias("same")})
      .Collect({.max_contexts = 2, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixBuild"));
  CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixDrain"));
  CHECK(SortedRows(result) == (Rows{{1, 8, 2, 5, 1}, {2, -4, -10, -7, 1}, {3, {}, {}, {}, {}}}));
}

// A partition receives each group first as a context's finished state and then as single rows.
// Both must count, in either order, and a row that a filter or a null leaves out must not.
void PartitionedStoredRows() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, true, {}}, {"s", Type::Utf8, true, {}}, {"v", Type::Int64, true, {}}}, {}};
  const std::array<StringValue, 8> keys{"a", "b", "a", {}, "b", "c", "a", {}};
  const std::array<StringValue, 8> texts{"twelve", "seven", "ten", "", {}, "none", "a value too long to be kept inline", {}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  const auto key = MakeStrings(budget, keys.size(), 4, [&](size_t i) { return keys[i]; });
  const auto text = MakeStrings(budget, texts.size(), 4, [&](size_t i) { return texts[i]; });
  const auto values = FixtureBatch({{schema.fields[2]}, {}}, {{12, 7, 10, -1, {}, {}, 9, 5}});
  const auto batch = MakeBatch(budget, schema, keys.size(), std::array{key, text, Columns(values)[0]});
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 48 << 20);
  const auto s = Col("s"), v = Col("v");
  const auto result = session.FromSource(std::make_shared<BatchesSource>(Table::FromBatches(schema, {batch, batch, batch})))
      .GroupBy({Col("k")}, {s.StringAgg("+", {{"v"}}).Alias("joined"), s.ArgMin(v).Alias("least"),
                            v.First({{"v", true, true}}).Alias("null_first"),
                            v.Add(v).RegrSlope(v).Alias("slope"), CountRows().Alias("n")})
      .Collect({.max_contexts = 2, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixBuild"));
  CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixDrain"));
  const std::string longest = "S:a value too long to be kept inline";
  const std::string slope = "F:4611686018427387904", undefined = "F:9221120237041090560";  // 2 and NaN.
  CHECK(SortedTextRows(result) == (std::vector<std::vector<std::string>>{
      {"<NULL>", "S:++", "S:", "I:5", slope, "I:6"},
      {"S:a", longest + "+" + longest.substr(2) + "+" + longest.substr(2) + "+ten+ten+ten+twelve+twelve+twelve", longest, "I:12", slope, "I:9"},
      {"S:b", "S:seven+seven+seven", "S:seven", "<NULL>", undefined, "I:6"},
      {"S:c", "S:none+none+none", "<NULL>", "<NULL>", "<NULL>", "I:3"}}));
}

// The same for numbers that come first in an order. They are kept beside the group and not as bytes.
// Each batch has better rows than the ones before it. So the rows to keep arrive last, as single rows, and
// their numbers occur nowhere else.
void PartitionedKeptNumbers() {
  using namespace quixote::detail;
  constexpr int64_t kLast = 11;
  const Schema schema{{{"k", Type::Utf8, true, {}}, {"v", Type::Int64, true, {}}, {"o", Type::Int64, true, {}}}, {}};
  const std::array<StringValue, 6> keys{"a", "a", "b", "b", "c", {}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  const auto key = MakeStrings(budget, keys.size(), 4, [&](size_t i) { return keys[i]; });
  std::vector<Batch> batches;
  for (int64_t i = 0; i <= kLast; ++i) {
    // The first row of "b" loses its value in the end. Rows of "c" never have one, and the null group has no order.
    const auto numbers = FixtureBatch({{schema.fields[1], schema.fields[2]}, {}},
        {{i, 4 + i, i < kLast ? Cell{i} : Cell{}, 4 + i, {}, -1}, {-1 - i, 1 + i, -1 - i, 1 + i, i, {}}});
    batches.push_back(MakeBatch(budget, schema, keys.size(), std::array{key, Columns(numbers)[0], Columns(numbers)[1]}));
  }
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 48 << 20);
  const auto v = Col("v"), o = Col("o");
  // More than 64 bits.
  const auto wide = [](const Expr& e) {
    return e.Cast(Type::Decimal128(18, 0)).Multiply(LitDecimal("36893488147419103232"));
  };
  const auto high = v.TryCast(Type::UInt64).Multiply(LitUInt64(uint64_t{1} << 60));
  const auto result = session.FromSource(std::make_shared<BatchesSource>(Table::FromBatches(schema, batches)))
      .GroupBy({Col("k")}, {v.ArgMin(o).Alias("least"), v.First({{"o"}}).Alias("first"),
                            v.First({{"o", true, true}}).Alias("last"), high.ArgMax(o).Alias("high"),
                            wide(v).ArgMin(o.Cast(Type::Float64)).Alias("wide"), CountRows().Alias("n")})
      .Select({Col("k"), Col("least"), Col("first"), Col("last"), Col("high"),
               Col("wide").Equal(wide(Col("least"))).Alias("wide"), Col("n")})
      .Collect({.max_contexts = 2, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixBuild"));
  CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixDrain"));
  // 15 in the top four bits.
  const std::string top = "I:-1152921504606846976";
  CHECK(SortedTextRows(result) == (std::vector<std::vector<std::string>>{
      {"<NULL>", "<NULL>", "I:-1", "I:-1", "<NULL>", "<NULL>", "I:12"},
      {"S:a", "I:11", "I:11", "I:15", top, "I:1", "I:24"},
      {"S:b", "I:10", "<NULL>", "I:15", top, "I:1", "I:24"},
      {"S:c", "<NULL>", "<NULL>", "<NULL>", "<NULL>", "<NULL>", "I:12"}}));
}

// Rows with the same place in the order go by their place in the input, also if one is still in a context and the
// other in a partition. All batches have the same order keys, and each value tells its row.
void PartitionedRowsOfOnePlaceInTheOrder() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, true, {}}, {"v", Type::Int64, false, {}}, {"o", Type::Int64, true, {}}}, {}};
  const std::array<StringValue, 6> keys{"a", "a", "b", "b", "a", {}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  const auto key = MakeStrings(budget, keys.size(), 4, [&](size_t i) { return keys[i]; });
  std::vector<Batch> batches;
  for (int64_t i = 0; i < 12; ++i) {
    const auto numbers = FixtureBatch({{schema.fields[1], schema.fields[2]}, {}},
        {{6 * i, 6 * i + 1, 6 * i + 2, 6 * i + 3, 6 * i + 4, 6 * i + 5}, {7, 7, 1, 2, 7, {}}});
    batches.push_back(MakeBatch(budget, schema, keys.size(), std::array{key, Columns(numbers)[0], Columns(numbers)[1]}));
  }
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 48 << 20);
  const auto v = Col("v"), o = Col("o");
  for (int round = 0; round < 5; ++round) {
    const auto result = session.FromSource(std::make_shared<BatchesSource>(Table::FromBatches(schema, batches)))
        .GroupBy({Col("k")}, {v.First({{"o"}}).Alias("first"), v.Last({{"o"}}).Alias("last"), v.ArgMax(o).Alias("greatest"),
                              v.Cast(Type::Utf8).First({{"o"}}).Alias("first_text"), v.Cast(Type::Utf8).Last({{"o"}}).Alias("last_text")})
        .Collect({.max_contexts = 2, .profile = true});
    CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixBuild"));
    CHECK(SortedTextRows(result) == (std::vector<std::vector<std::string>>{
        {"<NULL>", "I:5", "I:71", "<NULL>", "S:5", "S:71"}, {"S:a", "I:0", "I:70", "I:0", "S:0", "S:70"},
        {"S:b", "I:2", "I:69", "I:3", "S:2", "S:69"}}));
  }
}

// The same text keys reach a partition first as groups and then as rows.
// The column, computed key and aggregate each have their own text in a row.
void PartitionedTextKeysAcrossHandover() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, true, {}}, {"v", Type::Utf8, true, {}}}, {}};
  const std::array<StringValue, 8> keys{"a long key that spans several words", "", {}, "x", "x", "x", "", ""};
  const std::array<StringValue, 8> tags{"A", "B", "", "C", "c", {}, "B", {}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  const auto key = MakeStrings(budget, keys.size(), 4, [&](size_t i) { return keys[i]; });
  const auto tag = MakeStrings(budget, tags.size(), 4, [&](size_t i) { return tags[i]; });
  const auto batch = MakeBatch(budget, schema, keys.size(), std::array{key, tag});
  const auto table = Table::FromBatches(schema, {batch, batch, batch, batch});
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 48 << 20);
  const auto result = session.FromSource(std::make_shared<BatchesSource>(table))
      .GroupBy({Col("k"), Col("v").Lower().Alias("tag")}, {Col("v").Min().Alias("min_tag"), CountRows()})
      .Collect({.max_contexts = 2, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixBuild"));
  CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixDrain"));
  CHECK(SortedTextRows(result) == (std::vector<std::vector<std::string>>{
      {"<NULL>", "S:", "S:", "I:4"}, {"S:", "<NULL>", "<NULL>", "I:4"}, {"S:", "S:b", "S:B", "I:8"},
      {"S:a long key that spans several words", "S:a", "S:A", "I:4"},
      {"S:x", "<NULL>", "<NULL>", "I:4"}, {"S:x", "S:c", "S:C", "I:8"}}));

  const auto mixed = session.FromSource(std::make_shared<BatchesSource>(table))
      .GroupBy({Col("v").ByteLength().Alias("n"), Col("k")}, {CountRows()})
      .Collect({.max_contexts = 2, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(mixed.profile(), "GroupBy.RadixDrain"));
  CHECK(SortedTextRows(mixed) == (std::vector<std::vector<std::string>>{
      {"<NULL>", "S:", "I:4"}, {"<NULL>", "S:x", "I:4"}, {"I:0", "<NULL>", "I:4"}, {"I:1", "S:", "I:8"},
      {"I:1", "S:a long key that spans several words", "I:4"}, {"I:1", "S:x", "I:8"}}));
}

// The rows of a key come close together. For MIN(rise) and MAX(fall) the first one has the answer and the others join
// it. For MAX(rise) and MIN(fall) the last one has it, and none can join. `word` changes the winner at times.
void PartitionedTextExtremesOfRepeatedKeys() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, false, {}}, {"rise", Type::Utf8, false, {}}, {"fall", Type::Utf8, true, {}},
                       {"word", Type::Utf8, true, {}}}, {}};
  constexpr int rows = 600, batch_rows = 50;
  const std::array<StringValue, 5> words{"", "\xC3\xA9", "z", {}, "zz"};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  std::map<std::string, std::array<std::vector<std::string>, 3>> groups;
  std::map<std::string, int> counts;
  std::vector<Batch> batches;
  for (int begin = 0; begin < rows; begin += batch_rows) {
    std::vector<std::string> k, rise, fall;
    for (int i = begin; i < begin + batch_rows; ++i) {
      k.push_back("key " + std::to_string(i / 4 + i % 3));
      rise.push_back(std::to_string(1000 + i));
      fall.push_back(std::to_string(9999 - i));
      auto& group = groups[k.back()];
      ++counts[k.back()];
      group[0].push_back(rise.back());
      if (i % 11) group[1].push_back(fall.back());
      if (const auto word = words[i * 7 % 5]) group[2].emplace_back(*word);
    }
    const auto column = [&](auto value) { return MakeStrings(budget, batch_rows, 4, value); };
    batches.push_back(MakeBatch(budget, schema, batch_rows, std::array{
        column([&](size_t i) -> StringValue { return k[i]; }), column([&](size_t i) -> StringValue { return rise[i]; }),
        column([&](size_t i) -> StringValue { return (begin + i) % 11 ? StringValue(fall[i]) : std::nullopt; }),
        column([&](size_t i) { return words[(begin + i) * 7 % 5]; })}));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 48 << 20);
  for (const bool first : {true, false}) {
    std::vector<std::vector<std::string>> expected;
    for (const auto& [key, group] : groups) {
      const auto cell = [&](size_t column, bool largest) {
        const auto& texts = group[column];
        if (texts.empty()) return std::string("<NULL>");
        return "S:" + (largest ? *std::ranges::max_element(texts) : *std::ranges::min_element(texts));
      };
      expected.push_back({"S:" + key, cell(0, !first), cell(1, first), cell(2, !first), "I:" + std::to_string(counts[key])});
    }
    std::sort(expected.begin(), expected.end());
    const auto rise = Col("rise"), fall = Col("fall"), word = Col("word");
    const auto result = session.FromSource(std::make_shared<BatchesSource>(table))
        .GroupBy({Col("k")}, {(first ? rise.Min() : rise.Max()).Alias("a"), (first ? fall.Max() : fall.Min()).Alias("b"),
                              (first ? word.Min() : word.Max()).Alias("c"), CountRows().Alias("n")})
        .Collect({.max_contexts = 2, .profile = true});
    CHECK(!kPartitionedGrouping || HasSpan(result.profile(), "GroupBy.RadixBuild"));
    CHECK(SortedTextRows(result) == expected);
  }
}

// Drain one row at a time before handing over a worker's groups. A NULL
// between two new strings must keep its own group through spill and replay.
void TextPartitionWithLatePartials(size_t counts, const std::shared_ptr<quixote::detail::QueryBudget>& budget,
                                   size_t fail_at) {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Utf8, true, {}}}, {}};
  std::vector<Expr> aggregates;
  for (size_t i = 0; i < counts; ++i) aggregates.push_back(CountRows().Alias("n" + std::to_string(i)));
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, aggregates);
  BudgetResource resource(budget);
  const std::array<StringValue, 12> keys{"skip", "a", {}, "", "b", "a", "", {}, "c", "c", {}, "skip"};
  const auto text = MakeStrings(budget, keys.size(), 4, [&](size_t i) { return keys[i]; });
  const std::array columns{text};
  KernelScratch scratch(&resource);
  FailingResource storage(&resource);
  RadixGroupState radix(&storage, &resource, budget, plan, 2, 2, 1, 1);
  storage.allocations = 0;
  storage.fail_at = fail_at;
  CHECK(radix.ScatterBatch(0, scratch, columns, 1, 5, {}, 5).empty());
  CHECK(radix.PendingRows() == 0);
  GroupContext worker;
  worker.Init(&resource, plan);
  AccumulateGroups(scratch, plan, columns, 6, 5, {}, *worker.state);
  while (!radix.FlushLocalGroupState(1, worker, 1)) {}
  radix.FinishWorkerFlush(0);
  radix.FinishWorkerFlush(1);
  GroupState replay(&resource, plan, &resource);
  const auto& schema_out = GroupState::SpillSchema(plan);
  std::vector<Batch> batches;
  for (size_t p = 0; p < radix.num_partitions(); ++p) {
    while (!radix.DrainPartitionFinal(p, 1)) {}
    const auto& state = radix.targets()[p].state;
    if (!state) continue;
    for (size_t pos = 0; pos < state->SpillExtent();)
      replay.MergePartials(state->EncodePartials(budget, schema_out, pos, 1, 1024));
    batches.push_back(ReduceGroups(budget, &resource, plan, *state, 0, state->size()));
  }
  std::vector<std::vector<std::string>> expected{
      {"<NULL>", "I:3"}, {"S:", "I:2"}, {"S:a", "I:2"}, {"S:b", "I:1"}, {"S:c", "I:2"}};
  for (auto& row : expected) row.resize(counts + 1, row.back());
  CHECK(SortedTextRows(Table::FromBatches(plan.schema, std::move(batches))) == expected);
  const auto result = ReduceGroups(budget, &resource, plan, replay, 0, replay.size());
  CHECK(SortedTextRows(Table::FromBatches(plan.schema, {result})) == expected);
}

void TextPartitionReleasesStorage() {
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4 << 20);
  // Fail each partition allocation, including growth between a key and its accumulator.
  for (size_t fail_at = 1;; ++fail_at) {
    try {
      TextPartitionWithLatePartials(1, budget, fail_at);
      break;
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      CHECK(ledger->stats().working_live_bytes == 0);
    }
  }
  // With 17 validity bits the row stores a string reference in place of the hash.
  TextPartitionWithLatePartials(16, budget, SIZE_MAX);
  CHECK(ledger->stats().working_live_bytes == 0);
}

// Single-text-key partitioned grouping across handover and disk spill using a
// low activation threshold so default test runs stay small and fast while still
// covering colliding hashes, NULL/empty/NUL-byte/large strings, all aggregate
// kinds, spill fallback, and memory/file cleanup.
void PartitionedSingleTextKeyHandoverAndSpill() {
  using namespace quixote::detail;
  const std::string first = "ordinarykeys-123";
  const std::string second = "EFjLVIcoc!/)/r{8";
  const Schema schema{{
      {"k", Type::LargeUtf8(), true, {}},
      {"v", Type::Int64, true, {}},
      {"s", Type::Utf8, true, {}},
      {"tag", Type::Utf8, false, {}},
  }, {}};

  auto run_case = [&](bool spill) {
    const auto spill_dir = spill ? MakeTestDirectory("quixote-radix-single-text-spill") : std::filesystem::path{};
    const size_t key_count = spill ? 2500 : 128;
    const std::string pad = spill ? std::string(2048, 'p') : std::string{};
    std::vector<StringValue> keys;
    keys.reserve(key_count + 1);
    keys.push_back(first);
    std::vector<std::string> key_storage;
    key_storage.reserve(key_count);
    for (size_t i = 0; i < key_count; ++i) {
      key_storage.push_back("item-" + std::to_string(i) + pad);
      keys.push_back(key_storage.back());
    }
    const std::string nul_key("a\0b", 3);
    const std::string big64k(65537, 'x');
    const std::string big1m((size_t{1} << 20) + 1, 'x');
    const std::string boundary(65535, 'x');
    std::vector<StringValue> late = {second, std::string_view(""), {}, "late-11", nul_key, "a", boundary};
    if (!spill) {
      late.push_back(big64k);
      late.push_back(big1m);
    }
    std::vector<StringValue> all = keys;
    all.insert(all.end(), late.begin(), late.end());

    auto src_ledger = std::make_shared<MemoryLedger>();
    auto src_budget = std::make_shared<QueryBudget>(src_ledger, 128 << 20);
    std::vector<Batch> batches;
    auto add_wave = [&](const std::vector<StringValue>& names, std::optional<int64_t> val, StringValue text) {
      const size_t chunk_size = spill ? 128 : 16;
      for (size_t off = 0; off < names.size(); off += chunk_size) {
        const size_t n = std::min(chunk_size, names.size() - off);
        auto vbuf = MutableBuffer::Allocate(src_budget, n * 8);
        auto vval = MutableBuffer::Allocate(src_budget, (n + 7) / 8);
        std::memset(vbuf.data(), 0, vbuf.size());
        std::memset(vval.data(), 0, vval.size());
        if (val) {
          for (size_t r = 0; r < n; ++r) {
            std::memcpy(vbuf.data() + r * 8, &*val, 8);
            vval.data()[r / 8] |= std::byte(1u << (r % 8));
          }
        }
        std::vector<std::string> tags(n);
        for (size_t r = 0; r < n; ++r) {
          tags[r] = names[off + r].has_value() ? ("tag-" + std::to_string(names[off + r]->size())) : std::string{};
        }
        auto kcol = MakeStrings(src_budget, n, 8, [&](size_t r) { return names[off + r]; });
        auto scol = MakeStrings(src_budget, n, 4, [&](size_t) { return text; });
        auto tcol = MakeStrings(src_budget, n, 4, [&](size_t r) -> StringValue { return tags[r]; });
        Column vcol{std::move(vbuf).Freeze(), std::move(vval).Freeze()};
        std::vector<Column> cols{std::move(kcol), std::move(vcol), std::move(scol), std::move(tcol)};
        batches.push_back(MakeBatch(src_budget, schema, n, cols));
      }
    };
    add_wave(keys, -2, "z");
    add_wave(late, 20, "b");
    add_wave(all, std::nullopt, {});
    add_wave(all, 4, "a");

    auto table = Table::FromBatches(schema, std::move(batches));
    auto runtime = MakeTestRuntime({2, 1, 128 << 20, spill_dir});
    Session session(runtime, 96 << 20);
    auto make_query = [&] {
      const auto v = Col("v");
      return session.FromSource(std::make_shared<BatchesSource>(table)).GroupBy(
          {Col("k")},
          {CountRows().Alias("rows"), v.Count().Alias("n"), v.Sum().Alias("total"), v.Avg().Alias("mean"),
           v.Cast(Type::Int16).Avg().Alias("narrow_mean"),
           v.Min().Alias("lo"), v.Max().Alias("hi"), Col("s").Min().Alias("first"), Col("s").Max().Alias("last"),
           Col("tag").AnyValue().Alias("tag")});
    };

    const auto ref = SortedTextRows(make_query().Collect({.memory_limit = 96 << 20, .max_contexts = 1}));
    std::vector<std::vector<std::string>> actual;
    std::optional<QueryProfile> prof;
    {
      const uint64_t limit = spill ? (8ULL << 20) : (64ULL << 20);
      auto stream = make_query().Stream({.memory_limit = limit, .max_contexts = 2, .profile = true});
      while (auto batch = stream.Next()) {
        auto rows = SortedTextRows(Table::FromBatches(stream.schema(), {*batch}));
        actual.insert(actual.end(), std::make_move_iterator(rows.begin()), std::make_move_iterator(rows.end()));
      }
      prof = stream.profile();
    }
    std::sort(actual.begin(), actual.end());
    CHECK(!kPartitionedGrouping || HasSpan(prof, "GroupBy.RadixBuild"));
    CHECK(prof && (prof->total_spilled_bytes > 0) == spill);
    CHECK(actual == ref);
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
    if (spill) {
      CHECK(std::filesystem::is_empty(spill_dir));
      std::filesystem::remove_all(spill_dir);
    }
  };

  const size_t saved = PartitionedGroupingActivationGroups().exchange(16);
  try {
    run_case(false);
    run_case(true);
  } catch (...) {
    PartitionedGroupingActivationGroups().store(saved);
    throw;
  }
  PartitionedGroupingActivationGroups().store(saved);
}

// All groups share one string of 70,000 bytes. A table stores it once, but the
// 800 groups that a context holds at least when it hands them to the partitions
// take 56 MB written out, more than the limit. So the contexts merge what waits
// while others hand over more. The results repeat the string too: a partition
// has about 100 groups, more than fit a batch, and a context gives the rest
// back. What may wait takes a third of the limit at most, the queues, the
// batches and the last steps an eighth each.
void PartitionedGroupsThatShareLongStrings() {
  using namespace quixote::detail;
  constexpr int64_t groups = 3400, rows = 20;
  constexpr size_t limit = 48 << 20, string_bytes = 70000;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"s", Type::Utf8, false, {}}}, {}};
  const std::string shared(string_bytes, 's');
  auto source_budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
  const auto text = MakeStrings(source_budget, rows, 4, [&](size_t) -> StringValue { return shared; });
  std::vector<Batch> batches;
  // Every group comes twice. One context gets a quarter of the first 3,400 rows at least.
  for (int64_t first = 0; first < 2 * groups; first += rows) {
    auto keys = MutableBuffer::Allocate(source_budget, rows * 8);
    for (int64_t i = 0; i < rows; ++i) {
      const int64_t key = (first + i) % groups;
      std::memcpy(keys.data() + i * 8, &key, 8);
    }
    batches.push_back(MakeBatch(source_budget, schema, rows, std::vector<Column>{{std::move(keys).Freeze()}, text}));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));
  struct Activation {
    size_t saved = PartitionedGroupingActivationGroups().exchange(800);
    ~Activation() { PartitionedGroupingActivationGroups().store(saved); }
  } activation;
  for (const bool spill : {false, true}) {
    const auto directory = spill ? MakeTestDirectory("quixote-shared-strings") : std::filesystem::path{};
    auto runtime = MakeTestRuntime({4, 1, 64 << 20, directory});
    Session session(runtime, 64 << 20);
    {
      auto stream = session.FromSource(std::make_shared<BatchesSource>(table))
          .GroupBy({Col("k"), Col("s")}, {CountRows().Alias("n")})
          .Stream({.memory_limit = limit, .max_contexts = 4, .profile = true});
      std::vector<uint8_t> seen(groups);
      size_t largest = 0;
      while (const auto batch = stream.Next()) {
        const auto& columns = Columns(*batch);
        largest = std::max(largest, columns[1].values.size());
        for (uint64_t i = 0; i < batch->num_rows(); ++i) {
          int64_t key, count;
          std::memcpy(&key, columns[0].values.data() + (columns[0].offset + i) * 8, 8);
          std::memcpy(&count, columns[2].values.data() + (columns[2].offset + i) * 8, 8);
          CHECK(key >= 0 && key < groups && !seen[key]++ && count == 2);
          const auto row = columns[1].offset + i;
          const auto begin = StringOffset(columns[1], row), end = StringOffset(columns[1], row + 1);
          CHECK(std::string_view(reinterpret_cast<const char*>(columns[1].values.data()) + begin, end - begin) == shared);
        }
      }
      CHECK(std::ranges::count(seen, 1) == groups);
      const auto profile = stream.profile();
      CHECK(!kPartitionedGrouping || HasSpan(profile, "GroupBy.RadixBuild"));
      // The strings of the batches that are made at the same time take an eighth of the free memory. After a spill,
      // which a busy computer can bring about here, and without partitions one context makes all batches.
      const bool several = kPartitionedGrouping && !profile->total_spilled_bytes;
      CHECK(largest <= (several ? limit / 16 : limit / 8));
    }
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().spilled_bytes == 0);
    if (spill) std::filesystem::remove_all(directory);
  }
}

// The partitions store a DECIMAL(12, 2) in 64 bits. A value from Arrow that needs more is refused, as a key
// and in a sum, and one that has too many digits but fits is exact.
void PartitionedDecimalsBeyond64Bits() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"d", Type::Decimal128(12, 2), false, {}}}, {}};
  constexpr int64_t batches = 24, rows = 100, contexts = 4;
  const Int128 beyond = Int128{1} << 64;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 8 << 20);
  for (const Int128 large : {beyond, -beyond - 5, Int128{INT64_MAX} + 1, Int128{INT64_MAX}, Int128{INT64_MIN}, Int128{1} << 62}) {
    const bool fits = large >= INT64_MIN && large <= INT64_MAX;
    std::vector<Batch> input;
    std::map<int64_t, Int128> sums;
    std::map<Int128, int64_t> counts;
    for (int64_t b = 0; b < batches; ++b) {
      std::vector<int64_t> keys(rows);
      std::vector<Int128> values(rows);
      for (int64_t r = 0; r < rows; ++r) {
        keys[r] = r;
        // One batch with this many groups makes the partitions, so each context can have at most one batch
        // before. The large value comes later and never meets a table that adds whole numbers.
        values[r] = b >= 2 * contexts && r == 7 ? large : b * rows + r;
        sums[keys[r]] += values[r];
        ++counts[values[r]];
      }
      input.push_back(MakeBatch(budget, schema, rows, std::vector<Column>{
          {Buffer::Copy(budget, std::as_bytes(std::span(keys)))}, {Buffer::Copy(budget, std::as_bytes(std::span(values)))}}));
    }
    const auto table = Table::FromBatches(schema, std::move(input));
    auto runtime = MakeTestRuntime({contexts, 1, 64 << 20});
    Session session(runtime, 48 << 20);
    const auto run = [&](const char* key, const Expr& aggregate, auto check) {
      auto stream = session.FromSource(std::make_shared<BatchesSource>(table)).GroupBy({Col(key)}, {aggregate.Alias("x")})
                        .Stream({.max_contexts = contexts, .profile = true});
      size_t groups = 0;
      try {
        while (const auto batch = stream.Next())
          for (uint64_t row = 0; row < batch->num_rows(); ++row, ++groups) {
            const auto& columns = Columns(*batch);
            check(ReadLane(ColumnVector(batch->schema().fields[0].type, columns[0]), row),
                  ReadLane(ColumnVector(batch->schema().fields[1].type, columns[1]), row));
          }
      } catch (const EngineError& error) {
        CHECK(!fits && error.code() == ErrorCode::Invalid);
        CHECK(std::string_view(error.what()).find("more digits than its type decimal128(12, 2)") != std::string_view::npos);
        return size_t{0};
      }
      CHECK(!kPartitionedGrouping || HasSpan(stream.profile(), "GroupBy.RadixBuild"));
      return groups;
    };
    const auto summed = run("k", Col("d").Sum(), [&](Int128 key, Int128 x) { CHECK(sums.at(static_cast<int64_t>(key)) == x); });
    const auto averaged = run("k", Col("d").Avg(), [&](Int128, Int128) {});
    if (!fits) CHECK(run("k", Col("d").QuantileDisc(1), [](Int128, Int128) {}) == 0);
    const auto counted = run("d", CountRows(), [&](Int128 key, Int128 x) { CHECK(counts.at(key) == x); });
    if (kPartitionedGrouping || fits) {
      CHECK(summed == (fits ? sums.size() : 0));
      CHECK(averaged == summed);
    }
    CHECK(counted == (fits ? counts.size() : 0));
  }
}

// Two nullable keys (Int64 strided by 256, and Utf8) across four contexts. The keys pass
//    the activation threshold, and the rows after them repeat keys that the contexts
//    grouped before the partitions were made.
void PartitionedNullableKeysAcrossActivation() {
  using namespace quixote::detail;
  const Schema schema{{
      {"k0", Type::Int64, true, {}},
      {"k1", Type::Utf8, true, {}},
      {"v", Type::Int64, true, {}},
      {"d", Type::Decimal128(12, 2), true, {}},
      {"s", Type::Utf8, true, {}},
  }, {}};
  constexpr size_t kBatches = 40, kPerBatch = 300;
  // 9,000 keys across 4 contexts put at least one context past the threshold however the
  // batches are scheduled (9,000 / 4 = 2,250), and the other 3,000 rows meet earlier keys.
  constexpr size_t kDistinct = 9000;
  auto src_ledger = std::make_shared<MemoryLedger>();
  auto src_budget = std::make_shared<QueryBudget>(src_ledger, 128 << 20);
  std::vector<Batch> batches;
  batches.reserve(kBatches);
  for (size_t b = 0; b < kBatches; ++b) {
    auto k0_buf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
    auto k0_val = MutableBuffer::Allocate(src_budget, (kPerBatch + 7) / 8);
    auto v_buf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
    auto v_val = MutableBuffer::Allocate(src_budget, (kPerBatch + 7) / 8);
    auto d_buf = MutableBuffer::Allocate(src_budget, kPerBatch * 16);
    auto d_val = MutableBuffer::Allocate(src_budget, (kPerBatch + 7) / 8);
    std::memset(k0_buf.data(), 0, k0_buf.size());
    std::memset(k0_val.data(), 0, k0_val.size());
    std::memset(v_buf.data(), 0, v_buf.size());
    std::memset(v_val.data(), 0, v_val.size());
    std::memset(d_buf.data(), 0, d_buf.size());
    std::memset(d_val.data(), 0, d_val.size());
    std::vector<std::optional<std::string>> k1s(kPerBatch), ss(kPerBatch);
    for (size_t r = 0; r < kPerBatch; ++r) {
      const size_t g = (b * kPerBatch + r) % kDistinct;
      const size_t row_id = b * kPerBatch + r;
      // Stride by 256 to test hash bit mixing across partitions.
      if (g % 97 != 0) {
        const int64_t kv = static_cast<int64_t>(g) * 256;
        std::memcpy(k0_buf.data() + r * 8, &kv, 8);
        k0_val.data()[r / 8] |= std::byte(1u << (r % 8));
      }
      if (g % 89 != 0) k1s[r] = "grp-" + std::to_string(g % 5000);
      if (row_id % 7 != 0) {
        const int64_t vv = static_cast<int64_t>((row_id % 101) - 50);
        std::memcpy(v_buf.data() + r * 8, &vv, 8);
        v_val.data()[r / 8] |= std::byte(1u << (r % 8));
      }
      if (row_id % 11 != 0) {
        const Int128 dv = static_cast<Int128>(row_id % 1000) - 400;
        std::memcpy(d_buf.data() + r * 16, &dv, 16);
        d_val.data()[r / 8] |= std::byte(1u << (r % 8));
      }
      if (row_id % 13 != 0) ss[r] = "val-" + std::to_string(row_id % 409);
    }
    auto k1_col = MakeStrings(src_budget, kPerBatch, 4, [&](size_t r) -> StringValue {
      return k1s[r] ? StringValue(*k1s[r]) : std::nullopt;
    });
    auto s_col = MakeStrings(src_budget, kPerBatch, 4, [&](size_t r) -> StringValue {
      return ss[r] ? StringValue(*ss[r]) : std::nullopt;
    });
    std::vector<Column> cols{
        {std::move(k0_buf).Freeze(), std::move(k0_val).Freeze()},
        std::move(k1_col),
        {std::move(v_buf).Freeze(), std::move(v_val).Freeze()},
        {std::move(d_buf).Freeze(), std::move(d_val).Freeze()},
        std::move(s_col),
    };
    batches.push_back(MakeBatch(src_budget, schema, kPerBatch, cols));
  }
  auto table = Table::FromBatches(schema, std::move(batches));
  auto runtime = MakeTestRuntime({4, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  auto make_q = [&] {
    return session.FromSource(std::make_shared<BatchesSource>(table)).GroupBy(
        {Col("k0"), Col("k1")},
        {Col("v").Sum().Alias("sv"), Col("v").Count().Alias("cv"),
         Col("d").Sum().Alias("sd"), Col("d").Avg().Alias("ad"),
         Col("s").Min().Alias("mins"), Col("s").Max().Alias("maxs"),
         CountRows().Alias("cr")});
  };
  const auto ref = SortedTextRows(make_q().Collect({.max_contexts = 1}));
  const auto par_table = make_q().Collect({.max_contexts = 4, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(par_table.profile(), "GroupBy.RadixBuild"));
  CHECK(!kPartitionedGrouping || HasSpan(par_table.profile(), "GroupBy.RadixDrain"));
  const auto par = SortedTextRows(par_table);
  CHECK(par.size() == ref.size());
  CHECK(par == ref);
  // Also verify early stream close releases all partition memory cleanly.
  {
    auto stream = make_q().Stream({.max_contexts = 4});
    CHECK(stream.Next().has_value());
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A plan with distinct aggregates keeps its contexts' tables past the threshold. The
// partitions group rows by the stored plan, where a distinct count is a plain count, and
// would count every row.
void DistinctAggregatesStayOffThePartitions() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"x", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  constexpr int64_t keys = 4000, rows = 3 * keys;
  std::vector<Batch> batches;
  for (int64_t first = 0; first < rows; first += 1000) {
    std::vector<Cell> k, x, v;
    for (int64_t i = first; i < first + 1000; ++i) {
      k.push_back(i % keys);
      x.push_back(i / keys == 2);  // a key's three rows have two values
      v.push_back(1);
    }
    batches.push_back(FixtureBatch(schema, {k, x, v}));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));
  auto runtime = MakeTestRuntime({4, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  const auto result = session.FromSource(std::make_shared<BatchesSource>(table))
      .GroupBy({Col("k")}, {Col("x").CountDistinct().Alias("dx"), Col("v").Sum().Alias("s"), CountRows().Alias("n")})
      .Collect({.max_contexts = 4, .profile = true});
  CHECK(!HasSpan(result.profile(), "GroupBy.RadixBuild"));
  CHECK(result.num_rows() == keys);
  CHECK(Values(result, 1) == std::vector<Cell>(keys, 2));
  CHECK(Values(result, 2) == std::vector<Cell>(keys, 3) && Values(result, 3) == std::vector<Cell>(keys, 3));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A filter keeps one row in four, every batch starts at a column offset and ends in a short
// tile, and the keys and the aggregate inputs are computed. The partitions must group those
// rows as one context does, and a failing expression must end the query.
void PartitionedFilteredAndComputedInputs() {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"m", Type::Int64, false, {}},
                        {"v", Type::Int64, true, {}}, {"z", Type::Int64, false, {}}}, {}};
  constexpr int64_t kBatches = 8, kPerBatch = 5003, kDistinct = 7000;
  // 10,006 rows pass the filter, 1,251 a batch: one full tile and a short one. A context
  // passes the threshold in its first batch, and the last 3,006 rows meet a key again
  // after the partitions are made.
  auto make_table = [&](bool zero_divisor) {
    std::vector<Batch> batches;
    for (int64_t b = 0; b < kBatches; ++b) {
      std::vector<std::vector<Cell>> columns(4);
      for (int64_t r = 0; r < kPerBatch; ++r) {
        const int64_t m = b * kPerBatch + r, g = (m / 4) % kDistinct;
        columns[0].push_back(g % 97 == 0 ? Cell{} : Cell{g * 256});
        columns[1].push_back(m);
        columns[2].push_back(m % 7 == 0 ? Cell{} : Cell{m % 101 - 50});
        // A zero divisor in one kept row of each batch in the last quarter of the input.
        columns[3].push_back(zero_divisor && b >= kBatches * 3 / 4 && r / 4 == 1000 && m % 4 == 1 ? 0 : 3);
      }
      batches.push_back(FixtureBatch(schema, columns, 5, true));
    }
    return Table::FromBatches(schema, std::move(batches));
  };
  auto runtime = MakeTestRuntime({4, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  auto make_q = [&](const Table& table) {
    return session.FromSource(std::make_shared<BatchesSource>(table))
        .Filter(Col("m").Modulo(Lit(int64_t{4})).Equal(Lit(int64_t{1})))
        .GroupBy({Col("k").Add(Lit(int64_t{7})).Alias("x"), Col("k").Modulo(Lit(int64_t{5})).Alias("y")},
                 {Col("v").Add(Col("m")).Sum().Alias("s"), Col("v").Modulo(Col("z")).Count().Alias("n"),
                  Col("v").Add(Lit(int64_t{1})).Min().Alias("lo"), CountRows().Alias("rows")});
  };
  const auto table = make_table(false);
  const auto ref = SortedRows(make_q(table).Collect({.max_contexts = 1}));
  CHECK(ref.size() == static_cast<size_t>(kDistinct) - kDistinct / 97);
  const auto par = make_q(table).Collect({.max_contexts = 4, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(par.profile(), "GroupBy.RadixBuild"));
  CHECK(SortedRows(par) == ref);

  const auto failing = make_table(true);
  for (size_t contexts : {1, 4}) {
    bool failed = false;
    try { make_q(failing).Collect({.max_contexts = contexts}); }
    catch (const EngineError& e) { CHECK(e.code() == ErrorCode::Invalid); failed = true; }
    CHECK(failed);
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A query that keeps few groups of an input in which almost every row starts one
// leaves its rows in the queues, and so fits into memory that does not hold all
// groups. No directory to spill to is set. The other inputs begin in the same way,
// but then their rows repeat groups, and would not fit if they stayed queued.
//
// One context groups a sample of the rows, and what it finds ends the wait. If it loses its processor, the other
// threads queue all rows meanwhile. So the tight limits are for contexts that take turns on one thread, where what
// waits does not depend on the computer, and four threads get room for all rows.
void GroupingThatKeepsFewGroupsFitsWithoutSpilling(bool skewed) {
  const Schema schema{{{"a", Type::Int64, true, {}}, {"b", Type::Int64, false, {}}, {"one", Type::Int64, false, {}},
                       {"v", Type::Int64, true, {}}}, {}};
  constexpr int64_t kPerBatch = 4096;
  const auto one = MakeTestRuntime({1, 1, 256 << 20}), four = MakeTestRuntime({4, 1, 256 << 20});
  Session taking_turns(one, 192 << 20), parallel(four, 192 << 20);
  struct Case {
    int64_t batches;
    int64_t (*group)(int64_t row);
    std::optional<uint64_t> limit;  // For the queries that keep few groups.
  };
  const std::vector<Case> usual{
      {40, [](int64_t row) { return row; }, 14 << 20},
      // Every context sees only new groups at first, and all contexts see the same ones.
      {120, [](int64_t row) { return row % (5 * kPerBatch); }, 12 << 20},
      // The rows begin to repeat groups after the first samples.
      {120, [](int64_t row) { return row < 15 * kPerBatch ? row : row % kPerBatch; }, 16 << 20},
      // Thousands of groups have more than one row.
      {6, [](int64_t row) { return row % (4 * kPerBatch); }, {}},
  };
  const std::vector<Case> few_keys{
      // One group, or three, take all or most of the later rows. The partition that is the sample has none of them.
      {120, [](int64_t row) { return row < 5 * kPerBatch ? row : 7; }, 12 << 20},
      {80, [](int64_t row) { return row < 5 * kPerBatch || row % 8 == 0 ? row : row % 3; }, 14 << 20},
  };
  for (const auto& [batches, group_of, limit] : skewed ? few_keys : usual) {
    std::vector<Batch> input;
    for (int64_t batch = 0; batch < batches; ++batch) {
      std::vector<std::vector<Cell>> columns(4);
      for (int64_t row = batch * kPerBatch; row < (batch + 1) * kPerBatch; ++row) {
        const int64_t group = group_of(row) * 7919;
        columns[0].push_back(group % 50 ? Cell{group << 20} : Cell{});
        columns[1].push_back(group);
        columns[2].push_back(1);
        columns[3].push_back(row % 11 ? Cell{row * 31 % 1000003} : Cell{});
      }
      input.push_back(FixtureBatch(schema, columns));
    }
    const auto table = Table::FromBatches(schema, input);
    // A queued row takes 40 bytes. Blocks that are not full take up to an eighth of the limit. The rest is for the
    // rows that each context has not queued yet, and for the tables of the first batches and of the sample.
    const uint64_t all_rows_wait = (uint64_t(batches) * kPerBatch * 40 + (6 << 20)) * 8 / 7;
    const auto v = Col("v");
    // Staged rows with one key become one row if the query only counts and adds, and neighbors also with extremes.
    // BIT_XOR keeps them apart.
    const std::vector<Expr> sums{CountRows().Alias("n"), v.Sum().Alias("s"), v.Avg().Alias("m")};
    const std::vector<Expr> extremes{CountRows().Alias("n"), v.Max().Alias("hi"), v.Min().Alias("lo")};
    const std::vector<Expr> apart{CountRows().Alias("n"), v.Max().Alias("hi"), v.BitXor().Alias("x")};
    using Shape = std::function<Query(const Query&)>;
    const Shape few_groups[] = {
        [&](const Query& t) { return t.GroupBy({Col("a"), Col("b")}, sums).Sort({{"s", true}, {"b"}}).Limit(10); },
        [&](const Query& t) { return t.GroupBy({Col("b"), Col("one")}, apart).Sort({{"hi", true}, {"b"}}).Limit(7, 3); },
    };
    const Shape others[] = {
        // Many groups have the count of the last one that is kept, and all of them stay until the end.
        [&](const Query& t) { return t.GroupBy({Col("b")}, sums).Sort({{"n"}, {"b", true}}).Limit(5); },
        [&](const Query& t) {
          return t.GroupBy({Col("a"), Col("b")}, extremes).Filter(Col("n").Greater(Lit(int64_t{1})))
              .Sort({{"lo"}, {"b"}}).Limit(10);
        },
        [&](const Query& t) { return t.GroupBy({Col("b")}, {v.CountDistinct().Alias("d")}).Sort({{"d", true}, {"b"}}).Limit(10); },
    };
    auto check = [&](const Shape& shape, uint64_t memory, std::optional<uint64_t> tight_memory = {}) {
      const auto query = shape(parallel.FromTable(table));
      const auto expected = SortedRows(query.Collect({.max_contexts = 1}));
      CHECK(SortedRows(query.Collect({.memory_limit = memory, .max_contexts = 4})) == expected);
      if (tight_memory) {
        const auto tight = shape(taking_turns.FromTable(table));
        CHECK(SortedRows(tight.Collect({.memory_limit = *tight_memory, .max_contexts = 4})) == expected);
      }
      for (const auto& runtime : {one, four})
        CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    };
    if (limit) for (const auto& shape : few_groups) check(shape, all_rows_wait, limit);
    // These keep all groups, in whatever order the rows come. The short inputs are enough for them.
    if (batches >= 120) continue;
    for (const auto& shape : others) {
      const auto expected = shape(parallel.FromTable(table)).Collect({.max_contexts = 1});
      // A small table gets one context, a source the four that partitions need.
      const auto result = shape(parallel.FromSource(std::make_shared<BatchesSource>(table)))
          .Collect({.memory_limit = 64 << 20, .max_contexts = 4, .profile = true});
      CHECK(SortedRows(result) == SortedRows(expected));
      CHECK(HasSpan(result.profile(), "GroupBy.RadixBuild"));
    }
  }
}

// Heavy skew: 4,096 cold keys, then 90% of the rows on one key, for the cache of repeated keys.
void PartitionedHotKeyCache() {
  using namespace quixote::detail;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  constexpr size_t kColdBatches = 8, kBatches = 48, kPerBatch = 512;
  constexpr size_t kColdDistinct = kColdBatches * kPerBatch;  // 4,096 / 4 = 1,024 a context
  auto src_ledger = std::make_shared<MemoryLedger>();
  auto src_budget = std::make_shared<QueryBudget>(src_ledger, 64 << 20);
  std::vector<Batch> batches;
  for (size_t b = 0; b < kBatches; ++b) {
    auto kbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
    auto vbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
    for (size_t r = 0; r < kPerBatch; ++r) {
      const size_t idx = b * kPerBatch + r;
      // The first 8 batches put at least one context past the threshold. A context looks
      // for repeats in one of its first batches after that, so the other 40 batches are
      // 90% key 42 and 10% cold keys again.
      int64_t k = (b < kColdBatches || idx % 10 == 0)
          ? static_cast<int64_t>((idx % kColdDistinct) * 17 + 100)
          : int64_t{42};
      int64_t v = static_cast<int64_t>((idx % 31) - 15);
      std::memcpy(kbuf.data() + r * 8, &k, 8);
      std::memcpy(vbuf.data() + r * 8, &v, 8);
    }
    std::vector<Column> cols{{std::move(kbuf).Freeze()}, {std::move(vbuf).Freeze()}};
    batches.push_back(MakeBatch(src_budget, schema, kPerBatch, cols));
  }
  auto table = Table::FromBatches(schema, std::move(batches));
  auto runtime = MakeTestRuntime({4, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  auto make_q = [&] {
    return session.FromSource(std::make_shared<BatchesSource>(table)).GroupBy(
        {Col("k")}, {Col("v").Sum().Alias("s"), Col("v").Avg().Alias("a"), CountRows().Alias("c")});
  };
  const auto ref = SortedRows(make_q().Collect({.max_contexts = 1}));
  const auto par_table = make_q().Collect({.max_contexts = 4, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(par_table.profile(), "GroupBy.RadixBuild"));
  CHECK(!kPartitionedGrouping || HasSpan(par_table.profile(), "GroupBy.RadixDrain"));
  const auto par = SortedRows(par_table);
  CHECK(par == ref);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Wide Decimal128(25, 2) + Float64 (-0.0/+0.0/NaN) keys and VarSamp/AnyValue aggregates
//    across 4 contexts (8,000 distinct keys, so at least one context passes the threshold).
void PartitionedWideDecimalAndFloatKeys() {
  using namespace quixote::detail;
  const Schema schema{{
      {"kd", Type::Decimal128(25, 2), true, {}},
      {"kf", Type::Float64, true, {}},
      {"x", Type::Float64, true, {}},
      {"lbl", Type::Utf8, true, {}},
  }, {}};
  constexpr size_t kBatches = 40, kPerBatch = 300, kDistinct = 8000;
  auto src_ledger = std::make_shared<MemoryLedger>();
  auto src_budget = std::make_shared<QueryBudget>(src_ledger, 64 << 20);
  std::vector<Batch> batches;
  const double nan64 = std::numeric_limits<double>::quiet_NaN();
  std::set<std::pair<int64_t, int64_t>> distinct_keys;
  for (size_t b = 0; b < kBatches; ++b) {
    auto kdb = MutableBuffer::Allocate(src_budget, kPerBatch * 16);
    auto kdv = MutableBuffer::Allocate(src_budget, (kPerBatch + 7) / 8);
    auto kfb = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
    auto kfv = MutableBuffer::Allocate(src_budget, (kPerBatch + 7) / 8);
    auto xb = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
    auto xv = MutableBuffer::Allocate(src_budget, (kPerBatch + 7) / 8);
    std::memset(kdb.data(), 0, kdb.size());
    std::memset(kdv.data(), 0, kdv.size());
    std::memset(kfb.data(), 0, kfb.size());
    std::memset(kfv.data(), 0, kfv.size());
    std::memset(xb.data(), 0, xb.size());
    std::memset(xv.data(), 0, xv.size());
    std::vector<std::optional<std::string>> lbls(kPerBatch);
    for (size_t r = 0; r < kPerBatch; ++r) {
      const size_t idx = b * kPerBatch + r;
      const size_t g = idx % kDistinct;
      if (g % 53 != 0) {
        // Exceeds int64 range to force WideDecimal128 key path.
        const Int128 dv = (Int128{1} << 65) + static_cast<Int128>(g);
        std::memcpy(kdb.data() + r * 16, &dv, 16);
        kdv.data()[r / 8] |= std::byte(1u << (r % 8));
      }
      if (g % 41 != 0) {
        double fv = g == 1 ? nan64 : static_cast<double>(g % 7);
        // Every seventh key is zero, and the first 4,000 keys arrive twice.
        // The zero changes sign between the two arrivals, which the making
        // of the partitions separates, and from one such key to the next.
        if (g % 7 == 0 && ((idx / kDistinct + g / 7) & 1)) fv = -0.0;
        std::memcpy(kfb.data() + r * 8, &fv, 8);
        kfv.data()[r / 8] |= std::byte(1u << (r % 8));
      }
      distinct_keys.emplace(g % 53 ? int64_t(g) : -1, g % 41 ? int64_t(g == 1 ? 7 : g % 7) : -1);
      if (idx % 5 != 0) {
        double x = static_cast<double>(static_cast<int64_t>(idx % 19) - 9) * 0.5;
        std::memcpy(xb.data() + r * 8, &x, 8);
        xv.data()[r / 8] |= std::byte(1u << (r % 8));
      }
      lbls[r] = "L-" + std::to_string(g % 53 == 0 ? (g % 41 == 0 ? 99 : g % 7) : (g % 25));
    }
    auto lbl_col = MakeStrings(src_budget, kPerBatch, 4, [&](size_t r) -> StringValue {
      return lbls[r] ? StringValue(*lbls[r]) : std::nullopt;
    });
    std::vector<Column> cols{
        {std::move(kdb).Freeze(), std::move(kdv).Freeze()},
        {std::move(kfb).Freeze(), std::move(kfv).Freeze()},
        {std::move(xb).Freeze(), std::move(xv).Freeze()},
        std::move(lbl_col),
    };
    batches.push_back(MakeBatch(src_budget, schema, kPerBatch, cols));
  }
  auto table = Table::FromBatches(schema, std::move(batches));
  auto runtime = MakeTestRuntime({4, 1, 256 << 20});
  Session session(runtime, 192 << 20);
  auto make_q = [&] {
    return session.FromSource(std::make_shared<BatchesSource>(table)).GroupBy(
        {Col("kd"), Col("kf")},
        {Col("x").Sum().Alias("sx"), Col("x").VarSamp().Alias("vx"),
         Col("lbl").AnyValue().Alias("al"), CountRows().Alias("cr")});
  };
  const auto ref_table = make_q().Collect({.max_contexts = 1});
  const auto par_table = make_q().Collect({.max_contexts = 4, .profile = true});
  CHECK(!kPartitionedGrouping || HasSpan(par_table.profile(), "GroupBy.RadixBuild"));
  CHECK(!kPartitionedGrouping || HasSpan(par_table.profile(), "GroupBy.RadixDrain"));
  const auto ref = SortedTextRows(ref_table);
  const auto par = SortedTextRows(par_table);
  // A zero of either sign is one key.
  CHECK(par.size() == distinct_keys.size() && ref.size() == distinct_keys.size());
  auto parse_f64 = [](const std::string& s) {
    const int64_t bits = std::stoll(s.substr(2));
    return std::bit_cast<double>(bits);
  };
  for (size_t i = 0; i < par.size(); ++i) {
    CHECK(par[i][0] == ref[i][0]);  // kd
    CHECK(par[i][1] == ref[i][1]);  // kf
    CHECK(par[i][4] == ref[i][4]);  // al
    CHECK(par[i][5] == ref[i][5]);  // cr
    for (size_t c : {size_t{2}, size_t{3}}) {
      if (par[i][c] == "<NULL>" || ref[i][c] == "<NULL>") {
        CHECK(par[i][c] == ref[i][c]);
      } else {
        const double a = parse_f64(par[i][c]);
        const double b = parse_f64(ref[i][c]);
        CHECK(std::abs(a - b) <= 1e-9 * std::max(1.0, std::abs(b)));
      }
    }
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Spillable handoff: 2 contexts with a spill directory, 300,000 groups under 26 MiB for three
// keys of four and eight bytes, or 100,000 under 52 MiB for an integer and a string key. Must activate radix
// grouping and then degrade cleanly to disk spill inside one streaming run, matching the
// 1-context reference. This checks the result of each way to write the partitions, not
// that two contexts wrote at the same moment.
void PartitionedGroupsHandedToSpill(bool text_aggregate) {
  using namespace quixote::detail;
  const auto spill_dir = MakeTestDirectory("quixote-radix-group-spill");
  // The numbers `n` lie in the whole range of their type, and the days before 1970.
  const Schema schema{{{"k", Type::Int64, false, {}}, {"s", Type::Utf8, false, {}}, {"v", Type::Int64, false, {}},
                       {"n", Type::Int32, false, {}}, {"day", Type::Date32, true, {}}, {"h", Type::Int16, false, {}}}, {}};
  constexpr size_t kPerBatch = 4096;
  const size_t batch_count = text_aggregate ? 30 : 88, distinct = text_aggregate ? 100000 : 300000;
  auto src_ledger = std::make_shared<MemoryLedger>();
  auto src_budget = std::make_shared<QueryBudget>(src_ledger, 128 << 20);
  std::vector<Batch> batches;
  for (size_t b = 0; b < batch_count; ++b) {
    auto kbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
    auto vbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 8);
    auto nbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 4);
    auto dbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 4);
    auto dval = MutableBuffer::Allocate(src_budget, kPerBatch / 8);
    auto hbuf = MutableBuffer::Allocate(src_budget, kPerBatch * 2);
    std::memset(dval.data(), 0, dval.size());
    std::vector<std::string> ss(kPerBatch);
    for (size_t r = 0; r < kPerBatch; ++r) {
      const size_t idx = b * kPerBatch + r;
      const size_t g = idx < distinct ? ((idx * 100003ULL + 7ULL) % distinct) : (idx % distinct);
      int64_t kv = static_cast<int64_t>(g);
      int64_t vv = static_cast<int64_t>((b + r) % 17);
      std::memcpy(kbuf.data() + r * 8, &kv, 8);
      std::memcpy(vbuf.data() + r * 8, &vv, 8);
      const auto n = static_cast<int32_t>(INT32_MIN + kv * 14316), day = static_cast<int32_t>(-kv);
      const auto h = static_cast<int16_t>(r % 5 ? INT16_MIN : INT16_MAX);
      std::memcpy(nbuf.data() + r * 4, &n, 4);
      std::memcpy(dbuf.data() + r * 4, &day, 4);
      if (g % 7) dval.data()[r / 8] |= std::byte(1u << (r % 8));
      std::memcpy(hbuf.data() + r * 2, &h, 2);
      ss[r] = "radix-spill-key-" + std::to_string(g);
    }
    auto scol = MakeStrings(src_budget, kPerBatch, 4, [&](size_t r) -> StringValue { return ss[r]; });
    std::vector<Column> cols{{std::move(kbuf).Freeze()}, std::move(scol), {std::move(vbuf).Freeze()}, {std::move(nbuf).Freeze()},
                             {std::move(dbuf).Freeze(), std::move(dval).Freeze()}, {std::move(hbuf).Freeze()}};
    batches.push_back(MakeBatch(src_budget, schema, kPerBatch, cols));
  }
  auto table = Table::FromBatches(schema, std::move(batches));
  auto runtime = MakeTestRuntime({4, 1, 128 << 20, spill_dir});
  Session session(runtime, 96 << 20);
  // With fixed-width keys every context may write frames, and the contexts
  // share the workers and partitions between them. With a string key and a
  // string aggregate context zero writes them all.
  auto run = [&](size_t contexts, uint64_t limit, bool text_aggregate) {
    auto make_q = [&] {
      if (!text_aggregate)
        return session.FromTable(table).GroupBy({Col("n"), Col("v"), Col("day")},
                                                {Col("h").Sum().Alias("sh"), CountRows().Alias("c"), Col("h").Avg().Alias("mean")});
      return session.FromTable(table).GroupBy(
          {Col("k"), Col("s")}, {Col("v").Sum().Alias("sv"), CountRows().Alias("c"), Col("s").Min().Alias("m")});
    };
    const auto ref = SortedTextRows(make_q().Collect({.memory_limit = 96 << 20, .max_contexts = 1}));
    std::vector<std::vector<std::string>> spilled;
    std::optional<QueryProfile> prof;
    {
      auto stream = make_q().Stream({.memory_limit = limit, .max_contexts = contexts, .profile = true});
      while (auto batch = stream.Next()) {
        auto rows = SortedTextRows(Table::FromBatches(stream.schema(), {*batch}));
        spilled.insert(spilled.end(), std::make_move_iterator(rows.begin()), std::make_move_iterator(rows.end()));
      }
      prof = stream.profile();
    }
    std::sort(spilled.begin(), spilled.end());
    CHECK(!kPartitionedGrouping || HasSpan(prof, "GroupBy.RadixBuild"));
    CHECK(prof && prof->total_spilled_bytes > 0);
    CHECK(spilled.size() >= distinct);
    CHECK(spilled == ref);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  };
  if (text_aggregate) run(2, 52 << 20, true);
  else run(2, 26 << 20, false);
  CHECK(std::filesystem::is_empty(spill_dir));
  std::filesystem::remove_all(spill_dir);
}

int main(int argc, char** argv) {
  try {
    // Registered separately so the sanitizer run keeps each test within its timeout.
    if (argc > 1 && std::string_view(argv[1]) == "distinct-failures") {
      const auto path = MakeTestDirectory("quixote-distinct-failures");
      RUN(DistinctFailureAndCancellation(path));
      RUN(ScalarAggregatesKeepTheirStorageWhenDistinctSetsSpill(path));
      RUN(DistinctSpillWithMostlyUniqueGroups(path));
      RUN(DistinctSetsReadBackBesideManyAggregates(path));
      std::filesystem::remove_all(path);
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "distinct-sets") {
      RUN(NativePartitionedCountDistinct());
      RUN(DistinctFinalTaskClaimAndResume());
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "distinct-counts") {
      RUN(DistinctCountsOfSkewedKeys());
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "distinct-sums") {
      RUN(DistinctSumsAndAveragesSplitAndSpilled());
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "decimal") {
      const auto path = MakeTestDirectory("quixote-grouping");
      RUN(Decimal128GroupingKeysAndAggregates(path));
      std::filesystem::remove_all(path);
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "partitions") {
      RUN(PartitionsCollectRowsForAPass());
      RUN(RowsWaitForTheEndOfTheInput());
      RUN(PartitionThatFillsFasterThanItDrainsIsGroupedByItsContext());
      RUN(RowsDoNotWaitForALateSample());
      RUN(TheBeginningDecidesWhetherRowsWait());
      RUN(RowsOfNewGroupsWaitInAnyOrder());
      RUN(GrowthBytesCoverTheNextBatch());
      RUN(RepeatedKeysShareAStagedRow());
      RUN(PartitionCountsItsTuplesInSteps());
      RUN(FurtherPartitionsCountUntilTheEnd());
      RUN(StagedRowsCompareWholeKeys());
      RUN(RowsWithTwoValidityBytesAreNotMerged());
      RUN(StagedRowsSplitBeforeTheyOverflow());
      RUN(StagedSumsAreExact());
      RUN(RepeatedTextKeysShareAStagedRow());
      RUN(RowsJoinIfTheStagedTextsStay());
      RUN(RowsLookAgainAfterACallWithoutJoins());
      RUN(MixedNumericPartials());
      RUN(WorkerHalfHandedOverSpillsTheRest());
      RUN(HandoverStepsAreBoundedByBytes());
      RUN(PartialsThatWaitMergeIntoTheirPartitions());
      RUN(DirectTextKeyHandoverMergesNullAndExtendedAggregates());
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "partition-limits") {
      RUN(PartitionLeftHalfGroupedIsNotUsedAgain());
      RUN(PartitionedGroupingReportsTheMemoryLimit());
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "partition-keys") {
      quixote::detail::PartitionedGroupingActivationGroups() = kTestActivationGroups;
      RUN(PartitionedNullableKeysAcrossActivation());
      RUN(DistinctAggregatesStayOffThePartitions());
      RUN(PartitionedGroupsThatShareLongStrings());
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]).starts_with("partition-top")) {
      quixote::detail::PartitionedGroupingActivationGroups() = kTestActivationGroups;
      if (kPartitionedGrouping) RUN(GroupingThatKeepsFewGroupsFitsWithoutSpilling(std::string_view(argv[1]) == "partition-top-skewed"));
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "partition-inputs") {
      quixote::detail::PartitionedGroupingActivationGroups() = kTestActivationGroups;
      RUN(PartitionedFilteredAndComputedInputs());
      quixote::detail::PartitionedGroupingActivationGroups() = 1;
      RUN(PartitionedBitAggregates());
      RUN(PartitionedQuantiles());
      RUN(PartitionedStoredRows());
      RUN(PartitionedKeptNumbers());
      RUN(PartitionedRowsOfOnePlaceInTheOrder());
      RUN(PartitionedDecimalsBeyond64Bits());
      RUN(PartitionedTextKeysAcrossHandover());
      RUN(PartitionedTextExtremesOfRepeatedKeys());
      RUN(TextPartitionReleasesStorage());
      RUN(PartitionedSingleTextKeyHandoverAndSpill());
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "partition-floats") {
      quixote::detail::PartitionedGroupingActivationGroups() = kTestActivationGroups;
      RUN(PartitionedHotKeyCache());
      RUN(PartitionedWideDecimalAndFloatKeys());
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "partition-spill") {
      RUN(PartitionedGroupsHandedToSpill(false));
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "partition-spill-serial") {
      RUN(PartitionedGroupsHandedToSpill(true));
      return 0;
    }
    if (argc > 1 && std::string_view(argv[1]) == "merge") {
      RUN(MergeAcrossManyContexts());
      RUN(SpillAtGroupMerge());
      RUN(SmallBatchesAtGroupMerge());
      RUN(LateKeysShareTheMemory());
      RUN(KeysOutOfOrderShareTheMemory());
      RUN(TextsThatComeBackNeedPartitions());
      RUN(DistinctPrefixStreamClosedEarly());
      RUN(MergeInputsFreedBeforeOutput());
      RUN(NumbersMergedInSeveralBatches(false)); RUN(NumbersMergedInSeveralBatches(true));
      RUN(AppendedGroupsMergeToOnePerKey());
      return 0;
    }
    RUN(SpilledCountsAndCancellation());
    RUN(NarrowDecimalBoundaries());
    RUN(DecimalGroupPartials<int32_t>());
    RUN(DecimalGroupPartials<int64_t>());
    RUN(NullableTuplesAndExpressions()); RUN(GroupTopKTiesAcrossSteps()); RUN(NullEmptyOverflowAndBinding());
    RUN(MergedQuantileValues());
    RUN(GroupJoinedLabelsAndDecimalPartials());
    RUN(FilteredMinibatchTail()); RUN(SingleKeyGroupingFitsSmallBudget());
    RUN(DenseCountsUnderBudget());
    RUN(CountsStayWithoutMemoryForATable());
    RUN(DenseCountPartials());
    RUN(DenseCountsAfterASmallBatch());
    RUN(DenseCountsGrowWithTheRange());
    RUN(DenseCountsStayNarrow());
    RUN(DenseCountsNeedEnoughGroups());
    RUN(DenseCountsNeverTakeANullKey());
    RUN(DenseCountsNeverTakeALargeCount());
    RUN(DenseCountsTakeAHashTable());
    RUN(DenseCountsListTheRowsOfAHashTable());
    RUN(DenseDistinctAcrossWideBatches());
    RUN(DenseBatchesFollowTheKeys());
    RUN(LargeIntegerGroupsWithNulls());
    RUN(GrowthStreamingAndBudget()); RUN(FailureAndCancellation());
    RUN(DistinctCountBesideSumFitsTightMemoryInOneRun());
    RUN(AnyValueStringsAreShared());
    RUN(StringPoolKeepsStringsInPlace());
    RUN(StringPoolWidensIdsAcrossTagBoundary());
    RUN(HashTextUsesEveryByte());
    RUN(HashTextSpreadsSimilarTexts());
    RUN(MergeYieldsAndCancels(false)); RUN(MergeYieldsAndCancels(true));
    for (const size_t contexts : {1, 4}) RUN(SaysWhatItsGroupsHold(contexts));
    RUN(IdleMergeContextSleeps());
    RUN(DirectScanGroupHandlesTransitions());
    RUN(FinalGroupWakeCanFailTheQuery());
  } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
