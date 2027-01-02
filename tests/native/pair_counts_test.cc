// SPDX-License-Identifier: MIT
// `count(DISTINCT x)` by few keys, where x is a number: each key gets a number, and the pairs of both go to sets. See PairCounts.
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "distinct_group.h"
#include "grouping.h"
#include "pair_counts.h"
#include "pipeline.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kRows = 12'000, kBatchRows = 300;

// A context keeps 100 pairs of its own, and a step takes one batch.
struct Small {
  ~Small() {
    DistinctState::SmallSetRows() = pairs;
    ReadAheadSettings().step_rows = rows;
  }
  const size_t pairs = DistinctState::SmallSetRows().exchange(100);
  const uint64_t rows = ReadAheadSettings().step_rows.exchange(kBatchRows);
};

// The keys take few values, and some are missing. Those that start with `v` are values. Each pair comes about twice.
Table MakeRows(int64_t count) {
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  return InBatchesOf(kBatchRows, maker.Sql(
      "SELECT r, 'phone ' || r % 37 AS text, CASE WHEN r % 41 > 2 THEN repeat('a long name ', 9) || r % 41 END AS long_text, CASE WHEN r % 29 > 0 THEN r % 29 END AS number, "
      "(r % 23 * 100000000000003)::DECIMAL(30, 2) AS wide, CASE r % 7 WHEN 0 THEN 'NaN'::DOUBLE WHEN 1 THEN -0.0::DOUBLE WHEN 2 THEN 0.0::DOUBLE ELSE r % 7 / 4.0 END AS point, "
      "DATE '2026-01-01' + (r % 31)::INTEGER AS day, r % 2 = 0 AS flag, "
      "CASE WHEN x % 11 > 0 THEN x * 1000000007 END AS v_large, (x - 2500)::INTEGER AS v_small, CASE x % 9 WHEN 0 THEN 'NaN'::DOUBLE WHEN 1 THEN -0.0::DOUBLE WHEN 2 THEN 0.0::DOUBLE ELSE x / 8.0 END AS v_point, "
      "DATE '2000-01-01' + x::INTEGER AS v_day, TIMESTAMP '2026-01-01' + INTERVAL 1 SECOND * x AS v_time, (x / 100.0)::DECIMAL(12, 2) AS v_decimal, NULL::BIGINT AS v_none, r // 4 * 1000003 AS v_runs, 'value ' || x AS v_text "
      "FROM (SELECT range AS r, range * 7919 % 5003 AS x FROM range(" + std::to_string(count) + ")) AS q").Collect());
}
const Table& Rows() {
  static const Table rows = MakeRows(kRows);
  return rows;
}

std::multiset<std::string> Lines(const Table& table) {
  std::multiset<std::string> lines;
  for (const auto& batch : table.batches()) for (uint64_t row = 0; row < batch.num_rows(); ++row) lines.insert(ShowRow(batch, row));
  return lines;
}

enum class From { Table, Source, File };
std::string file;
void Register(Session& session, From from, const Table& rows = Rows()) {
  if (from == From::Table) return session.RegisterTable("rows", rows);
  if (from == From::Source) return session.RegisterQuery("rows", session.FromSource(std::make_shared<BatchesSource>(rows)));
#ifdef QUIXOTE_TEST_PARQUET
  RegisterParquet(session, "rows", file);
#endif
}
#ifdef QUIXOTE_TEST_PARQUET
constexpr std::array kAll{From::Table, From::Source, From::File};
#else
constexpr std::array kAll{From::Table, From::Source};
#endif

bool Did(const Table& result, std::string_view step) {
  return std::ranges::any_of(result.profile()->spans, [&](const TraceSpan& span) { return span.name == step; });
}
bool CountsPairs(const Table& result) { return Did(result, "GroupBy.Pairs"); }
// The sets took the pairs and counted them, and did not give them back.
bool CountsToTheEnd(const Table& result) { return Did(result, "GroupBy.CountPairs") && !Did(result, "GroupBy.ReturnPairs"); }

// The same rows as with one thread, in some orders of the steps. Returns whether the query went this way each time if all contexts have the
// same chance. If most wait for long, one can read all rows alone, and then nobody compares the keys with it.
bool Compare(const std::string& sql, From from = From::Table, const Table& rows = Rows(), uint64_t seeds = 2, bool (*way)(const Table&) = CountsPairs) {
  Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
  Register(one, from, rows);
  const auto expected = Lines(one.Sql(sql).Collect());
  size_t here = 0;
  for (uint64_t seed = 0; seed < seeds; ++seed) {
    const auto [runtime, order] = ChosenOrder::Make({5, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    if (seed % 2) order->LetSomeWait(20);
    Session session(runtime, 512 << 20);
    Register(session, from, rows);
    auto query = QueryAccess::StartCollect(session.Sql(sql), {.profile = true});
    order->RunAll();
    const auto result = query.Finish();
    order->RunAll();
    if (Lines(result) != expected) throw std::runtime_error("other rows, seed " + std::to_string(seed) + ": " + sql);
    here += seed % 2 == 0 && way(result);
  }
  return here == (seeds + 1) / 2;
}

void EveryKindOfKeyAndValue() {
  const Small small;
  const auto count = [](const std::string& keys, const std::string& x) { return "SELECT " + keys + ", count(DISTINCT " + x + ") AS n FROM rows GROUP BY " + keys; };
  for (const std::string keys : {"text", "long_text", "wide", "text, flag", "number, flag", "day", "long_text, flag", "flag, point, wide IS NULL", "point"})
    for (const auto from : kAll)
      if (!Compare(count(keys, "v_large"), from)) throw std::runtime_error("no sets: " + keys + ", from " + std::to_string(int(from)));
  for (const std::string x : {"v_small", "v_point", "v_day", "v_time", "v_decimal", "v_runs", "v_large % 1000 * 3", "CASE WHEN r % 3 > 0 THEN v_large END"})
    if (!Compare(count("text", x))) throw std::runtime_error("no sets: " + x);
  CHECK(Compare(count("text, flag", "v_large") + " ORDER BY n DESC, text, flag LIMIT 7"));
  CHECK(!Compare(count("text, number", "v_large")));  // There are too many of these.
  CHECK(Compare("SELECT text || '!' AS t, count(DISTINCT v_large) AS n FROM rows WHERE r % 5 > 0 GROUP BY t"));
  // A row without a value counts here, once for each key.
  CHECK(Compare("SELECT text, count(*) AS n FROM (SELECT DISTINCT text, v_large FROM rows) AS q GROUP BY text"));
  CHECK(Compare("SELECT text, count(*) AS n FROM (SELECT DISTINCT text, v_small FROM rows) AS q GROUP BY text"));
  // Nothing to count, a value that is no number, one of few, and more than one of them.
  Compare(count("text", "v_none"));
  CHECK(!Compare(count("text", "v_text")) && !Compare(count("text", "flag")) && !Compare(count("text", "v_small::SMALLINT")));
  Compare("SELECT text, count(DISTINCT v_large) AS n, count(DISTINCT v_small) AS m FROM rows GROUP BY text");
}

// The first rows have few keys. Later there are more: one new key in each batch, some hundred at once, or 30,000. Those are so many that all
// contexts add to the same counts, and that they go out in several batches, but not so many that the pairs go back.
void ManyKeysAfterAll() {
  const Small small;
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  for (const std::string later : {"CASE WHEN r % 300 = 11 THEN r // 300 ELSE r % 5 END", "r % 700", "r % 30000"}) {
    const auto rows = InBatchesOf(kBatchRows, maker.Sql("SELECT 'key ' || CASE WHEN r < 6000 THEN r % 7 ELSE " + later + " END AS text, r * 7919 % 20011 AS v FROM (SELECT range AS r FROM range(56000)) AS q").Collect());
    CHECK(Compare("SELECT text, count(DISTINCT v) AS n FROM rows GROUP BY text", From::Table, rows, 2, CountsToTheEnd));
  }
}

// What a context finds in the keys of 8,192 pairs, and what two of them say together. Keys can be few and very unequal. It goes by the
// number of rows, too, and never by more keys than a context finds fast.
void WhenItIsUsed() {
  constexpr int64_t kPairs = 8'192;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"u", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k"), Col("u")}, {});
  std::pmr::monotonic_buffer_resource memory;
  // The pairs of the rows from `first` on. A key comes from the place of the row and a random number.
  const auto sample = [&](const auto& key, int64_t first) {
    GroupContext context;
    context.Init(&memory, plan);
    constexpr std::array<uint8_t, 2> valid{1, 1};
    for (int64_t row = first; row < first + kPairs; ++row) {
      const std::array pair{int64_t(key(row, int64_t((uint64_t(row) * 0x9E3779B97F4A7C15) >> 24))), row * 1'000'003};
      context.state->FindOrInsert(pair, valid, HashGroupKey(HashGroupKey(0, pair[0], true), pair[1], true));
    }
    return PairCounts::Sample(*context.state, 0, kPairs, 1, &memory);
  };
  const auto few = [&](const auto& key, uint64_t rows) {
    const auto a = sample(key, 0), b = sample(key, 50'000);
    return PairCounts::AreFew(a.keys, kPairs, rows) && PairCounts::AreFew(b.keys, kPairs, rows) && PairCounts::AreFew(PairCounts::Compare(a, b).keys, kPairs, rows);
  };
  // Then most keys are still to come, and their pairs are better divided by the keys.
  const auto apart = [&](const auto& key) { return PairCounts::Compare(sample(key, 0), sample(key, 50'000)).apart; };
  const auto one_of = [](int64_t keys) { return [keys](int64_t, int64_t random) { return random % keys; }; };
  CHECK(few(one_of(1), 10'000'000) && few(one_of(100), 10'000'000) && few(one_of(2'000), 10'000'000) && !few(one_of(8'000), 10'000'000) && !few(one_of(10'000'000), 1'000'000'000));
  CHECK(few(one_of(2'000), 160'000) && !few(one_of(2'000), 100'000));
  CHECK(few(one_of(300), 0) && !few(one_of(2'000), 0));  // Nobody knows how many rows come.
  const auto unequal = [](int64_t, int64_t random) { return random % 10 ? random % 10 : 100 + random / 10 % (1 + random / 100'000 % 400); };
  CHECK(few(unequal, 1'000'000));
  CHECK(!few([](int64_t, int64_t random) { return random % 10 ? 0 : random; }, 1'000'000'000));  // Every tenth has a key of its own.
  // Rows with the same key lie together, as many as each of the users of a shop has. A context sees few of these.
  for (const int64_t together : {10, 100, 1'000}) CHECK(!few([=](int64_t row, int64_t) { return row / together; }, 1'000'000'000));
  CHECK(!few([](int64_t row, int64_t random) { return random % 5 ? row / 100 : -1; }, 1'000'000'000));
  CHECK(apart([](int64_t row, int64_t) { return row / 10; }) && apart([](int64_t row, int64_t random) { return random % 5 ? row / 100 : -1; }));
  CHECK(!apart(one_of(1)) && !apart(one_of(100)) && !apart(one_of(3'000)) && !apart(unequal));
  CHECK(!apart([](int64_t row, int64_t) { return row / 2'000; }));  // Five of them say too little.
}

// Each key has five pairs, and they lie together. So a context meets every key several times and could take them for few. Two contexts see
// that they have none in common. Then the keys choose the partition of a pair, and each partition counts its keys for good.
void KeysThatLieTogetherAreMany() {
  const Small small;
  PartitionedGroupingActivationGroups() = 400;
  PartitionHooks().chunk_rows = 64;
  constexpr int64_t kKeys = 6'000;
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  const auto rows = InBatchesOf(kBatchRows, maker.Sql("SELECT range // 5 * 1000003 AS k, range * 1000000007 AS number, 'value ' || range AS text FROM range(" + std::to_string(5 * kKeys) + ")").Collect());
  for (const std::string x : {"number", "text"})
    for (uint64_t seed = 0; seed < 6; ++seed) {
      const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, 512 << 20);
      session.RegisterTable("rows", rows);
      auto query = QueryAccess::StartCollect(session.Sql("SELECT k, count(DISTINCT " + x + ") AS n FROM rows GROUP BY k"), {.profile = true});
      order->RunAll();
      const auto result = query.Finish();
      order->RunAll();
      CHECK(result.num_rows() == kKeys && !CountsPairs(result));
      const auto profile = *result.profile();
      const auto counts = std::ranges::find(profile.operators, "Distinct", &OperatorProfile::name)->rows_out;
      if (counts != kKeys) throw std::runtime_error(std::to_string(counts) + " counts for " + std::to_string(kKeys) + " keys, by " + x + ", seed " + std::to_string(seed));
    }
  PartitionedGroupingActivationGroups() = PartitionHooks().chunk_rows = 0;
}

// At first all contexts meet the same seven keys, and then each row has one of its own. Keys of both kinds have rows before and after that,
// some of them without a number.
const Table& FewAndThenMany() {
  static const Table rows = [] {
    Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
    return InBatchesOf(kBatchRows, maker.Sql("SELECT CASE WHEN r % 1000 < 3 THEN NULL WHEN r < 6000 OR r % 5 = 0 THEN 'key ' || r % 7 ELSE 'key ' || r % 47000 END AS text, r % 3 = 0 AS flag, "
                                                        "CASE WHEN r % 13 > 0 THEN r * 7919 % 20011 END AS v FROM (SELECT range AS r FROM range(120000)) AS q").Collect());
  }();
  return rows;
}

// So the sets were a mistake, and give their pairs back into groups while there are not many yet.
void TheSetsGiveTheirPairsBack() {
  const Small small;
  const auto& rows = FewAndThenMany();
  size_t went_back = 0, runs = 0;
  for (const std::string sql : {"SELECT text, count(DISTINCT v) AS n FROM rows GROUP BY text", "SELECT text, flag, count(DISTINCT v) AS n FROM rows GROUP BY text, flag",
                                "SELECT text, count(*) AS n FROM (SELECT DISTINCT text, v FROM rows) AS q GROUP BY text", "SELECT text, count(DISTINCT v) AS n FROM rows GROUP BY text ORDER BY n DESC, text LIMIT 9"})
    for (const size_t partitions_from : {size_t{0}, size_t{2'000}}) {
      PartitionedGroupingActivationGroups() = partitions_from;
      Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
      one.RegisterTable("rows", rows);
      const auto expected = Lines(one.Sql(sql).Collect());
      for (uint64_t seed = 0; seed < 3; ++seed) {
        const auto [runtime, order] = ChosenOrder::Make({5, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
        order->Seed(seed);
        if (seed % 2) order->LetSomeWait(20);
        Session session(runtime, 512 << 20);
        session.RegisterTable("rows", rows);
        auto query = QueryAccess::StartCollect(session.Sql(sql), {.profile = true});
        order->RunAll();
        const auto result = query.Finish();
        order->RunAll();
        if (Lines(result) != expected) throw std::runtime_error("other rows, seed " + std::to_string(seed) + ", partitions from " + std::to_string(partitions_from) + ": " + sql);
        went_back += Did(result, "GroupBy.ReturnPairs");
        ++runs;
        CHECK(order->RunForASlowCaller(session, session.Sql(sql), 512 << 20) == expected.size());
      }
    }
  PartitionedGroupingActivationGroups() = 0;
  CHECK(2 * went_back > runs);
}

// The pairs that come back have to meet the same ones of later rows in the groups, whatever keys and values are made of. Else they count twice.
void EveryKindComesBack() {
  const Small small;
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  const auto rows = InBatchesOf(kBatchRows, maker.Sql(
      "SELECT (k - 20000) * 1000000007 AS number, (k - 20000)::INTEGER AS small, DATE '1970-01-01' + (k - 20000)::INTEGER AS day, CASE WHEN k % 9 = 0 THEN -0.0::DOUBLE ELSE k / 8.0 END AS point, 'key ' || k AS text, (k * 100000000000003)::DECIMAL(30, 2) AS wide, r % 3 = 0 AS flag, "
      "CASE WHEN x % 13 > 0 THEN (x - 9000) * 1000000007 END AS v_large, CASE WHEN x % 13 > 0 THEN (x - 9000)::INTEGER END AS v_small, DATE '1970-01-01' + (x - 9000)::INTEGER AS v_day, TIMESTAMP '1970-01-01' + INTERVAL 1 SECOND * (x - 9000) AS v_time, "
      "CASE x % 9 WHEN 0 THEN 'NaN'::DOUBLE WHEN 1 THEN -0.0::DOUBLE WHEN 2 THEN 0.0::DOUBLE ELSE x / 8.0 END AS v_point, (x / 100.0)::DECIMAL(12, 2) AS v_decimal "
      "FROM (SELECT range AS r, CASE WHEN range < 6000 OR range % 5 = 0 THEN range % 7 ELSE range % 40009 END AS k, range * 7919 % 20011 AS x FROM range(110000)) AS q").Collect());
  Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
  one.RegisterTable("rows", rows);
  size_t went_back = 0, runs = 0;
  const auto check = [&](const std::string& keys, const std::string& x, uint64_t seed) {
    const auto sql = "SELECT " + keys + ", count(*) AS n FROM (SELECT DISTINCT " + keys + ", " + x + " FROM rows) AS q GROUP BY " + keys;
    const auto [runtime, order] = ChosenOrder::Make({5, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    Session session(runtime, 512 << 20);
    session.RegisterTable("rows", rows);
    auto query = QueryAccess::StartCollect(session.Sql(sql), {.profile = true});
    order->RunAll();
    const auto result = query.Finish();
    order->RunAll();
    if (Lines(result) != Lines(one.Sql(sql).Collect())) throw std::runtime_error("other rows: " + sql);
    went_back += Did(result, "GroupBy.ReturnPairs");
    ++runs;
  };
  const std::vector<std::string> keys{"number", "small", "day", "point", "text", "wide", "small, day", "number, flag", "small, day, number", "text, small"};
  const std::vector<std::string> values{"v_large", "v_small", "v_day", "v_time", "v_point", "v_decimal"};
  for (size_t k = 0; k < keys.size(); ++k) check(keys[k], values[k % values.size()], k), check(keys[k], values[(k + 1) % values.size()], k);
  for (const auto& x : values) check("number", x, 1);
  if (2 * went_back <= runs) throw std::runtime_error(std::to_string(went_back) + " of " + std::to_string(runs) + " went back");
}

const std::vector<std::string> kQueries{"SELECT text, count(DISTINCT v_large) AS n FROM rows GROUP BY text", "SELECT long_text, flag, count(DISTINCT v_small) AS n FROM rows WHERE r % 7 > 0 GROUP BY long_text, flag ORDER BY n DESC LIMIT 5",
                                        "SELECT a.text, n, m FROM (SELECT text, count(DISTINCT v_large) AS n FROM rows GROUP BY text) AS a JOIN (SELECT text, count(DISTINCT v_day) AS m FROM rows GROUP BY text) AS b ON a.text = b.text"};

// With little memory most contexts wait for a place among those that make a table of pairs. Once sets take the pairs, nobody needs one. So
// all of them have to get up then.
void AllJoinInOnceThereAreSets() {
  const Small small;
  ReadAheadSettings().step_rows = 2 * kBatchRows;  // The more rows a step has, the more memory counts as little.
  size_t waited = 0;
  for (uint64_t limit = 1200 << 10; limit < 2400 << 10; limit += 50 << 10)
    for (uint64_t seed = 0; seed < 4; ++seed) {
      const auto [runtime, order] = ChosenOrder::Make({5, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, limit);
      session.RegisterTable("rows", Rows());
      PrepareMergeHooks().places = PrepareMergeHooks().joined = 0;
      auto query = QueryAccess::StartCollect(session.Sql("SELECT text, flag, count(DISTINCT v_large) AS n FROM rows GROUP BY text, flag"), {.profile = true});
      order->RunAll();
      try {
        if (!CountsPairs(query.Finish()) || !PrepareMergeHooks().places) continue;
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
        continue;
      }
      ++waited;
      if (PrepareMergeHooks().joined != 5) throw std::runtime_error(std::to_string(PrepareMergeHooks().joined) + " contexts joined in with " + std::to_string(limit >> 10) + " KiB, seed " + std::to_string(seed));
    }
  CHECK(waited > 3);
}

// If one key has most rows, nobody can say how many pairs are still to come, and with little memory a single context groups. It has to find
// out by itself whether the keys are few. Without sets the pairs need more than this limit.
void OneAloneFindsItToo() {
  const Small small;
  ReadAheadSettings().step_rows = 5 * kBatchRows;
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  for (const auto& [keys, few] : {std::pair{7, true}, std::pair{37, true}, std::pair{6'000, false}}) {
    const auto rows = InBatchesOf(kBatchRows, maker.Sql("SELECT CASE WHEN r % 4 > 0 THEN 'none' ELSE 'phone ' || r % " + std::to_string(keys) + " END AS text, r * 7919 % 50000 * 1000003 AS v FROM (SELECT range AS r FROM range(60000)) AS q").Collect());
    for (uint64_t seed = 0; seed < 4; ++seed) {
      const auto [runtime, order] = ChosenOrder::Make({5, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, few ? 3 << 20 : 12 << 20);
      session.RegisterTable("rows", rows);
      auto query = QueryAccess::StartCollect(session.Sql("SELECT text, count(DISTINCT v) AS n FROM rows GROUP BY text"), {.profile = true});
      order->RunAll();
      const auto result = query.Finish();
      order->RunAll();
      if (CountsPairs(result) != few) throw std::runtime_error(std::to_string(keys) + " keys, seed " + std::to_string(seed));
      Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
      one.RegisterTable("rows", rows);
      CHECK(Lines(result) == Lines(one.Sql("SELECT text, count(DISTINCT v) AS n FROM rows GROUP BY text").Collect()));
    }
  }
}

// The context that hands over the last pairs can stand still right after that, while the others count them and pass the counts on. Then there
// is nothing left for it to do.
void WhoHandsOverLastComesLate() {
  const Small small;
  Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
  one.RegisterTable("rows", Rows());
  for (const std::string keys : {"text", "text, flag"}) {
    const auto sql = "SELECT " + keys + ", count(DISTINCT v_large) AS n FROM rows GROUP BY " + keys;
    const auto expected = Lines(one.Sql(sql).Collect());
    for (uint64_t seed = 0; seed < 10; ++seed) {
      const auto [runtime, order] = ChosenOrder::Make({5, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, 512 << 20);
      session.RegisterTable("rows", Rows());
      size_t stood = 0, others = 0;
      AfterLastPairs() = [&] { ++stood, others += order->RunOthers(); };
      auto query = QueryAccess::StartCollect(session.Sql(sql), {.profile = true});
      order->RunAll();
      AfterLastPairs() = nullptr;
      CHECK(Lines(query.Finish()) == expected);
      order->RunAll();
      CHECK(stood == 1 && others > 0);
    }
  }
}

// Whenever all threads sleep, one more wake must find nothing to do. With little memory most contexts wait for a place first.
void NobodyIsForgotten() {
  const Small small;
  for (const auto& sql : kQueries)
    for (const auto from : kAll)
      for (const uint64_t limit : {uint64_t{512} << 20, uint64_t{6} << 20})
        for (uint64_t seed = 0; seed < 5; ++seed) {
          const auto [runtime, order] = ChosenOrder::Make({5, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
          order->Seed(seed);
          if (seed % 2) order->LetSomeWait(10);
          Session session(runtime, limit);
          Register(session, from);
          try { order->RunForASlowCaller(session, session.Sql(sql), limit); } catch (const EngineError& error) {
            if (error.code() != ErrorCode::ResourceLimit) throw;
          } catch (const std::exception& error) {
            throw std::runtime_error(std::string(error.what()) + ", seed " + std::to_string(seed) + ", from " + std::to_string(int(from)) + ": " + sql);
          }
        }
}

// Somebody cancels, a value fails, or the memory runs out at any point. Nothing is left then, and with enough memory the rows are right.
void AnEndInTheMiddle() {
  const Small small;
  size_t cancelled = 0;
  const std::string fails = "SELECT text, count(DISTINCT CASE WHEN r = 9000 THEN 9223372036854775807 ELSE r END + 1) AS n FROM rows GROUP BY text";
  for (const auto from : kAll)
    for (uint64_t steps = 0; steps < 120; steps += 3) {
      const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(steps);
      {
        Session session(runtime, 512 << 20);
        Register(session, from);
        auto stream = session.Sql(steps % 2 ? kQueries[0] : fails).Stream();
        order->RunSteps(steps);
        const bool pending = !stream.WaitFor(std::chrono::milliseconds(0));
        if (steps % 4) QueryAccess::CancelHandle(stream)();
        order->RunAll();
        CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
        if (steps % 2 && pending) {
          bool ended = false;
          try { while (stream.Next()) {} } catch (const EngineError& error) { ended = error.code() == ErrorCode::Cancelled; }
          CHECK(ended);
          ++cancelled;
        }
        if (!(steps % 2) && !(steps % 4)) {
          bool failed = false;
          try { while (stream.Next()) {} } catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
          CHECK(failed);
        }
      }
      order->RunAll();
      CHECK(!runtime->stats().working_live_bytes);
    }
  CHECK(cancelled > 10);
  Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
  one.RegisterTable("rows", Rows());
  const auto expected = Lines(one.Sql(kQueries[0]).Collect());
  size_t refused = 0, counted = 0;
  for (uint64_t limit = 128 << 10; limit < 64 << 20; limit += limit / 7) {
    const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
    order->Seed(limit);
    {
      Session session(runtime, limit);
      session.RegisterTable("rows", Rows());
      auto query = QueryAccess::StartCollect(session.Sql(kQueries[0]), {.profile = true});
      order->RunAll();
      try {
        const auto result = query.Finish();
        CHECK(Lines(result) == expected);
        counted += CountsPairs(result);
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
        ++refused;
      }
      order->RunAll();
    }
    CHECK(!runtime->stats().working_live_bytes);
  }
  CHECK(refused && counted > 5);
}

void RealThreads() {
  const Small small;
  for (const auto* rows : {&Rows(), &FewAndThenMany()}) {
    Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20), many(MakeTestRuntime({6, 1, uint64_t{1} << 30}), 512 << 20);
    for (auto* session : {&one, &many}) session->RegisterTable("rows", *rows);
    std::vector<std::string> queries{"SELECT text, count(DISTINCT v) AS n FROM rows GROUP BY text", "SELECT text, flag, count(DISTINCT v) AS n FROM rows GROUP BY text, flag"};
    if (rows == &Rows()) queries = {kQueries[0], kQueries[2]};
    for (const auto& sql : queries) {
      const auto expected = Lines(one.Sql(sql).Collect());
      for (int i = 0; i < 15; ++i) CHECK(Lines(many.Sql(sql).Collect()) == expected);
    }
  }
}
}  // namespace

int main() try {
#ifdef QUIXOTE_TEST_PARQUET
  const auto folder = MakeTestDirectory("quixote-pair-counts");
  file = (folder / "rows.parquet").string();
  {
    Session session(Runtime::Make({.cpu_threads = 1}));
    // If a file is in the memory of the system, a context reads on without waiting, up to 32,768 rows at a time. So a smaller one would leave
    // nothing for the others, and then nobody compares the keys. Whether it is there depends on the system and its drive.
    WriteParquet(session.FromTable(MakeRows(10 * kRows)), file, {.row_group_rows = 12'000, .page_rows = 3'000});
  }
#endif
  RUN(EveryKindOfKeyAndValue());
  RUN(ManyKeysAfterAll());
  RUN(WhenItIsUsed());
  RUN(KeysThatLieTogetherAreMany());
  RUN(TheSetsGiveTheirPairsBack());
  RUN(EveryKindComesBack());
  RUN(AllJoinInOnceThereAreSets());
  RUN(OneAloneFindsItToo());
  RUN(WhoHandsOverLastComesLate());
  RUN(NobodyIsForgotten());
  RUN(AnEndInTheMiddle());
  RUN(RealThreads());
#ifdef QUIXOTE_TEST_PARQUET
  CHECK(std::filesystem::remove(file) && std::filesystem::remove(folder));
#endif
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
