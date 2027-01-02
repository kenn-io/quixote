// SPDX-License-Identifier: MIT
// `SELECT k, count(DISTINCT u) ... GROUP BY k ORDER BY 2 DESC LIMIT 10`: a key has at most as many different values as rows, so only the
// rows of keys that have enough rows become groups. The keys with the most rows need not be those with the most values.
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "grouping.h"
#include "pipeline.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kRows = 30'000;

// Partitions from a few groups on, and small blocks of rows. A step takes one batch, or one context would have read half of the rows
// before the partitions begin.
struct Small {
  Small() {
    PartitionedGroupingActivationGroups() = 300;
    PartitionHooks().chunk_rows = 64;
  }
  ~Small() {
    ReadAheadSettings().step_rows = step_rows;
    PartitionedGroupingActivationGroups() = 0;
    PartitionHooks().chunk_rows = PartitionHooks().step_groups = 0;
    PartitionHooks().choice_mask = UINT32_MAX;
    PartitionHooks().uncounted_partition = SIZE_MAX;
  }
  const uint64_t step_rows = ReadAheadSettings().step_rows.exchange(500);
};

// `key` is the number of a row's key and `u` its value, which is NULL for some rows. Numbers are large, so that no pair fits into one
// word. One key is missing.
struct Kind { std::string name, key, u; };
// There are 32 partitions, and each looks for the ten best of its own. So some hundred keys have to be frequent.
const Kind kFrequent{"some keys are frequent", "CASE WHEN r % 4 = 0 THEN r // 4 % 607 ELSE 1000 + r * 7919 % 20011 END", "r * 104729 % 15013"};
const Kind kFewValues{"the keys with the most rows have two values each", "CASE WHEN r % 4 = 0 THEN r // 4 % 607 WHEN r % 16 = 1 THEN 1000 + r // 16 % 307 ELSE 2000 + r * 7919 % 20011 END", "CASE WHEN r % 4 = 0 THEN r // 2428 % 2 ELSE r END"};
const Kind kEqual{"all keys have as many rows", "r * 7919 % " + std::to_string(kRows) + " // 5", "r"};
const Kind kLate{"most of the later rows have one key", "CASE WHEN r > 9000 AND r % 10 > 0 THEN 1 ELSE r * 7919 % 8009 END", "r * 104729 % 15013"};
const Kind kCrowd{"one key has a third of all rows", "CASE WHEN r % 3 = 0 THEN 1 WHEN r % 4 = 1 THEN 10 + r // 4 % 607 ELSE 1000 + r * 7919 % 20011 END", "r * 104729 % 15013"};
const Kind kFew{"fewer keys than are wanted are left by the condition", "CASE WHEN r < 29000 THEN -1 - r ELSE r % 5 END", "r"};

Table Make(const Kind& kind, int64_t count = kRows) {
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  return InBatchesOf(500, maker.Sql("SELECT key, CASE WHEN key % 101 <> 7 THEN 'the key ' || key END AS t, CASE WHEN key % 103 <> 8 THEN key * 100000000003 END AS k, 'part ' || key % 3 AS p, "
                                    "(key * 100000000003)::DECIMAL(30, 2) AS d, key % 2 AS j, CASE WHEN u % 13 > 0 THEN u * 100000000003 END AS u, 'value ' || u AS s "
                                    "FROM (SELECT r, " + kind.key + " AS key, " + kind.u + " AS u FROM (SELECT range AS r FROM range(" + std::to_string(count) + ")) AS a) AS b").Collect());
}

std::vector<std::string> Rows(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches()) for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(ShowRow(batch, row));
  return rows;
}

struct Work { uint64_t chosen = 0, second_rounds = 0, again = 0; };

// The contexts take their steps in some orders. The rows have to be the same as with one thread, which has no partitions.
Work Compare(const std::string& sql, const Table& rows, uint64_t seeds = 2) {
  Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
  one.RegisterTable("rows", rows);
  const auto expected = Rows(one.Sql(sql).Collect());
  auto& hooks = PartitionHooks();
  hooks.chosen_rows = hooks.second_rounds = hooks.rows_again = 0;
  for (uint64_t seed = 0; seed < seeds; ++seed) {
    const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    if (seed % 2) order->LetSomeWait(20);
    Session session(runtime, 512 << 20);
    session.RegisterTable("rows", rows);
    auto query = QueryAccess::StartCollect(session.Sql(sql), {});
    order->RunAll();
    const auto found = Rows(query.Finish());
    order->RunAll();
    if (found != expected) throw std::runtime_error("other rows, first '" + (found.empty() ? "" : found[0]) + "' and not '" + (expected.empty() ? "" : expected[0]) + "', seed " + std::to_string(seed) + ": " + sql);
  }
  return {hooks.chosen_rows, hooks.second_rounds, hooks.rows_again};
}

void TheSameRowsForAllKeys() {
  const Small small;
  const auto frequent = Make(kFrequent), few_values = Make(kFewValues);
  for (const std::string keys : {"t", "k", "d", "t, j", "j, k", "p, t", "j, p, t"})
    for (const std::string value : {"u", "s"})
      // With fewer bits many keys share a hash.
      for (const uint32_t mask : {UINT32_MAX, 0xFF000000u}) {
        if (mask != UINT32_MAX && value == "s") continue;
        PartitionHooks().choice_mask = mask;
        PartitionHooks().step_groups = value == "s" ? 50 : 0;
        const std::string sql = "SELECT " + keys + ", count(DISTINCT " + value + ") AS n FROM rows GROUP BY " + keys + " ORDER BY n DESC, " + keys + " LIMIT 10";
        const auto usual = Compare(sql, frequent), second = Compare(sql, few_values);
        if (mask != UINT32_MAX) continue;
        // In the first table 607 keys have a quarter of the rows.
        if (!usual.chosen || usual.chosen > 3 * kRows / 2) throw std::runtime_error(std::to_string(usual.chosen) + " rows chosen: " + sql);
        if (!second.second_rounds || !second.again) throw std::runtime_error("no second round: " + sql);
      }
}

void OtherOrders() {
  const Small small;
  const auto frequent = Make(kFrequent), few_values = Make(kFewValues);
  const std::string counts = "SELECT t, count(DISTINCT u) AS n FROM rows GROUP BY t";
  // The last of the best can have as many values as others. Then the order does not say which of them is meant, but all have the same count.
  for (const auto* rows : {&frequent, &few_values}) {
    CHECK(Compare("SELECT n FROM (" + counts + ") AS q ORDER BY n DESC LIMIT 7", *rows).chosen);
    CHECK(Compare(counts + " ORDER BY n DESC, t LIMIT 5 OFFSET 7", *rows).chosen);
    Compare(counts + " ORDER BY n DESC, t LIMIT 128", *rows);  // So many would be most rows of a partition.
    CHECK(Compare("SELECT t, count(DISTINCT u) AS n FROM rows WHERE key % 5 > 0 GROUP BY t ORDER BY n DESC, t LIMIT 10", *rows).chosen);
    // Here the count does not say which groups are the best, or not it alone.
    for (const std::string other : {" ORDER BY n, t LIMIT 10", " ORDER BY t DESC LIMIT 10", " ORDER BY n DESC, t LIMIT 129", " HAVING count(DISTINCT u) < 9 ORDER BY n DESC, t LIMIT 10", " HAVING count(DISTINCT u) > 9 ORDER BY n DESC, t LIMIT 10"})
      CHECK(!Compare(counts + other, *rows).chosen);
  }
}

// 607 keys with twelve rows have five values each. 2,000 keys with five rows have five values as well, and a smaller name.
void ARowForEachValueIsEnoughForATie() {
  const Small small;
  const Kind kind{"ties", "CASE WHEN r < 7284 THEN 5000 + r % 607 WHEN r < 17284 THEN 1000 + r % 2000 ELSE 20000 + r END", "CASE WHEN r < 7284 THEN r // 607 % 5 ELSE r END"};
  const auto rows = Make(kind);
  for (const std::string limit : {"10", "1"})
    CHECK(Compare("SELECT key, count(DISTINCT s) AS n FROM rows GROUP BY key ORDER BY n DESC, key LIMIT " + limit, rows).second_rounds);
}

// Nearly all keys with many rows have two values, and one has nine. A key with a row less has eight, so it is the second. If both are in
// one partition, the second of the best there says that others can win, and not the first.
void TheLastOfTheBestDecides() {
  const Small small;
  for (int64_t first = 0; first < 60; ++first) {  // With each of the keys the two are in one partition or not.
    const auto key = std::to_string(first);
    const Kind kind{"two", "CASE WHEN r < 6070 THEN 1000 + r % 607 WHEN r < 6079 THEN " + key + " WHEN r < 6087 THEN 500 ELSE 5000 + r END", "CASE WHEN r < 6070 THEN r // 607 % 2 ELSE r END"};
    Compare("SELECT key, count(DISTINCT s) AS n FROM rows GROUP BY key ORDER BY n DESC, key LIMIT 2", Make(kind, 10'000), 1);
  }
}

// To choose is of no use here, or the rows end to wait because one key has most of them.
void WhereItDoesNotPay() {
  const Small small;
  const std::string sql = "SELECT t, count(DISTINCT u) AS n FROM rows GROUP BY t ORDER BY n DESC, t LIMIT 10";
  const auto equal = Compare(sql, Make(kEqual), 6);
  CHECK(!equal.chosen && !equal.second_rounds);
  Compare(sql, Make(kLate), 6);
  // That key goes to partitions of its own from the start. The others still choose.
  const auto before = PartitionHooks().crowded_partitions.load();
  CHECK(Compare(sql, Make(kCrowd), 6).chosen && PartitionHooks().crowded_partitions > before);
  // All keys that are left have to become groups, and there are fewer than ten.
  Compare("SELECT k, count(DISTINCT u) AS n FROM rows WHERE key >= 0 GROUP BY k ORDER BY n DESC, k LIMIT 10", Make(kFew), 6);
}

// While the limit drops keys of some partitions, a few at a time, another partition has no memory to count its values. The next stage
// counts those, and must have each key of the others once.
void OnePartitionIsNotCounted() {
  const Small small;
  PartitionHooks().step_groups = 20;
  const auto equal = Make(kEqual, 12'000), frequent = Make(kFrequent, 12'000);
  for (size_t partition = 0; partition < 32; partition += 3) {
    PartitionHooks().uncounted_partition = partition;
    for (const auto* rows : {&equal, &frequent}) Compare("SELECT t, count(DISTINCT s) AS n FROM rows GROUP BY t ORDER BY n DESC, t LIMIT 10", *rows);
  }
}

// With any limit the query gives the right rows or says that it needs more memory, with a directory for the disk and without one.
void WithLittleMemory() {
  const Small small;
  const auto path = MakeTestDirectory("quixote-most-values");
  for (const auto* kind : {&kFewValues, &kCrowd}) {
    const auto rows = Make(*kind);
    const std::string sql = "SELECT t, count(DISTINCT s) AS n FROM rows GROUP BY t ORDER BY n DESC, t LIMIT 10";
    Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
    one.RegisterTable("rows", rows);
    const auto expected = Rows(one.Sql(sql).Collect());
    for (const bool disk : {false, true}) {
      size_t refused = 0, answered = 0;
      PartitionHooks().chosen_rows = 0;
      for (uint64_t limit = 256 << 10; limit < 48 << 20; limit += limit / 2) {
        const auto [runtime, order] = ChosenOrder::Make(disk ? RuntimeOptions{4, 1, uint64_t{1} << 30, path.string()} : RuntimeOptions{4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
        order->Seed(limit);
        {
          Session session(runtime, limit);
          session.RegisterTable("rows", rows);
          try {
            auto query = QueryAccess::StartCollect(session.Sql(sql), {});
            order->RunAll();
            CHECK(Rows(query.Finish()) == expected);
            ++answered;
          } catch (const EngineError& error) {
            CHECK(error.code() == ErrorCode::ResourceLimit);
            ++refused;
          }
          order->RunAll();
        }
        CHECK(!runtime->stats().working_live_bytes && !runtime->stats().spilled_bytes);
      }
      CHECK(answered > 2 && (refused || disk) && PartitionHooks().chosen_rows);
    }
  }
  // With a directory these have to work with any limit from a few megabytes on.
  const auto always = [&](const std::string& sql, const Table& rows) {
    Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
    one.RegisterTable("rows", rows);
    const auto expected = Rows(one.Sql(sql).Collect());
    for (uint64_t limit = 2 << 20; limit < 32 << 20; limit += limit / 4) {
      const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30, path.string()}, ChosenOrder::Calls::AreSteps);
      order->Seed(limit);
      Session session(runtime, limit);
      session.RegisterTable("rows", rows);
      auto query = QueryAccess::StartCollect(session.Sql(sql), {});
      order->RunAll();
      try { CHECK(Rows(query.Finish()) == expected); } catch (const std::exception& error) { throw std::runtime_error(std::to_string(limit >> 10) + " KiB: " + error.what()); }
      order->RunAll();
    }
  };
  // Each key has one value, so all tie and a second sort key decides. Then no group may be left out, and together they take more than their
  // rows.
  always("SELECT t, p, d, j, count(DISTINCT s) AS n FROM rows GROUP BY t, p, d, j ORDER BY n DESC, t LIMIT 10", Make({"each once", "r * 7919 % 12000", "r"}, 12'000));
  // The first rows have few keys, so a partition gets only some of the values of a key and can leave nothing out. But then each row has
  // a key of its own. With one sort key a limit could drop them if they were together.
  always("SELECT n FROM (SELECT t, p, d, j, count(DISTINCT s) AS n FROM rows GROUP BY t, p, d, j) AS q ORDER BY n DESC LIMIT 10", Make({"few at first", "CASE WHEN r < 4000 THEN r % 5 ELSE r END", "r"}, 12'000));
  CHECK(std::filesystem::remove(path));
}

// At first each text comes once, and then seven long ones again and again. The groups have a text once, and a row that waits has all of it.
// So the rows wait only if all of them fit. If they did here, the query would need 22 MiB. As it is, 9 are enough.
void LongTextsThatRepeatDoNotWait() {
  const Small small;
  PartitionHooks().chunk_rows = 8;
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  const auto rows = InBatchesOf(500, maker.Sql("SELECT repeat('long ', 160) || CASE WHEN range < 3000 THEN range + 1000 ELSE range % 7 END AS k, range * 100000000003 AS u FROM range(20000)").Collect());
  for (uint64_t limit = 12 << 20; limit <= 16 << 20; limit += 2 << 20) {
    const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
    order->Seed(limit);
    Session session(runtime, limit);
    session.RegisterTable("rows", rows);
    auto query = QueryAccess::StartCollect(session.Sql("SELECT right(k, 3) AS name, n FROM (SELECT k, count(DISTINCT u) AS n FROM rows GROUP BY k) AS q ORDER BY n DESC, k LIMIT 7"), {});
    order->RunAll();
    CHECK(Rows(query.Finish()) == (std::vector<std::string>{"'g 0' | 2429", "'g 4' | 2429", "'g 5' | 2429", "'g 6' | 2429", "'g 1' | 2428", "'g 2' | 2428", "'g 3' | 2428"}));
    order->RunAll();
  }
}
}  // namespace

int main() try {
  RUN(TheSameRowsForAllKeys());
  RUN(OtherOrders());
  RUN(ARowForEachValueIsEnoughForATie());
  RUN(TheLastOfTheBestDecides());
  RUN(WhereItDoesNotPay());
  RUN(OnePartitionIsNotCounted());
  RUN(LongTextsThatRepeatDoNotWait());
  RUN(WithLittleMemory());
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
