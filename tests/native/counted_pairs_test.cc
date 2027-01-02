// SPDX-License-Identifier: MIT
// count(DISTINCT u) by a key groups the pairs of both first. With many groups, the key alone chooses the partition of a pair, so that
// each partition can count its pairs for good, and the next stage only passes the counts on. A key that becomes frequent later must
// not leave most of the work to one context, and no pair may be counted twice when its rows go elsewhere.
#include <algorithm>
#include <array>
#include <cstdio>
#include <memory_resource>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "grouping.h"
#include "quixote/profile.h"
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
// Partitions from a few groups on, with short queues. A partition is crowded once it has `crowd` pairs.
struct Small {
  explicit Small(size_t crowd = 1000) {
    PartitionedGroupingActivationGroups() = 300;
    PartitionHooks().chunk_rows = 64;
    PartitionHooks().queue_bytes = 64 << 10;
    PartitionHooks().crowd_groups = crowd;
    PartitionHooks().crowded_partitions = 0;
  }
  ~Small() {
    PartitionedGroupingActivationGroups() = 0;
    PartitionHooks().chunk_rows = PartitionHooks().queue_bytes = PartitionHooks().crowd_groups = 0;
  }
};

// Large numbers: pairs that fit into one word are counted by a sort. The rows with `often` where `when` holds, and else one of 4,993 keys. `u` is NULL in some rows, and pairs repeat.
struct Rows { std::string name, when; std::optional<bool> moves; };  // Whether pairs move to further partitions, or either.
const std::vector<Rows> kKinds{{"no frequent key", "false", false},
                               {"half of all rows", "r % 2 = 0", true},
                               {"half of the later rows", "r > 6000 AND r % 2 = 0", true},
                               {"nearly all of the later rows", "r > 6000 AND r % 50 > 0", true},
                               {"all of the last rows", "r > 20000", true},
                               {"only the last batch", "r >= 29500", {}}};
std::string Made(const std::string& when, const std::string& often, int64_t rows) {
  const auto pairs = std::to_string(rows - 11);
  return "SELECT CASE WHEN " + when + " THEN " + often + " ELSE 'key ' || (r * 7919 % 4993) END AS t, CASE WHEN " + when +
         " THEN " + (often == "NULL" ? "NULL" : "7") + " ELSE r * 7919 % 4993 * 100000000003 END AS k, r % 3 AS j, CASE WHEN r % 11 > 0 THEN r * 104729 % " + pairs + " // 2 * 100000000003 END AS u, 'u ' || (r * 31 % " + pairs + " // 2) AS s "
         "FROM (SELECT range AS r FROM range(" + std::to_string(rows) + ")) AS q";
}
const std::vector<std::string> kQueries{"SELECT t, count(DISTINCT u) AS n FROM rows GROUP BY t", "SELECT k, count(DISTINCT s) AS n FROM rows GROUP BY k",
                                        "SELECT t, j, count(DISTINCT u) AS n FROM rows GROUP BY t, j", "SELECT t, count(*) AS n FROM (SELECT DISTINCT t, u FROM rows) AS q GROUP BY t",
                                        "SELECT k, count(DISTINCT u) AS n FROM rows GROUP BY k ORDER BY n DESC, k LIMIT 20",
                                        "SELECT a.t, a.n, b.n AS m FROM (SELECT t, count(DISTINCT u) AS n FROM rows GROUP BY t) AS a JOIN (SELECT t, count(DISTINCT s) AS n FROM rows GROUP BY t) AS b ON a.t = b.t"};

RowSums Sums(const Table& table) {
  RowSums sums;
  for (const auto& batch : table.batches()) sums.Add(batch);
  return sums;
}

struct Expected {
  explicit Expected(const Table& rows) {
    Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
    one.RegisterTable("rows", rows);
    for (const auto& sql : kQueries) {
      const auto table = one.Sql(sql).Collect();
      sums.push_back(Sums(table)), groups.push_back(table.num_rows());
    }
  }
  std::vector<RowSums> sums;
  std::vector<uint64_t> groups;
};

Table Make(const std::string& when, const std::string& often, int64_t rows = kRows) {
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  return InBatchesOf(500, maker.Sql(Made(when, often, rows)).Collect());
}
// From a source of the application, which gives the batches in their order and does not say how many rows there will be. Few rows of a
// table would stay in one hash table.
void Register(Session& session, const Table& rows) {
  session.RegisterQuery("rows", session.FromSource(rows.schema(), [rows](const ScanRequest& request) {
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    Schema schema;
    for (const auto c : request.columns) schema.fields.push_back(rows.schema().fields[c]);
    std::vector<Batch> batches;
    for (const auto& batch : rows.batches()) {
      std::vector<Column> columns;
      for (const auto c : request.columns) columns.push_back(Columns(batch)[c]);
      batches.push_back(MakeBatch(budget, schema, batch.num_rows(), columns));
    }
    return std::make_shared<BatchesSource>(Table::FromBatches(schema, std::move(batches)));
  }));
}

// The contexts take their steps in many orders.
void EachPairCountsOnce() {
  const Small small;
  for (const std::string often : {"'often'", "NULL"})
    for (const auto& kind : kKinds) {
      const auto rows = Make(kind.when, often);
      const Expected expected(rows);
      for (size_t q = 0; q < kQueries.size(); ++q) {
        size_t moved = 0;
        for (uint64_t seed = 0; seed < 3; ++seed) {
          const auto before = PartitionHooks().crowded_partitions.load();
          const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
          order->Seed(seed);
          if (seed % 2) order->LetSomeWait(20);
          Session session(runtime, 512 << 20);
          Register(session, rows);
          auto query = QueryAccess::StartCollect(session.Sql(kQueries[q]), {.profile = true});
          order->RunAll();
          const auto table = query.Finish();
          order->RunAll();
          const auto where = kind.name + ", " + often + ", seed " + std::to_string(seed) + ": " + kQueries[q];
          if (!Sums(table).SameRows(expected.sums[q])) throw std::runtime_error("other rows with " + where);
          moved += PartitionHooks().crowded_partitions - before;
          // The next stage gets each key once.
          const auto profile = *table.profile();
          const auto pairs = std::ranges::find(profile.operators, "Distinct", &OperatorProfile::name);
          CHECK(pairs != profile.operators.end());
          const bool alone = kQueries[q].find("LIMIT") == std::string::npos && kQueries[q].find("JOIN") == std::string::npos;
          if (alone && pairs->rows_out != expected.groups[q]) throw std::runtime_error(std::to_string(pairs->rows_out) + " and not " + std::to_string(expected.groups[q]) + " rows go on with " + where);
        }
        // With `j` the frequent key is three, and each has less than the share of one context.
        if (kQueries[q].find(", j") == std::string::npos && kind.moves && *kind.moves != (moved > 0)) throw std::runtime_error(std::to_string(moved) + " partitions moved with " + kind.name + ": " + kQueries[q]);
      }
    }
}

// Only many keys choose the partitions of their pairs. If few keys come next, their pairs wait until the input ends, and each
// partition counts those that it has. Here the values are texts, because numbers of few keys go to sets, see PairCounts.
void FewKeysDoNotDivideThePairs() {
  const auto many = [](const auto& key) {
    const Schema schema{{{"k", Type::Int64, false, {}}, {"u", Type::Int64, false, {}}}, {}};
    const auto plan = BindGroupBy(BindInput(schema), {Col("k"), Col("u")}, {});
    std::pmr::monotonic_buffer_resource memory;
    GroupContext context;
    context.Init(&memory, plan);
    constexpr std::array<uint8_t, 2> valid{1, 1};
    for (int64_t row = 0; row < 40'000; ++row) {
      const std::array pair{int64_t(key(row)), row * 1'000'003};
      context.state->FindOrInsert(pair, valid, HashGroupKey(HashGroupKey(0, pair[0], true), pair[1], true));
    }
    return RadixGroupState::ManyPrefixes(*context.state, 1, &memory);
  };
  const auto random = [](int64_t row) { return int64_t((uint64_t(row) * 0x9E3779B97F4A7C15) >> 24); };
  CHECK(!many([&](int64_t row) { return random(row) % 300; }) && many([&](int64_t row) { return random(row) % 20'000; }));
  // Most pairs have one of a few keys, and of all others each has a key of its own: one of twenty pairs or one of five.
  const auto rare = [&](int64_t one_of) { return many([=](int64_t row) { return random(row) % one_of ? random(row) % 300 : 1000 + row; }); };
  CHECK(!rare(20) && rare(5));

  const Small small;
  constexpr int64_t kPairs = 40'000, kFew = 20, kMany = 10'000;
  Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
  const auto rows = [&](int64_t keys) {
    return InBatchesOf(500, maker.Sql("SELECT range * 7919 % " + std::to_string(keys) + " * 100000000003 AS k, 'value ' || range AS u FROM range(" + std::to_string(kPairs) + ")").Collect());
  };
  const auto few_keys = rows(kFew), many_keys = rows(kMany);
  for (uint64_t seed = 0; seed < 5; ++seed) {
    // How many counts the next stage gets, and how many rows are grouped after the input.
    const auto count = [&](const Table& table, int64_t keys) {
      PartitionHooks().rows_at_end = 0;
      const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, 512 << 20);
      session.RegisterTable("rows", table);
      auto query = QueryAccess::StartCollect(session.Sql("SELECT k, count(DISTINCT u) AS n FROM rows GROUP BY k"), {.profile = true});
      order->RunAll();
      const auto result = query.Finish();
      order->RunAll();
      const auto counts = Values(result, 1);
      CHECK(counts.size() == size_t(keys) && std::ranges::all_of(counts, [&](const auto& n) { return n == kPairs / keys; }));
      const auto profile = *result.profile();
      return std::pair{std::ranges::find(profile.operators, "Distinct", &OperatorProfile::name)->rows_out, PartitionHooks().rows_at_end.load()};
    };
    const auto [few_counts, few_wait] = count(few_keys, kFew);
    const auto [many_counts, many_wait] = count(many_keys, kMany);
    CHECK(few_counts > kFew && many_counts == kMany);
    // Part of the pairs are in the partitions before that in either case, because a context had read them already.
    CHECK(few_wait > many_wait + kPairs / 4);
  }
}

// Larger partitions. In one, a single key has so many pairs that they are looked up in several steps. Nearly each of them comes twice,
// often before and after the moment when the partition becomes crowded. In the others, all partitions are crowded and have so many
// keys together that their counts are added up in several steps.
void LargeCrowds() {
  const auto rows = Make("r > 6000 AND r % 4 > 0", "'often'", 200'000);
  Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
  one.RegisterTable("rows", rows);
  auto queries = kQueries;
  queries.push_back("SELECT s, count(DISTINCT u) AS n FROM rows GROUP BY s");
  for (const size_t crowd : {40'000, 1'000}) {
    const Small small(crowd);
    for (size_t q = 0; q < queries.size(); ++q) {
      const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(q);
      Session session(runtime, 512 << 20);
      Register(session, rows);
      auto query = QueryAccess::StartCollect(session.Sql(queries[q]), {});
      order->RunAll();
      if (!Sums(query.Finish()).SameRows(Sums(one.Sql(queries[q]).Collect()))) throw std::runtime_error("other rows with " + std::to_string(crowd) + " pairs: " + queries[q]);
      order->RunAll();
    }
    CHECK(PartitionHooks().crowded_partitions >= (crowd == 1'000 ? 16 : 1));
  }
}

// Threads that run at the same time, with memory for everything or for little, and with a directory for the disk or without one.
void WithLittleMemory() {
  const Small small;
  const auto path = MakeTestDirectory("quixote-counted-pairs");
  for (const auto& kind : kKinds) {
    const auto rows = Make(kind.when, "'often'");
    const Expected expected(rows);
    for (const bool disk : {false, true}) {
      size_t worked = 0, written = 0;
      for (const uint64_t kib : {65536, 4096, 1024}) {
        const auto runtime = MakeTestRuntime({4, 1, uint64_t{1} << 30, disk ? path : std::filesystem::path()});
        Session session(runtime, kib << 10);
        Register(session, rows);
        for (size_t q = 0; q < kQueries.size(); ++q) {
          try {
            const auto table = session.Sql(kQueries[q]).Collect();
            if (!Sums(table).SameRows(expected.sums[q])) throw std::runtime_error("other rows");
            ++worked;
          } catch (const std::exception& error) {
            const auto* refused = dynamic_cast<const EngineError*>(&error);
            if (disk || !refused || refused->code() != ErrorCode::ResourceLimit)
              throw std::runtime_error(kind.name + ", " + std::to_string(kib) + " KiB, " + (disk ? "a" : "no") + " directory, " + kQueries[q] + ": " + error.what());
          }
          CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
        }
        written += runtime->stats().total_spilled_bytes;
      }
      CHECK(worked >= kQueries.size() && (written > 0) == disk);
    }
  }
  CHECK(std::filesystem::remove(path));
}

// With a directory a query goes to disk in time, whatever its limit is, also if many rows wait for the further partitions of a frequent
// key when the input ends.
void EndsWithADirectory() {
  const Small small;
  const auto path = MakeTestDirectory("quixote-counted-pairs-end");
  const auto rows = Make("r > 6000 AND r % 4 > 0", "'often'", 100'000);
  Session one(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
  one.RegisterTable("rows", rows);
  const auto expected = Sums(one.Sql(kQueries[0]).Collect());
  uint64_t written = 0;
  for (uint64_t limit = 1 << 20; limit < 40 << 20; limit += limit / 4) {
    const auto [runtime, order] = ChosenOrder::Make({4, 1, uint64_t{1} << 30, path}, ChosenOrder::Calls::AreSteps);
    order->Seed(limit);
    Session session(runtime, limit);
    Register(session, rows);
    auto query = QueryAccess::StartCollect(session.Sql(kQueries[0]), {});
    order->RunAll();
    try {
      CHECK(Sums(query.Finish()).SameRows(expected));
    } catch (const std::exception& error) { throw std::runtime_error(std::to_string(limit >> 10) + " KiB: " + error.what()); }
    order->RunAll();
    written += runtime->stats().total_spilled_bytes;
  }
  CHECK(written && std::filesystem::remove(path));
}

// Somebody cancels at the end of the input: while the contexts look up the pairs of a crowded partition, while one leaves some of them
// out, and while one adds up the counts. A step takes few pairs, and each context ends after the one that it is in.
void CanBeCancelled() {
  const Small small;
  constexpr size_t kContexts = 4;
  PartitionHooks().step_groups = 20;
  const auto rows = Make(kKinds[3].when, "'often'");
  for (const auto steps : {&PartitionTestHooks::lookup_steps, &PartitionTestHooks::move_steps, &PartitionTestHooks::join_steps})
    for (uint64_t seed = 0; seed < 5; ++seed) {
      const auto [runtime, order] = ChosenOrder::Make({kContexts, 1, uint64_t{1} << 30}, ChosenOrder::Calls::AreSteps);
      order->Seed(seed);
      Session session(runtime, 512 << 20);
      Register(session, rows);
      auto query = QueryAccess::StartCollect(session.Sql(kQueries[0]), {});
      auto& done = PartitionHooks().*steps;
      done = 0;
      while (done < 3) CHECK(order->RunSteps(1));
      query.Cancel();
      const size_t before = order->steps(), work = done;
      order->RunAll();
      CHECK(done <= work + kContexts && order->steps() - before <= 2 * kContexts);
      bool cancelled = false;
      try { query.Finish(); } catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
      CHECK(cancelled);
      order->RunAll();
      CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    }
  PartitionHooks().step_groups = 0;
}
}  // namespace

int main() try {
  RUN(EachPairCountsOnce());
  RUN(FewKeysDoNotDivideThePairs());
  RUN(LargeCrowds());
  RUN(WithLittleMemory());
  RUN(EndsWithADirectory());
  RUN(CanBeCancelled());
} catch (const std::exception& error) {
  std::fprintf(stderr, "%s\n", error.what());
  return 1;
}
