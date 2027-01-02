// SPDX-License-Identifier: MIT
// A read or a write of a file begins on another thread while the step that started it still runs. If that step holds memory
// that nobody needs any more, the other thread may not get what it needs. Then a query near its limit fails or not as the
// threads happen to run. Here the steps run one after the other, so the memory at both times can be compared.
#include <chrono>
#include <filesystem>
#include <iostream>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "grouping.h"
#include "join.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "show_row.h"
#include "sort.h"
#include "test_platform.h"
#include "utf8.h"

using namespace quixote;

namespace {
void NothingIsHeld(const std::string& select, uint64_t limit, uint64_t rows) {
  const auto path = MakeTestDirectory("quixote-spill-order");
  {
    auto [runtime, order] = ChosenOrder::Make({1, 1, 64 << 20, path});
    Session session(runtime, limit);
    uint64_t handed_over = 0;
    order->on_io = [&, &runtime = runtime](bool begins) {
      const auto used = runtime->stats().working_live_bytes;
      if (!begins) handed_over = used;
      else if (used != handed_over) throw std::runtime_error(select + ": " + std::to_string(handed_over - used) + " bytes were still held");
    };
    const detail::JoinsGoToDisk always;
    auto stream = session.Sql("WITH t AS (SELECT i, i % 3000 AS k, 'text ' || i % 3000 AS s FROM range(9000) AS r(i)) " + select).Stream();
    CHECK(order->TakeAll(stream) == rows);
    CHECK(runtime->stats().total_spilled_bytes);
  }
  CHECK(std::filesystem::remove(path));
}

// Pairs that are distinct, counted for each first key. With a little more memory than where they need the disk, there is
// room for the pairs and none for the counts. Then the pairs go on without them.
void CountsNeedRoomToo() {
  const auto path = MakeTestDirectory("quixote-counts");
  size_t in_memory = 0, on_disk = 0;
  for (uint64_t kib = 256; kib <= 1536; kib += 16)
    for (uint64_t seed = 0; seed < 2; ++seed) {
      auto [runtime, order] = ChosenOrder::Make({4, 1, 64 << 20, path});
      Session session(runtime, kib << 10);
      order->Seed(seed);
      auto stream = session.Sql("SELECT k, count(*) AS n FROM (SELECT DISTINCT i * 1000000007 AS k, i AS j FROM range(3000) AS r(i)) t GROUP BY k").Stream();
      try {
        CHECK(order->TakeAll(stream) == 3000);
      } catch (const EngineError& error) {
        throw std::runtime_error(std::to_string(kib) + " KiB, seed " + std::to_string(seed) + ": " + error.what());
      }
      ++(runtime->stats().total_spilled_bytes ? on_disk : in_memory);
    }
  CHECK(in_memory && on_disk);
  CHECK(std::filesystem::remove(path));
}

// Later keys lie outside of the range of the first ones, so the arrays of the grouping become wider and take up to half of
// the memory. What is left must do for the groups that they hand on, and for a sort of these. With less memory the groups
// go to disk.
void ArraysLeaveRoomForTheirGroups() {
  const auto path = MakeTestDirectory("quixote-arrays-room");
  Session main(Runtime::Make({1, 1, 64 << 20}), 32 << 20);
  const auto table = main.Sql("SELECT CASE WHEN i < 40000 THEN i * 7919 % 40000 ELSE 40000 + i * 101 % 40000 END AS k "
                              "FROM range(80000) AS r(i)").Collect();
  for (const std::string order_by : {"", " ORDER BY k"}) {
    size_t in_memory = 0, on_disk = 0;
    for (uint64_t kib = 480; kib <= 1440; kib += 40) {
      auto [runtime, order] = ChosenOrder::Make({1, 1, 64 << 20, path});
      Session session(runtime, kib << 10);
      session.RegisterTable("t", table);
      try {
        auto stream = session.Sql("SELECT k, count(*) AS n FROM t GROUP BY k" + order_by).Stream();
        CHECK(order->TakeAll(stream) == 80000);
      } catch (const EngineError& error) {
        throw std::runtime_error(std::to_string(kib) + " KiB" + order_by + ": " + error.what());
      }
      ++(runtime->stats().total_spilled_bytes ? on_disk : in_memory);
    }
    CHECK(on_disk && (in_memory || !order_by.empty()));
  }
  CHECK(std::filesystem::remove(path));
}

// When the groups go to disk, the rows that still wait for a partition are grouped first, in a table that takes memory too. In a
// few orders many rows wait for one partition. The table must not take all the memory that is left then. The rows come from
// the application, because those of a table never wait like that.
void WaitingRowsLeaveRoom() {
  constexpr uint64_t kLimit = 3450 << 10;
  constexpr int64_t kRows = 40000;
  const auto path = MakeTestDirectory("quixote-waiting-rows");
  const Schema schema{{{"k", Type::Int64}, {"v", Type::Int64}, {"w", Type::Int16}}};
  std::vector<Batch> batches;
  for (int64_t row = 0; row < kRows;) {
    std::vector<Cell> k, v, w;
    for (const auto end = row + 500; row < end; ++row) k.push_back(row), v.push_back(row * 7919 % kRows), w.push_back(row % 100);
    batches.push_back(FixtureBatch(schema, {std::move(k), std::move(v), std::move(w)}));
  }
  const auto table = Table::FromBatches(schema, batches);
  // Partitions for few groups, with small chunks of rows.
  auto& hooks = detail::NumericPartitionHooks();
  const auto groups = detail::PartitionedGroupingActivationGroups().exchange(300);
  const auto headroom = hooks.headroom_per_context.exchange(1);
  const auto chunk = hooks.max_rows.exchange(64);
  for (uint64_t seed = 0; seed < 30; ++seed) {
    auto [runtime, order] = ChosenOrder::Make({1, 1, 64 << 20, path, 64 << 20}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    order->LetSomeWait(5);
    Session session(runtime, kLimit);
    const auto v = Col("v"), w = Col("w");
    auto stream = session.FromSource(schema, [&](const ScanRequest&) { return std::make_shared<BatchesSource>(table); }, {.estimated_rows = kRows})
        .GroupBy({Col("k")}, {CountRows().Alias("n"), v.Sum().Alias("a"), w.Avg().Alias("b"), w.Min().Alias("c"), w.Max().Alias("d")})
        .Sort({{"n", true}, {"k", true}}).Limit(10).Stream({.max_contexts = 2, .profile = true});
    CHECK(order->TakeAll(stream) == 10);
    CHECK(runtime->stats().total_spilled_bytes > 1 << 20);
    if (const auto most = stream.profile()->peak_working_bytes; most > kLimit - (150 << 10))
      throw std::runtime_error("seed " + std::to_string(seed) + ": only " + std::to_string(kLimit - most) + " bytes stayed free");
  }
  detail::PartitionedGroupingActivationGroups() = groups;
  hooks.headroom_per_context = headroom;
  hooks.max_rows = chunk;
  CHECK(std::filesystem::remove(path));
}

// One thread begins a batch before numeric partitions exist, and is held while the other thread creates them. When the first
// thread finishes its pre-partition batch, the growth held for upcoming batches must still include its first frames.
void PrePartitionBatchKeepsItsFirstFrames() {
  constexpr uint64_t kLimit = 16 << 20;
  constexpr int64_t kRows = 4000;
  const auto path = MakeTestDirectory("quixote-pre-partition-growth");
  const Schema schema{{{"k", Type::Int64}, {"v", Type::Int64}}};
  std::vector<Batch> batches;
  for (int64_t row = 0; row < kRows;) {
    std::vector<Cell> k, v;
    for (const auto end = row + 500; row < end; ++row) k.push_back((row * 7919 % kRows) * 1'000'003), v.push_back(row);
    batches.push_back(FixtureBatch(schema, {std::move(k), std::move(v)}));
  }
  const auto table = Table::FromBatches(schema, batches);
  auto& hooks = detail::NumericPartitionHooks();
  struct Reset {
    detail::NumericPartitionTestHooks& hooks;
    size_t groups;
    uint64_t headroom;
    size_t max_rows;
    bool all_begin;
    ~Reset() {
      detail::BeforeGroupStateLock() = nullptr;
      detail::PartitionedGroupingActivationGroups() = groups;
      hooks.headroom_per_context = headroom;
      hooks.max_rows = max_rows;
      detail::PrepareMergeHooks().all_begin = all_begin;
    }
  } reset{hooks, detail::PartitionedGroupingActivationGroups().exchange(300),
          hooks.headroom_per_context.exchange(1), hooks.max_rows.exchange(64),
          detail::PrepareMergeHooks().all_begin.exchange(true)};
  hooks.numeric_activations.store(0, std::memory_order_relaxed);
  hooks.pre_partition_batches.store(0, std::memory_order_relaxed);
  hooks.pre_partition_growth.store(0, std::memory_order_relaxed);
  hooks.pre_partition_first_frames.store(0, std::memory_order_relaxed);
  {
    auto [runtime, order] = ChosenOrder::Make({2, 1, 64 << 20, path, 64 << 20}, ChosenOrder::Calls::AreSteps);
    Session session(runtime, kLimit);
    size_t entered = 0;
    detail::BeforeGroupStateLock() = [&, order = order] {
      if (++entered == 1) {
        while (!hooks.numeric_activations.load(std::memory_order_relaxed)) {
          if (!order->RunSteps(1)) break;
        }
      }
    };
    auto stream = session.FromSource(schema, [&](const ScanRequest&) { return std::make_shared<BatchesSource>(table); },
                                     {.estimated_rows = 100'000'000})
        .GroupBy({Col("k")}, {CountRows().Alias("n"), Col("v").Sum().Alias("s")})
        .Stream({.max_contexts = 2});
    CHECK(order->TakeAll(stream) == uint64_t(kRows));
  }
  const size_t activations = hooks.numeric_activations.load(std::memory_order_relaxed);
  const size_t pre_batches = hooks.pre_partition_batches.load(std::memory_order_relaxed);
  const uint64_t first_frames = hooks.pre_partition_first_frames.load(std::memory_order_relaxed);
  const uint64_t held_growth = hooks.pre_partition_growth.load(std::memory_order_relaxed);
  if (activations != 1 || pre_batches != 1 || !first_frames || held_growth < 2 * first_frames)
    throw std::runtime_error("pre-partition growth check failed: activations=" + std::to_string(activations) +
                             " pre_batches=" + std::to_string(pre_batches) +
                             " held=" + std::to_string(held_growth) +
                             " first_frames=" + std::to_string(first_frames));
  CHECK(std::filesystem::remove(path));
}

// A join makes the rows of a sort on disk, and takes the memory that it finds free. The sort has to write its rows and to
// merge its runs with what is left, and then it must not write the same rows again and again.
void ASortGoesOnBesideAJoin(int rows, int keys, const std::vector<uint64_t>& limits, const std::vector<uint64_t>& seeds) {
  const auto path = MakeTestDirectory("quixote-sort-join");
  const std::string sql = "SELECT a.id, b.id AS other, a.p FROM t a JOIN t b ON a.m = b.m ORDER BY a.id, b.id", n = std::to_string(rows);
  Session main(Runtime::Make({1, 1, 1 << 30}), 256 << 20);
  const auto table = main.Sql("SELECT i * 7919 % " + n + " AS id, i * 31 % " + std::to_string(keys) +
                              " AS m, repeat(chr(CAST(97 + i % 26 AS INTEGER)), 2000) || i AS p FROM range(" + n + ") AS r(i)").Collect();
  main.RegisterTable("t", table);
  detail::RowSums expected;
  for (auto stream = main.Sql(sql).Stream(); const auto batch = stream.Next();) expected.Add(*batch);
  for (const auto kib : limits)
    for (const auto seed : seeds) {
      const auto where = std::to_string(kib) + " KiB, seed " + std::to_string(seed) + ": ";
      auto [runtime, order] = ChosenOrder::Make({4, 1, 64 << 20, path});
      Session session(runtime, kib << 10);
      session.RegisterTable("t", table);
      order->Seed(seed);
      detail::RowSums got;
      try {
        auto stream = session.Sql(sql).Stream();
        for (;;) {
          order->RunAll();
          CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
          const auto batch = stream.Next();
          if (!batch) break;
          got.Add(*batch);
        }
      } catch (const EngineError& error) {
        throw std::runtime_error(where + error.what());
      }
      CHECK(got.rows == expected.rows && got.ordered == expected.ordered);
      if (const auto written = runtime->stats().total_spilled_bytes; written > 5 * 2000 * got.rows)
        throw std::runtime_error(where + std::to_string(written) + " bytes were written for " + std::to_string(got.rows) + " rows");
    }
  CHECK(std::filesystem::remove(path));
}

// Contexts share the heaps for the best rows, and each has one while it works on a batch. A batch of more than 2,048 rows takes
// several steps, so others need heaps of their own meanwhile. In these orders, three or four heaps hold 100 rows when the
// memory runs short, and all go to disk together. That is certain: a sort goes to disk with a third of the 16 MiB, and the best
// rows take more, however they are divided.
void SeveralHeapsGoToDiskTogether() {
  constexpr int64_t kRows = 262144, kLimit = 100;
  const auto path = MakeTestDirectory("quixote-heaps");
  const auto least = detail::HeapsBytes().exchange(1 << 20);
  Session main(Runtime::Make({1, 1, 64 << 20}), 32 << 20);
  const auto table = main.Sql("SELECT i * 7919 % 262144 AS k FROM range(262144) AS r(i)").Collect();
  for (uint64_t seed = 0; seed < 10; seed += 2) {
    auto [runtime, order] = ChosenOrder::Make({4, 1, 64 << 20, path});
    Session session(runtime, 16 << 20);
    session.RegisterTable("t", table);
    order->Seed(seed);
    auto stream = session.Sql("SELECT s FROM (SELECT lpad(CAST(k AS VARCHAR), 6, '0') || CASE WHEN k >= 262144 - 200 THEN repeat('y', 65536) ELSE '' END AS s "
                              "FROM t) AS u WHERE s <> '' ORDER BY s DESC LIMIT 100").Stream({.max_contexts = 4});
    CHECK(order->waiting() == 4);
    std::vector<std::string> best;  // An error before the query has ended would wait for steps that nobody runs.
    order->RunAll();
    while (stream.WaitFor(std::chrono::milliseconds(0))) {
      const auto batch = stream.Next();
      if (!batch) break;
      for (uint64_t row = 0; row < batch->num_rows(); ++row) best.emplace_back(*detail::StringAt(detail::Columns(*batch)[0], row));
      order->RunAll();
    }
    order->RunAll();
    CHECK(best.size() == kLimit && runtime->stats().total_spilled_bytes);
    for (int64_t i = 0; i < kLimit; ++i) CHECK(best[i] == std::to_string(kRows - 1 - i) + std::string(65536, 'y'));
  }
  detail::HeapsBytes() = least;
  CHECK(std::filesystem::remove(path));
}

// A semi or anti join asks only whether a key is on the other side. So it goes through the rows of a key once, and not again for each
// row that asks, also if both sides come from disk. A step passes thousands of pairs, so the number of steps shows it. With another
// condition a join has to look at all pairs, but it computes nothing for those rows that have a partner already.
void AKeyIsMarkedOnce() {
  const detail::JoinsGoToDisk always;
  const auto path = MakeTestDirectory("quixote-marks");
  constexpr uint64_t rows = 12000;
  for (const auto type : {JoinType::LeftSemi, JoinType::LeftAnti, JoinType::RightSemi, JoinType::RightAnti})
    for (const uint64_t keys : {2, 5})
      for (const bool filter : {false, true}) {
        auto [runtime, order] = ChosenOrder::Make({4, 1, 64 << 20, path});
        Session session(runtime, 1 << 20);
        // One key of each side has no partner. The condition is true for all pairs.
        const auto side = [&](int first, const std::string& columns) {
          return session.Sql("SELECT " + std::to_string(first) + " + i % " + std::to_string(keys) + " AS k, " + columns + " FROM range(" + std::to_string(rows) + ") AS r(i)");
        };
        auto stream = side(0, "0 AS x, i AS a").Join(side(1, "1 AS y, i AS b"), {"k"}, {"k"}, type, filter ? std::optional(Col("x").Less(Col("y"))) : std::nullopt).Stream();
        const uint64_t got = order->TakeAll(stream), steps = order->steps();
        const bool semi = type == JoinType::LeftSemi || type == JoinType::RightSemi;
        if (got != rows / keys * (semi ? keys - 1 : 1) || steps > (filter ? 20000 : 3000) || !runtime->stats().total_spilled_bytes)
          throw std::runtime_error("type " + std::to_string(static_cast<int>(type)) + ", " + std::to_string(keys) + " keys" + (filter ? " and a condition: " : ": ") + std::to_string(got) + " rows, " + std::to_string(steps) + " steps");
      }
  CHECK(std::filesystem::remove(path));
}
}  // namespace

int main() {
  try {
    AKeyIsMarkedOnce();
    CountsNeedRoomToo();
    ArraysLeaveRoomForTheirGroups();
    WaitingRowsLeaveRoom();
    PrePartitionBatchKeepsItsFirstFrames();
    ASortGoesOnBesideAJoin(2000, 667, {740, 820, 1010}, {1, 2, 3});
    ASortGoesOnBesideAJoin(5000, 833, {1700}, {3});
    SeveralHeapsGoToDiskTogether();
    NothingIsHeld("SELECT k FROM t GROUP BY k", 256 << 10, 3000);
    NothingIsHeld("SELECT s, max(i), sum(k), count(*) FROM t GROUP BY s", 256 << 10, 3000);
    NothingIsHeld("SELECT k, count(DISTINCT i) FROM t GROUP BY k", 256 << 10, 3000);
    NothingIsHeld("SELECT count(DISTINCT i) FROM t", 128 << 10, 1);
    NothingIsHeld("SELECT i, s FROM t ORDER BY s, i", 256 << 10, 9000);
    NothingIsHeld("SELECT a.i, b.s FROM t a JOIN t b ON a.i = b.i", 1 << 20, 9000);
    NothingIsHeld("SELECT i, row_number() OVER (PARTITION BY k ORDER BY i) AS n FROM t", 512 << 10, 9000);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
