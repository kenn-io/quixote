// SPDX-License-Identifier: MIT
// A join on disk works on several of its partitions at once if they fit. Each test has the same rows as the join in memory. What can go wrong
// depends on who is first, so the steps run in an order that the test chooses.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <vector>

#include "check.h"
#include "chosen_order.h"
#include "join.h"
#include "query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr uint64_t kMemory = 1 << 20;  // So little that each partition has several blocks of rows on disk.
std::atomic<size_t> lanes;

// The context that makes the batch number `at` stands still with it until none of the others can go on.
struct Stands {
  static inline ChosenOrder* order = nullptr;
  static inline size_t at = SIZE_MAX, made = 0;
  static void Here() { if (made++ == at) order->RunOthers(); }
};
// The step number `at` that puts rows of a partition into memory finds none for them.
struct Fails {
  static inline size_t at = SIZE_MAX, asked = 0;
  static bool Now() { return asked++ == at; }
};

// As long as it lives, all joins of this thread go to disk, and work on several partitions.
struct OnDisk {
  OnDisk() {
    join_replay_steps = {.context_bytes = 1, .rows = 64, .always = true, .lanes = &lanes, .part_fails = Fails::Now, .batch_waits = Stands::Here};
    Stands::at = Fails::at = SIZE_MAX;
    lanes = 0;
  }
  ~OnDisk() { join_replay_steps = {}; }
};

struct Joins {
  explicit Joins(std::filesystem::path path) : dir(std::move(path)), source(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20) {
    // Each key has a few rows on both sides, and some have them on one side only. Some rows have no key.
    Table("a", "SELECT range AS i, CASE WHEN range % 37 > 0 THEN range * 7919 % 550 END AS k, 'left ' || range AS s FROM range(1200)");
    Table("b", "SELECT range AS n, CASE WHEN range % 41 > 0 THEN range * 104729 % 650 END AS k, 'right ' || range AS u FROM range(1000)");
    // So long that each partition comes in several blocks.
    Table("long", "SELECT i, k, repeat(s, 300) AS s FROM a");
    Table("one_key", "SELECT i, CAST(7 AS BIGINT) AS k, repeat(s, 2) AS s FROM long");  // All of these are in the same partition.
  }
  void Table(const std::string& name, const std::string& sql) {
    tables.emplace_back(name, source.Sql(sql).Collect());
    source.RegisterTable(name, tables.back().second);
  }
  std::pair<std::shared_ptr<Runtime>, ChosenOrder*> Start(size_t contexts) const { return ChosenOrder::Make({contexts, 2, 256 << 20, dir / "spill"}); }
  void AddTo(Session& session) const { for (const auto& [name, table] : tables) session.RegisterTable(name, table); }
  // All rows, sorted, since a join on disk has an order of its own.
  static std::vector<std::string> Sorted(std::vector<std::string> rows) { return std::ranges::sort(rows), rows; }
  std::vector<std::string> InMemory(const std::string& sql) {
    std::vector<std::string> rows;
    const auto table = source.Sql(sql).Collect();
    for (const auto& batch : table.batches()) for (uint64_t i = 0; i < batch.num_rows(); ++i) rows.push_back(ShowRow(batch, i));
    return Sorted(std::move(rows));
  }
  static std::vector<std::string> Take(ChosenOrder& order, ResultStream stream) {
    std::vector<std::string> rows;
    for (;;) {
      order.RunAll();
      CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
      const auto batch = stream.Next();
      if (!batch) break;
      for (uint64_t i = 0; i < batch->num_rows(); ++i) rows.push_back(ShowRow(*batch, i));
    }
    order.RunAll();
    return Sorted(std::move(rows));
  }
  const std::filesystem::path dir;
  Session source;
  std::vector<std::pair<std::string, quixote::Table>> tables;
};

const std::vector<std::string> kJoins{
    "SELECT a.i, a.s, b.n, b.u FROM a JOIN b ON a.k = b.k",
    "SELECT a.i, a.s, b.n FROM a JOIN b ON a.k = b.k AND a.i % 3 = b.n % 3",
    "SELECT a.i, a.s, b.n, b.u FROM a LEFT JOIN b ON a.k = b.k",
    "SELECT a.i, a.s, b.n FROM a LEFT JOIN b ON a.k = b.k AND a.i > b.n",
    "SELECT a.i, b.n, b.u FROM a RIGHT JOIN b ON a.k = b.k AND a.i > b.n",
    "SELECT a.i, a.s, b.n, b.u FROM a FULL JOIN b ON a.k = b.k AND a.i % 2 = b.n % 2",
    "SELECT i, s FROM a WHERE EXISTS (SELECT 1 FROM b WHERE a.k = b.k)",
    "SELECT i, s FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE a.k = b.k AND b.n > a.i)",
    "SELECT n, u FROM b WHERE EXISTS (SELECT 1 FROM a WHERE a.k = b.k AND a.i > 600)",
    "SELECT n, u FROM b WHERE NOT EXISTS (SELECT 1 FROM a WHERE a.k = b.k AND a.i > 600)",
    "SELECT s, count(*) AS c, sum(n) AS t FROM (SELECT a.s, b.n FROM a JOIN b ON a.k = b.k) AS j GROUP BY s",
    "SELECT count(*) AS c, sum(i) AS i, sum(n) AS n FROM (SELECT a.i, b.n FROM a LEFT JOIN b ON a.k = b.k) AS j",
    "SELECT j.i, j.n, c.n AS m FROM (SELECT a.i, a.k, b.n FROM a JOIN b ON a.k = b.k) AS j JOIN b AS c ON j.n = c.n"};

// A partition stays at work as long as somebody has a batch of it. If it ended before, the others could end the join while the last rows of a
// context still wait to go out, and these would be lost. Here each batch of the join waits for all others once.
void NoBatchIsLate(Joins& joins) {
  const OnDisk on_disk;
  for (const auto& sql : kJoins) {
    const auto want = joins.InMemory(sql);
    const auto [runtime, order] = joins.Start(4);
    Stands::order = order;
    Session session(runtime, kMemory);
    joins.AddTo(session);
    Stands::at = SIZE_MAX, Stands::made = 0;
    CHECK(Joins::Take(*order, session.Sql(sql).Stream()) == want);
    // Those at the end matter most.
    const auto made = Stands::made;
    if (made < 16) throw std::runtime_error(std::to_string(made) + " batches: " + sql);
    for (size_t i = 0; i < made; i += i + 10 < made ? made / 5 + 1 : 1) {
      order->Seed(i);
      Stands::at = i, Stands::made = 0;
      if (Joins::Take(*order, session.Sql(sql).Stream()) != want) throw std::runtime_error("batch " + std::to_string(i) + " of " + std::to_string(made) + ": " + sql);
    }
    Stands::at = SIZE_MAX;
  }
  CHECK(lanes >= 3);
}

const std::vector<std::string> kLongJoins{"SELECT l.i, l.s, b.n FROM long AS l JOIN b ON l.k = b.k AND b.n % 5 = 0", "SELECT l.i, l.s, b.n FROM long AS l LEFT JOIN b ON l.k = b.k AND b.n % 5 = 0",
                                          "SELECT sum(l.i + b.n) AS t, max(l.s) AS s FROM long AS l JOIN b ON l.k = b.k"};

// Whoever calls the join takes rows only when all threads sleep. Then one more wake must find nothing to do.
void NobodySleepsBesideWork(Joins& joins) {
  const OnDisk on_disk;
  auto all = kJoins;
  all.insert(all.end(), kLongJoins.begin(), kLongJoins.end());
  for (const auto& sql : all) {
    const auto rows = joins.InMemory(sql).size();
    for (const size_t contexts : {3, 7, 16}) {
      const auto [runtime, order] = joins.Start(contexts);
      const uint64_t memory = contexts << 21;
      Session session(runtime, memory);
      joins.AddTo(session);
      for (uint64_t seed = 0; seed < 2; ++seed) {
        order->Seed(seed);
        try { CHECK(order->RunForASlowCaller(session, session.Sql(sql), memory) == rows); }
        catch (const std::exception& error) { throw std::runtime_error(sql + ", " + std::to_string(contexts) + " contexts, seed " + std::to_string(seed) + ": " + error.what()); }
      }
    }
  }
}

// Each context that has a batch stands still with it until none of the others can go on, and all of these do the same. So in the end as many
// stand there as the join can keep busy at once, if it wakes somebody for everything that there is to do.
void AllContextsFindWork(Joins& joins) {
  const OnDisk on_disk;
  static size_t standing, most;
  static ChosenOrder* order;
  join_replay_steps.batch_waits = [] {
    most = std::max(most, ++standing);
    order->RunOthers();
    --standing;
  };
  for (const std::string& sql : {kLongJoins[2], kJoins[11], std::string("SELECT sum(o.i + b.n) AS t, max(o.s) AS s FROM one_key AS o JOIN b ON o.k = b.k")}) {
    const auto want = joins.InMemory(sql);
    constexpr size_t kContexts = 8;
    const auto [runtime, chosen] = joins.Start(kContexts);
    order = chosen;
    Session session(runtime, kContexts << 21);
    joins.AddTo(session);
    for (uint64_t seed = 0; seed < 4; ++seed) {
      order->Seed(seed);
      standing = most = 0;
      CHECK(Joins::Take(*order, session.Sql(sql).Stream()) == want);
      if (most != kContexts) throw std::runtime_error("seed " + std::to_string(seed) + ": only " + std::to_string(most) + " at once: " + sql);
    }
  }
}

// If there is no memory for a partition after all, it goes back, and the join goes on with one partition after the other. No row may be lost
// then or come twice, and the query does not fail. That can happen when rows come from the disk, and when several contexts make the index.
void APartitionGoesBack(Joins& joins) {
  const OnDisk on_disk;
  for (size_t q = 0; q < kJoins.size(); q += 2) {
    const auto& sql = kJoins[q];
    const auto want = joins.InMemory(sql);
    const auto [runtime, order] = joins.Start(5);
    Session session(runtime, kMemory);
    joins.AddTo(session);
    Fails::at = SIZE_MAX, Fails::asked = 0;
    CHECK(Joins::Take(*order, session.Sql(sql).Stream()) == want);
    const auto asked = Fails::asked;
    CHECK(asked >= 16);
    for (size_t i = 0; i < asked; i += 1 + asked / 7) {
      order->Seed(i);
      Fails::at = i, Fails::asked = 0;
      if (Joins::Take(*order, session.Sql(sql).Stream()) != want) throw std::runtime_error("step " + std::to_string(i) + " of " + std::to_string(asked) + ": " + sql);
    }
    Fails::at = SIZE_MAX;
  }
}

// If there is no memory for a batch, partitions that nobody has begun to probe go back, and their memory is there for it. Only if there is none
// of these, the query fails, as it does with one partition after the other.
void OthersMakeRoomForABatch(Joins& joins) {
  const OnDisk on_disk;
  join_replay_steps.batch_fails = Fails::Now;
  join_replay_steps.part_fails = nullptr;
  size_t worked = 0;
  for (size_t q = 1; q < kJoins.size(); q += 2) {
    const auto& sql = kJoins[q];
    const auto want = joins.InMemory(sql);
    const auto [runtime, order] = joins.Start(5);
    Session session(runtime, kMemory);
    joins.AddTo(session);
    for (size_t i = 0; i < 5; ++i) {
      order->Seed(i);
      Fails::at = i, Fails::asked = 0;
      try {
        if (Joins::Take(*order, session.Sql(sql).Stream()) != want) throw std::runtime_error("batch " + std::to_string(i) + ": " + sql);
        ++worked;
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
        order->RunAll();
      }
    }
    Fails::at = SIZE_MAX;
  }
  std::cout << "  " << worked << " worked" << std::endl;
  CHECK(worked);
}

// Only large partitions have an index that several contexts make. Here one task of it finds no memory.
void AnIndexOfSeveralTasksGoesBack(const std::filesystem::path& dir) {
  const OnDisk on_disk;
  Session source(MakeTestRuntime({1, 1, 1 << 30}), 512 << 20);
  const auto left = source.Sql("SELECT range * 389 AS k, range AS i FROM range(5000)").Collect(), right = source.Sql("SELECT range AS k, range AS n FROM range(700000)").Collect();
  const auto [runtime, order] = ChosenOrder::Make({4, 2, 1 << 30, dir / "spill"});
  Session session(runtime, 256 << 20);
  // Not in SQL, which would make the index of the smaller side.
  session.RegisterQuery("j", session.FromTable(left).Join(session.FromTable(right), {"k"}, {"k"}));
  size_t asked = 0;
  for (const auto at : {SIZE_MAX, size_t{8}, size_t{19}, size_t{30}, size_t{41}, size_t{52}, size_t{63}}) {
    order->Seed(at);
    Fails::at = at, Fails::asked = 0;
    const auto rows = Joins::Take(*order, session.Sql("SELECT count(*) AS c, sum(n - i) AS s FROM j").Stream());
    if (at == SIZE_MAX) asked = Fails::asked;
    CHECK(rows.size() == 1 && rows.front() == "1800 | 628210800");
  }
  std::cout << "  " << asked << " steps" << std::endl;
  CHECK(asked >= 64);  // Two to read each partition, and two for its index.
}

// A sum keeps no rows, so the join can have half of the memory. A sort above it needs the memory for itself. If the join took as much then,
// the sort would write many small runs, and a query that has just enough memory would fail when it merges them.
void OtherStepsKeepTheirMemory(const std::filesystem::path& dir) {
  const OnDisk on_disk;
  Session source(MakeTestRuntime({1, 1, 1 << 30}), 512 << 20);
  const auto left = source.Sql("SELECT range * 7919 % 60000 AS k, range AS i FROM range(60000)").Collect(), right = source.Sql("SELECT range * 104729 % 60000 AS k, range AS n FROM range(60000)").Collect();
  const auto [runtime, order] = ChosenOrder::Make({8, 2, 1 << 30, dir / "spill"});
  Session session(runtime, 8 << 20);
  session.RegisterTable("a", left);
  session.RegisterTable("b", right);
  const auto most = [&](const std::string& sql) {
    lanes = 0;
    order->Seed(1);
    Joins::Take(*order, session.Sql(sql).Stream());
    return lanes.load();
  };
  // Each partition takes about 270 KiB.
  const auto sum = most("SELECT count(*) AS c, sum(a.i) AS s, sum(b.n) AS t FROM a JOIN b ON a.k = b.k"), sort = most("SELECT a.i, b.n FROM a JOIN b ON a.k = b.k ORDER BY b.n");
  std::cout << "  " << sum << " partitions at once below a sum, " << sort << " below a sort" << std::endl;
  CHECK(sum >= 6 && sort && sort <= 3);
}

// The caller can cancel at any time. Then the query ends, and nothing stays: no memory and no file.
void CanceledInTheMiddle(Joins& joins) {
  const OnDisk on_disk;
  for (const auto& sql : {kJoins[0], kJoins[5], kJoins[10]}) {
    const auto [runtime, order] = joins.Start(6);
    Session session(runtime, kMemory);
    joins.AddTo(session);
    const auto before = runtime->stats();
    size_t canceled = 0;
    for (size_t steps = 5;; steps += 1 + steps / 6) {
      order->Seed(steps);
      auto stream = session.Sql(sql).Stream();
      const auto cancel = QueryAccess::CancelHandle(stream);
      bool ended = false;
      for (size_t left = steps; left && !ended;) {
        const auto ran = order->RunSteps(left);
        left -= ran;
        if (left && ran) continue;
        if (left) ended = !stream.WaitFor(std::chrono::milliseconds(0)) || !stream.Next();
      }
      if (ended) break;
      cancel();
      order->RunAll();
      ++canceled;
    }
    CHECK(canceled > 10);
    const auto after = runtime->stats();
    CHECK(after.working_live_bytes == before.working_live_bytes && after.active_reserved_bytes == before.active_reserved_bytes && after.spilled_bytes == 0);
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-join-partitions");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::error_code ignored; std::filesystem::remove_all(path, ignored); } } cleanup{dir};
  std::filesystem::create_directory(dir / "spill");
  Joins joins(dir);
  RUN(NoBatchIsLate(joins));
  RUN(NobodySleepsBesideWork(joins));
  RUN(AllContextsFindWork(joins));
  RUN(APartitionGoesBack(joins));
  RUN(OthersMakeRoomForABatch(joins));
  RUN(AnIndexOfSeveralTasksGoesBack(dir));
  RUN(OtherStepsKeepTheirMemory(dir));
  RUN(CanceledInTheMiddle(joins));
}
