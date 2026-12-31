// SPDX-License-Identifier: MIT
// A query whose limit nobody has set gets more than a quarter of the memory before it goes to disk or fails, if it is alone and the
// machine has it. No other query may wait for ever, fail or get less because of that, and a limit that is set stays what it is.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "host_defaults.h"
#include "query.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-query-alone");
};

// What the system says in these tests about the memory that is left.
struct Machine {
  static constexpr uint64_t kNoAnswer = UINT64_MAX;
  explicit Machine(uint64_t bytes = uint64_t{1} << 40) {
    left = bytes;
    AvailableMemoryForTests() = [] () noexcept -> std::optional<uint64_t> {
      ++asked;
      const auto bytes = left.load();
      return bytes == kNoAnswer ? std::nullopt : std::optional(bytes);
    };
  }
  ~Machine() { AvailableMemoryForTests() = nullptr; }
  static inline std::atomic<uint64_t> left{0};
  static inline std::atomic<int> asked{0};
};

constexpr uint64_t kMiB = 1 << 20;
// What a query gets at most of the memory of its runtime.
constexpr uint64_t Most(uint64_t limit) { return limit / 16 * kMostSixteenths; }
const std::string kGroups = "SELECT u, count(*) AS n, sum(v) AS s FROM t GROUP BY u";
struct Rows {
  Rows(size_t threads, uint64_t limit, bool disk = true, size_t rows = 200'000)
      : runtime(MakeTestRuntime({threads, 2, limit, disk ? directory.path : std::filesystem::path()})), usual(runtime, limit / 4), set(runtime, limit / 4) {
    RuntimeAccess::LetQueriesGrow(usual);
    Session maker(MakeTestRuntime({4, 1, uint64_t{2} << 30}), uint64_t{1} << 30);
    const auto table = maker.Sql("SELECT range AS v, range * 7046029 % 1000000007 AS u, 'text ' || (range * 7919 % " + std::to_string(rows) + ") AS t FROM range(" + std::to_string(rows) + ")").Collect();
    for (auto* session : {&usual, &set}) session->RegisterTable("t", table);
  }
  struct Ran {
    std::optional<RowSums> sums;  // Nothing if there was not enough memory.
    uint64_t written = 0, reserved = 0;
  };
  Ran Run(const Session& session, const std::string& sql, std::optional<uint64_t> limit = {}) const {
    Ran out;
    try {
      const auto table = session.Sql(sql).Collect({.memory_limit = limit, .profile = true});
      out.sums.emplace();
      for (const auto& batch : table.batches()) out.sums->Add(batch);
      out.written = table.profile()->total_spilled_bytes;
      out.reserved = table.profile()->peak_reserved_bytes;
    } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
    CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
    return out;
  }
  const Directory directory;
  const std::shared_ptr<Runtime> runtime;
  Session usual, set;  // The second one has the same limit, but somebody has asked for it.
};

// Each kind goes to disk with a quarter of so many MiB, and stays in memory with half. Without a directory it fails with a quarter
// of `alone`, and half is enough. So it does not matter here whether a query can get half or more.
struct Kind { std::string name, sql; uint64_t disk, alone; };
const std::vector<Kind> kKinds{{"groups", kGroups, 64, 64},
                               {"groups of a text", "SELECT t, count(*) AS n, sum(v) AS s FROM t GROUP BY t", 192, 96},
                               {"sort", "SELECT u, v, t FROM t ORDER BY u", 80, 32},
                               {"join", "SELECT a.v, b.v AS w, b.t FROM t AS a JOIN t AS b ON a.u = b.u", 64, 40},
                               {"window", "SELECT v, row_number() OVER (PARTITION BY v % 1000 ORDER BY u) AS r, t FROM t", 80, 32}};

void ItGetsMoreBeforeItGoesToDisk() {
  const Machine machine;
  for (const auto& kind : kKinds) {
    const auto fail = [&](const std::string& what) { throw std::runtime_error(kind.name + ": " + what); };
    const auto limit = kind.disk * kMiB;
    const Rows rows(4, limit);
    const auto before = Machine::asked.load();
    const auto set = rows.Run(rows.set, kind.sql), called = rows.Run(rows.usual, kind.sql, limit / 4);
    // A limit that somebody has set stays exact, for the session and for one call.
    if (!set.sums || !set.written || set.reserved != limit / 4 || !called.written || called.reserved != limit / 4) fail("a set limit");
    if (Machine::asked != before) fail("a set limit asks the system");
    const auto usual = rows.Run(rows.usual, kind.sql);
    if (!usual.sums || !usual.sums->SameRows(*set.sums)) fail("other rows");
    if (usual.written || usual.reserved <= limit / 4 || usual.reserved > Most(limit)) fail(std::to_string(usual.written) + " bytes on disk with a limit of " + std::to_string(usual.reserved));
  }
}

void ItGetsMoreBeforeItFails() {
  const Machine machine;
  for (const auto& kind : kKinds) {
    const Rows rows(4, kind.alone * kMiB, false);
    if (rows.Run(rows.set, kind.sql).sums) throw std::runtime_error(kind.name + ": a quarter is enough");
    const auto usual = rows.Run(rows.usual, kind.sql);
    if (!usual.sums || usual.reserved > Most(kind.alone * kMiB)) throw std::runtime_error(kind.name + ": more is not enough");
  }
}

// The same query, and what it reserves at most when it runs like that.
void WhoGetsNoMore() {
  const auto reserved = [](const Rows& rows, const Session& session, const std::string& sql) { return rows.Run(session, sql).reserved; };
  const uint64_t limit = 64 * kMiB, quarter = limit / 4;
  {
    // The machine has too little left, or does not say. It has to have four steps of 4 MiB, and what is reserved and not used.
    const Machine machine(15 * kMiB);
    const Rows rows(4, limit);
    CHECK(reserved(rows, rows.usual, kGroups) == quarter && Machine::asked > 0);
    Machine::left = Machine::kNoAnswer;
    CHECK(reserved(rows, rows.usual, kGroups) == quarter);
    Machine::left = 40 * kMiB;
    CHECK(reserved(rows, rows.usual, kGroups) > quarter);
  }
  const Machine machine;
  const Rows rows(4, limit);
  // Whoever takes the rows of a stream may never take the last one.
  auto stream = rows.usual.Sql(kGroups).Stream({.profile = true});
  while (stream.Next()) {}
  CHECK(stream.profile()->peak_reserved_bytes == quarter && stream.profile()->total_spilled_bytes > 0);
  // A source of the application can run a query itself.
  Session session(rows.runtime, quarter);
  RuntimeAccess::LetQueriesGrow(session);
  session.RegisterQuery("t", session.FromSource(std::make_shared<BatchesSource>(rows.usual.Sql("SELECT v, u FROM t").Collect())));
  CHECK(reserved(rows, session, kGroups) == quarter);
  // Results that the application keeps take a third of the memory, so there is less for a query that grows.
  std::optional<Table> kept = rows.set.Sql("SELECT v, u FROM t").Collect();
  const auto held = rows.runtime->stats().held_bytes;
  CHECK(held > 0 && rows.usual.Sql(kGroups).Collect({.profile = true}).profile()->peak_reserved_bytes <= limit - limit / 4 - held);
}

RowSums Sums(const Table& table) {
  RowSums sums;
  for (const auto& batch : table.batches()) sums.Add(batch);
  return sums;
}

// After any number of steps of a large query, three others arrive. The next one always begins at once, as if the first had not
// grown, and has its quarter. The others do if there is one for them, or wait for one of these to end. All end, with the same rows.
void OthersComeAtAnyTime() {
  const Machine machine;
  constexpr uint64_t limit = 32 * kMiB, quarter = limit / 4;
  const Rows rows(1, limit, true, 100'000);
  const auto table = rows.set.Sql("SELECT v, u FROM t").Collect();
  const std::string small = "SELECT v % 10 AS k, count(*) AS n FROM t GROUP BY v % 10";
  const RowSums large_rows = *rows.Run(rows.set, kGroups).sums, small_rows = *rows.Run(rows.set, small).sums;
  const Directory directory;
  size_t grown = 0, not_yet = 0;
  bool ended = false;
  for (size_t steps = 0; !ended; steps += 5) {
    const auto [runtime, order] = ChosenOrder::Make({3, 1, limit, directory.path});
    order->Seed(steps);
    {
      Session session(runtime, quarter);
      RuntimeAccess::LetQueriesGrow(session);
      session.RegisterTable("t", table);
      std::vector<Collection> queries;
      // If a check fails, nobody else would run what is left of them.
      struct Drain {
        std::vector<Collection>& queries;
        ChosenOrder& order;
        ~Drain() {
          for (auto& query : queries) query.Cancel();
          order.RunAll();
        }
      } drain{queries, *order};
      queries.push_back(QueryAccess::StartCollect(session.Sql(kGroups)));
      ended = order->RunSteps(steps) < steps;
      const auto first = runtime->stats().active_reserved_bytes;
      for (const auto& sql : {kGroups, small, small}) queries.push_back(QueryAccess::StartCollect(session.Sql(sql)));
      const auto all = runtime->stats().active_reserved_bytes;
      if (!ended) {
        // Nobody has less than a quarter, and together they have no more than there is.
        if (first < quarter || first > Most(limit) || all != first + std::min<uint64_t>(3, (limit - first) / quarter) * quarter || all < first + quarter)
          throw std::runtime_error("after " + std::to_string(steps) + " steps one query has " + std::to_string(first / kMiB) + " MiB, and with the others it is " + std::to_string(all / kMiB));
        ++(first > quarter ? grown : not_yet);
      }
      // A query has its memory until somebody takes its result, as a thread does that waits in Collect().
      std::vector<bool> taken(queries.size());
      for (bool more = true; std::exchange(more, false);) {
        order->RunAll();
        for (size_t i = 0; i < queries.size(); ++i) {
          if (taken[i] || !queries[i].WaitFor(std::chrono::milliseconds(0))) continue;
          CHECK(Sums(queries[i].Finish()).SameRows(i < 2 ? large_rows : small_rows));
          taken[i] = more = true;
        }
      }
      if (!std::ranges::all_of(taken, std::identity())) throw std::runtime_error("a query waits for ever, after " + std::to_string(steps) + " steps of the first");
    }
    CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().spilled_bytes == 0);
  }
  if (grown < 5 || not_yet < 5) throw std::runtime_error(std::to_string(grown) + " times after it had grown, and " + std::to_string(not_yet) + " before");
}

// Four processes on one machine, each with a quarter of it. They do not know of each other, and ask at the same moment. What they
// take shows only when they use it.
void FourProcessesDoNotTakeTooMuch() {
  // All of them have 80 % of the machine as their limit, as by default.
  constexpr uint64_t memory = 160 * kMiB, limit = memory / 10 * 8, quarter = limit / 4;
  Machine machine;
  std::vector<std::shared_ptr<MemoryLedger>> ledgers;
  std::vector<std::shared_ptr<QueryBudget>> budgets;
  for (int i = 0; i < 4; ++i) {
    ledgers.push_back(std::make_shared<MemoryLedger>());
    ledgers.back()->memory_limit = limit;
    budgets.push_back(std::make_shared<QueryBudget>(ledgers.back(), quarter, std::nullopt, nullptr, Most(limit)));
  }
  std::vector<std::vector<MutableBuffer>> used(4);
  const auto in_use = [&] { uint64_t all = 0; for (const auto& ledger : ledgers) all += ledger->Working(); return all; };
  // In turns: all look at the machine and see the same, then each takes what it has got.
  for (int round = 0; round < 64; ++round) {
    Machine::left = memory - std::min(memory, in_use());
    std::vector<uint64_t> room;
    for (const auto& budget : budgets) {
      auto& state = *budget->state();
      (void)state.StaysShort([&] { return state.Room() < kMiB; });
      room.push_back(state.Room());
    }
    for (size_t i = 0; i < 4; ++i) if (room[i] >= kMiB) used[i].push_back(MutableBuffer::Allocate(budgets[i], kMiB));
    if (in_use() > memory) throw std::runtime_error("together they use " + std::to_string(in_use() / kMiB) + " of " + std::to_string(memory / kMiB) + " MiB");
  }
  // Each has its quarter in any case, and together they have used what was left for them.
  for (const auto& budget : budgets) CHECK(budget->state()->limit >= quarter && budget->state()->limit <= Most(limit));
  CHECK(in_use() >= limit);
}
}  // namespace

int main() {
  try {
    RUN(ItGetsMoreBeforeItGoesToDisk());
    RUN(ItGetsMoreBeforeItFails());
    RUN(WhoGetsNoMore());
    RUN(OthersComeAtAnyTime());
    RUN(FourProcessesDoNotTakeTooMuch());
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
