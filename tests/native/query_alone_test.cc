// SPDX-License-Identifier: MIT
// A query whose limit nobody has set gets more than a quarter of the memory before it goes to disk or fails, if it is alone and the
// machine has it. No other query may wait for ever, fail or get less because of that, and a limit that is set stays what it is.
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <iostream>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "grouping.h"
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
  // How much memory a query needs depends on which thread gets which rows. `in_order` makes that the same each time.
  Rows(size_t threads, uint64_t limit, bool disk = true, size_t rows = 200'000, bool in_order = false)
      : runtime(Make({threads, 2, limit, disk ? directory.path : std::filesystem::path()}, in_order)), usual(runtime, limit / 4), set(runtime, limit / 4) {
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
      auto query = QueryAccess::StartCollect(session.Sql(sql), {.memory_limit = limit, .profile = true});
      if (order) order->RunAll();
      const auto table = query.Finish();
      out.sums.emplace();
      for (const auto& batch : table.batches()) out.sums->Add(batch);
      out.written = table.profile()->total_spilled_bytes;
      out.reserved = table.profile()->peak_reserved_bytes;
    } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
    if (order) order->RunAll();
    CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
    return out;
  }
  std::shared_ptr<Runtime> Make(RuntimeOptions options, bool in_order) {
    options.kept_memory_limit = 0;  // Kept memory asks the system too, and here only the queries count.
    if (!in_order) return MakeTestRuntime(options);
    const auto [made, by] = ChosenOrder::Make(options);
    order = by;
    order->Seed(1);
    return made;
  }
  ChosenOrder* order = nullptr;
  const Directory directory;
  const std::shared_ptr<Runtime> runtime;
  Session usual, set;  // The second one has the same limit, but somebody has asked for it.
};

// Each kind goes to disk with a quarter of so many MiB, and stays in memory with half. Without a directory it fails with a quarter
// of `alone`, and half is enough. A fifth more or less changes neither.
struct Kind { std::string name, sql; uint64_t disk, alone; };
const std::vector<Kind> kKinds{{"groups", kGroups, 58, 50},
                               {"groups of a text", "SELECT t, min(t) AS n, sum(v) AS s FROM t GROUP BY t", 360, 104},
                               {"sort", "SELECT u, v, t FROM t ORDER BY u", 80, 28},
                               {"join", "SELECT a.v, b.v AS w, b.t FROM t AS a JOIN t AS b ON a.u = b.u", 60, 38},
                               {"window", "SELECT v, row_number() OVER (PARTITION BY v % 1000 ORDER BY u) AS r, t FROM t", 76, 30}};

void ItGetsMoreBeforeItGoesToDisk() {
  const Machine machine;
  for (const auto& kind : kKinds) {
    const auto fail = [&](const std::string& what) { throw std::runtime_error(kind.name + ": " + what); };
    const auto limit = kind.disk * kMiB;
    const Rows rows(4, limit, true, 200'000, true);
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
    const Rows rows(4, kind.alone * kMiB, false, 200'000, true);
    if (rows.Run(rows.set, kind.sql).sums) throw std::runtime_error(kind.name + ": a quarter is enough");
    const auto usual = rows.Run(rows.usual, kind.sql);
    if (!usual.sums || usual.reserved > Most(kind.alone * kMiB)) throw std::runtime_error(kind.name + ": more is not enough");
  }
}

// Its reader may never take the last rows. So it gets a step less, and a second and a third one still find their quarters, also if the
// first one goes on using all that it has got.
void AStreamGetsMoreToo() {
  const Machine machine;
  const uint64_t limit = 64 * kMiB, quarter = limit / 4, most = Most(limit) - limit / 16;
  const Rows rows(4, limit);
  const auto all = rows.Run(rows.set, kGroups);
  CHECK(all.sums);
  const auto open = [&](const Session& session) { return session.Sql(kGroups).Stream({.profile = true}); };
  {
    // With the rows above, a quarter is enough if one thread gets nearly all of them. With twice as many it never is.
    const Rows more(4, limit, true, 400'000);
    auto set = open(more.set);
    while (set.Next()) {}
    CHECK(set.profile()->peak_reserved_bytes == quarter && set.profile()->total_spilled_bytes > 0);
  }
  std::vector<ResultStream> streams;
  std::vector<RowSums> sums(3);
  const auto read = [&](size_t i) {
    const auto batch = streams[i].Next();
    if (batch) sums[i].Add(*batch);
    return batch.has_value();
  };
  for (size_t i = 0; i < 3; ++i) {
    streams.push_back(open(rows.usual));
    CHECK(read(i));
  }
  // One thread has them open and can still run a query beside them.
  CHECK(rows.set.Sql("SELECT 1 AS one").Collect().num_rows() == 1);
  for (bool any = true; any;) {
    any = false;
    for (size_t i = 0; i < 3; ++i) any |= read(i);
  }
  for (const auto& one : sums) CHECK(one.SameRows(*all.sums));
  const auto first = *streams[0].profile();
  CHECK(first.peak_reserved_bytes > quarter && first.peak_reserved_bytes <= most && !first.total_spilled_bytes);
  CHECK(rows.runtime->stats().peak_reserved_bytes <= limit && rows.runtime->stats().active_reserved_bytes == 0);
}

// Each of them is read by a thread of its own, which can come back for the rest at any time. So nobody gives anything back, and what
// the first ones have got they keep. A third one has to find its quarter, also if the program keeps some results.
void ThreeStreamsFitHoweverTheyGrow() {
  const Machine machine;
  const Rows rows(4, 64 * kMiB, true, 400'000);
  const auto expected = *rows.Run(rows.set, kGroups).sums;
  std::optional<Table> kept;
  std::atomic<int> opened{0}, wrong{0};
  std::atomic<bool> all_open{false};
  std::vector<std::thread> readers;
  for (int i = 0; i < 3; ++i) {
    if (i == 2) kept = rows.set.Sql("SELECT v + 1 AS a FROM t").Collect();
    readers.emplace_back([&] {
      auto stream = rows.usual.Sql(kGroups).Stream();
      const bool has_rows = stream.WaitFor(std::chrono::seconds(10));
      ++opened;
      while (!all_open) std::this_thread::yield();
      RowSums sums;
      while (const auto batch = has_rows ? stream.Next() : std::nullopt) sums.Add(*batch);
      wrong += !sums.SameRows(expected);
    });
    while (opened <= i) std::this_thread::yield();
  }
  const auto held = rows.runtime->stats().held_bytes;
  all_open = true;
  for (auto& reader : readers) reader.join();
  CHECK(wrong == 0 && held > 2 * kMiB && held < 4 * kMiB);
}

// A stream that nobody reads has lent its memory to a query that has ended since. It will want all of it back, so another stream
// must not take it for good.
void AStreamLeavesWhatOthersHaveLent() {
  const Machine machine;
  const uint64_t limit = 64 * kMiB, large = 40 * kMiB;
  const Rows rows(4, limit, true, 400'000);
  const auto expected = *rows.Run(rows.set, kGroups).sums;
  auto lender = rows.set.Sql("SELECT range AS x FROM range(3000000)").Stream({.memory_limit = large});
  uint64_t read = lender.Next()->num_rows();
  // With a profile it does not begin with a small part, so it waits until the stream gives its memory back.
  CHECK(rows.set.Sql("SELECT 1 AS one").Collect({.memory_limit = large, .profile = true}).num_rows() == 1);
  CHECK(rows.runtime->stats().active_reserved_bytes < limit - large);
  auto stream = rows.usual.Sql(kGroups).Stream({.profile = true});
  RowSums sums;
  sums.Add(*stream.Next());
  while (const auto batch = lender.Next()) read += batch->num_rows();
  CHECK(read == 3'000'000);
  while (const auto batch = stream.Next()) sums.Add(*batch);
  CHECK(sums.SameRows(expected) && stream.profile()->peak_reserved_bytes <= limit - large);
}

// The same query, and what it reserves at most when it runs like that.
void WhoGetsNoMore() {
  const auto reserved = [](const Rows& rows, const Session& session, const std::string& sql) { return rows.Run(session, sql).reserved; };
  const uint64_t limit = 64 * kMiB, quarter = limit / 4;
  {
    // The machine has too little left, or does not say. It has to have a step of 4 MiB, what is reserved and not used, and a
    // quarter for each of three others.
    const Machine machine(51 * kMiB);
    const Rows rows(4, limit);
    CHECK(reserved(rows, rows.usual, kGroups) == quarter && Machine::asked > 0);
    Machine::left = Machine::kNoAnswer;
    CHECK(reserved(rows, rows.usual, kGroups) == quarter);
    Machine::left = 76 * kMiB;
    CHECK(reserved(rows, rows.usual, kGroups) > quarter);
  }
  const Machine machine;
  const Rows rows(4, limit);
  // A source of the application can run a query itself.
  Session session(rows.runtime, quarter);
  RuntimeAccess::LetQueriesGrow(session);
  session.RegisterQuery("t", session.FromSource(std::make_shared<BatchesSource>(rows.usual.Sql("SELECT v, u FROM t").Collect())));
  CHECK(reserved(rows, session, kGroups) == quarter);
  // A polling source can also wait on or run another query, so it must not grow past its limit.
  struct PollBatchesSource final : PollBatchSource {
    std::vector<Batch> batches;
    std::size_t next = 0;
    Schema schema_;
    explicit PollBatchesSource(Table table)
        : batches(table.batches().begin(), table.batches().end()), schema_(table.schema()) {}
    const Schema& schema() const override { return schema_; }
    BatchPoll PollNext(SourceWake) override {
      if (next >= batches.size()) return BatchEnd{};
      return batches[next++];
    }
    void RequestCancel() noexcept override {}
  };
  Session poll_session(rows.runtime, quarter);
  RuntimeAccess::LetQueriesGrow(poll_session);
  poll_session.RegisterQuery("t", poll_session.FromSource(std::make_shared<PollBatchesSource>(rows.usual.Sql("SELECT v, u FROM t").Collect())));
  CHECK(reserved(rows, poll_session, kGroups) == quarter);
  // Results that the application keeps take 24.4 of the 64 MiB. A quarter stays free for the next query, so there is room for a
  // single step of 4 MiB.
  std::string columns = "v + 1 AS c0";
  for (int i = 1; i < 16; ++i) columns += ", v + " + std::to_string(i + 1) + " AS c" + std::to_string(i);
  std::optional<Table> kept = rows.set.Sql("SELECT " + columns + " FROM t").Collect({.memory_limit = 48 * kMiB});
  const auto held = rows.runtime->stats().held_bytes;
  CHECK(held > 24 * kMiB && held < 28 * kMiB);
  const auto with_results = [&] { return rows.usual.Sql(kGroups).Collect({.profile = true}).profile()->peak_reserved_bytes; };
  CHECK(with_results() == quarter + limit / 16);
  kept.reset();
  CHECK(with_results() > quarter + limit / 16);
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
  constexpr uint64_t limit = 16 * kMiB, quarter = limit / 4;
  const Rows rows(1, limit, true, 50'000);
  const auto table = rows.set.Sql("SELECT v, u FROM t").Collect();
  const std::string small = "SELECT v % 10 AS k, count(*) AS n FROM t GROUP BY v % 10";
  const RowSums large_rows = *rows.Run(rows.set, kGroups).sums, small_rows = *rows.Run(rows.set, small).sums;
  const Directory directory;
  size_t grown = 0, not_yet = 0;
  bool ended = false;
  for (size_t steps = 0; !ended; steps += steps < 40 ? 8 : 24) {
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
        // Each has a quarter if there is one for it, and together they have no more than there is. One that waits for its quarter can
        // begin with a small part.
        const auto others = std::min<uint64_t>(3, (limit - first) / quarter), with = first + others * quarter;
        const auto small = others < 3 && with < limit ? RuntimeAccess::SmallPart(RuntimeAccess::Bind(session)) : 0;
        if (first < quarter || first > Most(limit) || !others || all != with + small)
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
  if (grown < 3 || not_yet < 3) throw std::runtime_error(std::to_string(grown) + " times after it had grown, and " + std::to_string(not_yet) + " before");
}

// Four processes on one machine that do not know of each other, with 80 % of it as the limit of each, as by default. What they take
// shows only when they use it. In any order, and also if some come late, they never use more than there is.
struct Processes {
  static constexpr uint64_t kMemory = 160 * kMiB, kLimit = kMemory / 10 * 8, kQuarter = kLimit / 4;
  explicit Processes(size_t count) : used(count) {
    for (size_t i = 0; i < count; ++i) {
      const auto ledger = std::make_shared<MemoryLedger>();
      ledger->memory_limit = kLimit;
      budgets.push_back(std::make_shared<QueryBudget>(ledger, kQuarter, std::nullopt, nullptr, Most(kLimit)));
    }
  }
  uint64_t InUse() const {
    uint64_t all = 0;
    for (const auto& budget : budgets) all += budget->state()->Used();
    return all;
  }
  uint64_t Limit(size_t i) const { return budgets[i]->state()->limit; }
  // What all see that look now.
  void Look() const { Machine::left = kMemory - std::min(kMemory, InUse()); }
  // Process `i` wants to use a MiB more, and looks.
  bool Asks(size_t i) const {
    auto& state = *budgets[i]->state();
    return !state.StaysShort([&] { return state.Room() < kMiB; });
  }
  void Takes(size_t i) {
    used[i].push_back(MutableBuffer::Allocate(budgets[i], kMiB));
    if (InUse() > kMemory) throw std::runtime_error("together they use " + std::to_string(InUse() / kMiB) + " of " + std::to_string(kMemory / kMiB) + " MiB");
  }
  std::vector<std::shared_ptr<QueryBudget>> budgets;
  std::vector<std::vector<MutableBuffer>> used;
};
void FourProcessesDoNotTakeTooMuch() {
  const Machine machine;
  {
    // One that is alone gets half. But not while another query tries with a small part of its memory, since that one waits for the rest.
    Processes one(1);
    auto& trying = one.budgets[0]->state()->ledger->trying;
    trying = 1;
    const auto grow = [&] {
      // After a refusal it asks again only now and then.
      for (int i = 0; i < 1000; ++i, one.Look()) if (one.Asks(0)) one.Takes(0);
    };
    one.Look();
    grow();
    CHECK(one.Limit(0) == Processes::kQuarter);
    trying = 0;
    grow();
    CHECK(one.Limit(0) == Most(Processes::kLimit) && one.InUse() == one.Limit(0));
  }
  {
    // All at the same time: they see the same, and then each takes what it has got.
    Processes all(4);
    for (int round = 0; round < 64; ++round) {
      all.Look();
      std::vector<size_t> takes;
      for (size_t i = 0; i < 4; ++i) if (all.Asks(i)) takes.push_back(i);
      for (const auto i : takes) all.Takes(i);
    }
    CHECK(all.InUse() == 4 * Processes::kQuarter);
  }
  std::mt19937 random(7);
  size_t grown = 0;
  for (int round = 0; round < 50; ++round) {
    Processes all(4);
    // Each begins at some time, and some are faster than others.
    std::array<int, 4> begins, speed;
    for (size_t i = 0; i < 4; ++i) begins[i] = random() % 150, speed[i] = 1 + random() % 4;
    for (int time = 0; time < 400; ++time)
      for (size_t i = 0; i < 4; ++i) {
        if (time < begins[i] || int(random() % 4) >= speed[i]) continue;
        all.Look();
        if (all.Asks(i)) all.Takes(i);
      }
    for (size_t i = 0; i < 4; ++i) CHECK(all.budgets[i]->state()->Used() >= Processes::kQuarter);
    grown += all.InUse() > 4 * Processes::kQuarter;
  }
  CHECK(grown > 5);
}
}  // namespace

int main() {
  quixote::detail::PrepareMergeHooks().all_begin = true;  // These tests say which context gets which rows, or count on tables in all of them.
  try {
    RUN(ItGetsMoreBeforeItGoesToDisk());
    RUN(ItGetsMoreBeforeItFails());
    RUN(AStreamGetsMoreToo());
    RUN(ThreeStreamsFitHoweverTheyGrow());
    RUN(AStreamLeavesWhatOthersHaveLent());
    RUN(WhoGetsNoMore());
    RUN(OthersComeAtAnyTime());
    RUN(FourProcessesDoNotTakeTooMuch());
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
