// SPDX-License-Identifier: MIT
// A query that does not find all of its memory free begins with a small part of it. A lookup then runs beside large queries, and one
// that needs more begins again once it has the whole. No query may fail, give other rows or wait for longer because of that.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "batches_source.h"
#include "check.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "small_start.h"

using namespace quixote;
using namespace quixote::detail;
using namespace std::chrono_literals;

namespace {
constexpr uint64_t kMiB = 1 << 20;
constexpr uint64_t kAll = 256 * kMiB, kLimit = kAll / 64 * 15;  // And so 1 MiB is the small part.
const std::string kLookup = "SELECT v FROM t WHERE k = 500";
const std::string kSomeRows = "SELECT v + 1 AS a FROM large WHERE v < 100000";  // less than 1 MiB, in several batches
const std::string kLong = "SELECT sum(range % 7) AS s FROM range(1000000000000)";  // Nobody waits for its end.
const std::string kGroups = "SELECT v % 50000 AS g, count(*) AS n FROM large GROUP BY g";  // takes some MiB

// A query that takes `bytes` and does nothing until it is told to end. It never begins with less.
class Holder {
 public:
  Holder(Session& session, uint64_t bytes)
      : query_(RuntimeAccess::Start(session, [this](QueryState&, size_t) {
          has_begun_ = true;
          return ends_ ? InvokeResult::Finished : InvokeResult::Waiting;
        }, bytes)) {}
  ~Holder() { End(); }
  bool HasBegun() const { return has_begun_; }
  void WaitUntilItBegins() const { while (!has_begun_) std::this_thread::yield(); }
  bool BeginsWithin(std::chrono::seconds time) const {
    for (const auto end = std::chrono::steady_clock::now() + time; !has_begun_ && std::chrono::steady_clock::now() < end;) std::this_thread::yield();
    return has_begun_;
  }
  void End() {
    if (std::exchange(ended_, true)) return;
    ends_ = true;
    if (!has_begun_) query_->Cancel();
    query_->Wake();
    try { query_->Wait(); } catch (const EngineError&) {}
  }

 private:
  std::atomic<bool> has_begun_{false}, ends_{false};
  bool ended_ = false;
  std::shared_ptr<QueryState> query_;
};

struct World {
  // Made once, in a runtime of their own.
  struct Tables {
    Table small, large;
    std::vector<RowSums> expected;  // of both queries
  };
  static const Tables& Made() {
    static const Tables made = [] {
      Session maker(MakeTestRuntime({4, 1, uint64_t{1} << 30}), uint64_t{1} << 29);
      Tables out{maker.Sql("SELECT range AS k, range * 3 AS v FROM range(1000)").Collect(),
                 maker.Sql("SELECT range * 7919 % 1000003 AS v FROM range(400000)").Collect(), {}};
      maker.RegisterTable("t", out.small);
      maker.RegisterTable("large", out.large);
      for (const auto* sql : {&kLookup, &kGroups}) out.expected.push_back(Sums(maker.Sql(*sql).Collect()));
      return out;
    }();
    return made;
  }
  explicit World(size_t threads = 4, uint64_t limit = kLimit) : runtime(MakeTestRuntime({threads, 2, kAll})), session(runtime, limit), expected(Made().expected) {
    session.RegisterTable("t", Made().small);
    session.RegisterTable("large", Made().large);
  }
  static RowSums Sums(const Table& table) {
    RowSums out;
    for (const auto& batch : table.batches()) out.Add(batch);
    return out;
  }
  // Takes all memory but `left`.
  std::vector<std::unique_ptr<Holder>> Fill(uint64_t left) {
    std::vector<std::unique_ptr<Holder>> out;
    for (uint64_t bytes = kAll - left - runtime->stats().held_bytes; bytes;) {
      const auto one = std::min(bytes, kLimit);
      out.push_back(std::make_unique<Holder>(session, one));
      bytes -= one;
    }
    return out;
  }
  uint64_t Reserved() const { return runtime->stats().active_reserved_bytes; }
  std::shared_ptr<Runtime> runtime;
  Session session;
  const std::vector<RowSums>& expected;
};

RowSums Read(ResultStream stream) {
  RowSums out;
  while (const auto batch = stream.Next()) out.Add(*batch);
  return out;
}
bool Waits(Collection& query) { return !query.WaitFor(20ms); }

void ALookupRunsBesideLargeQueries() {
  for (const size_t threads : {1, 4, 16}) {
    World world(threads);
    const auto large = world.Fill(8 * kMiB);
    const auto reserved = world.Reserved();
    for (int i = 0; i < 50; ++i) {
      const auto query = world.session.Sql(kLookup);
      CHECK((i % 2 ? Read(query.Stream()) : World::Sums(query.Collect())).SameRows(world.expected[0]));
    }
    CHECK(world.Reserved() == reserved);
  }
}

void WhoNeedsMoreBeginsAgain() {
  for (const size_t threads : {1, 4, 16}) {
    World world(threads);
    auto large = world.Fill(8 * kMiB);
    const auto reserved = world.Reserved();
    const auto query = world.session.Sql(kGroups);
    const auto before = SmallStart::begun_again.load();
    auto groups = QueryAccess::StartCollect(query);
    auto stream = query.Stream();
    while (SmallStart::begun_again < before + 2) std::this_thread::yield();
    CHECK(Waits(groups) && !stream.WaitFor(20ms));
    // While they wait, they keep nothing, and others find the small part free.
    CHECK(world.Reserved() == reserved);
    CHECK(World::Sums(world.session.Sql(kLookup).Collect()).SameRows(world.expected[0]));
    CHECK(Waits(groups) && !stream.WaitFor(0ms));
    CHECK(std::ranges::count(world.runtime->Executions(), ExecutionState::Queued, &ExecutionInfo::state) == 2);
    large.pop_back();
    large.pop_back();
    CHECK(World::Sums(groups.Finish()).SameRows(world.expected[1]));
    CHECK(Read(std::move(stream)).SameRows(world.expected[1]));
    large.clear();
    CHECK(world.Reserved() == 0 && world.runtime->stats().working_live_bytes == 0);
  }
}

// The caller takes the batches of a small result when it likes. Until then they keep what they take, and no more.
void AnOpenSmallResultKeepsLittle() {
  World world;
  const auto large = world.Fill(8 * kMiB);
  const auto reserved = world.Reserved();
  std::vector<ResultStream> open;
  for (int i = 0; i < 40; ++i) {
    open.push_back(world.session.Sql(kLookup).Stream());
    CHECK(open.back().WaitFor(10s));
  }
  CHECK(world.Reserved() < reserved + 8 * kMiB);
  for (auto& stream : open) CHECK(Read(std::move(stream)).SameRows(world.expected[0]));
}

void TheOldestGetsTheMemory() {
  World world;
  auto large = world.Fill(8 * kMiB);
  Holder first(world.session, kLimit);
  const auto before = SmallStart::begun_again.load();
  auto groups = QueryAccess::StartCollect(world.session.Sql(kGroups));
  while (SmallStart::begun_again == before) std::this_thread::yield();
  Holder last(world.session, kLimit);
  CHECK(Waits(groups));
  large.pop_back();  // The last one is smaller than the others, so this is too little for anybody.
  large.pop_back();
  first.WaitUntilItBegins();
  CHECK(Waits(groups) && !last.HasBegun());
  large.pop_back();
  CHECK(World::Sums(groups.Finish()).SameRows(world.expected[1]));
  last.WaitUntilItBegins();
}

// Each of them may use all of the memory. Both try with a small part, and then only one after the other can go on. So while a query
// waits it must not keep anything that the other one needs.
void TwoThatWantAllOfTheMemory() {
  World world(16);
  const auto query = world.session.Sql("SELECT count(*) AS n FROM (" + kGroups + ")");
  const auto expected = World::Sums(query.Collect());
  auto large = world.Fill(8 * kMiB);
  const auto reserved = world.Reserved();
  const auto before = SmallStart::begun_again.load();
  // The caller holds the first result for a moment, and that takes some bytes.
  constexpr uint64_t limit = kAll - 1024;
  auto first = QueryAccess::StartCollect(query, {.memory_limit = limit}), second = QueryAccess::StartCollect(query, {.memory_limit = limit});
  while (SmallStart::begun_again < before + 2) std::this_thread::yield();
  CHECK(Waits(first) && Waits(second) && world.Reserved() == reserved);
  large.clear();
  CHECK(World::Sums(first.Finish()).SameRows(expected));
  CHECK(World::Sums(second.Finish()).SameRows(expected));
}

// The whole becomes free in the middle of the small pipeline. What that one knows about its own needs says nothing about the real one.
struct LimitsItself final : SmallBeginning {
  std::atomic<bool> runs{false};
  Invocation Begin(Invocation whole, uint64_t) override {
    return [this, whole = std::move(whole), again = false](QueryState& query, size_t context) mutable {
      if (again) return whole(query, context);
      runs = true;
      while (!query.MustBeginAgain()) std::this_thread::yield();
      query.RestrictWorkingMemory(1000);
      query.BeginAgain();
      again = true;
      return InvokeResult::Ready;
    };
  }
};
void TheSmallPipelineDoesNotDecideForTheRealOne() {
  World world;
  auto large = world.Fill(8 * kMiB);
  const auto small = std::make_shared<LimitsItself>();
  std::atomic<uint64_t> has{0};
  const auto query = RuntimeAccess::Start(RuntimeAccess::Bind(world.session), [&](QueryState& state, size_t) {
    has = state.budget()->state()->reservation.load();
    return InvokeResult::Finished;
  }, kLimit, {}, 1, {}, false, {}, SIZE_MAX, nullptr, 0, false, {}, true, small);
  while (!small->runs) std::this_thread::yield();
  large.clear();
  query->Wait();
  CHECK(has == kLimit);
}

// The caller has thrown the first batch away, and does not take the others yet. Then nobody keeps the first one.
void ABatchThatIsGoneIsGone() {
  World world;
  const auto large = world.Fill(8 * kMiB);
  const auto held = world.runtime->stats().held_bytes;
  auto stream = world.session.Sql(kSomeRows).Stream();
  auto batch = stream.Next();
  CHECK(batch && world.runtime->stats().held_bytes > held);
  batch.reset();
  CHECK(world.runtime->stats().held_bytes == held);
  CHECK(stream.Next());
}

// A stream has lent its memory, and can want all of it back. Small results that nobody reads stay for as long as their readers like, so
// together they must leave room for that.
void SmallStreamsLeaveRoomForOlderOnes() {
  World world(4, kAll - 2 * kMiB);
  const auto older = world.session.Sql("SELECT range AS x FROM range(3000000)");
  auto stream = older.Stream({.memory_limit = kAll - 2 * kMiB});
  uint64_t rows = stream.Next()->num_rows();
  Holder running(world.session, kAll / 2);
  running.WaitUntilItBegins();
  const auto reserved = world.Reserved();
  CHECK(reserved < kAll / 2 + 8 * kMiB);
  std::vector<ResultStream> small;
  for (int i = 0; i < 6; ++i) {
    small.push_back(world.session.Sql(kSomeRows).Stream({.memory_limit = kAll / 2}));
    (void)small.back().WaitFor(20ms);
  }
  // All but two MiB belong to the older one.
  CHECK(world.Reserved() > reserved && world.Reserved() <= reserved + 2 * kMiB);
  running.End();
  while (const auto batch = stream.Next()) rows += batch->num_rows();
  CHECK(rows == 3'000'000);
  for (auto& one : small) while (one.Next()) {}
}

// The same for an older query that still waits. Each of the small results takes less than 1 MiB, and all of them more than 2.
void SmallStreamsLeaveRoomForAnOlderQuery() {
  World world;
  auto large = world.Fill(8 * kMiB);
  Holder older(world.session, kAll - 2 * kMiB);
  std::vector<ResultStream> small;
  for (int i = 0; i < 8; ++i) {
    small.push_back(world.session.Sql(kSomeRows).Stream());
    if (small.back().WaitFor(200ms)) continue;
    // With all of its memory it may overtake the older one, as always. This is only about those that have begun with a small part.
    small.pop_back();
    break;
  }
  CHECK(small.size() > 1 && !older.HasBegun());
  large.clear();
  CHECK(older.BeginsWithin(10s));
  older.End();
  for (auto& one : small) while (one.Next()) {}
}

// Nobody has run a step of these streams yet, so they use nothing. They can still come to keep as much as they have reserved.
void StreamsCountBeforeTheyRun() {
  World world(1);
  auto lender = world.session.Sql("SELECT range AS x FROM range(3000000)").Stream({.memory_limit = kAll - 2 * kMiB});
  CHECK(lender.Next());
  Holder running(world.session, kAll / 2);
  running.WaitUntilItBegins();
  std::atomic<bool> blocks{false}, goes_on{false};
  const auto busy = RuntimeAccess::Start(world.session, [&](QueryState&, size_t) {
    blocks = true;
    while (!goes_on) std::this_thread::yield();
    return InvokeResult::Finished;
  }, 1024);
  while (!blocks) std::this_thread::yield();
  const auto reserved = world.Reserved();
  std::vector<ResultStream> small;
  for (int i = 0; i < 6; ++i) small.push_back(world.session.Sql(kSomeRows).Stream({.memory_limit = kAll / 2}));
  const auto with = world.Reserved();
  goes_on = true;
  busy->Wait();
  CHECK(with > reserved && with <= reserved + 2 * kMiB);
  running.End();
  while (lender.Next()) {}
  for (auto& one : small) while (one.Next()) {}
}

// An older query still tries with a small part, and will find that it needs all of its memory. A younger stream must not be in its way then.
struct NeedsMore final : SmallBeginning {
  std::atomic<bool> runs{false}, goes_on{false};
  Invocation Begin(Invocation whole, uint64_t) override {
    return [this, whole = std::move(whole), again = false](QueryState& query, size_t context) mutable {
      if (again) return whole(query, context);
      runs = true;
      if (!goes_on) return InvokeResult::Waiting;
      query.BeginAgain();
      again = true;
      return InvokeResult::Ready;
    };
  }
};
void AQueryThatStillTriesCountsToo() {
  World world;
  auto large = world.Fill(8 * kMiB);
  // These stay, so that the older one does not get its memory while it tries.
  auto last = std::make_unique<Holder>(world.session, 2 * kMiB);
  const auto small = std::make_shared<NeedsMore>();
  const auto older = RuntimeAccess::Start(RuntimeAccess::Bind(world.session), [](QueryState&, size_t) { return InvokeResult::Finished; },
                                          kAll - 256 * 1024, {}, 1, {}, false, {}, SIZE_MAX, nullptr, 0, false, {}, true, small);
  while (!small->runs) std::this_thread::yield();
  auto stream = world.session.Sql(kSomeRows).Stream();
  if (!stream.WaitFor(200ms)) stream.Close();  // As above.
  small->goes_on = true;
  older->Wake();
  large.clear();
  last.reset();
  CHECK(older->WaitFor(10s));
  while (stream.Next()) {}
}

// The older one needs just as much as becomes free, but for the small part that a younger one has. Then that one has to stop. Otherwise it
// would get the memory, since it lacks less, and the older one would wait for all of its time.
void AYoungerOneDoesNotOvertake() {
  World world;
  auto first = std::make_unique<Holder>(world.session, kAll / 2);
  const Holder second(world.session, kAll / 2 - kMiB);
  auto older = std::make_unique<Holder>(world.session, kAll / 2 + kMiB);
  const auto before = SmallStart::begun_again.load();
  auto younger = QueryAccess::StartCollect(world.session.Sql(kLong));
  while (world.Reserved() != kAll) std::this_thread::yield();
  CHECK(!older->HasBegun());
  first.reset();
  CHECK(older->BeginsWithin(10s));
  older.reset();
  while (SmallStart::begun_again == before || world.Reserved() != kAll / 2 - kMiB + kLimit) std::this_thread::yield();
  younger.Close();
}

// The older one tries, and needs more than there is for a long time. The younger one would fit but for the small part of that.
void AnOlderOneThatTriesIsNotInTheWay() {
  World world;
  const Holder first(world.session, kAll / 2);
  auto older = QueryAccess::StartCollect(world.session.Sql(kLong), {.memory_limit = kAll});
  while (world.Reserved() != kAll / 2 + kMiB) std::this_thread::yield();
  CHECK(!RuntimeAccess::Ledger(RuntimeAccess::Bind(world.session))->observer.lock()->TryReserve(1024));  // Others outside of queries wait, too.
  Holder younger(world.session, kAll / 2);
  CHECK(younger.BeginsWithin(10s));
  CHECK(Waits(older));
  older.Close();
}

// A stream that wants back what it has lent comes before all queries that have not begun, and also before those that only try.
void AStreamGetsItsMemoryBack() {
  World world;
  auto stream = world.session.Sql("SELECT range AS x FROM range(3000000)").Stream({.memory_limit = kAll - kMiB / 2});
  uint64_t rows = stream.Next()->num_rows();
  auto running = std::make_unique<Holder>(world.session, kAll / 2);
  running->WaitUntilItBegins();
  auto small = QueryAccess::StartCollect(world.session.Sql(kLong), {.memory_limit = kAll});
  while (world.Reserved() < kAll / 2 + kMiB) std::this_thread::yield();
  const auto& waiting = RuntimeAccess::Ledger(RuntimeAccess::Bind(world.session))->waiting;
  std::atomic<bool> read{false};
  std::thread reader([&] {
    while (const auto batch = stream.Next()) rows += batch->num_rows();
    read = true;
  });
  while (!waiting && !read) std::this_thread::yield();
  running.reset();
  for (const auto end = std::chrono::steady_clock::now() + 10s; !read && std::chrono::steady_clock::now() < end;) std::this_thread::yield();
  const bool in_time = read;
  small.Close();
  reader.join();
  CHECK(in_time && rows == 3'000'000);
}

// Queries of any size come, try with a small part or not, and end or are cancelled. After each step exactly those have all of their memory
// that would have it if there were no small parts: in the order in which they came, each that fits beside those that have it already.
struct Comer {
  const uint64_t bytes;
  const bool tries;
  std::atomic<bool> has_all{false}, ends{false};
  std::shared_ptr<QueryState> query;
  struct Tries final : SmallBeginning {
    Invocation Begin(Invocation whole, uint64_t) override {
      return [whole = std::move(whole), again = false](QueryState& query, size_t context) mutable {
        if (again) return whole(query, context);
        if (!query.MustBeginAgain()) return InvokeResult::Waiting;
        query.BeginAgain();
        again = true;
        return InvokeResult::Ready;
      };
    }
  };
  Comer(Session& session, uint64_t bytes, bool tries) : bytes(bytes), tries(tries) {
    query = RuntimeAccess::Start(RuntimeAccess::Bind(session), [this](QueryState&, size_t) {
      has_all = true;
      return ends ? InvokeResult::Finished : InvokeResult::Waiting;
    }, bytes, {}, 1, {}, false, {}, SIZE_MAX, nullptr, 0, false, {}, true, tries ? std::make_shared<Tries>() : nullptr);
  }
  ~Comer() {
    ends = true;
    if (!has_all) query->Cancel();
    query->Wake();
    try { query->Wait(); } catch (const EngineError&) {}
  }
};
void SmallPartsDelayNobody(uint32_t seed) {
  World world;
  std::mt19937 random(seed);
  std::vector<std::unique_ptr<Comer>> all;
  std::vector<bool> expected;  // Whether each has its memory.
  size_t tried = 0;
  for (int step = 0; step < 400; ++step) {
    if (all.empty() || (all.size() < 12 && random() % 5 < 3)) {
      // Sizes that fill the memory exactly are the hard ones.
      const uint64_t bytes = random() % 3 ? kAll / 8 * (1 + random() % 8) : kMiB * (2 + random() % 255);
      const bool tries = random() % 3;
      tried += tries;
      all.push_back(std::make_unique<Comer>(world.session, bytes, tries));
      expected.push_back(false);
    } else {
      const auto place = static_cast<std::ptrdiff_t>(random() % all.size());
      all.erase(all.begin() + place);
      expected.erase(expected.begin() + place);
    }
    uint64_t free = kAll;
    for (size_t i = 0; i < all.size(); ++i) free -= expected[i] ? all[i]->bytes : 0;
    for (size_t i = 0; i < all.size(); ++i)
      if (!expected[i] && all[i]->bytes <= free) expected[i] = true, free -= all[i]->bytes;
    for (const auto end = std::chrono::steady_clock::now() + 10s;; std::this_thread::yield()) {
      size_t wrong = 0;
      for (size_t i = 0; i < all.size(); ++i) wrong += all[i]->has_all != expected[i];
      if (!wrong) break;
      if (std::chrono::steady_clock::now() > end)
        throw std::runtime_error("seed " + std::to_string(seed) + ", step " + std::to_string(step) + ": " + std::to_string(wrong) + " of " + std::to_string(all.size()) + " queries");
    }
  }
  CHECK(tried > 50);
}

// The query gets all of its memory just when it begins to try. Its contexts are woken for that, and nobody may be left asleep.
void TheMemoryComesAtOnce() {
  World world(2, kAll / 2);
  std::atomic<bool> ends{false};
  for (int i = 0; i < 3000; ++i) {
    ends = false;
    const auto large = RuntimeAccess::Start(world.session, [&](QueryState&, size_t) { return ends ? InvokeResult::Finished : InvokeResult::Waiting; }, kAll - kMiB);
    std::thread other([&] {
      ends = true;
      large->Wake();
    });
    auto lookup = QueryAccess::StartCollect(world.session.Sql(kLookup));
    const bool in_time = lookup.WaitFor(10s);
    other.join();
    CHECK(in_time && lookup.Finish().num_rows() == 1);
    large->Wait();
  }
}

// A long query can do with little memory, but only a few threads run it then. It begins for real at the same moment as if it had waited.
void ALongOneGetsAllOfItsMemory() {
  for (const bool stream : {false, true}) {
    World world;
    auto large = world.Fill(8 * kMiB);
    const auto reserved = world.Reserved();
    const auto query = world.session.Sql(kLong);
    const auto before = SmallStart::begun_again.load();
    const auto check = [&](auto running) {
      while (world.Reserved() == reserved) std::this_thread::yield();
      CHECK(world.Reserved() <= reserved + kMiB);
      large.clear();
      while (SmallStart::begun_again == before || world.Reserved() != kLimit) std::this_thread::yield();
      running.Close();
    };
    stream ? check(query.Stream()) : check(QueryAccess::StartCollect(query));
  }
}

// One that waits for nearly all memory must fit as soon as all others have ended. So no small one begins that could then be in its way.
void SmallOnesAreNotInTheWayOfALargeOne() {
  World world;
  auto large = world.Fill(8 * kMiB);
  Holder all(world.session, kAll - kMiB / 2 - world.runtime->stats().held_bytes);
  auto lookup = QueryAccess::StartCollect(world.session.Sql(kLookup));
  CHECK(Waits(lookup) && !all.HasBegun());
  large.clear();
  CHECK(World::Sums(lookup.Finish()).SameRows(world.expected[0]));
  all.WaitUntilItBegins();
}

// An error that has nothing to do with memory would come again. So nobody waits for a second start to hear of it.
void AnErrorComesAtOnce() {
  World world;
  const auto large = world.Fill(8 * kMiB);
  for (const bool stream : {false, true}) {
    const auto query = world.session.Sql("SELECT CAST('x' || v AS BIGINT) AS n FROM t");
    try {
      if (stream) Read(query.Stream());
      else query.Collect();
      CHECK(false);
    } catch (const EngineError& error) { CHECK(std::string(error.what()).find("invalid cast") != std::string::npos); }
  }
}

void ItCanBeCancelledAtAnyTime() {
  for (const size_t threads : {1, 4}) {
    World world(threads);
    const auto large = world.Fill(8 * kMiB);
    const auto reserved = world.Reserved();
    for (int i = 0; i < 100; ++i) {
      const auto query = world.session.Sql(kGroups);
      // After this time it is about to begin, runs, lets go of its memory, or waits for more.
      const auto cancel = [&](auto& running) {
        std::this_thread::sleep_for(std::chrono::microseconds(i * 40));
        running.Close();
      };
      if (i % 2) {
        auto stream = query.Stream();
        cancel(stream);
      } else {
        auto groups = QueryAccess::StartCollect(query);
        cancel(groups);
      }
      CHECK(world.Reserved() == reserved);
    }
  }
}

// These cannot run twice, or show what one run has done.
void SomeWaitForAllOfTheirMemory() {
  World world;
  const auto table = world.session.Sql("SELECT * FROM t").Collect();
  world.session.RegisterQuery("once", world.session.FromSource(std::make_shared<BatchesSource>(table)));
  auto large = world.Fill(8 * kMiB);
  auto source = QueryAccess::StartCollect(world.session.Sql("SELECT v FROM once WHERE k = 500"));
  auto profile = QueryAccess::StartCollect(world.session.Sql(kLookup), {.profile = true});
  CHECK(Waits(source) && Waits(profile));
  large.clear();
  CHECK(World::Sums(source.Finish()).SameRows(world.expected[0]));
  const auto profiled = profile.Finish();
  CHECK(World::Sums(profiled).SameRows(world.expected[0]) && profiled.profile()->peak_reserved_bytes >= kLimit);
}

// Large queries come and go while threads run small ones and others that need more. All of them end, with the right rows.
void ManyThreads(size_t threads, uint64_t limit) {
  World world(threads, limit);
  std::atomic<bool> ends{false};
  std::thread holders([&] {
    std::mt19937 random(7);
    std::vector<std::unique_ptr<Holder>> large;
    while (!ends) {
      if (large.size() < 6 && random() % 2) large.push_back(std::make_unique<Holder>(world.session, kLimit));
      else if (!large.empty()) std::swap(large[random() % large.size()], large.back()), large.back()->HasBegun() ? large.pop_back() : void();
      std::this_thread::sleep_for(std::chrono::microseconds(random() % 300));
    }
  });
  std::vector<std::thread> clients;
  std::atomic<int> wrong{0};
  for (int client = 0; client < 8; ++client) clients.emplace_back([&, client] {
    try {
      for (int i = 0; i < 24; ++i) {
        const size_t which = (client + i) % 4 == 0;
        const auto query = world.session.Sql(which ? kGroups : kLookup);
        wrong += !(i % 2 ? Read(query.Stream()) : World::Sums(query.Collect())).SameRows(world.expected[which]);
      }
    } catch (const std::exception& error) {
      std::cerr << error.what() << "\n";
      ++wrong;
    }
  });
  for (auto& client : clients) client.join();
  ends = true;
  holders.join();
  CHECK(wrong == 0);
  CHECK(world.Reserved() == 0 && world.runtime->stats().working_live_bytes == 0 && world.runtime->stats().peak_reserved_bytes <= kAll);
}
}  // namespace

int main() {
  try {
    RUN(ALookupRunsBesideLargeQueries());
    RUN(WhoNeedsMoreBeginsAgain());
    RUN(AnOpenSmallResultKeepsLittle());
    RUN(TheOldestGetsTheMemory());
    RUN(TwoThatWantAllOfTheMemory());
    RUN(TheSmallPipelineDoesNotDecideForTheRealOne());
    RUN(ABatchThatIsGoneIsGone());
    RUN(SmallStreamsLeaveRoomForOlderOnes());
    RUN(SmallStreamsLeaveRoomForAnOlderQuery());
    RUN(StreamsCountBeforeTheyRun());
    RUN(AQueryThatStillTriesCountsToo());
    RUN(AYoungerOneDoesNotOvertake());
    RUN(AnOlderOneThatTriesIsNotInTheWay());
    RUN(AStreamGetsItsMemoryBack());
    for (const uint32_t seed : {1, 2, 3, 4}) RUN(SmallPartsDelayNobody(seed));
    RUN(TheMemoryComesAtOnce());
    RUN(ALongOneGetsAllOfItsMemory());
    RUN(SmallOnesAreNotInTheWayOfALargeOne());
    RUN(AnErrorComesAtOnce());
    RUN(ItCanBeCancelledAtAnyTime());
    RUN(SomeWaitForAllOfTheirMemory());
    RUN(ManyThreads(8, kLimit));
    RUN(ManyThreads(2, kAll / 2));
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
