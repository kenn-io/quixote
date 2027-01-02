// SPDX-License-Identifier: MIT
// A query that does not find all of its memory free begins with a small part of it. A lookup then runs beside large queries, and one
// that needs more begins again once it has the whole. No query may fail, give other rows or wait for longer because of that.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <latch>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "query.h"
#include "quixote/cancel_token.h"
#include "quixote/error.h"
#include "quixote/expression.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "small_start.h"
#include "test_platform.h"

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

// A query with one context and, for a stream, a reader. With `small`, it may begin with a small part. A `usual` one is like those whose
// limit nobody has set, so it could get more.
std::shared_ptr<QueryState> Start(Session& session, Invocation invoke, uint64_t bytes, bool stream, std::shared_ptr<SmallBeginning> small = nullptr,
                                  const CancelToken& cancel = {}, bool usual = false) {
  return RuntimeAccess::Start(RuntimeAccess::Bind(session), std::move(invoke), bytes, {}, 1, {}, false, {}, SIZE_MAX, nullptr,
                              usual ? bytes + 1 : 0, stream, {}, true, cancel, std::move(small));
}
InvokeResult Waits(QueryState&, size_t) { return InvokeResult::Waiting; }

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
bool StillWaits(Collection& query) { return !query.WaitFor(20ms); }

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
    CHECK(StillWaits(groups) && !stream.WaitFor(20ms));
    // While they wait, they keep nothing, and others find the small part free.
    CHECK(world.Reserved() == reserved);
    CHECK(World::Sums(world.session.Sql(kLookup).Collect()).SameRows(world.expected[0]));
    CHECK(StillWaits(groups) && !stream.WaitFor(0ms));
    CHECK(std::ranges::count(world.runtime->Executions(), ExecutionState::Queued, &ExecutionInfo::state) == 2);
    CHECK(world.session.Sql("SELECT * FROM quixote_queries() WHERE state = 'queued'").Collect().num_rows() == 2);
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
  CHECK(StillWaits(groups));
  large.pop_back();  // The last one is smaller than the others, so this is too little for anybody.
  large.pop_back();
  first.WaitUntilItBegins();
  CHECK(StillWaits(groups) && !last.HasBegun());
  large.pop_back();
  CHECK(World::Sums(groups.Finish()).SameRows(world.expected[1]));
  last.WaitUntilItBegins();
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
  const auto query = Start(world.session, [&](QueryState& state, size_t) {
    has = state.budget()->state()->reservation.load();
    return InvokeResult::Finished;
  }, kLimit, false, small);
  while (!small->runs) std::this_thread::yield();
  large.clear();
  query->Wait();
  CHECK(has == kLimit);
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
  const auto older = Start(world.session, [](QueryState&, size_t) { return InvokeResult::Finished; }, kAll - 256 * 1024, false, small);
  while (!small->runs) std::this_thread::yield();
  auto stream = world.session.Sql(kSomeRows).Stream();
  if (!stream.WaitFor(200ms)) stream.Close();  // As above.
  small->goes_on = true;
  older->Wake();
  large.clear();
  last.reset();
  CHECK(older->WaitFor(10s));
  older->Wait();  // Throws if it has failed.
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
  CHECK(StillWaits(older));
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

// For a query that tries with a small part and never has enough.
struct Tries final : SmallBeginning {
  static inline std::atomic<int> begun_again{0};
  Invocation Begin(Invocation whole, uint64_t) override {
    return [whole = std::move(whole), again = false](QueryState& query, size_t context) mutable {
      if (again) return whole(query, context);
      if (!query.MustBeginAgain()) return InvokeResult::Waiting;
      query.BeginAgain();
      ++begun_again;
      again = true;
      return InvokeResult::Ready;
    };
  }
};

// A runtime whose steps all run on the thread of the test, and queries of any size in it: some that only end, and streams whose reader
// comes, goes, and comes back.
class Crowd {
 public:
  // With `may_try`, they can begin with a small part.
  explicit Crowd(bool may_try) : may_try_(may_try) {
    std::tie(runtime_, order_) = ChosenOrder::Make({2, 1, kAll});
    session_.emplace(runtime_, kAll);
  }
  ~Crowd() { while (!all_.empty()) End(0); }

  // The query uses `uses` of its `bytes` once it has them. Somebody waits for the first rows of a stream.
  void Add(uint64_t bytes, uint64_t uses, bool stream, bool tries, bool usual) {
    auto& one = *all_.emplace_back(std::make_unique<One>());
    one.stream = stream;
    one.bytes = bytes;
    one.query = Start(*session_, [&one, uses](QueryState& query, size_t) {
      if (one.ends) return InvokeResult::Finished;
      if (!std::exchange(one.has_all, true)) one.used = MutableBuffer::Allocate(query.budget(), uses);
      one.served = true;
      one.had = query.budget()->state()->reservation.load();
      return InvokeResult::Waiting;
    }, bytes, stream, tries && may_try_ ? std::make_shared<Tries>() : nullptr, one.source.token(), usual);
    if (stream) one.query->BeginRead();
    Settle();
  }
  // Somebody wants more rows of a stream. That is so until they are there.
  void Read(size_t place) {
    auto& one = *all_[place];
    if (!one.stream || !one.served) return;
    one.served = one.taken = false;
    one.query->BeginRead();
    one.query->Wake();
    Settle();
  }
  // The query ends, or nobody wants it any more. With `by_token`, its token says so.
  void End(size_t place, bool by_token = false) {
    auto& one = *all_[place];
    one.ends = true;
    if (by_token) one.source.Cancel();
    else one.has_all && !one.stream ? one.query->Wake() : one.query->Cancel();  // A stream can have lent its memory, and then it does not run.
    order_->RunAll();
    try { one.query->Wait(); } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
    all_.erase(all_.begin() + static_cast<std::ptrdiff_t>(place));
    Settle();
  }
  // All that end by themselves do so, one after the other, until only streams are left. Then nobody waits who fits beside these.
  void EndAllButStreams() {
    for (size_t place = 0; place < all_.size();) {
      if (!all_[place]->stream && all_[place]->has_all) End(place), place = 0;
      else ++place;
    }
    uint64_t kept = kMiB;  // A little for what they have beside their rows.
    for (const auto& one : all_) if (one->has_all) kept += one->served ? one->used.size() : one->bytes;
    for (const auto& one : all_)
      if (!one->stream && !one->has_all && one->bytes + kept <= kAll) throw std::runtime_error("a query of " + std::to_string(one->bytes) + " waits for ever: " + State());
  }
  size_t size() const { return all_.size(); }
  bool IsStream(size_t place) const { return all_[place]->stream; }
  // What each of them has got: S, a stream with the rows that its reader wants, s, one whose reader waits for more, -, one that has not
  // begun, and Q and ., the same for other queries. And how much memory those had that have gone on, when they did.
  std::string State() const {
    std::string out;
    for (const auto& one : all_) out += one->stream ? one->served ? 'S' : one->has_all ? 's' : '-' : one->has_all ? 'Q' : '.';
    for (const auto& one : all_) if (one->served) out += " " + std::to_string(one->had / kUnit);
    return out;
  }
  // Sizes are multiples of this.
  static constexpr uint64_t kUnit = 64 << 10;

 private:
  struct One {
    bool stream = false, has_all = false, served = false, taken = false, ends = false;
    uint64_t bytes = 0, had = 0;
    MutableBuffer used;
    quixote::CancelSource source;
    std::shared_ptr<QueryState> query;
  };
  // Until nobody can go on. Whoever has got rows takes them, and then others can have what the stream does not use.
  void Settle() {
    for (bool news = true; news;) {
      order_->RunAll();
      news = false;
      for (const auto& one : all_)
        if (one->stream && one->served && !one->taken) one->query->EndRead(true), one->taken = news = true;
      if (!all_.empty()) all_.front()->query->LookForMemory();
    }
    order_->RunAll();
  }

  const bool may_try_;
  std::shared_ptr<Runtime> runtime_;
  ChosenOrder* order_ = nullptr;
  std::optional<Session> session_;
  std::vector<std::unique_ptr<One>> all_;
};

// The same happens in two runtimes, and only in one of them queries may begin with a small part. After each step the same ones have got
// their memory: whatever the small parts do, they are never in the way of anybody.
//
// Only when a stream ends, the two can differ, and then the history is over. Until the stream has let go of everything, a small query can
// slip in before an older one that is larger. That does not need small parts, but they can make it another one.
void SmallPartsDelayNobody(uint32_t seed) {
  Crowd with(true), without(false);
  std::mt19937 random(seed);
  std::string history;
  for (int step = 0; step < 100; ++step) {
    const auto place = with.size() ? random() % with.size() : 0;
    bool a_stream_ends = false;
    if (!with.size() || (with.size() < 12 && random() % 2)) {
      // Sizes that fill the memory exactly, or nearly so, are the hard ones. What they use is never such a sum: a small start has its
      // contexts outside of its memory, and some hundred bytes more or less must not decide.
      constexpr auto kUnit = Crowd::kUnit;
      const uint64_t bytes = (random() % 3 ? kAll / 8 * (1 + random() % 7) : kMiB * (2 + random() % 250)) + (random() % 3 ? 0 : random() % 32 * kUnit);
      const auto uses = bytes / 8 / kUnit * (random() % 8) * kUnit + (kUnit >> 4);
      const bool stream = random() % 2, tries = random() % 3, usual = seed % 3 && random() % 4;
      history += (stream ? "\nstream " : "\nquery ") + std::to_string(bytes) + " uses " + std::to_string(uses) + (tries ? " tries" : "") + (usual ? " usual" : "");
      for (auto* crowd : {&with, &without}) crowd->Add(bytes, uses, stream, tries, usual);
    } else if (random() % 2) {
      history += "\nread " + std::to_string(place);
      for (auto* crowd : {&with, &without}) crowd->Read(place);
    } else {
      history += "\nend " + std::to_string(place);
      a_stream_ends = without.IsStream(place);
      const bool by_token = random() % 2;
      for (auto* crowd : {&with, &without}) crowd->End(place, by_token);
    }
    const auto has = with.State(), expected = without.State();
    history += "   " + expected;
    if (has == expected) continue;
    if (a_stream_ends) break;
    throw std::runtime_error("seed " + std::to_string(seed) + ", step " + std::to_string(step) + ": " + has + " with small parts, and without them" +
                             history);
  }
  for (auto* crowd : {&with, &without}) {
    try { crowd->EndAllButStreams(); } catch (const std::runtime_error& error) { throw std::runtime_error("seed " + std::to_string(seed) + ": " + error.what() + history); }
  }
}

// A runtime in which the test runs the steps, with a query that has all memory but `left`.
struct StepByStep {
  explicit StepByStep(uint64_t left, size_t threads = 2) {
    std::tie(runtime, order) = ChosenOrder::Make({threads, 1, kAll});
    session.emplace(runtime, kLimit);
    session->RegisterTable("t", World::Made().small);
    session->RegisterTable("large", World::Made().large);
    large = Start(*session, Waits, kAll - left - runtime->stats().held_bytes, false);
    order->RunAll();
  }
  ~StepByStep() { End(); }
  void End() {
    large->Cancel();
    order->RunAll();
  }
  std::shared_ptr<Runtime> runtime;
  ChosenOrder* order = nullptr;
  std::optional<Session> session;
  std::shared_ptr<QueryState> large;
};

// Queries whose limit nobody has set leave some of the memory free while one of them runs that ends by itself. So small ones find
// room beside them, however many come. Nobody else has to: if a limit has been set, or if only streams are there, four quarters fit.
void TheUsualOnesLeaveRoom() {
  constexpr uint64_t quarter = kAll / 4;
  enum class Are { Usual, UsualStreams, AStreamAndUsual, Set };
  for (const auto are : {Are::Usual, Are::UsualStreams, Are::AStreamAndUsual, Are::Set}) {
    const auto [runtime, order] = ChosenOrder::Make({2, 1, kAll});
    Session session(runtime, quarter);
    std::vector<std::shared_ptr<QueryState>> four;
    for (int i = 0; i < 4; ++i) {
      const bool stream = are == Are::UsualStreams || (are == Are::AStreamAndUsual && !i);
      four.push_back(Start(session, Waits, quarter, stream, nullptr, {}, are != Are::Set));
      if (stream) four.back()->BeginRead();  // Else it would lend its memory.
      if (i < 3) order->RunAll();
    }
    order->RunAll();
    const auto reserved = [&, runtime = runtime] { return runtime->stats().active_reserved_bytes; };
    const bool leave_room = are == Are::Usual || are == Are::AStreamAndUsual;
    const auto before = reserved();
    auto lookup = QueryAccess::StartCollect(session.Sql("SELECT 1 AS one"));
    order->RunAll();
    const bool runs_beside = lookup.WaitFor(0ms);
    four[1]->Cancel();  // What this one had goes to the fourth one, or to the lookup until that is over.
    order->RunAll();
    const bool good = lookup.WaitFor(0ms) && lookup.Finish().num_rows() == 1;
    order->RunAll();
    const auto after = reserved();
    for (auto& query : four) query->Cancel();
    order->RunAll();
    CHECK(good);
    if (before != (leave_room ? 3 : 4) * quarter || runs_beside != leave_room || after != 3 * quarter)
      throw std::runtime_error("case " + std::to_string(static_cast<int>(are)) + ": " + std::to_string(before / kMiB) + " MiB, then " + std::to_string(after / kMiB) +
                               (runs_beside ? ", and the lookup ran beside them" : ", and the lookup waited"));
  }
}

// Three queries cannot go on until a fourth one has its result: their rows come from the program, which waits for that.
// All have the usual limit. The fourth one must not wait for room then, since nobody would ever leave any.
void TheProgramCanWaitForTheFourth() {
  World world(4, kAll / 4);
  RuntimeAccess::LetQueriesGrow(world.session);
  struct FromTheProgram final : BatchSource {
    explicit FromTheProgram(Batch batch, std::latch& may_go_on) : batch(std::move(batch)), may_go_on(may_go_on) {}
    const quixote::Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      may_go_on.wait();
      return std::exchange(gone, true) ? std::nullopt : std::optional(batch);
    }
    void RequestCancel() noexcept override {}
    const Batch batch;
    std::latch& may_go_on;
    bool gone = false;
  };
  std::latch has_result{1};
  std::vector<Collection> three;
  for (int i = 0; i < 3; ++i)
    three.push_back(QueryAccess::StartCollect(world.session.FromSource(std::make_shared<FromTheProgram>(World::Made().small.batches().front(), has_result)).GroupBy({Col("k")}, {})));
  auto fourth = QueryAccess::StartCollect(world.session.Sql(kGroups));
  const bool in_time = fourth.WaitFor(20s);
  has_result.count_down();
  for (auto& query : three) CHECK(query.Finish().num_rows() == 1000);
  CHECK(in_time && World::Sums(fourth.Finish()).SameRows(world.expected[1]));
}

// A stream that nobody reads lends what it does not use, also if that is only needed for the room that has to stay free.
void AStreamLendsForThatRoom() {
  const auto [runtime, order] = ChosenOrder::Make({2, 1, kAll});
  Session session(runtime, kAll);
  const auto reserved = [&, runtime = runtime] { return runtime->stats().active_reserved_bytes; };
  const auto stream = Start(session, Waits, kAll / 2, true), running = Start(session, Waits, kAll / 8 * 3, false, nullptr, {}, true);
  order->RunAll();
  const bool lends_nothing_yet = reserved() == kAll / 8 * 7;
  const auto third = Start(session, Waits, kAll / 4, false, nullptr, {}, true);
  order->RunAll();
  const auto now = reserved();
  for (const auto& query : {stream, running, third}) query->Cancel();
  order->RunAll();
  CHECK(lends_nothing_yet && now >= kAll / 8 * 5 && now < kAll / 8 * 5 + kMiB);
}

// None of four queries has less memory than a quarter, also if they come together and each needs nearly all of it. So none fails that would
// run alone, whether the program holds some rows or not.
void FourThatNeedNearlyAQuarter() {
  constexpr uint64_t all = 128 * kMiB;
  const std::string sql =
      "SELECT count(*) AS n FROM (SELECT range * 7919 % 680000 AS k, min(range) AS m, max(range) AS x FROM range(680000) GROUP BY 1) WHERE m + x > -1";
  struct Directory {
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
    const std::filesystem::path path = MakeTestDirectory("quixote-small-start");
  } directory;
  for (const bool disk : {false, true}) for (const bool holds : {false, true}) {
    RuntimeOptions options{.cpu_threads = 4, .io_threads = 1, .memory_limit = all};
    if (disk) options.spill_directory = directory.path;
    const auto runtime = MakeTestRuntime(options);
    Session session(runtime, RuntimeOptions::DefaultQueryMemoryLimit(all));
    RuntimeAccess::LetQueriesGrow(session);
    std::optional<Table> held;
    if (holds) held = session.Sql("SELECT range AS x FROM range(1000)").Collect();
    std::vector<Collection> four;
    for (int i = 0; i < 4; ++i) four.push_back(QueryAccess::StartCollect(session.Sql(sql)));
    for (auto& query : four) CHECK(query.Finish().num_rows() == 1);  // Throws if it had too little.
    if (disk) continue;
    bool needs_it = false;
    try { (void)session.Sql(sql).Collect({.memory_limit = all / 64 * 15}); } catch (const EngineError& error) { needs_it = error.code() == ErrorCode::ResourceLimit; }
    CHECK(needs_it);
  }
}

// Two streams have lent their memory and want it back, and there is enough for one. It goes to the one that got its memory first, and not to
// the one that began first with a small part.
void StreamsGoOnInTheOrderInWhichTheyBegan() {
  StepByStep world(106 * kMiB);
  const auto start = [&](uint64_t bytes, bool stream, bool tries) {
    auto query = Start(*world.session, Waits, bytes, stream, tries ? std::make_shared<Tries>() : nullptr);
    world.order->RunAll();
    return query;
  };
  const auto reserved = [&] { return world.runtime->stats().active_reserved_bytes / kMiB; };
  const auto tried = start(200 * kMiB, true, true), whole = start(100 * kMiB, true, false);
  world.End();
  CHECK(reserved() == 200);  // And the other one has lent its own.
  const auto large = start(250 * kMiB, false, false);
  CHECK(reserved() == 250);
  for (const auto& stream : {tried, whole}) {
    stream->BeginRead();
    stream->Wake();
  }
  large->Cancel();
  CHECK(reserved() == 100);
  for (const auto& query : {tried, whole}) query->Cancel();
  world.order->RunAll();
}

// Four large queries with the usual limit run, and as many that try as there may be. Then one of the large ones ends, and the program keeps
// its result of a few bytes. The next large one fits beside all of that. If one that tries had to stop for those few bytes, it would wait
// behind all large ones that are older.
void NobodyStopsForAFewBytes() {
  const auto [runtime, order] = ChosenOrder::Make({2, 1, kAll});
  Session session(runtime, kLimit);
  bool ends = false;
  Buffer result;
  std::vector<std::shared_ptr<QueryState>> all{Start(session, [&](QueryState& query, size_t) {
    if (!ends) return InvokeResult::Waiting;
    query.Export(result = MutableBuffer::Allocate(query.budget(), 256).Freeze());
    return InvokeResult::Finished;
  }, kLimit, false)};
  for (int i = 0; i < 4; ++i) all.push_back(Start(session, Waits, kLimit, false));
  for (int i = 0; i < 20; ++i) all.push_back(Start(session, Waits, kLimit, false, std::make_shared<Tries>()));
  order->RunAll();
  const auto before = Tries::begun_again.load();
  ends = true;
  all.front()->Wake();
  order->RunAll();
  const auto stats = runtime->stats();
  const int stopped = Tries::begun_again - before;
  for (const auto& query : all) query->Cancel();
  order->RunAll();
  CHECK(stats.held_bytes && stats.active_reserved_bytes == 4 * kLimit + 15 * kMiB && !stopped);
}

// Many that try run beside large queries that could use all threads. Each large one must not be just one of many: those that try get a
// quarter of the turns together, and more only when nobody else wants them.
void ThoseThatTryGetAQuarterOfTheThreads() {
  struct Runs final : SmallBeginning {
    explicit Runs(int& turns) : turns(turns) {}
    Invocation Begin(Invocation, uint64_t) override {
      return [this](QueryState& query, size_t) { return ++turns, query.IsTerminal() ? InvokeResult::Cancelled : InvokeResult::Ready; };
    }
    int& turns;
  };
  const auto [runtime, order] = ChosenOrder::Make({8, 1, kAll});
  Session session(runtime, kLimit);
  int large = 0, small = 0;
  bool sleeps = false;
  std::vector<std::shared_ptr<QueryState>> all;
  for (int i = 0; i < 4; ++i)
    all.push_back(RuntimeAccess::Start(session, [&](QueryState& query, size_t) {
      return ++large, query.IsTerminal() ? InvokeResult::Cancelled : sleeps ? InvokeResult::Waiting : InvokeResult::Ready;
    }, kLimit, {}, 8));
  for (int i = 0; i < 15; ++i) all.push_back(Start(session, Waits, kLimit, false, std::make_shared<Runs>(small)));
  order->Seed(1);
  order->RunSteps(100);
  large = small = 0;
  order->RunSteps(4000);
  const int part = small * 100 / (large + small);
  // Now the large ones have nothing to do for a while.
  sleeps = true;
  order->RunSteps(1000);
  large = small = 0;
  order->RunSteps(1000);
  const bool all_threads = !large && small >= 1000 && order->waiting() == 8;
  for (const auto& query : all) query->Cancel();
  order->RunAll();
  CHECK(part >= 23 && part <= 27 && all_threads);
}

// A query with clearly more work than a lookup hardly ever gets by with a small part. To try would only cost the others time.
void ALargeOneDoesNotTry() {
  const auto begins_again = [](const std::string& sql) {
    StepByStep world(8 * kMiB);
    const auto before = SmallStart::begun_again.load();
    auto groups = QueryAccess::StartCollect(world.session->Sql(sql));
    world.order->RunSteps(1);
    const bool again = SmallStart::begun_again > before;
    groups.Cancel();
    world.order->RunAll();
    return again;
  };
  // Each row meets 40,000 others.
  CHECK(begins_again("SELECT a.v, count(*) AS n FROM large AS a JOIN large AS b ON a.v % 10 = b.v % 10 GROUP BY a.v"));
  CHECK(!begins_again(kGroups));
  // Nobody knows how long this one takes, so it tries.
  CHECK(!begins_again(kLong));
}

// The query gets all of its memory before its first step. All its contexts are woken for that. While one of them makes the small pipeline,
// another one can come, find nothing, and sleep. It must be woken then, so here two threads run the steps.
void TheMemoryComesAtOnce() {
  for (uint64_t seed = 0; seed < 500; ++seed) {
    StepByStep world(8 * kMiB);
    world.order->Seed(seed);
    auto lookup = QueryAccess::StartCollect(world.session->Sql(kLookup));
    world.large->Cancel();
    CHECK(world.runtime->stats().active_reserved_bytes == kLimit);
    world.order->RunAll(2);
    CHECK(lookup.WaitFor(0ms) && lookup.Finish().num_rows() == 1);
  }
}

// If all of its contexts run already, it goes on when it gets the whole. Otherwise it would do its work twice.
void WhoRunsOnAllThreadsGoesOn() {
  int went_on = 0;
  for (size_t steps = 0; steps < 10; ++steps) {
    StepByStep world(8 * kMiB, 1);
    auto groups = QueryAccess::StartCollect(world.session->Sql(kGroups));
    const auto again = SmallStart::begun_again.load();
    world.order->RunSteps(steps);
    const bool tries = SmallStart::begun_again == again && world.runtime->stats().active_reserved_bytes == kAll - 7 * kMiB;
    world.large->Cancel();
    world.order->RunAll();
    CHECK(World::Sums(groups.Finish()).SameRows(World::Made().expected[1]));
    if (!tries) continue;
    CHECK(SmallStart::begun_again == again);
    ++went_on;
  }
  CHECK(went_on > 1);
}

// The rows of a result never count as free, also if the caller comes late. As soon as they are there, they are the caller's, and when the
// last ones are, the query is over.
void AResultCountsBeforeTheCallerHasIt() {
  StepByStep world(8 * kMiB);
  const auto before = world.runtime->stats();
  {
    auto rows = QueryAccess::StartCollect(world.session->Sql(kSomeRows));
    world.order->RunAll();
    CHECK(rows.WaitFor(0ms));
    const auto there = world.runtime->stats();
    const auto table = rows.Finish();
    CHECK(there.held_bytes - before.held_bytes == rows.HandedOver() && rows.HandedOver() >= table.num_rows() * sizeof(int64_t));
    CHECK(there.active_reserved_bytes == before.active_reserved_bytes);
    CHECK(world.runtime->stats().held_bytes == there.held_bytes);
  }
  for (const auto& sql : {kLookup, kSomeRows}) {
    auto stream = world.session->Sql(sql).Stream();
    uint64_t rows = 0;
    for (bool more = true; more;) {
      world.order->RunAll();
      const auto there = world.runtime->stats();
      const auto batch = stream.Next();
      more = batch.has_value();
      rows += more ? batch->num_rows() : 0;
      const auto taken = world.runtime->stats();
      if (more) CHECK(taken.held_bytes == there.held_bytes && there.held_bytes - before.held_bytes >= batch->num_rows() * sizeof(int64_t));
      // The last ones are there, and nobody has taken them.
      if (sql == kLookup) CHECK(there.active_reserved_bytes == before.active_reserved_bytes);
    }
    world.order->RunAll();
    CHECK(rows && world.runtime->stats().active_reserved_bytes == before.active_reserved_bytes && world.runtime->stats().held_bytes == before.held_bytes);
  }
}

// Each of them may use nearly all of the memory. Both try with a small part, and then only one after the other can go on. So while a query
// waits it must not keep anything that the other one needs.
void TwoThatWantAllOfTheMemory() {
  const std::string sql = "SELECT count(*) AS n FROM (" + kGroups + ")";
  const auto expected = World::Sums(World().session.Sql(sql).Collect());
  StepByStep world(8 * kMiB);
  const auto reserved = [&] { return world.runtime->stats().active_reserved_bytes; };
  const auto before = reserved();
  // There is room for both small parts beside one of them, and for the first result, which the caller holds for a moment.
  constexpr uint64_t limit = kAll - 4 * kMiB;
  auto first = QueryAccess::StartCollect(world.session->Sql(sql), {.memory_limit = limit});
  auto second = QueryAccess::StartCollect(world.session->Sql(sql), {.memory_limit = limit});
  CHECK(reserved() == before + 2 * kMiB);
  world.order->RunAll();
  CHECK(!first.WaitFor(0ms) && !second.WaitFor(0ms) && reserved() == before);
  world.End();
  for (auto* one : {&first, &second}) {
    world.order->RunAll();
    CHECK(one->WaitFor(0ms) && World::Sums(one->Finish()).SameRows(expected));
  }
}

// Small results that nobody reads leave room for an older query that still waits, too. Each of them takes less than 1 MiB, and all of them
// more than 2.
void SmallStreamsLeaveRoomForAnOlderQuery() {
  StepByStep world(8 * kMiB);
  const auto reserved = [&] { return world.runtime->stats().active_reserved_bytes; };
  const auto older = Start(*world.session, Waits, kAll - 2 * kMiB, false);
  const auto before = reserved();
  std::vector<ResultStream> small;
  for (int i = 0; i < 8; ++i) {
    small.push_back(world.session->Sql(kSomeRows).Stream());
    world.order->RunAll();
  }
  CHECK(std::ranges::count_if(small, [](auto& one) { return one.WaitFor(0ms); }) > 1 && reserved() > before);
  world.End();
  CHECK(reserved() >= kAll - 2 * kMiB);  // The older one has begun.
  older->Cancel();
  for (auto& one : small) CHECK(world.order->TakeAll(one) > 0);
}

// The caller has thrown two batches away, and does not take the others yet. Then nobody keeps the first two.
void ABatchThatIsGoneIsGone() {
  StepByStep world(8 * kMiB);
  const auto held = [&] { return world.runtime->stats().held_bytes; };
  const auto before = held();
  auto stream = world.session->Sql(kSomeRows).Stream();
  world.order->RunAll();
  auto first = stream.Next();
  world.order->RunAll();
  const auto both = held();
  first.reset();
  CHECK(before < held() && held() < both);
  auto second = stream.Next();
  CHECK(second && held() > before);
  second.reset();
  CHECK(held() == before);
  CHECK(world.order->TakeAll(stream) > 0);
}

// What the program keeps counts against the limit of a query that begins, and not only against what it reserves. So no small query begins
// beside an older one that could then not begin any more, whether that waits or still tries.
void ResultsAreNotInTheWayOfAnOlderLimit() {
  for (const bool stream : {false, true}) for (const bool older_tries : {false, true}) {
    StepByStep world(8 * kMiB);
    const auto held = world.runtime->stats().held_bytes;
    const auto older = RuntimeAccess::Start(RuntimeAccess::Bind(*world.session), Waits, kAll - held, {}, 1, 64 * kMiB, false, {}, SIZE_MAX, nullptr, 0, false, {}, true,
                                            {}, older_tries ? std::make_shared<Tries>() : nullptr);
    std::optional<Collection> table;
    std::optional<ResultStream> rows;
    if (stream) rows = world.session->Sql(kLookup).Stream();
    else table = QueryAccess::StartCollect(world.session->Sql(kLookup));
    world.order->RunAll();
    world.End();
    // It has not failed, and has all of its memory.
    const bool good = !older->WaitFor(0ms) && world.runtime->stats().active_reserved_bytes >= 64 * kMiB;
    const auto got = stream ? rows->Next()->num_rows() : table->Finish().num_rows();
    older->Cancel();
    world.order->RunAll();
    CHECK(good && got == 1);
  }
}

// Rows that nobody has fetched go when the result is closed, also if the query was over long before. The handle can live on.
void AClosedResultKeepsNothing() {
  StepByStep world(8 * kMiB);
  const auto held = world.runtime->stats().held_bytes;
  auto stream = world.session->Sql(kLookup).Stream();
  auto table = QueryAccess::StartCollect(world.session->Sql(kLookup));
  world.order->RunAll();
  CHECK(world.runtime->stats().held_bytes > held);
  stream.Close();
  table.Close();
  CHECK(world.runtime->stats().held_bytes == held);
}

// It comes to its end just when it has to stop for another query. A table goes to the caller, and then it is out of the way. The rows of
// a stream could stay for ever, so it has to begin again.
struct EndsLate final : SmallBeginning {
  std::optional<bool> may_end;
  Invocation Begin(Invocation whole, uint64_t) override {
    return [this, whole = std::move(whole)](QueryState& query, size_t context) {
      if (may_end) return *may_end ? InvokeResult::Finished : whole(query, context);
      if (!query.MustBeginAgain()) return InvokeResult::Waiting;
      if (!*(may_end = query.EndSmallStart())) query.BeginAgain();
      return InvokeResult::Ready;
    };
  }
};
void AStreamThatHasToStopCannotEnd() {
  for (const bool stream : {false, true}) {
    StepByStep world(8 * kMiB);
    const auto ends = std::make_shared<EndsLate>();
    const auto small = Start(*world.session, Waits, kLimit, stream, ends);
    world.order->RunAll();
    CHECK(!ends->may_end);
    // There is not enough for the whole of the small one, but for this one if the small part is free.
    const auto other = Start(*world.session, Waits, 8 * kMiB, false);
    world.order->RunAll();
    CHECK(ends->may_end == !stream);
    CHECK(world.runtime->stats().active_reserved_bytes == kAll - world.runtime->stats().held_bytes);  // The other one has its memory.
    for (const auto& query : {small, other}) query->Cancel();
    world.order->RunAll();
  }
}

// Whoever cancels a query by its token need not wait for anybody, and neither need those behind it: it gives its small part back while it
// tries, its place once it waits to begin again, and it can no longer be in the way of a query for which it has to stop.
//
// The token tells the query by a callback. With `late`, another callback comes first, and the query has to end before it is told: whoever
// gives out memory looks at the token.
void ATokenCancelsItWhereverItIs() {
  enum class At { Tries, WaitsAgain, HasToStop };
  for (const bool stream : {false, true}) for (const bool late : {false, true}) for (const auto at : {At::Tries, At::WaitsAgain, At::HasToStop}) {
    StepByStep world(8 * kMiB);
    const auto reserved = [&] { return world.runtime->stats().active_reserved_bytes; };
    const auto before = reserved();
    quixote::CancelSource source;
    const auto query = world.session->Sql(kGroups);
    std::optional<Collection> groups;
    std::optional<ResultStream> rows;
    if (stream) rows = query.Stream({.cancel = source.token()});
    else groups = QueryAccess::StartCollect(query, {.cancel = source.token()});
    if (at == At::WaitsAgain) world.order->RunAll();
    else CHECK(world.order->RunSteps(1) == 1);
    CHECK(reserved() == before + (at == At::WaitsAgain ? 0 : kMiB));
    std::shared_ptr<QueryState> other;
    const auto come = [&] { other = Start(*world.session, Waits, 8 * kMiB, false); };
    if (at == At::HasToStop) {
      come();
      CHECK(reserved() == before + kMiB);  // It waits until the small part is free.
    }
    const auto has_ended = [&] {
      world.order->RunAll();
      return stream ? rows->WaitFor(0ms) : groups->WaitFor(0ms);
    };
    bool in_time = false;
    const auto comes_first = source.token().OnCancel([&] {  // The last callback that is registered is the first to run.
      if (!late) return;
      if (!other) come();
      in_time = has_ended() && reserved() == before + 8 * kMiB;
    });
    source.Cancel();
    CHECK(in_time == late && has_ended());
    if (!other) {
      CHECK(reserved() == before);
      come();
    }
    CHECK(reserved() == before + 8 * kMiB);
    try {
      stream ? (void)rows->Next() : (void)groups->Finish();
      CHECK(false);
    } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
    other->Cancel();
    world.order->RunAll();
    CHECK(reserved() == before);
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
  CHECK(StillWaits(lookup) && !all.HasBegun());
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

// A source that is asked for rows and never waits itself. This one always has some.
class PolledTable final : public PollBatchSource {
 public:
  explicit PolledTable(Table table) : table_(std::move(table)) {}
  const Schema& schema() const override { return table_.schema(); }
  BatchPoll PollNext(SourceWake) override {
    if (next_ == table_.batches().size()) return BatchEnd{};
    return table_.batches()[next_++];
  }
  void RequestCancel() noexcept override {}

 private:
  const Table table_;
  size_t next_ = 0;
};

// These cannot run twice, or show what one run has done.
void SomeWaitForAllOfTheirMemory() {
  World world;
  const auto table = world.session.Sql("SELECT * FROM t").Collect();
  world.session.RegisterQuery("once", world.session.FromSource(std::make_shared<BatchesSource>(table)));
  world.session.RegisterQuery("polled", world.session.FromSource(std::make_shared<PolledTable>(table)));
  auto large = world.Fill(8 * kMiB);
  auto source = QueryAccess::StartCollect(world.session.Sql("SELECT v FROM once WHERE k = 500"));
  auto polled = QueryAccess::StartCollect(world.session.Sql("SELECT v FROM polled WHERE k = 500"));
  auto profile = QueryAccess::StartCollect(world.session.Sql(kLookup), {.profile = true});
  CHECK(StillWaits(source) && StillWaits(polled) && StillWaits(profile));
  large.clear();
  CHECK(World::Sums(source.Finish()).SameRows(world.expected[0]));
  CHECK(World::Sums(polled.Finish()).SameRows(world.expected[0]));
  const auto profiled = profile.Finish();
  CHECK(World::Sums(profiled).SameRows(world.expected[0]) && profiled.profile()->peak_reserved_bytes >= kLimit);
}

// Large queries come and go while threads run small ones and others that need more. All of them end, with the right rows.
void ManyThreads(size_t threads, uint64_t limit, int each) {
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
      for (int i = 0; i < each; ++i) {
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

// With two numbers, only the random histories with the seeds between them.
int main(int argc, char** argv) {
  try {
    if (argc == 3) {
      IdleTimeSettings().look = 0;
      for (auto seed = std::stoul(argv[1]); seed < std::stoul(argv[2]); ++seed) SmallPartsDelayNobody(static_cast<uint32_t>(seed));
      return 0;
    }
    if (argc == 2) {  // "quarters", with larger queries
      RUN(FourThatNeedNearlyAQuarter());
      return 0;
    }
    RUN(ALookupRunsBesideLargeQueries());
    RUN(WhoNeedsMoreBeginsAgain());
    RUN(AnOpenSmallResultKeepsLittle());
    RUN(TheOldestGetsTheMemory());
    RUN(TheSmallPipelineDoesNotDecideForTheRealOne());
    RUN(SmallStreamsLeaveRoomForOlderOnes());
    RUN(StreamsCountBeforeTheyRun());
    RUN(AQueryThatStillTriesCountsToo());
    RUN(AYoungerOneDoesNotOvertake());
    RUN(AnOlderOneThatTriesIsNotInTheWay());
    RUN(AStreamGetsItsMemoryBack());
    RUN(TheUsualOnesLeaveRoom());
    RUN(AStreamLendsForThatRoom());
    RUN(TheProgramCanWaitForTheFourth());
    RUN(StreamsGoOnInTheOrderInWhichTheyBegan());
    RUN(NobodyStopsForAFewBytes());
    RUN(ThoseThatTryGetAQuarterOfTheThreads());
    RUN(ALargeOneDoesNotTry());
    RUN(TheMemoryComesAtOnce());
    RUN(WhoRunsOnAllThreadsGoesOn());
    RUN(AResultCountsBeforeTheCallerHasIt());
    RUN(TwoThatWantAllOfTheMemory());
    RUN(SmallStreamsLeaveRoomForAnOlderQuery());
    RUN(ABatchThatIsGoneIsGone());
    RUN(ResultsAreNotInTheWayOfAnOlderLimit());
    RUN(AClosedResultKeepsNothing());
    RUN(AStreamThatHasToStopCannotEnd());
    RUN(ATokenCancelsItWhereverItIs());
    RUN(ALongOneGetsAllOfItsMemory());
    RUN(SmallOnesAreNotInTheWayOfALargeOne());
    RUN(AnErrorComesAtOnce());
    RUN(ItCanBeCancelledAtAnyTime());
    RUN(SomeWaitForAllOfTheirMemory());
    RUN(ManyThreads(8, kLimit, 8));
    // Each of these waits for long, because the large ones are smaller and pass it.
    RUN(ManyThreads(2, kAll / 2, 2));
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
