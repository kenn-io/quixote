// SPDX-License-Identifier: MIT
// The branches of a UNION ALL run at the same time if the step above takes the rows in any order. The scans here count how many of
// them are open, and can wait for each other.
#include "array_fixture.h"
#include "check.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "scan.h"
#include "test_platform.h"
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr size_t kThreads = 4;
constexpr uint64_t kLimit = 512 << 20;  // With less for each thread, one branch runs after the other.

// What the scans of a query have done so far.
struct Seen {
  std::atomic<int> open{0}, most{0}, opened{0};
  bool reads_end_at_once = false;  // Then a context has to take what it has read before it begins another read.
  std::array<std::atomic<bool>, kThreads> unread{};
};

// Gives a batch with the same number `rows` times, after a read of nothing. As with a small file, only one context finds
// something there, and it calls itself 0.
struct SmallScan : ScanPlan {
  Schema fields{{{"x", Type::Int64, false, {}}}, {}};
  int64_t number = 0;
  uint64_t rows = 100;
  std::shared_ptr<Seen> seen;
  std::function<void()> on_read{};

  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return rows; }
  bool CountsReaders() const override { return true; }

  struct State : ScanState {
    const SmallScan& plan;
    std::shared_ptr<QueryBudget> budget;
    int step = 0;
    std::optional<Batch> batch;
    State(const SmallScan& scan, std::shared_ptr<QueryBudget> memory) : plan(scan), budget(std::move(memory)) {
      ++plan.seen->opened;
      const auto open = ++plan.seen->open;
      for (int most = plan.seen->most; most < open && !plan.seen->most.compare_exchange_weak(most, open);) {}
    }
    ~State() override { --plan.seen->open; }
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t> selection) override {
      auto column = GatherColumn(budget, plan.fields.fields[0], Columns(*batch)[0], selection);
      batch = MakeBatch(budget, plan.fields, selection.size(), {&column, 1});
      return {Columns(*batch), true};
    }
    ScanResult Next(QueryState& query, size_t index, uint64_t, ScanWork&) override {
      if (index) return {ScanStatus::Finished, {}, 0};
      const auto context = RunningContext(index);
      if (!step++) {
        query.StartIO(context, [] {});
        if (plan.seen->reads_end_at_once) {
          while (query.HasOutstandingIO(context)) std::this_thread::yield();
          CHECK(!plan.seen->unread.at(context).exchange(true));
        }
        return {.status = ScanStatus::Waiting, .columns = {}, .rows = 0, .ordinal = 0, .first_in_group = true};
      }
      if (step > 2) return {ScanStatus::Finished, {}, 0};
      plan.seen->unread.at(context) = false;
      if (plan.on_read) plan.on_read();
      auto data = MutableBuffer::Allocate(budget, plan.rows * sizeof(int64_t));
      for (uint64_t i = 0; i < plan.rows; ++i) std::memcpy(data.data() + i * sizeof(int64_t), &plan.number, sizeof(int64_t));
      Column column{std::move(data).Freeze(), {}, 0};
      batch = MakeBatch(budget, plan.fields, plan.rows, {&column, 1});
      return {.status = ScanStatus::Ready, .columns = Columns(*batch), .rows = plan.rows, .ordinal = 0, .last_in_group = true};
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection&, size_t, std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(*this, std::move(budget));
  }
};

struct Fixture {
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({kThreads, 2, 2 * kLimit});
  Session session{runtime, kLimit};
  std::shared_ptr<Seen> seen = std::make_shared<Seen>();

  Query Scan(int64_t number, std::function<void()> on_read = {}) const {
    auto scan = std::make_shared<SmallScan>();
    scan->number = number;
    scan->seen = seen;
    scan->on_read = std::move(on_read);
    return QueryAccess::Make(session, std::make_shared<Input>(std::static_pointer_cast<ScanPlan>(scan)));
  }
  // The scans of the numbers from 1 to `count`, each after `step`.
  Query Union(int count, const std::function<Query(Query)>& step = {}, const std::function<void(int)>& on_read = {}) const {
    std::optional<Query> all;
    for (int i = 1; i <= count; ++i) {
      auto one = Scan(i, on_read ? std::function<void()>([on_read, i] { on_read(i); }) : nullptr);
      if (step) one = step(one);
      all = all ? all->UnionAll(one) : one;
    }
    return *all;
  }
  void CheckAllFreed() const { CHECK(seen->open == 0 && runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0); }
};

int64_t Total(const Query& rows) { return Values(rows.Select({Col("x").Sum().Cast(Type::Int64).Alias("s")}).Collect()).at(0).value(); }

// Each of the first scans waits until all of them have begun. One after the other, they would wait for ever, so they give up.
void RunAtTheSameTime() {
  const Fixture fixture;
  std::atomic<size_t> begun{0};
  std::atomic<bool> alone{false};
  const auto wait = [&](int) {
    ++begun;
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (begun < kThreads && !alone) {
      if (std::chrono::steady_clock::now() > end) alone = true;
      std::this_thread::yield();
    }
  };
  CHECK(Total(fixture.Union(12, {}, wait)) == 100 * 78);
  CHECK(!alone);
  fixture.CheckAllFreed();
}

// A read can end before the context that began it looks whether it still runs. The context has to take the rows then, and not
// begin with the next file, because nobody else can go on with the first one.
void OneReadAfterTheOther() {
  const Fixture fixture;
  fixture.seen->reads_end_at_once = true;
  CHECK(Total(fixture.Union(50)) == 100 * 1275);
  fixture.CheckAllFreed();
}

// Every thread has at most one open, so the memory does not grow with the number of branches.
void NoMoreThanThreads() {
  const Fixture fixture;
  CHECK(Total(fixture.Union(200)) == 100 * 20100);
  CHECK(fixture.seen->opened == 200 && fixture.seen->most <= int(kThreads));
  // Steps between the scans and the union, and between the union and the step that needs no order.
  const auto doubled = [](const Query& query) { return query.Filter(Col("x").Greater(Lit(int64_t{10}))).Select({Col("x").Add(Col("x")).Alias("x")}); };
  CHECK(Total(fixture.Union(50, doubled).Filter(Col("x").Less(Lit(int64_t{50})))) == 100 * 2 * (24 * 25 / 2 - 55));
  CHECK(fixture.seen->most <= int(kThreads));
  fixture.CheckAllFreed();
}

// A branch that holds groups or the rows of a join is the only one that is open, also among others.
void ThoseWithMemoryRunAlone() {
  const Fixture fixture;
  const auto grouped = [](const Query& query) { return query.GroupBy({Col("x")}, {CountRows().Alias("c")}).Select({Col("x")}); };
  CHECK(Total(fixture.Union(20, grouped)) == 210);
  CHECK(fixture.seen->opened == 20 && fixture.seen->most == 1);
  CHECK(Total(fixture.Union(20).UnionAll(fixture.Union(3, grouped)).UnionAll(fixture.Union(20))) == 100 * 210 + 6 + 100 * 210);
  // One union in a branch of another.
  CHECK(Total(fixture.Union(6).UnionAll(grouped(fixture.Union(30))).UnionAll(fixture.Union(6))) == 100 * 21 + 465 + 100 * 21);
  fixture.CheckAllFreed();
}

// These see in which order the rows come, or need only the first ones.
void OneAfterTheOther() {
  {
    const Fixture fixture;
    const auto rows = Values(fixture.Union(12).Collect());
    CHECK(rows.size() == 1200);
    for (size_t i = 0; i < rows.size(); ++i) CHECK(rows[i] == int64_t(i / 100 + 1));
    CHECK(fixture.seen->most == 1);
  }
  {
    const Fixture fixture;
    CHECK(Values(fixture.Union(12).Limit(3).Collect()) == (std::vector<Cell>{1, 1, 1}) && fixture.seen->opened == 1);
    CHECK(Total(fixture.Union(12).Filter(Col("x").Greater(Lit(int64_t{1}))).Limit(3)) == 6 && fixture.seen->opened == 3);
  }
  {
    // Of rows that tie, the first one counts.
    Fixture fixture;
    fixture.session.RegisterQuery("t", fixture.Union(12));
    for (int i = 0; i < 5; ++i) CHECK(Values(fixture.session.Sql("SELECT arg_max(x, x // 100) FROM t").Collect()) == (std::vector<Cell>{1}));
    CHECK(fixture.seen->most == 1);
  }
}

// The scans of a union on the side of a join that waits for the other side do not begin before that is there.
void WaitForAJoin() {
  const Fixture fixture;
  std::atomic<int> early{0};
  const auto other = fixture.Scan(3, [&] { early += fixture.seen->opened - 1; });
  const auto joined = fixture.Union(12).Join(other.Distinct(), {"x"}, {"x"});
  CHECK(Total(joined.Select({Col("x")})) == 300 && early == 0 && fixture.seen->opened == 13);
  fixture.CheckAllFreed();
}

// An error in one of them ends the others, and so does a step that needs no more rows.
void ErrorsEndAll() {
  const Fixture fixture;
  for (const int bad : {1, 7, 40}) {
    std::string message;
    try { (void)Total(fixture.Union(40, {}, [&](int number) { if (number == bad) throw EngineError(ErrorCode::IO, "no such page"); })); }
    catch (const EngineError& error) { message = error.what(); }
    CHECK(message.find("no such page") != std::string::npos);
    fixture.CheckAllFreed();
  }
  const auto nothing = fixture.Scan(1).Filter(Col("x").Greater(Lit(int64_t{5})));
  CHECK(fixture.Union(40).Join(nothing, {"x"}, {"x"}).GroupBy({Col("x")}, {CountRows().Alias("c")}).Collect().num_rows() == 0);
  fixture.CheckAllFreed();
}
}  // namespace

int main() {
  RunAtTheSameTime();
  OneReadAfterTheOther();
  NoMoreThanThreads();
  ThoseWithMemoryRunAlone();
  OneAfterTheOther();
  WaitForAJoin();
  ErrorsEndAll();
}
