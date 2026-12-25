// SPDX-License-Identifier: MIT
// Queries with many stages. A thread that looks for work has to find the few that can run, and must not sleep while
// there is something that only it can do. A lost wake-up shows as a test that hangs.
#include <atomic>
#include <filesystem>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "chosen_order.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
using Cells = std::vector<Cell>;
const Schema kNumbers{{{"x", Type::Int64, false, {}}}, {}};

struct Fixture {
  explicit Fixture(size_t threads) : runtime(MakeTestRuntime({threads, 2, 512 << 20})), session(runtime, 128 << 20) {}
  // A table with these numbers.
  Query Of(Cells x) const { return session.FromTable(Table::FromBatches(kNumbers, {FixtureBatch(kNumbers, {std::move(x)})})); }
  Table Run(const std::string& sql) { return session.Sql(sql).Collect(); }
  std::shared_ptr<Runtime> runtime;
  Session session;
};
constexpr size_t kThreads[] = {1, 4, 32};

Query Union(const std::vector<Query>& arms, size_t begin, size_t end) {
  if (end - begin == 1) return arms[begin];
  const auto middle = (begin + end) / 2;
  return Union(arms, begin, middle).UnionAll(Union(arms, middle, end));
}
Query Union(const std::vector<Query>& arms) { return Union(arms, 0, arms.size()); }
Cells From(int64_t first, size_t count) {
  Cells numbers(count);
  std::iota(numbers.begin(), numbers.end(), first);
  return numbers;
}

// So many groups that they do not fit into the memory of a query.
const std::string kManyGroups = "SELECT k, count(*) AS n FROM (SELECT i * 7 % 20000 AS k FROM generate_series(1, 20000) AS s(i)) GROUP BY k";

// Gives one batch for each call of `next` until it returns nothing.
class Feed : public BatchSource {
 public:
  explicit Feed(std::function<std::optional<Batch>(int)> next) : next_(std::move(next)) {}
  const Schema& schema() const override { return kNumbers; }
  std::optional<Batch> Next() override { return next_(calls_++); }
  void RequestCancel() noexcept override {}

 private:
  const std::function<std::optional<Batch>(int)> next_;
  int calls_ = 0;
};
Query FeedOf(const Session& session, std::function<std::optional<Batch>(int)> next) {
  return session.FromSource(std::make_shared<Feed>(std::move(next)));
}

// The arms keep their order, whether an arm has rows, none, a filter or a step of its own.
void ArmsInOrder() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::vector<Query> arms;
    Cells expected;
    for (int64_t i = 0; i < 100; ++i) {
      const size_t rows = i % 5;
      auto arm = f.Of(From(10 * i, rows));
      if (i % 3 == 0) arm = arm.Filter(Col("x").Greater(Lit(int64_t{10 * i})));
      if (i % 7 == 0) arm = arm.Sort({{"x"}});
      if (i % 11 == 0) arm = arm.Select({Col("x").Sum().Alias("x")}).Filter(Col("x").IsNotNull());
      const size_t first = i % 3 == 0 ? 1 : 0;
      if (i % 11 == 0) {
        int64_t sum = 0;
        for (size_t r = first; r < rows; ++r) sum += 10 * i + r;
        if (rows > first) expected.push_back(sum);
      } else {
        for (size_t r = first; r < rows; ++r) expected.push_back(10 * i + r);
      }
      arms.push_back(arm);
    }
    CHECK(Values(Union(arms).Collect()) == expected);
  }
}

// Unions inside the arms of a union, on both sides of a join, and below a grouping.
void UnionsInUnions() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::vector<Query> outer;
    for (int64_t i = 0; i < 40; ++i) {
      std::vector<Query> left, right;
      for (int64_t j = 0; j < 6; ++j) {
        left.push_back(f.Of(From(100 * j, 20)));
        right.push_back(f.Of(From(100 * j + 10, 20)));
      }
      const auto joined = Union(left).Join(Union(right), {"x"}, {"x"});
      std::vector<Query> parts{joined.Select({Col("x")}), Union(left).Distinct(), Union(right).Sort({{"x"}}).Limit(5)};
      outer.push_back(Union(parts).Select({CountRows().Alias("x")}));
    }
    // 10 numbers of each of 6 pairs match, 120 are distinct, and 5 are left by the limit.
    CHECK(Values(Union(outer).Collect()) == Cells(40, 60 + 120 + 5));
  }
}

// Each arm holds a union whose arms hold unions, with a step in between that keeps them apart. The inner arms close at
// other times than those around them, and the last arm of one level ends together with that of the next.
void ThreeLevels() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    int64_t next = 0;
    const std::function<Query(int)> level = [&](int depth) {
      std::vector<Query> arms;
      for (int i = 0; i < 7; ++i) {
        if (depth == 0 || i == 3) {
          arms.push_back(f.Of(From(next, 3)));
          next += 3;
        } else {
          arms.push_back(level(depth - 1).Filter(Col("x").GreaterEqual(Lit(int64_t{0}))));
          if (i % 2) arms.back() = arms.back().Sort({{"x"}});
        }
      }
      return Union(arms);
    };
    const auto query = level(2);
    CHECK(Values(query.Collect()) == From(0, next));
    CHECK(Values(query.Limit(next / 2).Collect()) == From(0, next / 2));
  }
}

void GroupingSets() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    f.session.Execute("CREATE TABLE t AS SELECT i % 2 AS a, i % 3 AS b, i % 4 AS c, i % 5 AS d, i % 6 AS e, i AS n"
                      " FROM generate_series(1, 60) AS s(i); CREATE TABLE names AS SELECT i AS n, i % 10 AS m FROM generate_series(1, 60) AS s(i)");
    // Each of 32 sets counts all rows once, and has its own joins.
    const auto sets = f.Run("SELECT CAST(sum(c1) AS BIGINT), CAST(sum(c2) AS BIGINT) FROM (SELECT count(*) AS c1, sum(m) AS c2 FROM t JOIN names ON t.n = names.n"
                            " GROUP BY CUBE (a, b, c, d, e))");
    CHECK(Values(sets, 0) == Cells{32 * 60} && Values(sets, 1) == Cells{32 * 6 * 45});
  }
}

// One part that several arms read is computed once, before the first of them.
void ASharedPart() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::string sql = "WITH part AS (SELECT i % 20 AS k, count(*) AS n FROM generate_series(1, 200) AS s(i) GROUP BY 1) ";
    for (int i = 0; i < 20; ++i)
      sql += std::string(i ? " UNION ALL " : "") + "SELECT sum(n) AS n FROM part WHERE k >= " + std::to_string(i);
    int64_t expected = 0;
    for (int i = 0; i < 20; ++i) expected += (20 - i) * 10;
    CHECK(Values(f.Run("SELECT CAST(sum(n) AS BIGINT) FROM (" + sql + ")")) == Cells{expected});
  }
}

// A limit ends in the first arm, in the middle of one, at its end, and never.
void Limits() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::vector<Query> arms;
    for (int64_t i = 0; i < 30; ++i) arms.push_back(f.Of(From(10 * i, 10)));
    const auto all = Union(arms);
    for (const size_t limit : {0, 3, 10, 123, 150, 299, 300, 400}) {
      const auto rows = std::min<size_t>(limit, 300);
      CHECK(Values(all.Limit(limit).Collect()) == From(0, rows));
      // With a step in between, the limit stops the arms from outside.
      CHECK(all.Filter(Col("x").GreaterEqual(Lit(int64_t{0}))).Sort({{"x"}}).Limit(limit).Collect().num_rows() == rows);
      std::vector<Query> twice{all.Limit(limit), all.Limit(5)};
      CHECK(Union(twice).Collect().num_rows() == rows + 5);
    }
  }
}

// While an arm reads from outside, its thread has nothing to do and comes back when the read has ended.
void ArmsThatRead() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::vector<Query> arms;
    Cells expected;
    for (int64_t i = 0; i < 100; ++i) {
      arms.push_back(FeedOf(f.session, [i](int call) -> std::optional<Batch> {
        if (call == i % 4) return {};
        return FixtureBatch(kNumbers, {From(100 * i + 10 * call, 3)});
      }));
      for (int64_t call = 0; call < i % 4; ++call)
        for (int64_t r = 0; r < 3; ++r) expected.push_back(100 * i + 10 * call + r);
    }
    CHECK(Values(Union(arms).Collect()) == expected);
  }
}

// Arms that read temporary files, which a thread does while others go on.
void ArmsThatSpill() {
  for (const auto threads : kThreads) {
    const auto runtime = MakeTestRuntime({.cpu_threads = threads, .io_threads = 2, .memory_limit = 16 << 20,
                                          .spill_directory = std::filesystem::temp_directory_path(), .max_spill_bytes = 64 << 20});
    Session session(runtime, 1 << 20);
    std::string sql;
    for (int i = 0; i < 3; ++i) sql += std::string(i ? " UNION ALL " : "") + "SELECT count(*) AS n FROM (" + kManyGroups + ")";
    CHECK(Values(session.Sql(sql).Collect()) == Cells(3, 20000));
    CHECK(runtime->stats().total_spilled_bytes > 0);
  }
}

// Each round of a recursion has its own stages, here with a union.
void Recursion() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    const auto table = f.Run("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + d FROM r, (SELECT 1 AS d UNION ALL SELECT 2 UNION ALL SELECT 3) AS s"
                             " WHERE n < 12) SELECT count(*), CAST(sum(n) AS BIGINT) FROM r");
    CHECK(Values(table, 0) == Values(Fixture(1).Run("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + d FROM r, (VALUES (1), (2), (3)) AS s(d)"
                                                   " WHERE n < 12) SELECT count(*) FROM r")));
  }
}

// An arm in the middle fails, or somebody cancels while it runs. The query ends, and nothing of it is left.
void TheMiddleArmFails() {
  for (const auto threads : kThreads) {
    for (int run = 0; run < 20; ++run) {
      for (const bool cancel : {false, true}) {
        Fixture f(threads);
        std::vector<Query> arms;
        for (int64_t i = 0; i < 60; ++i) {
          auto arm = f.Of(From(i, 50)).GroupBy({Col("x")}, {CountRows().Alias("n")}).Select({Col("x")});
          if (i == 3 * run % 60)
            arm = FeedOf(f.session, [&f, cancel](int call) -> std::optional<Batch> {
              if (call == 0) return FixtureBatch(kNumbers, {{1}});
              if (!cancel) throw std::out_of_range("this arm is broken");
              f.session.Cancel();
              return {};
            });
          arms.push_back(arm);
        }
        bool failed = false;
        try { (void)Union(arms).Collect(); }
        catch (const std::out_of_range&) { failed = !cancel; }
        catch (const EngineError& error) { failed = cancel && error.code() == ErrorCode::Cancelled; }
        CHECK(failed);
        CHECK(f.runtime->stats().working_live_bytes == 0);
      }
    }
  }
}

// The first thread that comes to this scan starts a read that lasts, and then waits for it like any scan. With `fails` it
// starts the read when the others have had enough of the rows, and fails in the same step.
struct ScanThatReads : ScanPlan {
  ScanThatReads(Batch rows, ChosenOrder& order, bool fails) : rows(std::move(rows)), order(order), fails(fails) {}
  const Schema& schema() const override { return rows.schema(); }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(*this);
  }
  struct State : ScanState {
    explicit State(const ScanThatReads& plan) : plan(plan) {}
    ~State() override { plan.gone = true; }
    ScanResult Next(QueryState& query, size_t context, uint64_t, ScanWork&) override {
      if (!plan.comes.exchange(true)) {
        if (plan.fails) plan.order.WaitUntilAlone();
        query.StartIO(context, [&plan = plan] {
          plan.reads.count_down();
          plan.release.wait();
          plan.gone_in_read = plan.gone.load();
        });
        plan.reads.wait();  // The runtime does not begin a read for a query that has failed.
        if (plan.fails) throw EngineError(ErrorCode::IO, "no memory for the rows");
        return {ScanStatus::Waiting, {}, 0, 0};
      }
      if (given.exchange(true)) return {ScanStatus::Finished, {}, 0, 0};
      column = Columns(plan.rows)[0];
      return {ScanStatus::Ready, {&column, 1}, plan.rows.num_rows(), 0};
    }
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override { throw std::runtime_error("not asked for"); }
    const ScanThatReads& plan;
    std::atomic<bool> given{false};
    Column column;
  };
  const Batch rows;
  ChosenOrder& order;
  const bool fails;
  mutable std::atomic<bool> comes{false}, gone{false}, gone_in_read{false};
  mutable std::latch reads{1}, release{1};
};

// The state that a read uses stays until the read has ended, also if a limit has stopped its stage or ended its arm.
void AReadKeepsItsState() {
  const auto in = [](const Query& rows, const Query& others) { return rows.Join(others, {"x"}, {"x"}, JoinType::LeftSemi); };
  // Gives `row` before it needs `part`. That is read twice, so it runs once and in front of the others.
  const auto row_first = [&](const Query& row, const Query& part, const Query& one) {
    return in(row.UnionAll(in(in(row, part), part)), one).Limit(1);
  };
  const std::function<Query(const Query&, const Query&)> queries[]{
      // The limit has all its rows from the scan. It ends the outer arm, and with it the inner union.
      [](const Query& scan, const Query& one) { return scan.UnionAll(one).Limit(10).UnionAll(one); },
      [&](const Query& scan, const Query& one) { return row_first(one, QueryAccess::ReadWhole(scan.Distinct()), one).UnionAll(one); },
      // The round gives a row that is there already. So the recursion ends, and the part with it.
      [&](const Query& scan, const Query& one) {
        return QueryAccess::Iterate(one, [&](const Query& working) { return row_first(working, QueryAccess::ReadWhole(scan.Distinct()), one); }, true);
      }};
  for (const auto& query : queries) {
    for (const bool fails : {false, true}) {
      int reads = 0;
      for (uint64_t seed = 0; seed < 40; ++seed) {
        auto [runtime, order] = ChosenOrder::Make({3, 1, 512 << 20});
        order->Seed(seed);
        Session session(runtime, 128 << 20);
        const auto plan = std::make_shared<ScanThatReads>(FixtureBatch(kNumbers, {From(1, 10)}), *order, fails);
        const auto scan = QueryAccess::Make(session, std::make_shared<Input>(std::shared_ptr<ScanPlan>(plan)));
        const auto one = session.FromTable(Table::FromBatches(kNumbers, {FixtureBatch(kNumbers, {From(100, 1)})}));
        auto stream = query(scan, one).Select({CountRows().Alias("x")}).Stream();
        order->RunAll(2);
        const bool read = plan->reads.try_wait(), gone = plan->gone;
        session.Cancel();
        order->RunAll();
        plan->release.count_down();
        stream.Close();
        reads += read;
        CHECK(!read || (!gone && !plan->gone_in_read));
        CHECK(plan->gone || !plan->comes);
      }
      CHECK(reads > 0);
    }
  }
}

// A thread that searches for work does not go through the arms that are closed.
void ClosedArmsAreNotVisited() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::vector<Query> arms;
    for (int64_t i = 0; i < 50; ++i) arms.push_back(f.Of(From(i, 2)).GroupBy({Col("x")}, {CountRows().Alias("n")}).Select({Col("x")}));
    std::atomic<uint64_t> closed{0};
    detail::count_closed_arms = &closed;
    const auto rows = Union(arms).Collect().num_rows();
    detail::count_closed_arms = nullptr;
    CHECK(rows == 100);
    // Alone it never comes to one. With others, an arm can close while it is there or on its way.
    CHECK(closed <= (threads == 1 ? 0 : 50 * 4 * threads));
  }
}

// Nobody takes the rest of a stream.
void AStreamThatIsDropped() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::vector<Query> arms;
    for (int64_t i = 0; i < 40; ++i) arms.push_back(f.Of(From(10 * i, 10)));
    for (int batches = 0; batches < 30; batches += 3) {
      auto stream = Union(arms).Stream();
      for (int b = 0; b < batches; ++b) CHECK(stream.Next());
    }
    CHECK(f.runtime->stats().working_live_bytes == 0);
  }
}
}  // namespace

int main(int argc, char** argv) {
  const std::pair<const char*, void (*)()> tests[]{
      {"ArmsInOrder", ArmsInOrder}, {"UnionsInUnions", UnionsInUnions}, {"ThreeLevels", ThreeLevels}, {"GroupingSets", GroupingSets},
      {"ASharedPart", ASharedPart}, {"Limits", Limits}, {"ArmsThatRead", ArmsThatRead},
      {"ArmsThatSpill", ArmsThatSpill},
      {"Recursion", Recursion}, {"TheMiddleArmFails", TheMiddleArmFails}, {"AReadKeepsItsState", AReadKeepsItsState}, {"ClosedArmsAreNotVisited", ClosedArmsAreNotVisited},
      {"AStreamThatIsDropped", AStreamThatIsDropped}};
  int failed = 0;
  for (const auto& [name, test] : tests) {
    if (argc > 1 && std::string(argv[1]) != name) continue;
    std::cerr << name << std::endl;  // At once, so that the log of a run that hangs ends with it.
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << "  failed: " << error.what() << std::endl;
      ++failed;
    }
  }
  return failed;
}
