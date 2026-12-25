// SPDX-License-Identifier: MIT
// Queries with many stages. A thread that looks for work has to find the few that can run, and must not sleep while
// there is something that only it can do. A lost wake-up shows as a test that hangs.
#include <atomic>
#include <filesystem>
#include <functional>
#include <iostream>
#include <memory>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "pipeline.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;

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
    for (int64_t i = 0; i < 1000; ++i) {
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
    f.session.Execute("CREATE TABLE t AS SELECT i % 2 AS a, i % 3 AS b, i % 4 AS c, i % 5 AS d, i % 6 AS e, i % 7 AS f, i % 8 AS g, i % 9 AS h, i AS n"
                      " FROM generate_series(1, 5000) AS s(i); CREATE TABLE names AS SELECT i AS n, i % 10 AS m FROM generate_series(1, 5000) AS s(i)");
    // Each of 256 sets counts all rows once, and has its own joins.
    const auto sets = f.Run("SELECT CAST(sum(c1) AS BIGINT), CAST(sum(c2) AS BIGINT) FROM (SELECT count(*) AS c1, sum(m) AS c2 FROM t JOIN names ON t.n = names.n"
                            " GROUP BY CUBE (a, b, c, d, e, f, g, h))");
    CHECK(Values(sets, 0) == Cells{256 * 5000} && Values(sets, 1) == Cells{256 * 500 * 45});
  }
}

// One part that several arms read is computed once, before the first of them.
void ASharedPart() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::string sql = "WITH part AS (SELECT i % 100 AS k, count(*) AS n FROM generate_series(1, 20000) AS s(i) GROUP BY 1) ";
    for (int i = 0; i < 100; ++i)
      sql += std::string(i ? " UNION ALL " : "") + "SELECT sum(n) AS n FROM part WHERE k >= " + std::to_string(i);
    int64_t expected = 0;
    for (int i = 0; i < 100; ++i) expected += (100 - i) * 200;
    CHECK(Values(f.Run("SELECT CAST(sum(n) AS BIGINT) FROM (" + sql + ")")) == Cells{expected});
  }
}

// A limit ends in the first arm, in the middle of one, at its end, and never.
void Limits() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::vector<Query> arms;
    for (int64_t i = 0; i < 300; ++i) arms.push_back(f.Of(From(10 * i, 10)));
    const auto all = Union(arms);
    for (const size_t limit : {0, 3, 10, 1234, 1500, 2999, 3000, 4000}) {
      const auto rows = std::min<size_t>(limit, 3000);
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

// A thread reads a temporary file for an arm that has all its rows meanwhile. The state of the arm has to stay until
// the read has ended, and the next arm still has to open.
void ArmsThatSpill() {
  const auto directory = std::filesystem::temp_directory_path();
  for (const auto threads : kThreads) {
    const auto runtime = MakeTestRuntime({.cpu_threads = threads, .io_threads = 2, .memory_limit = 64 << 20,
                                          .spill_directory = directory, .max_spill_bytes = 256 << 20});
    Session session(runtime, 6 << 20);
    std::string sql;
    for (int i = 0; i < 8; ++i)
      sql += std::string(i ? " UNION ALL " : "") + "SELECT * FROM (SELECT k, count(*) AS n FROM (SELECT i * 7 % 200000 AS k FROM generate_series(1, 200000) AS s(i))"
             " GROUP BY k" + (i % 4 == 3 ? ")" : " LIMIT 10)");
    const auto table = session.Sql("SELECT CAST(sum(n) AS BIGINT) FROM (" + sql + ")").Collect();
    CHECK(Values(table) == Cells{2 * 200000 + 6 * 10});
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

// The work to find the next stage does not grow with the arms that are closed.
void LooksForEachArm() {
  Fixture f(1);
  const auto looks = [&](int64_t count) {
    std::vector<Query> arms;
    for (int64_t i = 0; i < count; ++i) arms.push_back(f.Of(From(i, 2)).GroupBy({Col("x")}, {CountRows().Alias("n")}).Select({Col("x")}));
    std::atomic<uint64_t> counted{0};
    detail::count_stage_looks = &counted;
    CHECK(Union(arms).Collect().num_rows() == 2 * static_cast<uint64_t>(count));
    detail::count_stage_looks = nullptr;
    return counted.load();
  };
  const auto few = looks(10), many = looks(1000);
  CHECK(few >= 10 && many <= 100 * few);
}

// Nobody takes the rest of a stream.
void AStreamThatIsDropped() {
  for (const auto threads : kThreads) {
    Fixture f(threads);
    std::vector<Query> arms;
    for (int64_t i = 0; i < 300; ++i) arms.push_back(f.Of(From(10 * i, 10)));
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
      {"Recursion", Recursion}, {"TheMiddleArmFails", TheMiddleArmFails}, {"LooksForEachArm", LooksForEachArm},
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
