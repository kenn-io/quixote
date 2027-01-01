// SPDX-License-Identifier: MIT
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <initializer_list>
#include <iostream>
#include <memory>
#include <memory_resource>
#include <new>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "batch.h"
#include "batches_source.h"
#include "check.h"
#include "failing_new.h"
#include "pipeline.h"
#include "plans.h"
#include "query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

// A shared part copies its small batches into larger ones without holding its lock. If its last reader
// leaves meanwhile, the rows that the copy reads must stay until it ends. No plan is known to do this.
void LastReaderLeavesDuringTheCopy() {
  constexpr size_t kBatches = 2, kRows = 1000;
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  auto shared = std::make_shared<SharedResult>();
  shared->coalesce = true;
  struct Leaving {
    std::mutex& lock;
    std::optional<SharedReader> reader{};
    // Kept by the rows of the last batch alone. The copy itself holds the first batch.
    std::weak_ptr<std::pmr::memory_resource> rows{};
    bool left = false, freed = false;
  } leaving{shared->output->mutex};
  leaving.reader.emplace(shared, nullptr);
  auto running = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    {
      std::vector<Batch> batches;
      for (size_t b = 0; b < kBatches; ++b) {
        auto storage = std::make_shared<std::pmr::monotonic_buffer_resource>();
        leaving.rows = storage;
        auto values = MutableBuffer::Allocate(state.budget(), kRows * sizeof(int64_t), 64, storage);
        auto* data = reinterpret_cast<int64_t*>(values.data());
        for (size_t row = 0; row < kRows; ++row) data[row] = static_cast<int64_t>(b * kRows + row);
        const Column column{std::move(values).Freeze(), {}};
        batches.push_back(MakeBatch(state.budget(), schema, kRows, {&column, 1}));
      }
      shared->output->table = Table::FromBatches(schema, std::move(batches));
    }
    // The copy is the only part of the call that allocates without the lock.
    CallBeforeNew([](void* argument) {
      auto& at = *static_cast<Leaving*>(argument);
      bool copying = false;
      std::thread([&] { copying = std::unique_lock(at.lock, std::try_to_lock).owns_lock(); }).join();
      if (!copying) return false;
      at.reader->Release();
      at.left = true;
      at.freed = at.rows.expired();
      if (at.freed) throw std::bad_alloc();  // Do not let the copy read them.
      return true;
    }, &leaving);
    (void)shared->Publish(state, InvokeResult::Finished);
    CallBeforeNew(nullptr, nullptr);
    return InvokeResult::Finished;
  });
  try { running->Wait(); } catch (const std::bad_alloc&) {}
  CHECK(leaving.left);
  CHECK(!leaving.freed);
  // Nobody reads the part any more, so neither its rows nor their copy stay.
  CHECK(shared->output->finished && !shared->output->table);
  CHECK(leaving.rows.expired());
  CHECK(runtime->stats().working_live_bytes == 0);
}

// How often a statement groups all 1,000 rows of `t`.
size_t Groupings(const Session& session, const std::string& sql) {
  const auto result = session.Sql(sql).Collect({.profile = true});
  return std::ranges::count_if(result.profile()->operators, [](const auto& op) { return op.name == "GroupBy" && op.rows_in == 1000; });
}

// A union gives the rows of its first arm early. A total has no row to give before it has read everything, so the arms can
// share it if each of them is sure to take it. Under a LIMIT that is not so, and then no arm may pay for the others.
void ArmsOfAUnionShareATotal() {
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  session.Execute("CREATE TABLE t AS SELECT i AS id, i % 10 AS k FROM range(1000) AS r(i)");
  const std::string total = "WITH s AS (SELECT sum(id) AS a, count(*) AS n FROM t) ", groups = "WITH s AS (SELECT k, count(*) AS n FROM t GROUP BY k) ";
  for (const auto& [sql, times] : std::initializer_list<std::pair<std::string, size_t>>{
           {total + "SELECT a FROM s UNION ALL SELECT n FROM s UNION ALL SELECT a + n FROM s", 1},
           {total + "SELECT a FROM s WHERE a > 5 UNION ALL SELECT n FROM s WHERE n < 5", 1},
           {total + "SELECT max(x) AS m FROM (SELECT a AS x FROM s UNION ALL SELECT n FROM s) AS q", 1},
           {total + "SELECT a FROM s UNION ALL SELECT n FROM s ORDER BY 1 LIMIT 1", 1},
           {total + "SELECT a FROM s UNION ALL SELECT n FROM s LIMIT 1", 1},
           {total + "SELECT a FROM s UNION ALL SELECT n FROM s LIMIT 2", 2},
           {total + "SELECT id FROM t UNION ALL SELECT a FROM s UNION ALL SELECT n FROM s LIMIT 5", 0},
           // Below a step that makes many rows of one.
           {total + ", u AS (SELECT unnest(range(n * 2)) AS x FROM s) SELECT max(x) AS x FROM u UNION ALL SELECT min(x) FROM u", 1},
           // Groups can be many, and a reader may not need all.
           {groups + "SELECT k FROM s UNION ALL SELECT n FROM s", 2},
       }) {
    if (const auto found = Groupings(session, sql); found != times)
      throw std::runtime_error(sql + ": grouped " + std::to_string(found) + " times and not " + std::to_string(times));
  }
}

// To hold the rows of a part that is read twice saves time. If they cannot go to disk, all such parts together get a quarter of the
// memory limit. One that does not fit is computed for each reader, as if it were written out twice, but at most four times. That is no
// help if the part groups or sorts, since it holds rows itself then.
void PartsThatDoNotFitAreComputedAgain() {
  struct Directory {
    ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
    const std::filesystem::path path = MakeTestDirectory("quixote-parts");
  } const directory;
  Session rows(MakeTestRuntime({.cpu_threads = 2}));
  // 100,000 rows with 8 bytes for each column.
  const auto t = rows.Sql("SELECT i AS id, i % 100 AS k, i * 3 AS a, i * 5 AS b, i * 7 AS c, i % 11 AS d, i % 13 AS e, i % 17 AS g, i % 19 AS h FROM range(100000) AS r(i)").Collect();
  const auto s = rows.Sql("SELECT i AS k, i % 10 AS n FROM range(100) AS r(i)").Collect();
  rows.RegisterTable("t", t);
  rows.RegisterTable("s", s);
  rows.RegisterTable("source", t);
  const std::string f = "WITH f AS (SELECT t.*, s.n FROM t JOIN s USING (k)) ", groups = "WITH f AS (SELECT id % 50000 AS id, id % 100 AS k, max(a) AS n FROM t GROUP BY 1, 2) ";
  // Two columns are needed, 1.6 MB, or four.
  const std::string two = "SELECT count(*) AS x FROM (SELECT k, count(*) AS y FROM f GROUP BY k) p JOIN (SELECT n, max(k) AS z FROM f GROUP BY n) q ON p.k = q.n";
  const std::string four = "SELECT sum(y + z) AS x FROM (SELECT k, max(id) AS y FROM f GROUP BY k) p JOIN (SELECT n, sum(id + k) AS z FROM f GROUP BY n) q ON p.k = q.n";
  const std::string and_g = f + ", g AS (SELECT t.a, s.n FROM t JOIN s ON t.k = s.n) SELECT sum(y + z + u + o) AS x FROM (SELECT n, max(a) AS y FROM g GROUP BY n) p JOIN "
                            "(SELECT n, min(a) AS z FROM g GROUP BY n) q USING (n) JOIN (SELECT k AS n, max(a + c) AS u FROM f GROUP BY k) v USING (n) JOIN "
                            "(SELECT n, max(b) AS o FROM f GROUP BY n) w USING (n)";
  const auto readers = [&](int count) {
    auto sql = f + "SELECT sum(v0) AS x FROM (SELECT k, sum(id + a + c + d + e + g + h) AS v0 FROM f GROUP BY k) r0";
    for (int r = 1; r < count; ++r) {
      const auto n = std::to_string(r);
      sql += " JOIN (SELECT n AS k, sum(id + b * " + n + ") AS v" + n + " FROM f GROUP BY n HAVING sum(id + b * " + n + ") > 0) r" + n + " USING (k)";
    }
    return sql;
  };
  const std::string twice = "WITH f AS (SELECT x.*, y.a AS n FROM t x JOIN t y USING (id)) ";
  const std::string sorted = "SELECT count(*) AS x FROM f p JOIN f q ON p.id = q.id AND p.a <= q.b";
  // How often a query does this step, or nothing if only the decision matters.
  struct Case { const char* what; std::string sql; uint64_t mib; bool disk; const char* step; size_t times; std::vector<size_t> apart; };
  for (const auto& [what, sql, mib, disk, step, count, apart] : std::initializer_list<Case>{
           {"there is room", f + four, 64, false, "HashJoin", 2, {}},
           {"there is none", f + four, 8, false, "HashJoin", 3, {2}},
           {"the rows can go to disk", f + four, 8, true, "HashJoin", 2, {}},
           {"only what is needed counts", f + two, 8, false, "HashJoin", 2, {}},
           {"a grouping holds rows itself", groups + two, 16, false, "HashJoin", 1, {}},
           {"the smaller part stays", and_g, 12, false, "HashJoin", 6, {2}},
           {"a join in it holds as many rows", twice + four, 8, false, nullptr, 0, {}},
           {"a reader keeps the rows anyway", f + sorted, 8, false, nullptr, 0, {}},
           {"a source is read once, so all of its rows would be held", "WITH f AS (SELECT source.*, s.n FROM source JOIN s USING (k)) " + four, 8, false, "HashJoin", 2, {}},
           {"a LIMIT can give other rows each time", "WITH f AS (SELECT t.*, s.n FROM t JOIN s USING (k) LIMIT 90000) " + four, 8, false, "TableScan", 2, {}},
           {"also one below the part", "WITH g AS (SELECT * FROM t LIMIT 90000), f AS (SELECT g.*, s.n FROM g JOIN s USING (k)) " + four, 8, false, "TableScan", 3, {}},
           {"four readers", readers(4), 8, false, "HashJoin", 7, {4}},
           {"five readers", readers(5), 8, false, nullptr, 0, {}}}) {
    Session session(MakeTestRuntime({.cpu_threads = 2, .memory_limit = 1 << 30, .spill_directory = disk ? directory.path : std::filesystem::path()}), mib << 20);
    session.RegisterTable("t", t);
    session.RegisterTable("s", s);
    session.RegisterQuery("source", session.FromSource(t.schema(), [&](const ScanRequest& request) {
      std::string names;
      for (const auto c : request.columns) names += (names.empty() ? "" : ", ") + t.schema().fields[c].name;
      return std::make_shared<BatchesSource>(rows.Sql("SELECT " + names + " FROM t").Collect());
    }, {.estimated_rows = 100000}));
    const auto query = session.Sql(sql);
    std::vector<size_t> times;
    for (const auto& part : PartsNotHeld(QueryAccess::Data(query), mib << 20)) times.push_back(part.times);
    if (times != apart) throw std::runtime_error(std::string(what) + ": " + std::to_string(times.size()) + " parts apart" + [&] { std::string all; for (auto n : times) all += ", " + std::to_string(n) + " times"; return all; }());
    if (!step) continue;
    const auto result = query.Collect({.profile = true});
    const size_t found = std::ranges::count_if(result.profile()->operators, [&](const auto& op) { return op.name == step; });
    if (found != count) throw std::runtime_error(std::string(what) + ": " + step + " " + std::to_string(found) + " times");
    CHECK(Values(result) == Values(rows.Sql(sql).Collect()));
  }
  Session session(MakeTestRuntime({.cpu_threads = 2}), 8 << 20);
  session.RegisterTable("t", t);
  session.RegisterTable("s", s);
  // A function of the application can give another value each time, so all readers get the values of the same calls.
  struct Same : FunctionEvaluator {
    explicit Same(std::atomic<uint64_t>& values) : values(values) {}
    Batch Evaluate(const Batch& arguments) override { values += arguments.num_rows(); return arguments; }
    void RequestCancel() noexcept override {}
    std::atomic<uint64_t>& values;
  };
  std::atomic<uint64_t> values{0};
  session.RegisterFunction("acme_same", {{Type::Int64}, Type::Int64, [&](const CallRequest&) { return std::make_shared<Same>(values); }});
  for (const auto* part : {"WITH f AS (SELECT t.k, acme_same(id) AS id, s.n FROM t JOIN s USING (k)) ",
                           "WITH g AS (SELECT k, acme_same(id) AS id FROM t), f AS (SELECT g.*, s.n FROM g JOIN s USING (k)) "}) {
    values = 0;
    const auto result = session.Sql(part + four).Collect();
    CHECK(values == 100000 && Values(result) == Values(rows.Sql(f + four).Collect()));
  }
  // EXPLAIN ANALYZE says what its own run did, which can have another limit than the session.
  const auto says_so = [&](const char* statement, ExecutionOptions options) {
    return plans::ShowRows(*session.Execute(statement + f + four, {}, options).table).front().find("computed 2 times") != std::string::npos;
  };
  for (const auto* statement : {"EXPLAIN ANALYZE ", "EXPLAIN "}) CHECK(says_so(statement, {}) && !says_so(statement, {.memory_limit = 64 << 20}));
  // Each part reads the one before it twice, and the planner takes it for larger than that. To compute the last one again must not
  // multiply all the others.
  const auto unions = [&](int levels) {
    auto sql = f.substr(0, f.size() - 1);
    for (int i = 1; i <= levels; ++i) {
      const auto before = i > 1 ? "f" + std::to_string(i - 1) : "f";
      sql += ", f" + std::to_string(i) + " AS (SELECT * FROM " + before + " WHERE id < 0 UNION ALL SELECT * FROM " + before + ")";
    }
    const auto last = "f" + std::to_string(levels);
    return sql + " SELECT sum(y + z) AS x FROM (SELECT k, max(id) AS y FROM " + last + " GROUP BY k) p JOIN (SELECT n, sum(id + k) AS z FROM " + last + " GROUP BY n) q ON p.k = q.n";
  };
  const auto at_most = [](const std::vector<PartNotHeld>& parts, size_t times) { return std::ranges::all_of(parts, [&](const auto& part) { return part.times <= times; }); };
  const auto parts_of = [&](int levels) { return PartsNotHeld(QueryAccess::Data(session.Sql(unions(levels))), 8 << 20); };
  CHECK(parts_of(4).size() == 1 && parts_of(12).size() == 1);
  for (const int levels : {4, 12, 20}) CHECK(at_most(parts_of(levels), 4));
  const auto scans = [&](const Session& in) {
    const auto result = in.Sql(unions(4)).Collect({.profile = true});
    CHECK(Values(result) == Values(rows.Sql(f + four).Collect()));
    return std::ranges::count_if(result.profile()->operators, [](const auto& op) { return op.name.ends_with("Scan"); });
  };
  Session with_room(MakeTestRuntime({.cpu_threads = 2, .memory_limit = 1 << 30}), 1 << 30);
  with_room.RegisterTable("t", t);
  with_room.RegisterTable("s", s);
  CHECK(scans(session) > scans(with_room) && scans(session) <= 4 * scans(with_room));
  // The same where each joins the one before it with itself. To look at a part again for each of its readers would take for ever.
  std::string nested = "WITH f0 AS (SELECT id, k FROM t WHERE id < 5)";
  constexpr int kLevels = 60;
  for (int i = 1; i <= kLevels; ++i) {
    const auto before = std::to_string(i - 1);
    nested += ", f" + std::to_string(i) + " AS (SELECT p.id, q.k FROM f" + before + " p JOIN f" + before + " q ON p.id = q.id)";
  }
  const auto last = "f" + std::to_string(kLevels);
  nested += " SELECT p.k FROM (SELECT k, max(id) AS a FROM " + last + " GROUP BY k) p JOIN (SELECT k, min(id) AS b FROM " + last + " GROUP BY k) q USING (k)";
  Session with_directory(MakeTestRuntime({.cpu_threads = 2, .memory_limit = 1 << 30, .spill_directory = directory.path}), 8 << 20);
  with_directory.RegisterTable("t", t);
  for (const auto* in : {&session, &with_directory}) CHECK(in->Sql(nested).Collect().num_rows() == 5);
}

int main() {
  try {
    LastReaderLeavesDuringTheCopy();
    ArmsOfAUnionShareATotal();
    PartsThatDoNotFitAreComputedAgain();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
