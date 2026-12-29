// SPDX-License-Identifier: MIT
#include <algorithm>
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

#include "batch.h"
#include "check.h"
#include "failing_new.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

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

// A union gives the rows of its first arm early. A grouping has none to give before it has read everything, so the arms can
// share it if each of them is sure to take all of it. Under a LIMIT, or with a filter of its own, no arm may pay for the others.
void ArmsOfAUnionShareAGrouping() {
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  session.Execute("CREATE TABLE t AS SELECT i AS id, i % 10 AS k FROM range(1000) AS r(i)");
  const std::string total = "WITH s AS (SELECT sum(id) AS a, count(*) AS n FROM t) ", groups = "WITH s AS (SELECT k, count(*) AS n FROM t GROUP BY k) ";
  for (const auto& [sql, times] : std::initializer_list<std::pair<std::string, size_t>>{
           {total + "SELECT a FROM s UNION ALL SELECT n FROM s UNION ALL SELECT a + n FROM s", 1},
           {"WITH s AS (SELECT max(id) AS a, count(*) AS n FROM t) SELECT a FROM s WHERE a > 5 UNION ALL SELECT n FROM s WHERE n < 5", 1},
           {total + "SELECT a FROM s WHERE a > 5 UNION ALL SELECT n FROM s WHERE n < 5", 2},  // The sum could leave its type.
           {total + "SELECT a FROM s UNION ALL SELECT n FROM s ORDER BY 1 LIMIT 1", 1},
           {total + "SELECT a FROM s UNION ALL SELECT n FROM s LIMIT 1", 1},
           {total + "SELECT a FROM s UNION ALL SELECT n FROM s LIMIT 2", 2},
           {total + "SELECT max(x) AS m FROM (SELECT a AS x FROM s UNION ALL SELECT n FROM s) AS q", 1},
           {total + "SELECT id FROM t UNION ALL SELECT a FROM s UNION ALL SELECT n FROM s LIMIT 5", 0},
           {groups + "SELECT k FROM s UNION ALL SELECT n FROM s", 1},
           {groups + "SELECT k FROM s WHERE n > 5 UNION ALL SELECT count(*) FROM s UNION ALL SELECT max(n) FROM s ORDER BY 1", 1},
           {groups + "SELECT k FROM s UNION ALL SELECT n FROM s LIMIT 0", 0},
           {groups + "SELECT max(k) AS k FROM s UNION ALL SELECT max(n) FROM s LIMIT 2", 2},
           {groups + "SELECT n FROM s WHERE k > 5 UNION ALL SELECT n FROM s WHERE k < 5", 1},
           {"WITH s AS (SELECT k, max(id * 2) AS m FROM t GROUP BY k) SELECT m FROM s UNION ALL SELECT max(m) FROM s", 1},
           {"WITH s AS (SELECT k, max(id * 2) AS m FROM t GROUP BY k) SELECT m FROM s UNION ALL SELECT m FROM s WHERE k < 5", 1},  // The second groups 500 rows.
           // Below a step that makes many rows of one.
           {total + ", u AS (SELECT unnest(range(n * 2)) AS x FROM s) SELECT max(x) AS x FROM u UNION ALL SELECT min(x) FROM u", 1},
       }) {
    if (const auto found = Groupings(session, sql); found != times)
      throw std::runtime_error(sql + ": grouped " + std::to_string(found) + " times and not " + std::to_string(times));
  }
}

int main() {
  try {
    LastReaderLeavesDuringTheCopy();
    ArmsOfAUnionShareAGrouping();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
