// SPDX-License-Identifier: MIT
// Session::RegisterAggregate: SQL calls an aggregate function whose states the host defines.
//
// The host function here does what the built-in sum() does. So a statement with `@(` for the function name
// runs both ways and has to give the same rows.
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <latch>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "host_aggregate.h"
#include "list_unnest.h"
#include "query.h"
#include "quixote/aggregate_function.h"
#include "quixote/error.h"
#include "quixote/interchange.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "shared_subplan.h"

using namespace quixote;

namespace {
using Cells = std::vector<Cell>;
using Rows = std::vector<Cells>;
const Schema kInput{{{"id", Type::Int64, false, {}}, {"x", Type::Int64, true, {}}, {"g", Type::Int64, true, {}}}, {}};
const Schema kResult{{{"result", Type::Int64, true, {}}}, {}};

// What the host has been asked, over all queries.
struct Host {
  std::atomic<int64_t> living{0}, updates{0}, merges{0}, finishes{0}, largest_merge{0};
  // Called at the start of a function, with its name. A test can throw or cancel there.
  std::function<void(const std::string&)> on_call;
  void Call(const std::string& name) const { if (on_call) on_call(name); }
};

// Keeps every value, in memory that counts, and adds them up at the end.
struct Values64 {
  Values64(Host& host, std::pmr::memory_resource* memory) : host(host), values(memory) { ++host.living; }
  Values64(const Values64&) = delete;  // Quixote never moves a state.
  ~Values64() { --host.living; }
  // Marks the state as used for the length of a call.
  struct Use {
    explicit Use(const Values64& state) : state(state) {
      if (state.busy.exchange(true)) throw std::logic_error("two threads use one state");
    }
    ~Use() { state.busy = false; }
    const Values64& state;
  };
  Host& host;
  std::pmr::vector<int64_t> values;
  mutable std::atomic<bool> busy{false};
};

Aggregate<Values64> Summing(Host& host) {
  return {
      .arguments = {Type::Int64},
      .result = Type::Int64,
      .create = [&host](const AggregateRequest& request) {
        host.Call("create");
        return Values64(host, request.memory);
      },
      .update = [&host](const Batch& arguments, AggregateStates<Values64> states) {
        host.Call("update");
        ++host.updates;
        const auto cells = Values(Table::FromBatches(arguments.schema(), {arguments}));
        if (cells.empty() || cells.size() != states.size()) throw std::logic_error("not one state for each row");
        for (size_t i = 0; i < cells.size(); ++i) {
          const Values64::Use use(states[i]);
          if (cells[i]) states[i].values.push_back(*cells[i]);
        }
      },
      .merge = [&host](AggregateStates<Values64> from, AggregateStates<Values64> into) {
        host.Call("merge");
        ++host.merges;
        host.largest_merge = std::max<int64_t>(host.largest_merge, from.size());
        if (from.size() != into.size()) throw std::logic_error("not a target for each source");
        // Holds all of them at once, so none may be here twice.
        std::list<Values64::Use> uses;
        for (size_t i = 0; i < from.size(); ++i) {
          uses.emplace_back(from[i]);
          uses.emplace_back(into[i]);
          into[i].values.insert(into[i].values.end(), from[i].values.begin(), from[i].values.end());
          from[i].values.clear();
        }
      },
      .finish = [&host](AggregateStates<const Values64> states) {
        host.Call("finish");
        ++host.finishes;
        Cells sums;
        for (size_t i = 0; i < states.size(); ++i) {
          const Values64::Use use(states[i]);
          const auto& values = states[i].values;
          sums.push_back(values.empty() ? Cell{} : std::accumulate(values.begin(), values.end(), int64_t{0}));
        }
        return FixtureBatch(kResult, {sums});
      },
  };
}

std::string With(std::string sql, const std::string& function) {
  for (size_t at; (at = sql.find("@(")) != std::string::npos;) sql.replace(at, 1, function);
  return sql;
}

// Rows in the order of the result, or sorted. Text and nested columns are compared through SQL casts.
Rows Read(const Table& table, bool ordered) {
  Rows rows(table.num_rows());
  for (size_t c = 0; c < table.schema().fields.size(); ++c) {
    const auto values = Values(table, c);
    for (size_t r = 0; r < rows.size(); ++r) rows[r].push_back(values[r]);
  }
  if (!ordered) std::ranges::sort(rows);
  return rows;
}

// Six thousand rows, or `rows` in batches of `batch`. `g` has 97 values and some nulls, `x` is null in every fifth row,
// and all rows of the groups 5 and 6 have no value.
Table Input(int64_t rows = 6000, int64_t batch = 0) {
  std::vector<Batch> batches;
  for (int64_t begin = 0, size = batch ? batch : 1; begin < rows; begin += size, size = batch ? batch : size * 3 % 1000 + 1) {
    std::vector<Cells> columns(3);
    for (int64_t id = begin; id < std::min(rows, begin + size); ++id) {
      const Cell g = id % 31 == 0 ? Cell{} : Cell{id * 7 % 97};
      columns[0].push_back(id);
      columns[1].push_back(id % 5 == 0 || (g && (*g == 5 || *g == 6)) ? Cell{} : Cell{id % 1000 - 300});
      columns[2].push_back(g);
    }
    batches.push_back(FixtureBatch(kInput, columns));
  }
  return Table::FromBatches(kInput, std::move(batches));
}

struct Fixture {
  explicit Fixture(uint64_t memory = 64 << 20, size_t threads = 4)
      : runtime(MakeTestRuntime({threads, 2, 4 * memory})), session(runtime, memory) {
    static const Table input = Input();
    session.RegisterTable("t", input);
    session.RegisterTable("none", Table::FromBatches(kInput, {}));
    session.Execute("CREATE TABLE p AS SELECT id, struct_pack(x := x, g := g) AS s FROM t");
    session.RegisterAggregate("acme_sum", Summing(host));
  }
  ~Fixture() { detail::host_group_settings = {}; }
  Table Run(const std::string& sql, size_t contexts = 4) { return session.Sql(sql).Collect({.max_contexts = contexts}); }
  // No state is left, and no memory of a query.
  void CheckEmpty() {
    CHECK(host.living == 0);
    CHECK(runtime->stats().working_live_bytes == 0);
  }
  Host host;
  std::shared_ptr<Runtime> runtime;
  Session session;
};

template <class Fn>
std::string ErrorOf(Fn&& fn, ErrorCode code) {
  try {
    fn();
  } catch (const EngineError& error) {
    if (error.code() != code) throw std::runtime_error(std::string("another kind of error: ") + error.what());
    return error.what();
  }
  throw std::runtime_error("expected an error");
}
bool Has(const std::string& text, std::string_view part) { return text.find(part) != std::string::npos; }

void SameAsSum() {
  Fixture f;
  struct Statement { std::string sql; bool ordered = false; };
  std::vector<Statement> statements{
      {"SELECT g, @(x) FROM t GROUP BY g"},
      {"SELECT @(x), g, count(*), count(x), min(x), @(id) FROM t GROUP BY g"},
      {"SELECT g % 3, id % 2, @(x), avg(x) FROM t GROUP BY 1, 2"},
      {"SELECT @(x) FROM t GROUP BY 'k' || g, g % 2"},
      {"SELECT @(id) FROM t GROUP BY id"},
      {"SELECT @(x + 1) + 1, @(x + 1) * 2 FROM t GROUP BY struct_pack(a := g, b := id % 2)"},
      {"SELECT g, @(x) FILTER (WHERE x > 0), @(x) FILTER (WHERE g = 5), @(x) FROM t GROUP BY g"},
      {"SELECT g, @(CAST('1' || CASE WHEN x > 0 THEN '' ELSE 'z' END AS BIGINT)) FILTER (WHERE x > 0) FROM t GROUP BY g"},
      {"SELECT g, @(x) FROM t GROUP BY g HAVING @(x) > 100 ORDER BY @(x) DESC, g LIMIT 7", true},
      {"SELECT g, @(x), length(list(x)), median(x) FROM t GROUP BY g"},
      {"SELECT g, @(x), struct_extract(min(struct_pack(a := x, b := id)), 'b'), struct_extract(max(struct_pack(a := id, b := x)), 'b') FROM t GROUP BY g"},
      {"SELECT @(x), struct_extract(max(struct_pack(a := g, b := id)), 'b') + 1, count(x) FROM t"},
      {"SELECT @(x + 1), struct_extract(min(struct_pack(a := id)), 'a') FROM t GROUP BY struct_pack(a := g), id % 2"},
      {"SELECT g % 3, id % 2, @(x) FROM t GROUP BY ROLLUP (g % 3, id % 2)"},
      {"SELECT g % 3, id % 2, @(x), grouping(g % 3) FROM t GROUP BY GROUPING SETS ((1), (2), ())"},
      {"SELECT @(x) FROM t"},
      {"SELECT s.g, @(s.x), max(s.x) FROM p GROUP BY s.g"},
      {"SELECT v.s.g, @(w.s.x) FILTER (WHERE v.s.x > 0), count(v.s.x) FROM p v JOIN p w ON v.id = w.id GROUP BY v.s.g"},
      {"SELECT @(x), count(*) FROM t WHERE x > 10000"},
      {"SELECT @(x), count(*), max(g) FROM none"},
      {"SELECT g, @(x) FROM none GROUP BY g"},
      {"SELECT @(x) FILTER (WHERE false) FROM t"},
      {"SELECT count(*), sum(s) FROM (SELECT g, @(x) AS s FROM t GROUP BY g)"},
      {"WITH s AS (SELECT g, @(x) AS v FROM t GROUP BY g) SELECT a.g, a.v, b.v FROM s a JOIN s b ON a.g = b.g + 1"},
      {"SELECT @(x) FROM t UNION ALL SELECT @(id) FROM t"},
      {"SELECT g, @(x), unnest(list(x)) FROM t GROUP BY g"},
      {"SELECT s, unnest(l) FROM (SELECT @(x) AS s, list(id) AS l FROM t GROUP BY g)"},
      {"WITH s AS (SELECT g, @(x) AS v FROM t GROUP BY g) SELECT v, unnest([g, v]) FROM s UNION ALL SELECT g, v FROM s"},
      {"SELECT g, @(x) - (SELECT @(x) FROM t) FROM t GROUP BY g"},
      {"SELECT t.g, @(u.x) FROM t JOIN t u ON t.id = u.g GROUP BY t.g"},
      {"SELECT DISTINCT @(x) > 0 FROM t GROUP BY g"},
      {"SELECT g, rank() OVER (ORDER BY @(x)) FROM t GROUP BY g"},
      {"SELECT @(DISTINCT_X.x) FROM (SELECT DISTINCT x FROM t) DISTINCT_X"},
      // Without GROUP BY and rows, every other aggregate but count() is null, also for a column that never is.
      {"SELECT @(x), min(id), any_value(id), any_value(7) IS NULL, first(id ORDER BY g) FROM none"},
      {"SELECT @(x) FROM t WHERE false HAVING any_value(id) IS NULL"},
      // count() does not compute these products, which do not fit.
      {"SELECT @(id), count(d * d), count(x) FROM (SELECT id, x, CAST('100000000000000000000' AS DECIMAL(38,0)) + x AS d FROM t)"},
      {"SELECT g, count(d * d), @(id), count(d * d) + count(x) FROM (SELECT id, g, x, CASE WHEN x > 0 THEN CAST('100000000000000000000' AS DECIMAL(38,0)) END AS d FROM t) GROUP BY g"},
      // The modulo fails for one row, which nothing here looks at.
      {"SELECT @(r) FILTER (WHERE id > 17), max(CASE WHEN id > 17 THEN r END) FROM (SELECT id, 100 % (id - 17) AS r FROM t)"},
      {"SELECT CASE WHEN id > 17 THEN r END, @(id) FROM (SELECT id, 100 % (id - 17) AS r FROM t) GROUP BY 1"},
      {"SELECT @(id), count(CASE WHEN id > 17 THEN r END), count(r) FILTER (WHERE id > 17) FROM (SELECT id, 100 % (id - 17) AS r FROM t)"},
      {"SELECT @(id), length(list(r) FILTER (WHERE id > 17)) FROM (SELECT id, 100 % (id - 17) AS r FROM t)"},
  };
  // Each subquery doubles a column. From some depth on, the planner computes it in a step of its own, because an
  // expression that is written out would repeat the innermost column too often.
  std::string doubled = "t";
  for (int depth = 1; depth < 12; ++depth) {
    doubled = "(SELECT g, x + x AS x FROM " + doubled + ") s";
    if (depth < 5) continue;
    statements.push_back({"SELECT @(x), sum(x + x), median(x + x) FROM " + doubled});
    statements.push_back({"SELECT g, @(x + x), sum(x) FROM " + doubled + " GROUP BY g"});
  }
  for (const auto& [sql, ordered] : statements) {
    const auto expected = Read(f.Run(With(sql, "sum")), ordered);
    for (const size_t contexts : {1, 4}) {
      for (const int pairs : {0, 1, -1}) {
        for (const uint64_t rows : {0, 100}) {
          detail::host_group_settings = {.batch_rows = rows, .result_bytes = rows, .merge_in_pairs = pairs};
          const auto found = Read(f.Run(With(sql, "acme_sum"), contexts), ordered);
          if (found != expected)
            throw std::runtime_error("other rows: " + sql + ", contexts " + std::to_string(contexts) +
                                     ", pairs " + std::to_string(pairs));
        }
      }
    }
  }
  f.CheckEmpty();
}

// Whether several threads group rows depends on the machine. So here an update waits until another thread is in one
// at the same time. Then two contexts have rows, since each runs on one thread at a time. The rows come from a source,
// because a small table is read by one context. Each batch has rows of all groups.
struct TwoThreads {
  explicit TwoThreads(Fixture& f) { Register(f); }
  // The table `many`, for one query.
  static void Register(Fixture& f) {
    static const Table rows = Input(600, 100);
    f.session.RegisterQuery("many", f.session.FromSource(std::make_shared<BatchesSource>(rows)));
  }
  void Updating() {
    std::unique_lock lock(mutex);
    met |= ++inside == 2;
    changed.notify_all();
    changed.wait(lock, [&] { return met || ended; });
    --inside;
  }
  // The query fails, so nobody else may come.
  void End() {
    std::lock_guard lock(mutex);
    ended = true;
    changed.notify_all();
  }
  std::mutex mutex;
  std::condition_variable changed;
  int inside = 0;
  bool met = false, ended = false;
};

void StatesAreMerged() {
  for (const int pairs : {1, -1}) {
    Fixture f;
    TwoThreads threads(f);
    detail::host_group_settings = {.merge_in_pairs = pairs};
    f.host.on_call = [&](const std::string& name) { if (name == "update") threads.Updating(); };
    const std::string rest = ", count(x), length(min('text ' || x)), length(list(id)) FROM many GROUP BY g";
    const auto expected = Read(f.Run("SELECT g, sum(x)" + rest), false);
    TwoThreads::Register(f);
    CHECK(Read(f.Run("SELECT g, acme_sum(x)" + rest), false) == expected);
    CHECK(f.host.merges > 0);
    CHECK((f.host.largest_merge > 1) == (pairs < 0));
    f.host.on_call = {};
    f.CheckEmpty();
  }
}

// A union of small tables gets few threads. But a function of the host can need long for each row, or wait.
void FewRowsKeepAllThreads() {
  Fixture f;
  const uint64_t in_tests = detail::RowsPerContext().exchange(detail::kRowsPerContext);
  const auto contexts = [&](const std::string& call) {
    const auto query = f.session.Sql("SELECT " + call + " FROM (SELECT x FROM t UNION ALL SELECT x FROM t)");
    return detail::InputContexts(detail::QueryAccess::Data(query), {});
  };
  CHECK(contexts("sum(x)") == 1);
  CHECK(contexts("acme_sum(x)") == 4);
  // Its result can have more columns than any step before.
  CHECK(contexts("acme_sum(x) AS a, acme_sum(x + 1) AS b, acme_sum(x + 2) AS c, acme_sum(x + 3) AS d") == 4);
  detail::RowsPerContext() = in_tests;
}

// Counts the rows that the host gets, also those with nulls.
Aggregate<int64_t> CountingRows(size_t arguments) {
  return {
      .arguments = std::vector<Type>(arguments, Type::Int64),
      .result = Type::Int64,
      .create = [](const AggregateRequest&) { return int64_t{0}; },
      .update = [](const Batch&, AggregateStates<int64_t> states) { for (size_t i = 0; i < states.size(); ++i) ++states[i]; },
      .merge = [](AggregateStates<int64_t> from, AggregateStates<int64_t> into) {
        for (size_t i = 0; i < from.size(); ++i) into[i] += from[i];
      },
      .finish = [](AggregateStates<const int64_t> states) {
        Cells counts;
        for (size_t i = 0; i < states.size(); ++i) counts.push_back(states[i]);
        return FixtureBatch(kResult, {counts});
      },
  };
}

// The host does not see a row that the FILTER of its call drops, and sees the others whatever they hold.
void FilteredRowsStayAway() {
  Fixture f;
  f.session.RegisterAggregate("acme_count", CountingRows(1));
  const std::string filters = "FILTER (WHERE id % 3 = 0), # FILTER (WHERE x > 0), # FROM t GROUP BY g";
  const auto with = [&](const std::string& call) {
    std::string sql = "SELECT g, # " + filters;
    for (size_t at; (at = sql.find('#')) != std::string::npos;) sql.replace(at, 1, call);
    return sql;
  };
  CHECK(Read(f.Run(with("acme_count(x)")), false) == Read(f.Run(with("count(*)")), false));
}

// first and last go by the place of a row among equal ones, also beside a function of the host, which runs in a step
// that groups the rows itself, and behind one that computes a column. All rows have the same time. They come from a
// stream with four in each batch, because a small table gets only one thread.
void PlacesGoOnInTheNextBatch() {
  struct Same : FunctionEvaluator {
    Batch Evaluate(const Batch& arguments) override { return arguments; }
    void RequestCancel() noexcept override {}
  };
  for (const size_t threads : {1, 4}) {
    Fixture f(64 << 20, threads);
    f.session.RegisterFunction("acme_same", {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::make_shared<Same>(); }});
    const auto run = [&](const std::string& sql) {
      f.session.RegisterQuery("few", f.session.FromSource(std::make_shared<BatchesSource>(Input(64, 4))));
      return Read(f.Run(sql, threads), false);
    };
    const std::string kept = "first(id ORDER BY id * 0) AS a, last(id ORDER BY id * 0) AS b, arg_max(id, id * 0) AS c";
    // A key that is a list is computed in one more step. There the batch before the last one takes longest.
    const std::string slow =
        "[id % 2 + length(replace(repeat('ab', CASE WHEN id = 57 THEN 500000 ELSE 1 END), 'a', 'xyz')) * 0]";
    for (const auto& [rows, first] : {std::pair<std::string, int64_t>{"few", 1}, {"(SELECT * FROM few WHERE id % 8 <> 1)", 3},
                                      {"(SELECT acme_same(id) AS id FROM few)", 1}})
      for (const std::string sum : {"acme_sum", "sum"})
        for (int round = 0; round < 2; ++round) {
          const auto also = ", CAST(" + sum + "(id * 0) AS BIGINT) AS s FROM " + rows + " AS u GROUP BY ";
          const Rows expected{{0, 0, 62, 0, 0}, {1, first, 63, first, 0}};
          CHECK(run("SELECT id % 2 AS k, " + kept + also + "k") == expected);
          CHECK(run("SELECT k[1] AS k, a, b, c, s FROM (SELECT " + slow + " AS k, " + kept + also + slow + ") AS v") == expected);
        }
  }
}

// Reads a result of the host with another function of the host, like the estimate of a sketch.
struct Negate : FunctionEvaluator {
  Batch Evaluate(const Batch& arguments) override {
    auto values = Values(Table::FromBatches(arguments.schema(), {arguments}));
    for (auto& value : values) if (value) value = -*value;
    return FixtureBatch(kResult, {values});
  }
  void RequestCancel() noexcept override {}
};
void ScalarFunctionsReadResults() {
  Fixture f;
  f.session.RegisterFunction("acme_negate", {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::make_shared<Negate>(); }});
  for (const std::string rest : {" FROM t", " FROM t GROUP BY g", " FROM t GROUP BY g HAVING acme_sum(x) > 100",
                                 " FROM t GROUP BY ROLLUP (g)", " FROM none"}) {
    CHECK(Read(f.Run("SELECT acme_negate(acme_sum(x)) + count(*)" + rest), false) ==
          Read(f.Run("SELECT -sum(x) + count(*)" + rest), false));
  }
  f.CheckEmpty();
}

struct HostError : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// An exception in any call reaches the caller as it is, and nothing is left behind.
void ErrorsOfTheHost() {
  for (const std::string where : {"create", "update", "merge", "finish"}) {
    for (const int after : {0, 1, 5}) {
      for (const int pairs : {1, -1}) {
        Fixture f;
        TwoThreads threads(f);
        detail::host_group_settings = {.result_bytes = 1, .merge_in_pairs = pairs};
        std::atomic<int> calls{0};
        f.host.on_call = [&](const std::string& name) {
          if (name == where && calls++ == after) {
            threads.End();
            throw HostError(name + " broke");
          }
          if (name == "update") threads.Updating();
        };
        std::string found;
        try {
          (void)f.Run("SELECT g, acme_sum(x), acme_sum(id), count(*) FROM many GROUP BY g");
        } catch (const HostError& error) {
          found = error.what();
        }
        CHECK(found == where + " broke");
        f.host.on_call = {};
        f.CheckEmpty();
        CHECK(f.Run("SELECT acme_sum(x) FROM t").num_rows() == 1);
      }
    }
  }
}

// A stream that has delivered some groups must not end like a complete one.
void LateErrorInAStream() {
  Fixture f;
  detail::host_group_settings = {.result_bytes = 1, .merge_in_pairs = 1};
  std::atomic<int> finishes{0};
  f.host.on_call = [&](const std::string& name) {
    if (name == "finish" && ++finishes == 20) throw HostError("late");
  };
  auto stream = f.session.Sql("SELECT id, acme_sum(x) FROM t GROUP BY id").Stream();
  uint64_t rows = 0;
  bool failed = false;
  try {
    while (auto batch = stream.Next()) rows += batch->num_rows();
  } catch (const HostError&) {
    failed = true;
  }
  CHECK(failed && rows < 6000);
}

void CancelInEachCall() {
  for (const std::string where : {"create", "update", "merge", "finish"}) {
    for (const int pairs : {1, -1}) {
      Fixture f;
      TwoThreads threads(f);
      detail::host_group_settings = {.result_bytes = 1, .merge_in_pairs = pairs};
      std::atomic<bool> reached{false};
      f.host.on_call = [&](const std::string& name) {
        if (name == where && !reached.exchange(true)) {
          threads.End();
          f.session.Cancel();
        }
        if (name == "update") threads.Updating();
      };
      (void)ErrorOf([&] { (void)f.Run("SELECT g, acme_sum(x) FROM many GROUP BY g"); }, ErrorCode::Cancelled);
      CHECK(reached);
      f.host.on_call = {};
      f.CheckEmpty();
    }
  }
}

// A LIMIT ends the query while there are groups that nobody has asked for.
void StopsEarly() {
  Fixture f;
  detail::host_group_settings = {.result_bytes = 1};
  CHECK(f.Run("SELECT id, acme_sum(x) FROM t GROUP BY id LIMIT 3").num_rows() == 3);
  f.CheckEmpty();
  CHECK(f.host.finishes < 6000);
}

// Three batches, and then an end that waits for `before_end`.
struct LateEnd : BatchSource {
  explicit LateEnd(std::function<void()> before_end) : before_end(std::move(before_end)) {}
  const Schema& schema() const override { return kResult; }
  std::optional<Batch> Next() override {
    if (batches++ < 3) return FixtureBatch(kResult, {Cells(10, 1)});
    before_end();
    return {};
  }
  void RequestCancel() noexcept override {}
  std::function<void()> before_end;
  int batches = 0;
};

// A cancel stops a thread that makes the states of a group, so the second call has none. Another thread has seen
// before that the query goes on. When it finds that all rows are read, it must not merge what is missing.
void CancelBeforeTheMerge() {
  // Which of the two contexts comes first in the merge differs from run to run.
  for (int run = 0; run < 10; ++run) {
    Fixture f;
    detail::host_group_settings = {.merge_in_pairs = run % 5 ? 1 : -1};
    std::mutex mutex;
    std::condition_variable changed;
    std::thread::id first, second;
    bool held = false, cancelled = false;
    const auto second_is_there = [&] { return second != std::thread::id{}; };
    f.session.RegisterQuery("source", f.session.FromSource(std::make_shared<LateEnd>([&] {
      std::unique_lock lock(mutex);
      changed.wait(lock, second_is_there);
    })));
    const std::function<void(std::string_view)> on_visit = [&](std::string_view what) {
      std::unique_lock lock(mutex);
      if (what == "last" && !held && second_is_there()) {
        held = true;
        changed.notify_all();
        changed.wait(lock, [&] { return cancelled; });
      }
      if (what == "out" && std::this_thread::get_id() == second && held) cancelled = true;
      changed.notify_all();
    };
    detail::host_group_settings.on_visit = &on_visit;
    f.host.on_call = [&](const std::string& name) {
      if (name != "create") return;
      std::unique_lock lock(mutex);
      const auto self = std::this_thread::get_id();
      if (first == std::thread::id{}) {
        first = self;
        changed.wait(lock, second_is_there);
      } else if (self != first && !second_is_there()) {
        second = self;
        changed.notify_all();
        changed.wait(lock, [&] { return held; });
        lock.unlock();
        f.session.Cancel();
      }
    };
    (void)ErrorOf([&] { (void)f.Run("SELECT acme_sum(result), acme_sum(result + 1) FROM source", 2); }, ErrorCode::Cancelled);
    CHECK(cancelled);
    f.host.on_call = {};
    f.CheckEmpty();
  }
}

// After a cancel, the host is not asked for the results of the next aggregate, nor for thousands of states.
void CancelStopsTheCalls() {
  for (const std::string where : {"create", "finish"}) {
    Fixture f;
    int after = -1;
    f.host.on_call = [&](const std::string& name) {
      if (after >= 0) ++after;
      else if (name == where) after = 0, f.session.Cancel();
    };
    (void)ErrorOf([&] { (void)f.Run("SELECT id, acme_sum(x), acme_sum(g) FROM t GROUP BY id", 1); }, ErrorCode::Cancelled);
    CHECK(after < (where == "create" ? 256 : 1));
    f.CheckEmpty();
  }
}

// A state of this size is stored in the engine's blocks.
struct Block { char bytes[1024]; };
Aggregate<Block> Counting(std::function<void()> on_create) {
  return {
      .arguments = {Type::Int64},
      .result = Type::Int64,
      .create = [on_create = std::move(on_create)](const AggregateRequest&) { on_create(); return Block{}; },
      .update = [](const Batch&, AggregateStates<Block>) {},
      .merge = [](auto, auto) {},
      .finish = [](AggregateStates<const Block> states) { return FixtureBatch(kResult, {Cells(states.size(), 1)}); },
  };
}

// The sort ends before the second grouping begins, and nothing of the first is left then.
void GivesBackItsBlocks() {
  Fixture f;
  uint64_t held = 0;
  f.session.RegisterAggregate("acme_first", Counting([] {}));
  f.session.RegisterAggregate("acme_second", Counting([&] { if (!held) held = f.runtime->stats().working_live_bytes; }));
  (void)f.Run("SELECT acme_second(n) FROM (SELECT id, acme_first(x) AS n FROM t GROUP BY id ORDER BY n, id) GROUP BY n", 1);
  CHECK(held > 0 && held < 6000 * sizeof(Block) / 2);
}

// Neither is anything left once a LIMIT has enough groups. Their results are still in the states then.
void ALimitEndsTheStates() {
  Fixture f;
  int64_t living = -1;
  f.session.RegisterAggregate("acme_second", Counting([&] { if (living < 0) living = f.host.living; }));
  detail::host_group_settings = {.result_bytes = 1};
  const std::string some = "(SELECT id, acme_sum(x) AS n FROM t GROUP BY id LIMIT 3)";
  CHECK(Read(f.Run("SELECT count(*), acme_second(n) FROM " + some, 1), false) == (Rows{{3, 1}}));
  CHECK(living == 0);
  f.CheckEmpty();
}

// A state that others can ask about after it is gone.
struct Living {
  std::mutex mutex;
  std::set<const void*> states;
};
struct Tracked {
  explicit Tracked(Living& living) : living(living) {
    std::lock_guard lock(living.mutex);
    living.states.insert(this);
  }
  Tracked(const Tracked&) = delete;
  ~Tracked() {
    std::lock_guard lock(living.mutex);
    living.states.erase(this);
  }
  Living& living;
};

// A thread leaves the step while no other is in it. Before it looks whether the step has ended, another one comes
// in and works, and a LIMIT ends the step. The first thread must not free what the other one uses.
// The test runs the step itself. In a query, the thread that is held here can be the one that all others wait for.
void ALimitWaitsForTheLastThread() {
  Living living;
  Fixture f;
  std::latch outside(1), working(1), stopped(1), left(1);
  std::atomic<int> finishes{0};
  std::thread::id leaving;
  bool held = false, reached = false, freed = false;
  f.session.RegisterAggregate("acme_tracked", Aggregate<Tracked>{
      .arguments = {Type::Int64},
      .result = Type::Int64,
      .create = [&](const AggregateRequest&) { return Tracked(living); },
      .update = [](const Batch&, AggregateStates<Tracked>) {},
      .merge = [](auto, auto) {},
      .finish = [&](AggregateStates<const Tracked> states) {
        std::vector<const void*> mine;
        for (size_t i = 0; i < states.size(); ++i) mine.push_back(&states[i]);
        if (++finishes == 2) {  // The other thread, see below.
          working.count_down();
          left.wait();
          std::lock_guard lock(living.mutex);
          reached = true;
          freed = !std::ranges::all_of(mine, [&](const void* state) { return living.states.contains(state); });
        }
        return FixtureBatch(kResult, {Cells(mine.size(), 1)});
      },
  });
  const std::function<void(std::string_view)> on_visit = [&](std::string_view what) {
    if (what == "stopped") stopped.count_down();
    if (std::this_thread::get_id() != leaving) return;
    if (what == "empty") {
      held = true;
      outside.count_down();
      stopped.wait();
    }
    if (what == "out" && held) left.count_down();
  };
  detail::host_group_settings = {.merge_in_pairs = -1, .on_visit = &on_visit};

  const auto query = f.session.Sql("SELECT id, acme_tracked(x) FROM t GROUP BY id");
  auto plan = detail::QueryAccess::Data(query).plan;
  while (!plan->host_groups) plan = plan->upstream;
  const Schema input = plan->upstream ? plan->upstream->schema : kInput;
  // Each of two contexts has a batch and then hands out half of the groups.
  const auto rows = std::make_shared<detail::OutputState>(), output = std::make_shared<detail::OutputState>();
  rows->max_buffered = output->max_buffered = 2;
  for (int64_t batch = 0; batch < 2; ++batch) {
    Cells numbers(1000);
    std::iota(numbers.begin(), numbers.end(), 1000 * batch);
    rows->PushBatch(FixtureBatch(input, std::vector<Cells>(input.fields.size(), numbers)));
  }
  rows->finished = true;
  const auto step = std::make_shared<detail::PreparedPipeline>(
      detail::MakeHostGroupPipeline(std::make_shared<detail::Input>(input, rows), plan, output, 2, 16 << 20));
  detail::RuntimeAccess::Start(f.session, [&, step](detail::QueryState& state, size_t) {
    const auto go_on = [&](size_t context) { CHECK(step->invoke(state, context) == detail::InvokeResult::Ready); };
    go_on(0);
    go_on(1);
    while (!finishes) go_on(0);
    leaving = std::this_thread::get_id();
    std::jthread other([&] {
      outside.wait();
      while (finishes < 2 && step->invoke(state, 1) == detail::InvokeResult::Ready) {}
      if (finishes < 2) working.count_down();
    });
    std::jthread limit([&] {
      working.wait();
      output->stopped = true;
      step->cancel_sources();
    });
    (void)step->invoke(state, 0);
    return detail::InvokeResult::Finished;
  })->Wait();
  CHECK(reached && !freed);
  CHECK(living.states.empty());
}

void MemoryLimit() {
  Fixture f(1 << 20);
  const auto keeps = [](size_t bytes, const Type& argument) {
    return Aggregate<std::pmr::vector<char>>{
        .arguments = {argument},
        .result = Type::Int64,
        .create = [bytes](const AggregateRequest& request) { return std::pmr::vector<char>(bytes, request.memory); },
        .update = [](const Batch&, AggregateStates<std::pmr::vector<char>>) {},
        .merge = [](auto, auto) {},
        .finish = [](AggregateStates<const std::pmr::vector<char>> states) {
          return FixtureBatch(kResult, {Cells(states.size(), 1)});
        },
    };
  };
  f.session.RegisterAggregate("acme_big", keeps(4000, Type::Int64));
  f.session.RegisterAggregate("acme_big_text", keeps(4000, Type::Utf8));
  f.session.RegisterAggregate("acme_small_text", keeps(4, Type::Utf8));
  // There is room for one state of this size, but not for a few.
  struct Large { char bytes[300000]; };
  f.session.RegisterAggregate("acme_large", Aggregate<Large>{
      .arguments = {Type::Int64},
      .result = Type::Int64,
      .create = [](const AggregateRequest&) { return Large{}; },
      .update = [](const Batch&, AggregateStates<Large>) {},
      .merge = [](auto, auto) {},
      .finish = [](AggregateStates<const Large> states) { return FixtureBatch(kResult, {Cells(states.size(), 1)}); },
  });
  CHECK(f.Run("SELECT acme_large(x) FROM t", 1).num_rows() == 1);
  // Ten groups fit, and six thousand do not.
  CHECK(f.Run("SELECT id % 10, acme_big(x) FROM t GROUP BY 1").num_rows() == 10);
  const auto error = ErrorOf([&] { (void)f.Run("SELECT id, acme_big(x) FROM t GROUP BY id"); }, ErrorCode::ResourceLimit);
  CHECK(Has(error, "; a GROUP BY with an aggregate function of the host ('acme_big') cannot use temporary files"));
  // The same if something else asks for the last bytes, here for one long text, which fits beside small states but not beside
  // large ones. If it is too long for both, the small states are not the reason.
  const auto text = [&](const std::string& name, int letters) {
    return f.Run("SELECT " + name + "(repeat('x', CASE id WHEN 5999 THEN " + std::to_string(letters) + " ELSE 1 END)) FROM t GROUP BY id % 200", 1);
  };
  CHECK(text("acme_big_text", 1).num_rows() == 200 && text("acme_small_text", 400'000).num_rows() == 200);
  CHECK(Has(ErrorOf([&] { (void)text("acme_big_text", 400'000); }, ErrorCode::ResourceLimit), "('acme_big_text') cannot use temporary files"));
  CHECK(!Has(ErrorOf([&] { (void)text("acme_small_text", 2'000'000); }, ErrorCode::ResourceLimit), "temporary files"));
  CHECK(f.runtime->stats().working_live_bytes == 0);
}

// One text column in Arrow's C layout, which owns its memory until Quixote releases it.
struct Texts {
  explicit Texts(size_t rows, size_t length) : ends(rows + 1), bytes(rows * length, 'x') {
    for (size_t r = 0; r <= rows; ++r) ends[r] = static_cast<int32_t>(r * length);
  }
  std::vector<int32_t> ends;
  std::string bytes;
  const void* buffers[3]{};
  const void* no_nulls = nullptr;
  ArrowArray column{};
  ArrowArray* columns[1]{&column};
};
Batch TextResult(size_t rows, size_t length) {
  auto* texts = new Texts(rows, length);
  texts->buffers[1] = texts->ends.data();
  texts->buffers[2] = texts->bytes.data();
  texts->column.length = static_cast<int64_t>(rows);
  texts->column.n_buffers = 3;
  texts->column.buffers = texts->buffers;
  texts->column.release = [](ArrowArray* a) { a->release = nullptr; };
  ArrowArray array{};
  array.length = static_cast<int64_t>(rows);
  array.n_buffers = 1;
  array.buffers = &texts->no_nulls;
  array.n_children = 1;
  array.children = texts->columns;
  array.private_data = texts;
  array.release = [](ArrowArray* a) {
    delete static_cast<Texts*>(a->private_data);
    a->release = nullptr;
  };
  ArrowSchema column{}, schema{};
  ArrowSchema* fields[1]{&column};
  column.format = "u";
  column.name = "r";
  column.release = [](ArrowSchema* s) { s->release = nullptr; };
  schema.format = "+s";
  schema.name = "";
  schema.n_children = 1;
  schema.children = fields;
  schema.release = [](ArrowSchema* s) { s->release = nullptr; };
  return ImportArray(&schema, &array);
}

// When the copy of a result does not fit, Quixote asks for fewer groups at a time, and for some of them again.
// An error of the host is final, also one about memory.
// The host can give other results when it is asked again, so both sides of a union read the same ones.
void ACommonPartRunsOnce() {
  Fixture f;
  std::atomic<uint64_t> rows{0};
  auto counted = Summing(f.host);
  counted.update = [&rows, update = counted.update](const Batch& arguments, AggregateStates<Values64> states) {
    rows += arguments.num_rows();
    update(arguments, states);
  };
  f.session.RegisterAggregate("acme_counted", counted);
  const std::string groups = "SELECT g, acme_counted(x) AS s FROM t GROUP BY g";
  for (const size_t contexts : {1, 4}) {
    const auto given = [&](const std::string& sql) {
      (void)f.Run(sql, contexts);
      return rows.exchange(0);
    };
    const auto once = given(groups);
    CHECK(once && given("WITH q AS (" + groups + ") SELECT s FROM q UNION ALL SELECT g + s FROM q") == once);
  }
}

// The number of threads for an unnest comes from the length of its lists. No column of the table tells it for the
// lists that the host makes, whose columns have other places than those of the input.
void NobodyKnowsHowLongAListOfTheHostIs() {
  Fixture f;
  f.session.RegisterAggregate("acme_items", Aggregate<int>{
      .arguments = {Type::Int64},
      .result = Type::List(Type::Int64),
      .create = [](const AggregateRequest&) { return 0; },
      .update = [](const Batch&, AggregateStates<int>) {},
      .merge = [](auto, auto) {},
      .finish = [](AggregateStates<const int>) -> Batch { throw std::logic_error("no query runs here"); },
  });
  for (const char* sql : {"SELECT unnest(acme_items(x)) FROM t GROUP BY g", "SELECT unnest(acme_items(x)) FROM t",
                          "SELECT unnest(l) FROM (SELECT g, acme_sum(x), acme_sum(id), count(x), acme_items(x) AS l FROM t GROUP BY g)"}) {
    const auto query = f.session.Sql(sql);
    const auto& data = detail::QueryAccess::Data(query);
    CHECK(data.input->table && !detail::MostRows(*data.plan, *data.input->table));
  }
}

void ResultsAreAskedForAgain() {
  Fixture f(256 << 10);
  std::atomic<size_t> asked{0}, most{0};
  auto text = Aggregate<int>{
      .arguments = {Type::Int64},
      .result = Type::Utf8,
      .create = [](const AggregateRequest&) { return 0; },
      .update = [](const Batch&, AggregateStates<int>) {},
      .merge = [](auto, auto) {},
      .finish = [&](AggregateStates<const int> states) {
        asked += states.size();
        most = std::max(most.load(), states.size());
        return TextResult(states.size(), 8000);
      },
  };
  f.session.RegisterAggregate("acme_text", text);
  // The first range has all groups, and their results take twice the memory of the query.
  detail::host_group_settings = {.result_bytes = 1 << 20, .first_groups = 64};
  const auto rows = f.Run("SELECT count(*), sum(length(r)) FROM (SELECT id % 64, acme_text(x) AS r FROM t GROUP BY 1)", 1);
  CHECK(Read(rows, true) == (Rows{{64, 512000}}));
  CHECK(asked > 64 && most == 64);

  std::atomic<int> refused{0};
  text.finish = [&](AggregateStates<const int>) -> Batch {
    ++refused;
    throw EngineError(ErrorCode::ResourceLimit, "the host has no room");
  };
  f.session.RegisterAggregate("acme_text", text);
  CHECK(ErrorOf([&] { (void)f.Run("SELECT acme_text(x) FROM t GROUP BY g", 1); }, ErrorCode::ResourceLimit) ==
        "the host has no room");
  CHECK(refused == 1);
}

void WrongResults() {
  Fixture f;
  const auto returns = [&](Batch batch) {
    auto aggregate = Summing(f.host);
    aggregate.finish = [batch](auto) { return batch; };
    f.session.RegisterAggregate("acme_wrong", std::move(aggregate));
    return [&f] { (void)f.Run("SELECT acme_wrong(x) FROM t"); };
  };
  CHECK(Has(ErrorOf(returns(FixtureBatch(kResult, {{1, 2}})), ErrorCode::Invalid), "2 rows for 1 groups"));
  CHECK(Has(ErrorOf(returns(FixtureBatch(kInput, {{1}, {1}, {1}})), ErrorCode::Type), "3 columns instead of one"));
  const Schema text{{{"r", Type::Float64, true, {}}}, {}};
  CHECK(Has(ErrorOf(returns(FixtureBatch(text, {{1}})), ErrorCode::Type), "instead of"));
}

void Names() {
  Fixture f;
  const auto add = [&](const std::string& name) { f.session.RegisterAggregate(name, Summing(f.host)); };
  const auto scalar = [&](const std::string& name) {
    f.session.RegisterFunction(name, {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::shared_ptr<FunctionEvaluator>(); }});
  };
  CHECK(Has(ErrorOf([&] { add("sum"); }, ErrorCode::Invalid), "built-in function with that name"));
  CHECK(Has(ErrorOf([&] { add("abs"); }, ErrorCode::Invalid), "built-in function with that name"));
  CHECK(Has(ErrorOf([&] { add("a b"); }, ErrorCode::Invalid), "letters, digits and underscores"));
  CHECK(Has(ErrorOf([&] { scalar("list_max"); }, ErrorCode::Invalid), "built-in function with that name"));
  scalar("list_median");  // The error for this name tells another way, but there is no such function.
  scalar("acme_f");
  CHECK(Has(ErrorOf([&] { add("ACME_F"); }, ErrorCode::Invalid), "a scalar function with that name"));
  CHECK(Has(ErrorOf([&] { scalar("Acme_Sum"); }, ErrorCode::Invalid), "an aggregate function with that name"));
  auto incomplete = Summing(f.host);
  incomplete.merge = nullptr;
  CHECK(Has(ErrorOf([&] { f.session.RegisterAggregate("acme_g", incomplete); }, ErrorCode::Invalid), "merge"));

  // A plan keeps the function it was made with.
  const auto planned = f.session.Sql("SELECT ACME_sum(x) FROM t");
  CHECK(f.session.UnregisterAggregate("Acme_Sum"));
  CHECK(!f.session.UnregisterAggregate("acme_sum"));
  CHECK(planned.Collect().num_rows() == 1);
  (void)ErrorOf([&] { (void)f.Run("SELECT acme_sum(x) FROM t"); }, ErrorCode::NotImplemented);
}

// What is refused is valid with the built-in function, so it is the host's function that is in the way.
void Refusals() {
  Fixture f;
  struct Refusal { const char *sql, *message; };
  const std::vector<Refusal> refusals{
      {"SELECT @(DISTINCT x) FROM t", "DISTINCT is not supported"},
      {"SELECT @(x ORDER BY id) FROM t", "ORDER BY is not supported"},
      {"SELECT @(x) OVER (PARTITION BY g) FROM t", "not supported with OVER"},
      {"SELECT g, @(x), count(DISTINCT id) FROM t GROUP BY g", "DISTINCT is not supported beside"},
      {"SELECT g, (SELECT @(u.x) FROM t u WHERE u.id = t.id) FROM t", "columns of the outer query"},
  };
  for (const auto& [sql, message] : refusals) {
    (void)f.Run(With(sql, "sum"));
    CHECK(Has(ErrorOf([&] { (void)f.Run(With(sql, "acme_sum")); }, ErrorCode::NotImplemented), message));
  }
  CHECK(Has(ErrorOf([&] { (void)f.Run("SELECT acme_sum('a') FROM t"); }, ErrorCode::Type), "argument 1"));
  CHECK(Has(ErrorOf([&] { (void)f.Run("SELECT acme_sum(x, x) FROM t"); }, ErrorCode::Invalid), "requires 1 argument"));
  CHECK(Has(ErrorOf([&] { (void)f.Run("SELECT acme_sum(sum(x)) FROM t"); }, ErrorCode::Invalid), "nested aggregate"));
  CHECK(Has(ErrorOf([&] { (void)f.Run("SELECT id FROM t WHERE acme_sum(x) > 1"); }, ErrorCode::Invalid), "not allowed here"));
  (void)f.session.Execute("CREATE TABLE stored AS SELECT * FROM t");
  CHECK(Has(ErrorOf([&] { (void)f.session.Execute("CREATE VIEW v AS SELECT acme_sum(x) FROM stored"); },
                    ErrorCode::Invalid), "CREATE TEMP VIEW"));
  (void)f.session.Execute("CREATE TEMP VIEW v AS SELECT acme_sum(x) AS s FROM stored");
  CHECK(Read(f.Run("SELECT s FROM v"), false) == Read(f.Run("SELECT sum(x) FROM t"), false));
}
}  // namespace

int main(int argc, char** argv) {
  const std::pair<const char*, void (*)()> tests[]{
      {"SameAsSum", SameAsSum}, {"StatesAreMerged", StatesAreMerged},
      {"FewRowsKeepAllThreads", FewRowsKeepAllThreads},
      {"FilteredRowsStayAway", FilteredRowsStayAway},
      {"ScalarFunctionsReadResults", ScalarFunctionsReadResults}, {"ErrorsOfTheHost", ErrorsOfTheHost},
      {"PlacesGoOnInTheNextBatch", PlacesGoOnInTheNextBatch},
      {"LateErrorInAStream", LateErrorInAStream}, {"CancelInEachCall", CancelInEachCall},
      {"CancelBeforeTheMerge", CancelBeforeTheMerge}, {"CancelStopsTheCalls", CancelStopsTheCalls}, {"GivesBackItsBlocks", GivesBackItsBlocks},
      {"ALimitEndsTheStates", ALimitEndsTheStates}, {"ALimitWaitsForTheLastThread", ALimitWaitsForTheLastThread},
      {"StopsEarly", StopsEarly},
      {"MemoryLimit", MemoryLimit}, {"ACommonPartRunsOnce", ACommonPartRunsOnce},
      {"NobodyKnowsHowLongAListOfTheHostIs", NobodyKnowsHowLongAListOfTheHostIs}, {"ResultsAreAskedForAgain", ResultsAreAskedForAgain},
      {"WrongResults", WrongResults}, {"Names", Names}, {"Refusals", Refusals}};
  int failed = 0;
  for (const auto& [name, test] : tests) {
    if (argc > 1 && std::string(argv[1]) != name) continue;
    std::cerr << name << std::endl;  // At once, so that the log of a run that hangs ends with it.
    try {
      test();
    } catch (const std::exception& error) {
      ++failed;
      std::cerr << "  failed: " << error.what() << std::endl;
    }
  }
  if (!failed) std::cout << "aggregate function tests passed\n";
  return failed != 0;
}
