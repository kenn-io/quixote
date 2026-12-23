// SPDX-License-Identifier: MIT
// Session::RegisterCatalog: SQL names tables that the host looks up when asked.
#include <algorithm>
#include <atomic>
#include <cctype>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <latch>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "array_fixture.h"
#include "failing_new.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "sql/ast.h"

using namespace quixote;

namespace {
using Resolve = std::function<std::optional<Query>(std::string_view, std::string_view)>;
using Cells = std::vector<Cell>;

const Schema kReviews{{{"id", Type::Int64, false, {}}, {"rating", Type::Int64, true, {}}}, {}};

Table Reviews(Cells ids, Cells ratings) {
  return Table::FromBatches(kReviews, {FixtureBatch(kReviews, {std::move(ids), std::move(ratings)})});
}

// A host catalog. It matches names without regard to case and records each call.
struct Host {
  std::map<std::string, std::function<std::optional<Query>()>> tables;
  std::vector<std::string> calls;
  std::mutex mutex;
  Resolve resolve() {
    return [this](std::string_view schema, std::string_view table) -> std::optional<Query> {
      auto name = std::string(schema) + "." + std::string(table);
      {
        std::lock_guard lock(mutex);
        calls.push_back(name);
      }
      std::ranges::transform(name, name.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
      const auto found = tables.find(name);
      return found == tables.end() ? std::nullopt : found->second();
    };
  }
  std::vector<std::string> TakeCalls() { return std::exchange(calls, {}); }
};
using Calls = std::vector<std::string>;

struct Fixture {
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({2, 2, 64 << 20});
  Session session{runtime, 16 << 20};
  Host host;
  Fixture() {
    host.tables["public.reviews"] = [this] { return session.FromTable(Reviews({1, 2, 3}, {5, 1, {}})); };
    host.tables["archive.reviews"] = [this] { return session.FromTable(Reviews({7}, {4})); };
    session.RegisterCatalog("feedback", host.resolve());
  }
  Cells Run(const std::string& sql, std::size_t column = 0) { return Values(session.Sql(sql).Collect(), column); }
};

template <class F>
std::string Fails(ErrorCode code, F run) {
  try { run(); }
  catch (const EngineError& error) {
    if (error.code() != code) throw;
    return error.what();
  }
  throw std::runtime_error("expected an error");
}
#define FAILS_WITH(text, statement)                                                   \
  do {                                                                                \
    const auto message = Fails(ErrorCode::Invalid, [&] { (void)(statement); });       \
    if (message.find(text) == std::string::npos)                                      \
      throw std::runtime_error(std::to_string(__LINE__) + ": got: " + message);       \
  } while (false)

void QualifiedNamesReachTheCatalog() {
  Fixture f;
  CHECK(f.Run("SELECT sum(rating) FROM feedback.public.reviews") == Cells{6});
  CHECK(f.Run("SELECT sum(rating) FROM feedback.archive.reviews") == Cells{4});
  CHECK(f.host.TakeCalls() == (Calls{"public.reviews", "archive.reviews"}));
  // The catalog matches in any case. The host gets the names as written.
  CHECK(f.Run("SELECT count(*) FROM \"FeedBack\".\"Public\".REVIEWS") == Cells{3});
  CHECK(f.host.TakeCalls() == Calls{"Public.REVIEWS"});

  const Schema products{{{"id", Type::Int64, false, {}}, {"price", Type::Int64, false, {}}}, {}};
  f.session.RegisterTable("products", Table::FromBatches(products, {FixtureBatch(products, {{1, 3}, {10, 30}})}));
  CHECK(f.Run("SELECT p.price FROM feedback.public.reviews AS r JOIN products AS p ON p.id = r.id "
              "WHERE r.rating < 6") == Cells{10});
  CHECK(f.Run("SELECT reviews.id FROM feedback.public.reviews ORDER BY reviews.id LIMIT 1") == Cells{1});
  f.host.TakeCalls();
  CHECK(f.session.Sql("DESCRIBE feedback.public.reviews").Collect().num_rows() == 2);
  CHECK(f.session.Execute("EXPLAIN SELECT * FROM feedback.public.reviews").table->num_rows() == 1);
  CHECK(f.host.TakeCalls().size() == 2);
}

void OtherNamesNeverReachIt() {
  Fixture f;
  f.session.RegisterTable("reviews", Reviews({9}, {9}));
  f.session.RegisterTable("feedback", Reviews({8}, {8}));
  // Catalogs with the names of the local schemas do not capture two-part names.
  f.session.RegisterCatalog("main", f.host.resolve());
  f.session.RegisterCatalog("temp", f.host.resolve());
  f.session.RegisterQuery("t", f.session.FromTable(Reviews({6}, {6})));
  CHECK(f.Run("SELECT id FROM reviews") == Cells{9});
  CHECK(f.Run("SELECT id FROM main.reviews") == Cells{9});
  CHECK(f.Run("SELECT id FROM quixote.main.reviews") == Cells{9});
  CHECK(f.Run("SELECT id FROM feedback") == Cells{8});
  CHECK(f.Run("SELECT id FROM temp.t") == Cells{6});
  CHECK(f.Run("SELECT id FROM quixote.temp.t") == Cells{6});
  CHECK(f.Run("WITH reviews AS (SELECT 5 AS id) SELECT CAST(id AS BIGINT) FROM reviews") == Cells{5});
  const auto given = f.session.FromTable(Reviews({4}, {4}));
  CHECK(Values(f.session.Sql("SELECT id FROM \"feedback.public.reviews\"",
                             {{"feedback.public.reviews", given}}).Collect()) == Cells{4});
  FAILS_WITH("unknown table or view: feedback.reviews", f.session.Sql("SELECT 1 FROM feedback.reviews"));
  FAILS_WITH("unknown catalog: other", f.session.Sql("SELECT 1 FROM other.public.reviews"));
  CHECK(f.host.calls.empty());
  // A schema of the host may be called temp.
  f.host.tables["temp.reviews"] = [&] { return f.session.FromTable(Reviews({3}, {3})); };
  CHECK(f.Run("SELECT id FROM feedback.temp.reviews") == Cells{3});
}

// Rows differ between opens, so two lookups or two opens would show.
struct Counting final : BatchSource {
  Counting(Schema schema, std::vector<std::size_t> columns, int64_t base)
      : schema_(std::move(schema)), columns_(std::move(columns)), base_(base) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    if (std::exchange(done_, true)) return {};
    if (columns_.empty()) {  // Counting rows needs none, but it does need the rows.
      auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 65536);
      return detail::MakeBatch(budget, schema_, 2, {});
    }
    std::vector<Cells> values;
    for (const auto c : columns_) values.push_back(c == 0 ? Cells{base_, base_ + 1} : Cells{base_, base_});
    return FixtureBatch(schema_, values);
  }
  void RequestCancel() noexcept override {}
  Schema schema_;
  std::vector<std::size_t> columns_;
  int64_t base_;
  bool done_ = false;
};

void AStatementLooksANameUpOnce() {
  Fixture f;
  std::atomic<int> opens{0};
  f.host.tables["public.live"] = [&] {
    return f.session.FromSource(kReviews, [&](const ScanRequest& request) {
      Schema narrowed;
      for (const auto c : request.columns) narrowed.fields.push_back(kReviews.fields[c]);
      return std::make_shared<Counting>(std::move(narrowed), request.columns, 100 * ++opens);
    });
  };
  f.session.Execute("CREATE TEMP VIEW seen AS SELECT id, rating FROM feedback.public.live");
  f.session.Execute("CREATE TABLE copy AS SELECT id, rating FROM feedback.archive.reviews");
  CHECK(opens == 0);  // Planning, here for the view, reads no rows.
  auto once = [&](const std::string& sql, int64_t rows) {
    f.host.TakeCalls();
    opens = 0;
    const auto result = f.session.Execute(sql);
    if (f.host.TakeCalls().size() != 1 || opens != 1) throw std::runtime_error("read more than once: " + sql);
    if (result.table && Values(*result.table) != Cells{rows}) throw std::runtime_error("wrong rows: " + sql);
  };
  once("SELECT count(*) FROM feedback.public.live a JOIN Feedback.PUBLIC.Live b ON a.id = b.id", 2);
  once("SELECT count(*) FROM (SELECT id FROM feedback.public.live UNION ALL SELECT rating FROM feedback.public.live)", 4);
  once("SELECT count(*) FROM feedback.public.live a JOIN seen b ON a.id = b.id", 2);
  once("SELECT count(*) FROM feedback.public.live a WHERE id = "
       "(SELECT max(b.id) FROM feedback.public.live b WHERE b.rating = a.rating)", 1);
  once("SELECT count(*) FROM feedback.public.live WHERE id IN (SELECT id FROM feedback.public.live WHERE rating > 0)", 2);
  once("SELECT count(*) FROM feedback.public.live a, LATERAL (SELECT max(b.id) AS m FROM feedback.public.live b "
       "WHERE b.rating = a.rating) x", 2);
  // An INSERT with a star plans its query twice.
  once("INSERT INTO copy SELECT * FROM feedback.public.live", 0);
  CHECK(f.Run("SELECT count(*) FROM copy") == Cells{3});

  // Statements do not share what they looked up, also inside one script.
  f.host.TakeCalls();
  f.session.Execute("SELECT 1 FROM feedback.public.reviews; SELECT 1 FROM feedback.public.reviews");
  CHECK(f.host.TakeCalls().size() == 2);
}

// One query answers for every reference, also a query that gives other rows, or none,
// when it runs again.
void ReferencesShareAnyQuery() {
  Fixture f;
  const auto rows = [&] { return f.session.FromTable(Reviews({1, 2, 3, 4}, {4, 3, 2, 1})); };
  f.host.tables["q.once"] = [&] {
    return f.session.FromSource(std::make_shared<Counting>(kReviews, std::vector<std::size_t>{0, 1}, 1));
  };
  f.host.tables["q.limited"] = [&] { return rows().Limit(2); };
  f.host.tables["q.ranked"] = [&] {
    return rows().Window({}, {{"rating"}}, {RowNumber().Alias("n")}).Select({Col("id"), Col("n").Alias("rating")});
  };
  f.session.Execute("CREATE TABLE copy AS SELECT * FROM feedback.public.reviews WHERE id = 0");
  for (const auto& [table, count] : {std::pair{"once", 2}, {"limited", 2}, {"ranked", 4}}) {
    const auto name = std::string("feedback.q.") + table;
    CHECK(f.Run("SELECT count(*) FROM " + name + " a JOIN " + name + " b ON a.id = b.id") == Cells{count});
    CHECK(f.Run("SELECT count(*) FROM (SELECT id FROM " + name + " UNION ALL SELECT id FROM " + name + ")") ==
          Cells{2 * count});
    CHECK(f.session.Execute("INSERT INTO copy SELECT * FROM " + name).rows_affected == count);
  }
}

struct ProviderError : std::runtime_error {
  using std::runtime_error::runtime_error;
};

void ErrorsStayApart() {
  Fixture f;
  FAILS_WITH("unknown table or view: feedback.public.missing", f.session.Sql("SELECT 1 FROM feedback.public.missing"));
  f.host.tables["public.down"] = []() -> std::optional<Query> { throw EngineError(ErrorCode::IO, "no route to host"); };
  f.host.tables["public.odd"] = []() -> std::optional<Query> { throw ProviderError("token expired"); };
  f.session.RegisterTable("local", Reviews({1}, {1}));
  for (const std::string sql : {"SELECT 1 FROM feedback.public.$", "SELECT (SELECT max(id) FROM feedback.public.$)",
                                "SELECT 1 FROM local WHERE id IN (SELECT id FROM feedback.public.$)",
                                "SELECT 1 FROM local, LATERAL (SELECT id FROM feedback.public.$ WHERE id = local.id) x",
                                "INSERT INTO local SELECT * FROM feedback.public.$",
                                "CREATE TEMP VIEW v AS SELECT * FROM feedback.public.$", "DESCRIBE feedback.public.$"}) {
    auto with = [&](const std::string& table) {
      auto text = sql;
      return text.replace(text.find('$'), 1, table);
    };
    CHECK(Fails(ErrorCode::IO, [&] { (void)f.session.Execute(with("down")); }) == "no route to host");
    std::string message;
    try { (void)f.session.Execute(with("odd")); }
    catch (const ProviderError& error) { message = error.what(); }
    CHECK(message == "token expired");
  }
  Session other(f.runtime, 16 << 20);
  f.host.tables["public.foreign"] = [&] { return other.FromTable(Reviews({1}, {1})); };
  FAILS_WITH("does not belong to this session", f.session.Sql("SELECT 1 FROM feedback.public.foreign"));
}

void ViewsLookNamesUpWhenRead() {
  Fixture f;
  f.session.Execute("CREATE TEMP VIEW totals AS SELECT sum(rating) AS total FROM feedback.public.reviews");
  f.session.Execute("CREATE TEMP VIEW outermost AS SELECT total FROM totals");
  CHECK(f.Run("SELECT total FROM outermost") == Cells{6});
  f.host.tables["public.reviews"] = [&] { return f.session.FromTable(Reviews({1}, {50})); };
  CHECK(f.Run("SELECT total FROM outermost") == Cells{50});

  // The refusal comes before a lookup and does not depend on the table.
  f.host.TakeCalls();
  FAILS_WITH("persistent view", f.session.Execute("CREATE VIEW kept AS SELECT * FROM feedback.public.reviews"));
  FAILS_WITH("persistent view", f.session.Execute("CREATE VIEW kept AS SELECT * FROM feedback.public.missing"));
  CHECK(f.host.TakeCalls().empty());

  // Listing neither asks the host nor fails with it. It reports the columns that
  // the views had when they were created.
  f.session.RegisterCatalog("feedback", [&](auto, auto) -> std::optional<Query> {
    f.host.calls.push_back("listed");
    throw ProviderError("offline");
  });
  const auto listed = f.session.ListTables();
  CHECK(listed.size() == 2);
  for (const auto& entry : listed)
    CHECK(entry.table_schema.fields.size() == 1 && entry.table_schema.fields[0].name == "total");
  CHECK(f.session.Sql("SHOW TABLES").Collect().num_rows() == 2);
  CHECK(f.host.TakeCalls().empty());
  bool asked = false;
  try { (void)f.session.GetTableSchema("outermost"); } catch (const ProviderError&) { asked = true; }
  CHECK(asked);

  CHECK(f.session.UnregisterCatalog("feedback"));
  FAILS_WITH("unknown catalog: feedback", f.session.Sql("SELECT * FROM outermost"));
}

void WritesAreRefused() {
  Fixture f;
  for (const std::string sql : {
           "INSERT INTO feedback.public.reviews VALUES (1, 1)", "UPDATE feedback.public.reviews SET rating = 1",
           "DELETE FROM feedback.public.reviews", "CREATE TABLE feedback.public.x AS SELECT 1 AS a",
           "CREATE TABLE IF NOT EXISTS feedback.temp.x AS SELECT 1 AS a", "CREATE VIEW feedback.public.v AS SELECT 1 AS a",
           "CREATE TEMP VIEW feedback.public.v AS SELECT 1 AS a", "DROP TABLE feedback.public.reviews",
           "DROP TABLE IF EXISTS FEEDBACK.public.reviews", "DROP VIEW IF EXISTS feedback.public.v",
           "ALTER TABLE feedback.public.reviews ADD PRIMARY KEY (id) NOT ENFORCED"})
    FAILS_WITH("read-only", f.session.Execute(sql));
  CHECK(f.host.calls.empty());
  FAILS_WITH("unknown catalog: other", f.session.Execute("DROP TABLE IF EXISTS other.public.reviews"));
  // Reading from it into the session's own tables works.
  f.session.Execute("CREATE TABLE mine AS SELECT * FROM feedback.public.reviews");
  f.session.Execute("UPDATE mine SET rating = 0 WHERE id IN (SELECT id FROM feedback.public.reviews WHERE rating > 1)");
  f.session.Execute("DELETE FROM mine WHERE id NOT IN (SELECT id FROM feedback.public.reviews WHERE id < 3)");
  CHECK(f.Run("SELECT rating FROM mine ORDER BY id") == (Cells{0, 1}));
}

void RegistrationRules() {
  Fixture f;
  FAILS_WITH("catalog name", f.session.RegisterCatalog("", f.host.resolve()));
  FAILS_WITH("quixote", f.session.RegisterCatalog("quixote", f.host.resolve()));
  FAILS_WITH("QUIXOTE", f.session.RegisterCatalog("QUIXOTE", f.host.resolve()));
  FAILS_WITH("function", f.session.RegisterCatalog("x", Resolve{}));
  // Registering in another case replaces the function.
  f.session.RegisterCatalog("FEEDBACK", [&](auto, auto) { return f.session.FromTable(Reviews({42}, {42})); });
  CHECK(f.Run("SELECT id FROM feedback.any.thing") == Cells{42});
  // Tables and catalogs are named independently.
  f.session.RegisterTable("feedback", Reviews({8}, {8}));
  CHECK(f.session.Unregister("feedback"));
  CHECK(f.Run("SELECT id FROM feedback.any.thing") == Cells{42});
  f.session.RegisterTable("feedback", Reviews({8}, {8}));
  CHECK(f.session.UnregisterCatalog("FeedBack"));
  CHECK(!f.session.UnregisterCatalog("feedback") && !f.session.UnregisterCatalog("quixote"));
  CHECK(f.Run("SELECT id FROM feedback") == Cells{8});
  f.session.Close();
  FAILS_WITH("closed", f.session.RegisterCatalog("late", f.host.resolve()));
  FAILS_WITH("closed", f.session.UnregisterCatalog("late"));
}

// A function whose destruction calls back into the session. Destroying it while
// the session holds a lock would deadlock.
struct Reentrant {
  explicit Reentrant(Session& s) : session(&s) {}
  ~Reentrant() {
    FailNewAfter(-1);
    try { (void)session->UnregisterCatalog("anything"); } catch (const EngineError&) {}
    ++destroyed;
  }
  Session* session;
  static inline int destroyed = 0;
};
Resolve Holding(Session& session) {
  return [&session, held = std::make_shared<Reentrant>(session)](auto, auto) -> std::optional<Query> {
    return session.FromTable(Reviews({1, 2}, {1, 2}));
  };
}

void FunctionsLiveInTheSessionAlone() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  Reentrant::destroyed = 0;
  session.RegisterCatalog("c", Holding(session));
  // Neither a planned query nor a running one keeps the function.
  const auto query = session.Sql("SELECT id FROM c.s.t");
  auto stream = query.Stream();
  session.RegisterCatalog("c", Holding(session));
  CHECK(Reentrant::destroyed == 1);
  CHECK(session.UnregisterCatalog("c"));
  CHECK(Reentrant::destroyed == 2);
  CHECK(stream.Next()->num_rows() == 2);
  CHECK(Values(query.Collect()) == (Cells{1, 2}));

  // A registration that fails at any allocation changes nothing.
  session.RegisterCatalog("c", [&](auto, auto) { return session.FromTable(Reviews({7}, {7})); });
  for (int n = 0;; ++n) {
    auto next = Holding(session);
    const int before = Reentrant::destroyed;
    bool failed = false;
    FailNewAfter(n);
    try { session.RegisterCatalog("c", std::move(next)); } catch (const std::bad_alloc&) { failed = true; }
    FailNewAfter(-1);
    CHECK(Values(session.Sql("SELECT id FROM c.s.t").Collect()) == (failed ? Cells{7} : Cells{1, 2}));
    if (!failed) break;
    next = nullptr;
    CHECK(Reentrant::destroyed == before + 1);
  }
  int before = Reentrant::destroyed;
  session.Close();
  CHECK(Reentrant::destroyed == before + 1);
  before = Reentrant::destroyed;
  FAILS_WITH("closed", session.RegisterCatalog("c", Holding(session)));
  CHECK(Reentrant::destroyed == before + 1);
}

// Waits as a host would for a server that does not answer. Only the token ends it.
void WaitForStop(const std::stop_token& stop) {
  std::mutex mutex;
  std::condition_variable_any changed;
  std::unique_lock lock(mutex);
  changed.wait(lock, stop, [] { return false; });
}

// Runs `statement` on its own thread and returns the error that it ends with, or nothing.
class Planning {
 public:
  explicit Planning(std::function<void()> statement)
      : thread_([this, statement = std::move(statement)] {
          try { statement(); }
          catch (const EngineError& error) { code_ = error.code(); }
          catch (...) { other_ = true; }
        }) {}
  std::optional<ErrorCode> Join() {
    thread_.join();
    if (other_) throw std::runtime_error("expected an engine error");
    return code_;
  }
 private:
  std::optional<ErrorCode> code_;
  bool other_ = false;
  std::thread thread_;
};

void LookupsHoldNoLock() {
  Fixture f;
  // Neither call returns until both threads are inside the function.
  std::latch together{2};
  f.session.RegisterCatalog("slow", [&](auto, auto) {
    together.arrive_and_wait();
    return f.session.FromTable(Reviews({1}, {1}));
  });
  std::optional<Query> first, second;
  std::thread other([&] { first = f.session.Sql("SELECT id FROM slow.s.t"); });
  second = f.session.Sql("SELECT id FROM slow.s.t");
  other.join();
  CHECK(Values(first->Collect()) == Cells{1} && Values(second->Collect()) == Cells{1});

  // Unregistering does not wait for a call that runs. That call completes.
  std::latch entered{1}, release{1};
  f.session.RegisterCatalog("slow", [&](auto, auto) {
    entered.count_down();
    release.wait();
    return f.session.FromTable(Reviews({2}, {2}));
  });
  std::thread planning([&] { first = f.session.Sql("SELECT a.id FROM slow.s.t a JOIN slow.s.t b ON a.id = b.id"); });
  entered.wait();
  CHECK(f.session.UnregisterCatalog("slow"));
  release.count_down();
  planning.join();
  CHECK(Values(first->Collect()) == Cells{2});
  FAILS_WITH("unknown catalog", f.session.Sql("SELECT 1 FROM slow.s.t"));

  // The function may use the session, and may remove itself.
  f.session.RegisterCatalog("own", [&](auto, auto) {
    CHECK(f.session.UnregisterCatalog("own"));
    f.session.RegisterTable("found", Reviews({3}, {3}));
    return f.session.Sql("SELECT id FROM found");
  });
  CHECK(f.Run("SELECT id FROM own.s.t") == Cells{3});

  // Closing does not wait for a call that runs either. The statement ends when the call does.
  std::latch inside{1}, closed{1};
  f.session.RegisterCatalog("slow", [&](auto, auto) {
    inside.count_down();
    closed.wait();
    return f.session.FromTable(Reviews({2}, {2}));
  });
  Planning last([&] { (void)f.session.Sql("SELECT id FROM slow.s.t"); });
  inside.wait();
  f.session.Close();
  closed.count_down();
  CHECK(last.Join() == ErrorCode::Cancelled);
}

void CyclesAreReported() {
  Fixture f;
  auto sql = [&](const std::string& text) { return [&f, text] { return f.session.Sql(text); }; };
  f.host.tables["s.self"] = sql("SELECT * FROM feedback.s.SELF");
  f.host.tables["s.a"] = sql("SELECT * FROM feedback.s.b");
  f.host.tables["s.b"] = sql("SELECT * FROM feedback.s.a");
  FAILS_WITH("cyclic", f.session.Sql("SELECT * FROM feedback.s.self"));
  FAILS_WITH("cyclic", f.session.Sql("SELECT * FROM feedback.s.a"));
  f.host.tables["s.viewed"] = sql("SELECT id FROM feedback.public.reviews");
  f.session.Execute("CREATE TEMP VIEW through AS SELECT id FROM feedback.s.viewed");
  f.host.tables["s.viewed"] = sql("SELECT id FROM through");
  FAILS_WITH("cyclic", f.session.Sql("SELECT * FROM through"));
  // A function that renews its own registration is still the same catalog.
  Resolve renewing = [&](auto, auto) -> std::optional<Query> {
    f.session.RegisterCatalog("renewed", renewing);
    return f.session.Sql("SELECT * FROM renewed.s.t");
  };
  f.session.RegisterCatalog("renewed", renewing);
  FAILS_WITH("cyclic", f.session.Sql("SELECT * FROM renewed.s.t"));
  // The same name in another session is another table.
  Session other(f.runtime, 16 << 20);
  other.RegisterCatalog("feedback", [&](auto, auto) { return other.FromTable(Reviews({1, 2}, {1, 2})); });
  f.host.tables["s.copied"] = [&] {
    return f.session.FromTable(other.Sql("SELECT * FROM feedback.s.copied").Collect());
  };
  CHECK(f.Run("SELECT count(*) FROM feedback.s.copied") == Cells{2});
  // Nesting without a cycle is fine, also right after a failure.
  f.host.tables["s.b"] = sql("SELECT * FROM feedback.public.reviews");
  CHECK(f.Run("SELECT count(*) FROM feedback.s.a") == Cells{3});
}

void CancelReachesAWaitingLookup() {
  Fixture f;
  std::latch entered{1};
  std::atomic<bool> stalls{true};
  f.session.RegisterCatalog("remote", [&](auto, auto, std::stop_token stop) -> std::optional<Query> {
    if (stalls) {
      entered.count_down();
      WaitForStop(stop);
      return std::nullopt;  // not "unknown table"
    }
    CHECK(stop.stop_possible() && !stop.stop_requested());
    return f.session.FromTable(Reviews({1, 2}, {3, 4}));
  });
  Planning planning([&] { (void)f.session.Sql("SELECT * FROM remote.data.t"); });
  entered.wait();
  f.session.Cancel();
  CHECK(planning.Join() == ErrorCode::Cancelled);
  // Later statements have a token of their own.
  stalls = false;
  CHECK(f.Run("SELECT sum(rating) FROM remote.data.t") == Cells{7});
}

// The host may answer, fail or not know the table. Once it was told to stop, the statement was cancelled.
void NothingCountsAfterCancel() {
  Fixture f;
  const std::function<std::optional<Query>()> endings[]{
      [&] { return f.session.FromTable(Reviews({1}, {1})); },
      [] { return std::nullopt; },
      []() -> std::optional<Query> { throw std::runtime_error("connection lost"); },
      []() -> std::optional<Query> { throw EngineError(ErrorCode::IO, "timeout"); },
  };
  for (const auto& end : endings) {
    for (const bool with_token : {true, false}) {
      std::vector<std::string> looked_up;
      const auto resolve = [&](std::string_view table) {
        looked_up.emplace_back(table);
        f.session.Cancel();
        return end();
      };
      if (with_token) {
        f.session.RegisterCatalog("remote", [&](auto, auto table, std::stop_token stop) {
          CHECK(!stop.stop_requested());
          struct Told { const std::stop_token& stop; ~Told() { if (!stop.stop_requested()) std::terminate(); } } told{stop};
          return resolve(table);
        });
      } else {
        f.session.RegisterCatalog("remote", [&](auto, auto table) { return resolve(table); });
      }
      const std::string both = "SELECT a.id FROM remote.s.t a JOIN remote.s.u b ON a.id = b.id";
      Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql(both); });
      Fails(ErrorCode::Cancelled, [&] { f.session.Execute("CREATE TABLE copied AS " + both + "; CREATE TABLE next AS SELECT 1 AS x"); });
      CHECK(looked_up == (Calls{"t", "t"}));  // never the second one
      FAILS_WITH("copied", f.session.Sql("SELECT * FROM copied"));
      FAILS_WITH("next", f.session.Sql("SELECT * FROM next"));
    }
  }
  // A view, read by a statement or described.
  f.session.RegisterCatalog("remote", [&](auto, auto) { return f.session.FromTable(Reviews({1}, {1})); });
  f.session.Execute("CREATE TEMP VIEW v AS SELECT id FROM remote.s.t");
  f.session.RegisterCatalog("remote", [&](auto, auto) {
    f.session.Cancel();
    return f.session.FromTable(Reviews({1}, {1}));
  });
  Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql("SELECT * FROM v"); });
  Fails(ErrorCode::Cancelled, [&] { (void)f.session.GetTableSchema("v"); });
}

void CloseReachesAWaitingLookup() {
  Fixture f;
  std::latch entered{1};
  f.session.RegisterCatalog("remote", [&](auto, auto, std::stop_token stop) -> std::optional<Query> {
    entered.count_down();
    WaitForStop(stop);
    return std::nullopt;
  });
  Planning planning([&] { (void)f.session.Sql("SELECT * FROM remote.data.t"); });
  entered.wait();
  f.session.Close();
  CHECK(planning.Join() == ErrorCode::Cancelled);
}

void EachStatementHasItsOwnToken() {
  Fixture f;
  // Two statements at once are both told, on the thread that cancels and before Cancel() returns.
  std::latch entered{2};
  std::atomic<int> told{0};
  const auto canceller = std::this_thread::get_id();
  f.session.RegisterCatalog("remote", [&](auto, auto, std::stop_token stop) -> std::optional<Query> {
    const std::stop_callback callback(stop, [&] { told += std::this_thread::get_id() == canceller; });
    entered.count_down();
    WaitForStop(stop);
    return std::nullopt;
  });
  Planning first([&] { (void)f.session.Sql("SELECT * FROM remote.data.t"); });
  Planning second([&] { f.session.Execute("SELECT * FROM remote.data.u"); });
  entered.wait();
  f.session.Cancel();
  CHECK(told == 2);
  CHECK(first.Join() == ErrorCode::Cancelled && second.Join() == ErrorCode::Cancelled);

  // Lookups of one statement share a token. A statement that a lookup plans has its own, and is told as well.
  std::vector<std::stop_token> tokens;
  f.session.RegisterCatalog("remote", [&](auto, auto table, std::stop_token stop) -> std::optional<Query> {
    tokens.push_back(stop);
    if (table == "outer") return f.session.Sql("SELECT * FROM remote.s.inner");
    return f.session.FromTable(Reviews({1}, {1}));
  });
  const auto query = f.session.Sql("SELECT a.id FROM remote.s.t a, remote.s.outer b");
  CHECK(tokens.size() == 3 && tokens[0] == tokens[1] && tokens[1] != tokens[2]);
  // A cancel after a statement has ended changes nothing for it.
  f.session.Cancel();
  CHECK(std::ranges::none_of(tokens, [](const auto& token) { return token.stop_requested(); }));
  CHECK(Values(query.Collect()) == Cells{1});

  f.session.RegisterCatalog("remote", [&](auto, auto table, std::stop_token stop) -> std::optional<Query> {
    tokens.push_back(stop);
    if (table == "outer") return f.session.Sql("SELECT * FROM remote.s.inner");
    f.session.Cancel();
    return f.session.FromTable(Reviews({1}, {1}));
  });
  tokens.clear();
  Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql("SELECT * FROM remote.s.outer"); });
  CHECK(tokens.size() == 2 && tokens[0].stop_requested() && tokens[1].stop_requested());

  // One that starts after the cancel, but for a lookup that was cancelled, does not ask the host. That holds
  // for a session of its own too.
  Session helper(f.runtime, 16 << 20);
  for (auto* session : {&f.session, &helper}) {
    session->RegisterCatalog("stalled", [](auto, auto) -> std::optional<Query> { std::terminate(); });
    f.session.RegisterCatalog("remote", [&](auto, auto) {
      f.session.Cancel();
      return f.session.FromTable(session->Sql("SELECT * FROM stalled.s.t").Collect());
    });
    Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql("SELECT * FROM remote.s.t"); });
  }
  // The token of such a statement is told when the outer one is.
  bool told_inside = false;
  helper.RegisterCatalog("stalled", [&](auto, auto, std::stop_token stop) -> std::optional<Query> {
    f.session.Cancel();
    told_inside = stop.stop_requested();
    return std::nullopt;
  });
  f.session.RegisterCatalog("remote", [&](auto, auto) {
    return f.session.FromTable(helper.Sql("SELECT * FROM stalled.s.t").Collect());
  });
  Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql("SELECT * FROM remote.s.t"); });
  CHECK(told_inside);
  // Later statements on the same thread are not concerned.
  CHECK(f.Run("SELECT id FROM feedback.archive.reviews") == Cells{7});

  // Another session is not affected.
  Session other(f.runtime, 16 << 20);
  other.RegisterCatalog("remote", [&](auto, auto, std::stop_token stop) {
    f.session.Cancel();
    CHECK(!stop.stop_requested());
    return other.FromTable(Reviews({5}, {5}));
  });
  CHECK(Values(other.Sql("SELECT id FROM remote.s.t").Collect()) == Cells{5});
}

// A callback of the host runs without a lock of the session, so another thread can plan meanwhile. What
// starts then is a later statement, also if it is still being planned when Cancel() goes on.
void CancelHoldsNoLock() {
  Fixture f;
  std::latch entered{2}, later_entered{1}, go_on{1};
  std::optional<Planning> later;
  std::atomic<bool> started{false}, later_told{false};
  f.session.RegisterCatalog("remote", [&](auto, auto table, std::stop_token stop) -> std::optional<Query> {
    if (table == "later") {
      later_entered.count_down();
      go_on.wait();
      later_told = stop.stop_requested();
      return f.session.FromTable(Reviews({7}, {7}));
    }
    const std::stop_callback callback(stop, [&] {
      if (started.exchange(true)) return;
      later.emplace([&] { CHECK(f.Run("SELECT id FROM remote.data.later") == Cells{7}); });
      later_entered.wait();
    });
    entered.count_down();
    WaitForStop(stop);
    return std::nullopt;
  });
  Planning first([&] { (void)f.session.Sql("SELECT * FROM remote.data.t"); });
  Planning second([&] { (void)f.session.Sql("SELECT * FROM remote.data.t"); });
  entered.wait();
  f.session.Cancel();
  go_on.count_down();
  CHECK(first.Join() == ErrorCode::Cancelled && second.Join() == ErrorCode::Cancelled);
  CHECK(!later->Join() && !later_told);
}

// Statements that come and go while others cancel: each one succeeds or was cancelled, and none is left behind.
void CancelAtAnyTime() {
  Fixture f;
  f.session.RegisterCatalog("remote", [&](auto, auto, std::stop_token stop) -> std::optional<Query> {
    if (stop.stop_requested()) return std::nullopt;
    return f.session.FromTable(f.session.Sql("SELECT * FROM feedback.archive.reviews").Collect());
  });
  std::atomic<int> planning{3};
  std::atomic<bool> wrong{false};
  std::vector<std::thread> threads;
  for (int t = 0; t < 3; ++t)
    threads.emplace_back([&] {
      for (int n = 0; n < 200; ++n) {
        try { (void)f.session.Sql("SELECT * FROM remote.s.t"); }
        catch (const EngineError& error) { if (error.code() != ErrorCode::Cancelled) wrong = true; }
      }
      --planning;
    });
  for (int t = 0; t < 2; ++t)
    threads.emplace_back([&] { while (planning) f.session.Cancel(); });
  for (auto& thread : threads) thread.join();
  CHECK(!wrong);
  CHECK(f.Run("SELECT id FROM remote.s.t") == Cells{7});
}

// Execute() plans, runs and publishes. A cancel between two of these steps finds no running query, and
// still ends the statement.
void CancelBetweenTheStepsOfAStatement() {
  Fixture f;
  // While Sql() plans, but not in a lookup of a catalog.
  const sql::TableResolver resolver = [&](std::string_view) {
    f.session.Cancel();
    return f.session.FromTable(Reviews({1}, {1}));
  };
  Fails(ErrorCode::Cancelled, [&] {
    (void)sql::PlanStatement(f.session, sql::ParseStatement("SELECT id FROM elsewhere"), {}, {}, resolver);
  });

  const auto statement = sql::ParseStatement("CREATE TABLE copied AS SELECT id FROM feedback.public.reviews");
  int steps = 0;
  (void)sql::ExecuteStatement(f.session, statement, {}, {}, {}, [&] { ++steps; return false; });
  f.session.Execute("DROP TABLE copied");
  CHECK(steps >= 4);
  for (int at = 1; at <= steps; ++at) {
    int step = 0;
    Fails(ErrorCode::Cancelled, [&] {
      (void)sql::ExecuteStatement(f.session, statement, {}, {}, {}, [&] {
        if (++step == at) f.session.Cancel();
        return false;
      });
    });
    FAILS_WITH("copied", f.session.Sql("SELECT * FROM copied"));
  }
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"qualified names", QualifiedNamesReachTheCatalog}, {"other names", OtherNamesNeverReachIt},
      {"one lookup", AStatementLooksANameUpOnce},         {"any query", ReferencesShareAnyQuery},
      {"errors", ErrorsStayApart},
      {"views", ViewsLookNamesUpWhenRead},                {"writes", WritesAreRefused},
      {"registration", RegistrationRules},                {"lifetime", FunctionsLiveInTheSessionAlone},
      {"no lock", LookupsHoldNoLock},                     {"cycles", CyclesAreReported},
      {"cancel", CancelReachesAWaitingLookup},            {"after cancel", NothingCountsAfterCancel},
      {"close", CloseReachesAWaitingLookup},              {"tokens", EachStatementHasItsOwnToken},
      {"cancel without lock", CancelHoldsNoLock},         {"cancel between steps", CancelBetweenTheStepsOfAStatement},
      {"cancel at any time", CancelAtAnyTime},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
