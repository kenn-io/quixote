// SPDX-License-Identifier: MIT
// Session::RegisterCatalog: SQL names tables that the host looks up when asked.
#include <algorithm>
#include <atomic>
#include <cctype>
#include <functional>
#include <iostream>
#include <latch>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#if defined(__GLIBC__)
#include <pthread.h>
#endif
#include "active_statement.h"
#include "array_fixture.h"
#include "failing_new.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "runtime_factory.h"
#include "sql/ast.h"
#include "sql/catalog.h"

using namespace quixote;

namespace {
using Resolve = std::function<std::optional<Query>(const BindContext&, const TableName& name)>;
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
    return [this](const BindContext&, const TableName& asked) -> std::optional<Query> {
      auto name = std::string(asked.schema) + "." + std::string(asked.table);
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
  // Parentheses make it a function, which a catalog does not have. The functions of the session are in main.
  CHECK(f.Run("SELECT * FROM main.range(2)") == (Cells{0, 1}) && f.Run("SELECT * FROM quixote.main.range(1)") == Cells{0});
  for (const std::string call : {"feedback.public.reviews(id, rating)", "feedback.public.reviews(1)", "feedback.main.range(2)", "main.public.range(2)",
                                 "main.main.range(2)"})
    CHECK(Fails(ErrorCode::NotImplemented, [&] { (void)f.session.Sql("SELECT 1 FROM " + call); })
              .find("unknown table function: " + call.substr(0, call.find('('))) != std::string::npos);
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
    return rows().Window({}, {{"rating"}}, {RowNumber().Alias("n")}).Filter(Col("n").Greater(Lit(int64_t{0}))).Select({Col("id"), Col("n").Alias("rating")});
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

// An error with more than a message, as a host can have it.
struct Down : EngineError {
  Down(ErrorCode code, int region) : EngineError(code, "storage went away"), region(region) {}
  const int region;
};
template <class F>
int DownIn(F run) {
  try { run(); }
  catch (const Down& error) { return error.region; }
  return -1;
}

class Breaks : public BatchSource {
 public:
  explicit Breaks(ErrorCode code) : code_(code) {}
  const Schema& schema() const override { return kReviews; }
  std::optional<Batch> Next() override { throw Down(code_, 7); }
  void RequestCancel() noexcept override {}

 private:
  const ErrorCode code_;
};

// The planner tries several types for a column that starts as NULL. An error of the host is no reason to try another.
void AnErrorOfTheHostStaysAsItIs() {
  for (const auto code : {ErrorCode::Type, ErrorCode::IO, ErrorCode::Invalid}) {
    Fixture f;
    bool down = true;
    f.host.tables["public.now"] = [&]() -> std::optional<Query> {
      if (std::exchange(down, false)) throw Down(code, 3);
      return f.session.FromTable(Reviews({1}, {5}));
    };
    const std::string recursion = "WITH RECURSIVE r AS (SELECT NULL AS x UNION ALL SELECT t.id FROM r, feedback.public.now AS t WHERE r.x IS NULL)"
                                  " SELECT count(*) FROM r";
    const std::string nested = "WITH RECURSIVE o AS (SELECT NULL AS y UNION ALL SELECT n FROM (" + recursion + ") AS i(n), o WHERE o.y IS NULL)"
                               " SELECT count(*) FROM o";
    for (const auto& sql : {recursion, nested}) {
      down = true;
      CHECK(DownIn([&] { f.Run(sql); }) == 3);
      CHECK(f.host.TakeCalls().size() == 1);
      CHECK(f.Run(sql) == Cells{2});  // The next statement asks again.
      f.host.TakeCalls();
    }

    // While a statement runs that changes a table.
    (void)f.session.Execute("CREATE TABLE kept AS SELECT id, rating FROM feedback.public.reviews");
    for (const auto* sql : {"INSERT INTO kept SELECT id, rating FROM broken", "DELETE FROM kept WHERE id IN (SELECT id FROM broken)",
                            "UPDATE kept SET rating = (SELECT max(rating) FROM broken)", "CREATE TABLE other AS SELECT * FROM broken",
                            "MERGE INTO kept USING broken ON kept.id = broken.id WHEN MATCHED THEN DELETE"}) {
      f.session.RegisterQuery("broken", f.session.FromSource(std::make_shared<Breaks>(code)));
      CHECK(DownIn([&] { (void)f.session.Execute(sql); }) == 7);
    }
    CHECK(f.Run("SELECT count(*) FROM kept") == Cells{3});
  }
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
  f.session.RegisterCatalog("feedback", [&](const auto&, const TableName&) -> std::optional<Query> {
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
           "INSERT INTO feedback.public.reviews VALUES (1, 1)", "CREATE TABLE feedback.public.x AS SELECT 1 AS a",
           "CREATE TABLE IF NOT EXISTS feedback.temp.x AS SELECT 1 AS a", "DROP TABLE feedback.public.reviews",
           "DROP TABLE IF EXISTS FEEDBACK.public.reviews",
           "UPDATE feedback.public.reviews SET rating = 1", "DELETE FROM feedback.public.reviews"})
    FAILS_WITH("read-only", f.session.Execute(sql));
  for (const std::string sql : {
           "MERGE INTO feedback.public.reviews r USING feedback.public.reviews s ON r.id = s.id WHEN MATCHED THEN DELETE",
           "CREATE VIEW feedback.public.v AS SELECT 1 AS a", "CREATE TEMP VIEW feedback.public.v AS SELECT 1 AS a",
           "DROP VIEW IF EXISTS feedback.public.v", "ALTER TABLE feedback.public.reviews ADD PRIMARY KEY (id) NOT ENFORCED"})
    FAILS_WITH("only INSERT, UPDATE, DELETE, CREATE TABLE and DROP TABLE can write", f.session.Execute(sql));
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
  FAILS_WITH("missing catalog", f.session.RegisterCatalog("x", std::shared_ptr<Catalog>{}));
  // Registering in another case replaces the function.
  f.session.RegisterCatalog("FEEDBACK", [&](const auto&, const TableName&) { return f.session.FromTable(Reviews({42}, {42})); });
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
  return [&session, held = std::make_shared<Reentrant>(session)](const auto&, const TableName&) -> std::optional<Query> {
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
  session.RegisterCatalog("c", [&](const auto&, const TableName&) { return session.FromTable(Reviews({7}, {7})); });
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
void WaitForCancel(const CancelToken& cancel) {
  std::latch told{1};
  const auto callback = cancel.OnCancel([&] { told.count_down(); });
  told.wait();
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
  f.session.RegisterCatalog("slow", [&](const auto&, const TableName&) {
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
  f.session.RegisterCatalog("slow", [&](const auto&, const TableName&) {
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
  f.session.RegisterCatalog("own", [&](const auto&, const TableName&) {
    CHECK(f.session.UnregisterCatalog("own"));
    f.session.RegisterTable("found", Reviews({3}, {3}));
    return f.session.Sql("SELECT id FROM found");
  });
  CHECK(f.Run("SELECT id FROM own.s.t") == Cells{3});

  // Closing does not wait for a call that runs either. The statement ends when the call does.
  std::latch inside{1}, closed{1};
  f.session.RegisterCatalog("slow", [&](const auto&, const TableName&) {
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
  Resolve renewing = [&](const auto&, const TableName&) -> std::optional<Query> {
    f.session.RegisterCatalog("renewed", renewing);
    return f.session.Sql("SELECT * FROM renewed.s.t");
  };
  f.session.RegisterCatalog("renewed", renewing);
  FAILS_WITH("cyclic", f.session.Sql("SELECT * FROM renewed.s.t"));
  // A catalog that always needs another table does not overflow the stack, neither on the way in nor when the
  // error passes through all the lookups.
  f.session.RegisterCatalog("endless", [&](const auto& context, const TableName& name) -> std::optional<Query> {
    return context.session().Sql("SELECT * FROM endless.s.t" + std::to_string(std::stoll(std::string(name.table.substr(1))) + 1));
  });
  FAILS_WITH("nest", f.session.Sql("SELECT * FROM endless.s.t0"));
  f.session.RegisterCatalog("executes", [&](const auto&, const TableName& name) -> std::optional<Query> {
    (void)f.session.Execute("SELECT * FROM executes.s.t" + std::to_string(std::stoll(std::string(name.table.substr(1))) + 1));
    return {};
  });
  FAILS_WITH("nest", f.session.Sql("SELECT * FROM executes.s.t0"));
  // The same name in another session is another table.
  Session other(f.runtime, 16 << 20);
  other.RegisterCatalog("feedback", [&](const auto&, const TableName&) { return other.FromTable(Reviews({1, 2}, {1, 2})); });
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
  f.session.RegisterCatalog("remote", [&](const auto& context, const TableName&) -> std::optional<Query> {
    if (stalls) {
      entered.count_down();
      WaitForCancel(context.cancel());
      return std::nullopt;  // not "unknown table"
    }
    CHECK(&context.session() == &f.session && !context.cancel().cancelled());
    return context.session().FromTable(Reviews({1, 2}, {3, 4}));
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
// glibc ends a thread by unwinding its stack. That is no exception, and C++ ends the process if a handler keeps it.
// Python before 3.14 ends its threads this way when it shuts down.
void ALookupCanEndItsThread() {
#if defined(__GLIBC__)
  Fixture f;
  f.session.RegisterCatalog("ends", [](const auto&, const TableName&) -> std::optional<Query> { pthread_exit(nullptr); });
  for (void* (*run)(void*) : {
           +[](void* session) -> void* { (void)static_cast<Session*>(session)->Sql("WITH a AS (SELECT * FROM ends.s.t) SELECT * FROM a"); return session; },
           +[](void* session) -> void* { (void)static_cast<Session*>(session)->Execute("SELECT * FROM ends.s.t"); return session; }}) {
    pthread_t thread;
    void* result = &f;
    CHECK(pthread_create(&thread, nullptr, run, &f.session) == 0 && pthread_join(thread, &result) == 0);
    CHECK(result == nullptr);  // It never came back from the lookup.
  }
  f.session.Cancel();  // finds no statement of the ended threads
  CHECK(f.Run("SELECT count(*) FROM feedback.public.reviews") == Cells{3});
#endif
}

void NothingCountsAfterCancel() {
  Fixture f;
  const std::function<std::optional<Query>()> endings[]{
      [&] { return f.session.FromTable(Reviews({1}, {1})); },
      [] { return std::nullopt; },
      []() -> std::optional<Query> { throw std::runtime_error("connection lost"); },
      []() -> std::optional<Query> { throw EngineError(ErrorCode::IO, "timeout"); },
  };
  for (const auto& end : endings) {
    for (const bool with_callback : {true, false}) {
      std::vector<std::string> looked_up;
      int told = 0;
      const auto resolve = [&](std::string_view table) {
        looked_up.emplace_back(table);
        f.session.Cancel();
        return end();
      };
      if (with_callback) {
        f.session.RegisterCatalog("remote", [&](const auto& context, const TableName& name) {
          const auto callback = context.cancel().OnCancel([&] { ++told; });
          return resolve(name.table);
        });
      } else {
        f.session.RegisterCatalog("remote", [&](const auto&, const TableName& name) { return resolve(name.table); });
      }
      const std::string both = "SELECT a.id FROM remote.s.t a JOIN remote.s.u b ON a.id = b.id";
      Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql(both); });
      Fails(ErrorCode::Cancelled, [&] { f.session.Execute("CREATE TABLE copied AS " + both + "; CREATE TABLE next AS SELECT 1 AS x"); });
      CHECK(looked_up == (Calls{"t", "t"}) && told == (with_callback ? 2 : 0));  // never asked for the second table
      FAILS_WITH("copied", f.session.Sql("SELECT * FROM copied"));
      FAILS_WITH("next", f.session.Sql("SELECT * FROM next"));
    }
  }
  // A view, read by a statement or described.
  f.session.RegisterCatalog("remote", [&](const auto&, const TableName&) { return f.session.FromTable(Reviews({1}, {1})); });
  f.session.Execute("CREATE TEMP VIEW v AS SELECT id FROM remote.s.t");
  f.session.RegisterCatalog("remote", [&](const auto&, const TableName&) {
    f.session.Cancel();
    return f.session.FromTable(Reviews({1}, {1}));
  });
  Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql("SELECT * FROM v"); });
  Fails(ErrorCode::Cancelled, [&] { (void)f.session.GetTableSchema("v"); });
}

void CloseReachesAWaitingLookup() {
  Fixture f;
  std::latch entered{1};
  f.session.RegisterCatalog("remote", [&](const auto& context, const TableName&) -> std::optional<Query> {
    entered.count_down();
    WaitForCancel(context.cancel());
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
  f.session.RegisterCatalog("remote", [&](const auto& context, const TableName&) -> std::optional<Query> {
    std::latch over{1};
    const auto callback = context.cancel().OnCancel([&] {
      told += std::this_thread::get_id() == canceller;
      over.count_down();
    });
    entered.count_down();
    over.wait();
    return std::nullopt;
  });
  Planning first([&] { (void)f.session.Sql("SELECT * FROM remote.data.t"); });
  Planning second([&] { f.session.Execute("SELECT * FROM remote.data.u"); });
  entered.wait();
  f.session.Cancel();
  CHECK(told == 2);
  CHECK(first.Join() == ErrorCode::Cancelled && second.Join() == ErrorCode::Cancelled);

  // A cancel after a statement has ended changes nothing for it.
  std::vector<CancelToken> tokens;
  const auto requested = [&] { return std::ranges::count_if(tokens, [](const auto& s) { return s.cancelled(); }); };
  bool cancels = false;
  f.session.RegisterCatalog("remote", [&](const auto& context, const TableName& name) -> std::optional<Query> {
    tokens.push_back(context.cancel());
    if (name.table == "outer") return context.session().Sql("SELECT * FROM remote.s.inner");
    if (cancels && name.table == "inner") f.session.Cancel();
    return context.session().FromTable(Reviews({1}, {1}));
  });
  const auto query = f.session.Sql("SELECT a.id FROM remote.s.t a, remote.s.outer b");
  f.session.Cancel();
  CHECK(tokens.size() == 3 && requested() == 0);
  CHECK(Values(query.Collect()) == Cells{1});
  // Both lookups of a statement hear of a cancel, and so does the statement that a lookup plans.
  cancels = true;
  tokens.clear();
  Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql("SELECT a.id FROM remote.s.t a, remote.s.outer b"); });
  CHECK(tokens.size() == 3 && requested() == 3);

  // One that starts after the cancel, but for a lookup that was cancelled, does not ask the host. That holds
  // for a session of its own too.
  Session helper(f.runtime, 16 << 20);
  for (auto* session : {&f.session, &helper}) {
    session->RegisterCatalog("stalled", [](const auto&, const TableName&) -> std::optional<Query> { std::terminate(); });
    f.session.RegisterCatalog("remote", [&](const auto&, const TableName&) {
      f.session.Cancel();
      return f.session.FromTable(session->Sql("SELECT * FROM stalled.s.t").Collect());
    });
    Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql("SELECT * FROM remote.s.t"); });
  }
  // The token of such a statement comes with that of the outer one.
  bool told_inside = false;
  helper.RegisterCatalog("stalled", [&](const auto& context, const TableName&) -> std::optional<Query> {
    f.session.Cancel();
    told_inside = context.cancel().cancelled();
    return std::nullopt;
  });
  f.session.RegisterCatalog("remote", [&](const auto&, const TableName&) {
    return f.session.FromTable(helper.Sql("SELECT * FROM stalled.s.t").Collect());
  });
  Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql("SELECT * FROM remote.s.t"); });
  CHECK(told_inside);
  // Later statements on the same thread are not concerned.
  CHECK(f.Run("SELECT id FROM feedback.archive.reviews") == Cells{7});

  // Another session is not affected.
  Session other(f.runtime, 16 << 20);
  other.RegisterCatalog("remote", [&](const auto& context, const TableName&) {
    f.session.Cancel();
    CHECK(!context.cancel().cancelled());
    return other.FromTable(Reviews({5}, {5}));
  });
  CHECK(Values(other.Sql("SELECT id FROM remote.s.t").Collect()) == Cells{5});
}

// Gives its row only after it was released, and fails if it was cancelled before. A cancel can release it too.
class HeldSource final : public BatchSource {
 public:
  explicit HeldSource(bool until_cancel = false) : until_cancel_(until_cancel) {}
  const Schema& schema() const override { return kReviews; }
  std::optional<Batch> Next() override {
    if (given_) return {};
    entered.count_down();
    release.wait();
    if (cancelled) throw EngineError(ErrorCode::Cancelled, "stopped");
    given_ = true;
    return FixtureBatch(kReviews, {{7}, {7}});
  }
  void RequestCancel() noexcept override {
    cancelled = true;
    if (until_cancel_) release.count_down();
  }
  std::latch entered{1}, release{1};
  std::atomic<bool> cancelled{false};
 private:
  const bool until_cancel_;
  bool given_ = false;
};

// A lookup can run a statement of another session for its answer. Its query is cancelled with the lookup.
void CancelReachesAQueryOfAnotherSession() {
  Fixture f;
  Session helper(f.runtime, 16 << 20);
  for (const std::string text : {"SELECT id FROM held", "CREATE TABLE copied AS SELECT id FROM held", "INSERT INTO kept SELECT id FROM held"}) {
    helper.Execute("CREATE OR REPLACE TABLE kept AS SELECT 1::BIGINT AS id");
    const auto source = std::make_shared<HeldSource>(true);
    f.session.RegisterCatalog("remote", [&](const auto&, const TableName&) -> std::optional<Query> {
      helper.Execute(text, {{"held", helper.FromSource(source)}});
      return std::nullopt;
    });
    Planning planning([&] { (void)f.session.Sql("SELECT * FROM remote.s.t"); });
    source->entered.wait();
    f.session.Cancel();
    CHECK(planning.Join() == ErrorCode::Cancelled);  // only the cancel ends the source
    CHECK(Values(helper.Sql("SELECT count(*) FROM kept").Collect()) == Cells{1});
  }
}

// Cancel() decides in one step what it cancels. Then it tells the host, without a lock, and that can take a
// while. What ends or starts meanwhile does not change the decision.
void CancelDecidesBeforeItTells(bool told_first) {
  Fixture f;
  const Cells seven{7};  // In a lambda with `auto` parameters, Apple clang 17 makes seven nulls of this.
  const auto query_before = std::make_shared<HeldSource>(), query_later = std::make_shared<HeldSource>();
  std::latch told_entered{1}, slow_entered{1}, slow_release{1}, later_entered{1}, later_release{1};
  std::atomic<bool> later_told{false}, kept_known{false};
  std::atomic<int> kept_told{0};
  CancelToken kept_token;
  CancelCallback kept;
  std::optional<ErrorCode> before;
  std::optional<Planning> planned_before, planned_later, ran_before, ran_later;
  f.session.RegisterCatalog("remote", [&](const auto& context, const TableName& name) -> std::optional<Query> {
    if (name.table == "told") {
      std::latch over{1};
      const auto callback = context.cancel().OnCancel([&] {
        // The host is told. A statement that was planned before the cancel gets its answer now ...
        slow_release.count_down();
        before = planned_before->Join();
        kept_known = kept_token.cancelled();
        // ... and a statement and a query begin.
        planned_later.emplace([&] { CHECK(f.Run("SELECT id FROM remote.s.later") == seven); });
        ran_later.emplace([&] {
          const auto result = f.session.Execute("SELECT id FROM held", {{"held", f.session.FromSource(query_later)}});
          CHECK(Values(*result.table) == seven);
        });
        later_entered.wait();
        query_later->entered.wait();
        over.count_down();
      });
      told_entered.count_down();
      over.wait();
      return std::nullopt;
    }
    if (name.table == "slow") {
      // The host can keep these, for a connection that it goes on using. This statement ends before the host
      // was told about it.
      kept_token = context.cancel();
      kept = kept_token.OnCancel([&] { ++kept_told; });
      slow_entered.count_down();
      slow_release.wait();
    } else {
      later_entered.count_down();
      later_release.wait();
      later_told = context.cancel().cancelled();
    }
    return context.session().FromTable(Reviews({7}, {7}));
  });
  // In either order, so that the host hears of one statement after the other one has ended.
  std::optional<Planning> told;
  for (const bool next : {told_first, !told_first}) {
    if (next) {
      told.emplace([&] { (void)f.session.Sql("SELECT * FROM remote.s.told"); });
      told_entered.wait();
    } else {
      planned_before.emplace([&] { (void)f.session.Sql("SELECT * FROM remote.s.slow"); });
      slow_entered.wait();
    }
  }
  ran_before.emplace([&] { (void)f.session.FromSource(query_before).Collect(); });
  query_before->entered.wait();
  f.session.Cancel();
  later_release.count_down();
  query_before->release.count_down();
  query_later->release.count_down();
  CHECK(told->Join() == ErrorCode::Cancelled);
  CHECK(before == ErrorCode::Cancelled && kept_known);  // although it had its answer
  CHECK(kept_told == 1);
  CHECK(ran_before->Join() == ErrorCode::Cancelled && query_before->cancelled);
  CHECK(!planned_later->Join() && !later_told);
  CHECK(!ran_later->Join() && !query_later->cancelled);
}

// The names that Python looks up in the caller's scope take the same way.
void CancelReachesTheOtherLookups() {
  Fixture f;
  std::vector<std::string> asked;
  const sql::TableResolver resolver = [&](std::string_view name) {
    asked.emplace_back(name);
    f.session.Cancel();
    return f.session.FromTable(Reviews({1}, {1}));
  };
  const auto statement = sql::ParseStatement("SELECT * FROM aaa CROSS JOIN bbb");
  Fails(ErrorCode::Cancelled, [&] { (void)sql::PlanStatement(f.session, statement, {}, {}, resolver); });
  Fails(ErrorCode::Cancelled, [&] { (void)sql::ExecuteStatement(f.session, statement, {}, {}, {}, {}, resolver); });
  CHECK(asked == (Calls{"aaa", "aaa"}));
}

// Cancels the session when it is destroyed, which happens after its query has given all rows.
class CancelsAtTheEnd final : public BatchSource {
 public:
  explicit CancelsAtTheEnd(Session& session) : session_(session) {}
  ~CancelsAtTheEnd() override { session_.Cancel(); }
  const Schema& schema() const override { return kReviews; }
  std::optional<Batch> Next() override {
    if (given_) return {};
    given_ = true;
    return FixtureBatch(kReviews, {{7}, {7}});
  }
  void RequestCancel() noexcept override {}
 private:
  Session& session_;
  bool given_ = false;
};

// Fails like a file that cannot be read. The query then stops its sources, and only this cancels the session.
class FailsThenCancels final : public BatchSource {
 public:
  explicit FailsThenCancels(Session& session) : session_(session) {}
  const Schema& schema() const override { return kReviews; }
  std::optional<Batch> Next() override { throw EngineError(ErrorCode::IO, "cannot read the file"); }
  void RequestCancel() noexcept override {
    if (!stopped.exchange(true)) session_.Cancel();
  }
  std::atomic<bool> stopped{false};
 private:
  Session& session_;
};

// The error of a query is about the query. A cancel that comes later does not hide it.
void AQueryKeepsItsFirstError() {
  Fixture f;
  f.session.Execute("CREATE TABLE t AS SELECT 1::BIGINT AS id");
  for (const std::string text : {"SELECT id, rating FROM broken", "EXPLAIN ANALYZE SELECT id, rating FROM broken",
                                 "CREATE TABLE copied AS SELECT id, rating FROM broken", "INSERT INTO t SELECT id FROM broken"}) {
    const auto source = std::make_shared<FailsThenCancels>(f.session);
    const SqlCatalog tables{{"broken", f.session.FromSource(source)}};
    const auto message = Fails(ErrorCode::IO, [&] { f.session.Execute(text, tables); });
    if (!message.ends_with("cannot read the file")) throw std::runtime_error("got: " + message);
    CHECK(source->stopped);
  }
  CHECK(f.Run("SELECT count(*) FROM t") == Cells{1});
}

// Whoever sees that a statement is cancelled can start something new. The same cancel does not hit it, however
// many statements it has yet to mark.
void WhatFollowsACancelIsNotHit() {
  Fixture f;
  const auto query = f.session.FromTable(Reviews({7}, {4}));
  std::list<detail::ActiveStatement> others;
  for (int i = 0; i < 2000; ++i) others.emplace_back(f.session);
  for (int run = 0; run < 20; ++run) {
    // The last one to begin is marked first.
    const detail::ActiveStatement seen(f.session);
    std::thread canceller([&] { f.session.Cancel(); });
    while (!seen.cancelled()) {}
    std::optional<ErrorCode> code;
    try { (void)query.Collect(); }
    catch (const EngineError& error) { code = error.code(); }
    canceller.join();
    CHECK(!code);
  }
}

// Somebody may cancel because memory is short. The statement still says that it was cancelled.
void ACancelNeedsNoMemory() {
  Fixture f;
  f.session.RegisterCatalog("remote", [&](const auto&, const TableName&) -> std::optional<Query> {
    f.session.Cancel();
    FailNewAfter(0);
    return std::nullopt;
  });
  const std::string text = "SELECT * FROM remote.s.t";
  const std::function<void()> statements[]{[&] { (void)f.session.Sql(text); }, [&] { f.session.Execute(text); }};
  for (const auto& statement : statements) {
    std::optional<ErrorCode> code;
    try { statement(); }
    catch (const EngineError& error) { code = error.code(); }
    catch (const std::bad_alloc&) {}
    FailNewAfter(-1);
    CHECK(code == ErrorCode::Cancelled);
  }
}

// The same goes for a query that runs. The thread that cancels has no memory left.
void CancellingAQueryNeedsNoMemory() {
  Fixture f;
  const auto source = std::make_shared<HeldSource>(true);
  Planning running([&] { (void)f.session.FromSource(source).Collect(); });
  source->entered.wait();
  FailNewAfter(0);
  f.session.Cancel();
  FailNewAfter(-1);
  CHECK(running.Join() == ErrorCode::Cancelled);
}

// Whenever a cancel comes, a statement ends with the error of the host or as cancelled, and its token says the
// same. The host can keep the token for work that it still has to stop.
void TheErrorAgreesWithTheToken() {
  Fixture f;
  std::optional<CancelToken> kept;  // of this statement, if it got as far as asking
  f.session.RegisterCatalog("remote", [&](const auto& context, const TableName&) -> std::optional<Query> {
    kept = context.cancel();
    throw ProviderError("no such table there");
  });
  std::atomic<bool> over{false};
  std::thread canceller([&] { while (!over) f.session.Cancel(); });
  int differ = 0;
  for (int run = 0; run < 4000; ++run) {
    bool cancelled = false;
    kept.reset();
    try { f.session.Execute("SELECT * FROM remote.s.t"); }
    catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
    catch (const ProviderError&) {}
    differ += kept && cancelled != kept->cancelled();
  }
  over = true;
  canceller.join();
  if (differ) throw std::runtime_error("different in " + std::to_string(differ) + " runs");
}

// A statement that only reads decides at its end whether it was cancelled, also if planning ends with an
// error. One that writes decides it when it publishes.
void TheEndDecidesForReads() {
  Fixture f;
  // Planning a file comes after the last chance that a lookup has, and before the error.
  int planned = 0;
  detail::CatalogAccess::SetFormatHooks(f.session, "parquet", {.scan = [&](const Session& session, const auto&...) {
    ++planned;
    f.session.Cancel();
    return session.FromTable(Reviews({1}, {1}));
  }, .inspect = {}, .write = {}});
  for (const std::string text : {"SELECT id FROM read_parquet('x')", "SELECT nosuch FROM read_parquet('x')"}) {
    Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql(text); });
    Fails(ErrorCode::Cancelled, [&] { f.session.Execute("EXPLAIN " + text); });
  }
  CHECK(planned == 4);
  // A write that has not published anything takes the cancel for its end as well, and not a later error.
  for (const std::string text : {"CREATE TABLE copied AS SELECT nosuch FROM read_parquet('x')", "CREATE VIEW w AS SELECT nosuch FROM read_parquet('x')"})
    Fails(ErrorCode::Cancelled, [&] { f.session.Execute(text); });

  const auto source = f.session.FromSource(kReviews, [&](const ScanRequest&) { return std::make_shared<CancelsAtTheEnd>(f.session); });
  const SqlCatalog tables{{"held", source}};
  Fails(ErrorCode::Cancelled, [&] { f.session.Execute("SELECT id, rating FROM held", tables); });
  // The catalog publishes under its lock, after a look at the cancel. What comes later is too late.
  bool created = true;
  try { f.session.Execute("CREATE TABLE copied AS SELECT id, rating FROM held", tables); }
  catch (const EngineError& error) { created = error.code() != ErrorCode::Cancelled; }
  const auto listed = f.session.ListTables();
  CHECK(created == std::ranges::any_of(listed, [](const auto& entry) { return entry.name == "copied"; }));
}

void ClosedSessionsStartNoStatement() {
  Fixture f;
  f.session.RegisterTable("t", Reviews({1}, {1}));
  f.session.Close();
  FAILS_WITH("session is closed", f.session.Sql("SELECT 1"));
  FAILS_WITH("session is closed", f.session.Execute("SELECT 1"));
  FAILS_WITH("session is closed", f.session.Execute("EXPLAIN SELECT 1"));
  // A statement begins before its text is read. A cancel during that would have nothing to stop otherwise.
  FAILS_WITH("session is closed", f.session.Sql("this is no SQL"));
  FAILS_WITH("session is closed", f.session.Execute("this is no SQL"));
  FAILS_WITH("session is closed", f.session.Execute("CREATE TABLE x AS SELECT 1 AS a"));
  FAILS_WITH("session is closed", f.session.GetTableSchema("t"));
  CHECK(f.session.ListTables().empty());
}

// A class of the host, and one that knows no tables.
void CatalogsAreObjects() {
  struct Numbers final : Catalog {
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
      Table rows = Reviews({1, 2}, {3, 4});  // the type, not a member of Catalog
      if (name.schema != "s" || name.table != "t") return std::nullopt;
      return context.session().FromTable(std::move(rows));
    }
  };
  Fixture f;
  f.session.RegisterCatalog("numbers", std::make_shared<Numbers>());
  CHECK(f.Run("SELECT sum(rating) FROM numbers.s.t") == Cells{7});
  FAILS_WITH("unknown table or view: numbers.s.u", f.session.Sql("SELECT * FROM numbers.s.u"));
  f.session.RegisterCatalog("empty", std::make_shared<Catalog>());
  FAILS_WITH("unknown table or view: empty.s.t", f.session.Sql("SELECT * FROM empty.s.t"));
}

void CancelDecidesBeforeItTells() {
  CancelDecidesBeforeItTells(true);
  CancelDecidesBeforeItTells(false);
}

// Statements that come and go while others cancel: each one succeeds or was cancelled, and none is left behind.
void CancelAtAnyTime() {
  Fixture f;
  f.session.RegisterCatalog("remote", [&](const auto& context, const TableName&) -> std::optional<Query> {
    const auto callback = context.cancel().OnCancel([] {});
    if (context.cancel().cancelled()) return std::nullopt;
    return f.session.FromTable(f.session.Sql("SELECT * FROM feedback.archive.reviews").Collect());
  });
  std::atomic<int> planning{3};
  std::atomic<bool> wrong{false};
  std::vector<std::thread> threads;
  for (int t = 0; t < 3; ++t)
    threads.emplace_back([&, t] {
      const auto cancelled = [&](const std::string& sql) {
        try { f.session.Execute(sql); }
        catch (const EngineError& error) {
          if (error.code() != ErrorCode::Cancelled) wrong = true;
          return true;
        }
        return false;
      };
      const auto name = "copied" + std::to_string(t);
      for (int n = 0; n < 100; ++n) {
        const bool failed = cancelled("CREATE TABLE " + name + " AS SELECT * FROM remote.s.t");
        // The table is there if and only if the statement succeeded. Neither call below can be cancelled.
        const auto tables = f.session.ListTables();
        if (failed == std::ranges::any_of(tables, [&](const auto& entry) { return entry.name == name; })) wrong = true;
        if (!failed) (void)f.session.Unregister(name);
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
// still ends the statement. One that writes then has changed nothing.
void CancelBetweenTheStepsOfAStatement() {
  Fixture f;
  f.session.Execute("CREATE TABLE t AS SELECT 1::BIGINT AS id; CREATE VIEW v AS SELECT id FROM t");
  // Each version of a catalog is an object that never changes.
  const auto versions = [&] {
    const auto snapshot = detail::CatalogAccess::Get(f.session)->Snapshot();
    return std::pair(snapshot.main, snapshot.temp);
  };
  for (const std::string text : {"SELECT id FROM feedback.public.reviews", "EXPLAIN SELECT id FROM t", "DESCRIBE t",
                                 "CREATE TABLE copied AS SELECT id FROM feedback.public.reviews", "CREATE VIEW w AS SELECT 1 AS x",
                                 "INSERT INTO t SELECT id FROM feedback.public.reviews", "UPDATE t SET id = 2", "DELETE FROM t",
                                 "ALTER TABLE t ADD PRIMARY KEY (id) NOT ENFORCED", "DROP VIEW v", "DROP TABLE t"}) {
    const auto statement = sql::ParseStatement(text);
    int steps = 0;
    for (int at = 1;; ++at) {
      const auto before = versions();
      int step = 0;
      std::optional<ErrorCode> code;
      try {
        (void)sql::ExecuteStatement(f.session, statement, {}, {}, {}, [&] {
          if (++step == at) f.session.Cancel();
          return false;
        });
      } catch (const EngineError& error) { code = error.code(); }
      if (step < at) {
        if (code) throw std::runtime_error(text + " failed without a cancel");
        break;  // there is no such step any more
      }
      if (code != ErrorCode::Cancelled || versions() != before)
        throw std::runtime_error(text + " was not cancelled at step " + std::to_string(at));
      steps = at;
    }
    CHECK(steps >= 2 || text.starts_with("DROP") || text.starts_with("CREATE VIEW"));
    CHECK(steps >= 1);
  }
}

// Cancels or closes the session when it is destroyed.
class CancelsWhenDropped final : public BatchSource {
 public:
  explicit CancelsWhenDropped(Session& session, bool close = false) : session_(session), close_(close) {}
  ~CancelsWhenDropped() override { close_ ? session_.Close() : session_.Cancel(); }
  const Schema& schema() const override { return kReviews; }
  std::optional<Batch> Next() override { return {}; }
  void RequestCancel() noexcept override {}
 private:
  Session& session_;
  const bool close_;
};

// The first statement has succeeded, and the second one has not begun.
void CancelBetweenTwoStatementsOfAScript() {
  Fixture f;
  f.session.RegisterQuery("dropped", f.session.FromSource(std::make_shared<CancelsWhenDropped>(f.session)));
  Fails(ErrorCode::Cancelled, [&] { f.session.Execute("DROP TABLE dropped; CREATE TABLE next AS SELECT 1 AS x"); });
  CHECK(f.session.ListTables().empty());
  f.session.Execute("CREATE TABLE next AS SELECT 1 AS x");
  f.session.RegisterQuery("dropped", f.session.FromSource(std::make_shared<CancelsWhenDropped>(f.session, true)));
  Fails(ErrorCode::Cancelled, [&] { f.session.Execute("DROP TABLE dropped; SELECT 1"); });
  FAILS_WITH("session is closed", f.session.Execute("SELECT 1"));
}

// The host can keep a token for longer than the statement runs. If that has ended well, it stays so, also for
// a statement that found the answer for another one, which is cancelled later.
void ATokenDoesNotChangeAfterItsStatement() {
  Fixture f;
  Session helper(f.runtime, 16 << 20);
  std::vector<CancelToken> tokens;
  std::vector<CancelCallback> callbacks;
  int told = 0;
  helper.RegisterCatalog("own", [&](const auto& context, const TableName&) {
    tokens.push_back(context.cancel());
    callbacks.push_back(context.cancel().OnCancel([&] { ++told; }));
    return context.session().FromTable(Reviews({1}, {1}));
  });
  f.session.RegisterCatalog("remote", [&](const auto& context, const TableName&) -> std::optional<Query> {
    (void)helper.Sql("SELECT * FROM own.s.t");
    helper.Execute("CREATE TABLE copied AS SELECT * FROM own.s.t");
    f.session.Cancel();
    CHECK(context.cancel().cancelled());
    return std::nullopt;
  });
  Fails(ErrorCode::Cancelled, [&] { (void)f.session.Sql("SELECT * FROM remote.s.t"); });
  CHECK(tokens.size() == 2 && told == 0);
  CHECK(std::ranges::none_of(tokens, [](const auto& token) { return token.cancelled(); }));
}

// When Cancel() has returned, a script changes nothing any more, wherever it was.
void ACancelledScriptChangesNothingMore() {
  Fixture f;
  std::string script;
  for (int i = 0; i < 40; ++i) script += "CREATE OR REPLACE TABLE t" + std::to_string(i) + " AS SELECT 1 AS x;";
  for (int run = 0; run < 150; ++run) {
    std::atomic<bool> begun{false};
    Planning running([&] {
      begun = true;
      f.session.Execute(script);
    });
    while (!begun) std::this_thread::yield();
    for (int spin = 0; spin < run * 40; ++spin) std::atomic_thread_fence(std::memory_order_seq_cst);
    f.session.Cancel();
    // This waits for a statement that is publishing.
    const auto after_cancel = detail::CatalogAccess::Get(f.session)->Snapshot().main;
    const auto code = running.Join();
    // The script can also have begun only after the cancel, or have been over.
    if (code) CHECK(code == ErrorCode::Cancelled && detail::CatalogAccess::Get(f.session)->Snapshot().main == after_cancel);
  }
}

// A lookup asks another session, and that one asks its own host. The outer statement is cancelled, but telling
// the host is stuck in a callback of a third one. The inner one knows all the same, and asks for nothing more.
void ANestedStatementKnowsBeforeItIsTold() {
  Fixture f;
  Session helper(f.runtime, 16 << 20);
  std::latch stuck_entered{1}, inside{1}, callback_runs{1}, go_on{1};
  std::vector<std::string> asked;
  bool inner_knew = false;
  std::atomic<int> kept_told{0};
  CancelCallback kept;
  std::optional<ErrorCode> inner;
  helper.RegisterCatalog("own", [&](const auto& context, const TableName& name) {
    asked.emplace_back(name.table);
    kept = context.cancel().OnCancel([&] { ++kept_told; });
    inside.count_down();
    callback_runs.wait();
    inner_knew = context.cancel().cancelled();
    return context.session().FromTable(Reviews({1}, {1}));
  });
  f.session.RegisterCatalog("remote", [&](const auto& context, const TableName& name) -> std::optional<Query> {
    if (name.table == "stuck") {
      const auto callback = context.cancel().OnCancel([&] {
        callback_runs.count_down();
        go_on.wait();
      });
      stuck_entered.count_down();
      go_on.wait();
      return std::nullopt;
    }
    try { (void)helper.Sql("SELECT * FROM own.s.first, own.s.second"); }
    catch (const EngineError& error) { inner = error.code(); }
    return std::nullopt;
  });
  // The host is told about the older statement first.
  Planning stuck([&] { (void)f.session.Sql("SELECT * FROM remote.s.stuck"); });
  stuck_entered.wait();
  Planning outer([&] { (void)f.session.Sql("SELECT * FROM remote.s.nested"); });
  inside.wait();
  std::thread canceller([&] { f.session.Cancel(); });
  CHECK(outer.Join() == ErrorCode::Cancelled);
  CHECK(inner_knew && inner == ErrorCode::Cancelled && asked == Calls{"first"});
  CHECK(kept_told == 1);  // by the statement itself, before it was gone
  go_on.count_down();
  canceller.join();
  CHECK(stuck.Join() == ErrorCode::Cancelled);
}

void ClosingTheRuntimeReachesAWaitingLookup() {
  auto runtime = MakeTestRuntime({2, 2, 64 << 20});
  Session session(runtime, 16 << 20), other(runtime, 16 << 20);
  std::latch entered{2};
  for (auto* s : {&session, &other})
    s->RegisterCatalog("remote", [&](const auto& context, const TableName&) -> std::optional<Query> {
      entered.count_down();
      WaitForCancel(context.cancel());
      return std::nullopt;
    });
  Planning first([&] { (void)session.Sql("SELECT * FROM remote.data.t"); });
  Planning second([&] { (void)other.Sql("SELECT * FROM remote.data.t"); });
  entered.wait();
  runtime->Close();
  CHECK(first.Join() == ErrorCode::Cancelled && second.Join() == ErrorCode::Cancelled);
  FAILS_WITH("runtime is closed", session.Sql("SELECT 1"));
}

// The session drops its catalogs while it closes. By then it starts no statement, which would not find them.
void NoStatementMissesItsCatalog() {
  struct AsksWhenDropped final : Catalog {
    AsksWhenDropped(Session& s, std::string& r) : session(s), said(r) {}
    ~AsksWhenDropped() override {
      try { (void)session.Sql("SELECT * FROM remote.s.t"); }
      catch (const EngineError& error) { said = error.what(); }
    }
    Session& session;
    std::string& said;
  };
  Fixture f;
  std::string said;
  f.session.RegisterCatalog("remote", std::make_shared<AsksWhenDropped>(f.session, said));
  f.session.Close();
  CHECK(said == "session is closed");
}

// Whenever Close() comes, a statement succeeds, was cancelled, or finds the session closed when it begins. It
// never says that the catalog is unknown.
void CloseAtAnyTime() {
  auto runtime = MakeTestRuntime({2, 2, 64 << 20});
  for (int run = 0; run < 300; ++run) {
    Session session(runtime, 1 << 20);
    bool begun = false;
    session.RegisterCatalog("remote", [&](const auto& context, const TableName&) {
      begun = true;
      return context.session().FromTable(Reviews({1}, {1}));
    });
    session.Execute("CREATE TABLE kept AS SELECT 2::BIGINT AS id");
    std::latch together{2};
    std::string wrong;
    std::thread planning([&] {
      together.arrive_and_wait();
      try {
        for (int n = 0; n < 1000; ++n) {
          begun = false;
          switch (run % 4) {
            case 0: (void)session.Sql("SELECT * FROM remote.s.t"); break;
            case 1: session.Execute("CREATE OR REPLACE TABLE copied AS SELECT * FROM remote.s.t"); break;
            case 2: session.Execute("SELECT * FROM remote.s.t; SELECT 1; CREATE OR REPLACE TABLE copied AS SELECT 1 AS x"); break;
            // Looks at the catalogs again after its first query.
            case 3: session.Execute("DELETE FROM kept WHERE id IN (SELECT id FROM remote.s.t)"); break;
          }
        }
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::Cancelled && (begun || std::string(error.what()) != "session is closed")) wrong = error.what();
      }
    });
    together.arrive_and_wait();
    for (int spin = 0; spin < run * 600; ++spin) std::atomic_thread_fence(std::memory_order_seq_cst);
    session.Close();
    planning.join();
    if (!wrong.empty()) throw std::runtime_error(wrong);
  }
}

// A list of tables shows what is there and asks no host.
void ListingAsksNoHost() {
  Fixture f;
  f.session.Execute("CREATE TEMP VIEW v AS SELECT id FROM feedback.public.reviews");
  f.host.TakeCalls();
  const auto snapshot = detail::CatalogAccess::Get(f.session)->Snapshot();
  const auto view = snapshot.FindTemp("v");
  FAILS_WITH("unknown catalog", sql::ResolveListedSchema(f.session, snapshot, *view, true));
  CHECK(f.session.ListTables().size() == 1 && f.host.TakeCalls().empty());
}

// information_schema reads only the local session catalog and never calls host catalogs,
// while leaving <host>.information_schema.* routed to the host.
void InformationSchemaAsksNoHost() {
  // information_schema reads only the local session catalog and never calls host catalogs
  // or host table-function bind callbacks, while leaving <host>.information_schema.* routed to the host.
  Fixture f;
  int fn_binds = 0;
  bool fail_fn_bind = false;
  TableFunction host_fn;
  host_fn.bind = [&](const BindContext& ctx, const TableFunctionCall&) -> Query {
    ++fn_binds;
    if (fail_fn_bind) throw ProviderError("bind must not be called");
    return ctx.session().FromTable(Reviews({1}, {5}));
  };
  f.session.RegisterTableFunction("host_reviews", std::move(host_fn));
  f.session.Execute("CREATE TEMP VIEW fn_view AS SELECT id FROM host_reviews()");
  fail_fn_bind = true;
  fn_binds = 0;

  f.session.Execute("CREATE TEMP VIEW totals AS SELECT sum(rating) AS total FROM feedback.public.reviews");
  f.session.RegisterTable("local_reviews", Reviews({1, 2}, {5, 4}));
  f.session.DeclarePrimaryKey("local_reviews", {"id"});
  f.session.RegisterQuery("registered_q", f.session.FromTable(Reviews({3}, {9})));

  f.session.RegisterCatalog("feedback", [&](const auto&, const TableName& name) -> std::optional<Query> {
    f.host.calls.push_back(std::string(name.schema) + "." + std::string(name.table));
    throw ProviderError("offline");
  });
  f.host.TakeCalls();

  CHECK(f.session.Sql("SELECT schema_name FROM information_schema.schemata").Collect().num_rows() == 3);
  CHECK(f.Run("SELECT count(*) FROM information_schema.tables") == Cells{4});
  CHECK(f.Run("SELECT count(*) FROM information_schema.columns WHERE table_name = 'totals' AND column_name = 'total'") ==
        Cells{1});
  CHECK(f.Run("SELECT count(*) FROM information_schema.columns WHERE table_name = 'fn_view' AND column_name = 'id'") ==
        Cells{1});
  CHECK(fn_binds == 0);
  CHECK(f.Run("SELECT count(*) FROM information_schema.tables "
              "WHERE table_schema = 'temp' AND table_name = 'registered_q' "
              "AND table_type = 'LOCAL TEMPORARY' AND is_insertable_into = 'NO'") == Cells{1});
  CHECK(f.Run("SELECT count(*) FROM information_schema.views WHERE table_name IN ('totals', 'fn_view')") == Cells{2});
  CHECK(f.Run("SELECT count(*) FROM information_schema.table_constraints "
              "WHERE table_name = 'local_reviews' AND constraint_type = 'PRIMARY KEY' AND enforced = 'NO'") == Cells{1});
  CHECK(f.Run("SELECT count(*) FROM information_schema.key_column_usage "
              "WHERE table_name = 'local_reviews' AND column_name = 'id' AND ordinal_position = 1") == Cells{1});
  CHECK(f.host.TakeCalls().empty());

  // A planned information_schema query retains its planning-time snapshot across later catalog mutations.
  auto planned = f.session.Sql("SELECT count(*) AS n FROM information_schema.tables");
  f.session.Execute("CREATE TABLE added_later (x BIGINT)");
  CHECK(Values(planned.Collect()) == Cells{4});
  CHECK(f.Run("SELECT count(*) FROM information_schema.tables") == Cells{5});

  // A foreign catalog's own information_schema still routes to that host catalog.
  bool asked_host = false;
  try {
    (void)f.session.Sql("SELECT * FROM feedback.information_schema.tables");
  } catch (const ProviderError&) {
    asked_host = true;
  }
  CHECK(asked_host);
  CHECK(f.host.TakeCalls() == (std::vector<std::string>{"information_schema.tables"}));
}

// Finding the types of parameters plans a statement twice. It is one statement all the same.
void CancelEndsTheSearchForTypes() {
  Fixture f;
  int planned = 0;
  detail::CatalogAccess::SetFormatHooks(f.session, "parquet", {.scan = [&](const Session& session, const auto&...) {
    if (++planned == 1) f.session.Cancel();
    return session.FromTable(Reviews({1}, {1}));
  }, .inspect = {}, .write = {}});
  const auto statement = sql::ParseStatement("SELECT id FROM read_parquet('x') WHERE CAST(id AS INTEGER) = ?");
  Fails(ErrorCode::Cancelled, [&] { (void)sql::InferParameterTypes(f.session, statement); });
  planned = 1;
  CHECK(sql::InferParameterTypes(f.session, statement).size() == 1 && planned == 3);
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"qualified names", QualifiedNamesReachTheCatalog}, {"other names", OtherNamesNeverReachIt},
      {"one lookup", AStatementLooksANameUpOnce},         {"any query", ReferencesShareAnyQuery},
      {"errors", ErrorsStayApart},                        {"errors of the host", AnErrorOfTheHostStaysAsItIs},
      {"views", ViewsLookNamesUpWhenRead},                {"writes", WritesAreRefused},
      {"registration", RegistrationRules},                {"lifetime", FunctionsLiveInTheSessionAlone},
      {"no lock", LookupsHoldNoLock},                     {"cycles", CyclesAreReported},
      {"cancel", CancelReachesAWaitingLookup},            {"after cancel", NothingCountsAfterCancel},
      {"ended thread", ALookupCanEndItsThread},
      {"close", CloseReachesAWaitingLookup},              {"tokens", EachStatementHasItsOwnToken},
      {"other session", CancelReachesAQueryOfAnotherSession},
      {"cancel decides", CancelDecidesBeforeItTells},     {"cancel between steps", CancelBetweenTheStepsOfAStatement},
      {"cancel at any time", CancelAtAnyTime},            {"other lookups", CancelReachesTheOtherLookups},
      {"reads end", TheEndDecidesForReads},               {"first error", AQueryKeepsItsFirstError},
      {"after a cancel", WhatFollowsACancelIsNotHit},     {"no memory", ACancelNeedsNoMemory},
      {"query without memory", CancellingAQueryNeedsNoMemory}, {"error and token", TheErrorAgreesWithTheToken},
      {"closed", ClosedSessionsStartNoStatement},
      {"objects", CatalogsAreObjects},                    {"script", CancelBetweenTwoStatementsOfAScript},
      {"script stops", ACancelledScriptChangesNothingMore}, {"nested knows", ANestedStatementKnowsBeforeItIsTold},
      {"kept token", ATokenDoesNotChangeAfterItsStatement},
      {"runtime close", ClosingTheRuntimeReachesAWaitingLookup},
      {"close drops", NoStatementMissesItsCatalog},
      {"close at any time", CloseAtAnyTime},              {"listing", ListingAsksNoHost},
      {"information_schema", InformationSchemaAsksNoHost},
      {"types", CancelEndsTheSearchForTypes},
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
