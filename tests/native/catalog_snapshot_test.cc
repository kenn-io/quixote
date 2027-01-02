// SPDX-License-Identifier: MIT
// Catalog::BeginStatement: all tables of a statement come from one moment. FROM t AT (VERSION => 3) asks for another one.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <iostream>
#include <latch>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "batches_source.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "runtime_factory.h"
#include "sql/ast.h"

using namespace quixote;

namespace {
using Cells = std::vector<Cell>;
using Calls = std::vector<std::string>;

// A table with one row.
Query Row(const Session& session, std::vector<std::pair<std::string, int64_t>> columns) {
  Schema schema;
  std::vector<Cells> cells;
  for (const auto& [name, value] : columns) {
    schema.fields.push_back({name, Type::Int64, false, {}});
    cells.push_back({value});
  }
  return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, cells)}));
}

// A catalog with tables that say when they were read: `v` is the version, which a commit increases.
class Lake : public Catalog {
 public:
  std::atomic<int64_t> version = 1;
  std::atomic<int> open = 0;     // transactions that live
  std::atomic<bool> versions = true, transactions = true;
  std::function<void(const std::string&)> before_answer = [](const std::string&) {};
  std::function<void(const BindContext&)> on_begin = [](const BindContext&) {};
  std::function<void()> replace;
  std::function<Table(const std::string&)> script;

  Calls TakeCalls() {
    std::lock_guard lock(mutex_);
    return std::exchange(calls_, {});
  }
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext& context) override {
    Add("begin");
    on_begin(context);
    if (!transactions) return nullptr;
    if (versions) return std::make_shared<Versioned>(*this, version);
    return std::make_shared<Snapshot>(*this, version);
  }
  std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
    return Answer(context, "plain " + std::string(name.schema) + "." + std::string(name.table), name.table, version);
  }

 private:
  class Snapshot : public CatalogTransaction {
   public:
    Snapshot(Lake& lake, int64_t version) : lake_(lake), version_(version) { ++lake_.open; }
    ~Snapshot() override { --lake_.open; }
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
      return lake_.Answer(context, std::string(name.schema) + "." + std::string(name.table), name.table, version_);
    }

   protected:
    Lake& lake_;
    const int64_t version_;
  };
  class Versioned : public Snapshot {
   public:
    using Snapshot::Snapshot;
    std::optional<Query> ResolveTableAt(const BindContext& context, const TableName& name, const TableVersion& at) override {
      static constexpr const char* kKinds[] = {"number", "name", "time"};
      const auto call = std::string(name.table) + " " + kKinds[static_cast<int>(at.kind())] + " " + at.value().type().ToString() + " " + at.value().ToString();
      if (at.kind() != TableVersion::Kind::Number) return lake_.Answer(context, call, name.table, 1000);
      const auto number = at.value().as_int64();
      if (number > version_) throw std::runtime_error("version " + at.value().ToString() + " does not exist");
      return lake_.Answer(context, call, name.table, number);
    }
  };

  void Add(std::string call) {
    std::lock_guard lock(mutex_);
    calls_.push_back(std::move(call));
  }
  std::optional<Query> Answer(const BindContext& context, const std::string& call, std::string_view table, int64_t version) {
    Add(call);
    before_answer(std::string(table));
    const auto& session = context.session();
    if (table == "missing") return {};
    // Version 3 renamed a column, put another one in its place, and added one.
    if (table == "renamed") return version < 3 ? Row(session, {{"amount", 84}, {"tax", version}}) : Row(session, {{"tax", version}, {"amount_old", -50}, {"more", 0}});
    if (table == "both") return session.Sql("SELECT a.v AS v, b.v AS w FROM lake.s.a, lake.s.b");
    if (table == "before") return session.Sql("SELECT c.v, p.v AS w FROM lake.s.a c, lake.s.a AT (VERSION => 1) p");
    if (table == "itself") return session.Sql("SELECT * FROM lake.s.itself");
    if (table == "under_another_name") return session.Sql("SELECT * FROM sea.s.under_another_name");
    if (table == "clock") return session.Sql("SELECT v FROM lake.s.a AT (TIMESTAMP => now())");
    // Its rows can be read once or several times.
    if (table == "once" || table == "again") {
      const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
      const auto open = [schema, version] { return std::make_shared<BatchesSource>(Table::FromBatches(schema, {FixtureBatch(schema, {{version}})})); };
      return table == "once" ? session.FromSource(open()) : session.FromSource(schema, [open](const ScanRequest&) { return open(); });
    }
    if (table == "runs_once" || table == "runs_again")
      return session.FromTable(session.Sql("SELECT v FROM lake.s." + std::string(table.substr(5))).Collect());
    if (table == "script") return session.FromTable(script("SELECT 1; SELECT x.v AS v, y.v AS w FROM lake.s.a x, lake.s.b y"));
    if (table == "replace") {
      replace();
      return session.Sql("SELECT v FROM lake.s.a");
    }
    return Row(session, {{"v", version}});
  }
  std::mutex mutex_;
  Calls calls_;
};

struct Fixture {
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({2, 2, 64 << 20});
  Session session{runtime, 16 << 20};
  std::shared_ptr<Lake> lake = std::make_shared<Lake>();
  Fixture() { session.RegisterCatalog("lake", lake); }
  // The first row, as numbers.
  Cells Ask(const std::string& sql) {
    const auto table = session.Execute(sql).table.value();
    Cells row;
    for (size_t c = 0; c < table.schema().fields.size(); ++c) row.push_back(Values(table, c).at(0));
    return row;
  }
};

template <class Error = EngineError, class F>
std::string Fails(F run, std::optional<ErrorCode> code = {}) {
  try { run(); }
  catch (const Error& error) {
    if constexpr (std::is_same_v<Error, EngineError>) CHECK(!code || error.code() == *code);
    return error.what();
  }
  throw std::runtime_error("expected an error");
}
bool Has(const std::string& text, const std::string& part) { return text.find(part) != std::string::npos; }

void AStatementReadsOneMoment() {
  Fixture f;
  // Somebody commits after each lookup.
  f.lake->before_answer = [&](const std::string&) { ++f.lake->version; };
  CHECK(f.Ask("SELECT a.v, b.v, c.v FROM lake.s.a, lake.s.b, lake.s.c") == (Cells{1, 1, 1}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.a", "s.b", "s.c"}));
  // Subqueries, a table that is named twice, and a temporary view.
  f.session.Execute("CREATE TEMP VIEW local AS SELECT v FROM lake.s.b");
  f.lake->TakeCalls();
  CHECK(f.Ask("WITH x AS (SELECT v FROM lake.s.a) SELECT x.v, (SELECT max(v) FROM lake.s.c), (SELECT v FROM local) FROM x, lake.s.a AS y"
              " WHERE EXISTS (SELECT 1 FROM lake.s.d)") == (Cells{5, 5, 5}));
  auto calls = f.lake->TakeCalls();
  std::ranges::sort(calls);
  CHECK(calls == (Calls{"begin", "s.a", "s.b", "s.c", "s.d"}));
  // Each statement of a script has its own moment.
  const auto before = f.lake->version.load();
  CHECK(f.Ask("CREATE TEMP TABLE one AS SELECT v FROM lake.s.a; CREATE TEMP TABLE two AS SELECT v FROM lake.s.a; SELECT one.v, two.v FROM one, two") ==
        (Cells{before, before + 1}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.a", "begin", "s.a"}));
  // Some of these plan a part more than once.
  for (const std::string sql : {"INSERT INTO one SELECT a.v + b.v FROM lake.s.a, lake.s.b", "CREATE TABLE three AS SELECT a.v, b.v AS w FROM lake.s.a, lake.s.b",
                                "UPDATE one SET v = (SELECT max(a.v + b.v) FROM lake.s.a, lake.s.b)",
                                "MERGE INTO one USING (SELECT a.v, b.v AS w FROM lake.s.a, lake.s.b) AS both ON one.v = both.v"
                                " WHEN MATCHED THEN UPDATE SET v = both.w WHEN NOT MATCHED THEN INSERT VALUES (both.w)",
                                "DELETE FROM one WHERE v IN (SELECT a.v + b.v FROM lake.s.a, lake.s.b)",
                                "EXPLAIN ANALYZE SELECT * FROM lake.s.a, lake.s.b", "DESCRIBE SELECT a.v, b.v AS w FROM lake.s.a, lake.s.b",
                                "SELECT a.v FROM lake.s.a UNION ALL SELECT v FROM lake.s.b"}) {
    f.session.Execute(sql);
    if (const auto once = f.lake->TakeCalls(); once != Calls{"begin", "s.a", "s.b"}) throw std::runtime_error(sql + ": " + std::to_string(once.size()));
  }
}

void AViewOfTheHostReadsTheSameMoment() {
  Fixture f;
  f.lake->before_answer = [&](const std::string& table) { if (table != "both") ++f.lake->version; };
  // The first table of the statement is the view, whose tables are looked up by a statement inside the lookup.
  CHECK(f.Ask("SELECT both.v, both.w, a.v FROM lake.s.both, lake.s.a") == (Cells{1, 1, 1}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.both", "s.a", "s.b"}));
  // It has the clock of the statement around it. Both ask for one moment, so there is one lookup.
  f.Ask("SELECT x.v, y.v FROM lake.s.a AT (TIMESTAMP => now()) AS x, lake.s.clock AS y");
  CHECK(f.lake->TakeCalls().size() == 3);
  // A script that finds an answer belongs to the statement as well.
  f.lake->script = [&](const std::string& sql) { return f.session.Execute(sql).table.value(); };
  const auto now = f.lake->version.load();
  CHECK(f.Ask("SELECT s.v, s.w, c.v FROM lake.s.script AS s, lake.s.c AS c") == (Cells{now, now, now}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.script", "s.a", "s.b", "s.c"}));
  // Somebody registers another catalog by this name in the middle. The next statement reads that one, and what the
  // lookup asks before that still the first one.
  auto later = std::make_shared<Lake>();
  later->version = 1000;
  f.session.Execute("CREATE TEMP VIEW seen AS SELECT v FROM lake.s.a");
  f.lake->replace = [&] {
    f.session.RegisterCatalog("lake", later);
    CHECK(f.session.GetTableSchema("seen").fields.size() == 1);
  };
  f.lake->before_answer = [](const std::string&) {};
  const auto then = f.lake->version.load();
  CHECK(f.Ask("SELECT t.v, x.v, z.v FROM lake.s.a t, lake.s.replace x, lake.s.b z") == (Cells{then, then, then}));
  CHECK(later->TakeCalls().empty());
  CHECK(f.Ask("SELECT v FROM lake.s.a") == Cells{1000});
  f.session.RegisterCatalog("lake", f.lake);
  f.lake->before_answer = [&](const std::string& table) { if (table != "both") ++f.lake->version; };
  // The same for a statement inside that is the first to know the catalog by this name.
  for (const bool plain_before : {true, false}) for (const bool replaces : {true, false}) {
    Fixture g;
    auto first = std::make_shared<Lake>(), second = std::make_shared<Lake>();
    first->version = 10;
    second->version = 99;
    second->transactions = false;
    first->replace = [&] { replaces ? g.session.RegisterCatalog("lake", second) : (void)g.session.UnregisterCatalog("lake"); };
    if (plain_before) g.lake->transactions = false;
    else g.session.UnregisterCatalog("lake");
    g.session.RegisterTableFunction("start", {.bind = [&](const BindContext& context, const TableFunctionCall&) {
      g.session.RegisterCatalog("lake", first);
      return context.session().Sql("SELECT x.v AS a, y.v AS b FROM lake.s.replace x, lake.s.b y");
    }});
    CHECK(g.Ask("SELECT a, b FROM start()") == (Cells{10, 10}));
    CHECK(second->TakeCalls().empty() && first->TakeCalls() == (Calls{"begin", "s.replace", "s.a", "s.b"}));
    // What it has registered is not there for the statement around it.
    if (!plain_before) CHECK(Has(Fails([&] { g.session.UnregisterCatalog("lake"); g.Ask("SELECT a FROM start(), lake.s.a"); }), "unknown catalog: lake"));
  }
  // The view begins with a catalog that the statement has not named, and the statement goes on with it.
  auto other = std::make_shared<Lake>();
  other->version = 50;
  f.session.RegisterCatalog("other", other);
  other->before_answer = [&](const std::string&) { ++other->version; };
  f.session.RegisterTableFunction("nested", {.bind = [](const BindContext& context, const TableFunctionCall&) {
    return context.session().Sql("SELECT v AS w FROM other.s.a");
  }});
  CHECK(f.Ask("SELECT n.w, o.v FROM nested() AS n, other.s.b AS o") == (Cells{50, 50}));
  CHECK(other->TakeCalls() == (Calls{"begin", "s.a", "s.b"}));
  // It can also run SQL. Then the statement reads the same tables again.
  f.lake->TakeCalls();
  const auto one = f.lake->version.load();
  CHECK(f.Ask("SELECT x.v, y.v FROM lake.s.runs_again x, lake.s.again y") == (Cells{one, one}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.runs_again", "s.again"}));
  // Another session is not part of the statement.
  Session elsewhere(f.runtime, 16 << 20);
  elsewhere.RegisterCatalog("other", other);
  f.lake->before_answer = [&](const std::string&) { CHECK(Values(elsewhere.Sql("SELECT v FROM other.s.a").Collect(), 0) == Cells{53}); };
  CHECK(f.Ask("SELECT o.v, a.v FROM other.s.c AS o, lake.s.a AS a").at(0) == Cell{52});
  CHECK(other->TakeCalls() == (Calls{"begin", "s.c", "begin", "s.a"}));
}

void ACatalogBeginsOnce() {
  Fixture f;
  // One catalog with two names.
  f.session.RegisterCatalog("sea", f.lake);
  f.lake->before_answer = [&](const std::string&) { ++f.lake->version; };
  CHECK(f.Ask("SELECT a.v, b.v, c.v, d.v FROM lake.s.a, sea.s.b, sea.s.a AS c, lake.s.a AT (VERSION => 1) AS d") == (Cells{1, 1, 1, 1}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.a", "s.b", "a number int64 1"}));
  // Nothing to begin with is an answer too.
  f.lake->transactions = false;
  CHECK(f.Ask("SELECT a.v, b.v FROM lake.s.a, lake.s.b") == (Cells{4, 5}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "plain s.a", "plain s.b"}));
  // Then each statement asks for its own tables, also one that finds an answer. So it cannot use up the rows of another.
  f.lake->before_answer = [](const std::string&) {};
  CHECK(f.Ask("SELECT x.v, y.v FROM lake.s.runs_once x, lake.s.once y") == (Cells{6, 6}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "plain s.runs_once", "plain s.once", "plain s.once"}));
  // And what the host registers in the middle counts at once, for a table and for the columns of a view.
  auto later = std::make_shared<Lake>();
  later->version = 2;
  later->transactions = false;
  f.session.Execute("CREATE TEMP VIEW seen AS SELECT * FROM lake.s.renamed");
  size_t columns = 0;
  f.lake->replace = [&] {
    f.session.RegisterCatalog("lake", later);
    columns = f.session.GetTableSchema("seen").fields.size();
  };
  CHECK(f.Ask("SELECT x.v, y.v FROM lake.s.replace x, lake.s.b y") == (Cells{2, 6}));
  CHECK(columns == 2);
  f.session.RegisterCatalog("lake", f.lake);
  // A statement that is wrong in any case does not begin with the new one.
  later->TakeCalls();
  f.lake->replace = [&] {
    f.session.RegisterCatalog("lake", later);
    CHECK(Has(Fails([&] { f.session.Execute("CREATE VIEW kept AS SELECT * FROM lake.s.a"); }), "persistent view cannot reference catalog"));
    CHECK(Has(Fails([&] { f.session.Sql("SELECT * FROM lake.s.a AT (VERSION => NULL)"); }), "not NULL"));
    CHECK(later->TakeCalls().empty());
  };
  CHECK(f.Ask("SELECT * FROM lake.s.replace") == Cells{2});
  f.session.RegisterCatalog("lake", f.lake);
  f.lake->replace = [&] { f.session.UnregisterCatalog("lake"); };
  CHECK(Has(Fails([&] { f.Ask("SELECT * FROM lake.s.replace"); }), "unknown catalog: lake"));
  f.session.RegisterCatalog("lake", f.lake);
  f.lake->TakeCalls();
  // No catalog, no BeginStatement().
  CHECK(f.Ask("SELECT 1") == Cells{1});
  f.session.Sql("SHOW TABLES");
  CHECK(f.lake->TakeCalls().empty());
  f.lake->transactions = true;
  f.lake->on_begin = [&](const BindContext& context) { (void)context.session().Sql("SELECT * FROM lake.s.a"); };
  CHECK(Has(Fails([&] { f.Ask("SELECT * FROM lake.s.b"); }), "cyclic catalog lookup: lake.s.a"));
  f.lake->on_begin = [](const BindContext&) {};
  CHECK(Has(Fails([&] { f.Ask("SELECT * FROM lake.s.itself"); }), "cyclic catalog lookup: lake.s.itself"));
  f.lake->TakeCalls();
  CHECK(Has(Fails([&] { f.Ask("SELECT * FROM lake.s.under_another_name"); }), "cyclic catalog lookup: sea.s.under_another_name"));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.under_another_name"}));
}

void TheTransactionEndsWithThePlanning() {
  Fixture f;
  auto& open = f.lake->open;
  f.lake->before_answer = [&](const std::string&) { CHECK(open == 1); };
  {
    const auto query = f.session.Sql("SELECT a.v, b.v FROM lake.s.a, lake.s.b");
    CHECK(open == 0);
    // A plan can run twice, also at the same time, or never.
    std::jthread other([&] { CHECK(Values(query.Collect(), 0) == Cells{1}); });
    CHECK(Values(query.Collect(), 1) == Cells{1});
  }
  (void)f.session.Sql("SELECT * FROM lake.s.a");
  f.session.Execute("EXPLAIN SELECT * FROM lake.s.a");
  CHECK(open == 0);
  // An error, of the statement, of a lookup and of BeginStatement() itself, reaches the caller as it is.
  Fails([&] { (void)f.session.Sql("SELECT nothing FROM lake.s.a"); });
  CHECK(Has(Fails([&] { (void)f.session.Sql("SELECT * FROM lake.s.a, lake.s.missing"); }), "unknown table or view: lake.s.missing"));
  f.lake->before_answer = [&](const std::string&) { throw std::out_of_range("the lake is dry"); };
  CHECK(Fails<std::out_of_range>([&] { (void)f.session.Sql("SELECT * FROM lake.s.a"); }) == "the lake is dry");
  CHECK(open == 0);
  f.lake->on_begin = [](const BindContext&) { throw std::out_of_range("no lake"); };
  CHECK(Fails<std::out_of_range>([&] { (void)f.session.Sql("SELECT * FROM lake.s.a"); }) == "no lake");
  // A view that goes on without its catalog can still ask for it once more.
  f.lake->on_begin = [&, first = true](const BindContext&) mutable { if (std::exchange(first, false)) throw std::out_of_range("not yet"); };
  f.lake->before_answer = [](const std::string&) {};
  f.session.RegisterTableFunction("stubborn", {.bind = [](const BindContext& context, const TableFunctionCall&) {
    Fails<std::out_of_range>([&] { (void)context.session().Sql("SELECT * FROM lake.s.a"); });
    return context.session().Sql("SELECT * FROM lake.s.a");
  }});
  CHECK(f.Ask("SELECT * FROM stubborn()") == Cells{1});
  CHECK(open == 0);
}

void ACancelReleasesIt() {
  Fixture f;
  // Within BeginStatement(), whose answer comes too late, and within a lookup.
  f.lake->on_begin = [&](const BindContext&) { f.session.Cancel(); };
  Fails([&] { (void)f.session.Sql("SELECT * FROM lake.s.a"); }, ErrorCode::Cancelled);
  CHECK(f.lake->open == 0 && f.lake->TakeCalls() == Calls{"begin"});
  f.lake->on_begin = [](const BindContext&) {};
  f.lake->before_answer = [&](const std::string&) { f.session.Cancel(); };
  Fails([&] { (void)f.session.Sql("SELECT * FROM lake.s.a AT (VERSION => 1), lake.s.b"); }, ErrorCode::Cancelled);
  CHECK(f.lake->open == 0 && f.lake->TakeCalls() == (Calls{"begin", "a number int64 1"}));
}

void StatementsOverlap() {
  Fixture f;
  // One statement stops in its first lookup until another one, which begins after a commit, has read everything.
  std::latch first(1), second(1);
  std::atomic<int> begun = 0;
  std::atomic<bool> waits = true;
  f.lake->on_begin = [&](const BindContext&) { if (begun++) ++f.lake->version; };
  f.lake->before_answer = [&](const std::string&) {
    if (!waits.exchange(false)) return;
    first.count_down();
    second.wait();
  };
  const auto read = [&](int64_t version) {
    const auto row = f.session.Sql("SELECT a.v, b.v FROM lake.s.a, lake.s.b").Collect();
    CHECK(Values(row, 0) == Cells{version} && Values(row, 1) == Cells{version});
  };
  std::jthread one([&] { read(1); });
  first.wait();
  read(2);
  second.count_down();
  one.join();
  CHECK(f.lake->open == 0);
}

void TablesAtAVersion() {
  Fixture f;
  f.lake->version = 4;
  // Each side has the columns of its version.
  CHECK(f.Ask("SELECT old.amount, old.tax, cur.amount_old, cur.tax FROM lake.s.renamed AT (VERSION => 2) AS old JOIN lake.s.renamed AT (VERSION => 3) cur"
              " ON old.amount <> cur.amount_old") == (Cells{84, 2, -50, 3}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "renamed number int64 2", "renamed number int64 3"}));
  // The same version is asked for once, however it is written. The current table is another one, and so is a tag.
  CHECK(f.Ask("SELECT x.v, y.v, z.v, n.v, t.v FROM lake.s.a AT (VERSION => 3) x, lake.s.a AT (VERSION => 1 + 2) y, LAKE.S.A at (version => CAST(3 AS SMALLINT)) z,"
              " lake.s.a n, lake.s.a AT (VERSION => '3') t") == (Cells{3, 3, 3, 4, 1000}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "a number int64 3", "s.a", "a name utf8 3"}));
  for (const auto& [at, call] : std::vector<std::pair<std::string, std::string>>{
           {"VERSION => 'monday'", "name utf8 monday"}, {"VERSION => lower('MAIN')", "name utf8 main"}, {"VERSION => 9223372036854775807 - 9223372036854775806", "number int64 1"},
           {"VERSION => -7", "number int64 -7"}, {"VERSION => 2.0", "number int64 2"},
           {"TIMESTAMP => TIMESTAMP '2026-01-02 03:04:05.123456'", "time timestamp(us) 2026-01-02 03:04:05.123456"},
           {"TIMESTAMP => '2026-01-02 03:04:05'", "time timestamp(us) 2026-01-02 03:04:05"},
           {"TIMESTAMP => TIMESTAMP_S '2026-01-02 03:04:05'", "time timestamp(us) 2026-01-02 03:04:05"},
           {"TIMESTAMP => TIMESTAMP_MS '2026-01-02 03:04:05.678'", "time timestamp(us) 2026-01-02 03:04:05.678"},
           {"TIMESTAMP => TIMESTAMP_NS '2026-01-02 03:04:05.123456'", "time timestamp(us) 2026-01-02 03:04:05.123456"},
           {"TIMESTAMP => DATE '2026-01-02'", "time timestamp(us) 2026-01-02 00:00:00"},
           {"TIMESTAMP => TIMESTAMP '2026-01-02 03:04:05' - INTERVAL '1 day'", "time timestamp(us) 2026-01-01 03:04:05"}}) {
    f.Ask("SELECT * FROM lake.s.a AT (" + at + ")");
    const auto calls = f.lake->TakeCalls();
    if (calls != Calls{"begin", "a " + call}) throw std::runtime_error(at + ": " + calls.back());
  }
  // One moment is one version, in whatever unit.
  f.Ask("SELECT x.v FROM lake.s.a AT (TIMESTAMP => TIMESTAMP_NS '2026-01-02 03:04:05') x, lake.s.a AT (TIMESTAMP => TIMESTAMP_S '2026-01-02 03:04:05') y");
  CHECK(f.lake->TakeCalls().size() == 2);
  // A time zone stays.
  f.Ask("SELECT * FROM lake.s.a AT (TIMESTAMP => TIMESTAMPTZ '2026-01-02 03:04:05+01')");
  CHECK(Has(f.lake->TakeCalls().back(), "a time timestamp(us, UTC) 2026-01-02 02:04:05"));
  // now() is one time for the statement and for a view in it.
  f.Ask("SELECT x.v FROM lake.s.a AT (TIMESTAMP => now()) x, lake.s.a AT (TIMESTAMP => now()) y");
  CHECK(f.lake->TakeCalls().size() == 2);
  // The names are those of the version.
  const auto names = [&](const std::string& at) { return f.session.Sql("SELECT * FROM lake.s.renamed" + at).schema(); };
  CHECK(names(" AT (VERSION => 2)").fields[0].name == "amount" && names("").fields[0].name == "tax");
  CHECK(f.session.Sql("DESCRIBE SELECT * FROM lake.s.renamed AT (VERSION => 2)").Collect().num_rows() == 2);
  CHECK(f.session.Sql("DESCRIBE SELECT * FROM lake.s.renamed").Collect().num_rows() == 3);
  f.session.Execute("CREATE TABLE copy AS SELECT v FROM lake.s.a AT (VERSION => 2)");
  f.lake->TakeCalls();
  f.session.Execute("INSERT INTO copy SELECT * FROM lake.s.a AT (VERSION => 1)");
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "a number int64 1"}));
  CHECK(f.Ask("SELECT min(v), max(v), count(*) FROM copy") == (Cells{1, 2, 2}));
  // In a view of the host, and in one of the session.
  CHECK(f.Ask("SELECT * FROM lake.s.before") == (Cells{4, 1}));
  f.session.Execute("CREATE TEMP VIEW old AS SELECT v FROM lake.s.a AT (VERSION => 2)");
  CHECK(f.Ask("SELECT * FROM old") == Cells{2});
}

void AVersionSaysItsKind() {
  using Kind = TableVersion::Kind;
  const auto time = Value::Temporal(Type::Timestamp(TimeUnit::Milli), 5);
  CHECK(TableVersion(Value::Int64(3)).kind() == Kind::Number && TableVersion(Value::Utf8("3")).kind() == Kind::Name && TableVersion(time).kind() == Kind::Time);
  CHECK(TableVersion(Value::Int64(3)).value() == Value::Int64(3) && !(TableVersion(Value::Utf8("3")).value() == Value::Int64(3)));
  // A time is in microseconds, whatever its unit was, and keeps its time zone.
  for (const auto& [unit, ticks] : {std::pair{TimeUnit::Second, int64_t{-7}}, {TimeUnit::Milli, -7'000}, {TimeUnit::Micro, -7'000'000}, {TimeUnit::Nano, -7'000'000'000}})
    for (const std::string zone : {"", "UTC"})
      CHECK(TableVersion(Value::Temporal(Type::Timestamp(unit, zone), ticks)).value() == Value::Temporal(Type::Timestamp(TimeUnit::Micro, zone), -7'000'000));
  for (const auto& [unit, ticks] : {std::pair{TimeUnit::Nano, int64_t{1'001}}, {TimeUnit::Nano, -1}, {TimeUnit::Second, INT64_MAX / 1'000}, {TimeUnit::Milli, INT64_MIN / 10}})
    CHECK(Has(Fails([&] { (void)TableVersion(Value::Temporal(Type::Timestamp(unit), ticks)); }, ErrorCode::Type), "the time of a version has microseconds"));
  for (const auto& wrong : {Value::Null(Type::Int64), Value::Integer(Type::Int32, 3), Value::Float64(3.0), Value::Boolean(true)})
    CHECK(Has(Fails([&] { (void)TableVersion(wrong); }, ErrorCode::Type), "the version of a table is"));
}

// No row of the current table may come instead.
void NoVersionIsAnError() {
  Fixture f;
  const auto fails = [&](const std::string& from, const std::string& text, std::optional<ErrorCode> code = {}) {
    const auto message = Fails([&] { f.Ask("SELECT * FROM " + from); }, code);
    if (!Has(message, text)) throw std::runtime_error(from + ": " + message);
  };
  CHECK(Fails<std::runtime_error>([&] { f.Ask("SELECT * FROM lake.s.a AT (VERSION => 5)"); }) == "version 5 does not exist");
  fails("lake.s.missing AT (VERSION => 1)", "unknown table or view: lake.s.missing at 1");
  f.lake->TakeCalls();
  // The plain lookup of the catalog could have such a table, of another moment.
  fails("lake.s.missing", "unknown table or view: lake.s.missing");
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.missing"}));
  // The type of the NULL is not known. The planner tries several, but does not ask for the table each time.
  f.lake->TakeCalls();
  for (const std::string at : {"", " AT (VERSION => 1)"}) {
    CHECK(Has(Fails([&] { f.Ask("WITH RECURSIVE r(n) AS (SELECT NULL UNION ALL SELECT v FROM r, lake.s.missing" + at + " WHERE n IS NULL) SELECT count(*) FROM r"); }),
              "unknown table or view: lake.s.missing"));
    CHECK(f.lake->TakeCalls().size() == 2);
  }
  f.lake->versions = false;
  fails("lake.s.a AT (VERSION => 1)", "table s.a has no versions", ErrorCode::NotImplemented);
  f.lake->transactions = false;
  fails("lake.s.a AT (VERSION => 1)", "catalog 'lake' has no versions", ErrorCode::NotImplemented);
  f.lake->transactions = f.lake->versions = true;
  f.session.Execute("CREATE TABLE t AS SELECT 1 AS x; CREATE VIEW w AS SELECT 1 AS x");
  for (const std::string name : {"t", "w", "main.t", "quixote.main.t", "c"})
    CHECK(Has(Fails([&] { f.Ask("WITH c AS (SELECT 1) SELECT * FROM " + name + " AT (VERSION => 1)"); }), "only a table of a registered catalog has versions"));
  fails("other.s.a AT (VERSION => 1)", "unknown catalog: other");
  for (const auto& [at, text] : std::vector<std::pair<std::string, std::string>>{
           {"VERSION => NULL", "not NULL"}, {"VERSION => CAST(NULL AS BIGINT)", "not NULL"}, {"VERSION => 1.5", "1.5"}, {"VERSION => 1e0", "not float64"},
           {"VERSION => DATE '2026-01-01'", "not date32"}, {"VERSION => TRUE", "not boolean"}, {"VERSION => (SELECT 1)", "requires a constant"},
           {"VERSION => v", "requires a constant"}, {"VERSION => max(1)", "requires a constant"}, {"TIMESTAMP => 3", "takes a timestamp or a date"},
           {"TIMESTAMP => TIMESTAMP '2026-01-02 03:04:05.123456789'", "more digits than microseconds"},
           {"TIMESTAMP => NULL", "not NULL"}, {"TIMESTAMP => 'soon'", "soon"}, {"SNAPSHOT => 3", "AT takes VERSION => or TIMESTAMP =>, not SNAPSHOT"},
           {"VERSION => 1, 2", "expected"}, {"VERSION => 99999999999999999999", "99999999999999999999"}, {"VERSION => 9e18::DECIMAL(38, 0) * 2", "out of its range"}})
    fails("lake.s.a AT (" + at + ")", text);
}

// Only drivers bind parameters, and none has catalogs of a host yet. A text is no time, and its "?" is not one either.
void ParametersOfAVersion() {
  Fixture f;
  const auto ask = [&](const std::string& at, const sql::BoundParam& value) {
    sql::ExecuteStatement(f.session, sql::ParseStatement("SELECT * FROM lake.s.a AT (" + at + ")"), {}, {}, {value});
    return f.lake->TakeCalls().back();
  };
  sql::BoundParam text, number;
  text.type = Type::Utf8;
  text.text_val = "2026-01-02";
  number.type = Type::Int64;
  number.int_val = 1;
  text.is_null = number.is_null = false;
  CHECK(ask("VERSION => ?", number) == "a number int64 1" && ask("VERSION => ?", text) == "a name utf8 2026-01-02");
  CHECK(ask("TIMESTAMP => CAST(? AS TIMESTAMP)", text) == "a time timestamp(us) 2026-01-02 00:00:00");
  CHECK(Has(Fails([&] { ask("TIMESTAMP => ?", text); }), "takes a timestamp or a date, not utf8"));
}

// `at` was a name before, and still is.
void AtIsAName() {
  Fixture f;
  f.session.Execute("CREATE TABLE at AS SELECT 1 AS at, 2 AS version");
  CHECK(f.Ask("SELECT at.at, version FROM at") == (Cells{1, 2}));
  CHECK(f.Ask("SELECT at.v FROM lake.s.a at") == Cells{1});
  CHECK(f.Ask("SELECT at.version FROM lake.s.a at (version)") == Cells{1});
  CHECK(f.Ask("SELECT at.version FROM lake.s.a AS at (version)") == Cells{1});
  CHECK(f.Ask("SELECT at.version FROM lake.s.a AT (VERSION => 1) at (version)") == Cells{1});
  CHECK(f.Ask("SELECT \"at\".v FROM lake.s.a \"at\"") == Cells{1});
  // DuckDB has the version after the alias. Only one of both places can have one.
  f.lake->version = 3;
  for (const std::string alias : {"x", "AS x", "x (v)", "AS x (v)", "AS at (v)"})
    CHECK(f.Ask("SELECT * FROM lake.s.a " + alias + " AT (VERSION => 2)") == Cells{2});
  Fails([&] { f.Ask("SELECT * FROM lake.s.a AT (VERSION => 1) AS x AT (VERSION => 2)"); });
}
}  // namespace

// A catalog can run a program in Sancho for its answer. A mistake in that one says nothing about the program that is checked.
void AMistakeOfTheHostIsNoneOfTheProgram() {
  Fixture f;
  f.session.Execute("CREATE TEMP VIEW seen AS SELECT v FROM lake.s.a");
  const std::string program = "input seen\n  v : int\n\ntable result: each row of seen\n  keep v\n";
  CHECK(f.session.CheckSancho(program).empty());
  f.lake->before_answer = [&](const std::string&) { (void)f.session.Sancho("input a\n  v : int\n\n\n\ntable b: each row of a\n  w = nothing\n"); };
  CHECK(Has(Fails([&] { (void)f.session.CheckSancho(program); }), "line 7, column 7"));
  // One of its own is found before anybody is asked.
  CHECK(f.session.CheckSancho("input seen\n  v : int\n\ntable result: each row of seen\n  w = nothing\n").at(0).line == 5);
}

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"one moment", AStatementReadsOneMoment},
      {"views of the host", AViewOfTheHostReadsTheSameMoment},
      {"begin once", ACatalogBeginsOnce},
      {"the end", TheTransactionEndsWithThePlanning},
      {"cancel", ACancelReleasesIt},
      {"overlap", StatementsOverlap},
      {"versions", TablesAtAVersion},
      {"kinds", AVersionSaysItsKind},
      {"no version", NoVersionIsAnError},
      {"parameters", ParametersOfAVersion},
      {"at", AtIsAName},
      {"a mistake of the host", AMistakeOfTheHostIsNoneOfTheProgram},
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
