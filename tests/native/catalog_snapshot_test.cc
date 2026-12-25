// SPDX-License-Identifier: MIT
// Catalog::Begin: all tables of a statement come from one moment. FROM t AT (VERSION => 3) asks for another one.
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
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "runtime_factory.h"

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

  Calls TakeCalls() {
    std::lock_guard lock(mutex_);
    return std::exchange(calls_, {});
  }
  std::shared_ptr<CatalogTransaction> Begin(const BindContext& context) override {
    Add("begin");
    on_begin(context);
    if (!transactions) return nullptr;
    if (versions) return std::make_shared<Versioned>(*this, version);
    return std::make_shared<Snapshot>(*this, version);
  }
  std::optional<Query> ResolveTable(const BindContext& context, std::string_view schema, std::string_view table) override {
    return Answer(context, "plain " + std::string(schema) + "." + std::string(table), table, version);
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
      const auto call = std::string(name.table) + " " + kKinds[static_cast<int>(at.kind)] + " " + at.value.type().ToString() + " " + at.value.ToString();
      if (at.kind != TableVersion::Kind::Number) return lake_.Answer(context, call, name.table, 1000);
      const auto number = at.value.as_int64();
      if (number > version_) throw std::runtime_error("version " + at.value.ToString() + " does not exist");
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
    // Version 3 renamed a column and put another one in its place.
    if (table == "renamed") return version < 3 ? Row(session, {{"amount", 84}, {"tax", version}}) : Row(session, {{"tax", version}, {"amount_old", -50}});
    if (table == "both") return session.Sql("SELECT a.v AS v, b.v AS w FROM lake.s.a, lake.s.b");
    if (table == "before") return session.Sql("SELECT c.v, p.v AS w FROM lake.s.a c, lake.s.a AT (VERSION => 1) p");
    if (table == "itself") return session.Sql("SELECT * FROM lake.s.itself");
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
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.both", "s.a", "s.b", "s.a"}));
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
  CHECK(f.Ask("SELECT a.v, b.v FROM lake.s.a, sea.s.b") == (Cells{1, 1}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "s.a", "s.b"}));
  // Nothing to begin with is an answer too.
  f.lake->transactions = false;
  CHECK(f.Ask("SELECT a.v, b.v FROM lake.s.a, lake.s.b") == (Cells{3, 4}));
  CHECK(f.lake->TakeCalls() == (Calls{"begin", "plain s.a", "plain s.b"}));
  // No catalog, no Begin().
  CHECK(f.Ask("SELECT 1") == Cells{1});
  f.session.Sql("SHOW TABLES");
  CHECK(f.lake->TakeCalls().empty());
  f.lake->transactions = true;
  f.lake->on_begin = [&](const BindContext& context) { (void)context.session().Sql("SELECT * FROM lake.s.a"); };
  CHECK(Has(Fails([&] { f.Ask("SELECT * FROM lake.s.b"); }), "cyclic catalog lookup: lake.s.a"));
  f.lake->on_begin = [](const BindContext&) {};
  CHECK(Has(Fails([&] { f.Ask("SELECT * FROM lake.s.itself"); }), "cyclic catalog lookup: lake.s.itself"));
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
  // An error, of the statement, of a lookup and of Begin() itself, reaches the caller as it is.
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
  // Within Begin(), whose answer comes too late, and within a lookup.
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
  std::latch both(2);
  f.lake->on_begin = [&](const BindContext&) {
    ++f.lake->version;
    both.arrive_and_wait();
  };
  // Each reads one moment, whichever that is.
  const auto reads = [&] {
    const auto row = f.session.Sql("SELECT a.v, b.v FROM lake.s.a, lake.s.b").Collect();
    CHECK(Values(row, 0) == Values(row, 1));
  };
  std::jthread other(reads);
  reads();
  other.join();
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
           {"TIMESTAMP => DATE '2026-01-02'", "time timestamp(us) 2026-01-02 00:00:00"},
           {"TIMESTAMP => TIMESTAMP '2026-01-02 03:04:05' - INTERVAL '1 day'", "time timestamp(us) 2026-01-01 03:04:05"}}) {
    f.Ask("SELECT * FROM lake.s.a AT (" + at + ")");
    const auto calls = f.lake->TakeCalls();
    if (calls != Calls{"begin", "a " + call}) throw std::runtime_error(at + ": " + calls.back());
  }
  // A time zone stays.
  f.Ask("SELECT * FROM lake.s.a AT (TIMESTAMP => TIMESTAMPTZ '2026-01-02 03:04:05+01')");
  CHECK(Has(f.lake->TakeCalls().back(), "a time timestamp(us, UTC) 2026-01-02 02:04:05"));
  // now() is one time for the statement and for a view in it.
  f.Ask("SELECT x.v FROM lake.s.a AT (TIMESTAMP => now()) x, lake.s.a AT (TIMESTAMP => now()) y");
  CHECK(f.lake->TakeCalls().size() == 2);
  CHECK(f.session.Sql("DESCRIBE SELECT * FROM lake.s.renamed AT (VERSION => 3)").Collect().num_rows() == 2);
  // In a view of the host, and in one of the session.
  CHECK(f.Ask("SELECT * FROM lake.s.before") == (Cells{4, 1}));
  f.session.Execute("CREATE TEMP VIEW old AS SELECT v FROM lake.s.a AT (VERSION => 2)");
  CHECK(f.Ask("SELECT * FROM old") == Cells{2});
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
           {"TIMESTAMP => NULL", "not NULL"}, {"TIMESTAMP => 'soon'", "soon"}, {"SNAPSHOT => 3", "AT takes VERSION => or TIMESTAMP =>, not SNAPSHOT"},
           {"VERSION => 1, 2", "expected"}, {"VERSION => 99999999999999999999", "invalid integer literal"}, {"VERSION => 9e18::DECIMAL(38, 0) * 2", "out of its range"}})
    fails("lake.s.a AT (" + at + ")", text);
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
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"one moment", AStatementReadsOneMoment},
      {"views of the host", AViewOfTheHostReadsTheSameMoment},
      {"begin once", ACatalogBeginsOnce},
      {"the end", TheTransactionEndsWithThePlanning},
      {"cancel", ACancelReleasesIt},
      {"overlap", StatementsOverlap},
      {"versions", TablesAtAVersion},
      {"no version", NoVersionIsAnError},
      {"at", AtIsAName},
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
