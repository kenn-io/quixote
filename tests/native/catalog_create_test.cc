// SPDX-License-Identifier: MIT
// CREATE TABLE and DROP TABLE in a catalog that the host has registered.
#include <chrono>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "failing_new.h"
#include "quixote/table_function.h"
#include "sql/ast.h"
#include "staging_catalog.h"

using namespace quixote;

namespace {
bool Exists(const Fixture& f, const std::string& table) { return f.store->tables.contains(table); }

void NextToALocalTable() {
  Fixture f;
  f.session.Execute("CREATE TABLE daily AS SELECT 1 AS local");
  CHECK(f.Run("CREATE TABLE store.sales.daily (day DATE NOT NULL, total BIGINT)") == 0);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "create sales.daily day:date32! total:int64", "commit"}));
  // The next statements find the new one, and the local one is as it was.
  CHECK(f.Run("INSERT INTO store.sales.daily VALUES (DATE '1970-01-03', 7)") == 1);
  const auto remote = f.session.Sql("SELECT * FROM store.sales.daily").Collect();
  CHECK(remote.schema().fields[0].name == "day" && Values(remote, 0) == Cells{2} && Values(remote, 1) == Cells{7});
  CHECK(Values(f.session.Sql("SELECT * FROM daily").Collect()) == Cells{1});
  f.store->TakeCalls();
  CHECK(f.Run("DROP TABLE Store.sales.daily") == 0);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "drop sales.daily", "commit"}));
  CHECK(!Exists(f, "daily") && Values(f.session.Sql("SELECT * FROM daily").Collect()) == Cells{1});
  // A name with three parts never means the local one.
  CHECK(Has(Fails([&] { f.Run("DROP TABLE store.sales.daily"); }), "table does not exist: store.sales.daily"));
  CHECK(f.Run("DROP TABLE IF EXISTS store.sales.daily") == 0);
  CHECK(Values(f.session.Sql("SELECT * FROM daily").Collect()) == Cells{1});
}

void WhatIsThereAlready() {
  Fixture f;
  f.Run("INSERT INTO store.s.t VALUES (1, 2)");
  f.store->TakeCalls();
  const Calls asked{"begin", "create s.t a:int32"};
  CHECK(Has(Fails([&] { f.Run("CREATE TABLE store.s.t (a INT)"); }, ErrorCode::Invalid), "table already exists: store.s.t"));
  CHECK(f.store->TakeCalls() == asked);
  CHECK(f.Run("CREATE TABLE IF NOT EXISTS store.s.t (a INT)") == 0);
  CHECK(f.store->TakeCalls() == asked);
  // It gets no rows either.
  CHECK(f.Run("CREATE TABLE IF NOT EXISTS store.s.t AS SELECT CAST(5 AS INT) AS a") == 0);
  CHECK(f.store->TakeCalls() == asked && f.Column(0) == Cells{1});
  CHECK(f.Run("CREATE OR REPLACE TABLE store.s.t (a INT)") == 0);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "create s.t a:int32 or replace", "commit"}));
  CHECK(f.store->tables.at("t").schema.fields.size() == 1 && f.Empty());
  // And if nothing is there:
  CHECK(f.Run("CREATE TABLE IF NOT EXISTS store.s.other (a INT)") == 0 && Exists(f, "other"));
  CHECK(f.Run("CREATE OR REPLACE TABLE store.s.third (a INT)") == 0 && Exists(f, "third"));
  CHECK(f.Run("DROP TABLE IF EXISTS store.s.third") == 0 && !Exists(f, "third"));
}

void AsSelect() {
  Fixture f;
  f.Run("INSERT INTO store.s.t VALUES (1, 10), (2, 20), (3, NULL)");
  f.store->TakeCalls();
  CHECK(f.Run("CREATE TABLE store.s.n AS SELECT id + 1 AS a, v FROM store.s.t WHERE id < 3 ORDER BY id DESC") == 2);
  // Each table is looked up once. All columns can hold nulls.
  CHECK(f.store->TakeCalls() == (Calls{"begin", "read t", "create s.n a:int64 v:int64", "target s.n", "open 0 1", "insert 2", "finish", "commit"}));
  CHECK(f.Column(0, "n") == (Cells{3, 2}) && f.Column(1, "n") == (Cells{20, 10}));
  CHECK(f.Run("CREATE TABLE store.s.none AS SELECT 1 AS a WHERE false") == 0 && Exists(f, "none"));
  // One that takes the place of its own source reads the old one.
  CHECK(f.Run("CREATE OR REPLACE TABLE store.s.n AS SELECT a * 100 AS b FROM store.s.n") == 2);
  CHECK(f.Column(0, "n") == (Cells{300, 200}) && f.store->tables.at("n").columns.size() == 1);
  CHECK(f.Run("CREATE TABLE store.s.star AS SELECT * FROM store.s.t") == 3);
  CHECK(f.Run("CREATE TABLE store.s.listed AS VALUES (1, 2), (3, 4)") == 2);
  // A second column with one name gets another one, as in tables of the session.
  f.store->TakeCalls();
  CHECK(f.Run("CREATE TABLE store.s.twice AS SELECT 1 AS a, 2 AS A") == 1);
  CHECK(f.store->TakeCalls()[1] == "create s.twice a:int64 A_1:int64");
  CHECK(Has(Fails([&] { f.Run("CREATE TABLE store.s.x (a INT, A INT)"); }), "duplicate column name: A"));
  CHECK(Has(Fails([&] { f.Run("CREATE TEMP TABLE store.s.x (a INT)"); }), "temporary objects cannot name a catalog"));
  CHECK(f.store->TakeCalls().empty());
  // Nothing changes for a table of the session that is there: the list of columns does not matter then.
  f.session.Execute("CREATE TABLE mine (a INT)");
  for (const std::string name : {"mine", "main.mine", "quixote.main.mine"})
    CHECK(f.Run("CREATE TABLE IF NOT EXISTS " + name + " (a INT, A INT)") == 0);
}

// The host can store other types, in another order, and more columns.
void WhatTheHostMakesOfIt() {
  Fixture f;
  f.store->make = [](Schema schema) {
    for (auto& field : schema.fields) field.type = Type::Int64;
    std::ranges::reverse(schema.fields);
    schema.fields.push_back({"added", Type::Int64, false, {}});
    return schema;
  };
  CHECK(Has(Fails([&] { f.Run("CREATE TABLE store.s.n AS SELECT 1 AS a"); }), "CREATE TABLE store.s.n has to name the column added: it is NOT NULL"));
  CHECK(f.store->TakeCalls().back() == "rollback" && !Exists(f, "n"));
  f.store->change = [](WriteTarget& target) { target.columns_with_default = {2}; };
  CHECK(f.Run("CREATE TABLE store.s.n AS SELECT CAST(1 AS INTEGER) AS a, '2' AS b") == 1);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "create s.n a:int32 b:utf8", "target s.n", "open 0 1", "insert 1", "finish", "commit"}));
  CHECK(f.store->tables.at("n").schema.fields[0].name == "b" && f.Column(0, "n") == Cells{2} && f.Column(1, "n") == Cells{1});
  // It gets the values that the query gives, in its types, and not what the text of the query would be in the other ones.
  f.store->change = [](WriteTarget&) {};
  f.store->make = [](Schema schema) {
    schema.fields[0].type = Type::Utf8;
    return schema;
  };
  struct Kept : TableWriter {
    void Insert(const Batch& rows) override { batches.push_back(rows); }
    void Finish() override {}
    void Abandon() noexcept override {}
    std::vector<Batch> batches;
  };
  const auto kept = std::make_shared<Kept>();
  f.store->instead = kept;
  CHECK(f.Run("CREATE TABLE store.s.texts AS VALUES (1), ('002')") == 2);
  f.session.RegisterQuery("texts", f.session.FromTable(Table::FromBatches(kept->batches.at(0).schema(), kept->batches)));
  CHECK(Values(f.session.Sql("SELECT length(n) FROM (SELECT * FROM texts) AS t(n) WHERE n IN ('1', '2')").Collect()) == (Cells{1, 1}));
  f.store->instead.reset();
  f.store->TakeCalls();
  // It can also lose one, or the whole table.
  f.store->make = [](Schema schema) {
    schema.fields.pop_back();
    return schema;
  };
  CHECK(Has(Fails([&] { f.Run("CREATE TABLE store.s.less AS SELECT 1 AS a, 2 AS b"); }), "store.s.less without the column b"));
  CHECK(f.store->TakeCalls() == (Calls{"begin", "create s.less a:int64 b:int64", "target s.less", "rollback"}));
  class Forgetful : public Catalog {
    class Transaction : public CatalogTransaction {
      std::optional<Query> ResolveTable(const BindContext&, const TableName&) override { return {}; }
      std::optional<WriteTarget> ResolveWriteTarget(const BindContext&, const TableName&, WriteKind) override { return {}; }
      bool CreateTable(const BindContext&, const TableName&, const CreateTableRequest&) override { return true; }
      void Rollback() noexcept override { ++rollbacks; }

     public:
      explicit Transaction(int& rollbacks) : rollbacks(rollbacks) {}
      int& rollbacks;
    };
    std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override { return std::make_shared<Transaction>(rollbacks); }

   public:
    int rollbacks = 0;
  };
  const auto forgetful = std::make_shared<Forgetful>();
  f.session.RegisterCatalog("forgetful", forgetful);
  CHECK(Has(Fails([&] { f.Run("CREATE TABLE forgetful.s.n AS SELECT 1 AS a"); }), "does not find the table that it has just created: forgetful.s.n"));
  CHECK(forgetful->rollbacks == 1);
}

void AFailureLeavesNothing() {
  const std::string as = "CREATE TABLE store.s.n AS SELECT 1 AS a", plain = "CREATE TABLE store.s.n (a INT)", drop = "DROP TABLE store.s.t";
  const std::string create = "create s.n a:int32", create_as = "create s.n a:int64";
  struct Case { std::string sql, where; Calls after; };
  const std::vector<Case> cases{
      {plain, create, {}}, {plain, "commit", {}}, {drop, "drop s.t", {}}, {drop, "commit", {}},
      {as, create_as, {}}, {as, "target s.n", {"rollback"}}, {as, "open 0", {"rollback"}}, {as, "insert 1", {"abandon", "rollback"}},
      {as, "finish", {"rollback"}}, {as, "commit", {}}};
  for (const auto& [sql, where, after] : cases) {
    Fixture f;
    f.store->on_call = [&](const std::string& call, const CancelToken&) { if (call == where) throw StoreError("full"); };
    CHECK(Fails<StoreError>([&] { f.Run(sql); }) == "full");
    auto calls = f.store->TakeCalls();
    CHECK(calls.size() > after.size() && calls[calls.size() - after.size() - 1] == where);
    CHECK(Calls(calls.end() - after.size(), calls.end()) == after);
    CHECK(!Exists(f, "n") && Exists(f, "t"));
    // A cancel in the same place. From the commit on, only the host decides.
    f.store->on_call = [&](const std::string& call, const CancelToken& cancel) {
      if (call != where) return;
      f.session.Cancel();
      CHECK(cancel.cancelled());
    };
    if (where == "commit") {
      f.Run(sql);
      CHECK(Exists(f, "n") || !Exists(f, "t"));
      Fixture again;
      again.store->on_call = [&](const std::string& call, const CancelToken&) {
        if (call != where) return;
        again.session.Cancel();
        throw StoreError("the server did not answer");
      };
      CHECK(Fails<StoreError>([&] { again.Run(sql); }) == "the server did not answer");
    } else {
      Fails([&] { f.Run(sql); }, ErrorCode::Cancelled);
      CHECK(f.store->TakeCalls().back() == "rollback" && !Exists(f, "n") && Exists(f, "t"));
    }
  }
  // The host has the first row when the query fails at the second.
  for (const std::string column : {"CAST(CASE WHEN x = 1 THEN '1' ELSE 'x' END AS BIGINT)", "CASE WHEN x = 1 THEN x END"}) {
    Fixture f;
    std::latch taken(1);
    f.AddFeed([&](int call) -> std::optional<Batch> {
      if (call == 0) return Fixture::Rows({1});
      if (call > 1) return {};
      taken.wait();
      return Fixture::Rows({2});
    });
    f.store->on_call = [&](const std::string& call, const CancelToken&) { if (call == "insert 1") taken.count_down(); };
    f.store->make = [](Schema schema) {
      schema.fields[0].nullable = false;
      return schema;
    };
    CHECK(Fails([&] { f.Run("CREATE TABLE store.s.n AS SELECT " + column + " AS a FROM feed"); }).starts_with("CREATE TABLE store.s.n: "));
    CHECK(f.store->TakeCalls() == (Calls{"begin", "create s.n a:int64", "target s.n", "open 0", "insert 1", "abandon", "rollback"}));
    CHECK(!Exists(f, "n"));
  }
}

// An ADBC statement is cancelled by a flag of its own.
void ACancelFromOutside() {
  for (const auto& [sql, last] : std::vector<std::pair<std::string, std::string>>{
           {"CREATE TABLE store.s.n (a INT)", "create s.n a:int32"}, {"DROP TABLE store.s.t", "drop s.t"},
           {"CREATE TABLE IF NOT EXISTS store.s.t (a INT)", "create s.t a:int32"}, {"DROP TABLE IF EXISTS store.s.n", "drop s.n"},
           {"CREATE TABLE store.s.n AS SELECT 1 AS a", "finish"}, {"INSERT INTO store.s.t VALUES (1, 2)", "finish"}}) {
    Fixture f;
    bool cancelled = false;
    f.store->on_call = [&](const std::string& call, const CancelToken&) { cancelled |= call == last; };
    const auto statement = sql::ParseStatement(sql);
    Fails([&] { sql::ExecuteStatement(f.session, statement, {}, {}, {}, [&] { return cancelled; }); }, ErrorCode::Cancelled);
    const auto calls = f.store->TakeCalls();
    // Nothing is staged if the host says no.
    const bool staged = !Has(sql, "EXISTS");
    CHECK(calls[calls.size() - 1 - staged] == last && (!staged || calls.back() == "rollback") && f.Empty() && !Exists(f, "n"));
  }
}

// Somebody else can create or drop the table before the commit. Only the host can find out, and only then.
void SomebodyElseIsFaster() {
  for (const auto& [sql, calls] : std::vector<std::pair<std::string, Calls>>{
           {"CREATE TABLE IF NOT EXISTS store.s.n (a INT)", {"begin", "create s.n a:int32", "commit"}},
           {"CREATE TABLE IF NOT EXISTS store.s.n AS SELECT 1 AS a",
            {"begin", "create s.n a:int64", "target s.n", "open 0", "insert 1", "finish", "commit"}},
           {"DROP TABLE IF EXISTS store.s.t", {"begin", "drop s.t", "commit"}}}) {
    Fixture f;
    f.store->on_call = [&](const std::string& call, const CancelToken&) { if (call == "commit") throw StoreError("somebody was faster"); };
    CHECK(Fails<StoreError>([&] { f.Run(sql); }) == "somebody was faster");
    CHECK(f.store->TakeCalls() == calls);
  }
}

// The host hears of the columns before the rows are read. Both have to come from the same query.
void AskedOnce() {
  Fixture f;
  int asked = 0;
  f.session.RegisterTableFunction("rows_of", {.parameters = {{"n", Type::Int64}}, .bind = [&](const BindContext& context, const TableFunctionCall& call) {
    ++asked;
    return context.session().Sql("SELECT " + call.arguments()[0].ToString() + " AS n");
  }});
  // Another value would be another question to the host.
  const auto statement = sql::ParseStatement(
      "CREATE TABLE store.s.n AS SELECT CAST(now() AS BIGINT) AS at, r.n, CAST(? AS BIGINT) AS p, t.id"
      " FROM store.s.t AT (TIMESTAMP => now()) AS t, rows_of(?) AS r");
  std::vector<sql::BoundParam> values(2);
  for (auto& value : values) value = {.type = Type::Int64, .is_null = false, .int_val = 7};
  f.Run("INSERT INTO store.s.t VALUES (1, 2)");
  f.store->TakeCalls();
  // Finding the types of parameters creates nothing, nor does planning alone.
  (void)sql::InferParameterTypes(f.session, sql::ParseStatement("CREATE TABLE store.s.n AS SELECT ? + id AS a FROM store.s.t"));
  sql::ValidateStatement(f.session, statement, values);
  for (const auto& call : f.store->TakeCalls()) CHECK(call == "begin" || call == "read t");
  asked = 0;
  f.store->versions.clear();
  CHECK(sql::ExecuteStatement(f.session, statement, {}, {}, values).rows_affected == 1);
  CHECK(asked == 1 && f.store->versions.size() == 1);
  CHECK(f.Column(0, "n") == Cells{f.store->versions[0].as_int64()});
  CHECK(f.Column(1, "n") == Cells{7} && f.Column(2, "n") == Cells{7} && f.Column(3, "n") == Cells{1});
}

void EachStatementHasItsOwnTransaction() {
  Fixture f;
  f.session.Execute("CREATE TABLE store.s.a (x INT); INSERT INTO store.s.a VALUES (1); CREATE TABLE store.s.b AS SELECT x FROM store.s.a; DROP TABLE store.s.a");
  const auto calls = f.store->TakeCalls();
  CHECK(std::ranges::count(calls, "begin") == 4 && std::ranges::count(calls, "commit") == 4);
  CHECK(!Exists(f, "a") && f.Column(0, "b") == Cells{1});
  // One that a catalog runs to find an answer commits nothing but its own table.
  f.store->TakeCalls();
  f.store->on_read = [&](const BindContext&) { f.session.Execute("CREATE TABLE store.s.log2 (n INT)"); };
  CHECK(f.session.Execute("SELECT v.one FROM store.s.view AS v").table->num_rows() == 1);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "read view", "begin", "create s.log2 n:int32", "commit"}));
}

// Statements that a lookup runs have a moment and a time of their own, and so has what their calls read. The statement around
// them is older.
void InALookup() {
  for (const std::string where : {"create s.a x:int64", "target s.a", "finish", "drop s.a", "commit", "rollback"}) {
    Fixture f;
    Cells seen;
    f.store->on_call = [&](const std::string& call, const CancelToken&) {
      if (call == where) seen.push_back(Values(*f.session.Execute("SELECT count(*) FROM store.s.log").table, 0).at(0));
    };
    f.store->on_read = [&](const BindContext&) {
      f.session.Execute("INSERT INTO store.s.log VALUES (1)");
      f.session.Execute("CREATE TABLE store.s.a AS SELECT count(*) AS x FROM store.s.log");
      Fails([&] { f.session.Execute("CREATE TABLE store.s.b AS SELECT CAST('x' || n AS BIGINT) AS x FROM store.s.log"); });
      f.session.Execute("DROP TABLE store.s.a");
      f.session.Execute("CREATE TABLE store.s.c AS SELECT count(*) AS x FROM store.s.log");
    };
    const auto result = f.session.Execute("SELECT v.one + count(l.n) FROM store.s.view AS v LEFT JOIN store.s.log AS l ON true GROUP BY v.one");
    CHECK(Values(*result.table, 0) == Cells{1} && f.Column(0, "c") == Cells{1} && !Exists(f, "a") && !Exists(f, "b"));
    // The first commit is that of the row itself.
    if (seen.empty() || seen.back() != 1) throw std::runtime_error(where);
  }
  Fixture f;
  const std::string now = "date_diff('microsecond', TIMESTAMP '2020-01-01', now()::TIMESTAMP)";
  f.store->on_read = [&](const BindContext&) {
    const auto before = std::chrono::system_clock::now();
    while (std::chrono::system_clock::now() - before < std::chrono::microseconds(2)) std::this_thread::yield();
    f.session.Execute("CREATE TABLE store.s.at AS SELECT " + now + " AS at");
  };
  const auto around = Values(*f.session.Execute("SELECT " + now + " FROM store.s.view").table, 0).at(0);
  CHECK(f.Column(0, "at").at(0) > around);
}

void CatalogsThatCannot() {
  Fixture f;
  class InsertOnly : public Catalog {
    class Transaction : public CatalogTransaction {
      std::optional<Query> ResolveTable(const BindContext&, const TableName&) override { return {}; }
    };
    std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override { return std::make_shared<Transaction>(); }
  };
  f.session.RegisterCatalog("some", std::make_shared<InsertOnly>());
  f.session.RegisterCatalog("function", [](const BindContext&, const TableName&) { return std::optional<Query>(); });
  f.session.Execute("CREATE TABLE t AS SELECT 1 AS id");
  for (const auto& [sql, what] : std::vector<std::pair<std::string, std::string>>{
           {"CREATE TABLE @.s.t (a INT)", "CREATE TABLE"}, {"CREATE TABLE @.s.t AS SELECT 1 AS a", "CREATE TABLE"},
           {"CREATE TABLE IF NOT EXISTS @.s.t (a INT)", "CREATE TABLE"}, {"DROP TABLE IF EXISTS @.s.t", "DROP TABLE"}}) {
    const auto in = [&](std::string catalog) { return std::string(sql).replace(sql.find('@'), 1, catalog); };
    CHECK(Has(Fails([&] { f.Run(in("some")); }, ErrorCode::NotImplemented), "cannot " + what + " some.s.t: its catalog does not support this"));
    CHECK(Has(Fails([&] { f.Run(in("function")); }, ErrorCode::Invalid), "cannot " + what + " function.s.t: its catalog is read-only"));
    CHECK(Has(Fails([&] { f.Run(in("nowhere")); }), "unknown catalog: nowhere"));
  }
  for (const std::string sql : {"CREATE VIEW store.s.v AS SELECT 1 AS a", "DROP VIEW store.s.v", "ALTER TABLE store.s.t ADD PRIMARY KEY (id) NOT ENFORCED"})
    CHECK(Has(Fails([&] { f.Run(sql); }), "only INSERT, UPDATE, DELETE, CREATE TABLE and DROP TABLE can write to a catalog of the application: store"));
  CHECK(Values(f.session.Sql("SELECT * FROM t").Collect()) == Cells{1});
}

// Each allocation of the calling thread fails once. What the statement says is what has happened.
void WithoutMemory() {
  for (const std::string sql : {"CREATE TABLE store.s.n (a INT, b VARCHAR)", "CREATE TABLE store.s.n AS SELECT id, v FROM store.s.t", "DROP TABLE store.s.t"}) {
    int failed = 0;
    for (int allocation = 0;; ++allocation) {
      Fixture f;
      const int failures = FailedNewCount();
      bool done = false;
      FailOneNewAfter(allocation);
      try { done = f.session.Execute(sql).rows_affected == 0; }
      catch (const std::exception&) {}
      FailNewAfter(-1);
      CHECK(done == (Exists(f, "n") || !Exists(f, "t")));
      if (FailedNewCount() == failures) {
        CHECK(done);
        break;
      }
      ++failed;
    }
    CHECK(failed > 20);
  }
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"next to a local table", NextToALocalTable},
      {"there already", WhatIsThereAlready},
      {"as select", AsSelect},
      {"what the host makes", WhatTheHostMakesOfIt},
      {"failures", AFailureLeavesNothing},
      {"cancel from outside", ACancelFromOutside},
      {"somebody else", SomebodyElseIsFaster},
      {"asked once", AskedOnce},
      {"transactions", EachStatementHasItsOwnTransaction},
      {"in a lookup", InALookup},
      {"catalogs that cannot", CatalogsThatCannot},
      {"failed allocations", WithoutMemory},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    broken = 0;
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
    if (broken) {
      std::cerr << name << ": broken rules\n";
      ++failed;
    }
  }
  return failed;
}
