// SPDX-License-Identifier: MIT
// UPDATE and DELETE in a table of a catalog that the host has registered.
#include <functional>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "failing_new.h"
#include "quixote/table_function.h"
#include "sql/ast.h"
#include "staging_catalog.h"

using namespace quixote;

namespace {
// The table t of the store with the rows (1, 10), (2, 20), (3, null), (4, 40).
struct Filled : Fixture {
  explicit Filled(uint64_t memory = 64 << 20) : Fixture(memory) {
    store->tables.at("t").columns = {{1, 2, 3, 4}, {10, 20, {}, 40}};
  }
};
const Cells kIds{1, 2, 3, 4}, kValues{10, 20, {}, 40};

struct Kept : TableWriter {
  void Update(const Batch& rows) override { batches.push_back(rows); }
  void Delete(const Batch& rows) override { batches.push_back(rows); }
  void Finish() override {}
  void Abandon() noexcept override {}
  std::vector<Batch> batches;
};

void RowsChange() {
  Filled f;
  CHECK(f.Run("UPDATE store.s.t SET v = v + id WHERE v > 10") == 2);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t update", "open 1", "update 2", "finish", "commit"}));
  CHECK(f.Column(0) == kIds && f.Column(1) == (Cells{10, 22, {}, 44}));
  CHECK(f.Run("DELETE FROM STORE.s.t WHERE v IS NULL OR id = 1") == 2);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t delete", "open", "delete 2", "finish", "commit"}));
  CHECK(f.Column(0) == (Cells{2, 4}) && f.Column(1) == (Cells{22, 44}));
  // The values are the old ones, whatever else the statement sets. The types are those of the table.
  CHECK(f.Run("UPDATE store.s.t SET v = t.id, id = CAST(v AS SMALLINT)") == 2);
  CHECK(f.store->TakeCalls()[2] == "open 0 1" && f.Column(0) == (Cells{22, 44}) && f.Column(1) == (Cells{2, 4}));
  CHECK(f.Run("UPDATE store.s.t SET v = NULL WHERE id = 22") == 1 && f.Column(1) == (Cells{{}, 4}));
  // Nothing is a result too.
  f.store->TakeCalls();
  CHECK(f.Run("UPDATE store.s.t SET v = 1 WHERE id = 7") == 0 && f.Run("DELETE FROM store.s.t WHERE false") == 0);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t update", "open 1", "finish", "commit", "begin", "target s.t delete", "open", "finish", "commit"}));
  CHECK(f.Run("DELETE FROM store.s.t") == 2 && f.Empty());
}

// A host that writes changed rows anew needs all of their columns.
void WholeRows() {
  Filled f;
  f.store->whole_rows = true;
  CHECK(f.Run("UPDATE store.s.t SET id = id * 10 WHERE id > 2") == 2);
  // It still hears which ones the statement sets, for example to refuse a change of a key.
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t update", "open 0", "update 2", "finish", "commit"}));
  CHECK(f.Column(0) == (Cells{1, 2, 30, 40}) && f.Column(1) == kValues);
  CHECK(f.Run("DELETE FROM store.s.t WHERE id = 30") == 1 && f.store->TakeCalls()[2] == "open");
  // The old values come through the joins that subqueries become, also for rows that are the same.
  f.store->tables.at("t").columns = {{1, 1, 2, 3, 4}, {10, 10, {}, 30, 40}};
  f.session.Execute("CREATE TABLE more AS SELECT * FROM (VALUES (1, 5), (1, 7), (3, 9)) AS m(k, n)");
  CHECK(f.Run("UPDATE store.s.t SET id = id + (SELECT max(n) FROM more) WHERE id > 3 OR EXISTS (SELECT 1 FROM more WHERE k = t.id AND n > 5)") == 4);
  CHECK(f.Column(0) == (Cells{10, 10, 2, 12, 13}) && f.Column(1) == (Cells{10, 10, {}, 30, 40}));
  CHECK(f.Run("UPDATE store.s.t SET id = (SELECT sum(n) FROM more WHERE k = t.id - 9) WHERE id NOT IN (SELECT n + 3 FROM more) AND v = 10") == 0);
  CHECK(f.Run("UPDATE store.s.t SET id = (SELECT sum(n) FROM more WHERE k = t.id - 9) WHERE id NOT IN (SELECT n FROM more) AND v = 10") == 2);
  CHECK(f.Column(0) == (Cells{12, 12, 2, 12, 13}) && f.Column(1) == (Cells{10, 10, {}, 30, 40}));
}

// Quixote checks what it gives. So an old null in a column that takes none only matters if the host asks for whole rows.
void AnOldNullInARequiredColumn() {
  for (const bool whole : {false, true}) {
    Filled f;
    f.store->whole_rows = whole;
    f.store->change = [&](WriteTarget& target) { target.schema.fields[1].nullable = false; };
    f.store->instead = std::make_shared<Kept>();
    const auto update = [&] { return f.Run("UPDATE store.s.t SET id = id + 1"); };
    if (whole) CHECK(Has(Fails(update), "UPDATE store.s.t: "));
    else CHECK(update() == 4);
    CHECK(f.store->TakeCalls().back() == (whole ? "rollback" : "commit"));
  }
}

// Whatever says which row it is comes back as it was: a struct, or a null.
void AnyKindOfIdentity() {
  Filled f;
  const auto kept = std::make_shared<Kept>();
  f.store->instead = kept;
  f.store->change = [&](WriteTarget& target) {
    target.rows = f.session.Sql("SELECT id, v, {'file': 'part-' || CAST(id AS VARCHAR), 'row': id * 100} AS place, CASE WHEN id > 1 THEN id END AS also"
                                " FROM (VALUES (1, 10), (2, 20)) AS t(id, v)");
  };
  const auto rows = [&](const std::string& sql) {
    kept->batches.clear();
    f.Run(sql);
    f.session.RegisterQuery("kept", f.session.FromTable(Table::FromBatches(kept->batches.at(0).schema(), kept->batches)));
    const auto got = f.session.Sql("SELECT place.row, length(place.file), also FROM kept ORDER BY 1").Collect();
    return std::vector<Cells>{Values(got, 0), Values(got, 1), Values(got, 2)};
  };
  const std::vector<Cells> both{{100, 200}, {6, 6}, {{}, 2}};
  CHECK(rows("DELETE FROM store.s.t") == both);
  CHECK(rows("UPDATE store.s.t SET v = v + 1 WHERE id IN (SELECT id FROM store.s.t)") == both);
}

// A source of the host hears what the statement needs: its columns and its condition.
void ASourceBehindTheRows() {
  Filled f;
  const Schema schema{{{"id", Type::Int64, true, {}}, {"v", Type::Int64, true, {}}, {"key", Type::Int64, true, {}}}, {}};
  std::vector<std::vector<size_t>> columns;
  std::vector<int64_t> from;
  f.store->instead = std::make_shared<Kept>();
  f.store->change = [&](WriteTarget& target) {
    target.schema.fields[0].nullable = true;
    target.rows = f.session.FromSource(schema, [&](const ScanRequest& request) {
      columns.push_back(request.columns);
      for (const auto& filter : request.filters)
        if (filter.column == 0 && filter.min) from.push_back(filter.min->value.as_int64());
      const Schema wanted = request.Project(schema);
      return std::make_shared<Feed>(wanted, [wanted](int call) {
        return call ? std::nullopt : std::optional(FixtureBatch(wanted, std::vector<Cells>(wanted.fields.size(), Cells{7})));
      }, [] {});
    });
  };
  CHECK(f.Run("UPDATE store.s.t SET v = 1 WHERE id >= 5") == 1 && f.Run("DELETE FROM store.s.t") == 1);
  CHECK(columns == (std::vector<std::vector<size_t>>{{0, 2}, {2}}) && from == std::vector<int64_t>{5});
}

// The same rows in many files: only the file and the place in it tell them apart.
void EachRowOnce() {
  Fixture f;
  constexpr int64_t kRows = 60000;
  auto& columns = f.store->tables.at("t").columns;
  for (int64_t i = 0; i < kRows; ++i) {
    columns[0].push_back(i % 1000);
    columns[1].push_back(7);
  }
  CHECK(f.Run("UPDATE store.s.t SET v = v + 1 WHERE id % 2 = 0") == kRows / 2);
  for (int64_t i = 0; i < kRows; ++i) CHECK(f.Column(0)[i] == i % 1000 && f.Column(1)[i] == (i % 2 ? 7 : 8));
  CHECK(f.Run("DELETE FROM store.s.t WHERE v = 8 AND id >= 500") == kRows / 4);
  CHECK(f.Column(0).size() == kRows * 3 / 4 && std::ranges::count(f.Column(1), Cell{8}) == kRows / 4);
}

void WithOtherTables() {
  Filled f;
  f.session.Execute("CREATE TABLE prices AS SELECT * FROM (VALUES (1, 100), (3, 300), (3, 300)) AS p(item, price)");
  // The rows come from joins, and each is there once.
  CHECK(f.Run("UPDATE store.s.t SET v = (SELECT max(price) FROM prices WHERE item = t.id) WHERE id IN (SELECT item FROM prices)") == 2);
  CHECK(f.Column(1) == (Cells{100, 20, 300, 40}));
  // It reads its own table as it was before.
  f.store->TakeCalls();
  CHECK(f.Run("UPDATE store.s.t SET v = (SELECT sum(v) FROM store.s.t) + id") == 4);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t update", "read t", "open 1", "update 4", "finish", "commit"}));
  CHECK(f.Column(1) == (Cells{461, 462, 463, 464}));
  CHECK(f.Run("DELETE FROM store.s.t WHERE EXISTS (SELECT 1 FROM store.s.t AS o WHERE o.id = t.id + 1)") == 3 && f.Column(0) == Cells{4});
}

// Only the host knows the columns that say which row it is.
void HiddenColumns() {
  Filled f;
  for (const std::string sql : {"DELETE FROM store.s.t WHERE place = 0", "UPDATE store.s.t SET v = file", "UPDATE store.s.t SET v = t.place",
                                "DELETE FROM store.s.t WHERE id IN (SELECT place)"})
    CHECK(Has(Fails([&] { f.Run(sql); }), "column"));
  CHECK(Has(Fails([&] { f.Run("UPDATE store.s.t SET place = 1"); }), "unknown column in UPDATE: place"));
  // A subquery that has such a name finds its own.
  f.session.Execute("CREATE TABLE places AS SELECT 2 AS place");
  CHECK(f.Run("DELETE FROM store.s.t WHERE id IN (SELECT place FROM places)") == 1 && f.Column(0) == (Cells{1, 3, 4}));
}

void WhatIsWrong() {
  Filled f;
  const auto refused = [&](const std::string& sql, const std::string& text, ErrorCode code = ErrorCode::Invalid) {
    const auto error = Fails([&] { f.Run(sql); }, code);
    if (!Has(error, text)) throw std::runtime_error(sql + ": " + error);
    CHECK(f.Column(0) == kIds && f.Column(1) == kValues);
    return f.store->TakeCalls();
  };
  CHECK(refused("UPDATE store.s.t SET id = v", "UPDATE store.s.t: ").back() == "rollback");
  CHECK(refused("UPDATE store.s.t SET v = CAST('x' || id AS BIGINT)", "UPDATE store.s.t: ").back() == "rollback");
  CHECK(refused("DELETE FROM store.s.t WHERE CAST('x' || id AS BIGINT) = 1", "DELETE from store.s.t: ").back() == "rollback");
  CHECK(refused("UPDATE store.s.t SET x = 1", "unknown column in UPDATE: x").back() == "rollback");
  CHECK(refused("UPDATE store.s.t SET v = 1, V = 2", "assigned twice").back() == "rollback");
  CHECK(refused("UPDATE store.s.t SET v = sum(v)", "aggregate").back() == "rollback");
  CHECK(refused("UPDATE store.s.none SET v = 1", "table does not exist: store.s.none") == (Calls{"begin", "target s.none update"}));
  CHECK(refused("UPDATE nowhere.s.t SET v = 1", "unknown catalog: nowhere").empty());
  CHECK(refused("MERGE INTO store.s.t AS t USING store.s.t AS s ON t.id = s.id WHEN MATCHED THEN DELETE",
                "only INSERT, UPDATE, DELETE, CREATE TABLE and DROP TABLE can write").empty());

  // What the host answers.
  Session other(f.runtime, 16 << 20);
  const Schema only_ids{{{"id", Type::Int64, false, {}}}, {}};
  const auto answer = [&](std::function<void(WriteTarget&)> change, const std::string& text, ErrorCode code = ErrorCode::Invalid) {
    f.store->change = std::move(change);
    CHECK(refused("UPDATE store.s.t SET v = 1", text, code) == (Calls{"begin", "target s.t update", "rollback"}));
    CHECK(refused("DELETE FROM store.s.t", text, code) == (Calls{"begin", "target s.t delete", "rollback"}));
  };
  // One that takes only INSERT and does not look at the kind.
  answer([](WriteTarget& target) { target.rows.reset(); }, "store.s.t: its catalog does not support this", ErrorCode::NotImplemented);
  answer([](WriteTarget& target) { target.rows = target.rows->Select({Col("id"), Col("v")}); }, "store.s.t have no column that says which row it is");
  answer([](WriteTarget& target) { target.rows = target.rows->Select({Col("id")}); }, "store.s.t have to begin with the columns of its schema");
  answer([](WriteTarget& target) { target.rows = target.rows->Select({Col("v"), Col("id"), Col("place")}); }, "have to begin with the columns");
  answer([&](WriteTarget& target) { target.rows = other.Sql("SELECT 1 AS id, 2 AS v, 3 AS place"); }, "store.s.t do not belong to this session");
  answer([](WriteTarget& target) { target.open = nullptr; }, "without a function to open it for store.s.t");
  f.store->change = [](WriteTarget&) {};
  class InsertOnly : public TableWriter {
    void Finish() override {}
    void Abandon() noexcept override {}
  };
  f.store->instead = std::make_shared<InsertOnly>();
  CHECK(refused("UPDATE store.s.t SET v = 1", "does not override TableWriter::Update()", ErrorCode::NotImplemented).back() == "rollback");
  CHECK(refused("DELETE FROM store.s.t", "does not override TableWriter::Delete()", ErrorCode::NotImplemented).back() == "rollback");
}

void AFailureChangesNothing() {
  struct Case { std::string sql, where; Calls after; };
  const std::string update = "UPDATE store.s.t SET v = 5", del = "DELETE FROM store.s.t WHERE id > 1";
  const std::vector<Case> cases{
      {update, "target s.t update", {}}, {update, "open 1", {"rollback"}}, {update, "update 4", {"abandon", "rollback"}},
      {update, "finish", {"rollback"}}, {update, "commit", {}}, {del, "target s.t delete", {}}, {del, "open", {"rollback"}},
      {del, "delete 3", {"abandon", "rollback"}}, {del, "finish", {"rollback"}}, {del, "commit", {}}};
  for (const auto& [sql, where, after] : cases) {
    Filled f;
    f.store->on_call = [&](const std::string& call, const CancelToken&) { if (call == where) throw StoreError("full"); };
    CHECK(Fails<StoreError>([&] { f.Run(sql); }) == "full");
    const auto calls = f.store->TakeCalls();
    CHECK(calls.size() > after.size() && calls[calls.size() - after.size() - 1] == where);
    CHECK(Calls(calls.end() - after.size(), calls.end()) == after && f.Column(0) == kIds && f.Column(1) == kValues);
    if (where == "commit") continue;
    f.store->on_call = [&](const std::string& call, const CancelToken& cancel) {
      if (call != where) return;
      f.session.Cancel();
      CHECK(cancel.cancelled());
    };
    Fails([&] { f.Run(sql); }, ErrorCode::Cancelled);
    CHECK(f.store->TakeCalls().back() == "rollback" && f.Column(0) == kIds && f.Column(1) == kValues);
  }
}

void Parameters() {
  Filled f;
  const auto statement = sql::ParseStatement("UPDATE store.s.t SET v = ? WHERE id = ?");
  const auto types = sql::InferParameterTypes(f.session, statement);
  CHECK(types.size() == 2 && types[0] == Type::Int64 && types[1] == Type::Int64);
  std::vector<sql::BoundParam> values(2);
  for (auto& value : values) value = {.type = Type::Int64, .is_null = false, .int_val = 3};
  sql::ValidateStatement(f.session, statement, values);
  // Planning alone changes nothing.
  for (const auto& call : f.store->TakeCalls()) CHECK(call == "begin" || call == "target s.t update" || call == "rollback");
  CHECK(f.Column(1) == kValues);
  CHECK(sql::ExecuteStatement(f.session, statement, {}, {}, values).rows_affected == 1 && f.Column(1) == (Cells{10, 20, 3, 40}));
  // Also if a table depends on a parameter, so that nothing can be planned yet.
  f.session.RegisterTableFunction("rows_of", {.parameters = {{"n", Type::Int64}}, .bind = [](const BindContext& context, const TableFunctionCall&) {
    return context.session().Sql("SELECT 1 AS a");
  }});
  const auto late = sql::ParseStatement("DELETE FROM store.s.t WHERE v = ? AND id IN (SELECT a FROM rows_of(?))");
  CHECK(sql::InferParameterTypes(f.session, late).at(0) == Type::Int64);
}

// Each allocation of the calling thread fails once. What the statement says is what has happened.
void WithoutMemory() {
  for (const std::string sql : {"UPDATE store.s.t SET v = id", "DELETE FROM store.s.t WHERE id < 5"}) {
    int failed = 0;
    for (int allocation = 0;; ++allocation) {
      Filled f;
      const int failures = FailedNewCount();
      bool done = false;
      FailOneNewAfter(allocation);
      try { done = f.session.Execute(sql).rows_affected == 4; }
      catch (const std::exception&) {}
      FailNewAfter(-1);
      CHECK(done == (f.Column(1) != kValues));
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
      {"rows change", RowsChange},
      {"whole rows", WholeRows},
      {"an old null", AnOldNullInARequiredColumn},
      {"any identity", AnyKindOfIdentity},
      {"a source", ASourceBehindTheRows},
      {"each row once", EachRowOnce},
      {"other tables", WithOtherTables},
      {"hidden columns", HiddenColumns},
      {"what is wrong", WhatIsWrong},
      {"failures", AFailureChangesNothing},
      {"parameters", Parameters},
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
