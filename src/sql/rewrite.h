// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "quixote/sql.h"
#include "sql/planner_internal.h"

namespace quixote::detail {
class QueryBudget;
struct RegisteredScan;
}

namespace quixote::sql {

// Statements that change a stored table read one version of it and publish another. INSERT is in planner.cc. UPDATE,
// DELETE and MERGE become a query for the changes, and ApplyChanges makes the new version from them.
struct DdlTarget {
  std::shared_ptr<detail::DatabaseCatalog> db;
  std::string schema;
  bool temporary = false;
};

struct StoredTable {
  DdlTarget target;
  Table table;           // the version this statement reads
  uint64_t version = 0;  // its catalog version, checked when a rewrite publishes
  std::shared_ptr<const detail::RegisteredScan> scan = {};
};

// The stored table a statement names. Unqualified names resolve as queries do: a temporary table shadows a main
// one. It is the one in the snapshot of the statement, which its subqueries read too.
StoredTable ResolveStoredTable(const detail::SessionCatalog& cat, const detail::CatalogSnapshot& snapshot,
                               const std::string& catalog, const std::string& schema, const std::string& name,
                               std::string_view verb, Position pos);
// Publishes `rows` in the place of the version that `stored` has. Fails if another statement changed it meanwhile.
void PublishRewrite(detail::SessionCatalog& cat, const StoredTable& stored, const std::string& name, Table rows,
                    const std::function<bool()>& cancelled, Position pos);
// The place of a column in a table, by its name in SQL. Fails if there is none, or if `taken` has it already.
size_t StoredColumn(const Schema& schema, const std::string& name, std::vector<bool>& taken, std::string_view verb,
                    Position pos);

// A SQL CAST of `value` to a column's type, so statements convert values exactly as CAST does.
ExprAst CastTo(ExprAst value, const Type& type, Position pos);
QueryAst SelectFrom(std::shared_ptr<TableRefAst> from, std::vector<SelectItemAst> items, std::optional<ExprAst> where,
                    Position pos);

// Runs the steps of a statement with its options. A cancel of the statement ends them.
struct StatementRunner {
  // The bytes of what earlier steps have returned. The next step gets that much less of the memory limit. Each step
  // adds what it returns, without storage that it shares with others. Nothing is taken off again when the statement
  // lets go of a result, because a later one can share its storage.
  uint64_t held = 0;
  std::function<Table(const Query&)> collect;
  // Makes this many batches on the CPU threads, one in each step, and returns them in order.
  using MakeBatch = std::function<Batch(const std::shared_ptr<detail::QueryBudget>&, size_t)>;
  std::function<std::vector<Batch>(size_t, MakeBatch)> build;
};

// --- Changes to a stored table (rewrite.cc) ------------------------------------

// The table with one more column behind its own: the place of each row, from 0. The others are shared.
Table WithPlaces(const Table& table, StatementRunner& run);
Schema SchemaWithPlaces(const Schema& schema);
// ApplyChanges makes a stored batch anew in pieces of at most this many rows. Tests lower it on their thread.
inline thread_local uint64_t rewrite_piece_rows = 65536;

// Leaves the numbers beside the texts of a new table only where these are worth their memory: see TextEntries. Those that it shares with
// another table stay as they are.
void SettleEntries(const Table& rows);

struct TableChanges {
  // One row for each change: the place of the row in the table, null for a new one (BIGINT); whether the row goes
  // away (BOOLEAN, never null); and a value for each of `columns`. Ordered by place, new rows last.
  Table rows;
  std::vector<size_t> columns;  // columns of the table, in order; all of them if there is a new row
  std::vector<bool> updated;    // for each column of the table, whether a change can give a row another value
  bool tidy = false;            // whether the statement can afford to look at all batches, and to join small ones
};
// The table with its changes. Rows that stay keep their order, and new ones come behind them. Batches in which
// nothing changes are shared, and so are columns that do not change, unless rows of the batch go away. Neighbors that
// lose rows are joined, and with `tidy` also small ones. All rows are copied if the shared ones would keep four times
// the memory alive that they need. Without `tidy`, that can happen later. Fails if two changes have the same place.
Table ApplyChanges(const Table& table, const TableChanges& changes, StatementRunner& run);

// --- UPDATE, DELETE and MERGE --------------------------------------------------

struct ChangingStatement {
  std::string_view verb;  // with the preposition, as in "DELETE from"
  const std::string &catalog, &schema, &name;
  Position pos;
};
// Nothing for any other statement.
std::optional<ChangingStatement> AsChanging(const StatementAst& stmt);

struct PreparedChanges {
  StoredTable stored;
  bool places = false;  // whether it needs the places of the rows, because it can change rows of the table
  std::vector<size_t> columns;
  std::vector<bool> updated;  // as in TableChanges
};
// Finds the table and checks what does not depend on the rows.
PreparedChanges PrepareChanges(const detail::SessionCatalog& cat, const detail::CatalogSnapshot& snapshot,
                               const StatementAst& stmt);
// The rows of TableChanges. PlannerState::rewrite_source is the table, with places if it needs them. Nothing if the
// statement cannot change anything.
std::optional<Query> PlanChanges(PlannerState& st, const StatementAst& stmt, const PreparedChanges& prepared);
// The rows of TableWriter::Update() or Delete(). PlannerState::rewrite_source is WriteTarget::rows. `columns` are
// those of WriteRequest.
Query PlanChangesOfHost(PlannerState& st, const StatementAst& stmt, const Schema& schema, const std::vector<size_t>& columns);
// The columns that an UPDATE sets, in the order of the table.
std::vector<size_t> ColumnsOf(const UpdateAst& update, const Schema& schema);
// Records the types of parameters in a statement that cannot be planned yet, because a table depends on one.
using RecordTypes = std::function<void(const ExprAst&, std::optional<Type>)>;
void ForEachValue(const StatementAst& stmt, const Schema& schema, const RecordTypes& record);

// Parts of the above for MERGE (merge.cc).
void PrepareMerge(const MergeAst& merge, PreparedChanges& out);
std::optional<Query> PlanMerge(PlannerState& st, const MergeAst& merge, const PreparedChanges& prepared);
// For each column of the table, the value that a statement or clause gives it, or null.
std::vector<const ExprAst*> ValuesOf(const std::vector<std::pair<std::string, ExprAst>>& assignments, const Schema& schema,
                                     Position pos);
std::vector<const ExprAst*> ValuesOf(const MergeClauseAst& clause, const Schema& schema);

// The table that a statement changes, by the name that it has there. No name finds its last `hidden` columns, which say
// which row it is.
struct TargetRows {
  Relation rows;
  std::vector<std::string> hidden;  // physical names
};
TargetRows ReadTarget(PlannerState& st, const std::string& name, size_t hidden);
// One change for each of `rows`: at `place`, or a new row without one. `values` are those of the changed columns.
Query SelectChanges(PlannerState& st, Relation rows, const std::string& place, bool removes, std::vector<ExprAst> values,
                    const PreparedChanges& prepared, Position pos);
Query SortChanges(const Query& changes);

}  // namespace quixote::sql
