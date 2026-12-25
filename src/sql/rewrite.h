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
}

namespace quixote::sql {

// Statements that change a stored table read one version of it and publish another (INSERT, UPDATE and DELETE in
// planner.cc, MERGE in merge.cc).
struct DdlTarget {
  std::shared_ptr<detail::DatabaseCatalog> db;
  std::string schema;
  bool temporary;
};

struct StoredTable {
  DdlTarget target;
  Table table;           // the version this statement reads
  uint64_t version = 0;  // its catalog version, checked when a rewrite publishes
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

// What a statement runs, with its options. A cancel of the statement ends it.
struct StatementRunner {
  std::function<Table(const Query&)> collect;
  // Makes this many batches on the CPU threads, one in each step, and returns them in order. The last argument is how
  // many bytes of the memory limit are taken already, by what the caller keeps beside them.
  using MakeBatch = std::function<Batch(const std::shared_ptr<detail::QueryBudget>&, size_t)>;
  std::function<std::vector<Batch>(size_t, MakeBatch, uint64_t)> build;
};

// --- Changes to a stored table (rewrite.cc) ------------------------------------

// The table with one more column behind its own: the place of each row, from 0. The others are shared.
Table WithPlaces(const Table& table, const StatementRunner& run);
Schema SchemaWithPlaces(const Schema& schema);
// ApplyChanges makes a stored batch anew in pieces of at most this many rows. Tests lower it on their thread.
inline thread_local uint64_t rewrite_piece_rows = 65536;

struct TableChanges {
  // One row for each change: the place of the row in the table, null for a new one (BIGINT); whether the row goes
  // away (BOOLEAN, never null); and a value for each of `columns`. Ordered by place, new rows last.
  Table rows;
  std::vector<size_t> columns;  // columns of the table, in order; all of them if there is a new row
  std::vector<bool> updated;    // for each column of the table, whether a change can give a row another value
};
// The table with its changes. Rows that stay keep their order, and new ones come behind them. Batches in which
// nothing changes are shared, and so are columns that do not change, unless rows of the batch go away. Fails if
// two changes have the same place.
Table ApplyChanges(const Table& table, const TableChanges& changes, const StatementRunner& run);

// --- MERGE (merge.cc) ------------------------------------------------------------

struct PreparedMerge {
  StoredTable stored;
  bool places = false;  // whether it needs the places of the rows, because a clause can take rows of the table
  std::vector<size_t> columns;
  std::vector<bool> updated;  // as in TableChanges
};
PreparedMerge PrepareMerge(const detail::SessionCatalog& cat, const detail::CatalogSnapshot& snapshot,
                           const MergeAst& merge);
// For each column of the table, the value that a clause gives it, or null.
std::vector<const ExprAst*> ValuesOf(const MergeClauseAst& clause, const Schema& schema);
// The rows of TableChanges. PlannerState::rewrite_source is the table, with places if it needs them. Nothing if no
// clause changes anything.
std::optional<Query> PlanMerge(PlannerState& st, const MergeAst& merge, const PreparedMerge& prepared);

}  // namespace quixote::sql
