// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "quixote/query.h"
#include "quixote/bind_context.h"
#include "quixote/value.h"

namespace quixote {

// SQL names match ASCII case-insensitively with preserved display casing.
// Queries in SqlCatalog must belong to the receiving session.
using SqlCatalog = std::map<std::string, Query>;

enum class CatalogObjectKind : uint8_t { Table, View };

struct CatalogEntry {
  std::string catalog;
  std::string schema;
  std::string name;
  CatalogObjectKind kind;
  Schema table_schema;
};

// The name of a table in a host's catalog, spelled as in the statement. Valid during the call that gets it.
struct TableName {
  std::string_view schema, table;
};

// Which version of a table a statement asks for.
class QUIXOTE_EXPORT TableVersion {
 public:
  // Number: AT (VERSION => 3), a BIGINT. Name: AT (VERSION => 'monday'), a VARCHAR, such as a tag or a branch.
  // Time: AT (TIMESTAMP => TIMESTAMP '2026-01-01 12:00:00'), a TIMESTAMP in microseconds, however it was written. It has
  // a time zone if it was written with one. Then the microseconds count from 1970 in UTC.
  enum class Kind : uint8_t { Number, Name, Time };
  // A BIGINT, a VARCHAR or a TIMESTAMP, and not NULL. Its type says the kind. Any other value throws, and so does a time
  // that has no exact number of microseconds in 64 bits.
  explicit TableVersion(Value value);
  Kind kind() const noexcept;
  // Two versions of a table are the same one if these have the same type and value.
  const Value& value() const& noexcept { return value_; }
  Value value() const&& { return value(); }

 private:
  Value value_;
};

// EXPERIMENTAL, like all that writes to a catalog: this can still change.
enum class WriteKind : uint8_t { Insert };

struct WriteRequest {
  // The columns that the statement names, as numbers in WriteTarget::schema, in ascending order. The rows have
  // these and no others.
  std::vector<std::size_t> columns;
  // Cancelled if the statement is, or if its query fails. Quixote cannot interrupt a call, so one that waits should
  // give up then. The caller of the statement gets the error that came first.
  CancelToken cancel;
};

// Takes the rows of one statement and stages them, so that nobody sees them before CatalogTransaction::Commit().
// All calls come on the thread that runs the statement, one at a time and without a lock of Quixote. They may wait.
// An exception ends the statement and reaches its caller unchanged.
class QUIXOTE_EXPORT TableWriter {
 public:
  virtual ~TableWriter() = default;
  // `rows` has at least one row. The reference is valid during the call. A copy of the batch keeps its memory. This
  // does not stop the statement, whatever the limits are. But another query, such as one in Commit(), fails at its
  // start if the runtime has too little room beside what is kept.
  // The query still reads its tables, and fills one more batch meanwhile. So do not wait for something that one of its
  // sources holds. To collect another query of the same runtime is an error in here, because there may be no memory
  // for both.
  virtual void Insert(const Batch& rows);
  // All rows have come, or there were none, and the query has ended without an error. When this returns, everything
  // has to be staged, also rows that the writer has collected. An exception from here still rolls back. One from
  // CatalogTransaction::Commit() does not.
  virtual void Finish() = 0;
  // Comes instead of Finish() if the statement fails or is cancelled. After Finish() was called, it does not come.
  virtual void Abandon() noexcept = 0;
};

// A table that a statement writes to.
struct WriteTarget {
  // Quixote casts the rows to these types, and checks that columns that are not nullable hold no null.
  Schema schema;
  // Columns that the host fills if a statement does not name them, as numbers in `schema`. To leave out one that is
  // not nullable is an error unless it is listed here.
  std::vector<std::size_t> columns_with_default = {};
  // Called when the statement runs, once, before its query reads anything. Every target needs it.
  std::function<std::shared_ptr<TableWriter>(const WriteRequest& request)> open;
};

// What CREATE TABLE asks for.
struct CreateTableRequest {
  // A column is not nullable if the statement says NOT NULL. Those of CREATE TABLE AS can always hold nulls.
  Schema schema;
  bool or_replace = false;
};

// EXPERIMENTAL: this can still change. What a catalog gives to one statement, so that all tables of the statement
// are from one moment. All calls come on the thread that plans or runs the statement, without a lock of Quixote. One
// can come inside another: if an answer needs SQL, such as that of a view, the tables in it are looked up here before
// the first call has returned. So do not hold a lock of your own for that time, and take the token from the
// context of each call.
// Quixote releases the object when the statement is planned, or cannot be, and before the statement runs. So a query
// must keep what it needs itself, such as a pin of the snapshot. It can be dropped without a run, or run several times.
// Only if the statement writes to this catalog does the object live until Commit() or Rollback() has returned.
// Rows are read earlier only if you run SQL to find an answer, and do not just plan it. The statement can read the
// same tables again. So give it some that can be opened several times, such as those of Session::FromSource(schema, open).
//
// Reading sees the catalog as it was at BeginStatement(): ResolveTable() and ResolveTableAt() leave out what the statement
// writes. Writing sees what this object has staged: for CREATE TABLE AS, ResolveWriteTarget() gets the name for which
// CreateTable() has just staged a table.
// As soon as ResolveWriteTarget() has returned a table, or CreateTable() or DropTable() true, exactly one call of Commit()
// or Rollback() follows. A function that throws or has another answer has staged nothing.
class QUIXOTE_EXPORT CatalogTransaction {
 public:
  virtual ~CatalogTransaction() = default;
  // As Catalog::ResolveTable.
  virtual std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) = 0;
  // The table as it was at `version`. If it is gone or never was, say so with an exception. Unless this is
  // overridden, a statement that asks for a version fails.
  virtual std::optional<Query> ResolveTableAt(const BindContext& context, const TableName& name,
                                              const TableVersion& version);
  // The table that the statement writes to, or nothing if there is no such table. For one that takes no rows, throw an
  // exception that says so. An INSERT calls this also if it is only planned, and CREATE TABLE AS only if it runs. Unless
  // this is overridden, the statement fails.
  virtual std::optional<WriteTarget> ResolveWriteTarget(const BindContext& context, const TableName& name, WriteKind kind);
  // Stages a new table without rows. Returns false if there is one by this name and `request` does not replace it.
  // Quixote then says so, or does nothing for IF NOT EXISTS. If something else has the name, such as a view, throw.
  // Only called if the statement runs, as DropTable(). Unless this is overridden, CREATE TABLE is an error.
  virtual bool CreateTable(const BindContext& context, const TableName& name, const CreateTableRequest& request);
  // Stages that the table goes away. Returns false if there is none, which is no error for IF EXISTS.
  virtual bool DropTable(const BindContext& context, const TableName& name);
  // Makes all that is staged visible, or nothing. What this does is the outcome of the statement, even if somebody
  // cancels it meanwhile: it succeeds if this returns, and if this throws, its caller gets that exception. Nothing is
  // called after that, not even Rollback(). So an implementation that knows that it has not committed cleans up
  // itself. If somebody else has created the table since CreateTable(), or dropped it since DropTable(), this is the
  // place to throw, also if the statement says IF NOT EXISTS or IF EXISTS. `cancel` is for one that waits and can still
  // give up. Unless this is overridden, it throws.
  virtual void Commit(const CancelToken& cancel);
  // Drops all that is staged, after TableWriter::Abandon() if there is a writer whose Finish() was not called.
  virtual void Rollback() noexcept;
};

// Tables that the host looks up when SQL names them (Session::RegisterCatalog).
class QUIXOTE_EXPORT Catalog {
 public:
  virtual ~Catalog() = default;
  // EXPERIMENTAL: this can still change. Comes before the first table of this catalog that a statement names. All
  // tables of the statement come from what it returns, also those of statements that the host plans or runs on the
  // same thread and session to find a table, such as a view. A table that it has given is not asked for again. One
  // that it did not have can be, if such a view goes on without it. Statements can overlap, so each has its own.
  // Unless this is overridden, or if it returns nothing, Quixote asks ResolveTable() below for the whole statement. It
  // never does so for a table that the object did not have.
  virtual std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext& context);
  // Returns the table as a query of `context.session()`, or nothing if there is no such table. Quixote calls
  // this while it plans a statement, once for each table that the statement names, on the thread that plans
  // it and without a lock. Several threads can call it at once. The call may wait, but should give up when
  // `context.cancel()` says so, because Quixote does not interrupt it.
  // Do not keep a shared pointer to the session in the catalog: the session keeps the catalog, so neither
  // of them would end.
  virtual std::optional<Query> ResolveTable(const BindContext& context, const TableName& name);
};

struct SqlExecutionResult {
  std::optional<Table> table;
  int64_t rows_affected = -1;
};

}  // namespace quixote
