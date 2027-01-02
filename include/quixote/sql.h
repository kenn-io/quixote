// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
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

// EXPERIMENTAL: FunctionKind, FunctionOrigin, FunctionParameter and FunctionInfo can still change.
enum class FunctionKind : uint8_t { Scalar, Aggregate, Window, Table };

enum class FunctionOrigin : uint8_t { Builtin, Registered };

struct FunctionParameter {
  std::string name;
  // Concrete Quixote type name from Type::ToString() (such as "int64", "utf8", "date32")
  // or one of the fixed generic type names for polymorphic built-ins:
  //   any, numeric, integer, float, text, binary, temporal, interval, list, struct, map, lambda
  std::string type;
  bool optional = false;
};

// One signature of a callable SQL function returned by Session::ListFunctions().
// Several entries with the same name represent overloads. Entries are ordered by
// ASCII case-folded name, then kind (Scalar, Aggregate, Window, Table), then
// declaration or registration order.
struct FunctionInfo {
  std::string name;
  FunctionKind kind = FunctionKind::Scalar;
  FunctionOrigin origin = FunctionOrigin::Builtin;
  std::vector<FunctionParameter> parameters;
  // Non-empty when repeated arguments are accepted (trailing, or before a
  // trailing flag such as list_zip's truncate_longest); uses the same concrete
  // or generic type names as FunctionParameter::type.
  std::optional<std::string> varargs{};
  // Empty for table functions.
  std::optional<std::string> return_type{};
  std::optional<std::string> description{};
  std::vector<std::string> examples{};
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

// EXPERIMENTAL, like all that writes to a catalog: this can still change. More kinds can come, such as MERGE. So a catalog
// has to refuse one that it does not know, with an exception.
enum class WriteKind : uint8_t { Insert, Update, Delete };

struct WriteRequest {
  // The columns that the statement names, as numbers in WriteTarget::schema, in ascending order. The rows of
  // TableWriter::Insert() have these and no others. For UPDATE those that SET names, also with
  // WriteTarget::whole_rows, and for DELETE none. A host that does not let a statement write to one of them, such as a
  // key, throws in WriteTarget::open.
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
  // The same for rows of WriteTarget::rows that change, in any order. `rows` has the columns that say which row it is, with
  // their old values, and then the new values of WriteRequest::columns, or whole rows with WriteTarget::whole_rows. The
  // statement has read all it needs before Finish(), so what is staged never changes a second time.
  virtual void Update(const Batch& rows);
  // For rows that go away: only the columns that say which row it is.
  virtual void Delete(const Batch& rows);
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
  // Columns that the host fills if an INSERT does not name them, as numbers in `schema`. To leave out one that is
  // not nullable is an error unless it is listed here.
  std::vector<std::size_t> columns_with_default = {};
  // Called when the statement runs, before its query reads anything, for each list of columns that it writes. INSERT,
  // UPDATE and DELETE have one list. Every target needs this.
  std::function<std::shared_ptr<TableWriter>(const WriteRequest& request)> open;
  // For UPDATE and DELETE: the rows of the table as ResolveTable() would give them, a query of context.session(). It has the
  // columns of `schema`, in this order, and behind them at least one that says which row it is, such as a key, or a
  // file and the place in it. Only the host knows what these mean. No name in SQL finds them. Without `rows`, the
  // statement fails, as in a catalog that only takes INSERT.
  std::optional<Query> rows = {};
  // Whether TableWriter::Update() gets all columns of `schema`, with the old values of those that the statement does not
  // set. For a host that has to write each changed row anew.
  bool whole_rows = false;
};

// What CREATE TABLE asks for.
struct CreateTableRequest {
  // A column is not nullable if the statement says NOT NULL. Those of CREATE TABLE AS can always hold nulls.
  Schema schema;
  bool or_replace = false;
};

// EXPERIMENTAL: this can still change. Filters passed when Quixote enumerates a catalog's schemas, tables or
// columns. Empty means any. Values are spelled as in the query; a catalog matches names by its own rules.
struct CatalogListFilter {
  std::optional<std::string> schema = {};
  std::optional<std::string> table = {};
};

// EXPERIMENTAL: this can still change. One schema returned by Catalog::ListSchemas or CatalogTransaction::ListSchemas.
struct CatalogSchemaInfo {
  std::string name;
};

// EXPERIMENTAL: this can still change. One table or view returned by ListTables.
struct CatalogTableInfo {
  std::string schema;
  std::string name;
  CatalogObjectKind kind = CatalogObjectKind::Table;
  bool insertable = false;
  // For a view, its SQL definition when the catalog shares it.
  std::optional<std::string> view_definition = {};
};

// EXPERIMENTAL: this can still change. One table or view and its columns returned by ListColumns.
struct CatalogTableColumns {
  std::string schema;
  std::string name;
  CatalogObjectKind kind = CatalogObjectKind::Table;
  bool insertable = false;
  Schema table_schema;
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
  // exception that says so. INSERT, UPDATE and DELETE call this also if they are only planned, and CREATE TABLE AS only
  // if it runs. Unless this is overridden, the statement fails.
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
  // EXPERIMENTAL: these can still change. Called instead of Catalog::List* when Catalog::SupportsListing() is true
  // and BeginStatement() returned this object, so metadata discovery and table lookups in one statement see one
  // snapshot. Call `emit` with batches of entries; stop when `emit` returns false.
  virtual void ListSchemas(const BindContext& context, const CatalogListFilter& filter,
                           const std::function<bool(std::span<const CatalogSchemaInfo>)>& emit);
  virtual void ListTables(const BindContext& context, const CatalogListFilter& filter,
                          const std::function<bool(std::span<const CatalogTableInfo>)>& emit);
  virtual void ListColumns(const BindContext& context, const CatalogListFilter& filter,
                           const std::function<bool(std::span<const CatalogTableColumns>)>& emit);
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
  // EXPERIMENTAL: this can still change. Return true to let information_schema, catalog-scoped SHOW TABLES and ADBC
  // GetObjects enumerate this catalog through ListSchemas/ListTables/ListColumns (or through the CatalogTransaction
  // returned by BeginStatement()). When false (the default), Quixote never calls BeginStatement() or List* for
  // metadata discovery.
  virtual bool SupportsListing() const noexcept;
  // EXPERIMENTAL: these can still change. Call `emit` with batches of entries and stop when `emit` returns false.
  // Listing names should not open data files or resolve row sources. Honor `context.cancel()` while waiting.
  virtual void ListSchemas(const BindContext& context, const CatalogListFilter& filter,
                           const std::function<bool(std::span<const CatalogSchemaInfo>)>& emit);
  virtual void ListTables(const BindContext& context, const CatalogListFilter& filter,
                          const std::function<bool(std::span<const CatalogTableInfo>)>& emit);
  virtual void ListColumns(const BindContext& context, const CatalogListFilter& filter,
                           const std::function<bool(std::span<const CatalogTableColumns>)>& emit);
};

struct SqlExecutionResult {
  std::optional<Table> table;
  int64_t rows_affected = -1;
};

}  // namespace quixote
