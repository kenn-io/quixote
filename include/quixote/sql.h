// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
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
  const Value& value() const noexcept { return value_; }

 private:
  Value value_;
};

// EXPERIMENTAL: this can still change. What a catalog gives to one statement, so that all tables of the statement
// are from one moment. All calls come on the thread that plans the statement, without a lock of Quixote. One can
// come inside another: if an answer needs SQL, such as that of a view, the tables in it are looked up here before
// the first call has returned. So do not hold a lock of your own for that time, and take the token from the
// context of each call.
// Quixote releases the object when the statement is planned, or cannot be, and before the statement runs. So a query
// must keep what it needs itself, such as a pin of the snapshot. It can be dropped without a run, or run several times.
// Rows are read earlier only if you run SQL to find an answer, and do not just plan it. The statement can read the
// same tables again. So give it some that can be opened several times, such as those of Session::FromSource(schema, open).
class QUIXOTE_EXPORT CatalogTransaction {
 public:
  virtual ~CatalogTransaction() = default;
  // As Catalog::ResolveTable.
  virtual std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) = 0;
  // The table as it was at `version`. If it is gone or never was, say so with an exception. Unless this is
  // overridden, a statement that asks for a version fails.
  virtual std::optional<Query> ResolveTableAt(const BindContext& context, const TableName& name,
                                              const TableVersion& version);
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
