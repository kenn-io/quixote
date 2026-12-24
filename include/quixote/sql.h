// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "quixote/query.h"
#include "quixote/bind_context.h"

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

// Tables that the host looks up when SQL names them (Session::RegisterCatalog).
class QUIXOTE_EXPORT Catalog {
 public:
  virtual ~Catalog() = default;
  // Returns the table as a query of `context.session()`, or nothing if there is no such table. Quixote calls
  // this while it plans a statement, once for each table that the statement names, on the thread that plans
  // it and without a lock. Several threads can call it at once. `schema` and `table` are spelled as in the
  // statement. The call may wait, but should give up when `context.cancel()` says so, because Quixote does not
  // interrupt it.
  // Do not keep a shared pointer to the session in the catalog: the session keeps the catalog, so neither
  // of them would end.
  virtual std::optional<Query> ResolveTable(const BindContext& context, std::string_view schema,
                                            std::string_view table);
};

struct SqlExecutionResult {
  std::optional<Table> table;
  int64_t rows_affected = -1;
};

}  // namespace quixote
