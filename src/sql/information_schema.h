// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
#include <string_view>

#include "quixote/batch.h"

namespace quixote {
class Session;
}
namespace quixote::detail {
class ActiveStatement;
struct CatalogSnapshot;
}  // namespace quixote::detail

namespace quixote::sql {

// Builds one of the built-in information_schema views (schemata, tables, columns,
// views, table_constraints, key_column_usage) from `snapshot`, or returns nullopt
// if `folded_name` is not a known view. Never contacts host catalogs or host table
// functions; view schemas fall back to creation-time schemas if re-binding fails.
std::optional<Table> BuildInformationSchemaTable(const Session& session,
                                                 const detail::ActiveStatement& active,
                                                 const detail::CatalogSnapshot& snapshot,
                                                 std::string_view folded_name,
                                                 bool include_temp);

}  // namespace quixote::sql
