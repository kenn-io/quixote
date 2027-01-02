// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "quixote/batch.h"

namespace quixote {
class Session;
}
namespace quixote::detail {
class ActiveStatement;
struct CatalogSnapshot;
struct StoredCatalogObject;
struct UnreadColumn;
using UnreadColumns = std::vector<UnreadColumn>;
}  // namespace quixote::detail

namespace quixote::sql {

struct InspectedFileMetadata {
  Schema schema;
  std::shared_ptr<const detail::UnreadColumns> unread;
};

using FileMetadataInspector = std::function<std::optional<InspectedFileMetadata>(
    const std::string& format, const std::vector<std::string>& paths,
    const InspectedFileMetadata* fallback)>;

using ListedViewResolver = std::function<Schema(
    detail::CatalogSnapshot listed_snapshot,
    const detail::StoredCatalogObject& obj, bool is_temp)>;

// Builds one of the built-in information_schema views (schemata, tables, columns,
// views, table_constraints, key_column_usage) from `snapshot`, or returns nullopt
// if `folded_name` is not a known view. Never contacts host catalogs or host table
// functions; view schemas fall back to creation-time schemas if re-binding fails,
// and registered file tables inspect their current files through `inspect_file`
// (falling back to registration metadata if opening fails).
std::optional<Table> BuildInformationSchemaTable(const Session& session,
                                                 const detail::ActiveStatement& active,
                                                 const detail::CatalogSnapshot& snapshot,
                                                 std::string_view folded_name,
                                                 bool include_temp,
                                                 const FileMetadataInspector& inspect_file = {},
                                                 const ListedViewResolver& resolve_view = {});

}  // namespace quixote::sql
