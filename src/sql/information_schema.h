// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "quixote/batch.h"

namespace quixote {
class BindContext;
class Catalog;
class CatalogTransaction;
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

// Filters and early-stop bounds extracted from WHERE / ON / LIMIT for one
// information_schema.* reference so external catalogs are queried selectively.
struct InformationSchemaHint {
  // If set, only catalogs matching one of these names can contribute rows.
  // Exact match unless `fold_catalogs` is true (Unicode lower(catalog) match).
  std::optional<std::vector<std::string>> catalogs;
  bool fold_catalogs = false;
  // Exact-match schema and table filters extracted from WHERE / ON.
  std::optional<std::string> schema;
  std::optional<std::string> table;
  // True when contradictory exact filters guarantee zero rows.
  bool unsatisfiable = false;
  // Maximum matching rows required for a simple LIMIT/OFFSET scan without unpushed filters.
  std::optional<uint64_t> max_rows;
};

// Bridges information_schema enumeration to the planner's per-statement host
// catalog transaction and cycle guards. Empty when external catalogs must not
// be contacted (persistent views, only_listed snapshots, or parameter type inference).
struct HostCatalogLister {
  // Visits each effective opted-in host catalog matching `matches_name(display_name)`,
  // resolving statement-retained transactional catalogs before checking SupportsListing().
  std::function<void(const std::function<bool(std::string_view)>& matches_name,
                     const std::function<bool(std::string_view, const std::shared_ptr<Catalog>&)>& visit)>
      for_each_catalog;
  std::function<void(const std::shared_ptr<Catalog>& catalog, std::string_view display_name,
                     const std::function<void(const BindContext&, CatalogTransaction*)>& fn)>
      with_catalog;
};

// Builds one of the built-in information_schema views (schemata, tables, columns,
// views, table_constraints, key_column_usage) from `snapshot`, or returns nullopt
// if `folded_name` is not a known view. Contacts only registered host catalogs
// whose SupportsListing() is true (when `host_lister.with_catalog` is set and
// permitted by `hint`); view schemas fall back to creation-time schemas if
// re-binding fails, and registered file tables inspect their current files
// through `inspect_file` (falling back to registration metadata if opening fails).
std::optional<Table> BuildInformationSchemaTable(const Session& session,
                                                 const detail::ActiveStatement& active,
                                                 const detail::CatalogSnapshot& snapshot,
                                                 std::string_view folded_name,
                                                 bool include_temp,
                                                 const FileMetadataInspector& inspect_file = {},
                                                 const ListedViewResolver& resolve_view = {},
                                                 const InformationSchemaHint& hint = {},
                                                 const HostCatalogLister& host_lister = {});

}  // namespace quixote::sql
