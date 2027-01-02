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
class ScanPlan;
}  // namespace quixote::detail

namespace quixote::sql {

using FileScanOpener = std::function<std::shared_ptr<detail::ScanPlan>(
    const std::string& format, const std::vector<std::string>& paths)>;

// Builds one of the built-in information_schema views (schemata, tables, columns,
// views, table_constraints, key_column_usage) from `snapshot`, or returns nullopt
// if `folded_name` is not a known view. Never contacts host catalogs or host table
// functions; view schemas fall back to creation-time schemas if re-binding fails,
// and registered file tables inspect their current files through `open_file`
// (falling back to registration metadata if opening fails).
std::optional<Table> BuildInformationSchemaTable(const Session& session,
                                                 const detail::ActiveStatement& active,
                                                 const detail::CatalogSnapshot& snapshot,
                                                 std::string_view folded_name,
                                                 bool include_temp,
                                                 const FileScanOpener& open_file = {});

}  // namespace quixote::sql
