// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <vector>

#include "quixote/sql.h"
#include "sql/catalog.h"

namespace quixote::detail {
class ScanPlan;
}

namespace quixote::sql {

std::vector<FunctionInfo> ListFunctions(const detail::CatalogSnapshot& snapshot);
std::shared_ptr<detail::ScanPlan> MakeFunctionsScan(const detail::CatalogSnapshot& snapshot);

}  // namespace quixote::sql
