// SPDX-License-Identifier: MIT
#pragma once
#include <vector>

#include "quixote/batch.h"
#include "quixote/sql.h"
#include "sql/catalog.h"

namespace quixote::sql {

std::vector<FunctionInfo> ListFunctions(const detail::CatalogSnapshot& snapshot);
Table BuildFunctionsTable(const detail::CatalogSnapshot& snapshot);

}  // namespace quixote::sql
