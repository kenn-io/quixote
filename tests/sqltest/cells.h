// SPDX-License-Identifier: MIT
#pragma once
#include <vector>

#include "format.h"
#include "quixote/query.h"

namespace sqltest {
// First the name and the type of each column, and then the rows.
std::vector<Row> TableRows(const quixote::Table& table);
}  // namespace sqltest
