// SPDX-License-Identifier: MIT
// The values of a table as text. This reads the Arrow arrays itself, so that a fault in a cast of the engine to text
// cannot hide in the answers.
#pragma once
#include <vector>

#include "format.h"
#include "quixote/query.h"

namespace sqltest {
// First the name and the type of each column, and then the rows.
std::vector<Row> TableRows(const quixote::Table& table);
}  // namespace sqltest
