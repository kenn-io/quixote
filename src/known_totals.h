// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// Takes the counts, the least and the greatest values of whole files from their metadata, where a total asks for them beside
// something else, or reads several files with UNION ALL. Then a file is only read for what is left, or not at all. A total
// over one file alone needs none of this: its scan does the same for each row group.
void TakeKnownTotals(JoinChild& root, std::vector<SharedProducer>& producers);
}  // namespace quixote::detail
