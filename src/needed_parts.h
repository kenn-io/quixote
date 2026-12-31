// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// Lets a scan leave out the fields of structs that nobody reads, also of the structs in a list. The columns keep their places and
// get narrower types, up to the last step that hands them on. Runs after PruneColumns, so that whatever is left is needed.
void ReadNeededParts(JoinChild& root, std::vector<SharedProducer>& producers);
}  // namespace quixote::detail
