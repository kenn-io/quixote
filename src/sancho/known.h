// SPDX-License-Identifier: MIT
// When a value is known. A table that has a time promises that no value in a row depends on data that came after the row. The rules
// give for each value how long after the time of its row it can still change. What no rule covers has no bound, so a rule that is
// forgotten refuses a program, and never lets one look ahead.
#pragma once
#include "sancho/core.h"

namespace quixote::sancho {
// Finds the status of a table that is finished but for that, or refuses it. `above` are all tables that it can read.
// A mark for later data that nothing needs is refused. With `needless` it is dropped, and its place goes there.
void Settle(TableCore& table, const Core& above, std::vector<Place>* needless = nullptr);
}  // namespace quixote::sancho
