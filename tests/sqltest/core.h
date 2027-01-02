// SPDX-License-Identifier: MIT
#pragma once
#include <string>

#include "format.h"

namespace sqltest {
std::string Json(std::string_view text);
// What the checker of Sancho makes of a program, for the slow interpreter in tests/sancho_slow, whose README explains it. Empty if
// the program is refused.
std::string CoreAsJson(const Record& record);
}  // namespace sqltest
