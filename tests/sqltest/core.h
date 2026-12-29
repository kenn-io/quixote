// SPDX-License-Identifier: MIT
#pragma once
#include <string>
#include <string_view>

namespace sqltest {
std::string Json(std::string_view text);
// What the checker of Sancho makes of a program, for the slow interpreter in tests/sancho_slow, whose README explains it. Empty if
// the program is refused.
std::string CoreAsJson(std::string_view program);
}  // namespace sqltest
