// SPDX-License-Identifier: MIT
#pragma once
#include <ostream>
#include <string>
#include <vector>

namespace sqltest {
// The program, called as `name`. Returns its exit code: 0 if all tests passed, 1 if one failed, 2 if the arguments are wrong.
int Program(const std::string& name, const std::vector<std::string>& arguments, std::ostream& out, std::ostream& errors, bool terminal);
}  // namespace sqltest
