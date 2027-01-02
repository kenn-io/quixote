// SPDX-License-Identifier: MIT
// What a person sees of a failure.
#pragma once
#include <string>

#include "run.h"

namespace sqltest {
// `again` is the command that runs only this test.
std::string Show(const std::string& place, const Failure& failure, const std::string& again, bool color);
}  // namespace sqltest
