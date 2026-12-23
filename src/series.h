// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <memory>
#include "scan.h"

namespace quixote::detail {
// A scan of one Int64 column with `rows` values: first, first + step, first + 2 * step and
// so on. All of them must fit the type. Contexts compute separate parts of it.
std::shared_ptr<ScanPlan> MakeSeries(std::string name, int64_t first, int64_t step, uint64_t rows);
}  // namespace quixote::detail
