// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "scan.h"

namespace quixote::detail::vortex {
// Ordered scan of local Vortex files. Each file is split into row-range granules
// that contexts claim in order; Quixote evaluates every predicate.
std::shared_ptr<ScanPlan> MakeVortexScan(std::vector<std::string> paths,
    std::optional<std::vector<std::string>> columns, uint64_t granule_rows = 65536);
}  // namespace quixote::detail::vortex
