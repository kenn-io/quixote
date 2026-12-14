// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "scan.h"

namespace quixote::detail::vortex {
// Adaptive pushes exact terms while most rows fail. Always requires the
// entire filter to run in Vortex. With Never, Quixote evaluates it all.
enum class Pushdown { Adaptive, Always, Never };

// Ordered scan of local Vortex files. Each file is split into row-range granules
// that contexts claim in order. Quixote evaluates any residual predicates on
// the rows Vortex returns.
std::shared_ptr<ScanPlan> MakeVortexScan(std::vector<std::string> paths,
    std::optional<std::vector<std::string>> columns, uint64_t granule_rows = 65536,
    Pushdown pushdown = Pushdown::Adaptive);
}  // namespace quixote::detail::vortex
