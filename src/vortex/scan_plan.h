// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "scan.h"

namespace quixote::detail::vortex {
// Whether Vortex evaluates a scan's predicates. Adaptive pushes them while most
// rows fail; Always and Never let tests compare both paths.
enum class Pushdown { Adaptive, Always, Never };

// Ordered scan of local Vortex files. Each file is split into row-range granules
// that contexts claim in order. When every predicate has an exact Vortex form,
// Vortex can evaluate them on its encoded data and return only passing rows;
// otherwise Quixote evaluates every predicate.
std::shared_ptr<ScanPlan> MakeVortexScan(std::vector<std::string> paths,
    std::optional<std::vector<std::string>> columns, uint64_t granule_rows = 65536,
    Pushdown pushdown = Pushdown::Adaptive);
}  // namespace quixote::detail::vortex
