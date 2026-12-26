// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "quixote/runtime.h"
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
// RegisterVortex with a declared primary key, in one step. A wrong key changes nothing.
void RegisterVortexWithKey(Session&, std::string name, const std::vector<std::string>& paths,
                           const std::vector<std::string>& primary_key);
}  // namespace quixote::detail::vortex
