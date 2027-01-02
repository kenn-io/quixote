// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <string_view>

namespace quixote {
class Session;
}
namespace quixote::detail {
class ScanPlan;
}

namespace quixote::sql {

bool IsDiagnosticsTableFunction(std::string_view folded_name) noexcept;

// Returns a ScanPlan for one of the read-only SQL diagnostics table functions
// (`quixote_memory`, `quixote_queries`, `quixote_settings`, `quixote_spill`),
// or nullptr if `folded_name` is not one of them. Snapshots are captured once
// per execution when the scan opens, never during planning.
std::shared_ptr<detail::ScanPlan> MakeDiagnosticsScan(const Session& session,
                                                      std::string_view folded_name);

}  // namespace quixote::sql
