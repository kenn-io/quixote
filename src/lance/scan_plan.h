// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
#include <string>
#include <vector>

#include "scan.h"

namespace quixote::detail::lance {
// How the scan divides its work. Tests make the parts small.
struct ScanSizes {
  uint64_t cache_bytes = 64U << 20;  // For the metadata of pages and for dictionaries, for each open table.
  uint64_t claim_bytes = 4U << 20;   // What a context takes at once, by the size of its columns in memory.
  uint64_t batch_bytes = 1U << 20;
  uint64_t min_rows = 1024, max_rows = 128U << 10;  // Of a claim.
  uint64_t sample_rows = 4096;  // How many rows have to be tested before the share that passed counts.
};
std::shared_ptr<ScanPlan> MakeLanceScan(const std::string& path, const std::optional<std::vector<std::string>>& columns,
                                        std::optional<uint64_t> version, const ScanSizes& sizes = {});
void RegisterLanceWithKey(Session& session, std::string name, const std::string& path, const std::vector<std::string>& primary_key);
}  // namespace quixote::detail::lance
