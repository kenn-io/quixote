// SPDX-License-Identifier: MIT
#pragma once

#include "held_charge.h"
#include "scan.h"
#include "vortex/source.h"

namespace quixote::detail::vortex {
// Split the ordinary or pushed projection into disjoint sets of slots.
// The scan still sees the original layout after the second read.
struct DeferredPayload {
  bool pushed = false;
  std::vector<std::string> early_names, late_names;
  std::vector<size_t> early, late;
  BoundPlan search, remaining;

  bool SplitSearch(const BoundPlan& residual, std::span<const size_t> filter_positions);
  void Split(std::span<const std::string> names);
  size_t width() const { return early.size() + late.size(); }
};

// Each nonempty first-pass batch contributes one run of gathered keys. The
// ordered take can split or coalesce runs, so intersect them by survivor rank.
struct DeferredRows {
  explicit DeferredRows(std::pmr::memory_resource* resource)
      : positions(resource), ends(resource), columns(resource) {}

  std::pmr::vector<uint64_t> positions, ends;
  std::pmr::vector<Column> columns;
  size_t run = 0;

  uint64_t size() const { return ends.empty() ? 0 : ends.back(); }
  uint64_t Slice(const DeferredPayload&, uint64_t delivered, std::span<const Column> payload,
                 uint64_t offset, uint64_t rows, std::span<Column> slice);
};

bool PredicatePositions(QueryState&, const std::shared_ptr<BudgetState>&, const SessionHandle&,
                        const FileSource&, const vx_expression*, uint64_t begin, uint64_t end,
                        std::pmr::vector<uint64_t>& positions);
}  // namespace quixote::detail::vortex
