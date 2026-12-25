// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstdint>
#include <span>
#include "expression.h"
#include "kernels.h"

namespace quixote::detail {
// Neighboring rows with the same keys are a run. If runs are long, a grouping hashes and looks up only their first
// rows. This decides when to look for them: after a batch without long runs, the next ones go without a look, more of
// them each time. So input without runs pays for little, and a file that is clustered in part changes its way later.
class RunGauge {
 public:
  // At most so many batches go without a look.
  explicit RunGauge(uint32_t most) : most_(most) {}
  bool Look() {
    if (!wait_) return true;
    --wait_;
    return false;
  }
  // Whether so many rows have runs that are long enough on average. Of a batch that is searched step by step, only the
  // last step can be a hit. Else a first step with long runs would end the wait that later ones without any call for.
  static bool Long(size_t rows, size_t runs) { return runs * kLeast <= rows; }
  void Hit() { wait_ = backoff_ = 0; }
  void Miss() { wait_ = backoff_ = std::clamp<uint32_t>(2 * backoff_, 1, most_); }

 private:
  static constexpr size_t kLeast = 3;  // Rows of a run, on average.
  uint32_t most_, wait_ = 0, backoff_ = 0;
};

// Marks each of the grouped rows whose keys can differ from those of the row before. A mark too many only makes a run
// shorter: zero and minus zero, or two NULLs with other bits below them.
//
// This computes keys, so it can fail. A search for runs must not fail a query, or change which of two errors one
// reports. So its caller catches any error but a cancel, and goes on without runs.
void MarkKeyChanges(KernelScratch&, std::span<const std::shared_ptr<const BoundExpr>> keys, std::span<const Column> input,
                    uint64_t begin, uint64_t count, Selection, std::span<uint8_t> changed);
}  // namespace quixote::detail
