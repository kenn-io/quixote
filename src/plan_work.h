// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <functional>
#include <limits>
#include <string>
#include <utility>

#include "quixote/error.h"

namespace quixote::detail {

// Planning one statement must do a bounded amount of work. An expression tree can share a subexpression
// in several places -- a tuple `IN` whose probe is one side of a comparison with every item, a simple
// `CASE` whose subject is compared to every arm -- and nesting such forms gives a tree whose size is
// exponential in its depth even though its text is tiny. Binding, and the several walks the planner makes
// around it, visit every occurrence. Without a limit a statement well under a kilobyte can make the
// planner build gigabytes of nodes, in memory that no query's budget charges and that does not react to
// `Session::Cancel()`.
//
// A planning pass installs a `PlanWork`, and every recursive walk over an expression charges it one unit
// per node it visits. The pass fails with `ErrorCode::ResourceLimit` once the units run out, long before
// the exponential walk can allocate, because the first (non-allocating) walk over the shared tree already
// crosses the limit. The budget is at least `max_plan_work` and scales linearly with the statement's text
// length so large linear statements (such as a big `INSERT ... VALUES`) still plan while small multiplying
// statements are refused. Tests lower `max_plan_work` and `plan_work_per_byte` on the planning thread to
// reach the limit with a tiny input.
inline constexpr std::size_t kMaxPlanWork = std::size_t{1} << 20;
inline constexpr std::size_t kPlanWorkPerByte = 8;
inline thread_local std::size_t max_plan_work = kMaxPlanWork;
inline thread_local std::size_t plan_work_per_byte = kPlanWorkPerByte;

inline std::size_t PlanWorkBudget(std::size_t source_bytes) noexcept {
  const std::size_t floor = max_plan_work;
  const std::size_t rate = plan_work_per_byte;
  if (rate == 0 || source_bytes == 0) return floor;
  const std::size_t scaled = source_bytes <= std::numeric_limits<std::size_t>::max() / rate
                                 ? source_bytes * rate
                                 : std::numeric_limits<std::size_t>::max();
  return scaled > floor ? scaled : floor;
}

struct PlanWork {
  std::size_t limit;
  std::size_t remaining;
  // Asked about every 1024 units so that long planning still answers a cancel. Empty for a standalone
  // bind through the C++ API, which has no statement to cancel.
  std::function<void()> check_cancel;
  std::size_t since_check = 0;

  explicit PlanWork(std::size_t budget, std::function<void()> cancel = {}) noexcept
      : limit(budget), remaining(budget), check_cancel(std::move(cancel)) {}
};

// The budget of the planning pass on this thread, or null when none is installed (then a charge does
// nothing, so building a single expression through the C++ API without planning is free).
inline thread_local PlanWork* current_plan_work = nullptr;

// Spends `n` units of the current budget, if one is installed. Throws once it is spent, and asks the
// budget's `check_cancel` now and then so a long pass still reacts to a cancel. Exhaustion is sticky:
// `remaining` stays at zero, so a throw that a constant-folding fallback swallows is raised again by the
// next charge until one escapes to the caller.
inline void ChargePlanWork(std::size_t n = 1) {
  PlanWork* work = current_plan_work;
  if (!work) return;
  if (n > work->remaining) {
    work->remaining = 0;
    throw EngineError(ErrorCode::ResourceLimit,
                      "the statement is too complex to plan: binding its expressions would visit more than " +
                          std::to_string(work->limit) +
                          " nodes. Write fewer or simpler expressions (for example fewer nested IN lists or CASE "
                          "arms), or store an inner result in a temporary table");
  }
  work->remaining -= n;
  if ((work->since_check += n) >= 1024) {
    work->since_check = 0;
    if (work->check_cancel) work->check_cancel();
  }
}

// Installs `work` as the current budget while in scope, restoring the previous one after, so a nested
// pass (for type inference, say) does not disturb the budget of the pass around it.
struct PlanWorkScope {
  PlanWork* previous;
  explicit PlanWorkScope(PlanWork& work) noexcept : previous(current_plan_work) { current_plan_work = &work; }
  ~PlanWorkScope() noexcept { current_plan_work = previous; }
  PlanWorkScope(const PlanWorkScope&) = delete;
  PlanWorkScope& operator=(const PlanWorkScope&) = delete;
};

}  // namespace quixote::detail
