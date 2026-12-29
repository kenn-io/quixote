// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <functional>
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
// per node it visits. The pass fails with `ErrorCode::ResourceLimit` once the units run out. The first walk
// over a shared tree allocates nothing. But the planner binds each level for its type before the next one, so
// some memory is taken until then, about 275 MB for each 2^20 units.
//
// That is why the limit is not simply higher. A large plain statement must not fail, so the limit grows with what
// makes honest work:
// - The text, and that of a view each time it is used. Long lists such as `(a, b) IN ((1,1),(1,1))` take up to
//   about 2.7 units for each byte.
// - The expressions of an operator, because the columns of a wide table are not in the text. Nobody can collect these
//   units: a tree that doubles with each level is one expression, many expressions need as many bytes or columns, and
//   what an operator leaves is gone when it ends.
// A test lowers `max_plan_work` on the planning thread to reach the limit with a tiny input.
inline constexpr std::size_t kMaxPlanWork = std::size_t{1} << 20;
inline constexpr std::size_t kPlanWorkPerByte = 4;
inline constexpr std::size_t kPlanWorkPerExpression = 16;
inline thread_local std::size_t max_plan_work = kMaxPlanWork;

struct PlanWork {
  std::size_t remaining;
  // Asked about every 1024 units so that long planning still answers a cancel. Empty for a standalone
  // bind through the C++ API, which has no statement to cancel.
  std::function<void()> check_cancel;
  std::size_t since_check = 0;
  std::size_t free = 0;  // see PlanWorkAllowance
  // Of the error when nothing remains.
  const char* message =
      "the statement is too complex to plan: its expressions repeat their parts more often than its length "
      "allows. Write fewer nested expressions (for example IN lists of tuples inside each other), or store "
      "an inner result in a temporary table";
  void AllowText(std::size_t bytes) {
    if (remaining) remaining += kPlanWorkPerByte * bytes;
  }
};

inline std::size_t PlanWorkFor(std::size_t text_size) { return max_plan_work + kPlanWorkPerByte * text_size; }

// The budget of the planning pass on this thread, or null when none is installed (then a charge does
// nothing, so building a single expression through the C++ API without planning is free).
inline thread_local PlanWork* current_plan_work = nullptr;

// While an operator binds its expressions, some work for each of them does not count. An exhausted budget gets nothing.
class PlanWorkAllowance {
 public:
  explicit PlanWorkAllowance(std::size_t expressions) noexcept : work_(current_plan_work) {
    if (work_ && work_->remaining) work_->free = kPlanWorkPerExpression * expressions;
  }
  ~PlanWorkAllowance() {
    if (work_) work_->free = 0;
  }
  PlanWorkAllowance(const PlanWorkAllowance&) = delete;
  PlanWorkAllowance& operator=(const PlanWorkAllowance&) = delete;

 private:
  PlanWork* const work_;
};

// Spends `n` units of the current budget, if one is installed. Throws once it is spent, and asks the
// budget's `check_cancel` now and then so a long pass still reacts to a cancel. Exhaustion is sticky:
// `remaining` stays at zero, so a throw that a constant-folding fallback swallows is raised again by the
// next charge until one escapes to the caller.
inline void ChargePlanWork(std::size_t n = 1) {
  PlanWork* work = current_plan_work;
  if (!work) return;
  if (n <= work->free) {
    work->free -= n;
  } else {
    const std::size_t over = n - std::exchange(work->free, 0);
    if (over > work->remaining) {
      work->remaining = 0;
      throw EngineError(ErrorCode::ResourceLimit, work->message);
    }
    work->remaining -= over;
  }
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
