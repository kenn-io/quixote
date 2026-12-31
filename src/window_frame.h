// SPDX-License-Identifier: MIT
#pragma once
#include "window.h"
#include <array>

namespace quixote::detail {
// Null when `frame` selects the rows of the default frame. `order` holds the
// types of the order keys.
std::shared_ptr<const BoundFrame> BindFrame(const WindowFrame& frame, std::span<const Type> order);
// Distances that are not rounded to the unit of the time, so that they can be compared and subtracted. `unit` of them are one unit of it.
struct ExactBounds {
  std::vector<std::optional<Int128>> distances;
  Int128 unit = 1;
  // The distance in units of the time, rounded up.
  Int128 Up(Int128 distance) const;
};
// For bounds that BindFrame takes and that have a fixed length.
ExactBounds ReadExactly(std::initializer_list<const FrameBound*> bounds, const Type& time);
// The weights of an exponentially weighted mean. `order` holds the types of the order keys.
std::shared_ptr<const Decay> BindDecay(const ExprNode& mean, std::span<const Type> order);
// Whether a frame is all rows up to the current one, and the function an aggregate that can add
// up a row at a time without a change in the last bits of its results.
bool RunsByRow(const BoundFrame& frame, Op function, Type input);
// Turns a first_value whose frame always begins with the first row of the partition into one with
// the default frame, and a last_value that is always the value of the current row into lag(x, 0).
void SimplifyFrame(WindowFunction& function);

// For a sum or an average in a window that does not fit `type`.
[[noreturn]] void ThrowWindowSum(const WindowFunction& function, Type type);

// Rows, peer groups and partitions are numbered through the whole sorted input.
struct RowRange {
  size_t begin = 0, end = 0;
};
struct RowReach {
  size_t before = 0, after = 0;
};
struct SortedInput {
  std::span<const Batch> batches;
  std::span<const size_t> starts;      // The first row of each batch.
  std::span<const size_t> peers;       // The first row of each peer group from `peer_base` on, then the end.
  std::span<const size_t> partitions;  // The first peer group of each partition, then the end.
  size_t peer_base = 0;
};
// What a mean over time needs besides the rows: from when to when each output row looks, and how long each row holds.
struct TimeSpans {
  struct Span { Int128 start, end; };
  const int64_t* times;  // Of the rows by their number.
  Int128 unit;           // One unit of these times. All other times and lengths here are in the same smaller parts of it.
  std::optional<Int128> valid_for;  // How long a value holds at most.
  std::span<const RowRange> ranges;  // With the row that was valid at the start.
  std::span<const Span> spans;
};
class FramedFunctions;

// Evaluates the functions of a window that need more than a running aggregate:
// those with a frame of their own, value functions, and distinct and variance
// aggregates. A frame's ends move forward through a partition, apart from a short
// step back where calendar months clamp to the end of a shorter one, so every
// function follows them with a constant number of steps per row on average.
class WindowFrames {
 public:
  WindowFrames(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
               const Schema& input, const WindowPlan& window, unsigned block_bits);
  WindowFrames(WindowFrames&&) noexcept;
  ~WindowFrames();
  static bool Handles(const WindowFunction& function);
  // How many rows before and after a range of rows a function needs to evaluate the range by
  // itself, in a window without partitions. Null if a frame reaches more than `limit` rows to a
  // side, or if the function depends on the partition as a whole.
  static std::optional<RowReach> Reach(const WindowFunction& function, Type input, size_t limit);
  // The row to start from for results from `first` on that are the same to the last bit as if
  // every row before had been evaluated too. That matters for floating-point folds alone.
  static size_t StartFor(const WindowFunction& function, Type input, size_t first);
  // Adds the state that each context keeps, apart from what grows with a partition.
  static void AddWorking(WorkingBound& bound, const WindowPlan& window);
  // The most that a function keeps for each row of the partition at hand, besides its results.
  static size_t BytesPerRow(const WindowFunction& function);
  // The results of one function for `count` rows from `first` on. Their partitions must be complete.
  Column Evaluate(size_t function, Type output, const SortedInput& input, size_t first, size_t count,
                  const QueryState& query);

 private:
  std::unique_ptr<FramedFunctions> functions_;
};
// Evaluates aggregates and value functions over ranges of rows that the caller finds, one for each output
// row. They cost least if both ends mostly move forward, but may also step back or jump. Stretches of the
// same rows cost less side by side.
class RangeFunctions {
 public:
  // Output rows whose ranges all lie within `rows`. Two of them with other rows must not start at the same row.
  struct Stretch {
    size_t first, count;
    RowRange rows;
  };
  RangeFunctions(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const Schema& input,
                 std::span<const WindowFunction> functions, unsigned block_bits);
  RangeFunctions(RangeFunctions&&) noexcept;
  ~RangeFunctions();
  // `starts` has the first row of each batch. Every output row belongs to one stretch. These can be in any order.
  Column Evaluate(size_t function, Type output, std::span<const Batch> batches, std::span<const size_t> starts,
                  std::span<const Stretch> stretches, std::span<const RowRange> ranges, const QueryState& query, const TimeSpans* spans = nullptr);

 private:
  struct State;
  std::unique_ptr<State> state_;
};
}  // namespace quixote::detail
