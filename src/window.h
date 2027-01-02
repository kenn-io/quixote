// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>

#include "pipeline.h"

namespace quixote::detail {
struct FrameEdge {
  enum Kind : uint8_t { Unbounded, CurrentRow, Offset } kind = Unbounded;
  // For an offset, positive after the current row in sort order. A distance counts rows,
  // peer groups or units of an exact order key, `real` applies to a floating-point key,
  // and a date or timestamp key that moves by calendar months has `months` alone. Decimal
  // keys can lie further apart than 128 bits hold, so `beyond` is the rest of such a distance.
  Int128 distance = 0, beyond = 0;
  double real = 0;
  int64_t months = 0;
};
struct BoundFrame {
  WindowFrame::Unit unit = WindowFrame::Unit::Range;
  FrameEdge start, end{FrameEdge::CurrentRow};
  WindowFrame::Exclude exclude = WindowFrame::Exclude::None;
};
// How fast the weight of earlier rows falls.
struct Decay {
  double alpha = 0;
  bool adjust = true;
  // If set, weights halve with this distance of the order key and not with the number of rows.
  std::optional<double> half_life;
};
struct WindowFunction {
  Op op;
  // The input, and what an arg_min or arg_max compares, or the x of a statistic of two numbers.
  size_t column = 0, by = 0;
  uint64_t offset = 0;
  std::shared_ptr<const BoundExpr> fallback, aggregate;
  // Null for the default frame, from the start of the partition through the current row's peers.
  std::shared_ptr<const BoundFrame> frame;
  // Without a frame: it ends at the current row, not at its last peer.
  bool by_row = false;
  bool ignore_nulls = false;
  std::shared_ptr<const Decay> decay{};
  Place place{};
};
// Whether the function reads the column `by`. As a window function, FirstKept is arg_min or arg_max.
bool HasSecondColumn(Op op);
struct WindowPlan {
  std::vector<BoundPlan::OrderKey> keys;
  size_t partition_keys;
  std::vector<WindowFunction> functions;
  // Optional input column indices for pass-through output columns when pruning
  // leaves partition/order/function-only columns interleaved before them.
  std::vector<size_t> pass_through;
};
// What all rows of a window add up to, for its functions that ask about all rows or about those that
// follow. The sort before the window has seen every row when it gives the first one. So it adds
// them up, and contexts can evaluate ranges of rows with these functions too.
class WindowTotals {
 public:
  // Null if no function of the window needs them, or if one thread evaluates it with all its rows.
  static std::shared_ptr<WindowTotals> For(const Schema& input, std::shared_ptr<const BoundPlan> plan);
  virtual ~WindowTotals() = default;
  virtual void Add(const Batch& batch) = 0;
  // Set when the pipelines are made: a stage before the window adds up its rows.
  bool expected = false;
};
// A frame keeps partial results for this many rows at a time, as a power of two.
// Tests lower it on the thread that starts a query.
inline thread_local unsigned window_frame_block_bits = 12;
// Tests count here how many rows a function has looked at before it computed a frame.
inline std::atomic<uint64_t>* window_rows_prepared = nullptr;
// Counts the rows that functions add to a frame, take away from it, or go through again.
inline std::atomic<uint64_t>* window_rows_moved = nullptr;
// Whether contexts can evaluate ranges of such a window without partitions at the same time, if none
// of the columns that pass through it is nested.
// With `totals` it takes for granted that a sort before the window adds up all rows, if there are keys to sort by.
bool RunsOnRanges(const Schema& input, const WindowPlan& window, bool totals);
// Whether a function gives the same results to the last bit for any order of the rows, if its frame
// is the whole partition.
bool IgnoresOrder(const Schema& input, const WindowFunction& function);
// Whether the sort before a window without partitions can find what the function gives for all rows.
bool IsTotalOfSort(const Schema& input, WindowFunction function);
Invocation MakeWindowPipeline(std::shared_ptr<Input>, std::shared_ptr<const BoundPlan>,
                              std::shared_ptr<OutputState>, size_t contexts = 1);
}  // namespace quixote::detail
