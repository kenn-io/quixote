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
  size_t column = 0;
  uint64_t offset = 0;
  std::shared_ptr<const BoundExpr> fallback, aggregate;
  // Null for the default frame, from the start of the partition through the current row's peers.
  std::shared_ptr<const BoundFrame> frame;
  // Without a frame: it ends at the current row, not at its last peer.
  bool by_row = false;
  bool ignore_nulls = false;
  std::shared_ptr<const Decay> decay{};
};
struct WindowPlan {
  std::vector<BoundPlan::OrderKey> keys;
  size_t partition_keys;
  std::vector<WindowFunction> functions;
  // Optional input column indices for pass-through output columns when pruning
  // leaves partition/order/function-only columns interleaved before them.
  std::vector<size_t> pass_through;
};
// A frame keeps partial results for this many rows at a time, as a power of two.
// Tests lower it on the thread that starts a query.
inline thread_local unsigned window_frame_block_bits = 12;
// Tests count here how many rows a function has looked at before it computed a frame.
inline std::atomic<uint64_t>* window_rows_prepared = nullptr;
// Whether contexts can evaluate ranges of such a window without partitions at the same time, if none
// of the columns that pass through it is nested.
bool RunsOnRanges(const Schema& input, const WindowPlan& window);
// Whether a function gives the same results to the last bit for any order of the rows, if its frame
// is the whole partition.
bool IgnoresOrder(const Schema& input, const WindowFunction& function);
Invocation MakeWindowPipeline(std::shared_ptr<Input>, std::shared_ptr<const BoundPlan>,
                              std::shared_ptr<OutputState>, size_t contexts = 1);
}  // namespace quixote::detail
