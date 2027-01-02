// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"
#include "expression.h"
#include "simd_filter.h"
#include <array>
#include <atomic>

namespace quixote::detail {
// A bounded prefix of simple predicates can be evaluated directly on scan storage.
// Unsupported expressions continue through the normal expression evaluator.
struct FilterRanges {
  std::array<RangeColumn, 4> columns{};
  size_t size = 0;
  size_t predicates = 0;
  std::span<const RangeColumn> view() const { return {columns.data(), size}; }
};
std::optional<IntegerRange> BindIntegerRange(const BoundExpr&, std::span<const Column>, uint64_t begin);

// A small, non-throwing predicate. Bind the whole tree before consuming any
// rows, so a checked operand always sees its original input on fallback.
class PredicateMask {
 public:
  // `count` rows will be asked for. Whether it pays to look a text up in a dictionary depends on that.
  bool Bind(const BoundExpr&, std::span<const Column>, uint64_t begin, uint64_t count);
  // The rows of up to 64 for which it is true. Only those in `open` are asked for: it can leave out what others need.
  uint64_t Mask(size_t row, unsigned count, uint64_t open = UINT64_MAX) const noexcept;

 private:
  struct Leaf {
    IntegerRange range;
    const Column* other;
    std::span<const Int128> members;
    // With Equal, those that a row may have. With Less or LessEqual one that a row is before, or the same.
    std::span<const std::string> texts;
    Op op;
    bool invert;
    // Dictionary text-comparison cache: 0 = no match, 1 = single matching `dict_code`, 2 = fallback/flat.
    uint8_t dict_match = 2;
    uint32_t dict_code = 0;

    uint64_t Mask(uint64_t begin, size_t row, unsigned count, uint64_t open) const noexcept;
    uint64_t Texts(uint64_t first, unsigned count, uint64_t open) const noexcept;
  };
  // Postfix order lets evaluation combine words without revisiting the expression.
  static constexpr size_t kMaxLeaves = 8;
  enum class Step { Leaf, And, Or };
  std::array<Leaf, kMaxLeaves> leaves_;
  std::array<Step, 2 * kMaxLeaves - 1> steps_;
  size_t size_;
  uint64_t begin_;
};
// How often a text was looked up in a dictionary, so that the rows are compared by the number of its entry. For tests.
std::atomic<uint64_t>& TextsLookedUp();
FilterRanges BindRanges(const BoundPlan&, std::span<const Column>, uint64_t begin);
}
