// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"
#include "kernels_ext.h"

namespace quixote::detail {
// Bits of ExprNode::value and BoundExpr::value for the two quantile operators. The
// fraction is ExprNode::decimal with ExprNode::length decimal places, which keeps
// positions exact: 0.55 of 100 values is the 55th, though 0.55 * 100 > 55 in Float64.
struct QuantileFlags {
  static constexpr int64_t kDescending = 1;  // Count from the largest value.
  static constexpr int64_t kDistinct = 2;    // Take each value once.
  static constexpr int64_t kMedian = 4;      // Take the lower middle value of a type that has no midpoint.
  static constexpr int64_t kWhole = 8;       // The decimals are whole numbers, and a point between two is Float64 as for integers.
};
// The shortest decimal that names a number from 0 to 1: 0.1 means a tenth.
struct ExactFraction {
  explicit ExactFraction(double fraction);
  Int128 numerator;
  int scale;
};
inline bool IsQuantile(Op op) { return op == Op::QuantileCont || op == Op::QuantileDisc; }

// The type of a point between two values, or null if the type has none. The flags are those of the quantile.
std::optional<Type> InterpolatedType(const Type& input, int64_t flags);

// Calls visit with a value of the C++ type that a collected number of this type is stored as.
template <class Visit>
auto VisitCollectedType(const Type& type, Visit visit) {
  switch (type.id()) {
    case TypeId::Float64: return visit(double{});
    case TypeId::Float32: return visit(float{});
    case TypeId::Decimal128: return type.precision() > 18 ? visit(Int128{}) : visit(int64_t{});
    case TypeId::Boolean:
    case TypeId::UInt8: return visit(uint8_t{});
    case TypeId::UInt16: return visit(uint16_t{});
    case TypeId::UInt32: return visit(uint32_t{});
    case TypeId::UInt64: return visit(uint64_t{});
    case TypeId::Int8: return visit(int8_t{});
    case TypeId::Int16: return visit(int16_t{});
    case TypeId::Int32:
    case TypeId::Date32:
    case TypeId::kTime32: return visit(int32_t{});
    case TypeId::Int64:
    case TypeId::kDate64:
    case TypeId::kTime64:
    case TypeId::kDuration:
    case TypeId::Timestamp: return visit(int64_t{});
    default: throw EngineError(ErrorCode::Type, "unsupported column type");
  }
}
template <class T>
Int128 CollectedLane(T value) {
  if constexpr (std::is_same_v<T, double>) return std::bit_cast<int64_t>(value);
  else if constexpr (std::is_same_v<T, float>) return std::bit_cast<int32_t>(value);
  else return value;
}
// Lets a long loop stop when its query, if any, is cancelled. Call it once per step.
class CancelCheck {
 public:
  explicit CancelCheck(const QueryState* query) : query_(query) {}
  void operator()() {
    if (++steps_ % 4096 == 0) Now();
  }
  void Now() const;  // Once per block instead of calling operator() for each row.
 private:
  const QueryState* query_;
  uint32_t steps_ = 0;
};

inline constexpr size_t kQuantileSample = 4096;

// Evaluates a quantile of the collected values in each row. fields[0] has their type.
// The caller has sized `out` for the result and cleared its validity. Tests use a
// smaller sample to exercise selection on a small group.
void EvaluateQuantile(const BoundExpr& quantile, const Vector& collected, uint64_t count, Selection selection,
                      KernelScratch::Slot& out, const QueryState* query, size_t sample_rows = kQuantileSample);

// Append the adjacent quantiles that can read one copy of each group. Returns
// zero to let the ordinary expression evaluator handle a single reader.
size_t ProjectQuantiles(const std::shared_ptr<QueryBudget>& budget, const BoundPlan& plan, size_t first,
                        const Vector& collected, uint64_t count, Selection selection, std::pmr::vector<Column>& columns,
                        const QueryState* query);

// The place of a quantile among `count` sorted values: `lower`, or that part of the
// way to `upper`. A discrete quantile has the same place for both.
struct QuantilePosition {
  uint64_t lower, upper;
  Int128 part, whole;
};
QuantilePosition LocateQuantile(const BoundExpr& quantile, uint64_t count);
// The value of a continuous quantile, as a lane of its type, from the ones at both places, which are of the type `input`.
Int128 Interpolate(const BoundExpr& quantile, const Type& input, const QuantilePosition& position, Int128 lower, Int128 upper);
}  // namespace quixote::detail
