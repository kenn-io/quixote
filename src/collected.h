// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"
#include "kernels_ext.h"
#include "quantile.h"

namespace quixote::detail {
// Some aggregates need every value of a group at once. Op::Collect keeps them as the
// bytes of one binary value, which the grouping merges and spills as it does a string,
// and an operator over the finished groups reads them back.
//
// Op::KeepFirst keeps one row instead, the first in the order of its keys, and Op::CoMoments
// keeps running totals. Their states are bytes too, so they take the same way.
//
// A quantile collects bare numbers at the width of their type, or strings after their
// 32-bit length, without the nulls. string_agg and list collect a struct of a condition,
// the value and the ordering keys. Each row that meets the condition is a 32-bit size and
// the fields, each a validity byte and, unless null, the number or the sized bytes.
inline bool IsPairStatistic(Op op) {
  return op == Op::Corr || op == Op::CovarPop || op == Op::CovarSamp || op == Op::RegrSlope;
}
inline bool ReadsCollected(Op op) {
  return IsQuantile(op) || op == Op::StringAgg || op == Op::ListAgg || op == Op::FirstKept || IsPairStatistic(op);
}
// The aggregate whose bytes an operator reads.
inline Op StoredAggregate(Op op) {
  return op == Op::FirstKept ? Op::KeepFirst : IsPairStatistic(op) ? Op::CoMoments : Op::Collect;
}
inline bool StoresBytes(Op op) { return op == Op::Collect || op == Op::KeepFirst || op == Op::CoMoments; }

// For string_agg and list, BoundExpr::value is whether to take each value once, text is the
// separator, and decimal has two bits for each ordering key: descending, then nulls first.
inline bool OrdersCollected(Op op) { return op == Op::StringAgg || op == Op::ListAgg || op == Op::FirstKept; }

// Whether a row is collected at all. Its validity has been checked.
inline bool Collects(const Vector& values, uint64_t row) {
  if (!values.packed_fields) return true;
  const auto& condition = values.packed_fields[0];
  return (!condition.validity || bits::GetBit(condition.validity, condition.offset + row)) &&
         ReadLane(condition, row) != 0;
}
void CollectValue(const Type& type, const Vector& values, uint64_t row, std::pmr::string& out);
// Adds one row, or the bytes of another state, to the state of a StoresBytes aggregate that already
// holds something. BoundExpr::decimal has the order of KeepFirst's keys, as above.
void AddToStored(const BoundExpr& aggregate, const Vector& values, uint64_t row, std::pmr::string& state);
void MergeStored(const BoundExpr& aggregate, std::string_view other, std::pmr::string& state);

// Evaluates `expr` over the collected values in each row. The types of the value and the
// ordering keys are those of expr.fields. The caller has sized `out` for the result and
// cleared its validity. Lists go to `lists`.
void EvaluateCollected(const BoundExpr& expr, const Vector& collected, uint64_t count, Selection selection,
                       KernelScratch::Slot& out, const QueryState* query, std::span<NestedRow> lists = {});
}  // namespace quixote::detail
