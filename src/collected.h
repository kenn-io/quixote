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
// Op::KeepNumber is Op::KeepFirst for a number with at most one key of up to 64 bits, and needs no
// bytes. Its state is in the DecimalSum of the group: `low` is the value and `high` the rank of its
// row, a number that is smaller for a row that comes first. Accumulator::sum is whether the value is
// valid. BoundExpr::value is how many of the value and the key a row must have to count.
//
// Among rows with equal keys both keep the one that stands first in the input, or last with kLatestPlace. A rank
// has the place of its row below the key, and the bytes of KeepFirst end with it. Without keys any row will do.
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
  return IsValid(condition, row) && ReadLane(condition, row) != 0;
}
void CollectValue(const Type& type, const Vector& values, uint64_t row, std::pmr::string& out);
// Appends the state that a StoresBytes aggregate has after this row alone.
void AppendRowState(const BoundExpr& aggregate, const Vector& values, uint64_t row, std::pmr::string& out);
// Adds one row, or the bytes of another state, to the state of a StoresBytes aggregate that already
// holds something. BoundExpr::decimal has the order of KeepFirst's keys, as above.
void AddToStored(const BoundExpr& aggregate, const Vector& values, uint64_t row, std::pmr::string& state);
void MergeStored(const BoundExpr& aggregate, std::string_view other, std::pmr::string& state);

// Whether Op::KeepNumber can take the place of Op::KeepFirst for these fields, which start with the condition.
bool KeepsNumber(std::span<const Field> fields);

struct RankedNumber {
  UInt128 rank;
  Int128 value;
  bool valid;
};
// Reads the rows of Op::KeepNumber's operand.
class RankedNumbers {
 public:
  RankedNumbers(const BoundExpr& aggregate, const Vector& rows);
  // Whether each row meets the condition and both numbers have 64 bits in memory, which are quicker to read.
  bool Direct() const {
    const auto& condition = rows_.packed_fields[0];
    return condition.kind == Vector::Scalar && !condition.validity && condition.scalar &&
           value_.kind == Vector::Integers && key_ && key_->kind == Vector::Integers;
  }
  // Whether the row counts. If it does, `out` is its number. The lowest bit of a rank is always zero.
  template <bool kDirect = false>
  bool Read(uint64_t row, RankedNumber& out) const {
    const auto lane = [&](const Vector& v) -> Int128 {
      if constexpr (kDirect) return LoadLane<int64_t>(v, row);
      else return ReadLane(v, row);
    };
    if (!kDirect && !Collects(rows_, row)) return false;
    const bool valid = IsValid(value_, row), ranked = !key_ || IsValid(*key_, row);
    if ((required_ > 0 && !valid) || (required_ > 1 && !ranked)) return false;
    const auto rank = !key_ ? 0 : (ranked ? Rank(lane(*key_)) : null_rank_) | ((place_ + 2 * row) ^ latest_);
    out = {rank, valid ? lane(value_) : 0, valid};
    return true;
  }

 private:
  // The upper half of a rank is the key as an unsigned number, in the same order for all types. The highest bit
  // of the lower half tells a null from the key that is as far on that side, and the place has the others.
  UInt128 Rank(Int128 lane) const {
    if (!floating_) return base_ | UInt128{static_cast<uint64_t>(Lane64(lane, type_)) ^ flip_} << 64;
    const auto bits = static_cast<uint64_t>(FloatKey(FloatValue(lane, type_)));
    return base_ | UInt128{(bits >> 63 ? ~bits : bits | uint64_t{1} << 63) ^ flip_} << 64;
  }

  const Vector& rows_;
  const Vector& value_;
  const Vector* key_ = nullptr;
  Type type_;
  int64_t required_;
  bool floating_ = false;
  uint64_t flip_ = 0, place_ = 0, latest_ = 0;
  UInt128 base_ = 0, null_rank_ = 0;
};
inline void KeepNumber(Accumulator& state, DecimalSum& kept, const RankedNumber& next, uint64_t count = 1) {
  if (!state.count || next.rank < kept.high) {
    state.sum = next.valid;
    kept = {static_cast<UInt128>(next.value), next.rank};
  }
  state.count += count;
}

// Adds many rows to the state of Op::KeepNumber. The states of a group lie `stride` apart, and its numbers
// `kept.second`. Without groups all rows belong to the first one.
void KeepNumbers(const BoundExpr& aggregate, const Vector& values, size_t rows, Selection selection,
                 std::span<const uint32_t> groups, Accumulator* states, size_t stride, std::pair<DecimalSum*, size_t> kept);

// The bytes that a group stores are three loads away. Call this at each row before the row is
// added: it starts each of the loads for a later row. `state` is that of one aggregate, for group
// zero, and `stride` the distance to that of the next group.
inline void PrefetchStored(const Accumulator* state, size_t stride, const AggregateStorage& storage,
                           std::span<const uint32_t> groups, size_t row) {
  const auto ahead = [&](size_t rows) { return state + groups[std::min(row + rows, groups.size() - 1)] * stride; };
  __builtin_prefetch(ahead(24), 1, 1);
  if (const auto* a = ahead(16); a->count) __builtin_prefetch(&storage.strings[a->sum], 1, 1);
  if (const auto* a = ahead(8); a->count) __builtin_prefetch(storage.strings[a->sum].data(), 1, 1);
}

// Evaluates `expr` over the collected values in each row. The types of the value and the
// ordering keys are those of expr.fields. The caller has sized `out` for the result and
// cleared its validity. Lists go to `lists`.
void EvaluateCollected(const BoundExpr& expr, const Vector& collected, uint64_t count, Selection selection,
                       KernelScratch::Slot& out, const QueryState* query, std::span<NestedRow> lists = {});
}  // namespace quixote::detail
