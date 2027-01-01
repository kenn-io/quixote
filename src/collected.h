// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"
#include "kernels_ext.h"
#include "quantile.h"
#include <optional>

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
// has the place of its row below the key. The bytes of KeepFirst are the fields without a size, and the place in
// kPlaceBytes. Without keys any row will do.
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
// BoundExpr::value of an Op::Collect if all that read it take each value once. So one row for each value of a group is enough, and
// DistinctInTwoSteps sees to that.
inline constexpr int64_t kEachOnce = 1;
inline bool CollectsEachOnce(const BoundExpr& expr) { return expr.op == Op::Collect && expr.value == kEachOnce; }

// The number of some pairs of y and x, their means, and the totals of the products of their distances from these.
struct PairMoments {
  uint64_t count = 0;
  double mean_y = 0, mean_x = 0, yy = 0, xx = 0, yx = 0;

  // An infinity or a NaN leaves no defined totals, in whatever order rows arrive.
  static PairMoments Of(double y, double x) {
    const double dy = y - y, dx = x - x;
    return {.count = 1, .mean_y = y, .mean_x = x, .yy = dy, .xx = dx, .yx = dy * dx};
  }
  void Merge(const PairMoments& other) {
    const double total = static_cast<double>(count + other.count);
    const double share = static_cast<double>(other.count) / total, weight = static_cast<double>(count) * share;
    const double dy = other.mean_y - mean_y, dx = other.mean_x - mean_x;
    mean_y += dy * share;
    mean_x += dx * share;
    // Weighted first, because the product of two differences can overflow where its share of the total fits.
    yy += other.yy + dy * weight * dy;
    xx += other.xx + dx * weight * dx;
    yx += other.yx + dy * weight * dx;
    count += other.count;
  }
};
// BoundExpr::value of a Corr that is null, and not NaN, unless both numbers vary.
inline constexpr int64_t kIfVaried = 1;
// Null for too few pairs, of which there is at least one. A division by zero gives NaN, as in DuckDB.
std::optional<double> Statistic(const BoundExpr& statistic, const PairMoments& moments);

// Whether a row is collected at all. Its validity has been checked.
inline bool Collects(const Vector& values, uint64_t row) {
  if (!values.packed_fields) return true;
  const auto& condition = values.packed_fields[0];
  return IsValid(condition, row) && ReadLane(condition, row) != 0;
}
void CollectValue(const Type& type, const Vector& values, uint64_t row, std::pmr::string& out);
// Count the value only after the append succeeds. Growing the storage can exceed the budget.
inline std::pmr::string& CollectedBytes(Accumulator& state, AggregateStorage& storage) {
  if (state.count) return storage.strings[state.sum];
  state.sum = storage.strings.size();
  return storage.strings.emplace_back();
}
// Makes room for so many more bytes. A string doubles like any other, but if there is no memory for a large one twice its size, it
// grows by half, or by an eighth, or only as far as it has to.
void GrowCollected(std::pmr::string& values, size_t more);
inline void MakeRoom(std::pmr::string& values, size_t more) {
  constexpr size_t kLargeString = 64 << 10;
  if (values.capacity() >= kLargeString && values.capacity() - values.size() < more) [[unlikely]] GrowCollected(values, more);
}
// The most bytes that a row adds to what an aggregate collects, if all of its values are numbers: a quantile, or a list with its
// condition and its sort keys.
std::optional<size_t> MostCollected(const Type& type);
// Collects a batch of numbers if they are already in their stored representation.
bool CollectNumbers(const Type& type, const Vector& values, uint64_t rows, Selection selection, const RowStates& to);
// Appends the state that a StoresBytes aggregate has after this row alone.
void AppendRowState(const BoundExpr& aggregate, const Vector& values, uint64_t row, std::pmr::string& out);
// Adds one row, or the bytes of another state, to the state of a StoresBytes aggregate that already
// holds something. BoundExpr::decimal has the order of KeepFirst's keys, as above.
void AddToStored(const BoundExpr& aggregate, const Vector& values, uint64_t row, std::pmr::string& state);
// The same for all rows of a batch, or of a selection, of a CoMoments aggregate.
void AddPairs(const BoundExpr& aggregate, const Vector& values, uint64_t rows, Selection selection, const RowStates& to);
void MergeStored(const BoundExpr& aggregate, std::string_view other, std::pmr::string& state);

// Whether Op::KeepNumber can take the place of Op::KeepFirst for these fields, which start with the condition.
bool KeepsNumber(std::span<const Field> fields);

struct RankedNumber {
  UInt128 rank;
  Int128 value;
  bool valid;
};
// Reads the rows of Op::KeepNumber's operand. Comparing the upper halves of two ranks is mostly enough. The rest of a
// rank and the value are read only if they are needed.
class RankedNumbers {
 public:
  // How to read: numbers of any type, or both the value and the key as 64 bits in memory, which is quicker, in rows
  // that all meet the condition. Quicker again if none is null.
  enum class Lanes { Any, Words, ValidWords };
  struct Key {
    uint64_t half;  // The upper half of the rank: the key as an unsigned number, in the same order for all types.
    bool ranked;    // Not null.
  };
  RankedNumbers(const BoundExpr& aggregate, const Vector& rows);
  bool HasKey() const { return key_ != nullptr; }
  Lanes BestLanes() const {
    if (!all_ || value_.kind != Vector::Integers || !key_ || key_->kind != Vector::Integers) return Lanes::Any;
    return value_.validity || key_->validity ? Lanes::Words : Lanes::ValidWords;
  }
  // Whether the row counts. If it does, `out` is its key.
  template <Lanes kLanes = Lanes::Any>
  bool Read(uint64_t row, Key& out) const {
    if (kLanes == Lanes::Any && !all_ && !Collects(rows_, row)) return false;
    const bool ranked = kLanes == Lanes::ValidWords || !key_ || IsValid(*key_, row);
    if (kLanes != Lanes::ValidWords && ((required_ > 0 && !IsValid(value_, row)) || (required_ > 1 && !ranked))) return false;
    out = {!key_ ? 0 : ranked ? Half(Lane<kLanes>(*key_, row)) : null_half_, ranked};
    return true;
  }
  // The lower half. Its highest bit tells a null from the key that is as far on that side, the lowest one is zero,
  // and the place has the others.
  uint64_t Low(uint64_t row, bool ranked) const {
    return key_ ? (ranked ? ranked_low_ : null_low_) + step_ * row : 0;
  }
  UInt128 Rank(uint64_t row, const Key& key) const { return UInt128{key.half} << 64 | Low(row, key.ranked); }
  bool Before(uint64_t row, const Key& key, UInt128 rank) const {
    const auto half = static_cast<uint64_t>(rank >> 64);
    return key.half < half || (key.half == half && Low(row, key.ranked) < static_cast<uint64_t>(rank));
  }
  // Whether the value of a row that counts is not null. If so, `out` is the value, and otherwise zero.
  template <Lanes kLanes = Lanes::Any>
  bool Value(uint64_t row, Int128& out) const {
    const bool valid = kLanes == Lanes::ValidWords || required_ > 0 || IsValid(value_, row);
    out = valid ? Lane<kLanes>(value_, row) : 0;
    return valid;
  }

 private:
  template <Lanes kLanes>
  static Int128 Lane(const Vector& values, uint64_t row) {
    if constexpr (kLanes == Lanes::Any) return ReadLane(values, row);
    else return LoadLane<int64_t>(values, row);
  }
  uint64_t Half(Int128 lane) const {
    if (!floating_) return static_cast<uint64_t>(Lane64(lane, type_)) ^ flip_;
    const auto bits = static_cast<uint64_t>(FloatKey(FloatValue(lane, type_)));
    return (bits >> 63 ? ~bits : bits | uint64_t{1} << 63) ^ flip_;
  }

  const Vector& rows_;
  const Vector& value_;
  const Vector* key_ = nullptr;
  Type type_;
  int64_t required_;
  bool all_;  // Whether every row meets the condition.
  bool floating_ = false;
  uint64_t flip_ = 0, null_half_ = 0;
  uint64_t ranked_low_ = 0, null_low_ = 0, step_ = 0;  // Of the first row, and from row to row.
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

// From a column or from rows in a partition. A missing number has no bytes.
template <class Get>
void CollectGroupedNumbers(const RowStates& to, size_t rows, size_t width, Get get) {
  const bool prefetch = to.storage.strings.size() >= kLargeGrouping;
  for (size_t r = 0; r < rows; ++r) {
    if (prefetch) PrefetchStored(to.states, to.stride, to.storage, {to.ids, rows}, r);
    const auto* data = get(r);
    if (!data) continue;
    auto& state = to.states[to.ids[r] * to.stride];
    auto& out = CollectedBytes(state, to.storage);
    MakeRoom(out, width);
    out.append(data, width);
    ++state.count;
  }
}

// Evaluates `expr` over the collected values in each row. The types of the value and the
// ordering keys are those of expr.fields. The caller has sized `out` for the result and
// cleared its validity. Lists go to `lists`.
void EvaluateCollected(const BoundExpr& expr, const Vector& collected, uint64_t count, Selection selection,
                       KernelScratch::Slot& out, const QueryState* query, std::span<NestedRow> lists = {});
}  // namespace quixote::detail
