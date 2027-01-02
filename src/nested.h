// SPDX-License-Identifier: MIT
#pragma once
#include "kernels_ext.h"
#include <functional>

namespace quixote::detail {
class StopCheck;
// Row ordinals here are logical, relative to the column's own offset.
struct NestedRow {
  const Column* column = nullptr;
  uint64_t row = 0;
  const Vector* packed_fields = nullptr;
  std::string_view encoded;
  const BoundExpr* map_projection = nullptr;
  // Of a list whose elements are packed_fields[0], from `row` on, or if they are `across`,
  // each packed_fields[i] at `row`.
  uint64_t size : 62 = 0;
  uint64_t across : 1 = 0;  // In one word with the size, as every element of a list of structs is one of these.
  // Of a part of a list: `row` is the place of its first element in the values of the column, or in `encoded`.
  uint64_t slice : 1 = 0;
};
struct NestedScratch {
  explicit NestedScratch(std::pmr::memory_resource* r) : rows(r), fields(r) {}
  std::pmr::vector<NestedRow> rows;
  std::pmr::vector<Vector> fields;
};
struct CellValue {
  bool valid = false;
  Int128 number = 0;
  std::string_view text;
  NestedRow nested;
};
CellValue CellAt(const Type&, const Column&, uint64_t row);
CellValue CellAt(const Type&, const Vector&, uint64_t row);
CellValue ChildAt(const Type& parent, NestedRow, uint64_t index);
uint64_t ListSize(NestedRow);
bool BoundEncodedWinner(WorkingBound&, const BoundExpr&, std::span<const Column>,
                        uint64_t begin, uint64_t rows);
void AppendCell(std::pmr::string&, const Type&, const CellValue&);
CellValue DecodeCell(const Type&, std::string_view);
inline bool ComparesNested(const BoundExpr& e) {
  return (e.op == Op::Equal || e.op == Op::NotEqual || e.op == Op::Less || e.op == Op::LessEqual) && e.left->type.is_nested();
}
bool CellsEqual(const Type&, const CellValue&, const CellValue&, StopCheck* stop = nullptr);
// The DOUBLE from which on several numbers of a type can be equal to the same one, as = compares them. It tells numbers
// of up to 15 digits apart, so that only the number of the same value is equal to a smaller one.
double EqualsSeveralFrom(const Type&);
// Whether a DOUBLE is in the range of the numbers of a type, with its ends as DOUBLE. NaN is in none. A decimal from Arrow
// can have more digits than its type.
bool IsInRange(double number, const Type&);
// Which one goes first, as a negative or positive number or zero, in the order of the keys in nested_key.h.
int CompareCells(const Type&, const CellValue&, const CellValue&, StopCheck* stop = nullptr);
// `query` as in CopyRuns.
Column PackCells(const std::shared_ptr<QueryBudget>&, const Type&, size_t count,
                 const std::function<CellValue(size_t)>&, const QueryState* query = nullptr);
Column NullColumn(const std::shared_ptr<QueryBudget>&, Type, size_t count);
Vector EvaluateNested(KernelScratch&, size_t slot, const BoundExpr&, std::span<const Column>,
                      uint64_t begin, uint64_t count, Selection);
std::optional<Vector> TryEvaluateNestedDistinct(KernelScratch&, size_t slot, const BoundExpr&, std::span<const Column>,
                                                uint64_t begin, uint64_t count, Selection,
                                                std::optional<Vector>& eval_left, std::optional<Vector>& eval_right);
std::optional<Vector> TryEvaluateNestedIn(KernelScratch&, size_t slot, const BoundExpr&, std::span<const Column>,
                                          uint64_t begin, uint64_t count, Selection,
                                          std::optional<Vector>& eval_left,
                                          std::pmr::vector<std::optional<Vector>>& eval_cands);
Vector EvaluateNestedSimpleCase(KernelScratch&, size_t slot, const BoundExpr&, std::span<const Column>,
                                uint64_t begin, uint64_t count, Selection, bool narrow_decimals);
uint64_t ConstantNestedCacheWork(const KernelScratch&) noexcept;
size_t ConstantNestedCacheSize(const KernelScratch&) noexcept;
uint64_t ColumnRangeBytes(const Type&, const Column&, uint64_t start, uint64_t count);
}  // namespace quixote::detail
