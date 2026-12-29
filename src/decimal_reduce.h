// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"
#include "range_selection.h"

namespace quixote::detail {
struct DecimalProduct {
  size_t left_column, right_column;
  Type product_type, factor_type;
  std::optional<Int128> subtract_from;
  const BoundExpr* product = nullptr;  // for errors

  template<bool count_matches>
  uint64_t Accumulate(const FilterRanges&, const Column& left, const Column& right,
                  uint64_t begin, uint64_t count, DecimalSum&, Accumulator&) const;
};
std::optional<DecimalProduct> BindDecimalProduct(const BoundExpr& sum);
std::optional<DecimalProduct> BindDecimalProduct(const BoundPlan&);

bool AccumulateDecimalChain(const BoundExpr& product, std::span<const Column>, uint64_t begin,
                            uint64_t count, Selection, DecimalSum&, Accumulator&);

struct Vector;
using EvaluateOperand = Vector (*)(KernelScratch&, const BoundExpr&, std::span<const Column>,
                                   uint64_t, uint64_t, Selection, bool);
bool AccumulateConditionalTotal(KernelScratch&, const BoundPlan&, std::span<const Column>,
                                uint64_t begin, uint64_t count, Selection, std::span<Accumulator>,
                                std::span<DecimalSum>, EvaluateOperand);
}
