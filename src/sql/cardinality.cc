// SPDX-License-Identifier: MIT
#include "sql/cardinality.h"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory_resource>
#include <optional>
#include <span>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "batch.h"
#include "expression.h"
#include "grouping.h"
#include "host_aggregate.h"
#include "iterate.h"
#include "join.h"
#include "kernels.h"
#include "list_unnest.h"
#include "query.h"
#include "scan.h"
#include "scan_predicate.h"
#include "shared_subplan.h"
#include "some_rows.h"
#include "string_ops_view.h"
#include "text_hash.h"
#include "window.h"

namespace quixote::sql {
namespace {

using detail::BoundExpr;
using detail::BoundPlan;
using detail::Input;
using detail::Int128;
using detail::Op;
using detail::ScanColumnStats;

constexpr double kDefaultUnknownRows = 10000.0;
constexpr double kGuessedListLength = 10.0;
constexpr double kMaxEstimate = 1e300;
constexpr double kDefaultEqSel = 0.1;
constexpr double kDefaultRangeSel = 0.33;
constexpr double kDefaultHavingSumSel = 0.05;
constexpr double kDefaultBetweenSel = 0.25;
constexpr double kDefaultLikeSel = 0.1;
constexpr double kDefaultNullSel = 0.05;
constexpr double kDefaultUnknownSel = 0.5;

double ClampPositive(double value, double upper) {
  if (!std::isfinite(upper) || upper <= 0.0) return 0.0;
  const double capped = std::min(kMaxEstimate, upper);
  const double floor_val = std::min(1.0, capped);
  if (!std::isfinite(value)) return capped;
  return std::min(capped, std::max(floor_val, value));
}

double SafeProduct(double a, double b) {
  if (a <= 0.0 || b <= 0.0) return 0.0;
  if (!std::isfinite(a) || !std::isfinite(b)) return kMaxEstimate;
  if (a > kMaxEstimate / b) return kMaxEstimate;
  return a * b;
}

const BoundExpr* UnwrapLosslessCol(const BoundExpr* e) {
  while (e && e->op == Op::Cast && e->left) {
    const Type from = e->left->type;
    const Type to = e->type;
    const bool lossless_int = from.integer_bits() && to.integer_bits() &&
                              from.is_unsigned_integer() == to.is_unsigned_integer() &&
                              to.integer_bits() >= from.integer_bits();
    const bool lossless_dec =
        (from.integer_bits() && to.id() == TypeId::Decimal128) ||
        (from.id() == TypeId::Decimal128 && to.id() == TypeId::Decimal128 && to.scale() >= from.scale());
    if (!lossless_int && !lossless_dec) break;
    e = e->left.get();
  }
  return (e && e->op == Op::Column) ? e : nullptr;
}

const BoundExpr* UnwrapLiteral(const BoundExpr* e) {
  if (!e) return nullptr;
  if (e->op == Op::Literal) return e;
  return nullptr;
}

// A column and what is added to it: for DATE '1970-01-01' + n the column n and 0. With the bounds of the column, a condition on such
// a value says as much as one on the column itself.
struct ShiftedCol {
  const BoundExpr* col = nullptr;
  Type type = Type::Int64;  // of literals to compare with
  Int128 by = 0;
  explicit operator bool() const { return col; }
};

ShiftedCol UnwrapShiftedCol(const BoundExpr* e) {
  if (const auto* col = UnwrapLosslessCol(e)) return {col, col->type};
  if (!e || !e->left || !e->right) return {};
  // A DATE64 counts milliseconds, so days are not what is added to it.
  const bool sum = (e->op == Op::Add && e->type.integer_bits()) || (e->op == Op::DateAddDays && e->type == Type::Date32);
  if (!sum && !(e->op == Op::Subtract && e->type.integer_bits())) return {};
  const auto* left = UnwrapLosslessCol(e->left.get());
  const auto* right = sum ? UnwrapLosslessCol(e->right.get()) : nullptr;
  if (const auto* number = UnwrapLiteral(e->right.get()); left && number)
    return {left, e->type, sum ? detail::LiteralNumber(*number) : -detail::LiteralNumber(*number)};
  if (const auto* number = UnwrapLiteral(e->left.get()); right && number) return {right, e->type, detail::LiteralNumber(*number)};
  return {};
}

struct ScaledIntBound {
  int64_t value = 0;
  bool open = false;
  bool exact = true;  // false when rounding occurred (cannot match point equality)
};

enum class BoundDir : uint8_t { Exact, Lower, Upper };

Int128 FloorDiv128(Int128 num, Int128 den) {
  Int128 q = num / den;
  Int128 r = num % den;
  if (r < 0) --q;
  return q;
}

Int128 CeilDiv128(Int128 num, Int128 den) {
  Int128 q = num / den;
  Int128 r = num % den;
  if (r > 0) ++q;
  return q;
}

// Convert a numeric/decimal/date/time literal into `col_type`'s unscaled integer
// coordinates with mathematically exact direction-aware rounding when the literal
// has more fractional decimal digits than `col_type`.
std::optional<ScaledIntBound> LiteralAsColumnBound(const BoundExpr& lit, Type col_type,
                                                   BoundDir dir, bool open) {
  if (lit.type.is_floating() || lit.type.has_byte_offsets() || lit.type == Type::Boolean) {
    return std::nullopt;
  }
  const bool is_dec_col = (col_type.id() == TypeId::Decimal128);
  const bool is_int_like_col =
      col_type.id() == TypeId::Int8 || col_type.id() == TypeId::Int16 ||
      col_type.id() == TypeId::Int32 || col_type.id() == TypeId::Int64 ||
      col_type.id() == TypeId::Date32 || col_type.id() == TypeId::kDate64 ||
      col_type.id() == TypeId::Timestamp || col_type.id() == TypeId::kTime32 ||
      col_type.id() == TypeId::kTime64 || col_type.is_duration();
  if (!is_dec_col && !is_int_like_col) return std::nullopt;

  // Temporal columns only compare directly with matching temporal units (not scaled decimals).
  const bool is_temporal = col_type.id() == TypeId::Date32 || col_type.id() == TypeId::kDate64 ||
                           col_type.id() == TypeId::Timestamp || col_type.id() == TypeId::kTime32 ||
                           col_type.id() == TypeId::kTime64 || col_type.is_duration();
  if (is_temporal && lit.type != col_type) return std::nullopt;

  const int target_scale = is_dec_col ? col_type.scale() : 0;
  const int src_scale = lit.type.id() == TypeId::Decimal128 ? lit.type.scale() : 0;
  Int128 val = detail::LiteralNumber(lit);
  bool exact = true;
  bool eff_open = open;

  if (src_scale < target_scale) {
    const int diff = target_scale - src_scale;
    if (diff > 18) return std::nullopt;
    for (int i = 0; i < diff; ++i) {
      if (val > std::numeric_limits<int64_t>::max() / 10 ||
          val < std::numeric_limits<int64_t>::min() / 10) {
        return std::nullopt;
      }
      val *= 10;
    }
  } else if (src_scale > target_scale) {
    const int diff = src_scale - target_scale;
    if (diff > 18) return std::nullopt;
    Int128 denom = 1;
    for (int i = 0; i < diff; ++i) denom *= 10;
    const Int128 rem = val % denom;
    if (rem == 0) {
      val /= denom;
    } else {
      exact = false;
      // Fractional value strictly between floor(val/denom) and ceil(val/denom):
      // both > and >= tighten to closed >= ceil; both < and <= tighten to closed <= floor.
      if (dir == BoundDir::Lower) {
        val = CeilDiv128(val, denom);
        eff_open = false;
      } else if (dir == BoundDir::Upper) {
        val = FloorDiv128(val, denom);
        eff_open = false;
      } else {
        // Exact equality with a non-representable fractional literal cannot match.
        return ScaledIntBound{0, false, false};
      }
    }
  }
  if (val < std::numeric_limits<int64_t>::min() || val > std::numeric_limits<int64_t>::max()) {
    return std::nullopt;
  }
  return ScaledIntBound{static_cast<int64_t>(val), eff_open, exact};
}

// The same for the column of a shifted one.
std::optional<ScaledIntBound> LiteralAsColumnBound(const BoundExpr& lit, const ShiftedCol& shifted, BoundDir dir, bool open) {
  auto bound = LiteralAsColumnBound(lit, shifted.type, dir, open);
  if (!bound || !shifted.by) return bound;
  const auto value = bound->value - shifted.by;
  if (value < std::numeric_limits<int64_t>::min() || value > std::numeric_limits<int64_t>::max()) return std::nullopt;
  bound->value = static_cast<int64_t>(value);
  return bound;
}

bool IsAlwaysNullPredicate(const BoundExpr& expr) {
  detail::CheckStack();
  if (expr.op == Op::TypedNull) return true;
  if (expr.op == Op::Not) return expr.left && IsAlwaysNullPredicate(*expr.left);
  if (expr.op == Op::Equal || expr.op == Op::NotEqual || expr.op == Op::Less || expr.op == Op::LessEqual) {
    return (expr.left && expr.left->op == Op::TypedNull) ||
           (expr.right && expr.right->op == Op::TypedNull);
  }
  if (expr.op == Op::Between) {
    const bool left_null = expr.left && expr.left->op == Op::TypedNull;
    const bool lo_null = expr.right && expr.right->op == Op::TypedNull;
    const bool hi_null = expr.otherwise && expr.otherwise->op == Op::TypedNull;
    if (left_null) return true;
    // BETWEEN SYMMETRIC with any NULL bound is always UNKNOWN; ordinary BETWEEN
    // (x >= lo AND x <= hi) is always UNKNOWN only when both bounds are NULL.
    if (expr.value != 0) return lo_null || hi_null;
    return lo_null && hi_null;
  }
  return false;
}

void FlattenAnd(const BoundExpr& expr, std::vector<const BoundExpr*>& out) {
  detail::CheckStack();
  if (expr.op == Op::And && expr.left && expr.right) {
    FlattenAnd(*expr.left, out);
    FlattenAnd(*expr.right, out);
    return;
  }
  out.push_back(&expr);
}

struct ColRangeConstraint {
  bool has_int_lo = false, int_lo_open = false;
  int64_t int_lo = 0;
  bool has_int_hi = false, int_hi_open = false;
  int64_t int_hi = 0;
  bool has_generic_eq = false;
  bool has_generic_lo = false;
  bool has_generic_hi = false;
  bool empty = false;
};

void TightenLower(ColRangeConstraint& r, int64_t v, bool open) {
  if (!r.has_int_lo || v > r.int_lo || (v == r.int_lo && open)) {
    r.has_int_lo = true;
    r.int_lo = v;
    r.int_lo_open = open;
  }
}

void TightenUpper(ColRangeConstraint& r, int64_t v, bool open) {
  if (!r.has_int_hi || v < r.int_hi || (v == r.int_hi && open)) {
    r.has_int_hi = true;
    r.int_hi = v;
    r.int_hi_open = open;
  }
}

double EstimatePredicateSelectivity(
    const std::vector<const BoundExpr*>& conjuncts,
    double rows,
    const std::vector<ScanColumnStats>& col_stats);

double EstimateSingleExprSelectivity(
    const BoundExpr& expr,
    double rows,
    const std::vector<ScanColumnStats>& col_stats) {
  detail::CheckStack();
  switch (expr.op) {
    case Op::Literal:
      return expr.value ? 1.0 : 0.0;
    case Op::TypedNull:
      return 0.0;
    case Op::And: {
      std::vector<const BoundExpr*> cs;
      FlattenAnd(expr, cs);
      return EstimatePredicateSelectivity(cs, rows, col_stats);
    }
    case Op::Or: {
      if (!expr.left || !expr.right) return kDefaultUnknownSel;
      const double a = EstimateSingleExprSelectivity(*expr.left, rows, col_stats);
      const double b = EstimateSingleExprSelectivity(*expr.right, rows, col_stats);
      return std::clamp(a + b - a * b, 0.0, 1.0);
    }
    case Op::Not: {
      if (!expr.left) return kDefaultUnknownSel;
      const auto& inner = *expr.left;
      // Under SQL 3VL, NOT(UNKNOWN) is UNKNOWN (filtered out), never TRUE.
      if (IsAlwaysNullPredicate(inner)) return 0.0;
      if (inner.op == Op::IsIn && inner.membership && inner.membership->has_null) return 0.0;
      if (inner.op == Op::InExprs &&
          std::ranges::any_of(inner.fields, [](const auto& f) { return f && f->op == Op::TypedNull; })) {
        return 0.0;
      }
      // Ordinary NOT (x BETWEEN lo AND hi) with exactly one NULL bound simplifies under
      // SQL 3VL: NOT(x >= NULL AND x <= hi) === (x > hi), NOT(x >= lo AND x <= NULL) === (x < lo).
      if (inner.op == Op::Between && inner.value == 0 && inner.left && inner.right && inner.otherwise) {
        const bool lo_null = inner.right->op == Op::TypedNull;
        const bool hi_null = inner.otherwise->op == Op::TypedNull;
        if (lo_null != hi_null) {
          BoundExpr cmp{Op::Less, Type::Boolean, true};
          if (lo_null) {
            cmp.left = inner.otherwise;  // hi < x  (x > hi)
            cmp.right = inner.left;
          } else {
            cmp.left = inner.left;       // x < lo
            cmp.right = inner.right;
          }
          return EstimateSingleExprSelectivity(cmp, rows, col_stats);
        }
      }
      const double a = EstimateSingleExprSelectivity(inner, rows, col_stats);
      if (a <= 0.0) return 1.0;
      if (a >= 1.0) return 0.0;
      return std::clamp(1.0 - a, 0.01, 0.99);
    }
    case Op::IsNull: {
      const auto* col = UnwrapLosslessCol(expr.left.get());
      if (col && col->column < col_stats.size() && col_stats[col->column].null_count >= 0 && rows > 0.0) {
        return std::clamp(static_cast<double>(col_stats[col->column].null_count) / rows, 0.0, 1.0);
      }
      return kDefaultNullSel;
    }
    case Op::IsNotNull: {
      const auto* col = UnwrapLosslessCol(expr.left.get());
      if (col && col->column < col_stats.size() && col_stats[col->column].null_count >= 0 && rows > 0.0) {
        const double nn = rows - static_cast<double>(col_stats[col->column].null_count);
        return std::clamp(nn / rows, 0.0, 1.0);
      }
      return 1.0 - kDefaultNullSel;
    }
    case Op::IsIn: {
      if (!expr.membership) return kDefaultUnknownSel;
      const auto& m = *expr.membership;
      const size_t nvals = m.integers.size() + m.strings.size();
      if (nvals == 0) return 0.0;
      const auto* col = UnwrapLosslessCol(expr.left.get());
      if (col && col->column < col_stats.size() && col_stats[col->column].has_int_bounds &&
          !m.integers.empty() && col->type.id() != TypeId::Decimal128 &&
          (!m.element_type || m.element_type->id() != TypeId::Decimal128)) {
        const auto& st = col_stats[col->column];
        size_t in_range = 0;
        for (Int128 v : m.integers) {
          if (v >= st.min_int && v <= st.max_int) ++in_range;
        }
        if (in_range == 0) return 0.0;
        const double span = static_cast<double>(st.max_int) - static_cast<double>(st.min_int) + 1.0;
        const double ndv = std::min(std::max(1.0, rows), std::max(1.0, span));
        return std::clamp(static_cast<double>(in_range) / ndv, 0.0, 1.0);
      }
      return std::min(0.5, kDefaultEqSel * static_cast<double>(nvals));
    }
    case Op::InExprs: {
      if (expr.fields.empty()) return 0.0;
      return std::min(0.5, kDefaultEqSel * static_cast<double>(expr.fields.size()));
    }
    case Op::Like:
    case Op::LikeExpr:
    case Op::FindText:
    case Op::StartsWith:
    case Op::EndsWith:
    case Op::Contains:
    case Op::RegexpLike:
      return kDefaultLikeSel;
    case Op::NotEqual: {
      const auto* lhs_col = UnwrapLosslessCol(expr.left.get());
      const auto* rhs_col = UnwrapLosslessCol(expr.right.get());
      const auto* lhs_lit = UnwrapLiteral(expr.left.get());
      const auto* rhs_lit = UnwrapLiteral(expr.right.get());
      const BoundExpr* col = lhs_col && rhs_lit ? lhs_col : (rhs_col && lhs_lit ? rhs_col : nullptr);
      const BoundExpr* lit = lhs_col && rhs_lit ? rhs_lit : (rhs_col && lhs_lit ? lhs_lit : nullptr);
      if (col && lit && col->column < col_stats.size() && col_stats[col->column].has_int_bounds) {
        if (auto iv = LiteralAsColumnBound(*lit, col->type, BoundDir::Exact, false)) {
          if (!iv->exact) return 1.0;
          const auto& st = col_stats[col->column];
          if (iv->value < st.min_int || iv->value > st.max_int) return 1.0;
          if (st.min_int == st.max_int && st.min_int == iv->value) return 0.0;
          const double span = static_cast<double>(st.max_int) - static_cast<double>(st.min_int) + 1.0;
          const double ndv = std::min(std::max(1.0, rows), std::max(1.0, span));
          return std::clamp(1.0 - 1.0 / ndv, 0.0, 1.0);
        }
      }
      return 1.0 - kDefaultEqSel;
    }
    case Op::Equal:
    case Op::Less:
    case Op::LessEqual:
    case Op::Between: {
      std::vector<const BoundExpr*> single{&expr};
      return EstimatePredicateSelectivity(single, rows, col_stats);
    }
    case Op::IsDistinctFrom:
      return 1.0 - kDefaultEqSel;
    default:
      return kDefaultUnknownSel;
  }
}

double EstimatePredicateSelectivity(
    const std::vector<const BoundExpr*>& conjuncts,
    double rows,
    const std::vector<ScanColumnStats>& col_stats) {
  std::unordered_map<size_t, ColRangeConstraint> ranges;
  double sel = 1.0;

  for (const BoundExpr* expr : conjuncts) {
    if (!expr) continue;
    if (expr->op == Op::Between && expr->left && expr->right && expr->otherwise) {
      // Positive BETWEEN with any NULL operand can never evaluate to TRUE (only FALSE or UNKNOWN).
      if (expr->left->op == Op::TypedNull || expr->right->op == Op::TypedNull ||
          expr->otherwise->op == Op::TypedNull) {
        return 0.0;
      }
      const auto shifted = UnwrapShiftedCol(expr->left.get());
      const auto* col = shifted.col;
      const auto* lo_lit = UnwrapLiteral(expr->right.get());
      const auto* hi_lit = UnwrapLiteral(expr->otherwise.get());
      if (col && lo_lit && hi_lit) {
        auto& r = ranges[col->column];
        if (col->column < col_stats.size() && col_stats[col->column].has_int_bounds) {
          // For BETWEEN SYMMETRIC, compare raw operands first so we round the smaller
          // bound up (Lower) and the larger bound down (Upper).
          const BoundExpr* first_lit = lo_lit;
          const BoundExpr* second_lit = hi_lit;
          if (expr->value != 0 && !first_lit->type.is_floating() && !second_lit->type.is_floating() &&
              !first_lit->type.has_byte_offsets() && !second_lit->type.has_byte_offsets()) {
            const int s0 = first_lit->type.id() == TypeId::Decimal128 ? first_lit->type.scale() : 0;
            const int s1 = second_lit->type.id() == TypeId::Decimal128 ? second_lit->type.scale() : 0;
            if (detail::CompareDecimal(detail::LiteralNumber(*first_lit), s0,
                                       detail::LiteralNumber(*second_lit), s1) > 0) {
              std::swap(first_lit, second_lit);
            }
          }
          auto lo_v = LiteralAsColumnBound(*first_lit, shifted, BoundDir::Lower, false);
          auto hi_v = LiteralAsColumnBound(*second_lit, shifted, BoundDir::Upper, false);
          if (lo_v && hi_v) {
            if (lo_v->value > hi_v->value) {
              r.empty = true;
              continue;
            }
            TightenLower(r, lo_v->value, lo_v->open);
            TightenUpper(r, hi_v->value, hi_v->open);
            continue;
          }
        }
        r.has_generic_lo = true;
        r.has_generic_hi = true;
        continue;
      }
      sel *= kDefaultBetweenSel;
      continue;
    }

    if ((expr->op == Op::Equal || expr->op == Op::Less || expr->op == Op::LessEqual) &&
        expr->left && expr->right) {
      if (expr->left->op == Op::TypedNull || expr->right->op == Op::TypedNull) {
        return 0.0;
      }
      const auto lhs_col = UnwrapShiftedCol(expr->left.get());
      const auto rhs_col = UnwrapShiftedCol(expr->right.get());
      const auto* lhs_lit = UnwrapLiteral(expr->left.get());
      const auto* rhs_lit = UnwrapLiteral(expr->right.get());
      const bool normal = lhs_col && rhs_lit;
      const bool reversed = !normal && rhs_col && lhs_lit;
      if (normal || reversed) {
        const auto& shifted = normal ? lhs_col : rhs_col;
        const BoundExpr* col = shifted.col;
        const BoundExpr* lit = normal ? rhs_lit : lhs_lit;
        auto& r = ranges[col->column];
        if (col->column < col_stats.size() && col_stats[col->column].has_int_bounds) {
          const bool open = (expr->op == Op::Less);
          const BoundDir dir = (expr->op == Op::Equal) ? BoundDir::Exact
                             : normal ? BoundDir::Upper : BoundDir::Lower;
          if (auto iv = LiteralAsColumnBound(*lit, shifted, dir, open)) {
            if (expr->op == Op::Equal) {
              if (!iv->exact) { r.empty = true; continue; }
              TightenLower(r, iv->value, false);
              TightenUpper(r, iv->value, false);
            } else if (normal) {
              TightenUpper(r, iv->value, iv->open);
            } else {
              TightenLower(r, iv->value, iv->open);
            }
            continue;
          }
        }
        if (expr->op == Op::Equal) r.has_generic_eq = true;
        else if (normal) r.has_generic_hi = true;
        else r.has_generic_lo = true;
        continue;
      }
      // Column-vs-column or general expression comparison.
      sel *= (expr->op == Op::Equal) ? kDefaultEqSel : kDefaultRangeSel;
      continue;
    }

    sel *= EstimateSingleExprSelectivity(*expr, rows, col_stats);
    if (sel <= 0.0) return 0.0;
  }

  for (const auto& [col_idx, r] : ranges) {
    if (r.empty) return 0.0;
    if (col_idx < col_stats.size() && col_stats[col_idx].has_int_bounds && (r.has_int_lo || r.has_int_hi)) {
      const auto& st = col_stats[col_idx];
      int64_t lo = st.min_int;
      int64_t hi = st.max_int;
      if (r.has_int_lo) {
        if (r.int_lo_open) {
          if (r.int_lo == std::numeric_limits<int64_t>::max()) return 0.0;
          lo = std::max(lo, r.int_lo + 1);
        } else {
          lo = std::max(lo, r.int_lo);
        }
      }
      if (r.has_int_hi) {
        if (r.int_hi_open) {
          if (r.int_hi == std::numeric_limits<int64_t>::min()) return 0.0;
          hi = std::min(hi, r.int_hi - 1);
        } else {
          hi = std::min(hi, r.int_hi);
        }
      }
      if (lo > hi) return 0.0;
      const double domain = static_cast<double>(st.max_int) - static_cast<double>(st.min_int) + 1.0;
      const double width = static_cast<double>(hi) - static_cast<double>(lo) + 1.0;
      double col_sel = 1.0;
      if (lo == hi) {
        const double ndv = std::min(std::max(1.0, rows), std::max(1.0, domain));
        col_sel = 1.0 / ndv;
      } else {
        const double min_sel = rows > 0.0 ? std::min(1.0, 1.0 / rows) : 0.0;
        col_sel = std::clamp(width / std::max(1.0, domain), min_sel, 1.0);
      }
      sel *= col_sel;
    } else if (r.has_generic_eq) {
      sel *= kDefaultEqSel;
    } else if (r.has_generic_lo && r.has_generic_hi) {
      sel *= kDefaultBetweenSel;
    } else if (r.has_generic_lo || r.has_generic_hi) {
      sel *= kDefaultRangeSel;
    }
    if (sel <= 0.0) return 0.0;
  }

  return std::clamp(sel, 0.0, 1.0);
}

void ApplyPredicates(double& rows,
                     const std::vector<std::shared_ptr<const BoundExpr>>& predicates,
                     const std::vector<ScanColumnStats>& col_stats) {
  if (predicates.empty() || rows <= 0.0) return;
  std::vector<const BoundExpr*> flat;
  for (const auto& p : predicates) {
    if (p) FlattenAnd(*p, flat);
  }
  const double sel = EstimatePredicateSelectivity(flat, rows, col_stats);
  if (sel <= 0.0) {
    rows = 0.0;
  } else {
    rows = ClampPositive(rows * sel, rows);
  }
}

// Each row can contribute at most one to COUNT, or the scan maximum to
// SUM. A large lower bound on either requires a group with many rows.
Int128 RequiredGroupSize(const BoundExpr& predicate, const BoundPlan& group,
                         std::span<const ScanColumnStats> columns) {
  detail::CheckStack();
  if (predicate.op == Op::And) {
    return std::max(RequiredGroupSize(*predicate.left, group, columns),
                    RequiredGroupSize(*predicate.right, group, columns));
  }
  if (predicate.op != Op::Less && predicate.op != Op::LessEqual && predicate.op != Op::Equal)
    return 1;
  const auto* literal = predicate.left.get();
  const auto* column = predicate.right.get();
  if (predicate.op == Op::Equal && literal->op == Op::Column) std::swap(column, literal);
  if (literal->op != Op::Literal || column->op != Op::Column || column->column < group.keys.size())
    return 1;

  const auto& agg = *group.values[column->column - group.keys.size()];
  Type type = agg.type;
  int64_t maximum = 1;
  if (agg.op == Op::Sum && agg.left && agg.left->op == Op::Column) {
    const auto c = agg.left->column;
    if (c >= columns.size() || !columns[c].has_int_bounds || columns[c].max_int <= 0) return 1;
    maximum = columns[c].max_int;
    type = agg.left->type;
  } else if (agg.op != Op::Count && agg.op != Op::CountRows && agg.op != Op::CountDistinct) {
    return 1;
  }
  const auto bound = LiteralAsColumnBound(*literal, type, BoundDir::Lower, predicate.op == Op::Less);
  if (!bound || bound->value <= 0) return 1;
  return CeilDiv128(Int128{bound->value} + bound->open, maximum);
}

struct PlanMemoKey {
  const Input* input = nullptr;
  const BoundPlan* plan = nullptr;
  bool operator==(const PlanMemoKey&) const = default;
};

struct PlanMemoKeyHash {
  size_t operator()(const PlanMemoKey& k) const noexcept {
    const size_t h1 = std::hash<const Input*>{}(k.input);
    const size_t h2 = std::hash<const BoundPlan*>{}(k.plan);
    return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2));
  }
};

// Which columns need an NDV or bounds. Columns past the end do not.
using Columns = std::vector<bool>;

bool Has(const Columns& columns, size_t c) { return c < columns.size() && columns[c]; }

void Mark(Columns& columns, size_t c) {
  if (c >= columns.size()) columns.resize(c + 1);
  columns[c] = true;
}

// An estimate and the columns that it was made for. A plan that a query reads twice can be
// asked for other columns the second time.
struct Estimate {
  QueryStats stats;
  Columns wanted;
};

// The estimate if it has every wanted column. Otherwise adds the columns that it has to
// `wanted`, so that the next one serves both.
template <typename Map>
const QueryStats* FindEstimate(const Map& map, const typename Map::key_type& key, Columns& wanted) {
  const auto it = map.find(key);
  if (it == map.end()) return nullptr;
  const auto& known = it->second.wanted;
  bool all = true;
  for (size_t c = 0; c < wanted.size(); ++c) all &= !wanted[c] || Has(known, c);
  if (all) return &it->second.stats;
  for (size_t c = 0; c < known.size(); ++c)
    if (known[c]) Mark(wanted, c);
  return nullptr;
}

struct EstimateMemo {
  bool look = false;  // at rows of tables in memory
  FileLooks* files = nullptr;  // and at those of files, if they do not say enough
  std::unordered_map<PlanMemoKey, Estimate, PlanMemoKeyHash> plans;
  std::unordered_map<const Input*, Estimate> compound_inputs;
};

QueryStats EstimatePlan(const Input& input, const BoundPlan& plan, Columns wanted, EstimateMemo& memo);

constexpr uint64_t kPieces = 64, kPieceRows = 16;  // At so many rows the planner looks.
constexpr uint64_t kMostText = 1 << 20;            // Bytes. Reading more takes too long for a plan.

// Counts the different values of a column in pieces of a table.
class ValueCount {
 public:
  explicit ValueCount(std::pmr::memory_resource* memory, size_t rows = kPieces * kPieceRows) : seen_(2 * rows, memory) {}
  // Ends as soon as `text` is more than kMostText. Then the count is good for nothing.
  void Add(const Type& type, const detail::Column& column, size_t piece, uint64_t row, uint64_t rows, uint64_t& text) {
    if (type.has_byte_offsets()) {
      const detail::StringColumnView texts(column);
      for (; rows; --rows, ++row) {
        const auto value = texts.Get(row);
        if (!value) continue;
        text += value->size();
        if (text > kMostText) return;
        Add(*value, piece);
      }
      return;
    }
    const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
    const size_t width = column.value_width ? column.value_width : detail::ValueBitWidth(type) / 8;
    for (row += column.offset; rows; --rows, ++row)
      if (!valid || detail::bits::GetBit(valid, row)) Add({reinterpret_cast<const char*>(column.values.data()) + row * width, width}, piece);
  }
  // About how many there are in the whole table, if each one has many of its rows. The pieces are spread over the table. So if most of the
  // values come again in another piece, there are few, and those in one or in two pieces only tell how many are missing (Chao's estimate).
  // In a sorted table each piece can have a value of its own. Then that fills many of its rows.
  std::optional<double> Most(double all) const {
    if (!rows_) return {};
    double different = 0, once = 0, twice = 0, places = 0;
    for (const auto& value : seen_) {
      different += value.pieces > 0;
      once += value.pieces == 1;
      twice += value.pieces == 2;
      places += value.pieces;
    }
    const auto run = static_cast<double>(rows_) / places;
    double most;
    if (2 * once <= different) most = different + once * once / (2 * std::max(twice, 1.0));
    else if (run >= kRun) most = all / run;
    else return {};
    return most * kRowsPerValue <= all ? std::optional(most) : std::nullopt;
  }
  // About how many there are, also if that is many. The fewer values come in one piece alone, the fewer are missing (Chao's estimate again).
  // If each one does, it has no more than the rows that stand together there, as far as anybody can see.
  std::optional<double> Values(double all) const {
    if (!rows_) return {};
    double different = 0, once = 0, twice = 0, places = 0;
    for (const auto& value : seen_) {
      different += value.pieces > 0;
      once += value.pieces == 1;
      twice += value.pieces == 2;
      places += value.pieces;
    }
    const double apart = all * places / static_cast<double>(rows_);
    return places > different ? std::min(apart, different + once * (once - 1) / (2 * (twice + 1))) : apart;
  }
  // How many of the rows that it has seen have the same value, on average. These are neighbours, so it is more than one for a key that only some
  // rows share, if they stand together.
  double Run() const { return static_cast<double>(rows_) / static_cast<double>(std::max<uint64_t>(1, different_)); }

 private:
  static constexpr double kRun = 8, kRowsPerValue = 4;
  struct Value {
    uint64_t hash = 0;
    uint32_t last_piece = 0, pieces = 0;
  };
  void Add(std::string_view bytes, size_t piece) {
    ++rows_;
    const auto hash = detail::HashText64(bytes);
    auto slot = hash % seen_.size();
    while (seen_[slot].pieces && seen_[slot].hash != hash) slot = (slot + 1) % seen_.size();
    auto& value = seen_[slot];
    different_ += !value.pieces;
    if (value.pieces && value.last_piece == piece) return;
    value = {hash, static_cast<uint32_t>(piece), value.pieces + 1};
  }
  std::pmr::vector<Value> seen_;  // A hash table. It has room for twice as many values as there can be.
  uint64_t rows_ = 0, different_ = 0;
};

// What a few rows tell about a table in memory.
struct FewRows {
  std::vector<std::optional<double>> most, run;  // as in QueryStats
  detail::ScanFilterEstimate stats;  // the number of rows and the bounds of columns, as a file has them
  std::optional<double> share;       // of the rows that pass the conditions which were tried
  double error = 0.0;                // how far off the share can easily be
  std::pair<uint32_t, uint32_t> seen{};  // as in QueryStats
  std::vector<const BoundExpr*> tried, untried;
};

// Looks at rows of a file, if a condition is on anything else than whole numbers, dates and times. Of those the footers tell the least and the
// greatest value, and most are spread evenly between them. Prices and distances are not: 98 % of all trips would have more than 20 miles,
// because of a single one with 832. Whatever goes wrong here, the query is planned without it. If it meets the same trouble, it fails by itself.
std::optional<FewRows> LookInto(const Input& input, const BoundPlan& plan, const detail::ScanFilterEstimate& known, FileLooks& looks) {
  constexpr uint32_t kRowsOfPlace = 1024;
  FewRows out;
  BoundPlan test;
  Columns wanted(input.schema.fields.size());
  bool all_known = true, none_known = true;
  for (const auto& predicate : plan.predicates) {
    const bool safe = detail::IsNonThrowingScanExpr(*predicate);
    FlattenAnd(*predicate, safe ? out.tried : out.untried);
    if (!safe) continue;
    test.predicates.push_back(predicate);
    detail::VisitColumnRefs(*predicate, [&](size_t c) {
      wanted[c] = true;
      const bool even = c < known.columns.size() && known.columns[c].has_int_bounds && input.schema.fields[c].type.id() != TypeId::Decimal128;
      (even ? none_known : all_known) = false;
    });
  }
  if (all_known) return {};
  const auto before = std::ranges::find_if(looks.done, [&](const FileLooks::One& one) {
    return one.scan == input.scan && std::ranges::equal(one.predicates, plan.predicates, detail::BoundExprEqual);
  });
  if (before != looks.done.end()) {
    if (!before->share) return {};
    out.share = before->share, out.error = before->error, out.seen = before->seen;
    return out;
  }
  if (looks.done.size() >= FileLooks::kMost) return {};
  looks.done.push_back({input.scan, plan.predicates, {}, 0.0, {}});
  auto& noted = looks.done.back();
  try {
    std::pmr::monotonic_buffer_resource memory;
    detail::KernelScratch scratch(&memory);
    std::pmr::vector<uint32_t> selection(&memory);
    const auto places = input.scan->ReadSome(wanted, plan.predicates, kRowsOfPlace, MemoryOfFileLook().load(std::memory_order_relaxed));
    double squares = 0.0, sum = 0.0, n = 0.0;
    for (const auto& place : places) {
      const auto passed = detail::SelectRows(scratch, test, place.columns, 0, place.rows, selection, nullptr).size();
      out.seen.first += place.rows;
      out.seen.second += static_cast<uint32_t>(passed);
      const double part = static_cast<double>(passed) / place.rows;
      sum += place.places * part;
      squares += place.places * part * part;
      n += place.places;
    }
    const double rows = out.seen.first;
    // The rows of one place are neighbours, and nothing says whether the others are like them.
    if (rows < kRowsOfPlace || places.size() < 2) return {};
    // Each place stands for the same part of the file, also if its page ends early. And if none of so many rows passes, there can still be three
    // among as many others, and that is no rare case.
    out.share = std::clamp(sum / n, 3.0 / rows, 1.0 - 3.0 / rows);
    // Without any bounds there is no better estimate that could stay.
    if (!none_known) out.error = 2.0 * std::sqrt(std::max(0.0, squares / n - sum / n * sum / n) / static_cast<double>(places.size()));
    noted.share = out.share, noted.error = out.error, noted.seen = out.seen;
    return out;
  } catch (const std::exception&) {
    return {};
  }
}

uint64_t TextBytes(const detail::Column& column, uint64_t row, uint64_t rows) {
  const auto offset = [&](uint64_t at) -> uint64_t {
    uint64_t value = 0;  // Offsets are never negative, and the first bytes of a number are its lowest.
    std::memcpy(&value, column.offsets.data() + (column.offset + at) * column.offset_width, column.offset_width);
    return value;
  };
  return offset(row + rows) - offset(row);
}

// Looks at pieces of a table that are spread evenly over it. Neighbours are often alike, so rows of one piece count as one
// where it matters how sure this is.
std::optional<FewRows> LookAt(const Input& input, const BoundPlan& plan, const Columns& bounds, const Columns& wanted) {
  const auto& fields = input.schema.fields;
  const uint64_t all = detail::RowsInMemory(input);
  FewRows out;
  out.stats.total_rows = out.stats.surviving_rows = all;
  out.stats.columns.resize(fields.size());
  std::pmr::monotonic_buffer_resource memory;
  detail::KernelScratch scratch(&memory);
  std::pmr::vector<uint32_t> selection(&memory);
  BoundPlan test;
  Columns texts;
  std::vector<std::optional<ValueCount>> values(fields.size());
  for (size_t c = 0; c < fields.size(); ++c)
    if (Has(wanted, c) && !fields[c].type.is_nested() && fields[c].type != Type::Boolean) values[c].emplace(&memory);
  for (const auto& predicate : plan.predicates) {
    const bool safe = detail::IsNonThrowingScanExpr(*predicate);
    FlattenAnd(*predicate, safe ? out.tried : out.untried);
    if (!safe) continue;
    test.predicates.push_back(predicate);
    detail::VisitColumnRefs(*predicate, [&](size_t c) {
      if (fields[c].type.has_byte_offsets()) Mark(texts, c);
    });
  }
  bool trying = !test.predicates.empty();
  uint64_t text = 0, text_of_values = 0, seen = 0;
  const uint64_t pieces = std::min(kPieces, (all + kPieceRows - 1) / kPieceRows);
  double sum = 0.0, squares = 0.0;
  std::vector<uint64_t> begins(pieces);
  // The last piece ends with the table.
  for (uint64_t piece = 1; piece < pieces; ++piece) begins[piece] = (all - std::min(all, kPieceRows)) * piece / (pieces - 1);
  // Of the piece whose rows come now. It can come in parts.
  size_t current = 0;
  uint64_t piece_rows = 0, piece_passed = 0;
  const auto finish_piece = [&] {
    if (!piece_rows) return;
    const double passed = static_cast<double>(piece_passed) / static_cast<double>(piece_rows);
    sum += passed;
    squares += passed * passed;
    piece_rows = piece_passed = 0;
  };
  const bool looked = detail::VisitSomeRows(input, bounds, begins, kPieceRows,
                                            [&](size_t piece, std::span<const detail::Column> columns, uint64_t row, uint64_t rows) {
    if (std::exchange(current, piece) != piece) finish_piece();
    for (size_t c = 0; c < texts.size(); ++c)
      if (texts[c]) text += TextBytes(columns[c], row, rows);
    trying = trying && text <= kMostText;
    if (trying) {
      try {
        piece_passed += detail::SelectRows(scratch, test, columns, row, rows, selection, nullptr).size();
        piece_rows += rows;
      } catch (const EngineError&) {
        trying = false;  // If it matters, the query fails when it runs.
      }
    }
    seen += rows;
    for (size_t c = 0; c < fields.size() && c < bounds.size(); ++c) {
      if (!bounds[c]) continue;
      detail::AddIntBounds(columns[c], fields[c].type, row, rows, out.stats.columns[c]);
      if (values[c] && text_of_values <= kMostText) values[c]->Add(fields[c].type, columns[c], piece, row, rows, text_of_values);
    }
  });
  if (!looked) return {};
  finish_piece();
  out.most.resize(fields.size());
  out.run.resize(fields.size());
  for (size_t c = 0; c < fields.size() && text_of_values <= kMostText; ++c) {
    if (!values[c]) continue;
    out.most[c] = values[c]->Most(static_cast<double>(all)).value_or(static_cast<double>(all));
    out.run[c] = values[c]->Run();
  }
  for (auto& c : out.stats.columns) {
    c.has_total_bounds = c.has_int_bounds;
    c.total_min_int = c.min_int;
    c.total_max_int = c.max_int;
  }
  if (trying && pieces) {
    const double share = sum / pieces, spread = std::sqrt(std::max(0.0, squares / pieces - share * share) / pieces);
    // If no row passed, or all of them did, that can still be different for some of the others.
    const double least = 1.0 / static_cast<double>(seen + 1);
    out.share = std::clamp(share, least, 1.0 - least);
    out.error = std::max(2.0 * spread, share > 0.0 ? 0.0 : 3.0 / pieces);
  }
  return out;
}

// The columns whose NDV a stage needs from its input, to give that of the `wanted` columns
// and its number of rows.
Columns NeededFromInput(const BoundPlan& stage, const Columns& wanted) {
  // These pass their input's columns on.
  if (stage.single_row || stage.row_limit || stage.window || !stage.order.empty()) return wanted;
  Columns needed;
  if (stage.unnest) {
    const auto& outputs = stage.unnest->outputs;
    for (size_t i = 0; i < outputs.size(); ++i)
      if (Has(wanted, i) && !outputs[i].elements) Mark(needed, outputs[i].column);
    return needed;
  }
  const auto need = [&](const std::shared_ptr<const BoundExpr>& value) {
    if (const auto* column = UnwrapLosslessCol(value.get())) Mark(needed, column->column);
  };
  if (stage.aggregate) {
    std::ranges::for_each(stage.keys, need);
  } else {
    for (size_t i = 0; i < stage.values.size(); ++i)
      if (Has(wanted, i)) need(stage.values[i]);
  }
  return needed;
}

// How many distinct values to expect of a column in the rows of two inputs together. For a grouping it is their sum at
// most. For a join it is how many rows each value has, which adds up: an input with one row for each of many values
// says nothing about the ten rows that each of a few has in the other. This is the geometric mean of both.
std::optional<double> NdvOfBoth(const QueryStats& left, const QueryStats& right, size_t c) {
  const auto of = [&](const QueryStats& side) { return c < side.col_ndv.size() ? side.col_ndv[c] : std::nullopt; };
  const auto a = of(left), b = of(right);
  if (left.rows <= 0.0) return b;
  if (right.rows <= 0.0) return a;
  if (!a || !b) return {};
  const double rows_per_value = left.base_rows / std::max(1.0, *a) + right.base_rows / std::max(1.0, *b);
  return std::sqrt((left.base_rows + right.base_rows) / std::max(1.0, rows_per_value) * (*a + *b));
}

void AddRanges(const Input& input, const detail::ScanFilterEstimate& scan, QueryStats& stats) {
  const size_t ncols = input.schema.fields.size();
  stats.col_range.resize(ncols);
  for (size_t c = 0; c < ncols && c < scan.columns.size(); ++c) {
    const auto& cs = scan.columns[c];
    if (!cs.has_total_bounds || stats.base_rows <= 0.0) continue;
    const double span = static_cast<double>(cs.total_max_int) - static_cast<double>(cs.total_min_int) + 1.0;
    const double values = std::min(stats.base_rows, std::max(1.0, span));
    stats.col_ndv[c] = values;
    stats.col_most[c] = std::min(values, stats.col_most[c].value_or(values));
    const Type type = input.schema.fields[c].type;
    if (type.integer_bits() || type == Type::Date32)
      stats.col_range[c].emplace(static_cast<double>(cs.total_min_int), static_cast<double>(cs.total_max_int));
  }
}

QueryStats EstimateInput(const Input& input, const std::optional<detail::ScanFilterEstimate>& scan, const std::optional<FewRows>& seen,
                         Columns wanted, EstimateMemo& memo) {
  QueryStats stats;
  const size_t ncols = input.schema.fields.size();
  stats.col_ndv.resize(ncols);
  stats.col_most.resize(ncols);
  if (seen) stats.col_run = seen->run;
  for (size_t c = 0; c < std::min(ncols, wanted.size()); ++c) {
    if (!wanted[c]) continue;
    if (input.schema.fields[c].type == Type::Boolean) stats.col_most[c] = 2.0;
    else if (seen) stats.col_most[c] = seen->most[c];
    else if (input.scan) stats.col_most[c] = input.scan->MostValues(c);
  }

  if (detail::IsInMemory(input)) {
    stats.rows = static_cast<double>(detail::RowsInMemory(input));
    stats.base_rows = stats.rows_to_read = stats.rows;
    if (scan) {
      stats.looked_at = true;
      AddRanges(input, *scan, stats);
    }
    return stats;
  }

  if (input.estimated_rows) {
    stats.rows = static_cast<double>(*input.estimated_rows);
    stats.base_rows = stats.rows;
    return stats;
  }

  if (input.scan) {
    stats.has_parquet_probe = true;
    stats.rows_to_read = static_cast<double>(scan ? scan->surviving_rows : input.scan->EstimatedRows().value_or(0));
    if (scan) {
      stats.base_rows = static_cast<double>(scan->total_rows);
      stats.rows = static_cast<double>(scan->surviving_rows);
      AddRanges(input, *scan, stats);
      return stats;
    }
    if (auto est_rows = input.scan->EstimatedRows()) {
      stats.rows = static_cast<double>(*est_rows);
      stats.base_rows = stats.rows;
      return stats;
    }
    stats.rows = kDefaultUnknownRows;
    stats.base_rows = kDefaultUnknownRows;
    return stats;
  }

  if (input.join || input.set_op || input.iterate) {
    if (const auto* known = FindEstimate(memo.compound_inputs, &input, wanted)) return *known;
  }

  if (input.join) {
    const auto& j = *input.join;
    const size_t left_columns = j.left.plan->schema.fields.size();
    const bool only_right = j.type == JoinType::RightSemi || j.type == JoinType::RightAnti;
    Columns from_left, from_right;
    for (size_t i = 0; i < wanted.size(); ++i) {
      if (!wanted[i]) continue;
      const size_t c = !j.output_columns.empty() ? j.output_columns.at(i) : only_right ? left_columns + i : i;
      if (c < left_columns) Mark(from_left, c);
      else Mark(from_right, c - left_columns);
    }
    for (const auto key : j.left_keys) Mark(from_left, key);
    for (const auto key : j.right_keys) Mark(from_right, key);
    QueryStats left = EstimatePlan(*j.left.input, *j.left.plan, std::move(from_left), memo);
    QueryStats right = EstimatePlan(*j.right.input, *j.right.plan, std::move(from_right), memo);

    std::vector<std::pair<std::optional<double>, std::optional<double>>> key_ndvs;
    key_ndvs.reserve(j.left_keys.size());
    for (size_t i = 0; i < j.left_keys.size(); ++i) key_ndvs.push_back(NdvOfKeys(left, j.left_keys[i], right, j.right_keys[i]));
    // As in OrderAndExecuteInnerJoins: a row finds a partner only in the range that both sides have, and as many as possible of the rows that
    // a condition leaves lie there. The days of one year are among those with sales, although the calendar has 200 years. Several keys often
    // grow together, such as the number of an order and its date. So their ranges do not tell how many rows are in all of them.
    double part_l = 1.0, part_r = 1.0;
    if (key_ndvs.size() == 1) {
      const auto side = [](const QueryStats& stats, size_t c, std::optional<double> ndv) { return SideKey{ndv, c < stats.col_range.size() ? stats.col_range[c] : std::nullopt}; };
      auto key_l = side(left, j.left_keys[0], key_ndvs[0].first), key_r = side(right, j.right_keys[0], key_ndvs[0].second);
      const auto range_l = key_l.range;
      part_l = key_l.Narrow(key_r.range);
      part_r = key_r.Narrow(range_l);
      key_ndvs[0] = {key_l.ndv, key_r.ndv};
    }
    const auto in_range = [](const QueryStats& stats, double part) { return std::min(stats.rows, stats.base_rows * part); };
    JoinCardEstimate inner = EstimateEquiJoinCardinality(in_range(left, part_l), left.base_rows * part_l, in_range(right, part_r), right.base_rows * part_r, key_ndvs);
    double inner_rows = inner.rows;
    if (j.filter) {
      ApplyPredicates(inner_rows, j.filter->predicates, {});
    }

    switch (j.type) {
      case JoinType::Inner:
      case JoinType::Cross:
        stats.rows = inner_rows;
        stats.base_rows = inner.base_rows;
        break;
      case JoinType::Left:
        // These have exactly one row for each row on their left.
        stats.rows = j.asof || j.one_partner ? left.rows : std::max(left.rows, inner_rows);
        stats.base_rows = j.asof || j.one_partner ? left.base_rows : std::max(left.base_rows, inner.base_rows);
        break;
      case JoinType::Right:
        stats.rows = std::max(right.rows, inner_rows);
        stats.base_rows = std::max(right.base_rows, inner.base_rows);
        break;
      case JoinType::Full:
        stats.rows = std::max({inner_rows, left.rows, right.rows});
        stats.base_rows = std::max({inner.base_rows, left.base_rows, right.base_rows});
        break;
      case JoinType::LeftSemi:
        stats.rows = std::min(left.rows, inner_rows);
        stats.base_rows = left.base_rows;
        break;
      case JoinType::RightSemi:
        stats.rows = std::min(right.rows, inner_rows);
        stats.base_rows = right.base_rows;
        break;
      case JoinType::LeftAnti:
        if (left.rows <= 0.0 || right.rows <= 0.0) stats.rows = left.rows;
        else stats.rows = std::max(left.rows * 0.25, left.rows - inner_rows);
        stats.base_rows = left.base_rows;
        break;
      case JoinType::RightAnti:
        if (right.rows <= 0.0 || left.rows <= 0.0) stats.rows = right.rows;
        else stats.rows = std::max(right.rows * 0.25, right.rows - inner_rows);
        stats.base_rows = right.base_rows;
        break;
    }

    stats.has_parquet_probe = left.has_parquet_probe;
    // A join adds no values to a column.
    const auto pass_on = [&](std::vector<std::optional<double>> QueryStats::* values) {
      auto& out = stats.*values;
      for (size_t i = 0; i < out.size(); ++i) {
        const size_t c = !j.output_columns.empty() ? j.output_columns.at(i) : only_right ? left_columns + i : i;
        const bool first = c < left_columns;
        if (!first && j.asof && j.asof->aggregates) continue;  // Computed values, and not those of the column.
        const auto& in = (first ? left : right).*values;
        if (const size_t at = first ? c : c - left_columns; at < in.size() && in[at]) out[i] = in[at];
      }
    };
    pass_on(&QueryStats::col_ndv);
    pass_on(&QueryStats::col_most);
    memo.compound_inputs.insert_or_assign(&input, Estimate{stats, std::move(wanted)});
    return stats;
  }

  if (input.set_op) {
    const auto& s = *input.set_op;
    const bool union_all = s.kind == detail::SetKind::UnionAll;
    QueryStats left = EstimatePlan(*s.left.input, *s.left.plan, union_all ? wanted : Columns{}, memo);
    QueryStats right = EstimatePlan(*s.right.input, *s.right.plan, union_all ? wanted : Columns{}, memo);
    switch (s.kind) {
      case detail::SetKind::UnionAll:
        stats.rows = left.rows + right.rows;
        stats.base_rows = left.base_rows + right.base_rows;
        stats.col_most.resize(stats.col_ndv.size());
        for (size_t c = 0; c < stats.col_ndv.size(); ++c) {
          stats.col_ndv[c] = NdvOfBoth(left, right, c);
          const auto most = [&](const QueryStats& side) { return side.rows <= 0.0 ? 0.0 : c < side.col_most.size() ? side.col_most[c] : std::nullopt; };
          if (const auto a = most(left), b = most(right); a && b) stats.col_most[c] = *a + *b;
        }
        break;
      case detail::SetKind::Intersect:
      case detail::SetKind::IntersectAll:
        stats.rows = std::min(left.rows, right.rows);
        stats.base_rows = std::min(left.base_rows, right.base_rows);
        break;
      case detail::SetKind::Except:
      case detail::SetKind::ExceptAll:
        stats.rows = right.rows <= 0.0 ? left.rows : std::max(left.rows * 0.5, left.rows - right.rows);
        stats.base_rows = left.base_rows;
        break;
    }
    memo.compound_inputs.insert_or_assign(&input, Estimate{stats, std::move(wanted)});
    return stats;
  }

  if (input.iterate) {
    // Nothing tells the number of rounds. This is the seed and one round over as many rows.
    const auto& recursion = *input.iterate;
    const QueryStats seed = EstimatePlan(*recursion.seed.input, *recursion.seed.plan, {}, memo);
    const QueryStats step = EstimatePlan(*recursion.step->input, *recursion.step->Plan(), {}, memo);
    stats.rows = seed.rows + step.rows;
    stats.base_rows = seed.base_rows + step.base_rows;
    memo.compound_inputs.insert_or_assign(&input, Estimate{stats, std::move(wanted)});
    return stats;
  }

  stats.rows = input.expected_rows.value_or(kDefaultUnknownRows);
  stats.base_rows = stats.rows;
  return stats;
}

// What is known to be unique after a stage that only computes columns. Most casts can make two values equal.
void KeepUnique(const BoundPlan& stage, std::vector<std::vector<size_t>>& unique) {
  std::erase_if(unique, [&](auto& columns) {
    for (auto& c : columns) {
      const auto at = std::ranges::find_if(stage.values, [&](const auto& value) {
        return value->op == Op::Column && value->column == c;
      });
      if (at == stage.values.end()) return true;
      c = at - stage.values.begin();
    }
    return false;
  });
}

// A window that numbers the rows of each partition makes them unique. A rank does so if no two of them are equal in
// its order.
void AddUniqueRanks(const BoundPlan& stage, std::vector<std::vector<size_t>>& unique) {
  if (!stage.window || !stage.window->pass_through.empty()) return unique.clear();
  const auto& window = *stage.window;
  std::vector<size_t> partition;
  for (const auto& key : window.keys) partition.push_back(key.column);
  const bool no_ties = std::ranges::any_of(unique, [&](const auto& columns) {
    return std::ranges::all_of(columns, [&](size_t c) { return std::ranges::find(partition, c) != partition.end(); });
  });
  partition.resize(window.partition_keys);
  for (size_t f = 0; f < window.functions.size(); ++f) {
    const auto op = window.functions[f].op;
    if (op != Op::RowNumber && !((op == Op::Rank || op == Op::DenseRank) && no_ties)) continue;
    unique.push_back(partition);
    unique.back().push_back(stage.schema.fields.size() - window.functions.size() + f);
  }
}

QueryStats EstimatePlan(const Input& input, const BoundPlan& plan, Columns wanted, EstimateMemo& memo) {
  detail::CheckStack();
  const PlanMemoKey key{&input, &plan};
  if (const auto* known = FindEstimate(memo.plans, key, wanted)) return *known;

  std::vector<const BoundPlan*> stages;
  for (const BoundPlan* cur = &plan; cur; cur = cur->upstream.get()) {
    stages.push_back(cur);
  }

  const BoundPlan* bottom = stages.back();
  Columns needed = wanted;
  for (const auto* stage : stages) needed = NeededFromInput(*stage, needed);
  std::optional<detail::ScanFilterEstimate> scan;
  std::optional<FewRows> seen, in_file;
  const bool in_memory = detail::IsInMemory(input);
  if (in_memory && memo.look) {
    auto bounds = needed;
    for (const auto& predicate : bottom->predicates)
      detail::VisitColumnRefs(*predicate, [&](size_t c) { Mark(bounds, c); });
    seen = LookAt(input, *bottom, bounds, needed);
    if (seen) scan = seen->stats;
  }
  if (input.scan && !in_memory) {
    auto bounds = needed;
    for (const auto& predicate : bottom->predicates)
      detail::VisitColumnRefs(*predicate, [&](size_t c) { Mark(bounds, c); });
    // A condition on a sum needs the largest value of its column; see RequiredGroupSize.
    if (bottom->aggregate && stages.size() > 1)
      for (const auto& predicate : stages[stages.size() - 2]->predicates)
        detail::VisitColumnRefs(*predicate, [&](size_t c) {
          if (c < bottom->keys.size()) return;
          const auto& value = *bottom->values[c - bottom->keys.size()];
          if (value.op == Op::Sum && value.left && value.left->op == Op::Column) Mark(bounds, value.left->column);
        });
    bounds.resize(input.schema.fields.size());
    scan = input.scan->EstimateScan(bottom->predicates, bounds);
    if (scan && memo.files && !bottom->predicates.empty()) in_file = LookInto(input, *bottom, *scan, *memo.files);
  }
  QueryStats stats = EstimateInput(input, scan, seen, std::move(needed), memo);
  const std::vector<ScanColumnStats> unknown;
  std::optional<double> having_cap;

  for (size_t rev = stages.size(); rev-- > 0;) {
    const BoundPlan& stage = *stages[rev];
    const bool is_bottom = (rev == stages.size() - 1);

    const auto& columns = is_bottom && scan ? scan->columns : unknown;
    const double before = stats.rows;
    ApplyPredicates(stats.rows, stage.predicates, columns);
    if (const auto& few = in_file ? in_file : seen; is_bottom && few && before > 0.0) {
      // The estimate stays unless the rows speak against it. For a few days of a calendar it is better than they are.
      const double guess = EstimatePredicateSelectivity(few->tried, before, columns);
      if (few->share && std::abs(guess - *few->share) > few->error) {
        stats.rows = before * *few->share * EstimatePredicateSelectivity(few->untried, before, columns);
        stats.seen = few->seen;
      }
      // The bounds are those of a few rows, so there can be others outside of them.
      stats.rows = ClampPositive(stats.rows, before);
    }
    if (having_cap) {
      stats.rows = std::min(stats.rows, *having_cap);
      having_cap.reset();
    }

    if (stage.single_row || stage.row_limit || stage.unnest || stage.host_groups || stage.aggregate || stage.ExtendsRows() || !stage.order.empty()) {
      stats.col_range.clear();
      stats.col_run.clear();
      if (stage.single_row || stage.unnest || stage.host_groups || (stage.aggregate && stage.keys.empty())) stats.col_most.clear();
      stats.looked_at = false;
    }

    if (stage.single_row) {
      stats.rows = 1.0;
      stats.base_rows = 1.0;
      stats.has_parquet_probe = false;
      continue;
    }

    if (stage.row_limit) {
      const double after_off = std::max(0.0, stats.rows - static_cast<double>(stage.row_offset));
      stats.rows = std::min(after_off, static_cast<double>(*stage.row_limit));
      stats.base_rows = std::min(stats.base_rows, stats.rows);
      stats.has_parquet_probe = false;
      continue;
    }

    if (stage.unnest) {
      // Nothing says how long the lists are.
      stats.rows *= kGuessedListLength;
      stats.base_rows *= kGuessedListLength;
      std::vector<std::optional<double>> ndv(stage.schema.fields.size());
      for (size_t i = 0; i < stage.unnest->outputs.size(); ++i)
        if (const auto& o = stage.unnest->outputs[i]; !o.elements && o.column < stats.col_ndv.size())
          ndv[i] = stats.col_ndv[o.column];
      stats.col_ndv = std::move(ndv);
      stats.unique.clear();
      stats.has_parquet_probe = false;
      continue;
    }

    if (stage.host_groups) {
      // Half of the rows, as for keys that nothing is known about.
      stats.rows = stage.host_groups->has_keys ? ClampPositive(stats.rows * 0.5, stats.rows) : 1.0;
      stats.base_rows = std::min(stats.base_rows, stats.rows);
      stats.col_ndv.assign(stage.schema.fields.size(), std::nullopt);
      stats.unique.clear();
      stats.has_parquet_probe = false;
      continue;
    }

    if (stage.ExtendsRows() || !stage.order.empty()) {
      if (stage.ExtendsRows()) {
        stats.col_ndv.resize(stage.schema.fields.size());
        stats.col_most.resize(stage.schema.fields.size());
        AddUniqueRanks(stage, stats.unique);
      }
      stats.has_parquet_probe = false;
      continue;
    }

    if (stage.aggregate) {
      stats.has_parquet_probe = false;
      if (stage.keys.empty()) {
        // Global ungrouped aggregate produces 1 row.
        stats.rows = 1.0;
        stats.base_rows = 1.0;
        stats.col_ndv.assign(stage.schema.fields.size(), 1.0);
        stats.unique.clear();
        continue;
      }
      double key_prod = 1.0;
      bool all_known = true;
      for (const auto& k : stage.keys) {
        if (!k) continue;
        if (k->op == Op::Literal || k->op == Op::TypedNull) continue;
        const auto* col = UnwrapLosslessCol(k.get());
        if (col && col->column < stats.col_ndv.size() && stats.col_ndv[col->column]) {
          key_prod = SafeProduct(key_prod, std::max(1.0, *stats.col_ndv[col->column]));
        } else {
          all_known = false;
        }
      }
      const double cap = 0.5;
      double group_rows = 0.0;
      if (stats.rows > 0.0) {
        const double default_groups = ClampPositive(stats.rows * cap, stats.rows);
        group_rows = all_known ? std::min(default_groups, key_prod) : default_groups;
        group_rows = ClampPositive(group_rows, stats.rows);
      }
      if (rev > 0 && group_rows > 0.0) {
        Int128 required = 1;
        for (const auto& pred : stages[rev - 1]->predicates)
          required = std::max(required, RequiredGroupSize(*pred, stage, columns));
        if (required > 1) {
          // Model positive group sizes as geometric with mean input_rows / groups.
          // The fraction reaching k rows is (1 - 1/mean)^(k-1). Cap the next
          // stage's estimate so we don't count the same restriction twice.
          const double fraction = std::pow(1.0 - group_rows / stats.rows, static_cast<double>(required - 1));
          having_cap = ClampPositive(group_rows * fraction, group_rows);
        } else if (is_bottom && input.scan && !scan) {
          // A row-count-only scan (Vortex) cannot tell us how much one row
          // contributes. Give a positive SUM threshold its own selectivity:
          // the usual range estimate budgets a third of all keys for the
          // next join. Low thresholds or skew can admit many more groups.
          const auto sum = detail::SumFilter::Bind(stage, stages[rev - 1]);
          if (sum && sum->constant > 0 && !sum->Accepts(0))
            having_cap = ClampPositive(group_rows * kDefaultHavingSumSel, group_rows);
        }
      }
      std::vector<std::optional<double>> next_ndv(stage.schema.fields.size(), std::nullopt);
      std::vector<std::optional<double>> next_most(next_ndv.size());
      for (size_t i = 0; i < stage.keys.size() && i < next_ndv.size(); ++i) {
        const auto* col = UnwrapLosslessCol(stage.keys[i].get());
        if (col && col->column < stats.col_most.size()) next_most[i] = stats.col_most[col->column];
        if (col && col->column < stats.col_ndv.size() && stats.col_ndv[col->column]) {
          next_ndv[i] = std::min(group_rows, *stats.col_ndv[col->column]);
        } else if (group_rows > 0.0) {
          next_ndv[i] = group_rows;
        }
      }
      stats.unique.assign(1, {});
      for (size_t i = 0; i < stage.keys.size(); ++i) stats.unique[0].push_back(i);
      stats.rows = group_rows;
      stats.base_rows = group_rows;
      stats.col_ndv = std::move(next_ndv);
      stats.col_most = std::move(next_most);
      continue;
    }

    // Project / Select stage: propagate column NDV through column passthroughs.
    std::vector<std::optional<double>> next_ndv(stage.values.size(), std::nullopt);
    std::vector<std::optional<std::pair<double, double>>> next_range(stats.col_range.empty() ? 0 : stage.values.size());
    std::vector<std::optional<double>> next_run(stats.col_run.empty() ? 0 : stage.values.size());
    std::vector<std::optional<double>> next_most(stats.col_most.empty() ? 0 : stage.values.size());
    for (size_t i = 0; i < stage.values.size(); ++i) {
      const auto* col = UnwrapLosslessCol(stage.values[i].get());
      if (col && col->column < stats.col_ndv.size()) {
        next_ndv[i] = stats.col_ndv[col->column];
      }
      if (col && col->op == Op::Column && col->column < stats.col_range.size()) next_range[i] = stats.col_range[col->column];
      if (col && col->op == Op::Column && col->column < stats.col_run.size()) next_run[i] = stats.col_run[col->column];
      if (col && col->op == Op::Column && col->column < stats.col_most.size()) next_most[i] = stats.col_most[col->column];
    }
    stats.col_ndv = std::move(next_ndv);
    stats.col_range = std::move(next_range);
    stats.col_run = std::move(next_run);
    stats.col_most = std::move(next_most);
    KeepUnique(stage, stats.unique);
  }

  memo.plans.insert_or_assign(key, Estimate{stats, std::move(wanted)});
  return stats;
}

}  // namespace

std::pair<std::optional<double>, std::optional<double>> NdvOfKeys(const QueryStats& left, size_t left_column, const QueryStats& right, size_t right_column) {
  const auto known = [](const std::vector<std::optional<double>>& values, size_t c) { return c < values.size() ? values[c] : std::nullopt; };
  const auto l = known(left.col_ndv, left_column), r = known(right.col_ndv, right_column);
  const auto most_l = known(left.col_most, left_column), most_r = known(right.col_most, right_column);
  if (!most_l && !most_r) return {l, r};
  // What EstimateEquiJoinCardinality takes for a column of which nobody knows anything.
  const double unknown = std::max(1.0, std::min(left.base_rows, right.base_rows));
  const double ndv_l = l.value_or(r.value_or(unknown)), ndv_r = r.value_or(l.value_or(unknown));
  return {std::min(ndv_l, most_l.value_or(ndv_l)), std::min(ndv_r, most_r.value_or(ndv_r))};
}

JoinCardEstimate EstimateEquiJoinCardinality(
    double left_rows, double left_base_rows,
    double right_rows, double right_base_rows,
    const std::vector<std::pair<std::optional<double>, std::optional<double>>>& key_ndvs) {
  if (key_ndvs.empty()) {
    return {SafeProduct(left_rows, right_rows), SafeProduct(left_base_rows, right_base_rows)};
  }
  const double lb = std::min(kMaxEstimate, std::max(1.0, left_base_rows));
  const double rb = std::min(kMaxEstimate, std::max(1.0, right_base_rows));
  // One key has no more values than its side has rows. Several keys together can have more than a side with a few rows shows, but no more than
  // the larger side has rows.
  const double most_l = key_ndvs.size() > 1 ? std::max(lb, rb) : lb, most_r = key_ndvs.size() > 1 ? most_l : rb;
  double prod_l = 1.0;
  double prod_r = 1.0;
  for (const auto& [nl, nr] : key_ndvs) {
    if (nl && nr) {
      prod_l = SafeProduct(prod_l, std::max(1.0, *nl));
      prod_r = SafeProduct(prod_r, std::max(1.0, *nr));
    } else if (nl) {
      const double d = std::max(1.0, *nl);
      prod_l = SafeProduct(prod_l, d);
      prod_r = SafeProduct(prod_r, std::min(rb, d));
    } else if (nr) {
      const double d = std::max(1.0, *nr);
      prod_l = SafeProduct(prod_l, std::min(lb, d));
      prod_r = SafeProduct(prod_r, d);
    } else {
      const double d = std::max(1.0, std::min(lb, rb));
      prod_l = SafeProduct(prod_l, d);
      prod_r = SafeProduct(prod_r, d);
    }
    prod_l = std::min(prod_l, most_l);
    prod_r = std::min(prod_r, most_r);
  }
  const double denom = std::max({1.0, prod_l, prod_r});
  const double base_prod = SafeProduct(left_base_rows, right_base_rows);
  const double out_base = (left_base_rows <= 0.0 || right_base_rows <= 0.0)
                              ? 0.0
                              : ClampPositive(base_prod / denom, base_prod);
  if (left_rows <= 0.0 || right_rows <= 0.0) {
    return {0.0, out_base};
  }
  const double row_prod = SafeProduct(left_rows, right_rows);
  const double out_rows = ClampPositive(row_prod / denom, row_prod);
  return {out_rows, out_base};
}

QueryStats EstimateQueryStats(const Query& query, std::span<const std::string> columns, bool look, FileLooks* files) {
  const auto& data = detail::QueryAccess::Data(query);
  const auto& plan = *data.Plan();
  const auto& fields = plan.schema.fields;
  Columns wanted;
  for (const auto& name : columns)
    if (const auto field = std::ranges::find(fields, name, &Field::name); field != fields.end())
      Mark(wanted, field - fields.begin());
  EstimateMemo memo;
  memo.look = look;
  memo.files = files;
  return EstimatePlan(*data.input, plan, std::move(wanted), memo);
}

std::optional<double> CountValues(const Query& query, const std::string& column, FileLooks& looks) {
  const auto& data = detail::QueryAccess::Data(query);
  const auto& fields = data.plan->schema.fields;
  auto c = static_cast<size_t>(std::ranges::find(fields, column, &Field::name) - fields.begin());
  if (c == fields.size()) return {};
  for (const auto* stage = data.plan.get(); stage; stage = stage->upstream.get()) {
    if (stage->aggregate || stage->distinct != BoundPlan::Distinct::None || stage->ExtendsRows() || stage->single_row || stage->row_limit) return {};
    if (!stage->order.empty()) continue;
    if (stage->values[c]->op != Op::Column) return {};
    c = stage->values[c]->column;
  }
  const auto& input = *data.input;
  const bool in_memory = detail::IsInMemory(input);
  const auto& type = input.schema.fields[c].type;
  if (type.is_nested() || type == Type::Boolean || (!in_memory && !input.scan)) return {};
  constexpr uint32_t kRows = 8192;
  Columns wanted(input.schema.fields.size());
  wanted[c] = true;
  if (!in_memory) {
    const auto known = std::ranges::find_if(looks.values, [&](const auto& one) { return one.scan == input.scan && one.column == c; });
    if (known != looks.values.end()) return known->count;
  }
  std::optional<double> out;
  try {
    std::pmr::monotonic_buffer_resource memory;
    ValueCount values(&memory, kRows);
    uint64_t text = 0;
    if (in_memory) {
      const auto all = detail::RowsInMemory(input);
      std::vector<uint64_t> begins(kPieces);
      for (uint64_t piece = 0; piece < kPieces; ++piece) begins[piece] = all * piece / kPieces;
      const auto add = [&](size_t piece, std::span<const detail::Column> columns, uint64_t row, uint64_t rows) {
        if (text <= kMostText) values.Add(type, columns[c], piece, row, rows, text);
      };
      const bool looked = detail::VisitSomeRows(input, wanted, begins, kRows / kPieces, add);
      if (looked && text <= kMostText) out = values.Values(static_cast<double>(all));
    } else if (const auto all = input.scan->EstimatedRows(); all && looks.values.size() < FileLooks::kMostValues) {
      const auto places = input.scan->ReadSome(wanted, {}, kRows / 8, MemoryOfFileLook().load(std::memory_order_relaxed));
      for (size_t piece = 0; piece < places.size() && text <= kMostText; ++piece) values.Add(type, places[piece].columns[c], piece, 0, places[piece].rows, text);
      if (places.size() > 1 && text <= kMostText) out = values.Values(static_cast<double>(*all));
    }
  } catch (const std::exception&) {
    out.reset();  // If it matters, the query fails by itself.
  }
  if (!in_memory) looks.values.push_back({input.scan, c, out});
  return out;
}

std::atomic<uint64_t>& RowsWorthAFileLook() {
  static std::atomic<uint64_t> rows{10'000'000};
  return rows;
}

std::atomic<uint64_t>& MemoryOfFileLook() {
  static std::atomic<uint64_t> bytes{64 << 20};
  return bytes;
}

std::atomic<uint64_t>& RowsWorthALook() {
  static std::atomic<uint64_t> rows{1000000};
  return rows;
}

double EstimateShare(const detail::ScanPlan& scan, std::span<const std::shared_ptr<const BoundExpr>> own,
                     std::span<const std::shared_ptr<const BoundExpr>> conditions) {
  std::vector<std::shared_ptr<const BoundExpr>> all(own.begin(), own.end());
  all.insert(all.end(), conditions.begin(), conditions.end());
  std::vector<const BoundExpr*> parts;
  for (const auto& condition : conditions) FlattenAnd(*condition, parts);
  // The bounds of a column do not help here. A few outliers are enough to put the 99th percentile next to the smallest value.
  const double guess = EstimatePredicateSelectivity(parts, 0, {});
  const std::vector<bool> no_columns(scan.schema().fields.size());
  const auto after = scan.EstimateScan(all, no_columns);
  if (!after) return guess;
  const auto before = own.empty() ? after->total_rows : scan.EstimateScan(own, no_columns)->surviving_rows;
  return guess * static_cast<double>(after->surviving_rows) / std::max(1.0, static_cast<double>(before));
}

double EstimateCardinality(const Query& query) {
  return EstimateQueryStats(query).rows;
}

struct PartEstimates::Known { EstimateMemo memo; };
PartEstimates::PartEstimates() : known_(std::make_unique<Known>()) {}
PartEstimates::~PartEstimates() = default;
double PartEstimates::RowsOf(const Input& input, const BoundPlan& plan) { return EstimatePlan(input, plan, {}, known_->memo).rows; }

}  // namespace quixote::sql
