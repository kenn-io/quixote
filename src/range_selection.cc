// SPDX-License-Identifier: MIT
#include "scan_predicate.h"
#include <algorithm>
#include <bit>
#include <cstring>
#include <utility>
#include "string_ops.h"
#include "vendor/arrow/bit_util.h"
#include "quixote/error.h"

namespace quixote::detail {
namespace {
bool AddComparison(const BoundExpr& expr, std::span<const Column> input, uint64_t begin,
                   FilterRanges& ranges, std::array<size_t, 4>& indices) {
  if (expr.op == Op::And) {
    return AddComparison(*expr.left, input, begin, ranges, indices) &&
           AddComparison(*expr.right, input, begin, ranges, indices);
  }
  auto unwrap_col = [](const BoundExpr* e) -> const BoundExpr* {
    if (e && e->op == Op::Cast && e->type == Type::Int64 &&
        e->left->type == Type::Int32 && e->left->op == Op::Column) return e->left.get();
    return e;
  };
  auto unwrap_lit = [](const BoundExpr& e) -> const BoundExpr& {
    // Integer literals enter both public APIs as Int64. An explicit Int32 cast
    // is exact when its literal fits the physical lane, checked below.
    if (e.op == Op::Cast && e.type == Type::Int32 && e.left->type == Type::Int64) return *e.left;
    return e;
  };
  auto extract_bound = [](const BoundExpr& column, const Column& data, const BoundExpr& literal,
                          bool allow_int64, unsigned& width, Int128& bound) -> bool {
    if (literal.op != Op::Literal) return false;
    if (column.type == Type::Int32 || column.type == Type::Date32 || column.type.id() == TypeId::kTime32) {
      width = 4;
      bound = literal.value;
      return true;
    }
    if (allow_int64 && (column.type == Type::Int64 || column.type == Type::Date64() ||
                        column.type.id() == TypeId::Timestamp || column.type.id() == TypeId::kTime64)) {
      width = 8;
      bound = literal.value;
      return true;
    }
    if (column.type.id() == TypeId::Decimal128 && data.value_width) {
      width = data.value_width;
      bound = literal.decimal;
      int delta = column.type.scale() - literal.type.scale();
      return delta >= 0 && !__builtin_mul_overflow(bound, DecimalPower(delta), &bound);
    }
    return false;
  };
  auto apply_range = [&](size_t col_index, const Column& data, unsigned width, Int128 min, Int128 max,
                         Int128 lo, Int128 hi) -> bool {
    if (lo > hi) { lo = 1; hi = 0; }
    size_t i = 0;
    while (i < ranges.size && indices[i] != col_index) ++i;
    if (i == ranges.size) {
      if (i == indices.size()) return false;
      indices[i] = col_index;
      auto offset = begin + data.offset;
      ranges.columns[i] = {data.values.data() + offset * width,
          data.validity.size() ? reinterpret_cast<const uint8_t*>(data.validity.data()) : nullptr,
          offset, width, static_cast<int64_t>(min), static_cast<int64_t>(max)};
      ++ranges.size;
    }
    auto& range = ranges.columns[i];
    range.lower = std::max(range.lower, static_cast<int64_t>(lo));
    range.upper = std::min(range.upper, static_cast<int64_t>(hi));
    return true;
  };
  if (expr.op == Op::Between) {
    if (!expr.left || !expr.right || !expr.otherwise) return false;
    const auto* col = unwrap_col(expr.left.get());
    if (!col || col->op != Op::Column) return false;
    const auto& data = input[col->column];
    unsigned width = 0, hi_width = 0;
    Int128 lo_bound = 0, hi_bound = 0;
    if (!extract_bound(*col, data, unwrap_lit(*expr.right), true, width, lo_bound) ||
        !extract_bound(*col, data, unwrap_lit(*expr.otherwise), true, hi_width, hi_bound))
      return false;
    const Int128 min = width == 4 ? INT32_MIN : INT64_MIN;
    const Int128 max = width == 4 ? INT32_MAX : INT64_MAX;
    // Leave out-of-range literals to the expression evaluator, including cast errors.
    if (lo_bound < min || lo_bound > max || hi_bound < min || hi_bound > max) return false;
    if (expr.value && lo_bound > hi_bound) std::swap(lo_bound, hi_bound);
    return apply_range(col->column, data, width, min, max, lo_bound, hi_bound);
  }
  if (expr.op != Op::Less && expr.op != Op::LessEqual && expr.op != Op::Equal) return false;
  const auto* lhs_col = unwrap_col(expr.left.get());
  const auto* rhs_col = unwrap_col(expr.right.get());
  const bool reversed = rhs_col && rhs_col->op == Op::Column;
  const auto* col = reversed ? rhs_col : lhs_col;
  const auto& operand = reversed ? *expr.left : *expr.right;
  if (!col || col->op != Op::Column) return false;
  const auto& data = input[col->column];
  unsigned width = 0;
  Int128 bound = 0;
  if (!extract_bound(*col, data, unwrap_lit(operand), false, width, bound)) return false;
  const Int128 min = width == 4 ? INT32_MIN : INT64_MIN;
  const Int128 max = width == 4 ? INT32_MAX : INT64_MAX;
  // Leave out-of-range literals to the expression evaluator, including cast errors.
  if (bound < min || bound > max) return false;
  Int128 lo = min, hi = max;
  if (expr.op == Op::Equal) lo = hi = bound;
  else if (reversed) lo = bound + (expr.op == Op::Less);
  else hi = bound - (expr.op == Op::Less);
  return apply_range(col->column, data, width, min, max, lo, hi);
}
}

std::optional<StringPredicate> StringPredicate::Bind(const BoundExpr& predicate) {
  const auto* e = &predicate;
  bool negate = false;
  while (e->op == Op::Not) {
    negate = !negate;
    e = e->left.get();
  }
  if (!e->left) return {};
  auto* column = e->left.get();
  StringPredicate result{e, 0, negate};
  switch (e->op) {
    case Op::Equal: case Op::NotEqual: {
      auto* literal = e->right.get();
      if (column->op == Op::Literal) std::swap(column, literal);
      if (literal->op != Op::Literal) return {};
      if (literal->text.empty()) result.require_empty = (e->op == Op::Equal) != negate;
      break;
    }
    case Op::IsIn: case Op::StartsWith: case Op::EndsWith: case Op::Contains: case Op::Like: break;
    default: return {};
  }
  if (column->op != Op::Column || !column->type.is_text()) return {};
  result.column = column->column;
  if (e->op == Op::Like) result.literals = LikeLiterals::Parse(e->text);
  if (e->op == Op::Contains) result.literals.first = e->text;
  if (!result.literals.first.empty()) result.search = NativeLiteralSearch();
  return result;
}

bool StringPredicate::Matches(std::string_view text) const {
  if (search) return literals.Matches(text, search) != negate;
  bool match;
  switch (expr->op) {
    case Op::Equal: case Op::NotEqual:
      match = text == (expr->right->op == Op::Literal ? expr->right : expr->left)->text;
      if (expr->op == Op::NotEqual) match = !match;
      break;
    case Op::IsIn:
      match = std::ranges::binary_search(expr->membership->strings, text);
      if (!match && expr->membership->has_null) return false;
      break;
    case Op::StartsWith: match = text.starts_with(expr->text); break;
    case Op::EndsWith: match = text.ends_with(expr->text); break;
    case Op::Contains: match = ContainsString(text, expr->text, NativeByteSearch()); break;
    case Op::Like: match = LikeString(text, expr->text, NativeByteSearch()); break;
    default: throw EngineError(ErrorCode::Internal, "invalid dictionary predicate");
  }
  return match != negate;
}

// An AND evaluates both arms on every input row. Splitting it into filters
// evaluates later arms on survivors only, so keep checked expressions intact.
bool IsNonThrowingScanExpr(const BoundExpr& e) {
  switch (e.op) {
    case Op::Column: case Op::Literal: case Op::TypedNull: return true;
    case Op::Cast: {
      const auto from = e.left->type, to = e.type;
      auto int_digits = [](Type t) {
        return t.integer_bits() == 64 ? (t.is_unsigned_integer() ? 20 : 19)
             : t.integer_bits() == 32 ? 10
             : t.integer_bits() == 16 ? 5 : 3;
      };
      if (e.left->op == Op::Column &&
          ((from == Type::Float32 && to == Type::Float64) ||
           (from.integer_bits() && to.integer_bits() &&
            ((from.is_unsigned_integer() == to.is_unsigned_integer() && to.integer_bits() >= from.integer_bits()) ||
             (!to.is_unsigned_integer() && to.integer_bits() > from.integer_bits()))) ||
           (from.integer_bits() && to.id() == TypeId::Decimal128 && !to.scale() &&
            to.precision() >= int_digits(from)))) {
        return true;
      }
      return to == Type::Int32 && e.left->op == Op::Literal && from == Type::Int64 &&
             e.left->value >= INT32_MIN && e.left->value <= INT32_MAX;
    }
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: case Op::IsDistinctFrom:
    case Op::And: case Op::Or: case Op::Not: case Op::IsNull: case Op::IsNotNull:
    case Op::StartsWith: case Op::EndsWith: case Op::Contains: case Op::Like: case Op::IsIn:
      return IsNonThrowingScanExpr(*e.left) && (!e.right || IsNonThrowingScanExpr(*e.right));
    case Op::Between:
      return IsNonThrowingScanExpr(*e.left) && IsNonThrowingScanExpr(*e.right) && IsNonThrowingScanExpr(*e.otherwise);
    // ConcatWs is absent, like Concat: a row whose result passes the offset width fails.
    case Op::InExprs:
      return IsNonThrowingScanExpr(*e.left) &&
             std::ranges::all_of(e.fields, [](const auto& f) { return IsNonThrowingScanExpr(*f); });
    case Op::SimpleCase:
      return IsNonThrowingScanExpr(*e.left) && IsNonThrowingScanExpr(*e.otherwise) &&
             std::ranges::all_of(e.fields, [](const auto& f) { return IsNonThrowingScanExpr(*f); });
    default: return false;
  }
}

namespace {
// For (key = a AND ...) OR (key = b AND ...), reject other keys before
// evaluating the remaining expressions. Keep the full predicate on survivors.
std::shared_ptr<const BoundExpr> CommonStringKeys(const BoundExpr& disjunction) {
  std::shared_ptr<const BoundExpr> key;
  InList list;
  auto visit = [&](auto&& self, const BoundExpr& branch) -> bool {
    if (branch.op == Op::Or) return self(self, *branch.left) && self(self, *branch.right);
    if (branch.op != Op::And) return false;
    auto term = branch.left.get();
    while (term->op == Op::And) term = term->left.get();
    if (term->op != Op::Equal) return false;
    auto column = term->left;
    auto literal = term->right;
    if (column->op == Op::Literal) std::swap(column, literal);
    if (column->op != Op::Column || !column->type.is_text() || literal->op != Op::Literal ||
        (key && key->column != column->column)) return false;
    key = column;
    list.strings.push_back(literal->text);
    return true;
  };
  if (!visit(visit, disjunction)) return {};
  std::ranges::sort(list.strings);
  list.strings.erase(std::unique(list.strings.begin(), list.strings.end()), list.strings.end());
  auto filter = std::make_shared<BoundExpr>(BoundExpr{Op::IsIn, Type::Boolean, key->nullable});
  filter->left = std::move(key);
  filter->membership = std::make_shared<InList>(std::move(list));
  return filter;
}

void SplitBooleanPredicates(BoundPlan& plan) {
  auto split = [](const auto& expr) {
    return (expr->op == Op::And || expr->op == Op::Or) && IsNonThrowingScanExpr(*expr);
  };
  if (std::ranges::none_of(plan.predicates, split)) return;
  auto predicates = std::move(plan.predicates);
  plan.predicates.clear();
  auto append = [&](auto&& self, const auto& expr) -> void {
    if (expr->op == Op::And) {
      self(self, expr->left);
      self(self, expr->right);
    } else {
      if (expr->op == Op::Or) {
        if (auto keys = CommonStringKeys(*expr)) plan.predicates.push_back(std::move(keys));
      }
      plan.predicates.push_back(expr);
    }
  };
  for (const auto& expr : predicates) {
    if (!split(expr)) {
      plan.predicates.push_back(expr);
      continue;
    }
    auto begin = plan.predicates.size();
    append(append, expr);
    std::stable_partition(plan.predicates.begin() + begin, plan.predicates.end(),
        [](const auto& term) { return StringPredicate::Bind(*term).has_value(); });
  }
}
}

void SplitScanConjunctions(BoundPlan& plan) {
  SplitBooleanPredicates(plan);
  // SQL can already have split the conjunction. Put a negated search last
  // before assigning filter slots so a positive search can exclude its pages.
  // Only reorder simple string terms that cannot raise evaluation errors.
  auto& terms = plan.predicates;
  if (terms.size() < 2) return;
  auto negative = terms.end();
  bool positive = false;
  for (auto it = terms.begin(); it != terms.end(); ++it) {
    auto p = StringPredicate::Bind(**it);
    if (!p) return;
    if (p->search && p->negate) negative = it;
    if (p->search && !p->negate) positive = true;
  }
  if (positive && negative != terms.end()) std::rotate(negative, negative + 1, terms.end());
}

std::optional<size_t> SelectColumnPairs(const BoundExpr& expr, std::span<const Column> input,
    uint64_t begin, uint64_t count, std::span<uint32_t> output, bool all_rows) {
  // A comparison with an integer literal often widens a small flag column.
  // Compare in the promoted type without materializing the cast or narrowing
  // an out-of-range literal. Earlier range filters can leave sparse positions.
  if (expr.op == Op::Equal || expr.op == Op::NotEqual) {
    auto* field = expr.left.get();
    auto* literal = expr.right.get();
    if (field->op == Op::Literal) std::swap(field, literal);
    if (field->op == Op::Cast && (field->type == Type::Int32 || field->type == Type::Int64) &&
        field->left->op == Op::Column && literal->op == Op::Literal && literal->type == field->type &&
        (field->left->type == Type::Int8 || field->left->type == Type::Int16)) {
      const auto& column = input[field->left->column];
      const auto* valid = column.validity.size() ?
          reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
      auto select = [&]<class T>() {
        size_t used = 0;
        for (size_t i = 0; i < output.size(); ++i) {
          const auto row = all_rows ? static_cast<uint32_t>(i) : output[i];
          const auto index = column.offset + begin + row;
          if (valid && !bits::GetBit(valid, index)) continue;
          T value;
          std::memcpy(&value, column.values.data() + index * sizeof(T), sizeof(T));
          output[used] = row;
          used += (value == literal->value) == (expr.op == Op::Equal);
        }
        return used;
      };
      return field->left->type == Type::Int8 ? select.template operator()<int8_t>() :
                                             select.template operator()<int16_t>();
    }
  }
  struct Pair {
    const Column *a, *b;
    unsigned width;
    bool less, invert;
  };
  std::array<Pair, 4> pairs;
  size_t size = 0;
  auto bind = [&](auto&& self, const BoundExpr& e) -> bool {
    if (e.op == Op::And) return self(self, *e.left) && self(self, *e.right);
    if (size == pairs.size() || (e.op != Op::Less && e.op != Op::LessEqual &&
        e.op != Op::Equal && e.op != Op::NotEqual)) return false;
    if (e.left->op != Op::Column || e.right->op != Op::Column) return false;
    auto type = e.left->type;
    if (type != Type::Int32 && type != Type::Date32 && type != Type::Int64) return false;
    const auto* a = &input[e.left->column];
    const auto* b = &input[e.right->column];
    if (e.op == Op::LessEqual) std::swap(a,b);
    pairs[size++] = {a, b, type == Type::Int64 ? 8u : 4u, e.op == Op::Less || e.op == Op::LessEqual,
                     e.op == Op::NotEqual || e.op == Op::LessEqual};
    return true;
  };
  if (!bind(bind, expr)) return {};
  size_t used = 0, read = 0;
  for (uint64_t row = 0; row < count; row += 64) {
    unsigned n = std::min<uint64_t>(64, count - row);
    uint64_t mask = UINT64_MAX >> (64 - n);
    if (!all_rows) {
      mask = 0;
      while (read < output.size() && output[read] < row + n)
        mask |= uint64_t{1} << (output[read++] - row);
    }
    for (const auto& pair : std::span(pairs).first(size)) {
      if (!mask) break;
      auto a = pair.a->offset + begin + row, b = pair.b->offset + begin + row;
      uint64_t bits = PairMask(pair.a->values.data() + a * pair.width,
          pair.b->values.data() + b * pair.width, pair.width, n, pair.less);
      mask &= pair.invert ? ~bits : bits;
      if (pair.a->validity.size())
        mask &= ValidityMask(reinterpret_cast<const uint8_t*>(pair.a->validity.data()), a, n);
      if (pair.b->validity.size())
        mask &= ValidityMask(reinterpret_cast<const uint8_t*>(pair.b->validity.data()), b, n);
    }
    while (mask) {
      output[used++] = row + std::countr_zero(mask);
      mask &= mask - 1;
    }
  }
  return used;
}

FilterRanges BindScanRanges(std::span<const std::shared_ptr<const BoundExpr>> predicates,
                        std::span<const Column> input, uint64_t begin) {
  FilterRanges ranges;
  std::array<size_t, 4> indices{};
  for (const auto& expr : predicates) {
    // An AND with an unsupported sibling must still evaluate the entire
    // expression, including any arithmetic errors, on its original input.
    if (expr->op == Op::And) {
      auto trial = ranges;
      if (!AddComparison(*expr, input, begin, trial, indices)) break;
      ranges = trial;
    } else if (!AddComparison(*expr, input, begin, ranges, indices)) break;
    ++ranges.predicates;
  }
  return ranges;
}
FilterRanges BindRanges(const BoundPlan& plan, std::span<const Column> input, uint64_t begin) {
  return BindScanRanges(plan.predicates, input, begin);
}
}
