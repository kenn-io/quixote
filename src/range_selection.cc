// SPDX-License-Identifier: MIT
#include "scan_predicate.h"
#include "kernels_ext.h"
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
  CheckStack();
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
                        column.type.has_unit())) {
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
  const bool ignore_case = e->op == Op::Like && e->value;
  if (e->op == Op::Like) result.literals = LikeLiterals::Parse(e->text, ignore_case);
  if (e->op == Op::Contains) result.literals.first = e->text;
  if (!result.literals.first.empty()) result.search = NativeLiteralSearch(ignore_case);
  return result;
}

bool StringPredicate::Matches(std::string_view text) const {
  if (search)
    return (expr->value ? literals.MatchesIgnoringCase(text, search) : literals.Matches(text, search)) != negate;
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
    case Op::Like:
      match = expr->value ? ILikeString(text, expr->text) : LikeString(text, expr->text, NativeByteSearch());
      break;
    default: throw EngineError(ErrorCode::Internal, "invalid dictionary predicate");
  }
  return match != negate;
}

bool TakesPart(Op op) {
  return op == Op::Substr || op == Op::Slice || op == Op::Left || op == Op::Right || op == Op::Trim ||
         op == Op::LTrim || op == Op::RTrim;
}

// An AND evaluates both arms on every input row. Splitting it into filters
// evaluates later arms on survivors only, so keep checked expressions intact.
bool IsNonThrowingScanExpr(const BoundExpr& e, Overflow overflow) {
  CheckStack();
  // A part of a column is no longer than all of it, so it fits wherever the column does. A literal is there once,
  // also inside a CASE, and could have a part for each row. Lower and Upper can give letters that take more bytes.
  if (TakesPart(e.op))
    return (e.left->op == Op::Column || TakesPart(e.left->op)) && IsNonThrowingScanExpr(*e.left, overflow) &&
           (!e.right || IsNonThrowingScanExpr(*e.right, overflow)) && (!e.otherwise || IsNonThrowingScanExpr(*e.otherwise, overflow));
  switch (e.op) {
    case Op::Column: case Op::Literal: case Op::TypedNull: case Op::Unreadable: return true;
    // Its last step gives NULL where it fails.
    case Op::LookUpKey: return IsNonThrowingScanExpr(*e.left->left, overflow) && (!e.left->right || IsNonThrowingScanExpr(*e.left->right, overflow));
    // These fail for some types and operands only.
    case Op::Cast: case Op::Add: case Op::Subtract: case Op::Multiply: case Op::Divide: case Op::IntDivide:
    case Op::Modulo: case Op::Negate: case Op::Abs: case Op::DateAddInterval: case Op::DateAddDays:
      return !OperatorCanFail(e, overflow) && IsNonThrowingScanExpr(*e.left, overflow) && (!e.right || IsNonThrowingScanExpr(*e.right, overflow));
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: case Op::IsDistinctFrom:
    case Op::And: case Op::Or: case Op::Not: case Op::IsNull: case Op::IsNotNull:
    case Op::StartsWith: case Op::EndsWith: case Op::Contains: case Op::Like: case Op::IsIn:
      return IsNonThrowingScanExpr(*e.left, overflow) && (!e.right || IsNonThrowingScanExpr(*e.right, overflow));
    // ShiftLeft, Gcd and Lcm are absent: a result can leave the type.
    case Op::BitwiseAnd: case Op::BitwiseOr: case Op::BitwiseXor: case Op::BitwiseNot: case Op::ShiftRight:
    case Op::MathFunction: case Op::Atan2: case Op::IsNan: case Op::IsInfinite: case Op::IsFinite:
      return IsNonThrowingScanExpr(*e.left, overflow) && (!e.right || IsNonThrowingScanExpr(*e.right, overflow));
    case Op::Between:
      return IsNonThrowingScanExpr(*e.left, overflow) && IsNonThrowingScanExpr(*e.right, overflow) && IsNonThrowingScanExpr(*e.otherwise, overflow);
    // ConcatWs is absent, like Concat: a row whose result passes the offset width fails.
    case Op::InExprs:
      return IsNonThrowingScanExpr(*e.left, overflow) &&
             std::ranges::all_of(e.fields, [&](const auto& f) { return IsNonThrowingScanExpr(*f, overflow); });
    // Decimals of other scales can become too large.
    case Op::IfElse:
      return (e.type.id() != TypeId::Decimal128 || (e.right->type == e.type && e.otherwise->type == e.type)) &&
             IsNonThrowingScanExpr(*e.left, overflow) && IsNonThrowingScanExpr(*e.right, overflow) && IsNonThrowingScanExpr(*e.otherwise, overflow);
    // The same is true of these, which give one of their operands. Nested values can need more than that.
    case Op::Coalesce: case Op::Greatest: case Op::Least: case Op::NullIf:
      return !e.left->type.is_nested() && (e.type.id() != TypeId::Decimal128 || (e.left->type == e.type && (e.op == Op::NullIf || e.right->type == e.type))) &&
             IsNonThrowingScanExpr(*e.left, overflow) && IsNonThrowingScanExpr(*e.right, overflow);
    case Op::SimpleCase:
      return IsNonThrowingScanExpr(*e.left, overflow) && IsNonThrowingScanExpr(*e.otherwise, overflow) &&
             std::ranges::all_of(e.fields, [&](const auto& f) { return IsNonThrowingScanExpr(*f, overflow); });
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
    CheckStack();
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
    CheckStack();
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

namespace {
using Condition = std::shared_ptr<const BoundExpr>;

// A comparison of a column of integers, dates or times with constants, or a test for NULL: one tight loop, and next to
// nothing for a row. Decimals, floating-point numbers and arithmetic are not: a remainder takes longer than a function
// of a short text.
bool IsSimple(const BoundExpr& e) {
  CheckStack();
  const auto number = [](const auto& side) {
    const auto t = side ? side->type : Type::Int64;
    return !side || ((side->op == Op::Literal || side->op == Op::Column) &&
        (t.integer_bits() || t == Type::Boolean || t.is_date() || t.id() == TypeId::Timestamp || t.id() == TypeId::kTime64 || t.is_duration()));
  };
  switch (e.op) {
    case Op::And: return IsSimple(*e.left) && IsSimple(*e.right);
    case Op::IsNull: case Op::IsNotNull: return e.left->op == Op::Column;
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: case Op::Between:
      return number(e.left) && number(e.right) && number(e.otherwise);
    default: return false;
  }
}

// Whether each row costs so much that a simple condition is always worth its place before this one: a function that
// goes row by row, a regular expression or a search in a text.
bool IsCostly(const BoundExpr& e) {
  CheckStack();
  if (const auto text = StringPredicate::Bind(e)) return text->search;
  const auto part = [](const auto& p) { return p && IsCostly(*p); };
  return e.regex || !RunsInBlocks(e.op) || part(e.left) || part(e.right) || part(e.otherwise) ||
         std::ranges::any_of(e.fields, part);
}

// Moves the simple conditions that come after a costly one to the place before it. False if there is none.
bool MoveSimpleOnes(std::span<Condition> conditions) {
  const auto simple = [](const auto& e) { return IsSimple(*e); };
  auto end = conditions.end();
  while (end != conditions.begin() && !simple(end[-1])) --end;
  const auto costly = std::find_if(conditions.begin(), end, [](const auto& e) { return IsCostly(*e); });
  if (costly == end) return false;
  std::stable_partition(costly, end, simple);
  return true;
}
}  // namespace

Condition AllOf(std::span<const Condition> parts) {
  if (parts.size() == 1) return parts.front();
  const auto half = parts.size() / 2;
  const auto left = AllOf(parts.first(half)), right = AllOf(parts.subspan(half));
  auto both = std::make_shared<BoundExpr>(BoundExpr{Op::And, Type::Boolean, left->nullable || right->nullable});
  both->left = left;
  both->right = right;
  return both;
}

std::optional<std::vector<Condition>> OrderConditions(std::span<const Condition> conditions) {
  std::vector<Condition> ordered;
  bool changed = false;
  for (const auto& condition : conditions) {
    // An AND with a costly part and a simple one behind it becomes two conditions. The others stay as they are: one
    // condition computes a part that repeats only once, and simple tests together in one pass.
    if (condition->op == Op::And && IsCostly(*condition) && !CanFailOnAnyRow(*condition)) {
      std::vector<Condition> parts;
      const auto split = [&](const auto& self, const Condition& e) -> void {
        CheckStack();
        if (e->op != Op::And) return parts.push_back(e);
        self(self, e->left);
        self(self, e->right);
      };
      split(split, condition);
      if (MoveSimpleOnes(parts)) {
        const auto costly = std::ranges::find_if(parts, [](const auto& e) { return IsCostly(*e); }) - parts.begin();
        ordered.push_back(AllOf(std::span(parts).first(costly)));
        ordered.push_back(AllOf(std::span(parts).subspan(costly)));
        changed = true;
        continue;
      }
    }
    ordered.push_back(condition);
  }
  // A condition that can fail stays where it is, and none passes it: each row that it sees has to stay the same.
  for (auto begin = ordered.begin(); begin != ordered.end();) {
    const auto end = std::find_if(begin, ordered.end(), [](const auto& e) { return CanFailOnAnyRow(*e); });
    changed |= MoveSimpleOnes({begin, end});
    begin = end == ordered.end() ? end : end + 1;
  }
  if (!changed) return {};
  return ordered;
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

namespace {
const BoundExpr* PhysicalColumn(const BoundExpr* field) {
  // Only remove a cast that is exact for every input value.
  if (field->op == Op::Cast && field->left->type.integer_bits() &&
      field->type.integer_bits() > field->left->type.integer_bits() &&
      (!field->type.is_unsigned_integer() || field->left->type.is_unsigned_integer()))
    field = field->left.get();
  return field;
}

const uint8_t* Validity(const Column& column) {
  return column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
}
}

// Bind literal comparisons left over after the leading scan ranges. Keep
// bounds wide until the intersection with the physical column is known.
std::optional<IntegerRange> BindIntegerRange(const BoundExpr& expr, std::span<const Column> input,
                                             uint64_t begin) {
  if (expr.op != Op::Less && expr.op != Op::LessEqual && expr.op != Op::Equal &&
      expr.op != Op::NotEqual && expr.op != Op::Between) return {};
  const auto* field = expr.left.get();
  const auto* literal = expr.right.get();
  const bool reversed = field->op == Op::Literal && expr.op != Op::Between;
  if (reversed) std::swap(field, literal);
  if (literal->op != Op::Literal || (expr.op == Op::Between && expr.otherwise->op != Op::Literal))
    return {};
  field = PhysicalColumn(field);
  if (field->op != Op::Column) return {};
  const auto& col = input[field->column];
  const auto& type = field->type;
  unsigned width = type.integer_bits() / 8;
  if (type.is_date() || type.has_unit()) width = ValueBitWidth(type) / 8;
  if (type.id() == TypeId::Decimal128 && type.scale() == literal->type.scale() &&
      (expr.op != Op::Between || type.scale() == expr.otherwise->type.scale()))
    width = col.value_width;
  if (!width) return {};
  const auto offset = col.offset + begin;
  const Int128 size = Int128{1} << (8 * width);
  const Int128 minimum = type.is_unsigned_integer() ? 0 : -size / 2;
  const Int128 maximum = minimum + size - 1;
  const Int128 value = LiteralNumber(*literal);
  Int128 low = minimum, high = maximum;
  if (expr.op == Op::Between) {
    low = value;
    high = LiteralNumber(*expr.otherwise);
    if (expr.value && low > high) std::swap(low, high);
  } else if (expr.op == Op::NotEqual) {
    // The complement of one value is a single wrapping unsigned interval.
    if (minimum <= value && value <= maximum) {
      low = value + 1;
      high = low + size - 2;
    }
  } else if (expr.op == Op::Equal) low = high = value;
  else if (reversed) low = value + (expr.op == Op::Less);
  else high = value - (expr.op == Op::Less);
  if (expr.op != Op::NotEqual) {
    low = std::max(low, minimum);
    high = std::min(high, maximum);
    if (low > high) return IntegerRange{nullptr, Validity(col), offset, 0, 0, 0};
  }
  return IntegerRange{col.values.data() + offset * width, Validity(col), offset, width,
                      static_cast<uint64_t>(low), static_cast<uint64_t>(high - low)};
}

std::atomic<uint64_t>& TextsLookedUp() {
  static std::atomic<uint64_t> count{0};
  return count;
}

bool PredicateMask::Bind(const BoundExpr& expr, std::span<const Column> input, uint64_t begin, uint64_t count) {
  size_ = 0;
  begin_ = begin;
  size_t size = 0;
  auto bind = [&](auto&& self, const BoundExpr& e, bool invert) -> bool {
    CheckStack();
    // Push NOT through AND/OR. At a leaf, complement only the known
    // values: a null comparison is neither true nor false.
    if (e.op == Op::Not) return self(self, *e.left, !invert);
    if (e.op == Op::And || e.op == Op::Or) {
      if (!self(self, *e.left, invert) || !self(self, *e.right, invert)) return false;
      steps_[size_++] = (e.op == Op::And) != invert ? Step::And : Step::Or;
      return true;
    }
    if (size == leaves_.size()) return false;
    auto& leaf = leaves_[size++];
    steps_[size_++] = Step::Leaf;
    leaf.invert = invert;
    leaf.texts = {};
    if (auto range = BindIntegerRange(e, input, begin)) {
      leaf.op = Op::Between;
      leaf.range = *range;
      return true;
    }
    if (!e.left) return false;
    const bool equality = e.op == Op::Equal || e.op == Op::NotEqual;
    const bool before = e.op == Op::Less || e.op == Op::LessEqual;
    const bool reversed = (equality || before) && e.left->op == Op::Literal && e.left->type.has_byte_offsets();
    auto* field = PhysicalColumn((reversed ? e.right : e.left).get());
    if (field->op != Op::Column) return false;
    const auto& column = input[field->column];
    auto offset = column.offset + begin;
    leaf.op = e.op;
    if (e.op == Op::IsNull || e.op == Op::IsNotNull) {
      leaf.range = {nullptr, Validity(column), offset, 0, 0, 0};
      return true;
    }
    const auto& type = field->type;
    if (type.has_byte_offsets()) {
      const auto& text = reversed ? e.left : e.right;
      if (before || e.op == Op::Between) {
        if (text->op != Op::Literal) return false;
        leaf.range = {nullptr, Validity(column), offset, 0, 0, 0};
        leaf.other = &column;
        leaf.texts = std::span(&text->text, 1);
        if (before) {
          // A text is behind another if it is neither before it nor the same.
          if (reversed) leaf.op = e.op == Op::Less ? Op::LessEqual : Op::Less;
          leaf.invert ^= reversed;
          return true;
        }
        // Not before the one, and before the other or the same.
        if (e.otherwise->op != Op::Literal || size == leaves_.size()) return false;
        auto& last = leaves_[size++] = leaf;
        last.op = Op::LessEqual;
        last.texts = std::span(&e.otherwise->text, 1);
        leaf.op = Op::Less;
        leaf.invert = !invert;
        if (e.value && last.texts.front() < leaf.texts.front()) std::swap(leaf.texts, last.texts);
        steps_[size_++] = Step::Leaf;
        steps_[size_++] = invert ? Step::Or : Step::And;
        return true;
      }
      if (equality ? text->op != Op::Literal : e.op != Op::IsIn || e.membership->strings.size() > 8) return false;
      leaf.op = Op::Equal;
      leaf.other = &column;
      leaf.texts = equality ? std::span(&text->text, 1) : std::span(e.membership->strings);
      leaf.invert ^= e.op == Op::NotEqual;
      leaf.dict_match = 2;
      leaf.dict_code = 0;
      if (!equality && leaf.invert && e.membership->has_null) {
        leaf.texts = {};
        leaf.invert = false;
      }
      // The look goes over all entries, for each batch again. Without any, there may be no offsets either. Nobody has checked those of a file yet.
      if (const auto* dict = Dictionary(column); dict && dict->offset_width == 4 && !dict->offset && !dict->validity.size() &&
          leaf.texts.size() == 1 && column.children->length && column.children->length <= std::min<uint64_t>(65536, 2 * count) &&
          EntriesAreValid(*column.children)) {
        TextsLookedUp().fetch_add(1, std::memory_order_relaxed);
        const uint64_t entries = column.children->length;
        const auto* offsets = dict->offsets.data();
        const int64_t total_end = StringOffset(offsets, entries, 4);
        if (total_end >= 0 && static_cast<uint64_t>(total_end) <= dict->values.size()) {
          const auto* bytes = reinterpret_cast<const char*>(dict->values.data());
          const std::string_view lit = leaf.texts.front();
          uint32_t found = 0, code = 0;
          int32_t start = 0;
          std::memcpy(&start, offsets, sizeof(int32_t));
          for (uint64_t i = 0; i < entries; ++i) {
            int32_t end;
            std::memcpy(&end, offsets + (i + 1) * sizeof(int32_t), sizeof(int32_t));
            if (static_cast<size_t>(end - start) == lit.size() &&
                (lit.empty() || std::memcmp(bytes + start, lit.data(), lit.size()) == 0)) {
              code = static_cast<uint32_t>(i);
              if (++found > 1) break;
            }
            start = end;
          }
          if (found <= 1) {
            leaf.dict_match = static_cast<uint8_t>(found);
            leaf.dict_code = code;
          }
        }
      }
      leaf.range = {nullptr, Validity(column), offset, 0, 0, 0};
      return true;
    }
    unsigned width = type.integer_bits() / 8;
    if (e.op == Op::IsIn) {
      if (!width || e.membership->integers.size() > 8) return false;
      // Membership values are sorted. Discard unrepresentable literals
      // before comparing in the physical width, including widened probes.
      leaf.members = e.membership->integers;
      while (!leaf.members.empty() && !FitsInteger(leaf.members.front(), type))
        leaf.members = leaf.members.subspan(1);
      while (!leaf.members.empty() && !FitsInteger(leaf.members.back(), type))
        leaf.members = leaf.members.first(leaf.members.size() - 1);
      if (invert && e.membership->has_null) {
        // A miss is unknown and a hit is false under NOT IN.
        leaf.members = {};
        leaf.invert = false;
      }
    } else {
      if ((e.op != Op::Less && e.op != Op::LessEqual && e.op != Op::Equal && e.op != Op::NotEqual) ||
          e.left->op != Op::Column || e.right->op != Op::Column || e.right->type != type ||
          (type != Type::Int32 && type != Type::Date32 && type != Type::Int64)) return false;
      width = type == Type::Int64 ? 8 : 4;
      leaf.other = &input[e.right->column];
      leaf.invert ^= e.op == Op::LessEqual || e.op == Op::NotEqual;
    }
    leaf.range = {column.values.data() + offset * width, Validity(column), offset, width, 0, 0};
    return true;
  };
  return bind(bind, expr, false);
}

namespace {
template <class Word>
Word ReadWord(const char* from) {
  Word word;
  std::memcpy(&word, from, sizeof(word));
  return word;
}

// Which of the texts at these offsets are this one. Its first and its last word can overlap, and are all of a
// text of up to two. A text of another length is not read, and there is no branch for it. Reads only the rows in
// `few`, if there are any.
template <class Offset, class Word>
uint64_t EqualTexts(const std::byte* offsets, const char* bytes, std::string_view text, unsigned count, uint64_t few) noexcept {
  const auto size = text.size(), last = size - sizeof(Word);
  const auto head = ReadWord<Word>(text.data()), tail = ReadWord<Word>(text.data() + last);
  const auto equal = [&](Offset start, Offset end) {
    const bool fits = static_cast<size_t>(end - start) == size;
    const char* at = fits ? bytes + start : text.data();
    bool same = fits & (ReadWord<Word>(at) == head) & (ReadWord<Word>(at + last) == tail);
    if (size > 2 * sizeof(Word) && same) same = std::memcmp(at, text.data(), size) == 0;
    return uint64_t{same};
  };
  uint64_t mask = 0;
  if (few) {
    for (; few; few &= few - 1) {
      const auto i = std::countr_zero(few);
      mask |= equal(LoadOffset<Offset>(offsets, i), LoadOffset<Offset>(offsets, i + 1)) << i;
    }
    return mask;
  }
  auto start = LoadOffset<Offset>(offsets, 0);
  for (unsigned i = 0; i < count; ++i) {
    const auto end = LoadOffset<Offset>(offsets, i + 1);
    mask |= equal(start, end) << i;
    start = end;
  }
  return mask;
}

template <class Offset>
uint64_t EqualTexts(const std::byte* offsets, const char* bytes, std::string_view text, unsigned count, uint64_t few) noexcept {
  if (text.size() >= 8) return EqualTexts<Offset, uint64_t>(offsets, bytes, text, count, few);
  if (text.size() >= 4) return EqualTexts<Offset, uint32_t>(offsets, bytes, text, count, few);
  if (text.size() >= 2) return EqualTexts<Offset, uint16_t>(offsets, bytes, text, count, few);
  if (text.size() == 1) return EqualTexts<Offset, uint8_t>(offsets, bytes, text, count, few);
  uint64_t mask = 0;
  for (unsigned i = 0; i < count; ++i)
    mask |= uint64_t{LoadOffset<Offset>(offsets, i) == LoadOffset<Offset>(offsets, i + 1)} << i;
  return mask;
}

// Which texts come before one, or are the same if `or_same` is set. The first eight bytes of two texts, as numbers, are in the
// order of the texts unless they are equal. There, a shorter text is as if zeros followed.
class TextsBefore {
 public:
  TextsBefore(const Column& texts, std::string_view text, bool or_same)
      : bytes_(reinterpret_cast<const char*>(texts.values.data())), size_(texts.values.size()), text_(text), or_same_(or_same),
        head_(Head(text.data(), text.size(), text.size())) {}

  bool operator()(uint64_t start, uint64_t end) const noexcept {
    const auto head = Head(bytes_ + start, end - start, size_ - start);
    return head < head_ || (head == head_ && WithSameHead(start, end));
  }

  // For the rows in `open`, one by one. `entry` tells which text a row has.
  template <class Offset, class Entry>
  uint64_t Mask(const std::byte* offsets, uint64_t open, Entry entry) const noexcept {
    uint64_t before = 0;
    for (; open; open &= open - 1) {
      const auto i = std::countr_zero(open);
      const uint64_t at = entry(i), start = LoadOffset<Offset>(offsets, at), end = LoadOffset<Offset>(offsets, at + 1);
      before |= uint64_t{(*this)(start, end)} << i;
    }
    return before;
  }

  // The same for texts that follow each other. Most of the work is done for all of them, without a branch.
  template <class Offset>
  uint64_t Mask(const std::byte* offsets, unsigned count, uint64_t open) const noexcept {
    uint64_t before = 0, same = 0;
    const auto start = [&](unsigned i) { return static_cast<uint64_t>(LoadOffset<Offset>(offsets, i)); };
    // Eight bytes can be read from where any but the last texts begin.
    auto readable = count;
    while (readable && start(readable - 1) + sizeof(head_) > size_) --readable;
    auto from = start(0);
    for (unsigned i = 0; i < readable; ++i) {
      const auto to = start(i + 1);
      const auto head = BigEndian(ReadWord<uint64_t>(bytes_ + from)) & kLeading[std::min<uint64_t>(to - from, sizeof(head_))];
      before |= uint64_t{head < head_} << i;
      same |= uint64_t{head == head_} << i;
      from = to;
    }
    for (unsigned i = readable; i < count; ++i) before |= uint64_t{(*this)(start(i), start(i + 1))} << i;
    for (same &= open; same; same &= same - 1) {
      const auto i = std::countr_zero(same);
      before |= uint64_t{WithSameHead(start(i), start(i + 1))} << i;
    }
    return before & open;
  }

 private:
  // The bytes of a text that has so many, or more.
  static constexpr std::array<uint64_t, 9> kLeading{0, ~(UINT64_MAX >> 8), ~(UINT64_MAX >> 16), ~(UINT64_MAX >> 24), ~(UINT64_MAX >> 32),
                                                    ~(UINT64_MAX >> 40), ~(UINT64_MAX >> 48), ~(UINT64_MAX >> 56), UINT64_MAX};
  static uint64_t BigEndian(uint64_t word) { return std::endian::native == std::endian::little ? __builtin_bswap64(word) : word; }
  // From `text` on, `readable` bytes can be read, which may be more than this text has.
  static uint64_t Head(const char* text, uint64_t size, uint64_t readable) {
    uint64_t word = 0;
    if (readable >= sizeof(word)) word = ReadWord<uint64_t>(text);
    else if (size) std::memcpy(&word, text, size);
    return BigEndian(word) & kLeading[std::min<uint64_t>(size, sizeof(word))];
  }
  // If one of them has no more than these bytes, the other begins with it. So the shorter one comes first.
  bool WithSameHead(uint64_t start, uint64_t end) const noexcept {
    const uint64_t size = end - start;
    if (size <= sizeof(head_) || text_.size() <= sizeof(head_)) return size < text_.size() + or_same_;
    return std::string_view(bytes_ + start, size).substr(sizeof(head_)).compare(text_.substr(sizeof(head_))) < int{or_same_};
  }

  const char* bytes_;
  uint64_t size_;
  std::string_view text_;
  bool or_same_;
  uint64_t head_;
};
}  // namespace

uint64_t PredicateMask::Leaf::Texts(uint64_t first, unsigned count, uint64_t open) const noexcept {
  // It takes less time to test so few of 64 rows one by one.
  const bool few = open != UINT64_MAX >> (64 - count) && std::popcount(open) <= 16;
  if (op != Op::Equal) {
    const auto* entries = Dictionary(*other);
    const auto& from = entries ? *entries : *other;
    const TextsBefore before(from, texts.front(), op == Op::LessEqual);
    const auto test = [&]<class Offset>(Offset) {
      if (entries) return before.Mask<Offset>(from.offsets.data(), open, [&](int i) { return LoadOffset<uint32_t>(other->values.data(), first + i); });
      const auto* offsets = from.offsets.data() + first * sizeof(Offset);
      return few ? before.Mask<Offset>(offsets, open, std::identity{}) : before.Mask<Offset>(offsets, count, open);
    };
    return from.offset_width == 8 ? test(int64_t{}) : test(int32_t{});
  }
  if (Dictionary(*other)) {
    if (dict_match == 0) return 0;
    if (dict_match == 1) {
      const auto* numbers = other->values.data() + first * sizeof(uint32_t);
      uint64_t mask = 0;
      for (unsigned i = 0; i < count; ++i) {
        uint32_t code;
        std::memcpy(&code, numbers + i * sizeof(uint32_t), sizeof(uint32_t));
        mask |= uint64_t{code == dict_code} << i;
      }
      return mask & open;
    }
    const StringColumnView view(*other);
    const uint64_t rel = first - other->offset;
    uint64_t mask = 0;
    for (uint64_t left = open; left; left &= left - 1) {
      const auto i = static_cast<unsigned>(std::countr_zero(left));
      if (const auto s = view.Get(rel + i)) {
        for (const auto& text : texts) {
          if (*s == text) {
            mask |= uint64_t{1} << i;
            break;
          }
        }
      }
    }
    return mask;
  }
  const auto* offsets = other->offsets.data() + first * other->offset_width;
  const auto* bytes = reinterpret_cast<const char*>(other->values.data());
  auto left = open;
  for (const auto& text : texts) {
    if (!left) break;
    left &= ~(other->offset_width == 8 ? EqualTexts<int64_t>(offsets, bytes, text, count, few ? left : 0)
                                       : EqualTexts<int32_t>(offsets, bytes, text, count, few ? left : 0));
  }
  return open & ~left;
}

uint64_t PredicateMask::Leaf::Mask(uint64_t begin, size_t row, unsigned count, uint64_t open) const noexcept {
  open &= UINT64_MAX >> (64 - count);
  auto valid = open;
  if (range.validity) valid &= ValidityMask(range.validity, range.offset + row, count);
  if (op == Op::IsNull || op == Op::IsNotNull)
    return (op == Op::IsNotNull) != invert ? valid : ~valid & open;
  uint64_t matches = 0;
  if (!range.width && op != Op::Between) {
    matches = Texts(range.offset + row, count, valid);
  } else if (op == Op::Between || op == Op::IsIn) {
    auto test = range;
    test.validity = nullptr;
    if (op == Op::Between) {
      matches = test.Mask(row, count);
    } else {
      for (auto value : members) {
        test.lower = static_cast<uint64_t>(value);
        matches |= test.Mask(row, count);
      }
    }
  } else {
    const auto offset = other->offset + begin + row;
    if (auto* bitmap = Validity(*other)) valid &= ValidityMask(bitmap, offset, count);
    auto* x = range.data + row * range.width;
    auto* y = other->values.data() + offset * range.width;
    if (op == Op::LessEqual) std::swap(x, y);
    matches = PairMask(x, y, range.width, count, op == Op::Less || op == Op::LessEqual);
  }
  return valid & (invert ? ~matches : matches);
}

uint64_t PredicateMask::Mask(size_t row, unsigned count, uint64_t open) const noexcept {
  if (!count) return 0;
  if (size_ == 1) return leaves_[0].Mask(begin_, row, count, open);
  uint64_t stack[kMaxLeaves];
  size_t depth = 0, next = 0;
  for (size_t i = 0; i < size_; ++i) {
    if (steps_[i] == Step::Leaf) {
      const auto& leaf = leaves_[next++];
      // The second of two leaves need not look at a row that the first one decided.
      const auto after = i + 1 < size_ ? steps_[i + 1] : Step::Leaf;
      if (after == Step::Leaf) {
        stack[depth++] = leaf.Mask(begin_, row, count, open);
      } else {
        auto& first = stack[depth - 1];
        first = after == Step::And ? leaf.Mask(begin_, row, count, first) : first | leaf.Mask(begin_, row, count, open & ~first);
        ++i;
      }
    } else {
      const auto right = stack[--depth];
      if (steps_[i] == Step::And) stack[depth - 1] &= right;
      else stack[depth - 1] |= right;
    }
  }
  return stack[0];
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
