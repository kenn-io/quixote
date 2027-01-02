// SPDX-License-Identifier: MIT
// Translates Quixote scan predicates into Vortex filter expressions. A term is
// translated only when Vortex returns exactly the rows Quixote would: the
// literal is converted to the column's own type without rounding, so both sides
// compare the same values, and a row whose predicate is null does not pass.
#include "vortex/pushdown.h"

#include <cstring>
#include <optional>
#include <vector>

#include "scan_predicate.h"

namespace quixote::detail::vortex {
namespace {
using ScalarHandle = Handle<vx_scalar, vx_scalar_free>;
constexpr std::size_t kMaxInList = 64;

ExpressionHandle Combine(vx_expression* (*join)(const vx_expression* const*, size_t),
                         std::vector<ExpressionHandle>& terms) {
  if (terms.empty()) return {};
  if (terms.size() == 1) return std::move(terms.front());
  std::vector<const vx_expression*> raw;
  for (const auto& term : terms) raw.push_back(term.get());
  return ExpressionHandle(join(raw.data(), raw.size()));
}

class Translator {
 public:
  Translator(const FileSource& source, std::span<const std::string> columns) : columns_(columns) {
    DtypeHandle dtype(vx_data_source_dtype(source.get()));
    fields_ = dtype ? vx_dtype_struct_dtype(dtype.get()) : nullptr;
  }
  Translator(const Translator&) = delete;
  Translator& operator=(const Translator&) = delete;
  ~Translator() {
    if (fields_) vx_struct_fields_free(fields_);
  }

  // Vortex walks an expression with functions that call themselves, and does not check the
  // stack. A deep predicate stays with our own filter.
  ExpressionHandle Predicate(const BoundExpr& e, int depth = 0) {
    if (depth > 64) return {};
    switch (e.op) {
      case Op::And:
      case Op::Or: {
        auto left = Predicate(*e.left, depth + 1);
        auto right = left ? Predicate(*e.right, depth + 1) : ExpressionHandle();
        if (!right) return {};
        const vx_expression* both[] = {left.get(), right.get()};
        return ExpressionHandle(e.op == Op::And ? vx_expression_and(both, 2) : vx_expression_or(both, 2));
      }
      case Op::Not: {
        auto child = Predicate(*e.left, depth + 1);
        return child ? ExpressionHandle(vx_expression_not(child.get())) : ExpressionHandle();
      }
      case Op::IsNull:
      case Op::IsNotNull: {
        const auto* source = Source(*e.left);
        if (!source) return {};
        auto column = Column(*source);
        if (!column) return {};
        ExpressionHandle test(vx_expression_is_null(column.get()));
        return e.op == Op::IsNull ? std::move(test) : ExpressionHandle(vx_expression_not(test.get()));
      }
      case Op::Less: return Compare(e, VX_OPERATOR_LT);
      case Op::LessEqual: return Compare(e, VX_OPERATOR_LTE);
      case Op::Equal: return Compare(e, VX_OPERATOR_EQ);
      case Op::NotEqual: return Compare(e, VX_OPERATOR_NOT_EQ);
      case Op::Between: {
        // value is nonzero for BETWEEN SYMMETRIC, which may swap the bounds.
        const auto* source = Source(*e.left);
        if (e.value || !source) return {};
        auto low = Bound(*source, *e.right, VX_OPERATOR_GTE);
        auto high = low ? Bound(*source, *e.otherwise, VX_OPERATOR_LTE) : ExpressionHandle();
        if (!high) return {};
        const vx_expression* both[] = {low.get(), high.get()};
        return ExpressionHandle(vx_expression_and(both, 2));
      }
      case Op::IsIn: return InList(e);
      default: return {};
    }
  }

 private:
  // Strings translate for equality only: Vortex and Quixote both compare bytes,
  // but ordering is left to Quixote until a test pins it down.
  static bool Supported(Type type) {
    return type.integer_bits() || type == Type::Date32 || type.id() == TypeId::Decimal128 || type == Type::Utf8;
  }
  static bool Ordered(Type type) { return type != Type::Utf8; }

  // The column behind a column reference or a lossless integer widening of
  // one, which the binder adds to compare with a wider literal. Comparing in
  // the column's own type keeps the result when the literal fits that type.
  static const BoundExpr* Source(const BoundExpr& e) {
    if (e.op == Op::Column) return Supported(e.type) ? &e : nullptr;
    if (e.op != Op::Cast || !e.left || e.left->op != Op::Column) return nullptr;
    const Type from = e.left->type, to = e.type;
    if (!from.integer_bits() || !to.integer_bits()) return nullptr;
    const bool widens = from.is_unsigned_integer() == to.is_unsigned_integer()
        ? to.integer_bits() >= from.integer_bits()
        : from.is_unsigned_integer() && to.integer_bits() > from.integer_bits();
    return widens ? e.left.get() : nullptr;
  }

  ExpressionHandle Column(const BoundExpr& column) const {
    const auto& name = columns_[column.column];
    ExpressionHandle root(vx_expression_root());
    // Null for a name that is not valid UTF-8; callers then decline the term.
    return ExpressionHandle(vx_expression_get_item(View(name), root.get()));
  }

  DtypeHandle ColumnDtype(const std::string& name) const {
    if (!fields_) return {};
    for (uint64_t i = 0; i < vx_struct_fields_nfields(fields_); ++i)
      if (View(vx_struct_fields_field_name(fields_, i)) == name) return DtypeHandle(vx_struct_fields_field_dtype(fields_, i));
    return {};
  }

  // A scalar of the column's exact type holding the literal's value, or an
  // empty handle when that would change the value.
  ScalarHandle Scalar(const BoundExpr& column, const BoundExpr& literal) const {
    if (literal.op != Op::Literal) return {};
    const Type type = column.type;
    ErrorSlot error;
    if (type == Type::Utf8) {
      if (literal.type != Type::Utf8) return {};
      ScalarHandle s(vx_scalar_new_utf8(View(literal.text), false, error.out()));
      return Checked(std::move(s), error);
    }
    if (type == Type::Date32) {
      if (literal.type != Type::Date32 || literal.value < INT32_MIN || literal.value > INT32_MAX) return {};
      auto dtype = ColumnDtype(columns_[column.column]);
      if (!dtype) return {};
      ScalarHandle storage(vx_scalar_new_i32(int32_t(literal.value), false));
      ScalarHandle s(vx_scalar_new_extension(dtype.get(), storage.get(), error.out()));
      return Checked(std::move(s), error);
    }
    if (type.integer_bits()) {
      if (!literal.type.integer_bits()) return {};
      const Int128 value = LiteralNumber(literal);
      return Integer(type, value);
    }
    if (type.id() == TypeId::Decimal128) {
      // The literal's unscaled value at the column's scale, which must be exact
      // and fit the column's precision.
      if (literal.type.id() != TypeId::Decimal128) return {};
      Int128 value = literal.decimal;
      const int scale = literal.type.scale();
      if (scale > type.scale()) return {};
      Int128 limit = 1;
      for (int i = 0; i < type.precision(); ++i) limit *= 10;
      // Each step must stay below the column's precision, so it cannot overflow.
      for (int i = scale; i < type.scale(); ++i) {
        if (value >= limit / 10 || value <= -limit / 10) return {};
        value *= 10;
      }
      if (value >= limit || value <= -limit) return {};
      uint8_t bytes[16];
      std::memcpy(bytes, &value, sizeof(bytes));
      ScalarHandle s(vx_scalar_new_decimal_i128_le(bytes, uint8_t(type.precision()), int8_t(type.scale()), false,
                                                   error.out()));
      return Checked(std::move(s), error);
    }
    return {};
  }

  static ScalarHandle Integer(Type type, Int128 value) {
    const int bits = type.integer_bits();
    if (type.is_unsigned_integer()) {
      if (value < 0 || (bits < 64 && value >= (Int128(1) << bits)) || value > Int128(UINT64_MAX)) return {};
      switch (bits) {
        case 8: return ScalarHandle(vx_scalar_new_u8(uint8_t(value), false));
        case 16: return ScalarHandle(vx_scalar_new_u16(uint16_t(value), false));
        case 32: return ScalarHandle(vx_scalar_new_u32(uint32_t(value), false));
        default: return ScalarHandle(vx_scalar_new_u64(uint64_t(value), false));
      }
    }
    const Int128 high = (Int128(1) << (bits - 1));
    if (value < -high || value >= high) return {};
    switch (bits) {
      case 8: return ScalarHandle(vx_scalar_new_i8(int8_t(value), false));
      case 16: return ScalarHandle(vx_scalar_new_i16(int16_t(value), false));
      case 32: return ScalarHandle(vx_scalar_new_i32(int32_t(value), false));
      default: return ScalarHandle(vx_scalar_new_i64(int64_t(value), false));
    }
  }

  static ScalarHandle Checked(ScalarHandle scalar, ErrorSlot& error) {
    try {
      error.Check("build Vortex filter literal", ErrorCode::Invalid);
    } catch (const EngineError&) {
      return {};
    }
    return scalar;
  }

  ExpressionHandle Literal(const BoundExpr& column, const BoundExpr& literal) const {
    auto scalar = Scalar(column, literal);
    if (!scalar) return {};
    ErrorSlot error;
    ExpressionHandle expression(vx_expression_literal(scalar.get(), error.out()));
    try {
      error.Check("build Vortex filter literal", ErrorCode::Invalid);
    } catch (const EngineError&) {
      return {};
    }
    return expression;
  }

  // column OP literal
  ExpressionHandle Bound(const BoundExpr& column, const BoundExpr& literal, vx_binary_operator op) const {
    if (column.op != Op::Column || !Supported(column.type)) return {};
    if (!Ordered(column.type) && op != VX_OPERATOR_EQ && op != VX_OPERATOR_NOT_EQ) return {};
    auto value = Literal(column, literal);
    auto left = value ? Column(column) : ExpressionHandle();
    if (!left) return {};
    return ExpressionHandle(vx_expression_binary(op, left.get(), value.get()));
  }

  ExpressionHandle Compare(const BoundExpr& e, vx_binary_operator op) const {
    const auto* x = Source(*e.left);
    const auto* y = Source(*e.right);
    if (x && y) {
      const auto& a = *x;
      const auto& b = *y;
      // Both columns must have one type, so Vortex compares like for like.
      if (a.type != b.type) return {};
      if (!Ordered(a.type) && op != VX_OPERATOR_EQ && op != VX_OPERATOR_NOT_EQ) return {};
      auto left = Column(a), right = Column(b);
      if (!left || !right) return {};
      return ExpressionHandle(vx_expression_binary(op, left.get(), right.get()));
    }
    if (x) return Bound(*x, *e.right, op);
    if (!y) return {};
    // literal OP column is column OP' literal.
    switch (op) {
      case VX_OPERATOR_LT: return Bound(*y, *e.left, VX_OPERATOR_GT);
      case VX_OPERATOR_LTE: return Bound(*y, *e.left, VX_OPERATOR_GTE);
      default: return Bound(*y, *e.left, op);
    }
  }

  ExpressionHandle InList(const BoundExpr& e) const {
    const auto* list = e.membership.get();
    // A null in the list makes a non-match null, which NOT would keep null;
    // decimal lists are left to Quixote.
    const auto* source = Source(*e.left);
    if (!list || list->has_null || !source || source->type.id() == TypeId::Decimal128) return {};
    const auto& column = *source;
    const std::size_t size = column.type == Type::Utf8 ? list->strings.size() : list->integers.size();
    if (size == 0 || size > kMaxInList) return {};
    std::vector<ExpressionHandle> terms;
    // Integer lists hold Int64 values; Scalar checks each fits the column.
    const Type element = column.type.integer_bits() ? Type::Int64 : column.type;
    for (std::size_t i = 0; i < size; ++i) {
      BoundExpr literal{Op::Literal, element, false};
      if (column.type == Type::Utf8) {
        literal.text = list->strings[i];
      } else {
        literal.value = int64_t(list->integers[i]);
        if (Int128(literal.value) != list->integers[i]) return {};
      }
      auto term = Bound(column, literal, VX_OPERATOR_EQ);
      if (!term) return {};
      terms.push_back(std::move(term));
    }
    return Combine(vx_expression_or, terms);
  }

  std::span<const std::string> columns_;
  const vx_struct_fields* fields_ = nullptr;
};
}  // namespace

TranslatedFilter TranslateFilter(const FileSource& source,
                                 std::span<const std::shared_ptr<const BoundExpr>> predicates,
                                 std::span<const std::string> columns) {
  Translator translator(source, columns);
  std::vector<ExpressionHandle> terms;
  TranslatedFilter result;
  // SplitScanConjunctions already flattened safe ANDs. Keep OR, NOT and
  // checked expressions intact. A later filter cannot move ahead of a
  // residual that could raise an error on a row the filter would discard.
  bool blocked = false;
  for (const auto& predicate : predicates) {
    if (auto term = blocked ? ExpressionHandle{} : translator.Predicate(*predicate)) {
      terms.push_back(std::move(term));
    } else {
      result.residual.push_back(predicate);
      blocked = blocked || !IsNonThrowingScanExpr(*predicate, Overflow::AllMayHide);
    }
  }
  result.pushed = Combine(vx_expression_and, terms);
  return result;
}
}  // namespace quixote::detail::vortex
