// SPDX-License-Identifier: MIT
#include "pair_filter.h"
#include "kernels_ext.h"
#include "scan_predicate.h"
#include <algorithm>

namespace quixote::detail {
namespace {
// Each context copies the filter. A node that occurs many times in it would be many nodes there.
constexpr int kMostNodes = 64;

bool HasValue(const Type& type) {
  return type == Type::Boolean || type.integer_bits() || type.is_floating() || type.is_date() || type.is_time() ||
         type.id() == TypeId::Timestamp || type.id() == TypeId::Decimal128;
}

// Whether the same number stands for the same value in both. An UBIGINT can have one that no other whole number has.
bool Comparable(const Type& a, const Type& b) {
  if (a.id() == TypeId::Decimal128 && b.id() == TypeId::Decimal128) return a.scale() == b.scale();
  return a == b || (a.integer_bits() && b.integer_bits() && a != Type::UInt64 && b != Type::UInt64);
}

bool TakesNode(const BoundExpr& e, int& room) {
  if (--room < 0 || !HasValue(e.type)) return false;
  switch (e.op) {
    case Op::Column: case Op::Literal: case Op::TypedNull: return true;
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: case Op::IsDistinctFrom:
      if (!Comparable(e.left->type, e.right->type)) return false;
      break;
    case Op::Between:
      if (!Comparable(e.left->type, e.right->type) || !Comparable(e.left->type, e.otherwise->type)) return false;
      break;
    case Op::And: case Op::Or: case Op::Not: case Op::IsNull: case Op::IsNotNull:
    case Op::Add: case Op::Subtract: case Op::Multiply: case Op::Negate: case Op::Cast: break;
    default: return false;
  }
  return TakesNode(*e.left, room) && (!e.right || TakesNode(*e.right, room)) && (!e.otherwise || TakesNode(*e.otherwise, room));
}
}  // namespace

bool PairFilter::Takes(const BoundPlan& filter) {
  int room = kMostNodes;
  return !filter.predicates.empty() && std::ranges::all_of(filter.predicates, [&](const auto& e) {
    return TakesNode(*e, room) && IsNonThrowingScanExpr(*e);
  });
}

PairFilter::PairFilter(const BoundPlan& filter, size_t left_columns, bool left) : left_columns_(left_columns), left_(left) {
  for (const auto& predicate : filter.predicates) AddPredicate(*predicate);
}

// A pair fits if all parts of an AND are true, and a BETWEEN is one. Alone, each can become a range of a column.
void PairFilter::AddPredicate(const BoundExpr& expr) {
  if (expr.op == Op::And) {
    AddPredicate(*expr.left);
    AddPredicate(*expr.right);
  } else if (expr.op == Op::Between && !expr.value) {
    for (const bool upper : {false, true}) {
      auto side = std::make_shared<BoundExpr>(BoundExpr{Op::LessEqual, expr.type, expr.nullable});
      side->left = Copy(upper ? *expr.left : *expr.right);
      side->right = Copy(upper ? *expr.otherwise : *expr.left);
      plan_.predicates.push_back(std::move(side));
    }
  } else {
    plan_.predicates.push_back(Copy(expr));
  }
}

std::shared_ptr<BoundExpr> PairFilter::Copy(const BoundExpr& expr) {
  auto copy = std::make_shared<BoundExpr>(expr);
  if (expr.op == Op::Column) {
    const bool left = expr.column < left_columns_;
    if (!left) copy->column -= left_columns_;
    if (left == left_) constants_.push_back({copy->column, copy.get()});
    return copy;
  }
  if (expr.left) copy->left = Copy(*expr.left);
  if (expr.right) copy->right = Copy(*expr.right);
  if (expr.otherwise) copy->otherwise = Copy(*expr.otherwise);
  return copy;
}

void PairFilter::SetRow(std::span<const Column> side, uint64_t row) {
  for (const auto& [column, literal] : constants_) {
    const auto values = ColumnVector(literal->type, side[column]);
    literal->op = IsValid(values, row) ? Op::Literal : Op::TypedNull;
    if (literal->op == Op::TypedNull) continue;
    literal->decimal = ReadLane(values, row);
    literal->value = static_cast<int64_t>(literal->decimal);
  }
}
}  // namespace quixote::detail
