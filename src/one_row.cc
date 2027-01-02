// SPDX-License-Identifier: MIT
#include "one_row.h"
#include "column_range.h"
#include "kernels.h"
#include "kernels_ext.h"
#include "memory.h"
#include "scan_predicate.h"
#include "stack_guard.h"
#include <algorithm>
#include <string>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

ExprPtr Null(const Type& type) { return std::make_shared<BoundExpr>(BoundExpr{Op::TypedNull, type, true}); }

// Null for a value that no condition here compares: one of a nested type, or a very long text.
ExprPtr Constant(const Type& type, const Column& column) {
  constexpr size_t kMostText = 64 << 10;
  if (type.is_nested()) return nullptr;
  const auto value = ColumnVector(type, column);
  if (!IsValid(value, 0)) return Null(type);
  auto literal = std::make_shared<BoundExpr>(BoundExpr{Op::Literal, type, false});
  if (type.has_byte_offsets()) {
    const auto text = *ReadString(value, 0);
    if (text.size() > kMostText) return nullptr;
    literal->text = text;
  } else if (type.id() == TypeId::Decimal128) {
    literal->decimal = ReadLane(value, 0);
  } else {
    literal->value = static_cast<int64_t>(ReadLane(value, 0));
  }
  return literal;
}

// Computes an expression that reads no column.
ExprPtr Compute(const ExprPtr& expr, const std::shared_ptr<QueryBudget>& budget) {
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  BoundPlan plan;
  plan.schema.fields.push_back({"", expr->type, true, {}});
  plan.values.push_back(expr);
  const auto batch = Project(budget, &resource, scratch, plan, {}, 0, 1, {});
  return Constant(expr->type, Columns(batch).front());
}

// Replaces each value, and then the largest parts that read nothing but values. A part for which this gives null leaves nothing of
// the whole.
template <class Value, class Whole>
class Replacer {
 public:
  Replacer(const Value& value, const Whole& whole) : value_(value), whole_(whole) {}
  ExprPtr Replace(const ExprPtr& expr) const { return Finished(Visit(expr)); }

 private:
  struct Part {
    ExprPtr expr;
    bool reads_row, reads_value;
  };
  ExprPtr Finished(const Part& part) const { return part.expr && part.reads_value && !part.reads_row ? whole_(part.expr) : part.expr; }

  Part Visit(const ExprPtr& expr) const {
    CheckStack();
    if (expr->op == Op::Column) {
      if (expr->column < WaitingConditions::kFirstValue) return {expr, true, false};
      return {value_(*expr), false, true};
    }
    Part out{nullptr, false, false};
    std::vector<Part> parts;
    const auto visit = [&](const auto& child) {
      if (!child) return;
      parts.push_back(Visit(child));
      out.reads_row |= parts.back().reads_row;
      out.reads_value |= parts.back().reads_value;
    };
    visit(expr->left);
    visit(expr->right);
    visit(expr->otherwise);
    for (const auto& field : expr->fields) visit(field);
    if (!out.reads_value) return {expr, out.reads_row, false};
    auto copy = std::make_shared<BoundExpr>(*expr);
    size_t next = 0;
    const auto put = [&](auto& child) {
      if (!child) return true;
      const auto& part = parts[next++];
      child = out.reads_row ? Finished(part) : part.expr;
      return child != nullptr;
    };
    if (!put(copy->left) || !put(copy->right) || !put(copy->otherwise) || !std::ranges::all_of(copy->fields, put)) return out;
    out.expr = OnColumn(std::move(copy));
    return out;
  }

  const Value& value_;
  const Whole& whole_;
};

// Whether a condition cannot fail on a row, where NULL stands for constants that come later.
bool IsSafe(const BoundExpr& e) {
  CheckStack();
  const auto constant = [](const auto& operand) { return operand->op == Op::TypedNull || operand->op == Op::Literal; };
  switch (e.op) {
    case Op::And: case Op::Or: return IsSafe(*e.left) && IsSafe(*e.right);
    case Op::Not: return IsSafe(*e.left);
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual:
      if ((constant(e.left) && ConvertsColumn(*e.right)) || (constant(e.right) && ConvertsColumn(*e.left))) return true;
      break;
    case Op::Between:
      if (!e.value && constant(e.right) && constant(e.otherwise) && ConvertsColumn(*e.left)) return true;
      break;
    default: break;
  }
  return IsNonThrowingScanExpr(e);
}

// Whether a condition is false or NULL for every row, because of its constants.
bool NeverHolds(const BoundExpr& e) {
  CheckStack();
  const auto null = [](const auto& operand) { return operand && operand->op == Op::TypedNull; };
  switch (e.op) {
    case Op::TypedNull: return true;
    case Op::Literal: return !e.value;
    case Op::And: return NeverHolds(*e.left) || NeverHolds(*e.right);
    case Op::Or: return NeverHolds(*e.left) && NeverHolds(*e.right);
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: case Op::Between:
      return null(e.left) || null(e.right) || null(e.otherwise);
    default: return false;
  }
}
}  // namespace

bool IsPlainNumber(const Type& type) {
  return (type.integer_bits() && !type.is_unsigned_integer()) || type.is_date() || type.id() == TypeId::Timestamp;
}

ExprPtr NumberOrNull(const Type& type, std::optional<Int128> number) {
  if (!number) return Null(type);
  const auto most = (Int128{1} << (ValueBitWidth(type) - 1)) - 1;
  return std::make_shared<BoundExpr>(BoundExpr{Op::Literal, type, false, 0, static_cast<int64_t>(std::clamp(*number, -most - 1, most))});
}

void OnlyRow::Set(const Schema& schema, std::span<const Column> columns) {
  for (auto& [column, value] : values_) value = Constant(schema.fields[column].type, columns[column]);
}

void OnlyRow::SetValue(size_t column, ExprPtr value) {
  for (auto& [wanted, known] : values_) if (wanted == column) known = value;
}

ExprPtr OnlyRow::Value(size_t column) const {
  const auto found = std::ranges::find(values_, column, [](const auto& entry) { return entry.first; });
  return found == values_.end() ? nullptr : found->second;
}

std::vector<WaitingConditions::Value> WaitingConditions::Read() const {
  std::vector<Value> read;
  for (const auto& expr : exprs)
    VisitColumnRefs(*expr, [&](size_t c) { if (c >= kFirstValue) read.push_back(values[c - kFirstValue]); });
  return read;
}

std::vector<std::shared_ptr<std::atomic<bool>>> WaitingConditions::Gates() const {
  std::vector<std::shared_ptr<std::atomic<bool>>> gates;
  for (const auto& value : Read()) if (std::ranges::find(gates, value.row->gate()) == gates.end()) gates.push_back(value.row->gate());
  return gates;
}

void WaitingConditions::Add(const BoundExpr& condition, ExprPtr copy, Copy says) {
  if (closed) return;
  closed = (!copy || says == Copy::Weaker) && !IsNonThrowingScanExpr(condition, Overflow::TimesMayHide);
  if (copy && !closed) exprs.push_back(std::move(copy));
}

std::optional<std::vector<ExprPtr>> WaitingConditions::WithConstants(const std::shared_ptr<QueryBudget>& budget) const {
  const DroppedErrors dropped;
  const auto value = [&](const BoundExpr& column) {
    const auto& [row, of_row] = values[column.column - kFirstValue];
    return row->Value(of_row);
  };
  const auto whole = [&](const ExprPtr& expr) { return expr->op == Op::Literal || expr->op == Op::TypedNull ? expr : Compute(expr, budget); };
  const Replacer replacer(value, whole);
  WaitingConditions known;
  for (const auto& expr : exprs) {
    ExprPtr condition;
    try {
      condition = replacer.Replace(expr);
    } catch (const EngineError&) {
      // The same as a value that is not known: only a row that comes to the condition makes that an error.
    }
    if (condition && NeverHolds(*condition)) return {};
    // A conversion is left if the value is too far away.
    if (condition && !IsNonThrowingScanExpr(*condition)) condition = nullptr;
    known.Add(*expr, std::move(condition), Copy::Complete);
    if (known.closed) break;
  }
  // What is left of a condition on the values alone says nothing about the rows.
  std::erase_if(known.exprs, [](const auto& condition) { return condition->op == Op::Literal; });
  return std::move(known.exprs);
}

bool RefusesNulls(const ExprPtr& condition) {
  CheckStack();
  const auto& e = *condition;
  // A conversion of a NULL is NULL.
  const auto null = [](const ExprPtr& operand) {
    if (!operand || (operand->op != Op::Column && !ConvertsColumn(*operand))) return false;
    bool of_row = true;
    VisitColumnRefs(*operand, [&](size_t c) { of_row = of_row && c < WaitingConditions::kFirstValue; });
    return of_row;
  };
  switch (e.op) {
    case Op::And: return RefusesNulls(e.left) || RefusesNulls(e.right);
    case Op::Or: return RefusesNulls(e.left) && RefusesNulls(e.right);
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: case Op::Between:
      return null(e.left) || null(e.right) || null(e.otherwise);
    default: return false;
  }
}

bool FailsOnlyByValues(const ExprPtr& condition) {
  const auto null = [](const BoundExpr& column) { return Null(column.type); };
  const auto whole = [](const ExprPtr& expr) { return Null(expr->type); };
  return IsSafe(*Replacer(null, whole).Replace(condition));
}
}  // namespace quixote::detail
