// SPDX-License-Identifier: MIT
// SQL functions and operators on numbers and bits that are not plain arithmetic.
#include <array>

#include "expression.h"
#include "sql/planner_internal.h"

namespace quixote::sql {
namespace {

using Unary = Expr (Expr::*)() const;
struct MathName { std::string_view name; Unary function; };
constexpr std::array<MathName, 16> kDoubleFunctions = {{
    {"sin", &Expr::Sin}, {"cos", &Expr::Cos}, {"tan", &Expr::Tan}, {"cot", &Expr::Cot}, {"asin", &Expr::Asin},
    {"acos", &Expr::Acos}, {"atan", &Expr::Atan}, {"sinh", &Expr::Sinh}, {"cosh", &Expr::Cosh}, {"tanh", &Expr::Tanh},
    {"asinh", &Expr::Asinh}, {"acosh", &Expr::Acosh}, {"atanh", &Expr::Atanh}, {"cbrt", &Expr::Cbrt},
    {"degrees", &Expr::Degrees}, {"radians", &Expr::Radians},
}};
constexpr std::array<MathName, 3> kTests = {{
    {"isnan", &Expr::IsNan}, {"isinf", &Expr::IsInfinite}, {"isfinite", &Expr::IsFinite},
}};

BoundVal Value(Expr expr, Type type) { return {std::move(expr), type, false, nullptr}; }

bool IsNumber(const Type& type) {
  return type.integer_bits() || type.is_floating() || type.id() == TypeId::Decimal128;
}

}  // namespace

BoundVal BindBitOperator(PlannerState& st, std::string_view op, BoundVal l, BoundVal r, Position pos) {
  const std::string name = op == "xor" ? "xor" : "operator " + std::string(op);
  if (l.is_untyped_null) l = CoerceTo(st, std::move(l), r.is_untyped_null ? Type::Int64 : r.type, pos);
  if (r.is_untyped_null) r = CoerceTo(st, std::move(r), l.type, pos);
  if (!l.type.integer_bits() || !r.type.integer_bits()) Fail(pos, name + " requires integers", ErrorCode::Type);
  // A literal takes the type of an unsigned 64-bit column, which no signed type can hold.
  for (auto [literal, other] : {std::pair{&l, &r}, std::pair{&r, &l}}) {
    if (other->type != Type::UInt64 || literal->type == Type::UInt64 || !IsSqlIntegerLiteral(literal->literal_ast)) continue;
    const auto& node = detail::ExprAccess::Get(literal->expr);
    if (node.op == detail::Op::Literal && node.value >= 0) *literal = CoerceTo(st, std::move(*literal), Type::UInt64, pos);
  }
  const Type type = CommonSqlType(l.type, r.type, pos);
  if (!type.integer_bits())
    Fail(pos, name + " requires a cast between UBIGINT and a signed integer", ErrorCode::Type);
  Expr result = op == "&" ? l.expr.BitwiseAnd(r.expr) : op == "|" ? l.expr.BitwiseOr(r.expr)
              : op == "<<" ? l.expr.ShiftLeft(r.expr) : op == ">>" ? l.expr.ShiftRight(r.expr)
              : l.expr.BitwiseXor(r.expr);
  return Value(std::move(result), type);
}

std::optional<BoundVal> BindMathFunction(PlannerState& st, const std::string& fn, const ExprAst& ast,
                                         const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                                         std::vector<WindowBinding>* windows) {
  const auto arguments = [&](size_t count) {
    if (ast.args.size() != count)
      Fail(ast.pos, fn + " requires " + std::to_string(count) + (count == 1 ? " argument" : " arguments"));
  };
  const auto number = [&](size_t i) {
    auto v = BindExpr(st, ast.args[i], cols, group_env, windows, Type::Float64);
    if (v.is_untyped_null || (v.literal_ast && v.literal_ast->kind == ExprKind::String))
      return CoerceTo(st, std::move(v), Type::Float64, ast.args[i].pos).expr;
    if (!IsNumber(v.type)) Fail(ast.args[i].pos, fn + " requires a number", ErrorCode::Type);
    return std::move(v.expr);
  };
  for (const auto& [name, function] : kDoubleFunctions) {
    if (fn != name) continue;
    arguments(1);
    return Value((number(0).*function)(), Type::Float64);
  }
  for (const auto& [name, function] : kTests) {
    if (fn != name) continue;
    arguments(1);
    return Value((number(0).*function)(), Type::Boolean);
  }
  if (fn == "atan2") {
    arguments(2);
    auto y = number(0);
    return Value(y.Atan2(number(1)), Type::Float64);
  }
  if (fn == "gcd" || fn == "greatest_common_divisor" || fn == "lcm" || fn == "least_common_multiple" || fn == "xor") {
    arguments(2);
    auto l = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Int64);
    auto r = BindExpr(st, ast.args[1], cols, group_env, windows, Type::Int64);
    if (fn == "xor") return BindBitOperator(st, "xor", std::move(l), std::move(r), ast.pos);
    if (l.is_untyped_null) l = CoerceTo(st, std::move(l), Type::Int64, ast.pos);
    if (r.is_untyped_null) r = CoerceTo(st, std::move(r), Type::Int64, ast.pos);
    if (!l.type.integer_bits() || !r.type.integer_bits()) Fail(ast.pos, fn + " requires integers", ErrorCode::Type);
    return Value(fn[0] == 'g' ? l.expr.Gcd(r.expr) : l.expr.Lcm(r.expr), Type::Int64);
  }
  return std::nullopt;
}

}  // namespace quixote::sql
