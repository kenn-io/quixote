// SPDX-License-Identifier: MIT
// SQL string functions that take positions, characters to remove or bytes.
#include "expression.h"
#include "sql/planner_internal.h"

namespace quixote::sql {
namespace {

class TextFunctionBinder {
 public:
  TextFunctionBinder(PlannerState& st, const std::string& fn, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                     GroupEnv* group_env, std::vector<WindowBinding>* windows)
      : st_(st), fn_(fn), ast_(ast), cols_(cols), group_env_(group_env), windows_(windows) {}

  std::optional<BoundVal> Bind() {
    if (fn_ == "trim" || fn_ == "btrim" || fn_ == "ltrim" || fn_ == "rtrim") {
      Arguments(1, 2, "a string and the characters to remove");
      auto text = Text(0);
      std::optional<Expr> characters;
      if (ast_.args.size() == 2) characters = Text(1).expr;
      if (fn_ == "ltrim") return Value(text.expr.LTrim(std::move(characters)), text.type);
      if (fn_ == "rtrim") return Value(text.expr.RTrim(std::move(characters)), text.type);
      return Value(text.expr.Trim(std::move(characters)), text.type);
    }
    if (fn_ == "substring" || fn_ == "substr") {
      Arguments(2, 3, "a string, a start and a length");
      auto text = Text(0);
      auto start = Position(1);
      std::optional<Expr> length;
      if (ast_.args.size() == 3) length = Position(2);
      const auto from = Constant(start);
      const auto count = length ? Constant(*length) : std::numeric_limits<int64_t>::max();
      // From a negative start, the rest of the string can be longer than any count.
      if (from && count && *count >= 0 && (length || *from >= 0)) return Value(text.expr.Substr(*from, *count), text.type);
      return Value(text.expr.Substr(std::move(start), std::move(length)), text.type);
    }
    // s[first:last]
    if (fn_ == "array_slice" || fn_ == "list_slice") {
      Arguments(3, 3, "a string or list, a first and a last position");
      auto value = Argument(0, Type::Utf8);
      if (!value.type.is_text() && !value.type.is_list())
        Fail(ast_.args[0].pos, "a slice requires a string or a list, got " + value.type.ToString(), ErrorCode::Type);
      auto slice = Value(detail::ExprAccess::SqlSlice(value.expr, Position(1), Position(2)), value.type);
      slice.untyped_parts = value.untyped_parts;
      return slice;
    }
    if (fn_ == "encode" || fn_ == "decode") {
      Arguments(1, 1, "one argument");
      const bool encode = fn_ == "encode";
      const auto v = encode ? Text(0) : Argument(0, Type::Binary());
      if (!encode && !v.type.is_binary()) Fail(ast_.args[0].pos, "decode requires a BLOB", ErrorCode::Type);
      const bool large = v.type.offset_width() == 8;
      const auto type = encode ? (large ? Type::LargeBinary() : Type::Binary()) : (large ? Type::LargeUtf8() : Type::Utf8);
      return Value(v.expr.Cast(type), type);
    }
    if (fn_ == "hex" || fn_ == "to_hex" || fn_ == "md5" || fn_ == "bit_length") {
      Arguments(1, 1, "one argument");
      auto v = BindExpr(st_, ast_.args[0], cols_, group_env_, windows_);
      if (v.is_untyped_null) {
        // Any of several types will do, so another use of a parameter decides its type.
        RecordParamDefault(st_, v, Type::Utf8);
        v = Value(RewriteUntypedNullExpr(std::move(v.expr), Type::Utf8), Type::Utf8);
      }
      const bool number = v.type.integer_bits() != 0;
      if (!v.type.has_byte_offsets() && !(number && fn_.ends_with("hex")))
        Fail(ast_.args[0].pos, fn_ + " does not accept " + v.type.ToString(), ErrorCode::Type);
      if (fn_ == "bit_length") return Value(v.expr.ByteLength().Multiply(Lit(int64_t{8})), Type::Int64);
      if (fn_ == "md5") return Value(v.expr.Md5(), v.type.is_text() ? v.type : Type::Utf8);
      return Value(v.expr.Hex(), v.type.offset_width() == 8 ? Type::LargeUtf8() : Type::Utf8);
    }
    return std::nullopt;
  }

 private:
  static BoundVal Value(Expr expr, Type type) { return {std::move(expr), type, false, nullptr}; }

  void Arguments(size_t least, size_t most, std::string_view what) {
    if (ast_.args.size() < least || ast_.args.size() > most) Fail(ast_.pos, fn_ + " requires " + std::string(what));
  }

  BoundVal Argument(size_t i, Type untyped) {
    auto v = BindExpr(st_, ast_.args[i], cols_, group_env_, windows_, untyped);
    return v.is_untyped_null ? CoerceTo(st_, std::move(v), untyped, ast_.args[i].pos) : v;
  }

  // LargeUtf8 stays as it is.
  BoundVal Text(size_t i) {
    auto v = Argument(i, Type::Utf8);
    if (v.type.is_text()) return v;
    if (v.type.is_binary()) Fail(ast_.args[i].pos, fn_ + " requires a string, not a BLOB", ErrorCode::Type);
    return CoerceTo(st_, std::move(v), Type::Utf8, ast_.args[i].pos);
  }

  Expr Position(size_t i) { return BindStringPosition(st_, ast_.args[i], cols_, group_env_, windows_); }

  static std::optional<int64_t> Constant(const Expr& expr) {
    const auto& node = detail::ExprAccess::Get(expr);
    if (node.op != detail::Op::Literal || node.type == Type::UInt64) return std::nullopt;
    return node.value;
  }

  PlannerState& st_;
  const std::string& fn_;
  const ExprAst& ast_;
  const std::vector<ColumnRef>& cols_;
  GroupEnv* group_env_;
  std::vector<WindowBinding>* windows_;
};

}  // namespace

Expr BindStringPosition(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                        std::vector<WindowBinding>* windows) {
  auto v = BindExpr(st, ast, cols, group_env, windows, Type::Int64);
  if (v.is_untyped_null) v = CoerceTo(st, std::move(v), Type::Int64, ast.pos);
  if (!v.type.integer_bits()) Fail(ast.pos, "a position must be an integer", ErrorCode::Type);
  return std::move(v.expr);
}

std::optional<BoundVal> BindTextFunction(PlannerState& st, const std::string& fn, const ExprAst& ast,
                                         const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                                         std::vector<WindowBinding>* windows) {
  return TextFunctionBinder(st, fn, ast, cols, group_env, windows).Bind();
}

}  // namespace quixote::sql
