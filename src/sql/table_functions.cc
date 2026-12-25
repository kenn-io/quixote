// SPDX-License-Identifier: MIT
// Functions of the host in FROM (Session::RegisterTableFunction). The planner evaluates the
// arguments of a call, which are constants, and asks the host for a query with their values.
// The version in FROM t AT (VERSION => 3) is such a constant too.
#include "table_function.h"

#include <algorithm>
#include <charconv>
#include <utility>

#include "expression.h"
#include "sql/planner_internal.h"
#include "temporal.h"
#include "value.h"

namespace quixote {
Query detail::TableFunctionAccess::Bind(const BindContext& context, const TableFunction& function,
                                        std::vector<Value> arguments) {
  auto data = std::make_shared<TableFunctionCallData>();
  for (const auto& parameter : function.parameters) data->names.push_back(parameter.name);
  data->arguments = std::move(arguments);
  return function.bind(context, TableFunctionCall(std::move(data)));
}

std::span<const Value> TableFunctionCall::arguments() const noexcept { return data_->arguments; }

const Value& TableFunctionCall::operator[](std::string_view parameter) const {
  for (size_t i = 0; i < data_->names.size(); ++i)
    if (detail::FoldAscii(data_->names[i]) == detail::FoldAscii(parameter)) return data_->arguments[i];
  std::string known;
  for (const auto& name : data_->names) known += (known.empty() ? "" : ", ") + name;
  throw EngineError(ErrorCode::Invalid, "the table function has no parameter '" + std::string(parameter) + "', only: " + known);
}
}  // namespace quixote

namespace quixote::sql {
namespace {
// Whether SQL can take a value of this type for `type` without a CAST. The value decides if it does.
bool CanConvert(const BoundVal& value, const Type& type) {
  if (value.is_untyped_null) return true;
  if (value.type.is_nested() || (value.type.is_floating() && type.id() == TypeId::Decimal128)) return false;
  return (IsNumeric(value.type) && IsNumeric(type)) || ConvertsImplicitly(value, type);
}

// The digits of a number that is written in decimal, and the power of ten of the last one that is not 0.
struct Digits {
  bool negative = false;
  std::string digits;
  int64_t exponent = 0;
  bool operator==(const Digits&) const = default;
};
Digits DigitsOf(std::string_view number) {
  Digits out;
  bool fraction = false;
  for (size_t i = 0; i < number.size(); ++i) {
    const char c = number[i];
    if (c == '-') out.negative = true;
    if (c == '.') fraction = true;
    if (c >= '0' && c <= '9') {
      if (c != '0' || !out.digits.empty()) out.digits += c;
      out.exponent -= fraction;
    }
    if (c == 'e' || c == 'E') {
      auto power = number.substr(i + 1);
      if (power.starts_with('+')) power.remove_prefix(1);
      int64_t value = 0;
      std::from_chars(power.data(), power.data() + power.size(), value);
      out.exponent += value;
      break;
    }
  }
  for (; !out.digits.empty() && out.digits.back() == '0'; ++out.exponent) out.digits.pop_back();
  return out.digits.empty() ? Digits{} : out;
}

// The value of a literal or a typed NULL.
Value ValueOf(const Expr& literal) {
  const auto& node = detail::ExprAccess::Get(literal);
  if (node.op == detail::Op::TypedNull) return Value::Null(node.type);
  if (node.type.id() == TypeId::Decimal128) return detail::ValueAccess::Decimal(node.type, node.decimal);
  return detail::ValueAccess::Make(node.type, node.value, node.type.has_byte_offsets() ? node.name : std::string());
}

// A constant as a literal, or as a typed NULL.
Expr Evaluate(const PlannerState& st, const std::string& what, const BoundVal& value, Position pos) {
  try {
    return FoldConstant(st.session, value.expr, value.type).value_or(LitNull(value.type));
  } catch (const EngineError& error) {
    Fail(pos, what + ": " + error.what(), error.code());
  }
}

// `value` as a value of `type`, or nothing if that needs a CAST. A value of a whole-number type has to
// stay the same, and so does everything that becomes a whole number or a DECIMAL. But a DECIMAL, REAL
// or DOUBLE becomes the nearest DOUBLE or REAL, as everywhere in SQL. A quoted value may not say more
// than `type` can hold.
std::optional<Value> Convert(PlannerState& st, const BoundVal& value, const Type& type, const std::string& takes, Position pos) {
  const auto cast = [&](BoundVal from, const Type& to) {
    from = CoerceTo(st, std::move(from), to, pos);
    return FoldConstant(st.session, std::move(from.expr), to);
  };
  const bool number = IsNumeric(value.type) && value.type != type;
  std::optional<Expr> converted;
  try {
    converted = cast(value, type);
  } catch (const EngineError& error) {
    // Another number would need another type, and not a CAST.
    if (number) Fail(pos, takes + "and " + value.type.ToString() + " " + ValueOf(value.expr).ToString() + " is out of its range");
    if (std::string_view(error.what()).starts_with("SQL error")) throw;  // has the position already
    Fail(pos, error.what(), error.code());
  }
  if (!converted) return Value::Null(type);
  auto result = ValueOf(*converted);
  if (value.type == type || (value.type.has_byte_offsets() && type.has_byte_offsets())) return result;
  if (value.type.is_text()) {  // a quoted literal
    const auto& text = value.literal_ast->text;
    const auto fits = [&](int64_t nanos) { return nanos % (1'000'000'000 / detail::TicksPerSecond(type.unit())) == 0; };
    bool same = true;
    if (type.id() == TypeId::Decimal128) {
      same = DigitsOf(text) == DigitsOf(result.ToString());
    } else if (type.is_date()) {
      same = text.find(':') == text.npos;  // no time, and so no offset either
    } else if (type.is_time()) {
      if (text.find_first_not_of("0123456789:. \t\n\r\v\f") != text.npos) return {};  // a date or an offset
      int64_t nanos = 0;
      if (!detail::ParseTemporal(text, Type::Time(TimeUnit::Nano), nanos)) nanos = ParseTimeTicks(text, TimeUnit::Nano, pos);
      same = fits(nanos);
    } else if (type.id() == TypeId::Timestamp) {
      const auto parts = ParseIsoTimestampParts(text, pos);
      same = fits(parts.nanos) && !(parts.zoned && type.timezone().empty());
    }
    return same ? std::optional(result) : std::nullopt;
  }
  if (type.is_floating() && !value.type.integer_bits()) return result;
  try {
    const auto back = cast({*converted, type}, value.type);
    if (back && ValueOf(*back) == ValueOf(value.expr)) return result;
  } catch (const EngineError&) {  // out of range
  }
  return {};
}
}  // namespace

void CheckTableFunction(const std::string& name, const TableFunction& function) {
  const auto refuse = [&](const std::string& reason) {
    throw EngineError(ErrorCode::Invalid, "cannot register table function '" + name + "': " + reason);
  };
  if (!function.bind) refuse("its bind function is missing");
  std::set<std::string> names;
  for (const auto& parameter : function.parameters) {
    if (!IsPlainName(parameter.name))
      refuse("the name of a parameter has letters, digits and underscores, and does not start with a digit: '" +
             parameter.name + "'");
    if (!names.insert(detail::FoldAscii(parameter.name)).second)
      refuse("two parameters have the name '" + parameter.name + "'");
    if (parameter.type.is_nested())
      refuse("parameter '" + parameter.name + "' cannot have the type " + parameter.type.ToString());
  }
}

std::shared_ptr<const detail::HostTableFunction> FindTableFunction(const PlannerState& st, std::string_view name) {
  if (!st.catalog.table_functions) return {};
  const auto found = st.catalog.table_functions->find(detail::FoldAscii(name));
  return found == st.catalog.table_functions->end() ? nullptr : found->second;
}

std::optional<std::vector<Value>> TableFunctionArguments(PlannerState& st, const std::string& name,
                                                         const TableFunction& function, const TableRefAst& ref) {
  const auto what = "table function '" + name + "'";
  const auto& parameters = function.parameters;
  const auto& args = ref.func_args;
  // Checked before their number: a named argument can stand anywhere.
  for (const auto& arg : args) {
    // But CURRENT_DATE = ... compares.
    if (arg.kind == ExprKind::Binary && arg.text == "=" && arg.args[0].kind == ExprKind::Column && arg.args[0].qualifier.empty() &&
        !IsStandaloneExpr(arg.args[0], true))
      Fail(arg.pos, what + " takes its arguments by position; named arguments are not supported", ErrorCode::NotImplemented);
    if (IsStandaloneExpr(arg, true)) continue;
    Fail(arg.pos, what + (ContainsSubquery(arg) ? " cannot take a subquery as an argument"
                                                : " requires constant arguments, not columns, aggregates or window functions"),
         ErrorCode::NotImplemented);
  }
  if (args.size() != parameters.size())
    Fail(ref.pos, what + " requires " + std::to_string(parameters.size()) + (parameters.size() == 1 ? " argument" : " arguments") +
                      ", got " + std::to_string(args.size()));

  bool all_known = true;
  std::vector<Value> values;
  for (size_t i = 0; i < args.size(); ++i) {
    const auto& type = parameters[i].type;
    const auto pos = args[i].pos;
    const auto takes = what + " takes " + type.ToString() + " for '" + parameters[i].name + "', ";
    const auto refs_before = st.param_refs_seen;
    auto value = BindExpr(st, args[i], {}, nullptr, nullptr, type);
    // An argument with a parameter that has no value yet has a type, but no value either.
    const bool known = st.param_refs_seen == refs_before;
    if (known && !value.is_untyped_null && !value.type.is_nested()) value.expr = Evaluate(st, what, value, pos);
    if (!CanConvert(value, type)) {
      const auto shown = known && !value.type.is_nested() ? " " + ValueOf(value.expr).ToString() + "; use CAST" : "";
      Fail(pos, takes + "got " + value.type.ToString() + shown, ErrorCode::Type);
    }
    if (!known) {
      all_known = false;
      continue;
    }
    const auto converted = Convert(st, value, type, takes, pos);
    if (!converted)
      Fail(pos, takes + "which cannot hold " + value.type.ToString() + " " + ValueOf(value.expr).ToString() +
                    " exactly; use CAST", ErrorCode::Type);
    values.push_back(*converted);
  }
  if (!all_known) return std::nullopt;
  return values;
}

std::optional<TableVersion> VersionOf(PlannerState& st, const TableRefAst& ref) {
  if (ref.at.empty()) return {};
  const auto& ast = ref.at.front();
  const auto pos = ast.pos;
  const std::string what = ref.at_time ? "AT (TIMESTAMP => ...)" : "AT (VERSION => ...)";
  if (!IsStandaloneExpr(ast, true))
    Fail(pos, what + " requires a constant, not a column, a subquery, an aggregate or a window function", ErrorCode::NotImplemented);
  const auto refs_before = st.param_refs_seen;
  auto value = BindExpr(st, ast, {});
  if (st.param_refs_seen != refs_before) Fail(pos, what + " needs a value for each parameter of the statement in it");
  const auto refuse = [&](const std::string& got) {
    Fail(pos, what + (ref.at_time ? " takes a timestamp or a date, not " : " takes a whole number or a text, not ") + got, ErrorCode::Type);
  };
  if (value.is_untyped_null) refuse("NULL");
  if (value.type.is_nested()) refuse(value.type.ToString());
  value.expr = Evaluate(st, what, value, pos);
  const auto given = ValueOf(value.expr);
  if (given.is_null()) refuse("NULL");
  if (ref.at_time) {
    if (value.type.id() == TypeId::Timestamp) return TableVersion{TableVersion::Kind::Time, given};
    if (!value.type.is_date() && !(value.type.is_text() && value.literal_ast)) refuse(value.type.ToString());
    const auto type = Type::Timestamp(TimeUnit::Micro);
    const auto time = Convert(st, value, type, what + " takes " + type.ToString() + ", ", pos);
    if (!time) refuse("'" + given.ToString() + "'; write TIMESTAMP '...' with its time zone");
    return TableVersion{TableVersion::Kind::Time, *time};
  }
  if (value.type.is_text()) return TableVersion{TableVersion::Kind::Name, Value::Utf8(given.as_string())};
  if (!IsNumeric(value.type) || value.type.is_floating()) refuse(value.type.ToString());
  const auto number = Convert(st, value, Type::Int64, what + " takes a whole number, ", pos);
  if (!number) refuse(given.ToString());
  return TableVersion{TableVersion::Kind::Number, *number};
}
}  // namespace quixote::sql
