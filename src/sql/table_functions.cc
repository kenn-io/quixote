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
namespace {
// The position of a parameter by its name, in any ASCII case.
size_t Find(const std::vector<std::string>& names, std::string_view parameter) {
  for (size_t i = 0; i < names.size(); ++i)
    if (detail::FoldAscii(names[i]) == detail::FoldAscii(parameter)) return i;
  std::string known;
  for (const auto& name : names) known += (known.empty() ? "" : ", ") + name;
  throw EngineError(ErrorCode::Invalid, "the table function has no parameter '" + std::string(parameter) + "', only: " + known);
}
}  // namespace

Query detail::TableFunctionAccess::Bind(const BindContext& context, const TableFunction& function,
                                        const TableFunctionArguments& arguments) {
  auto data = std::make_shared<TableFunctionCallData>();
  for (size_t i = 0; i < arguments.size(); ++i) {
    const auto& parameter = function.parameters[i];
    data->names.push_back(parameter.name);
    data->arguments.push_back(arguments[i].value_or(Value::Null(parameter.type)));
    data->given.push_back(arguments[i].has_value());
  }
  return function.bind(context, TableFunctionCall(std::move(data)));
}

std::span<const Value> TableFunctionCall::arguments() const noexcept { return data_->arguments; }

const Value& TableFunctionCall::operator[](std::string_view parameter) const {
  return data_->arguments[Find(data_->names, parameter)];
}

bool TableFunctionCall::given(std::string_view parameter) const { return data_->given[Find(data_->names, parameter)]; }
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
  const TableFunctionParameter* optional = nullptr;  // the first one
  for (const auto& parameter : function.parameters) {
    if (!IsPlainName(parameter.name))
      refuse("the name of a parameter has letters, digits and underscores, and does not start with a digit: '" +
             parameter.name + "'");
    if (!names.insert(detail::FoldAscii(parameter.name)).second)
      refuse("two parameters have the name '" + parameter.name + "'");
    if (parameter.type.is_nested())
      refuse("parameter '" + parameter.name + "' cannot have the type " + parameter.type.ToString());
    // Otherwise the first value of a call could go to an optional parameter while a required one has none.
    if (parameter.optional && !optional) optional = &parameter;
    if (!parameter.optional && optional)
      refuse("parameter '" + parameter.name + "' is required, so it cannot follow the optional '" + optional->name + "'");
  }
}

std::shared_ptr<const detail::HostTableFunction> FindTableFunction(const PlannerState& st, std::string_view name) {
  if (!st.catalog.table_functions) return {};
  const auto found = st.catalog.table_functions->find(detail::FoldAscii(name));
  return found == st.catalog.table_functions->end() ? nullptr : found->second;
}

namespace {
bool HasName(const TableRefAst& ref, size_t argument) {
  return argument < ref.arg_names.size() && !ref.arg_names[argument].text.empty();
}

// Which argument of a call each parameter gets, or nothing for one that the call leaves out.
std::vector<std::optional<size_t>> ArgumentOfEach(const std::string& what, const std::vector<TableFunctionParameter>& parameters,
                                                  const TableRefAst& ref) {
  const auto count = [](size_t n) { return std::to_string(n) + (n == 1 ? " argument" : " arguments"); };
  std::vector<std::optional<size_t>> arguments(parameters.size());
  for (size_t i = 0; i < ref.func_args.size(); ++i) {
    auto place = i;
    if (HasName(ref, i)) {
      const auto& name = ref.arg_names[i];
      const auto found = std::ranges::find(parameters, detail::FoldAscii(name.text),
                                           [](const auto& parameter) { return detail::FoldAscii(parameter.name); });
      if (found == parameters.end()) {
        std::string known;
        for (const auto& parameter : parameters) known += (known.empty() ? ", only: " : ", ") + parameter.name;
        Fail(name.pos, what + " has no parameter '" + name.text + "'" + known);
      }
      place = static_cast<size_t>(found - parameters.begin());
      if (arguments[place]) Fail(name.pos, what + " gets '" + found->name + "' twice");
    } else if (i >= parameters.size()) {
      const bool optional = !parameters.empty() && parameters.back().optional;
      Fail(ref.pos, what + " takes " + (optional ? "at most " : "") + count(parameters.size()) + ", got " +
                        std::to_string(ref.func_args.size()));
    }
    arguments[place] = i;
  }
  std::string missing;
  for (size_t p = 0; p < parameters.size(); ++p)
    if (!arguments[p] && !parameters[p].optional) missing += (missing.empty() ? "'" : ", '") + parameters[p].name + "'";
  if (!missing.empty()) Fail(ref.pos, what + " requires a value for " + missing);
  return arguments;
}
}  // namespace

std::optional<detail::TableFunctionArguments> ArgumentsOfCall(PlannerState& st, const std::string& name,
                                                              const TableFunction& function, const TableRefAst& ref) {
  const auto what = "table function '" + name + "'";
  const auto& args = ref.func_args;
  for (size_t i = 0; i < args.size(); ++i) {
    const auto& arg = args[i];
    // `size = 3` compares, also where an argument may be a column one day. But CURRENT_DATE = ... can be meant so.
    if (!HasName(ref, i) && arg.kind == ExprKind::Binary && arg.text == "=" && arg.args[0].kind == ExprKind::Column &&
        arg.args[0].qualifier.empty() && !IsStandaloneExpr(arg.args[0], true))
      Fail(arg.pos, what + ": write " + arg.args[0].text + " => ... to give an argument by name");
  }
  const auto arguments = ArgumentOfEach(what, function.parameters, ref);
  for (const auto& arg : args) {
    if (IsStandaloneExpr(arg, true)) continue;
    Fail(arg.pos, what + (ContainsSubquery(arg) ? " cannot take a subquery as an argument"
                                                : " requires constant arguments, not columns, aggregates or window functions"),
         ErrorCode::NotImplemented);
  }

  bool all_known = true;
  detail::TableFunctionArguments values(function.parameters.size());
  // In the order of the declaration. The first use of a parameter of the statement decides its type, and that
  // must not depend on how the call is written.
  for (size_t p = 0; p < values.size(); ++p) {
    if (!arguments[p]) continue;
    const auto& parameter = function.parameters[p];
    const auto& type = parameter.type;
    const auto& arg = args[*arguments[p]];
    const auto pos = arg.pos;
    const auto takes = what + " takes " + type.ToString() + " for '" + parameter.name + "', ";
    const auto refs_before = st.param_refs_seen;
    auto value = BindExpr(st, arg, {}, nullptr, nullptr, type);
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
    values[p] = *converted;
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
    const bool has_zone = value.type.id() == TypeId::Timestamp;
    if (!has_zone && !value.type.is_date() && !IsQuotedStringLiteral(value)) refuse(value.type.ToString());
    const auto type = Type::Timestamp(TimeUnit::Micro, has_zone ? std::string(value.type.timezone()) : "");
    const auto time = Convert(st, value, type, what + " takes " + type.ToString() + ", ", pos);
    if (!time && has_zone) refuse(given.ToString() + ", which has more digits than microseconds");
    if (!time) refuse("'" + given.ToString() + "'; write TIMESTAMP '...' with its time zone");
    return TableVersion(*time);
  }
  if (value.type.is_text()) return TableVersion(Value::Utf8(given.as_string()));
  if (!IsNumeric(value.type) || value.type.is_floating()) refuse(value.type.ToString());
  const auto number = Convert(st, value, Type::Int64, what + " takes a whole number, ", pos);
  if (!number) refuse(given.ToString());
  return TableVersion(*number);
}
}  // namespace quixote::sql
