// SPDX-License-Identifier: MIT
// Calls of functions that the host computes (Session::RegisterFunction). Each call in a SELECT
// list becomes a plan step of its own that adds a column to the rows, right after FROM and
// WHERE, or after the grouping and HAVING if the call takes an aggregate. The SELECT list then
// reads that column, so nothing that moves, copies or folds an expression ever meets the call.
// Calls anywhere else are refused.
#include <algorithm>
#include <utility>

#include "host_aggregate.h"
#include "host_function.h"
#include "kernels_ext.h"
#include "query.h"
#include "shared_subplan.h"
#include "sql/planner_internal.h"

namespace quixote::sql {
namespace {
[[noreturn]] void RefuseIn(const ExprAst& call, std::string_view place) {
  Fail(call.pos, "host function '" + call.text + "' is not supported in " + std::string(place) +
                     "; call it in the SELECT list of a subquery in FROM", ErrorCode::NotImplemented);
}

// Whether `ast` evaluates its argument `i` for every row that it is evaluated for. AND, OR,
// IN and the rest always evaluate all of them.
bool AlwaysEvaluates(const ExprAst& ast, size_t i) {
  if (ast.filter) return false;
  // The operand of CASE x WHEN and the first condition.
  if (ast.kind == ExprKind::Case) return i == 0 || (ast.flag && i == 1);
  if (ast.kind != ExprKind::Call || ast.window) return true;
  const auto fn = detail::FoldAscii(ast.text);
  return i == 0 || (fn != "coalesce" && fn != "ifnull" && fn != "nvl" && fn != "if" && fn != "iff");
}

}  // namespace

bool IsPlainName(std::string_view name) {
  const auto letter = [](char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'; };
  return !name.empty() && letter(name[0]) &&
         std::ranges::all_of(name, [&](char c) { return letter(c) || (c >= '0' && c <= '9'); });
}

bool ConvertsImplicitly(const BoundVal& value, const Type& type) {
  if (value.is_untyped_null || value.type == type) return true;
  const bool literal = value.literal_ast && value.literal_ast->kind != ExprKind::Param;
  if (literal && value.type.is_text() && (type.is_text() || QuotedStringCoercesTo(type))) return true;
  if ((value.type.is_text() && type.is_text()) || (value.type.is_binary() && type.is_binary())) return true;
  const auto& node = detail::ExprAccess::Get(value.expr);
  if (literal && node.op == detail::Op::Literal && value.type.integer_bits() && type.integer_bits())
    return detail::FitsInteger(node.value, type);
  if (value.type.is_nested() || type.is_nested()) return false;
  try {
    return CommonSqlType(value.type, type, {}) == type;
  } catch (const EngineError&) {
    return false;
  }
}

std::shared_ptr<const detail::HostFunction> FindHostFunction(const PlannerState& st, const ExprAst& call) {
  if (!st.catalog.functions || call.kind != ExprKind::Call) return {};
  const auto found = st.catalog.functions->find(detail::FoldAscii(call.text));
  if (found == st.catalog.functions->end()) return {};
  if (!st.allow_temp_in_view)
    Fail(call.pos, "persistent view cannot use host function '" + call.text + "'; use CREATE TEMP VIEW");
  return found->second;
}

HostAggregateNames NamesOf(std::shared_ptr<const detail::HostAggregates> aggregates) {
  if (!aggregates || aggregates->empty()) return {};
  return [aggregates = std::move(aggregates)](const std::string& name) { return aggregates->contains(name); };
}

HostAggregateCall BindHostAggregate(PlannerState& st, const ExprAst& call, std::optional<Expr> filter,
                                    const std::function<BoundVal(const ExprAst&, std::optional<Type>)>& bind) {
  const std::string name = "aggregate function '" + call.text + "'";
  const auto found = st.catalog.aggregates ? st.catalog.aggregates->find(detail::FoldAscii(call.text))
                                           : detail::HostAggregates::const_iterator{};
  if (!st.catalog.aggregates || found == st.catalog.aggregates->end()) Fail(call.pos, name + " is no longer registered");
  if (!st.allow_temp_in_view)
    Fail(call.pos, "persistent view cannot use host " + name + "; use CREATE TEMP VIEW");
  if (call.flag)
    Fail(call.pos, "DISTINCT is not supported in " + name + "; read from a subquery with SELECT DISTINCT",
         ErrorCode::NotImplemented);
  if (!call.order_flags.empty())
    Fail(call.pos, "ORDER BY is not supported in " + name + ", which gets its rows in no particular order",
         ErrorCode::NotImplemented);
  if (!call.arg_names.empty()) Fail(call.pos, name + " takes no named arguments");
  const auto& types = found->second->function.arguments;
  if (call.args.size() != types.size())
    Fail(call.pos, name + " requires " + std::to_string(types.size()) + (types.size() == 1 ? " argument" : " arguments"));
  std::vector<Expr> arguments;
  for (size_t i = 0; i < types.size(); ++i) {
    auto value = bind(call.args[i], types[i]);
    if (!ConvertsImplicitly(value, types[i]))
      Fail(call.args[i].pos, name + " takes " + types[i].ToString() + " as argument " + std::to_string(i + 1) + ", got " +
                                 value.type.ToString() + "; use CAST", ErrorCode::Type);
    arguments.push_back(CoerceTo(st, std::move(value), types[i], call.args[i].pos).expr);
  }
  return {detail::ExprAccess::CallAggregate(found->second, std::move(arguments), std::move(filter)),
          found->second->function.result};
}

void RefuseCorrelated(const GroupEnv& groups) {
  for (const auto& aggregate : groups.aggs) {
    if (aggregate.host)
      throw EngineError(ErrorCode::NotImplemented,
                        "an aggregate function of the host is not supported in a subquery that reads columns of the outer "
                        "query; group in a subquery in FROM and join it");
  }
}

void RefuseHostCalls(const PlannerState& st, const ExprAst& expr, std::string_view place) {
  if (!st.catalog.functions) return;
  detail::CheckStack(expr.nesting);
  if (FindHostFunction(st, expr)) RefuseIn(expr, place);
  ForEachPart(expr, [&](const ExprAst& part) { RefuseHostCalls(st, part, place); });
}

namespace {
void RefuseInFrom(const PlannerState& st, const TableRefAst& ref) {
  detail::CheckStack(ref.nesting);
  if (ref.on) RefuseHostCalls(st, *ref.on, "ON");
  for (const auto& arg : ref.func_args) RefuseHostCalls(st, arg, "a table function");
  for (const auto& value : ref.at) RefuseHostCalls(st, value, "AT");
  if (ref.left) RefuseInFrom(st, *ref.left);
  if (ref.right) RefuseInFrom(st, *ref.right);
}

// A call that is written inside OVER. One that an alias there stands for has a column of its own.
void RefuseInWindows(const PlannerState& st, const ExprAst& expr) {
  detail::CheckStack(expr.nesting);
  if (expr.window) ForEachPart(*expr.window, [&](const ExprAst& part) { RefuseHostCalls(st, part, "OVER"); });
  ForEachPart(expr, [&](const ExprAst& part) { RefuseInWindows(st, part); });
}
}  // namespace

void RefuseHostCallsOutsideItems(const PlannerState& st, const SelectAst& sel) {
  if (!st.catalog.functions) return;
  if (sel.from) RefuseInFrom(st, *sel.from);
  if (sel.having) RefuseHostCalls(st, *sel.having, "HAVING");
  if (sel.qualify) RefuseHostCalls(st, *sel.qualify, "QUALIFY");
  for (const auto& d : sel.distinct_on) RefuseHostCalls(st, d, "DISTINCT ON");
  for (const auto& w : sel.windows) {
    ForEachPart(w.spec, [&](const ExprAst& part) { RefuseHostCalls(st, part, "OVER"); });
  }
  for (const auto& item : sel.items) RefuseInWindows(st, item.expr);
}

bool HasHostCall(const PlannerState& st, const ExprAst& expr) {
  if (!st.catalog.functions) return false;
  detail::CheckStack(expr.nesting);
  bool found = FindHostFunction(st, expr) != nullptr;
  ForEachPart(expr, [&](const ExprAst& part) { found = found || HasHostCall(st, part); });
  return found;
}

bool HostCalls::In(const std::vector<SelectItemAst>& items) const {
  return std::ranges::any_of(items, [&](const auto& item) { return HasHostCall(st_, item.expr); });
}

void HostCalls::Take(std::vector<SelectItemAst>& items) {
  written_ = items;
  for (auto& item : items) Replace(item.expr, true);
  for (const auto& call : calls_) {
    if (!call.needed)
      Fail(call.written.pos, "host function '" + call.written.text + "' is called where the query does not need it for "
                             "every row, as in a branch of CASE; call it in the SELECT list of a subquery in FROM",
           ErrorCode::NotImplemented);
  }
}

void HostCalls::Replace(ExprAst& ast, bool needed) {
  detail::CheckStack(ast.nesting);
  if (const auto function = FindHostFunction(st_, ast)) {
    if (!groups_ && std::ranges::any_of(ast.args, ContainsAggregate)) {
      // The aggregates in its arguments can take calls that run for each row.
      for (auto& arg : ast.args) Replace(arg, true);
      return;
    }
    ast = AddColumn(function, ast, needed);
    return;
  }
  // Copies of an expression share its window and its filter.
  if (ast.window) {
    auto window = std::make_shared<WindowAst>(*ast.window);
    for (auto& p : window->partition_by) Replace(p, true);
    for (auto& o : window->order_by) Replace(o.expr, true);
    ast.window = std::move(window);
  }
  for (size_t i = 0; i < ast.args.size(); ++i) Replace(ast.args[i], needed && AlwaysEvaluates(ast, i));
  if (ast.filter && HasHostCall(st_, *ast.filter)) {
    auto filter = std::make_shared<ExprAst>(*ast.filter);
    Replace(*filter, needed);
    ast.filter = std::move(filter);
  }
}

ExprAst HostCalls::AddColumn(const std::shared_ptr<const detail::HostFunction>& function, const ExprAst& call,
                             bool needed) {
  for (auto& existing : calls_) {
    if (!AstStructurallyEqual(existing.written, call, &rel_.columns)) continue;
    existing.needed |= needed;
    return existing.column;
  }
  const std::string name = "host function '" + call.text + "'";
  if (call.window) RefuseIn(call, "OVER");
  if (call.filter || call.flag || call.flag2 || !call.order_flags.empty() || !call.arg_names.empty())
    Fail(call.pos, name + " takes plain arguments only");
  const auto& types = function->arguments;
  if (call.args.size() != types.size())
    Fail(call.pos, name + " requires " + std::to_string(types.size()) + (types.size() == 1 ? " argument" : " arguments"));
  Call added{call, {}, needed, true};
  std::vector<Expr> arguments;
  for (size_t i = 0; i < types.size(); ++i) {
    ExprAst arg = call.args[i];
    const auto* kind = ContainsAggregate(arg)  ? "an aggregate function"
                       : ContainsWindow(arg)   ? "a window function"
                       : ContainsUnnest(arg)   ? "unnest"
                       : ContainsSubquery(arg) ? "a subquery"
                                               : nullptr;
    if (kind)
      Fail(arg.pos, "an argument of " + name + " cannot contain " + kind + "; compute it in a subquery in FROM",
           ErrorCode::NotImplemented);
    Replace(arg, true);
    // As it is written. A column that is a bare NULL has no reference left once it is bound.
    ForEachColumn(arg, [&](const ExprAst& c) { added.constant = added.constant && c.physical.empty() && !ScopeHas(rel_.columns, c); });
    auto value = BindExpr(st_, arg, rel_.columns, nullptr, nullptr, types[i]);
    if (!ConvertsImplicitly(value, types[i]))
      Fail(arg.pos, name + " takes " + types[i].ToString() + " as argument " + std::to_string(i + 1) + ", got " +
                        value.type.ToString() + "; use CAST", ErrorCode::Type);
    arguments.push_back(CoerceTo(st_, std::move(value), types[i], arg.pos).expr);
  }
  const auto physical = st_.FreshCol("__fn");
  rel_.query = detail::QueryAccess::Call(rel_.query, function, std::move(arguments), physical);
  rel_.columns.push_back({"", "", physical, detail::FoldAscii(physical), physical, function->result, true, true});
  added.column.kind = ExprKind::Column;
  added.column.pos = call.pos;
  // For errors that name the column.
  added.column.text = call.spelling.empty() ? call.text + "(...)" : std::string(call.spelling);
  added.column.physical = physical;
  calls_.push_back(std::move(added));
  return calls_.back().column;
}

const ExprAst* HostCalls::Repeated(const ExprAst& expr, const std::vector<SelectItemAst>& items) const {
  for (size_t i = 0; i < written_.size(); ++i) {
    if (AstStructurallyEqual(expr, written_[i].expr, &rel_.columns)) return &items[i].expr;
  }
  return nullptr;
}

ExprAst HostCalls::GroupKey(const ExprAst& expr, const std::vector<SelectItemAst>& items) const {
  if (const auto* item = Repeated(expr, items)) return *item;
  RefuseHostCalls(st_, expr, "GROUP BY");
  return expr;
}

ExprAst HostCalls::OrderKey(ExprAst expr, const std::vector<SelectItemAst>& items) const {
  if (!written_.empty()) {
    // Aliases stand for the items as they were written when it comes to repeating one.
    ExprAst written = expr;
    ResolveAliases(written, written_, rel_.columns);
    if (const auto* item = Repeated(written, items)) return *item;
  }
  RefuseHostCalls(st_, expr, "ORDER BY");
  ResolveAliases(expr, items, rel_.columns);  // An alias can stand for a call that waits for the grouping.
  return expr;
}

void HostCalls::RefuseConstant() const {
  for (const auto& call : calls_) {
    if (call.constant)
      Fail(call.written.pos, "host function '" + call.written.text + "' with constant arguments alone is not supported "
                             "in a SELECT that groups; call it in a subquery in FROM", ErrorCode::NotImplemented);
  }
}

void CheckFunctionName(const Session& session, const std::string& name) {
  const auto refuse = [&](const std::string& reason) {
    throw EngineError(ErrorCode::Invalid, "cannot register function '" + name + "': " + reason);
  };
  if (!IsPlainName(name) || name.starts_with("__"))
    refuse("a name has letters, digits and underscores, and does not start with a digit or two underscores");
  const std::string advice = "; use another name, for example with a prefix ('acme_" + name + "')";
  // Whether the planner knows the name is for the planner to say. There is no list to keep.
  const std::map<std::string, Query> tables;
  const std::vector<BoundParam> params;
  const detail::ActiveStatement active(session);
  StatementState statement(active, nullptr);
  PlannerState st{session, statement, tables, params};
  st.catalog.functions = nullptr;
  st.catalog.aggregates = nullptr;
  st.catalog.table_functions = nullptr;
  // The parser knows some functions only by their number of arguments, and some stand in FROM.
  for (const auto& call : {name + "()", name + "(NULL)", name + "(NULL, NULL)", name + "(NULL, NULL, NULL)",
                           "* FROM " + name + "(NULL)"}) {
    st.unknown_function = false;
    try {
      const auto parsed = ParseStatement("SELECT " + call);
      (void)PlanQuery(st, std::get<QueryAst>(parsed.body));
    } catch (const EngineError&) {
      // Not callable like this, unless the planner found no such function.
    }
    if (!st.unknown_function) refuse("this version of Quixote has a built-in function with that name" + advice);
  }
}
}  // namespace quixote::sql
