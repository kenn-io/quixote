// SPDX-License-Identifier: MIT
// The SQL table functions range and generate_series.
#include "series.h"
#include "pipeline.h"
#include "query.h"
#include "sql/planner_internal.h"

namespace quixote::sql {
namespace {
// The value of a constant argument, or nullopt for NULL.
std::optional<int64_t> ConstantInteger(PlannerState& st, const std::string& fn, const ExprAst& arg) {
  if (!IsStandaloneExpr(arg))
    Fail(arg.pos, fn + " requires constant arguments, not columns or subqueries", ErrorCode::NotImplemented);
  auto v = BindExpr(st, arg, {}, nullptr, nullptr, Type::Int64);
  const bool text = v.literal_ast && v.literal_ast->kind == ExprKind::String;
  if (!v.is_untyped_null && !text && !v.type.integer_bits()) Fail(arg.pos, fn + " requires integers", ErrorCode::Type);
  v = CoerceTo(st, std::move(v), Type::Int64, arg.pos);
  // While the types of parameters are inferred, there is no value to check: as for NULL.
  if (st.inferred_params && st.params.empty() && v.has_param) return std::nullopt;
  try {
    const auto constant = FoldConstant(st.session, std::move(v.expr), Type::Int64);
    if (!constant) return std::nullopt;
    return detail::ExprAccess::Get(*constant).value;
  } catch (const EngineError& e) {
    Fail(arg.pos, fn + ": " + e.what(), e.code());
  }
}
}  // namespace

std::optional<Relation> PlanSeries(PlannerState& st, const TableRefAst& ref) {
  const auto fn = detail::FoldAscii(ref.name);
  const bool with_stop = fn == "generate_series";
  if (!with_stop && fn != "range") return std::nullopt;
  const size_t count = ref.func_args.size();
  if (count < 1 || count > 3) Fail(ref.pos, fn + " requires a stop, or a start, a stop and an optional step");

  bool any_null = false;
  int64_t start = 0, stop = 0, step = 1;
  int64_t* const slots[] = {&start, &stop, &step};
  for (size_t i = 0; i < count; ++i) {
    const auto value = ConstantInteger(st, fn, ref.func_args[i]);
    any_null |= !value;
    *slots[count == 1 ? 1 : i] = value.value_or(1);
  }
  if (step == 0 && !any_null) Fail(ref.func_args[2].pos, fn + " requires a step other than zero");
  const auto distance = step > 0 ? detail::Int128{stop} - start : detail::Int128{start} - stop;
  const auto width = step > 0 ? detail::Int128{step} : -detail::Int128{step};
  // The last value lies at `distance`, or before it.
  const auto reach = with_stop ? distance : distance - 1;
  const auto rows = any_null || reach < 0 ? detail::Int128{0} : reach / width + 1;
  if (rows > INT64_MAX) Fail(ref.pos, fn + " has too many rows");

  auto query = detail::QueryAccess::Make(st.session, std::make_shared<detail::Input>(
      detail::MakeSeries(fn, start, step, static_cast<uint64_t>(rows))));
  // An alias also names the column. The function's name still finds it, as a second name.
  auto names = ref.column_aliases;
  if (names.empty() && !ref.alias.empty()) names = {ref.alias};
  const bool renamed = ref.column_aliases.empty() && !names.empty() && detail::FoldAscii(names.front()) != fn;
  if (renamed) {
    names.push_back(fn);
    query = query.Select({Col(fn), Col(fn).Alias(fn + "_copy")});
  }
  std::vector<ColumnRef> columns;
  query = RenameToFresh(st, query, ref.alias.empty() ? fn : ref.alias, columns, &names);
  if (renamed) columns.back().second_name = true;
  return Relation{std::move(query), std::move(columns)};
}
}  // namespace quixote::sql
