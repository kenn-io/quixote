// SPDX-License-Identifier: MIT
// The SQL table functions range and generate_series.
#include <algorithm>
#include <span>

#include "series.h"
#include "pipeline.h"
#include "query.h"
#include "sql/interval.h"
#include "sql/planner_internal.h"

namespace quixote::sql {
namespace {
// The types of the arguments, before it is clear whether the series has integers or dates. What this
// says about the types of parameters does not count, so it goes into a state of its own.
std::vector<BoundVal> ProbeArguments(const PlannerState& st, const std::string& fn, std::span<const ExprAst> args) {
  std::vector<std::vector<Type>> discard(st.inferred_params ? st.inferred_params->size() : 0);
  PlannerState probe{st.session, st.statement, st.per_call_tables, st.params};
  if (st.inferred_params) probe.inferred_params = &discard;
  probe.placeholder_type = st.placeholder_type;
  probe.known_params = st.known_params;
  std::vector<BoundVal> bound;
  for (const auto& arg : args) {
    if (!IsStandaloneExpr(arg, true))
      Fail(arg.pos, fn + " requires constant arguments, not columns or subqueries", ErrorCode::NotImplemented);
    bound.push_back(BindExpr(probe, arg, {}));
  }
  return bound;
}

bool IsTemporal(const Type& type) { return type.is_date() || type.id() == TypeId::Timestamp; }

// The value of an argument as an integer or a timestamp, or nullopt for NULL.
std::optional<int64_t> Constant(PlannerState& st, const std::string& fn, const ExprAst& arg, Type type) {
  const auto pos = arg.pos;
  auto v = BindExpr(st, arg, {}, nullptr, nullptr, type);
  const bool text = v.literal_ast && v.literal_ast->kind == ExprKind::String;
  if (!v.is_untyped_null && !text && !(type == Type::Int64 ? v.type.integer_bits() != 0 : IsTemporal(v.type)))
    Fail(pos, fn + (type == Type::Int64 ? " requires integers" : " requires dates or timestamps with an INTERVAL"), ErrorCode::Type);
  v = CoerceTo(st, std::move(v), type, pos);
  // While the types of parameters are inferred, there is no value to check: as for NULL.
  if (st.inferred_params && st.params.empty() && v.has_param) return std::nullopt;
  try {
    const auto constant = FoldConstant(st.session, std::move(v.expr), type);
    if (!constant) return std::nullopt;
    return detail::ExprAccess::Get(*constant).value;
  } catch (const EngineError& e) {
    Fail(pos, fn + ": " + e.what(), e.code());
  }
}

// The number of values, where `with_stop` includes one that is equal to `stop`.
uint64_t CountSteps(const std::string& fn, int64_t start, int64_t stop, int64_t step, bool with_stop, Position pos) {
  const auto distance = step > 0 ? detail::Int128{stop} - start : detail::Int128{start} - stop;
  const auto width = step > 0 ? detail::Int128{step} : -detail::Int128{step};
  // The last value lies at `distance`, or before it.
  const auto reach = with_stop ? distance : distance - 1;
  const auto rows = reach < 0 ? detail::Int128{0} : reach / width + 1;
  if (rows > INT64_MAX) Fail(pos, fn + " has too many rows");
  return static_cast<uint64_t>(rows);
}

// Whether an argument is INTERVAL ..., which has no value of its own.
bool IsInterval(const ExprAst& arg) {
  return arg.kind == ExprKind::Interval ||
         (arg.kind == ExprKind::Unary && arg.text == "-" && arg.args[0].kind == ExprKind::Interval);
}

// The step of a series of dates, or nullopt for NULL: an interval, or text with one, which a
// parameter can hold.
std::optional<IntervalValue> IntervalStep(PlannerState& st, const std::string& fn, const ExprAst& arg) {
  if (IsInterval(arg)) return ReadInterval(arg, fn);
  auto v = BindExpr(st, arg, {}, nullptr, nullptr, Type::Utf8);
  if (!v.is_untyped_null && !v.type.is_text()) return ReadInterval(arg, fn);  // fails, and says what it needs
  v = CoerceTo(st, std::move(v), Type::Utf8, arg.pos);
  if (st.inferred_params && st.params.empty() && v.has_param) return std::nullopt;
  const auto constant = FoldConstant(st.session, std::move(v.expr), Type::Utf8);
  if (!constant) return std::nullopt;
  ExprAst text;
  text.kind = ExprKind::String;
  text.pos = arg.pos;
  text.text = detail::ExprAccess::Get(*constant).name;
  return ReadInterval(text, fn);
}

// A series of timestamps, in UTC if an end has a time zone.
std::shared_ptr<detail::ScanPlan> CalendarSeries(PlannerState& st, const std::string& fn, const std::vector<ExprAst>& args,
                                                 const std::vector<BoundVal>& types, bool with_stop) {
  if (args.size() != 3) Fail(args[0].pos, fn + " of dates requires a start, a stop and a step such as INTERVAL 1 DAY");
  const auto zoned = [](const BoundVal& v) { return v.type.id() == TypeId::Timestamp && !v.type.timezone().empty(); };
  const Type type = zoned(types[0]) || zoned(types[1]) ? Type::TimestampUtc() : Type::TimestampUs();
  const auto start = Constant(st, fn, args[0], type);
  const auto stop = Constant(st, fn, args[1], type);
  const auto interval = IntervalStep(st, fn, args[2]);
  if (!start || !stop || !interval) return detail::MakeSeries(fn, type, 0, 1, 0);

  const auto& step = *interval;
  const auto micros = step.days * 86'400'000'000 + step.micros;
  const bool up = step.months > 0 || step.days > 0 || step.micros > 0;
  if (up && (step.months < 0 || step.days < 0 || step.micros < 0))
    Fail(args[2].pos, fn + " does not support an interval that goes both forward and back", ErrorCode::NotImplemented);
  if (!step.months && !micros) Fail(args[2].pos, fn + " requires a step other than zero");
  if (step.months > INT32_MAX || step.months < -INT32_MAX || micros > INT64_MAX || micros < -INT64_MAX)
    Fail(args[2].pos, fn + ": the interval is out of range");
  const auto time = static_cast<int64_t>(micros);
  if (step.months)
    return detail::MakeCalendarSeries(fn, type, *start, {static_cast<int64_t>(step.months), time}, *stop, with_stop);
  return detail::MakeSeries(fn, type, *start, time, CountSteps(fn, *start, *stop, time, with_stop, args[0].pos));
}

std::shared_ptr<detail::ScanPlan> IntegerSeries(PlannerState& st, const std::string& fn, const std::vector<ExprAst>& args,
                                                bool with_stop) {
  bool any_null = false;
  int64_t start = 0, stop = 0, step = 1;
  int64_t* const slots[] = {&start, &stop, &step};
  for (size_t i = 0; i < args.size(); ++i) {
    const auto value = Constant(st, fn, args[i], Type::Int64);
    any_null |= !value;
    *slots[args.size() == 1 ? 1 : i] = value.value_or(1);
  }
  if (any_null) return detail::MakeSeries(fn, Type::Int64, 0, 1, 0);
  if (step == 0) Fail(args[2].pos, fn + " requires a step other than zero");
  return detail::MakeSeries(fn, Type::Int64, start, step, CountSteps(fn, start, stop, step, with_stop, args[0].pos));
}
}  // namespace

std::optional<Relation> PlanSeries(PlannerState& st, const TableRefAst& ref) {
  const auto fn = detail::FoldAscii(ref.name);
  const bool with_stop = fn == "generate_series";
  if (!with_stop && fn != "range") return std::nullopt;
  const auto& args = ref.func_args;
  if (args.empty() || args.size() > 3) Fail(ref.pos, fn + " requires a stop, or a start, a stop and an optional step");

  const bool by_interval = args.size() == 3 && IsInterval(args[2]);
  const auto types = ProbeArguments(st, fn, std::span(args).first(args.size() - by_interval));
  const bool dates = by_interval || std::ranges::any_of(types, [](const auto& v) { return !v.is_untyped_null && IsTemporal(v.type); });
  auto series = dates ? CalendarSeries(st, fn, args, types, with_stop)
                      : IntegerSeries(st, fn, args, with_stop);

  auto query = detail::QueryAccess::Make(st.session, std::make_shared<detail::Input>(std::move(series)));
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
