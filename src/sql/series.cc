// SPDX-License-Identifier: MIT
// range and generate_series, as tables and as lists.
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
    if (NamesPlace(e)) throw;
    Fail(pos, fn + ": " + e.what(), e.code());
  }
}

// The number of values, where `with_stop` includes one that is equal to `stop`.
uint64_t CountSteps(const std::string& fn, int64_t start, int64_t stop, int64_t step, bool with_stop, Position pos) {
  const auto rows = detail::SeriesLength(start, stop, step, with_stop);
  if (rows > INT64_MAX) Fail(pos, fn + " has too many rows");
  return rows;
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

detail::CalendarStep ToCalendar(const std::string& fn, const IntervalValue& step, Position pos) {
  const auto micros = step.days * 86'400'000'000 + step.micros;
  if ((step.months > 0 || step.days > 0 || step.micros > 0) && (step.months < 0 || step.days < 0 || step.micros < 0))
    Fail(pos, fn + " does not support an interval that goes both forward and back", ErrorCode::NotImplemented);
  if (step.months > INT32_MAX || step.months < -INT32_MAX || micros > INT64_MAX || micros < -INT64_MAX)
    Fail(pos, fn + ": the interval is out of range");
  return {static_cast<int64_t>(step.months), static_cast<int64_t>(micros)};
}

// The type of a series of timestamps: in UTC if an end has a time zone.
Type CalendarType(const BoundVal& start, const BoundVal& stop) {
  const auto zoned = [](const BoundVal& v) { return v.type.id() == TypeId::Timestamp && !v.type.timezone().empty(); };
  return zoned(start) || zoned(stop) ? Type::TimestampUtc() : Type::TimestampUs();
}

std::shared_ptr<detail::ScanPlan> CalendarSeries(PlannerState& st, const std::string& fn, const std::vector<ExprAst>& args,
                                                 const std::vector<BoundVal>& types, bool with_stop) {
  if (args.size() != 3) Fail(args[0].pos, fn + " of dates requires a start, a stop and a step such as INTERVAL 1 DAY");
  const auto type = CalendarType(types[0], types[1]);
  const auto start = Constant(st, fn, args[0], type);
  const auto stop = Constant(st, fn, args[1], type);
  const auto interval = IntervalStep(st, fn, args[2]);
  if (!start || !stop || !interval) return detail::MakeSeries(fn, type, 0, 1, 0);

  const auto step = ToCalendar(fn, *interval, args[2].pos);
  if (!step.months && !step.micros) Fail(args[2].pos, fn + " requires a step other than zero");
  if (step.months) return detail::MakeCalendarSeries(fn, type, *start, step, *stop, with_stop);
  return detail::MakeSeries(fn, type, *start, step.micros, CountSteps(fn, *start, *stop, step.micros, with_stop, args[0].pos));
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

// A list of timestamps for each row. The step is a constant.
BoundVal CalendarList(PlannerState& st, const std::string& fn, const std::vector<ExprAst>& args, BoundVal start, BoundVal stop,
                      bool with_stop) {
  const auto type = CalendarType(start, stop);
  const auto end = [&](BoundVal value, Position pos) {
    if (!value.is_untyped_null && !IsQuotedStringLiteral(value) && !IsTemporal(value.type))
      Fail(pos, fn + " requires dates or timestamps with an INTERVAL, got " + value.type.ToString(), ErrorCode::Type);
    return CoerceTo(st, std::move(value), type, pos);
  };
  const bool has_param = start.has_param || stop.has_param;
  auto first = end(std::move(start), args[0].pos), last = end(std::move(stop), args[1].pos);
  if (!IsStandaloneExpr(args[2], true)) Fail(args[2].pos, fn + " requires a constant INTERVAL", ErrorCode::NotImplemented);
  const auto interval = IntervalStep(st, fn, args[2]);
  const auto step = interval ? ToCalendar(fn, *interval, args[2].pos) : detail::CalendarStep{};
  return {detail::ExprAccess::Series(std::move(first.expr), std::move(last.expr), interval ? Lit(step.micros) : LitNull(Type::Int64), step.months, with_stop),
          Type::List(type), false, nullptr, {}, has_param};
}

// The list that range(...) or generate_series(...) gives for each row.
BoundVal SeriesList(PlannerState& st, const std::string& fn, const ExprAst& ast, const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                    std::vector<WindowBinding>* windows) {
  const bool with_stop = fn == "generate_series";
  const auto& args = ast.args;
  if (args.empty() || args.size() > 3) Fail(ast.pos, fn + " requires a stop, or a start, a stop and an optional step");
  const bool by_interval = args.size() == 3 && IsInterval(args[2]);
  std::vector<BoundVal> values;
  for (const auto& arg : std::span(args).first(args.size() - by_interval)) values.push_back(BindExpr(st, arg, cols, group_env, windows));
  if (by_interval || std::ranges::any_of(values, [](const auto& v) { return !v.is_untyped_null && IsTemporal(v.type); })) {
    if (args.size() != 3) Fail(ast.pos, fn + " of dates requires a start, a stop and a step such as INTERVAL 1 DAY");
    return CalendarList(st, fn, args, std::move(values[0]), std::move(values[1]), with_stop);
  }
  bool has_param = false;
  std::vector<Expr> ends;
  for (size_t i = 0; i < values.size(); ++i) {
    if (!values[i].is_untyped_null && !IsQuotedStringLiteral(values[i]) && !values[i].type.integer_bits())
      Fail(args[i].pos, fn + " requires integers, got " + values[i].type.ToString(), ErrorCode::Type);
    has_param |= values[i].has_param;
    ends.push_back(CoerceTo(st, std::move(values[i]), Type::Int64, args[i].pos).expr);
  }
  if (ends.size() == 1) ends.insert(ends.begin(), Lit(int64_t{0}));
  if (ends.size() == 2) ends.push_back(Lit(int64_t{1}));
  return {detail::ExprAccess::Series(std::move(ends[0]), std::move(ends[1]), std::move(ends[2]), 0, with_stop), Type::List(Type::Int64), false,
          nullptr, {}, has_param};
}
}  // namespace

std::optional<BoundVal> BindSeriesList(PlannerState& st, const std::string& name, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                                       GroupEnv* group_env, std::vector<WindowBinding>* windows) {
  if (name == "range" || name == "generate_series") return SeriesList(st, name, ast, cols, group_env, windows);
  if (name != "__range" && name != "__generate_series") return std::nullopt;
  auto list = SeriesList(st, name.substr(2), ast, cols, group_env, windows);
  list.expr = detail::ExprAccess::WithStrictStep(list.expr);
  return list;
}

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
