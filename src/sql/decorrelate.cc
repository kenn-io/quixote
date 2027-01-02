// SPDX-License-Identifier: MIT
#include <array>
#include <span>
#include "sql/interval.h"
#include "sql/planner_internal.h"
#include "sql/cardinality.h"
#include "sql/join_order.h"
#include "expression.h"
#include "kernels_ext.h"
#include "nested.h"
#include "quantile.h"
#include "query.h"
#include "regex_engine.h"
#include "temporal.h"
#include "quixote/error.h"
#include <algorithm>
#include <charconv>
#include <cmath>
#include <limits>
#include <numbers>
#include <ranges>
#include <sstream>
#include <tuple>
#include <unordered_map>
#include <unordered_set>

namespace quixote::sql {

namespace {
bool IsQuantileName(std::string_view fn) {
  return fn == "median" || fn == "quantile" || fn == "quantile_cont" || fn == "quantile_disc" ||
         fn == "percentile_cont" || fn == "percentile_disc";
}
bool IsStringAggName(std::string_view fn) { return fn == "string_agg" || fn == "group_concat" || fn == "listagg"; }
bool IsListAggName(std::string_view fn) { return fn == "list" || fn == "array_agg"; }
bool IsBitwiseName(std::string_view fn) { return fn == "bit_and" || fn == "bit_or" || fn == "bit_xor"; }
bool IsCountIfName(std::string_view fn) { return fn == "count_if" || fn == "countif"; }
bool IsArgMaxName(std::string_view fn) { return fn == "arg_max" || fn == "argmax" || fn == "max_by"; }
bool IsArgMinName(std::string_view fn) { return fn == "arg_min" || fn == "argmin" || fn == "min_by"; }
bool IsPairName(std::string_view fn) {
  return fn == "corr" || fn == "covar_pop" || fn == "covar_samp" || fn == "regr_slope" || fn == "regr_count";
}
detail::Op PairStatistic(std::string_view fn) {
  return fn == "corr" ? detail::Op::Corr : fn == "covar_pop" ? detail::Op::CovarPop
         : fn == "covar_samp" ? detail::Op::CovarSamp : detail::Op::RegrSlope;
}
// The aggregates that are 0 and not null without rows.
bool IsCountName(std::string_view fn) { return fn == "count" || IsCountIfName(fn) || fn == "regr_count"; }
}  // namespace

bool IsAggregateName(std::string_view fn) {
  return fn == "count" || fn == "sum" || fn == "avg" || fn == "min" || fn == "max" ||
         fn == "bool_and" || fn == "bool_or" ||
         fn == "stddev" || fn == "stddev_samp" || fn == "stddev_pop" ||
         fn == "var_samp" || fn == "variance" || fn == "var_pop" ||
         fn == "any_value" || fn == "first" || fn == "last" || IsBitwiseName(fn) || IsCountIfName(fn) ||
         IsArgMaxName(fn) || IsArgMinName(fn) || IsPairName(fn) ||
         IsQuantileName(fn) || IsStringAggName(fn) || IsListAggName(fn);
}

namespace {

bool IsWindowOnlyName(std::string_view fn) {
  return fn == "row_number" || fn == "rank" || fn == "dense_rank" || fn == "lag" || fn == "lead" ||
         fn == "percent_rank" || fn == "cume_dist" || fn == "ntile" ||
         fn == "first_value" || fn == "last_value" || fn == "nth_value";
}

// How much a type says: a list of lists more than a list, and one of texts more than one of Int32, which stands for knowing nothing.
static size_t Says(const Type& type) {
  detail::CheckStack();
  size_t much = type == Type::Int32 ? 1 : 2;
  if (type.is_nested()) for (const auto& field : type.fields()) much += Says(field.type);
  return much;
}

// The field of a struct, whatever the case of its name, or null.
const Field* FieldNamed(const Type& type, std::string_view name) {
  if (type.id() != TypeId::kStruct) return nullptr;
  const auto folded = detail::FoldAscii(name);
  for (const auto& field : type.fields()) if (detail::FoldAscii(field.name) == folded) return &field;
  return nullptr;
}

// What two places know of one type, where Int32 stands for knowing nothing: {'a': 'x', 'b': NULL} and {'a': NULL, 'b': 'y'} together say
// that both are texts. If they disagree, or have different fields, it is the one that says more.
static Type Together(const Type& a, const Type& b) {
  detail::CheckStack();
  if (a == b) return a;
  if (a.is_list() && b.is_list()) {
    const auto item = Together(a.value_field().type, b.value_field().type);
    return a.id() == TypeId::kLargeList ? Type::LargeList(item) : Type::List(item);
  }
  if (a.id() == TypeId::kMap && b.id() == TypeId::kMap)
    return Type::Map(Together(a.key_field().type, b.key_field().type), Together(a.item_field().type, b.item_field().type));
  if (a.id() == TypeId::kStruct && b.id() == TypeId::kStruct && a.fields().size() == b.fields().size()) {
    std::vector<Field> fields(a.fields().begin(), a.fields().end());
    for (auto& field : fields) {
      const auto* same = FieldNamed(b, field.name);
      if (!same) return Says(b) > Says(a) ? b : a;
      field.type = Together(field.type, same->type);
    }
    return Type::Struct(std::move(fields));
  }
  return Says(b) > Says(a) ? b : a;
}

void RecordParamIndex(PlannerState& st, size_t idx, Type target, bool is_default) {
  if (!st.inferred_params || idx >= st.inferred_params->size()) return;
  if (is_default) {
    if (st.inferred_param_defaults.size() < st.inferred_params->size())
      st.inferred_param_defaults.resize(st.inferred_params->size());
    auto& slot = st.inferred_param_defaults[idx];
    slot = slot ? Together(*slot, target) : target;
  } else {
    auto& cands = (*st.inferred_params)[idx];
    if (std::find(cands.begin(), cands.end(), target) == cands.end()) {
      cands.push_back(target);
    }
  }
}

Type PlaceholderType(const PlannerState& st) {
  return (st.inferred_params && st.params.empty()) ? st.placeholder_type : Type::Int32;
}

void RecordParamType(PlannerState& st, const ExprAst* ast, Type target) {
  if (!ast || ast->kind != ExprKind::Param) return;
  RecordParamIndex(st, static_cast<size_t>(ast->param_index - 1), target, false);
}

void RecordParamType(PlannerState& st, const BoundVal& val, Type target) {
  RecordParamType(st, val.literal_ast, target);
  for (size_t idx : val.untyped_params) RecordParamIndex(st, idx, target, false);
}

}  // namespace

void RecordParamDefault(PlannerState& st, const BoundVal& val, Type target) {
  if (val.untyped_params.size() > 1) st.types_depend = true;
  if (val.literal_ast && val.literal_ast->kind == ExprKind::Param)
    RecordParamIndex(st, static_cast<size_t>(val.literal_ast->param_index - 1), target, true);
  for (size_t idx : val.untyped_params) RecordParamIndex(st, idx, target, true);
}

namespace {

// Evaluate constant integer argument (e.g. ROUND digits, SPLIT_PART index).
int64_t RequireConstInt(const ExprAst& ast, std::string_view what) {
  if (ast.kind == ExprKind::Number && !ast.flag) return ParseSqlInt64(ast.text, ast.pos);
  if (ast.kind == ExprKind::Unary && ast.text == "-" && ast.args.size() == 1 &&
      ast.args[0].kind == ExprKind::Number && !ast.args[0].flag) {
    return ParseSqlInt64("-" + ast.args[0].text, ast.pos);
  }
  Fail(ast.pos, std::string(what) + " requires a constant integer");
}

std::string RequireConstString(const ExprAst& ast, std::string_view what, ErrorCode code = ErrorCode::Invalid) {
  if (ast.kind == ExprKind::String) return ast.text;
  Fail(ast.pos, std::string(what) + " requires a constant string literal", code);
}

// The constant pattern of a function, with its options, if any, as DuckDB has them. `all` is for the option g.
std::string RegexWithOptions(const ExprAst& pattern, const ExprAst* options, const std::string& fn, bool* all = nullptr) {
  auto text = RequireConstString(pattern, fn + " pattern");
  if (!options) return text;
  bool any_case = false, newlines = false, literal = false;
  for (const char option : RequireConstString(*options, fn + " options argument")) {
    if (option == 'g' && !all) Fail(options->pos, "the option 'g' is only for regexp_replace");
    switch (option) {
      case 'c': case 'i': any_case = option == 'i'; break;
      case 's': newlines = true; break;
      case 'm': case 'n': case 'p': newlines = false; break;  // This is so without them.
      case 'l': literal = true; break;
      case 'g': *all = true; break;
      case ' ': case '\t': case '\n': break;
      default:
        Fail(options->pos, "unknown option in '" + options->text + "'; a regular expression takes c, i, l, m, n, p and s, and g in regexp_replace");
    }
  }
  if (literal) {
    std::string escaped;
    for (const char c : text) {
      if (std::string_view("\\.+*?()|[]{}^$").find(c) != std::string_view::npos) escaped += '\\';
      escaped += c;
    }
    text = std::move(escaped);
  }
  return (any_case ? newlines ? "(?is)" : "(?i)" : newlines ? "(?s)" : "") + text;
}

int64_t NegateIntervalCount(int64_t cnt, Position pos) {
  if (cnt == std::numeric_limits<int64_t>::min()) Fail(pos, "interval arithmetic overflow");
  return -cnt;
}

bool IsNiladicCurrentDate(const ExprAst& ast) {
  return ast.kind == ExprKind::Column && ast.qualifier.empty() && ast.physical.empty() && !ast.flag &&
         detail::FoldAscii(ast.text) == "current_date";
}

bool IsNiladicCurrentTimestamp(const ExprAst& ast) {
  return ast.kind == ExprKind::Column && ast.qualifier.empty() && ast.physical.empty() && !ast.flag &&
         detail::FoldAscii(ast.text) == "current_timestamp";
}

// The same time without a zone. That of a session is always UTC.
bool IsNiladicLocalTimestamp(const ExprAst& ast) {
  return ast.kind == ExprKind::Column && ast.qualifier.empty() && ast.physical.empty() && !ast.flag &&
         detail::FoldAscii(ast.text) == "localtimestamp";
}

// Other names of now().
bool IsNow(std::string_view fn) { return fn == "now" || fn == "get_current_timestamp" || fn == "transaction_timestamp"; }

std::string NormalizeIntervalUnit(std::string_view raw, Position pos, std::string_view what) {
  if (auto u = TryNormalizeIntervalUnit(raw)) return *u;
  Fail(pos, "unsupported " + std::string(what) + " unit: " + std::string(raw));
}

bool IsDateOnlyIntervalUnit(std::string_view canonical_unit) {
  return canonical_unit == "year" || canonical_unit == "quarter" || canonical_unit == "month" ||
         canonical_unit == "week" || canonical_unit == "day";
}

// The INTERVAL that is a factor of a product, as in n * INTERVAL 1 DAY, or `ast` itself. Null if there is none.
const ExprAst* FindInterval(const ExprAst& ast, std::vector<const ExprAst*>* other_factors = nullptr) {
  if (ast.kind == ExprKind::Interval) return &ast;
  if (ast.kind != ExprKind::Binary || ast.text != "*") return nullptr;
  detail::CheckStack();
  for (const size_t side : {0, 1}) {
    if (const auto* interval = FindInterval(ast.args[side], other_factors)) {
      // The other side stays whole: a product of numbers has its own type, which can overflow.
      if (other_factors) other_factors->push_back(&ast.args[1 - side]);
      return interval;
    }
  }
  return nullptr;
}
bool IsIntervalOrMultiple(const ExprAst& ast) {
  return ast.kind == ExprKind::Interval || (ast.kind == ExprKind::Binary && ast.text == "*" && FindInterval(ast));
}

// A constant INTERVAL as a value. One with months is only for a value that is `compared` with other lengths.
BoundVal IntervalAsValue(const ExprAst& ast, bool compared = false) {
  const auto type = Type::Duration(TimeUnit::Micro);
  return {LitTicks(MicrosOfInterval(ast, compared), type), type, false, nullptr};
}

// A quoted length of time beside one of the type `beside`, in the unit of that or, if this cannot say all of it, in the first other
// one that can.
BoundVal LengthOfText(const ExprAst& text, const Type& beside, bool compared = false) {
  const auto nanos = NanosOfText(text.text, text.pos, compared);
  for (const auto unit : {beside.unit(), TimeUnit::Second, TimeUnit::Milli, TimeUnit::Micro, TimeUnit::Nano}) {
    const auto tick = 1'000'000'000 / detail::TicksPerSecond(unit);
    const auto ticks = nanos / tick;
    if (ticks * tick == nanos && ticks >= INT64_MIN && ticks <= INT64_MAX)
      return {LitTicks(static_cast<int64_t>(ticks), Type::Duration(unit)), Type::Duration(unit), false, nullptr};
  }
  Fail(text.pos, "no unit from seconds to nanoseconds holds INTERVAL '" + text.text + "' exactly");
}

// The type of a timestamp or a time of day that is quoted beside one of the type `beside`: that one, or with the first finer unit that
// holds all digits of the text.
Type TypeOfTime(const ExprAst& text, const Type& beside) {
  const auto unit = UnitOfText(text.text, beside, text.pos);
  return beside.is_time() ? Type::Time(unit) : Type::Timestamp(unit, beside.timezone());
}

// Before values are compared: quoted ones become lengths of time, timestamps or times of day if all others, and at least one, are. If
// all of them have one unit and it holds the texts, these stay as they are here, and take that type later. Else each text gets the
// coarsest unit that holds it, because a far date has no place in the unit that another constant needs, or the column has.
void ReadQuotedTimes(PlannerState& st, std::span<BoundVal* const> values, Position pos) {
  std::optional<Type> beside;
  std::optional<TimeUnit> coarsest;
  bool quoted = false, apart = false;
  for (const auto* value : values) {
    if (value->is_untyped_null) continue;
    if (IsQuotedStringLiteral(*value)) {
      quoted = true;
      continue;
    }
    const auto& type = value->type;
    if (!type.has_unit() && !type.is_date()) return;
    if (!beside) beside = type;
    else if (type.is_duration() != beside->is_duration() || type.is_time() != beside->is_time()) return;
    else if (!type.is_duration()) beside = CommonSqlType(*beside, type, pos);
    if (type.is_date()) continue;
    apart |= coarsest && *coarsest != type.unit();
    if (!coarsest || detail::TicksPerSecond(type.unit()) < detail::TicksPerSecond(*coarsest)) coarsest = type.unit();
  }
  if (!quoted || !beside || beside->is_date()) return;
  const auto text = [](const BoundVal& value) { return !value.is_untyped_null && IsQuotedStringLiteral(value); };
  if (beside->is_duration()) {
    for (auto* value : values)
      if (text(*value)) *value = LengthOfText(*value->literal_ast, *beside, true);
    return;
  }
  const auto least = beside->is_time() ? Type::Time(*coarsest) : Type::Timestamp(*coarsest, beside->timezone());
  const auto type_of = [&](const ExprAst& literal) {
    const auto type = TypeOfTime(literal, least);
    // '9999-12-31' stands for no end, also beside nanoseconds, which end in 2262.
    if (type.is_time() || type.unit() != TimeUnit::Nano || !OnlyMicrosReach(literal.text, literal.pos, !type.timezone().empty())) return type;
    return Type::Timestamp(TimeUnit::Micro, type.timezone());
  };
  if (!apart && std::ranges::all_of(values, [&](const BoundVal* value) { return !text(*value) || type_of(*value->literal_ast) == least; })) return;
  for (auto* value : values)
    if (text(*value)) *value = CoerceTo(st, std::move(*value), type_of(*value->literal_ast), pos);
}

// A value that is looked for or compared, and nothing else, so that a month of an INTERVAL is one of 30 days.
BoundVal BindCompared(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                      std::vector<WindowBinding>* windows, std::optional<Type> hint = {}) {
  return IsInterval(ast) ? IntervalAsValue(ast, true) : BindExpr(st, ast, cols, group_env, windows, std::move(hint));
}

bool TryExtractConstDate(const PlannerState& st, const std::vector<ColumnRef>& cols,
                         const ExprAst& ast, std::chrono::sys_days& out) {
  if (ast.kind == ExprKind::Date) {
    out = ParseIsoDate(ast.text, ast.pos);
    return true;
  }
  if (IsNiladicCurrentDate(ast) && !ScopeHas(cols, ast)) {
    out = st.StatementDate();
    return true;
  }
  if (ast.kind == ExprKind::Call && ast.args.empty()) {
    const auto fn = detail::FoldAscii(ast.text);
    if (fn == "current_date" || fn == "today") {
      out = st.StatementDate();
      return true;
    }
  }
  if (ast.kind == ExprKind::Cast && !ast.flag && ast.args.size() == 1) {
    const auto tn = detail::FoldAscii(ast.text);
    if ((tn == "date" || tn == "date32") && ast.args[0].kind == ExprKind::String) {
      out = ParseIsoDate(ast.args[0].text, ast.args[0].pos);
      return true;
    }
  }
  if (ast.kind == ExprKind::Binary && (ast.text == "+" || ast.text == "-") && ast.args.size() == 2) {
    std::chrono::sys_days base;
    if (ast.args[1].kind == ExprKind::Interval && TryExtractConstDate(st, cols, ast.args[0], base)) {
      const auto u = TryNormalizeIntervalUnit(ast.args[1].text);
      if (!u || !IsDateOnlyIntervalUnit(*u)) return false;
      int64_t cnt = ParseSqlInt64(ast.args[1].extra, ast.args[1].pos);
      if (ast.text == "-") cnt = NegateIntervalCount(cnt, ast.pos);
      out = AddIntervalToDate(base, cnt, *u, ast.pos);
      return true;
    }
    if (ast.text == "+" && ast.args[0].kind == ExprKind::Interval && TryExtractConstDate(st, cols, ast.args[1], base)) {
      const auto u = TryNormalizeIntervalUnit(ast.args[0].text);
      if (!u || !IsDateOnlyIntervalUnit(*u)) return false;
      const int64_t cnt = ParseSqlInt64(ast.args[0].extra, ast.args[0].pos);
      out = AddIntervalToDate(base, cnt, *u, ast.pos);
      return true;
    }
  }
  return false;
}

struct ConstTimestamp {
  TimestampValue value;      // microseconds, floored
  int64_t extra_nanos = 0;   // below the microsecond, for nanosecond literals
  bool nanos = false;
  std::optional<Type> cast_to;  // CAST(... AS TIMESTAMP(p)): the unit the result takes
};

// A constant timestamp expression (literal, cast string or +/- INTERVAL) folded at plan
// time. Literals with more than six fraction digits keep their nanoseconds in `extra`.
bool TryExtractConstTimestamp(const PlannerState& st, const std::vector<ColumnRef>& cols,
                              const ExprAst& ast, ConstTimestamp& out) {
  const auto literal = [&](std::string_view text, Position pos, bool utc, bool naive) {
    const auto parts = ParseIsoTimestampParts(text, pos);
    const int64_t seconds = naive ? parts.seconds + parts.offset_seconds : parts.seconds;
    out.value = TimestampValue{0, utc || (parts.zoned && !naive)};
    if (__builtin_mul_overflow(seconds, int64_t{1000000}, &out.value.micros) ||
        __builtin_add_overflow(out.value.micros, parts.nanos / 1000, &out.value.micros))
      Fail(pos, "timestamp is out of range: " + std::string(text));
    out.extra_nanos = parts.nanos % 1000;
    out.nanos = parts.digits > 6;
  };
  if (ast.kind == ExprKind::Timestamp) {
    literal(ast.text, ast.pos, ast.flag, ast.flag2);
    return true;
  }
  if (IsNiladicCurrentTimestamp(ast) && !ScopeHas(cols, ast)) {
    out = ConstTimestamp{TimestampValue{st.statement.time_us, true}};
    return true;
  }
  if (IsNiladicLocalTimestamp(ast) && !ScopeHas(cols, ast)) {
    out = ConstTimestamp{TimestampValue{st.statement.time_us, false}};
    return true;
  }
  if (ast.kind == ExprKind::Call && ast.args.empty()) {
    const auto fn = detail::FoldAscii(ast.text);
    const bool local = fn == "current_localtimestamp";
    if (local || IsNow(fn)) {
      out = ConstTimestamp{TimestampValue{st.statement.time_us, !local}};
      return true;
    }
  }
  if (ast.kind == ExprKind::Cast && !ast.flag && (ast.args.size() == 1 || ast.args.size() == 2) && !ast.resolved_type) {
    const auto tn = detail::FoldAscii(ast.text);
    if ((tn == "timestamp" || tn == "timestamptz" || tn == "timestamp with time zone" || tn == "datetime") &&
        ast.args[0].kind == ExprKind::String) {
      const Type target = ParseSqlType(ast);
      const bool zoned = !target.timezone().empty();
      // Use the same conversion as SqlCast: apply UTC offset only for zoned destinations
      // and check range in the destination unit.
      const int64_t ticks = ParseTimestampTicks(ast.args[0].text, target.unit(), ast.args[0].pos, zoned);
      out = {};
      if (target.unit() == TimeUnit::Nano) {
        const int64_t us = ticks / 1000 - (ticks % 1000 < 0);
        int64_t rem = ticks % 1000;
        if (rem < 0) rem += 1000;
        out.value = TimestampValue{us, zoned};
        out.extra_nanos = rem;
        out.nanos = true;
      } else {
        int64_t us = ticks;
        if (target.unit() == TimeUnit::Second && __builtin_mul_overflow(ticks, int64_t{1000000}, &us))
          Fail(ast.args[0].pos, "timestamp is out of range: " + ast.args[0].text);
        if (target.unit() == TimeUnit::Milli && __builtin_mul_overflow(ticks, int64_t{1000}, &us))
          Fail(ast.args[0].pos, "timestamp is out of range: " + ast.args[0].text);
        out.value = TimestampValue{us, zoned};
      }
      if (ast.args.size() == 2) out.cast_to = target;
      return true;
    }
  }
  if (ast.kind == ExprKind::Binary && (ast.text == "+" || ast.text == "-") && ast.args.size() == 2) {
    auto floor_to_cast_unit = [](ConstTimestamp& ts, Position pos) {
      if (!ts.cast_to) return;
      int64_t step = 0;
      if (ts.cast_to->unit() == TimeUnit::Second) step = 1000000LL;
      else if (ts.cast_to->unit() == TimeUnit::Milli) step = 1000LL;
      if (step) {
        const int64_t q = ts.value.micros / step - (ts.value.micros % step < 0);
        if (__builtin_mul_overflow(q, step, &ts.value.micros))
          Fail(pos, "interval arithmetic overflow");
      }
    };
    auto widen_cast_to = [](std::optional<Type>& cast_to, std::string_view unit) {
      if (!cast_to) return;
      if (unit == "millisecond" && cast_to->unit() == TimeUnit::Second)
        cast_to = Type::Timestamp(TimeUnit::Milli, cast_to->timezone());
      else if (unit == "microsecond" &&
               (cast_to->unit() == TimeUnit::Second || cast_to->unit() == TimeUnit::Milli))
        cast_to = Type::Timestamp(TimeUnit::Micro, cast_to->timezone());
    };
    ConstTimestamp base;
    if (ast.args[1].kind == ExprKind::Interval && TryExtractConstTimestamp(st, cols, ast.args[0], base)) {
      const auto u = NormalizeIntervalUnit(ast.args[1].text, ast.args[1].pos, "interval");
      int64_t cnt = ParseSqlInt64(ast.args[1].extra, ast.args[1].pos);
      if (ast.text == "-") cnt = NegateIntervalCount(cnt, ast.pos);
      floor_to_cast_unit(base, ast.pos);
      out = base;
      out.value = AddIntervalToTimestamp(base.value, cnt, u, ast.pos);
      widen_cast_to(out.cast_to, u);
      return true;
    }
    if (ast.text == "+" && ast.args[0].kind == ExprKind::Interval && TryExtractConstTimestamp(st, cols, ast.args[1], base)) {
      const auto u = NormalizeIntervalUnit(ast.args[0].text, ast.args[0].pos, "interval");
      const int64_t cnt = ParseSqlInt64(ast.args[0].extra, ast.args[0].pos);
      floor_to_cast_unit(base, ast.pos);
      out = base;
      out.value = AddIntervalToTimestamp(base.value, cnt, u, ast.pos);
      widen_cast_to(out.cast_to, u);
      return true;
    }
    // Constant DATE +/- sub-day INTERVAL promotes to TIMESTAMP(us).
    std::chrono::sys_days dbase;
    if (ast.args[1].kind == ExprKind::Interval && TryExtractConstDate(st, cols, ast.args[0], dbase)) {
      const auto u = NormalizeIntervalUnit(ast.args[1].text, ast.args[1].pos, "interval");
      if (!IsDateOnlyIntervalUnit(u)) {
        int64_t cnt = ParseSqlInt64(ast.args[1].extra, ast.args[1].pos);
        if (ast.text == "-") cnt = NegateIntervalCount(cnt, ast.pos);
        int64_t base_us = 0;
        if (__builtin_mul_overflow(static_cast<int64_t>(dbase.time_since_epoch().count()), 86400LL * 1000000LL, &base_us))
          Fail(ast.pos, "interval arithmetic overflow");
        out = {};
        out.value = AddIntervalToTimestamp({base_us, false}, cnt, u, ast.pos);
        return true;
      }
    }
    if (ast.text == "+" && ast.args[0].kind == ExprKind::Interval && TryExtractConstDate(st, cols, ast.args[1], dbase)) {
      const auto u = NormalizeIntervalUnit(ast.args[0].text, ast.args[0].pos, "interval");
      if (!IsDateOnlyIntervalUnit(u)) {
        const int64_t cnt = ParseSqlInt64(ast.args[0].extra, ast.args[0].pos);
        int64_t base_us = 0;
        if (__builtin_mul_overflow(static_cast<int64_t>(dbase.time_since_epoch().count()), 86400LL * 1000000LL, &base_us))
          Fail(ast.pos, "interval arithmetic overflow");
        out = {};
        out.value = AddIntervalToTimestamp({base_us, false}, cnt, u, ast.pos);
        return true;
      }
    }
  }
  return false;
}

// The folded constant as a literal: microseconds, or nanoseconds for a nanosecond literal.
BoundVal ConstTimestampValue(const ConstTimestamp& c, Position pos) {
  const Type type = Type::Timestamp(c.nanos ? TimeUnit::Nano : TimeUnit::Micro, c.value.utc ? "UTC" : "");
  Expr value = LitTimestamp(c.value);
  if (c.nanos) {
    // Floored microseconds can sit just below the range that the remainder restores.
    const __int128 ticks = static_cast<__int128>(c.value.micros) * 1000 + c.extra_nanos;
    if (ticks < std::numeric_limits<int64_t>::min() || ticks > std::numeric_limits<int64_t>::max())
      Fail(pos, "timestamp is out of range for timestamp(ns)");
    value = LitTicks(static_cast<int64_t>(ticks), type);
  }
  if (c.cast_to && *c.cast_to != type) return {value.Cast(*c.cast_to), *c.cast_to, false, nullptr};
  return {std::move(value), type, false, nullptr};
}

bool IsIsInSupportedType(Type t) {
  return t.integer_bits() || t.is_text() || t.is_binary() || t.is_date();
}

std::optional<InValue> TryExprToInValue(const BoundVal& bv, Type target) {
  const auto& node = detail::ExprAccess::Get(bv.expr);
  if (node.op == detail::Op::TypedNull) return InValue{std::monostate{}};
  if (node.op != detail::Op::Literal) return std::nullopt;
  if (target.integer_bits()) {
    if (target == Type::UInt64) return InValue{static_cast<uint64_t>(node.value)};
    return InValue{node.value};
  }
  if (target.is_text()) return InValue{node.name};
  if (target.is_binary()) return InValue{BinaryValue{node.name}};
  if (target == Type::Date32) return InValue{DateValue{node.value * 86400000LL}};
  if (target == Type::Date64()) return InValue{DateValue{node.value}};
  return std::nullopt;
}

// Check if an expression is guaranteed NULL when all inner aggregates are NULL and no COUNT is used.
bool IsAbsentGroupGuaranteedNull(const ExprAst& expr) {
  switch (expr.kind) {
    case ExprKind::Call: {
      if (expr.window) return false;
      const auto fn = detail::FoldAscii(expr.text);
      if (IsAggregateName(fn) && !IsCountName(fn)) return true;
      if (IsCountName(fn) || fn == "coalesce" || fn == "ifnull" || fn == "nvl" ||
          fn == "greatest" || fn == "least" || fn == "if" || fn == "iff" || fn == "typeof") return false;
      // Strict scalar functions: NULL if any arg is guaranteed NULL.
      if (fn == "abs" || fn == "floor" || fn == "ceil" || fn == "ceiling" || fn == "round" ||
          fn == "round_even" || fn == "roundbankers" || fn == "trunc" || fn == "sqrt" || fn == "ln" || fn == "log10" || fn == "log2" ||
          fn == "exp" || fn == "sign") {
        return !expr.args.empty() && IsAbsentGroupGuaranteedNull(expr.args[0]);
      }
      if (fn == "power" || fn == "pow" || fn == "mod") {
        return expr.args.size() == 2 &&
               (IsAbsentGroupGuaranteedNull(expr.args[0]) || IsAbsentGroupGuaranteedNull(expr.args[1]));
      }
      if (IsMathName(fn)) return std::ranges::any_of(expr.args, IsAbsentGroupGuaranteedNull);
      if (fn == "log") {
        if (expr.args.size() == 1) return IsAbsentGroupGuaranteedNull(expr.args[0]);
        if (expr.args.size() == 2) {
          return IsAbsentGroupGuaranteedNull(expr.args[0]) || IsAbsentGroupGuaranteedNull(expr.args[1]);
        }
      }
      return false;
    }
    case ExprKind::Unary:
      return !expr.args.empty() && IsAbsentGroupGuaranteedNull(expr.args[0]);
    case ExprKind::Binary:
      if (expr.text == "+" || expr.text == "-" || expr.text == "*" || expr.text == "/" ||
          expr.text == "//" || expr.text == "%" || expr.text == "^" || expr.text == "&" || expr.text == "|" ||
          expr.text == "<<" || expr.text == ">>") {
        return expr.args.size() == 2 &&
               (IsAbsentGroupGuaranteedNull(expr.args[0]) || IsAbsentGroupGuaranteedNull(expr.args[1]));
      }
      return false;
    case ExprKind::Cast:
      return !expr.args.empty() && IsAbsentGroupGuaranteedNull(expr.args[0]);
    default:
      return false;
  }
}

// True if the outer comparison conjunct directly compares with the scalar subquery using a strict operator.
bool IsStrictNullRejectingConjunct(const ExprAst& conjunct, const ExprAst* sq_ptr) {
  if (conjunct.kind == ExprKind::Binary &&
      (conjunct.text == "=" || conjunct.text == "!=" || conjunct.text == "<" ||
       conjunct.text == "<=" || conjunct.text == ">" || conjunct.text == ">=") &&
      conjunct.args.size() == 2) {
    return (&conjunct.args[0] == sq_ptr || &conjunct.args[1] == sq_ptr);
  }
  return false;
}

}  // namespace

bool IsCurrentDateOrTimestamp(const ExprAst& ast) { return IsNiladicCurrentDate(ast) || IsNiladicCurrentTimestamp(ast) || IsNiladicLocalTimestamp(ast); }

bool ScopeHas(const std::vector<ColumnRef>& cols, const ExprAst& ast) {
  const auto fq = detail::FoldAscii(ast.qualifier);
  const auto fn = detail::FoldAscii(ast.text);
  for (const auto& c : cols) {
    if (c.folded_name == fn && (fq.empty() || c.folded_qualifier == fq)) return true;
  }
  for (const auto& c : cols) {
    if (fq.empty() ? c.folded_qualifier == fn : c.folded_name == fq && c.type.id() == TypeId::kStruct) return true;
  }
  return false;
}

// Reports why `ast` names no column of `cols`.
static void FailToResolve(const std::vector<ColumnRef>& cols, const ExprAst& ast) {
  const auto fq = detail::FoldAscii(ast.qualifier), fn = detail::FoldAscii(ast.text);
  if (std::ranges::none_of(cols, [&](const ColumnRef& c) {
        return c.folded_name == fn && (fq.empty() || c.folded_qualifier == fq);
      })) {
    if (fq.empty() && std::ranges::find(cols, fn, &ColumnRef::folded_qualifier) != cols.end())
      Fail(ast.pos, "'" + ast.text + "' is a table here, and a row of a table cannot be used as a value",
           ErrorCode::NotImplemented);
    if (!fq.empty() && std::ranges::find(cols, fq, &ColumnRef::folded_name) != cols.end())
      (void)ResolveColumn(cols, "", ast.qualifier, ast.pos);  // s.f where two columns are called s
  }
  (void)ResolveColumn(cols, ast.qualifier, ast.text, ast.pos);
}

static std::string WrittenName(const ExprAst& ast) { return ast.qualifier.empty() ? ast.text : ast.qualifier + "." + ast.text; }

// Notes for `select` that a subquery reads more of it than the ordinary way of planning gives. It is planned again if that
// is news.
static void PlanAgain(PlannerState& st, PlannerState::FailedReads::Places& places, Position place, const SelectAst* select) {
  if (select && places.insert(place.offset).second) st.reads.plan_again = select;
}

static bool ScopeHasColumn(const std::vector<ColumnRef>& columns, const ExprAst& ast) {
  return ast.physical.empty() ? ScopeHas(columns, ast) : std::ranges::find(columns, ast.physical, &ColumnRef::physical) != columns.end();
}

bool NamesField(const std::vector<ColumnRef>& cols, const ExprAst& ast) {
  return ast.kind == ExprKind::Column && ast.physical.empty() && !ast.qualifier.empty() &&
         !ResolveColumn(cols, ast.qualifier, ast.text, ast.pos, true);
}

// Fails for a name that the grouped query around a subquery has, but not its groups.
[[noreturn]] static void RefuseUngroupedOuterRead(PlannerState& st, const PlannedSelect& around, const ExprAst& ast) {
  SelectAst sel = around.sel;
  sel.items = ExpandSelectStars(sel.items, around.from);
  ResolveItemAliases(sel.items, around.from);
  const auto name = detail::FoldAscii(ast.text);
  for (const auto& key : ResolveGroupKeys(sel, around.from)) {
    bool reads = false;
    if (key.kind != ExprKind::Column || NamesField(around.from, key)) ForEachColumn(key, [&](const ExprAst& c) { reads = reads || detail::FoldAscii(c.text) == name; });
    if (!reads) continue;
    PlanAgain(st, st.reads.aggregates, around.sel.pos, &around.sel);
    Fail(ast.pos, "a subquery cannot read '" + WrittenName(ast) + "' as a part of a computed group key of the query around it; "
                  "compute the key in a subquery in FROM and group by its column", ErrorCode::NotImplemented);
  }
  Fail(ast.pos, "column '" + WrittenName(ast) + "' must appear in the GROUP BY clause or be used in an aggregate function");
}

void FailGrouping(const ExprAst& call) {
  Fail(call.pos, "GROUPING() can only be used in SELECT, HAVING, or ORDER BY with a GROUP BY clause");
}

// `column` is one that the aggregate reads.
[[noreturn]] static void FailOuterAggregate(PlannerState& st, const ExprAst& call, const ExprAst& column) {
  // The nearest query that has it. The derived tables in a subquery have scopes of their own, without a SELECT.
  bool found = false;
  for (const auto& scope : std::views::reverse(st.outer_scopes)) {
    found = found || ScopeHasColumn(*scope.columns, column) || (scope.select && ScopeHas(scope.select->from, column));
    if (!found || !scope.select) continue;
    PlanAgain(st, st.reads.aggregates, scope.select->sel.pos, &scope.select->sel);
    break;
  }
  if (IsGroupingCall(call)) FailGrouping(call);
  Fail(call.pos, "an aggregate that reads only columns of the outer query, such as '" + column.text +
                     "' here, belongs to the outer query, which is not supported", ErrorCode::NotImplemented);
}

// Whether a query around this one has a column, or had it before its grouping. Such a one has no physical name.
static bool AroundHas(const PlannerState& st, const ExprAst& column) {
  return std::ranges::any_of(st.outer_scopes, [&](const auto& scope) {
    return ScopeHasColumn(*scope.columns, column) || (scope.select && column.physical.empty() && ScopeHas(scope.select->from, column));
  });
}

void RefuseOuterAggregate(PlannerState& st, const ExprAst& call, const std::vector<ColumnRef>& own) {
  bool other = false;
  const ExprAst* outer = nullptr;
  ForEachColumn(call, [&](const ExprAst& c) {
    if (ScopeHasColumn(own, c)) other = true;
    else if (!AroundHas(st, c)) other = other || !IsCurrentDateOrTimestamp(c);
    else if (!outer || c.physical.empty()) outer = &c;  // a group key can be a column of the queries in between by now
  });
  if (outer && !other) FailOuterAggregate(st, call, *outer);
}

void RefuseOuterAggregates(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& own) {
  detail::CheckStack(ast.nesting);
  if (IsAggregateCall(ast) || IsGroupingCall(ast)) {
    bool other = false;
    const ExprAst* outer = nullptr;
    ForEachColumn(ast, [&](const ExprAst& c) {
      if (ScopeHasColumn(own, c)) other = true;  // current_date without parentheses is neither
      else if (c.physical.empty() ? AroundHas(st, c) : !outer) outer = &c;
    });
    if (outer && !other && !outer->physical.empty()) FailOuterAggregate(st, ast, *outer);
    RefuseOuterAggregate(st, ast, own);  // a column that is gone after the grouping has only its name
  }
  ForEachPart(ast, [&](const ExprAst& part) { RefuseOuterAggregates(st, part, own); });
}

// Whether a subquery is in a key of GROUP BY ALL, which is any item without an aggregate. Then the groups have all that it reads.
static bool InKeyOfAll(const SelectAst& sel, Position subquery) {
  const auto has = [&](const auto& self, const ExprAst& part) -> bool {
    detail::CheckStack(part.nesting);
    bool found = part.subquery && part.subquery->pos.offset == subquery.offset;
    if (!found) ForEachPart(part, [&](const ExprAst& inner) { found = found || self(self, inner); });
    return found;
  };
  return sel.group_by_all && std::ranges::any_of(sel.items, [&](const auto& item) { return has(has, item.expr) && !ContainsAggregate(item.expr); });
}

void RefuseOuterRead(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& own) {
  if (ast.kind != ExprKind::Column || ScopeHasColumn(own, ast)) return;
  for (size_t i = st.outer_scopes.size(); i-- > 0;) {
    const auto& columns = st.outer_scopes[i].columns;
    const auto& reader = st.outer_scopes[i].reader;
    const auto* select = st.outer_scopes[i].select;
    const bool nearest = i + 1 == st.outer_scopes.size();
    if (!ScopeHasColumn(*columns, ast)) {
      const bool grouped = select && ast.physical.empty() && ScopeHas(select->from, ast);
      const bool key = grouped && (!reader.empty() || !nearest || st.outer_scopes[i].only_from) && InKeyOfAll(select->sel, st.outer_scopes[i].subquery);
      if (grouped && !key) RefuseUngroupedOuterRead(st, *select, ast);
      if (!key) continue;
    }
    // The clauses of the subquery itself are bound already, so this is another mistake.
    if (reader.empty() && nearest && !st.outer_scopes[i].only_from) return;
    st.reads.outer = true;
    PlanAgain(st, st.reads.further_in, st.outer_scopes[i].subquery, st.outer_scopes[i].part_of);
    Fail(ast.pos, "a subquery cannot read '" + WrittenName(ast) +
                      "' " + (!reader.empty() ? std::string(reader) : nearest ? "in FROM" : "from more than one query further out"),
         ErrorCode::NotImplemented);
  }
}

void FailUngrouped(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols) {
  RefuseOuterRead(st, ast, cols);
  if (ast.physical.empty() && !ResolveColumn(cols, ast.qualifier, ast.text, ast.pos, true)) {
    const auto* parent = ast.qualifier.empty() ? nullptr : ResolveColumn(cols, "", ast.qualifier, ast.pos, true);
    if (!parent || parent->type.id() != TypeId::kStruct) FailToResolve(cols, ast);
  }
  Fail(ast.pos, "column '" + WrittenName(ast) +
                    "' must appear in the GROUP BY clause or be used in an aggregate function");
}

namespace {

// Binds the outer references of a correlated subquery expression to physical outer
// columns. SQL scoping: a name with any match in the inner scope is inner (bound later
// by name there); otherwise it must resolve unambiguously in the outer scope. An outer
// struct field access (col.field) becomes struct_field on the physical column. Nested
// subqueries keep their own scopes and are not entered.
void BindOuterRefsToPhysical(ExprAst& ast, const std::vector<ColumnRef>& inner_cols,
                             const std::vector<ColumnRef>& outer_cols) {
  detail::CheckStack(ast.nesting);
  if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists ||
      ast.kind == ExprKind::InSubquery || ast.kind == ExprKind::QuantifiedSubquery) {
    for (auto& a : ast.args) BindOuterRefsToPhysical(a, inner_cols, outer_cols);
    return;
  }
  if (ast.kind == ExprKind::Column && ast.physical.empty()) {
    if (ScopeHas(inner_cols, ast) || !ScopeHas(outer_cols, ast)) return;
    if (const auto* oc = ResolveColumn(outer_cols, ast.qualifier, ast.text, ast.pos, true)) {
      ast.physical = oc->physical;
      return;
    }
    if (!ast.qualifier.empty()) {
      if (const auto* sc = ResolveColumn(outer_cols, "", ast.qualifier, ast.pos, true);
          sc && sc->type.id() == TypeId::kStruct) {
        ast = FieldOf(*sc, ast.text, ast.pos);
        return;
      }
    }
    FailToResolve(outer_cols, ast);  // ambiguous in the outer scope
    return;
  }
  for (auto& a : ast.args) BindOuterRefsToPhysical(a, inner_cols, outer_cols);
  // A copy of an expression shares these with the original, which must stay as it was written.
  if (ast.filter) {
    ast.filter = std::make_shared<ExprAst>(*ast.filter);
    BindOuterRefsToPhysical(*ast.filter, inner_cols, outer_cols);
  }
  if (ast.window) {
    ast.window = std::make_shared<WindowAst>(*ast.window);
    for (auto& e : ast.window->partition_by) BindOuterRefsToPhysical(e, inner_cols, outer_cols);
    for (auto& o : ast.window->order_by) BindOuterRefsToPhysical(o.expr, inner_cols, outer_cols);
  }
}

// The inner scope plus the outer columns, which are reachable only by physical name:
// outer references were bound physically up front, so an inner name (including a
// qualified struct field such as t.v) can never resolve to an outer column here.
std::vector<ColumnRef> CombinedScope(const std::vector<ColumnRef>& inner, const std::vector<ColumnRef>& outer) {
  std::vector<ColumnRef> combined = inner;
  for (auto c : outer) {
    c.folded_name.clear();
    c.folded_qualifier.clear();
    c.hidden = true;
    combined.push_back(std::move(c));
  }
  return combined;
}

// Validates the clauses of a correlated subquery that its rewrite does not evaluate
// (EXISTS select lists; ORDER BY everywhere): every name must bind, an ordinal must
// name a select item, and in a global aggregate every column must be aggregated.
// Subquery items are checked where such clauses are evaluated, and ORDER BY items
// that use select aliases are left to alias resolution.
void ValidateUnevaluatedClauses(PlannerState& st, const QueryAst& sub, const SelectAst& sel,
                                const std::vector<ColumnRef>& inner_cols, const std::vector<ColumnRef>& outer_cols,
                                bool aggregate, bool check_items) {
  const auto scope = CombinedScope(inner_cols, outer_cols);
  GroupEnv genv;
  genv.active = aggregate;
  genv.collect_aggs = aggregate;
  GroupEnv* env = aggregate ? &genv : nullptr;
  auto bind_checked = [&](const ExprAst& expr) {
    std::vector<WindowBinding> dummy_wins;
    (void)BindExpr(st, expr, scope, env, &dummy_wins);
    for (const auto& wb : dummy_wins) {
      for (const auto& p : wb.spec->partition_by) (void)BindExpr(st, p, scope, env);
      for (const auto& ord : wb.spec->order_by) (void)BindExpr(st, ord.expr, scope, env);
    }
  };
  auto check_no_unresolved_window = [](auto& self, const ExprAst& a) -> void {
    if (a.kind == ExprKind::ScalarSubquery || a.kind == ExprKind::Exists) return;
    if (a.kind == ExprKind::InSubquery) {
      if (!a.args.empty()) self(self, a.args[0]);
      return;
    }
    if (a.window && !a.window->ref_name.empty()) {
      Fail(a.window->pos, "window '" + a.window->ref_name + "' does not exist");
    }
    for (const auto& arg : a.args) self(self, arg);
    if (a.filter) self(self, *a.filter);
    if (a.window) {
      for (const auto& p : a.window->partition_by) self(self, p);
      for (const auto& ord : a.window->order_by) self(self, ord.expr);
    }
  };
  std::unordered_set<std::string> aliases, fields;
  bool star = false;
  auto items = check_items ? ExpandSelectStars(sel.items, inner_cols) : sel.items;
  // ORDER BY may use the names the query gives, not those a star brings along.
  for (const auto& it : sel.items) {
    if (!it.alias.empty()) aliases.insert(detail::FoldAscii(it.alias));
  }
  for (auto& it : items) {
    // A star names its columns physically, which binding takes as already checked for a group.
    const bool field = it.expr.kind == ExprKind::Call && it.expr.text == "struct_field" && it.expr.args.size() == 2;
    auto& column = field ? it.expr.args[0] : it.expr;
    // ORDER BY may name a field on its own. No input column has this name.
    if (field && it.alias.empty()) fields.insert(detail::FoldAscii(it.expr.args[1].text));
    if (aggregate && column.kind == ExprKind::Column &&
        std::ranges::find(inner_cols, column.physical, &ColumnRef::physical) != inner_cols.end())
      column.physical.clear();
    star = star || it.expr.kind == ExprKind::Star;
    if (check_items) {
      check_no_unresolved_window(check_no_unresolved_window, it.expr);
      RefuseHostCalls(st, it.expr, "a correlated subquery");
    }
    if (!check_items || it.expr.kind == ExprKind::Star || ContainsSubquery(it.expr)) continue;
    bind_checked(it.expr);
  }
  auto uses_alias = [&](auto& self, const ExprAst& a) -> bool {
    if (a.kind == ExprKind::Column && a.qualifier.empty() && a.physical.empty() &&
        aliases.count(detail::FoldAscii(a.text)))
      return true;
    for (const auto& arg : a.args) if (self(self, arg)) return true;
    if (a.window) {
      for (const auto& p : a.window->partition_by) if (self(self, p)) return true;
      for (const auto& ord : a.window->order_by) if (self(self, ord.expr)) return true;
    }
    return false;
  };
  for (const auto& o : sub.order_by) {
    if (o.expr.kind == ExprKind::Star) continue;  // ORDER BY ALL
    if (o.expr.kind == ExprKind::Number && !o.expr.flag) {
      const int64_t position = ParseSqlInt64(o.expr.text, o.expr.pos);
      if (!star && (position < 1 || static_cast<size_t>(position) > items.size())) {
        Fail(o.expr.pos, "ORDER BY position " + std::to_string(position) + " is out of range");
      }
      continue;
    }
    check_no_unresolved_window(check_no_unresolved_window, o.expr);
    RefuseHostCalls(st, o.expr, "a correlated subquery");
    if (uses_alias(uses_alias, o.expr) || ContainsSubquery(o.expr)) continue;
    if (o.expr.kind == ExprKind::Column && o.expr.qualifier.empty() && fields.count(detail::FoldAscii(o.expr.text))) continue;
    ExprAst item = o.expr;
    BindOuterRefsToPhysical(item, inner_cols, outer_cols);
    bind_checked(item);
  }
}

// Whether an ORDER BY or DISTINCT ON item is a name on its own that the SELECT list defines.
bool NamesOutput(const ExprAst& ast, const SelectAst& sel) {
  return ast.kind == ExprKind::Column && ast.qualifier.empty() && ast.physical.empty() &&
         std::ranges::any_of(sel.items, [&](const auto& it) {
           return !it.alias.empty() && detail::FoldAscii(it.alias) == detail::FoldAscii(ast.text);
         });
}

// A correlated subquery's clauses with every outer reference bound once, up front.
SelectAst AnnotateSelect(const SelectAst& sel, const std::vector<ColumnRef>& inner_cols,
                         const std::vector<ColumnRef>& outer_cols) {
  SelectAst out = ResolveSubqueryAliases(sel, inner_cols);
  for (auto& d : out.distinct_on) {
    if (!NamesOutput(d, out)) BindOuterRefsToPhysical(d, inner_cols, outer_cols);
  }
  for (auto& it : out.items) BindOuterRefsToPhysical(it.expr, inner_cols, outer_cols);
  if (out.where) BindOuterRefsToPhysical(*out.where, inner_cols, outer_cols);
  for (auto& g : out.group_by) BindOuterRefsToPhysical(g, inner_cols, outer_cols);
  for (auto& gs : out.grouping_sets) {
    for (auto& g : gs) BindOuterRefsToPhysical(g, inner_cols, outer_cols);
  }
  if (out.having) BindOuterRefsToPhysical(*out.having, inner_cols, outer_cols);
  for (auto& nw : out.windows) {
    for (auto& p : nw.spec.partition_by) BindOuterRefsToPhysical(p, inner_cols, outer_cols);
    for (auto& o : nw.spec.order_by) BindOuterRefsToPhysical(o.expr, inner_cols, outer_cols);
  }
  if (out.qualify) BindOuterRefsToPhysical(*out.qualify, inner_cols, outer_cols);
  return out;
}

bool ReferencesAny(const ExprAst& ast, const std::vector<ColumnRef>& target_cols,
                   const std::vector<ColumnRef>& shadowed_cols) {
  if (ast.kind == ExprKind::Column) {
    if (!ast.physical.empty()) {
      for (const auto& c : target_cols) if (c.physical == ast.physical) return true;
      return false;
    }
    if (!shadowed_cols.empty() && ScopeHas(shadowed_cols, ast)) return false;
    return ScopeHas(target_cols, ast);
  }
  for (const auto& a : ast.args) {
    if (ReferencesAny(a, target_cols, shadowed_cols)) return true;
  }
  if (ast.filter && ReferencesAny(*ast.filter, target_cols, shadowed_cols)) return true;
  if (ast.window) {
    for (const auto& p : ast.window->partition_by) {
      if (ReferencesAny(p, target_cols, shadowed_cols)) return true;
    }
    for (const auto& o : ast.window->order_by) {
      if (ReferencesAny(o.expr, target_cols, shadowed_cols)) return true;
    }
  }
  return false;
}

}  // namespace

void SettleOnNames(PlannerState& st, ExprAst& condition, const std::vector<Relation>& leaves,
                   const std::vector<size_t>& starts) {
  // The columns that `name` could mean in the scope at `level` of `starts`, or none if it means nothing
  // there.
  const auto named = [&](const ExprAst& name, size_t level) {
    const auto fq = detail::FoldAscii(name.qualifier), fn = detail::FoldAscii(name.text);
    const size_t end = level + 1 < starts.size() ? starts[level + 1] : leaves.size();
    std::vector<ColumnRef> columns, parents;  // for s.f: f of the table s, or else each column s; for n: the table n
    for (size_t i = starts[level]; i < end; ++i) {
      for (const auto& c : leaves[i].columns) {
        if (c.folded_name == fn && (fq.empty() || c.folded_qualifier == fq)) columns.push_back(c);
        else if (fq.empty() ? c.folded_qualifier == fn : c.folded_name == fq) parents.push_back(c);
      }
    }
    if (!columns.empty() || parents.empty()) return columns;
    if (fq.empty()) FailToResolve(parents, name);
    (void)ResolveColumn(parents, "", name.qualifier, name.pos);  // fails for two, even if only one has fields
    if (!ScopeHas(parents, name)) parents.clear();
    return parents;
  };
  const auto settle_name = [&](ExprAst& e) {
    for (size_t level = starts.size(); level-- > 0;) {
      const auto columns = named(e, level);
      if (!columns.empty()) return BindOuterRefsToPhysical(e, {}, columns);
      // Without parentheses these look like a column, and a later step could take them for one.
      if (IsCurrentDateOrTimestamp(e)) {
        e.text = IsNiladicCurrentDate(e) ? "current_date" : IsNiladicCurrentTimestamp(e) ? "now" : "current_localtimestamp";
        e.kind = ExprKind::Call;
        return;
      }
    }
    RefuseOuterRead(st, e, {});
    (void)ResolveColumn({}, e.qualifier, e.text, e.pos);  // fails
  };
  const auto settle = [&](auto& self, ExprAst& e) -> void {
    detail::CheckStack(e.nesting);
    if (e.kind == ExprKind::Column && e.physical.empty()) return settle_name(e);
    for (auto& a : e.args) self(self, a);
    if (!e.subquery) return;
    auto scope = std::make_shared<OnScope>();
    scope->parsed = e.subquery;
    for (size_t i = 0; i < leaves.size(); ++i) {
      auto& columns = i < starts.back() ? scope->before : scope->join;
      columns.insert(columns.end(), leaves[i].columns.begin(), leaves[i].columns.end());
    }
    auto subquery = std::make_shared<QueryAst>(*e.subquery);
    subquery->on_scope = std::move(scope);
    e.subquery = std::move(subquery);
  };
  settle(settle, condition);
}

void SettleOnNames(ExprAst& condition, const std::vector<ColumnRef>& columns) {
  BindOuterRefsToPhysical(condition, {}, columns);
}

bool IsAggregateCall(const ExprAst& ast) {
  return ast.kind == ExprKind::Call && !ast.window && (ast.host_aggregate || IsAggregateName(detail::FoldAscii(ast.text)));
}

bool IsGroupingCall(const ExprAst& ast) {
  return ast.kind == ExprKind::Call && !ast.window && detail::FoldAscii(ast.text) == "grouping";
}

bool ContainsAggregate(const ExprAst& ast) {
  if (IsAggregateCall(ast)) return true;
  if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) {
    return false;
  }
  for (const auto& a : ast.args) if (ContainsAggregate(a)) return true;
  if (ast.window) {
    if (ast.filter && ContainsAggregate(*ast.filter)) return true;
    for (const auto& p : ast.window->partition_by) if (ContainsAggregate(p)) return true;
    for (const auto& o : ast.window->order_by) if (ContainsAggregate(o.expr)) return true;
  }
  return false;
}

bool ContainsUnnest(const ExprAst& ast) {
  detail::CheckStack(ast.nesting);
  if (ast.kind == ExprKind::Call && (ast.text == "unnest" || ast.text == "unlist")) return true;
  return std::ranges::any_of(ast.args, [](const ExprAst& arg) { return ContainsUnnest(arg); });
}

bool ContainsUnnest(const SelectAst& sel, const std::vector<OrderAst>& order_by) {
  return std::ranges::any_of(sel.items, [](const auto& item) { return ContainsUnnest(item.expr); }) ||
         std::ranges::any_of(order_by, [](const auto& key) { return ContainsUnnest(key.expr); });
}

bool ContainsWindow(const ExprAst& ast) {
  if (ast.kind == ExprKind::Call && ast.window != nullptr) return true;
  if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) {
    return false;
  }
  for (const auto& a : ast.args) if (ContainsWindow(a)) return true;
  return false;
}

bool ContainsSubquery(const ExprAst& ast) {
  if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists ||
      ast.kind == ExprKind::InSubquery || ast.kind == ExprKind::QuantifiedSubquery) {
    return true;
  }
  for (const auto& a : ast.args) if (ContainsSubquery(a)) return true;
  if (ast.filter && ContainsSubquery(*ast.filter)) return true;
  if (ast.window) {
    for (const auto& p : ast.window->partition_by) if (ContainsSubquery(p)) return true;
    for (const auto& o : ast.window->order_by) if (ContainsSubquery(o.expr)) return true;
  }
  return false;
}

namespace {
bool IsFieldAccess(const ExprAst& ast) {
  return (ast.kind == ExprKind::Subscript ||
          (ast.kind == ExprKind::Call && (ast.text == "struct_field" || ast.text == "struct_extract"))) &&
         ast.args.size() == 2 && ast.args[1].kind == ExprKind::String;
}

}  // namespace

std::vector<std::string> ColumnPath(const ExprAst& ast, const std::vector<ColumnRef>& cols) {
  std::vector<const std::string*> names;  // the last field first
  const ExprAst* at = &ast;
  for (; IsFieldAccess(*at); at = &at->args[0]) names.push_back(&at->args[1].text);
  if (at->kind != ExprKind::Column) return {};
  const ColumnRef* column = nullptr;
  if (!at->physical.empty()) {
    const auto found = std::ranges::find(cols, at->physical, &ColumnRef::physical);
    if (found != cols.end()) column = &*found;
  } else if (column = ResolveColumn(cols, at->qualifier, at->text, at->pos, true); !column && !at->qualifier.empty()) {
    column = ResolveColumn(cols, "", at->qualifier, at->pos, true);
    if (column && column->type.id() != TypeId::kStruct) return {};
    names.push_back(&at->text);
  }
  if (!column && at->physical.empty()) return {};
  std::vector<std::string> path{column ? column->physical : at->physical};
  std::optional<Type> type;
  if (column) type = column->type;
  for (const auto* name : std::views::reverse(names)) {
    // The names of fields have no case, but the keys of a map do.
    const bool fields = type && type->id() == TypeId::kStruct;
    path.push_back(fields ? detail::FoldAscii(*name) : *name);
    std::optional<Type> next;
    if (fields) {
      for (const auto& f : type->fields())
        if (!next && detail::FoldAscii(f.name) == path.back()) next = f.type;
    } else if (type && type->id() == TypeId::kMap) {
      next = type->item_field().type;
    }
    type = std::move(next);
  }
  return path;
}

bool SameWindowKeys(const WindowAst& a, const WindowAst& b, const std::vector<ColumnRef>* cols) {
  return std::ranges::equal(a.partition_by, b.partition_by, [&](const auto& x, const auto& y) {
    return AstStructurallyEqual(x, y, cols);
  }) && std::ranges::equal(a.order_by, b.order_by, [&](const auto& x, const auto& y) {
    return x.descending == y.descending && x.nulls_first == y.nulls_first && AstStructurallyEqual(x.expr, y.expr, cols);
  });
}

bool SameWindowFrame(const WindowAst& a, const WindowAst& b, const std::vector<ColumnRef>* cols) {
  if (!a.frame || !b.frame) return !a.frame && !b.frame;
  const auto same_bound = [&](const FrameBoundAst& x, const FrameBoundAst& y) {
    return x.kind == y.kind && x.offset.has_value() == y.offset.has_value() &&
           (!x.offset || AstStructurallyEqual(*x.offset, *y.offset, cols));
  };
  return a.frame->unit == b.frame->unit && a.frame->exclude == b.frame->exclude &&
         same_bound(a.frame->start, b.frame->start) && same_bound(a.frame->end, b.frame->end);
}

namespace {
// The text of an expression as it counts in a comparison. The text of a string has a case, also after DATE.
std::string ComparedText(const ExprAst& a) {
  return a.kind == ExprKind::String || a.kind == ExprKind::Date || a.kind == ExprKind::Timestamp ? a.text : detail::FoldAscii(a.text);
}
}  // namespace

bool AstStructurallyEqual(const ExprAst& a, const ExprAst& b, const std::vector<ColumnRef>* cols) {
  // Two names that end in another word are two columns, or fields, whatever their qualifiers are, and so are two physical names. A query that groups
  // by the columns of a wide table compares each with each, and to look all of them up takes long.
  if (a.kind == ExprKind::Column && b.kind == ExprKind::Column && a.physical.empty() == b.physical.empty()) {
    if (!a.physical.empty() ? a.physical != b.physical : a.text.size() != b.text.size() || detail::FoldAscii(a.text) != detail::FoldAscii(b.text)) return false;
  }
  if (cols && (a.kind == ExprKind::Column || IsFieldAccess(a)) && (b.kind == ExprKind::Column || IsFieldAccess(b))) {
    if (const auto path = ColumnPath(a, *cols); !path.empty() && path == ColumnPath(b, *cols)) return true;
  }
  // A field of any other value, as in l[1].a and l[1]['a']. Its type is not known here, so names that differ
  // in case are different: a struct would take them for the same, a map not.
  if (IsFieldAccess(a) && IsFieldAccess(b))
    return a.args[1].text == b.args[1].text && AstStructurallyEqual(a.args[0], b.args[0], cols);
  // The type decides, and not how it is written: INT is INTEGER, but STRUCT(a INT) is not STRUCT(A INT).
  if (a.kind == ExprKind::Cast && b.kind == ExprKind::Cast)
    return a.flag == b.flag && AstStructurallyEqual(a.args[0], b.args[0], cols) && ParseSqlType(a) == ParseSqlType(b);
  // Quotes do not matter for a name, except that "current_date" is always a column.
  const bool same_flag = a.kind == ExprKind::Column ? IsCurrentDateOrTimestamp(a) == IsCurrentDateOrTimestamp(b) : a.flag == b.flag;
  if (a.kind != b.kind || !same_flag || a.flag2 != b.flag2 || a.param_index != b.param_index ||
      a.args.size() != b.args.size() || a.physical != b.physical || a.extra != b.extra ||
      a.order_flags != b.order_flags || a.arg_names != b.arg_names) {
    return false;
  }
  if (ComparedText(a) != ComparedText(b) || detail::FoldAscii(a.qualifier) != detail::FoldAscii(b.qualifier)) return false;
  if (static_cast<bool>(a.filter) != static_cast<bool>(b.filter)) return false;
  if (a.filter && !AstStructurallyEqual(*a.filter, *b.filter, cols)) return false;
  // Subqueries are not compared structurally; only the same node is equal.
  if (a.subquery != b.subquery) return false;
  if (static_cast<bool>(a.window) != static_cast<bool>(b.window)) return false;
  if (a.window) {
    if (detail::FoldAscii(a.window->ref_name) != detail::FoldAscii(b.window->ref_name)) return false;
    if (!SameWindowKeys(*a.window, *b.window, cols) || !SameWindowFrame(*a.window, *b.window, cols)) return false;
  }
  // In x + 1 and x + 2, the last parts tell them apart.
  for (size_t i = a.args.size(); i-- > 0;) {
    if (!AstStructurallyEqual(a.args[i], b.args[i], cols)) return false;
  }
  return true;
}

namespace {
void WriteSignature(std::ostream& out, const ExprAst& a) {
  detail::CheckStack(a.nesting);
  // l[1].a is the same as l[1]['a'].
  if (IsFieldAccess(a)) return WriteSignature(out << "." << a.args[1].text << ":", a.args[0]);
  const bool cast = a.kind == ExprKind::Cast;
  out << static_cast<int>(a.kind) << ":" << detail::FoldAscii(a.qualifier) << ":"
      << (cast ? ParseSqlType(a).ToString() : ComparedText(a)) << ":" << a.physical << ":"
      << (a.kind == ExprKind::Column ? IsCurrentDateOrTimestamp(a) : a.flag) << ":" << a.flag2 << ":" << a.param_index << ":"
      << a.extra << ":" << a.order_flags << "(";
  for (const auto& name : a.arg_names) out << name << ",";
  for (size_t i = 0; i < (cast ? 1 : a.args.size()); ++i) WriteSignature(out, a.args[i]);
  if (a.filter) WriteSignature(out << "|F:", *a.filter);
  if (a.subquery) out << "|Q:" << a.subquery.get();
  if (a.window) {
    out << "|W:" << detail::FoldAscii(a.window->ref_name) << ":";
    for (const auto& p : a.window->partition_by) WriteSignature(out, p);
    out << ";";
    for (const auto& o : a.window->order_by) {
      WriteSignature(out, o.expr);
      out << o.descending << o.nulls_first;
    }
    if (const auto& frame = a.window->frame) {
      out << ";" << int(frame->unit) << int(frame->exclude);
      for (const auto* bound : {&frame->start, &frame->end}) {
        out << int(bound->kind);
        if (bound->offset) WriteSignature(out, *bound->offset);
      }
    }
  }
  out << ")";
}
}  // namespace

std::string AstSignature(const ExprAst& a) {
  std::ostringstream out;
  WriteSignature(out, a);
  return std::move(out).str().substr(0, signature_length.load(std::memory_order_relaxed));
}

void SplitConjuncts(const ExprAst& ast, std::vector<const ExprAst*>& out) {
  if (ast.kind == ExprKind::Binary && ast.text == "and" && ast.args.size() == 2) {
    SplitConjuncts(ast.args[0], out);
    SplitConjuncts(ast.args[1], out);
    return;
  }
  out.push_back(&ast);
}

bool ReferencesOuter(const ExprAst& ast, const std::vector<ColumnRef>& inner_cols,
                     const std::vector<ColumnRef>& outer_cols) {
  return ReferencesAny(ast, outer_cols, inner_cols);
}

bool ReferencesInner(const ExprAst& ast, const std::vector<ColumnRef>& inner_cols) {
  return ReferencesAny(ast, inner_cols, {});
}

// Whether an aggregate in `ast` reads a column of the outer query.
bool AggregateReadsOuter(const ExprAst& ast, const std::vector<ColumnRef>& inner_cols,
                         const std::vector<ColumnRef>& outer_cols) {
  if (ast.kind == ExprKind::ScalarSubquery || ast.kind == ExprKind::Exists) {
    return false;
  }
  if (IsAggregateCall(ast)) {
    return ReferencesOuter(ast, inner_cols, outer_cols);
  }
  if (std::ranges::any_of(ast.args, [&](const ExprAst& arg) {
        return AggregateReadsOuter(arg, inner_cols, outer_cols);
      })) {
    return true;
  }
  if (ast.window) {
    if (ast.filter && AggregateReadsOuter(*ast.filter, inner_cols, outer_cols)) return true;
    for (const auto& p : ast.window->partition_by) {
      if (AggregateReadsOuter(p, inner_cols, outer_cols)) return true;
    }
    for (const auto& o : ast.window->order_by) {
      if (AggregateReadsOuter(o.expr, inner_cols, outer_cols)) return true;
    }
  }
  return false;
}

Schema ColumnsFor(const std::vector<ColumnRef>& cols, const Expr& expr) {
  constexpr size_t kFew = 16;
  bool all = cols.size() <= kFew;
  std::vector<std::string_view> names;
  const auto read = [&](const auto& self, const detail::ExprNode& node) -> void {
    detail::CheckStack();
    detail::ChargePlanWork();
    if (node.op == detail::Op::Column) names.push_back(node.name), all |= node.value != 0;  // by its place and not by its name
    for (const auto* child : {node.left.get(), node.right.get(), node.otherwise.get()})
      if (child) self(self, *child);
    for (const auto& field : node.fields) self(self, *field.second);
  };
  if (!all) read(read, detail::ExprAccess::Get(expr));
  std::ranges::sort(names);
  Schema schema;
  if (all) schema.fields.reserve(cols.size());
  for (const auto& c : cols)
    if (all || std::ranges::binary_search(names, std::string_view(c.physical))) schema.fields.push_back({c.physical, c.type, c.nullable, {}});
  return schema;
}

Type InferExprType(const std::vector<ColumnRef>& cols, const Expr& expr) {
  auto plan = detail::BindSelect(detail::BindInput(ColumnsFor(cols, expr)), {expr});
  return plan.schema.fields.front().type;
}

namespace {
// Pure scalar expressions built only from constants, which the planner can
// evaluate once during binding so scans and SIMD range filters see literals.
// `seen` counts the nodes. Those of the longest chain that the parser allows, 1,000 terms, are not charged: each term of
// `a + 1 + 2 + ...` looks through all terms before it again, which allocates nothing.
// `own` is the lowest number of a function over a list inside of the whole expression: its elements belong to it.
bool IsFoldableScalar(const detail::ExprNode& n, size_t& seen, int64_t own = INT64_MAX) {
  detail::CheckStack();
  if (++seen > 4096) detail::ChargePlanWork();
  using Op = detail::Op;
  switch (n.op) {
    case Op::Literal:
    case Op::TypedNull:
      return true;
    case Op::CastPart:
      return n.value / 2 >= own;
    case Op::ListPack:
    case Op::ListConcat:
    case Op::ListApply:
    case Op::ListReduce:
    case Op::ListLength:
    case Op::ListElement:
    case Op::ListContains:
    case Op::ListPosition:
    case Op::ListAny:
    case Op::ListOrder:
    case Op::ListFlatten:
    case Op::ListMeet:
    case Op::ListVector:
    case Op::ListZip:
    case Op::StructPack:
    case Op::Add:
    case Op::Subtract:
    case Op::Multiply:
    case Op::Divide:
    case Op::Modulo:
    case Op::IntDivide:
    case Op::Negate:
    case Op::Cast:
    case Op::Equal:
    case Op::NotEqual:
    case Op::Less:
    case Op::LessEqual:
    case Op::And:
    case Op::Or:
    case Op::Not:
    case Op::IsNull:
    case Op::IsNotNull:
    case Op::IsDistinctFrom:
    case Op::IfElse:
    case Op::NullIf:
    case Op::Between:
    case Op::InExprs:
    case Op::SimpleCase:
    case Op::Coalesce:
    case Op::Greatest:
    case Op::Least:
    case Op::IsIn:
    case Op::Year:
    case Op::Month:
    case Op::Day:
    case Op::Hour:
    case Op::Minute:
    case Op::Second:
    case Op::DateAddDays:
    case Op::DateDiffDays:
    case Op::DateTrunc:
    case Op::TimeBucket:
    case Op::LastDay:
    case Op::DayOfWeek:
    case Op::IsoDayOfWeek:
    case Op::DayOfYear:
    case Op::Week:
    case Op::Quarter:
    case Op::Epoch:
    case Op::AtTimeZone:
    case Op::DateAddInterval:
    case Op::DateDiff:
    case Op::Strftime:
    case Op::Strptime:
    case Op::MakeDate:
    case Op::MakeTime:
    case Op::StartsWith:
    case Op::EndsWith:
    case Op::Contains:
    case Op::FindText:
    case Op::Like:
    case Op::LikeExpr:
    case Op::Substr:
    case Op::Slice:
    case Op::Length:
    case Op::ByteLength:
    case Op::Lower:
    case Op::Upper:
    case Op::Trim:
    case Op::LTrim:
    case Op::RTrim:
    case Op::Replace:
    case Op::RegexpLike:
    case Op::RegexpExtract:
    case Op::RegexpReplace:
    case Op::SplitPart:
    case Op::Left:
    case Op::Right:
    case Op::LPad:
    case Op::RPad:
    case Op::Repeat:
    case Op::Reverse:
    case Op::Strpos:
    case Op::InitCap:
    case Op::Ascii:
    case Op::Chr:
    case Op::Hex:
    case Op::Md5:
    case Op::Translate:
    case Op::Concat:
    case Op::ConcatWs:
    case Op::Abs:
    case Op::Floor:
    case Op::Ceil:
    case Op::Round:
    case Op::RoundEven:
    case Op::Trunc:
    case Op::Sqrt:
    case Op::Power:
    case Op::Ln:
    case Op::Log10:
    case Op::Log2:
    case Op::Exp:
    case Op::Sign:
    case Op::MathFunction:
    case Op::Atan2:
    case Op::IsNan:
    case Op::IsInfinite:
    case Op::IsFinite:
    case Op::Gcd:
    case Op::Lcm:
    case Op::BitwiseAnd:
    case Op::BitwiseOr:
    case Op::BitwiseXor:
    case Op::BitwiseNot:
    case Op::ShiftLeft:
    case Op::ShiftRight:
    case Op::ParseFloat32:
    case Op::FormatFloat32:
    case Op::ParseInteger:
    case Op::FormatInteger:
    case Op::ParseTemporal:
    case Op::FormatTemporal:
    case Op::ParseDecimal:
    case Op::FormatDecimal:
    case Op::ParseBoolean:
    case Op::ParseBlob:
    case Op::FormatBlob:
    case Op::DecodeUtf8:
    case Op::FormatNested:
      break;
    default:
      return false;
  }
  if (n.op == Op::ListApply) own = std::min(own, n.value);  // Those inside of this one have higher numbers.
  if (n.left && !IsFoldableScalar(*n.left, seen, own)) return false;
  if (n.right && !IsFoldableScalar(*n.right, seen, own)) return false;
  if (n.otherwise && !IsFoldableScalar(*n.otherwise, seen, own)) return false;
  for (const auto& f : n.fields) {
    if (!IsFoldableScalar(*f.second, seen, own)) return false;
  }
  return true;
}
bool IsFoldableScalar(const detail::ExprNode& n) {
  size_t seen = 0;
  return IsFoldableScalar(n, seen);
}

}  // namespace

BoundVal FoldConstantVal(PlannerState& st, BoundVal val) {
  if ((st.inferred_params && st.params.empty() && val.has_param) || val.is_untyped_null || val.type.is_nested()) {
    return val;
  }
  const auto& node = detail::ExprAccess::Get(val.expr);
  if (node.op == detail::Op::Literal || node.op == detail::Op::TypedNull || !IsFoldableScalar(node)) return val;
  if (auto folded = TryFoldConstant(st.session, val.expr, val.type)) val.expr = std::move(*folded);
  return val;
}

std::optional<Expr> FoldNestedVal(PlannerState& st, const BoundVal& val) {
  if ((st.inferred_params && st.params.empty() && val.has_param) || !IsFoldableScalar(detail::ExprAccess::Get(val.expr))) return std::nullopt;
  return TryFoldNested(st.session, val.expr, val.type);
}

bool IsSqlIntegerLiteral(const ExprAst* ast) {
  if (!ast) return false;
  if (ast->kind == ExprKind::Number && !ast->flag) return true;
  return ast->kind == ExprKind::Unary && ast->text == "-" && ast->args.size() == 1 &&
         ast->args[0].kind == ExprKind::Number && !ast->args[0].flag;
}

namespace {

// A whole number as somebody wrote it. One that needs more than 64 bits is an exact decimal.
BoundVal WholeNumber(const std::string& text, const ExprAst& ast) {
  int64_t value = 0;
  if (std::from_chars(text.data(), text.data() + text.size(), value).ec != std::errc::result_out_of_range)
    return {Lit(ParseSqlInt64(text, ast.pos)), Type::Int64, false, &ast};
  if (text.size() - text.find_first_not_of("-0") > 38) Fail(ast.pos, "a whole number cannot have more than 38 digits: " + text);
  auto expr = LitDecimal(text);
  const auto type = detail::ExprAccess::Get(expr).type;
  return {std::move(expr), type, false, &ast};
}

// Compare at the probe's width only if every integer literal fits. A mixed
// list or an out-of-range bound still goes through normal type resolution.
void NarrowComparisonLiterals(const BoundVal& probe, std::span<BoundVal> items) {
  const auto type = probe.type;
  if (!type.integer_bits() || type == Type::Int64 || probe.is_untyped_null || probe.has_param) return;
  // One that needs more than 64 bits is a decimal.
  const auto number = [](const BoundVal& item) {
    const auto& node = detail::ExprAccess::Get(item.expr);
    return node.type.id() == TypeId::Decimal128 ? node.decimal : detail::Int128{node.value};
  };
  for (const auto& item : items) {
    // An unbound parameter must still infer its type from all the operands.
    if (item.has_param) return;
    if (item.type == type || item.is_untyped_null) continue;
    if (!IsSqlIntegerLiteral(item.literal_ast) || detail::ExprAccess::Get(item.expr).op != detail::Op::Literal ||
        !detail::FitsInteger(number(item), type)) return;
  }
  for (auto& item : items) {
    if (item.type == type || item.is_untyped_null) continue;
    item.expr = detail::ExprAccess::Make({detail::Op::Literal, {}, static_cast<int64_t>(number(item)), type});
    item.type = type;
  }
}

void NarrowComparisonLiterals(BoundVal& a, BoundVal& b) {
  if (IsSqlIntegerLiteral(a.literal_ast)) NarrowComparisonLiterals(b, {&a, 1});
  else NarrowComparisonLiterals(a, {&b, 1});
}

// Whether a timestamp or a time is one of `ticks` of its unit, or of those and NULL.
Expr InTicks(const Expr& value, Type type, std::vector<detail::Int128> ticks, bool null) {
  auto list = std::make_shared<detail::InList>();
  std::ranges::sort(ticks);
  list->integers = std::move(ticks);
  list->has_null = null;
  list->element_type = std::move(type);
  list->SetBits();
  return detail::ExprAccess::In(value, std::move(list));
}

// The same for a list of values of that type, if all are literals.
std::optional<Expr> InTicks(const Expr& value, const Type& type, std::span<const BoundVal> items) {
  std::vector<detail::Int128> ticks;
  for (const auto& item : items) {
    const auto& node = detail::ExprAccess::Get(item.expr);
    if (node.op == detail::Op::Literal) ticks.push_back(node.value);
    else if (node.op != detail::Op::TypedNull) return {};
  }
  // As = does, a comparison with nothing but NULL does not compute the value.
  if (ticks.empty()) return LitNull(Type::Boolean);
  const bool null = ticks.size() < items.size();
  return InTicks(value, type, std::move(ticks), null);
}

// A timestamp or a time compared with constants of other units. Casting the value to the finer
// unit would hide the bounds of its row groups, and fail where that unit does not reach the
// constant. So this finds the ticks of its own unit that the constant lies between instead.
class TickComparison {
 public:
  // Nothing if `value` is no timestamp, no time and no length of time, if `constants` are not all of its kind, dates for a
  // timestamp, quoted ones or NULL, or if none of them has another unit. The day of a timestamp, or the first one of a month, is a
  // timestamp whose ticks are days.
  static std::optional<TickComparison> Find(PlannerState& st, const BoundVal& value, std::span<const BoundVal> constants, Position pos) {
    const bool time = value.type.is_time(), length = value.type.is_duration();
    const auto computed = detail::ExprAccess::Get(value.expr).op;
    const bool day = value.type == Type::Date32 && (computed == detail::Op::Cast || computed == detail::Op::DateTrunc);
    if ((!value.type.has_unit() && !day) || value.is_untyped_null) return {};
    // A quoted constant has the common type of the others.
    auto common = value.type;
    bool converted = false;
    for (const auto& c : constants) {
      // An unbound parameter must still infer its type from all the operands.
      if (c.has_param && st.inferred_params && st.params.empty()) return {};
      const auto op = detail::ExprAccess::Get(c.expr).op;
      if (op != detail::Op::Literal && op != detail::Op::TypedNull) return {};
      if (c.is_untyped_null || IsQuotedStringLiteral(c)) continue;
      if (time ? !c.type.is_time() : length ? !c.type.is_duration() : !c.type.is_date() && c.type.id() != TypeId::Timestamp) return {};
      converted |= op == detail::Op::Literal && c.type != value.type;
      common = CommonSqlType(common, c.type, pos);
    }
    if (!converted) return {};
    std::vector<std::optional<Wide>> times;  // In nanoseconds.
    for (const auto& constant : constants) {
      const auto c = IsQuotedStringLiteral(constant) ? CoerceTo(st, constant, common, pos) : constant;
      const auto& node = detail::ExprAccess::Get(c.expr);
      if (node.op == detail::Op::TypedNull) {
        times.emplace_back();
        continue;
      }
      const auto of = c.type == Type::Date32 ? 86'400 * kNanos : c.type.is_date() ? kNanos / 1000 : kNanos / detail::TicksPerSecond(c.type.unit());
      times.push_back(Wide(node.value) * of);
    }
    TickComparison found{value.expr, value.type, times};
    const auto beyond = [&](const auto& tick) { return tick && !(found.Fits(tick->first) && found.Fits(tick->last)); };
    if (!std::ranges::any_of(found.ticks_, beyond)) return found;
    // A day that no DATE has: the values are compared as timestamps, and one on such a day is an error.
    if (day) return {};
    // The first step of date_trunc() begins before the first tick, maybe before the constant too. All starts are whole seconds, so a
    // larger unit has them.
    if (computed == detail::Op::DateTrunc && value.type.timezone().empty()) {
      const auto larger = Type::Timestamp(value.type.unit() == TimeUnit::Nano ? TimeUnit::Micro : value.type.unit() == TimeUnit::Micro ? TimeUnit::Milli : TimeUnit::Second);
      return TickComparison{value.expr.Cast(larger), larger, times};
    }
    return found;
  }

  Expr Compare(std::string_view op) const {
    const auto [first, last] = ticks_.front().value();
    if (op == "=") return first == last && Fits(first) ? value_.Equal(Tick(first)) : last < least_ ? Before() : Never();
    if (op == "!=") return first == last && Fits(first) ? value_.NotEqual(Tick(first)) : last < least_ ? NotBefore() : Always();
    const bool less = op.front() == '<';
    const auto bound = op == "<" || op == ">=" ? first : last;
    if (bound < least_) return less ? Before() : NotBefore();
    if (bound > most_) return less ? Always() : Never();
    if (less) return op == "<" ? value_.Less(Tick(bound)) : value_.LessEqual(Tick(bound));
    return op == ">" ? value_.Greater(Tick(bound)) : value_.GreaterEqual(Tick(bound));
  }

  // Between the first constant and the second.
  Expr Between(bool symmetric) const {
    auto low = ticks_[0], high = ticks_[1];
    // With one unknown end in either order, every value could be in the range. The value is still
    // compared, because computing it can fail.
    const bool unknown = symmetric && (!low || !high);
    if (symmetric && !unknown && std::pair(high->first, high->last) < std::pair(low->first, low->last)) std::swap(low, high);
    if (!unknown && ((low && low->first > most_) || (low && high && low->first > high->last))) return Never();
    if (!unknown && high && high->last < least_) return Before();
    return detail::ExprAccess::Between(value_, low ? Tick(std::clamp(low->first, least_, most_)) : LitNull(type_),
                                       high ? Tick(std::clamp(high->last, least_, most_)) : LitNull(type_), unknown);
  }

  // Equal to one of the constants.
  Expr In() const {
    std::vector<detail::Int128> ticks;
    bool null = false, before = false;
    for (const auto& c : ticks_) {
      null |= !c;
      before |= c && c->last < least_;
      if (c && c->first == c->last && Fits(c->first)) ticks.push_back(c->first);
    }
    if (ticks.empty() && !null) return before ? Before() : Never();
    if (!type_.is_date()) {
      auto in = InTicks(value_, type_, std::move(ticks), null);
      return before ? in.Or(Before()) : in;
    }
    for (auto& day : ticks) day *= 86'400'000;  // A list of days has them in milliseconds.
    return InTicks(value_, Type::Date64(), std::move(ticks), null);
  }

 private:
  using Wide = __int128;
  static constexpr int64_t kNanos = 1'000'000'000;
  struct Around { Wide first, last; };  // The first tick from the constant on, and the last one up to it.

  TickComparison(Expr value, Type type, std::span<const std::optional<Wide>> times) : value_(std::move(value)), type_(std::move(type)) {
    const auto width = type_.is_date() ? 86'400 * kNanos : kNanos / detail::TicksPerSecond(type_.unit());
    for (const auto& nanos : times) {
      const auto last = nanos ? *nanos / width - (*nanos % width < 0) : 0;
      ticks_.push_back(nanos ? std::optional(Around{last + (*nanos % width != 0), last}) : std::nullopt);
    }
    if (type_.id() != TypeId::kTime32 && !type_.is_date()) return;
    least_ = std::numeric_limits<int32_t>::min();
    most_ = std::numeric_limits<int32_t>::max();
  }
  bool Fits(Wide tick) const { return tick >= least_ && tick <= most_; }
  Expr Tick(Wide tick) const {
    if (type_.is_date()) return Lit(std::chrono::sys_days{std::chrono::days{static_cast<int>(tick)}});
    return LitTicks(static_cast<int64_t>(tick), type_);
  }
  // Compared with a constant before the first tick. No time is there itself, but a column can be date_trunc() of another one, and then
  // it can be on both sides of the constant. OnColumn() leaves this condition to the function, which is an error for such a time.
  Expr Before() const { return value_.Less(Tick(least_)); }
  Expr NotBefore() const { return value_.GreaterEqual(Tick(least_)); }
  // NULL for a NULL, as every comparison. No time and no start of a step is after the last tick. The day of a time can be on both sides
  // of all that a DATE has.
  Expr Never() const { return type_.is_date() ? detail::ExprAccess::Between(value_, Tick(most_), Tick(least_)) : value_.Greater(Tick(most_)); }
  Expr Always() const { return type_.is_date() ? Never().Not() : value_.LessEqual(Tick(most_)); }

  Expr value_;
  Type type_;
  Wide least_ = std::numeric_limits<int64_t>::min(), most_ = std::numeric_limits<int64_t>::max();  // Of a tick.
  std::vector<std::optional<Around>> ticks_;  // Nothing for NULL.
};

// Apart from BindExpr, whose frames add up in a deep expression.
QUIXOTE_OWN_FRAME std::optional<Expr> CompareTicks(PlannerState& st, std::string_view op, const BoundVal& l, const BoundVal& r, Position pos) {
  constexpr std::pair<std::string_view, std::string_view> kTurned[] = {{"=", "="}, {"!=", "!="}, {"<", ">"}, {"<=", ">="}, {">", "<"}, {">=", "<="}};
  const auto turned = std::ranges::find(kTurned, op, &std::pair<std::string_view, std::string_view>::first);
  if (turned == std::end(kTurned)) return {};
  if (const auto ticks = TickComparison::Find(st, l, {&r, 1}, pos)) return ticks->Compare(op);
  if (const auto ticks = TickComparison::Find(st, r, {&l, 1}, pos)) return ticks->Compare(turned->second);
  return {};
}

// Decimal precision for an integer operand meeting a Decimal128 operand.
// Bare SQL integer literals (e.g. `1` or `-1` in `1 - l_discount`) use their
// significant digit count so narrow decimal arithmetic stays within 18 digits;
// explicit casts, columns, and parameters keep their full integer width.
std::optional<Type> IntegerOperandAsDecimal(const BoundVal& v) {
  if (IsSqlIntegerLiteral(v.literal_ast) && v.type.integer_bits()) {
    const auto& node = detail::ExprAccess::Get(v.expr);
    if (node.op == detail::Op::Literal) {
      uint64_t mag = v.type.is_unsigned_integer()
                         ? static_cast<uint64_t>(node.value)
                         : (node.value < 0 ? (~static_cast<uint64_t>(node.value) + 1)
                                           : static_cast<uint64_t>(node.value));
      int digits = 1;
      while (mag >= 10) {
        mag /= 10;
        ++digits;
      }
      return Type::Decimal128(digits, 0);
    }
  }
  return IntegerAsDecimal(v.type);
}
// A value, or a part of one.
struct Shaped {
  Type type;
  std::shared_ptr<const Untyped> untyped;
};
bool HasNoType(const std::shared_ptr<const Untyped>& untyped) { return untyped && untyped->parts.empty(); }
std::shared_ptr<const Untyped> PartOf(const std::shared_ptr<const Untyped>& untyped, std::string_view name) {
  if (untyped)
    for (const auto& [part, shape] : untyped->parts)
      if (detail::FoldAscii(part) == detail::FoldAscii(name)) return shape;
  return nullptr;
}
std::shared_ptr<const Untyped> UntypedPart(std::string name, std::shared_ptr<const Untyped> part) {
  if (!part) return nullptr;
  auto whole = std::make_shared<Untyped>();
  whole->parts.emplace_back(std::move(name), std::move(part));
  return whole;
}
std::shared_ptr<const Untyped> UntypedMap(std::shared_ptr<const Untyped> key, std::shared_ptr<const Untyped> value) {
  if (!key && !value) return nullptr;
  auto whole = std::make_shared<Untyped>();
  if (key) whole->parts.emplace_back("key", std::move(key));
  if (value) whole->parts.emplace_back("value", std::move(value));
  return whole;
}
Shaped ShapeOf(const BoundVal& value) {
  if (!value.is_untyped_null) return {value.type, value.untyped_parts};
  auto untyped = std::make_shared<Untyped>();
  CollectUntypedParams(value, untyped->params);
  return {untyped->params.empty() ? Type::Int32 : value.type, std::move(untyped)};
}

// The common type of values of which some are nested. Those without a type do not count.
Shaped CommonShape(const std::vector<Shaped>& values, Position pos) {
  detail::CheckStack();
  std::vector<const Shaped*> typed;
  auto none = std::make_shared<Untyped>();
  Type stand_in = Type::Int32;  // of a parameter, the one that the planner tries just now
  for (const auto& value : values) {
    if (value.untyped) for (const size_t param : value.untyped->params) AppendUniqueParam(none->params, param);
    if (!HasNoType(value.untyped)) typed.push_back(&value);
    else if (!value.untyped->params.empty()) stand_in = value.type;
  }
  if (typed.empty()) return {stand_in, std::move(none)};
  // A parameter beside [[]] is a list, and of what is open yet.
  const auto with_params = [&](std::shared_ptr<const Untyped> parts) -> std::shared_ptr<const Untyped> {
    if (!parts || none->params.empty()) return parts;
    return std::make_shared<Untyped>(Untyped{none->params, parts->parts});
  };
  // One type stays as it is, also in what may not be null.
  const auto& first = *typed.front();
  if (std::ranges::all_of(typed, [&](const Shaped* v) { return !v->untyped && v->type == first.type; })) return {first.type, nullptr};
  const auto all = [&](auto is) { return std::ranges::all_of(typed, [&](const Shaped* v) { return is(v->type); }); };
  if (all([](const Type& t) { return t.is_list(); })) {
    std::vector<Shaped> items;
    for (const auto* v : typed) items.push_back({v->type.value_field().type, PartOf(v->untyped, "")});
    const auto item = CommonShape(items, pos);
    const bool large = std::ranges::any_of(typed, [](const Shaped* v) { return v->type.offset_width() == 8; });
    return {large ? Type::LargeList(item.type) : Type::List(item.type), with_params(UntypedPart("", item.untyped))};
  }
  if (all([](const Type& t) { return t.id() == TypeId::kStruct; })) {
    // All fields of all values, by name. A value has NULL where it has no such field.
    std::vector<std::pair<std::string, std::vector<Shaped>>> fields;
    std::unordered_map<std::string, size_t> places;
    for (const auto* v : typed) {
      RequireDistinctFields(v->type, pos);
      for (const auto& field : v->type.fields()) {
        const auto place = places.try_emplace(detail::FoldAscii(field.name), fields.size());
        if (place.second) fields.push_back({field.name, {}});
        fields[place.first->second].second.push_back({field.type, PartOf(v->untyped, field.name)});
      }
    }
    std::vector<Field> common;
    auto parts = std::make_shared<Untyped>();
    for (const auto& [name, of] : fields) {
      const auto field = CommonShape(of, pos);
      common.push_back({name, field.type});
      if (field.untyped) parts->parts.emplace_back(name, field.untyped);
    }
    return {Type::Struct(std::move(common)), parts->parts.empty() ? nullptr : with_params(std::move(parts))};
  }
  if (all([](const Type& t) { return t.id() == TypeId::kMap; })) {
    std::vector<Shaped> keys, items;
    for (const auto* v : typed) {
      keys.push_back({v->type.key_field().type, PartOf(v->untyped, "key")});
      items.push_back({v->type.item_field().type, PartOf(v->untyped, "value")});
    }
    const auto key = CommonShape(keys, pos), item = CommonShape(items, pos);
    return {Type::Map(key.type, item.type), with_params(UntypedMap(key.untyped, item.untyped))};
  }
  // Beside a DOUBLE, decimals are doubles from the start. On their own they may need too many digits.
  const bool floats = std::ranges::any_of(typed, [](const Shaped* v) { return v->type.is_floating(); });
  const auto number = [&](const Type& t) { return floats && t.id() == TypeId::Decimal128 ? Type(Type::Float64) : t; };
  Type common = number(typed.front()->type);
  for (const auto* v : typed) common = CommonSqlType(common, number(v->type), pos);
  return {common, nullptr};
}

}  // namespace

void RecordUntypedParams(PlannerState& st, const std::shared_ptr<const Untyped>& untyped, const Type& type, const std::shared_ptr<const Untyped>& open) {
  detail::CheckStack();
  if (!untyped || HasNoType(open)) return;
  // INTEGER can also mean that nothing has decided yet, and so it is if a part of the type is open.
  for (const size_t param : untyped->params) RecordParamIndex(st, param, type, type == Type::Int32 || open);
  if (type.is_list()) {
    if (const auto item = PartOf(untyped, "")) RecordUntypedParams(st, item, type.value_field().type, PartOf(open, ""));
  } else if (type.id() == TypeId::kStruct) {
    for (const auto& field : type.fields())
      if (const auto part = PartOf(untyped, field.name)) RecordUntypedParams(st, part, field.type, PartOf(open, field.name));
  } else if (type.id() == TypeId::kMap) {
    if (const auto key = PartOf(untyped, "key")) RecordUntypedParams(st, key, type.key_field().type, PartOf(open, "key"));
    if (const auto item = PartOf(untyped, "value")) RecordUntypedParams(st, item, type.item_field().type, PartOf(open, "value"));
  }
}

namespace {
// The type `from` in which only the parts without a type have become those of `to`.
Type ResolveUntyped(const Type& from, const std::shared_ptr<const Untyped>& untyped, const Type& to) {
  detail::CheckStack();
  if (!untyped) return from;
  if (HasNoType(untyped)) return to;
  if (from.is_list() && to.is_list()) {
    const auto item = ResolveUntyped(from.value_field().type, PartOf(untyped, ""), to.value_field().type);
    return from.offset_width() == 8 ? Type::LargeList(item) : Type::List(item);
  }
  if (from.id() == TypeId::kMap && to.id() == TypeId::kMap)
    return Type::Map(ResolveUntyped(from.key_field().type, PartOf(untyped, "key"), to.key_field().type),
                     ResolveUntyped(from.item_field().type, PartOf(untyped, "value"), to.item_field().type));
  if (from.id() != TypeId::kStruct || to.id() != TypeId::kStruct) return from;
  std::vector<Field> fields(from.fields().begin(), from.fields().end());
  for (auto& field : fields)
    if (const auto same = FieldNamed(to, field.name)) field.type = ResolveUntyped(field.type, PartOf(untyped, field.name), same->type);
  return Type::Struct(std::move(fields));
}

Expr CastUntyped(const Expr& expr, const Type& from, const std::shared_ptr<const Untyped>& untyped, const Type& type, bool try_cast);
// The same for the field of a struct, up to the type that its untyped parts have then. The struct keeps its other fields:
// greatest() and the like compare them.
std::pair<Type, Expr> CastField(const detail::ExprNode& node, const Type& from, const std::shared_ptr<const Untyped>& untyped,
                                const Type& type, bool try_cast) {
  const auto known = ResolveUntyped(from, untyped, type);
  std::vector<Field> fields(node.type.fields().begin(), node.type.fields().end());
  for (auto& field : fields)
    if (field.name == node.name) field.type = known;
  const auto whole = Type::Struct(std::move(fields));
  const auto value = CastUntyped(detail::ExprAccess::Make(*node.left), node.type, UntypedPart(node.name, untyped), whole, try_cast);
  return {known, detail::ExprAccess::WithType(value.StructField(node.name), whole)};
}

// `expr`, a value of type `from`, as one of `type`, where the parts without a type are of the right one from the
// start. An INTEGER that is NULL could not become a DATE.
Expr CastUntyped(const Expr& expr, const Type& from, const std::shared_ptr<const Untyped>& untyped, const Type& type, bool try_cast) {
  detail::CheckStack();
  detail::ChargePlanWork();
  if (HasNoType(untyped)) return RewriteUntypedNullExpr(expr, type);
  const auto cast = [&](const Expr& value) { return detail::ExprAccess::SqlCast(value, type, try_cast); };
  if (!untyped) return cast(expr);
  const auto& node = detail::ExprAccess::Get(expr);
  const auto same = [&](const Expr& value) { return CastUntyped(value, from, untyped, type, try_cast); };
  const auto child = [&](const auto& of) { return same(detail::ExprAccess::Make(*of)); };
  switch (node.op) {
    case detail::Op::TypedNull: return LitNull(type);
    case detail::Op::Cast: {
      // Nobody wrote this one, since that would have given all parts a type. It gave the parts with a type their common
      // one with other values: 1 beside 2.5 is '1.0'. So these keep it until then.
      const auto known = ResolveUntyped(node.type, untyped, type);
      const auto value = CastUntyped(detail::ExprAccess::Make(*node.left), node.type, untyped, known, (node.value & detail::kCastTries) != 0);
      return known == type ? value : cast(value);
    }
    case detail::Op::Coalesce: return Coalesce({child(node.left), child(node.right)});
    case detail::Op::ListConcat:
      if (!type.is_list()) return cast(CastUntyped(expr, from, untyped, ResolveUntyped(from, untyped, type), try_cast));
      return detail::ExprAccess::ListConcat(child(node.left), child(node.right), node.value != 0);
    case detail::Op::Slice: {
      // The elements outside of the slice stay as they are. One of them may not fit the type.
      const auto known = ResolveUntyped(from, untyped, type);
      auto typed = node;
      typed.left = detail::ExprAccess::Node(CastUntyped(detail::ExprAccess::Make(*node.left), from, untyped, known, try_cast));
      const auto slice = detail::ExprAccess::Make(std::move(typed));
      return known == type ? slice : cast(slice);
    }
    case detail::Op::ListElement: {
      // So do the other elements here.
      const auto known = ResolveUntyped(from, untyped, type);
      const auto list = CastUntyped(detail::ExprAccess::Make(*node.left), Type::List(from), UntypedPart("", untyped), Type::List(known), try_cast);
      return known == type ? list.ListElement(node.value) : cast(list.ListElement(node.value));
    }
    case detail::Op::ListApply: {
      if (!type.is_list()) return cast(expr);
      auto typed = node;
      typed.right = detail::ExprAccess::Node(CastUntyped(detail::ExprAccess::Make(*node.right), from.value_field().type, PartOf(untyped, ""), type.value_field().type, try_cast));
      return cast(detail::ExprAccess::Make(std::move(typed)));
    }
    case detail::Op::CastPart: case detail::Op::Column: {
      // An element of a list that keeps its type, or a column that has one already. So its parts without a type are cast, though they are NULL.
      const auto known = ResolveUntyped(from, untyped, type);
      auto typed = detail::ExprAccess::Get(detail::ExprAccess::SqlCast(expr, known, try_cast));
      typed.value |= detail::kCastOnlyNulls;
      const auto value = detail::ExprAccess::Make(std::move(typed));
      return known == type ? value : cast(value);
    }
    case detail::Op::ListOrder: {
      const auto known = ResolveUntyped(from, untyped, type);
      auto typed = node;
      typed.left = detail::ExprAccess::Node(CastUntyped(detail::ExprAccess::Make(*node.left), from, untyped, known, try_cast));
      const auto value = detail::ExprAccess::Make(std::move(typed));
      return known == type ? value : cast(value);
    }
    case detail::Op::ListMeet: {
      // The values that two lists share. Those that have a type are compared as they are.
      const auto known = ResolveUntyped(from, untyped, type);
      auto typed = node;
      for (auto* side : {&typed.left, &typed.right}) *side = detail::ExprAccess::Node(CastUntyped(detail::ExprAccess::Make(**side), from, untyped, known, try_cast));
      const auto value = detail::ExprAccess::Make(std::move(typed));
      return known == type ? value : cast(value);
    }
    case detail::Op::ListFlatten: {
      const auto known = ResolveUntyped(from, untyped, type);
      const auto value = detail::ExprAccess::ListFlatten(CastUntyped(detail::ExprAccess::Make(*node.left), Type::List(from), UntypedPart("", untyped), Type::List(known), try_cast));
      return known == type ? value : cast(value);
    }
    case detail::Op::ListZip: {
      const auto known = ResolveUntyped(from, untyped, type);
      std::vector<std::pair<std::string, Expr>> lists;
      for (const auto& [name, of] : node.fields) {
        auto& list = lists.emplace_back(name, detail::ExprAccess::Share(of)).second;
        const auto open = PartOf(PartOf(untyped, ""), name);
        if (open) list = CastUntyped(list, Type::List(FieldNamed(from.value_field().type, name)->type), UntypedPart("", open), Type::List(FieldNamed(known.value_field().type, name)->type), try_cast);
      }
      const auto value = detail::ExprAccess::ListZip(std::move(lists), node.value != 0);
      return known == type ? value : cast(value);
    }
    case detail::Op::MapKeys: case detail::Op::MapValues: {
      // Of a map that is written out. It has its keys and values as two lists.
      if (node.left->op != detail::Op::MapPack) return cast(expr);
      const auto known = ResolveUntyped(from, untyped, type);
      auto map = *node.left;
      auto& side = node.op == detail::Op::MapKeys ? map.left : map.right;
      side = detail::ExprAccess::Node(CastUntyped(detail::ExprAccess::Make(*side), from, untyped, known, try_cast));
      const auto typed = detail::ExprAccess::Make(std::move(map));
      const auto value = node.op == detail::Op::MapKeys ? typed.MapKeys() : typed.MapValues();
      return known == type ? value : cast(value);
    }
    case detail::Op::MapEntries: {
      const auto known = ResolveUntyped(from, untyped, type);
      const auto map_of = [](const Type& entries) { return Type::Map(entries.value_field().type.fields()[0].type, entries.value_field().type.fields()[1].type); };
      const auto value = detail::ExprAccess::MapEntries(CastUntyped(detail::ExprAccess::Make(*node.left), map_of(from), PartOf(untyped, ""), map_of(known), try_cast));
      return known == type ? value : cast(value);
    }
    case detail::Op::ListReduce: {
      // One of the elements. Those that have a type are compared as they are.
      const auto known = ResolveUntyped(from, untyped, type);
      auto typed = node;
      typed.left = detail::ExprAccess::Node(CastUntyped(detail::ExprAccess::Make(*node.left), Type::List(from), UntypedPart("", untyped), Type::List(known), try_cast));
      const auto value = detail::ExprAccess::Make(std::move(typed));
      return known == type ? value : cast(value);
    }
    case detail::Op::StructField: {
      const auto [known, field] = CastField(node, from, untyped, type, try_cast);
      return known == type ? field : cast(field);
    }
    case detail::Op::Greatest: case detail::Op::Least: case detail::Op::NullIf: {
      // These compare the values. So the parts that have a type keep it until then: 9 is less than 10, but '9' is not.
      // The node knows it, also if a cast has followed. Inside of another such node it is the type of that one.
      const auto own = node.type.is_nested() ? node.type : from;
      const auto known = ResolveUntyped(own, untyped, type);
      const auto side = [&](const auto& of) {
        return detail::ExprAccess::Node(CastUntyped(detail::ExprAccess::Make(*of), own, untyped, known, try_cast));
      };
      auto typed = node;
      typed.type = known;
      typed.left = side(node.left);
      // Some NULLIF compare in the type of the second value, which stays.
      if (node.op == detail::Op::NullIf && node.value) typed.value |= detail::kCastOnlyNulls;
      else typed.right = side(node.right);
      const auto value = detail::ExprAccess::Make(std::move(typed));
      return known == type ? value : cast(value);
    }
    case detail::Op::IfElse: return IfElse(detail::ExprAccess::Make(*node.left), child(node.right), child(node.otherwise));
    case detail::Op::SimpleCase: {
      std::vector<Expr> arms;
      for (size_t i = 0; i < node.fields.size(); ++i) {
        const auto arm = detail::ExprAccess::Share(node.fields[i].second);
        arms.push_back(i % 2 ? same(arm) : arm);
      }
      return detail::ExprAccess::SimpleCase(detail::ExprAccess::Make(*node.left), std::move(arms), child(node.otherwise));
    }
    case detail::Op::ListPack: {
      if (!type.is_list()) return cast(expr);
      std::vector<Expr> items;
      for (const auto& [_, value] : node.fields) items.push_back(CastUntyped(detail::ExprAccess::Share(value), from.value_field().type, PartOf(untyped, ""), type.value_field().type, try_cast));
      return cast(ListPack(std::move(items)));
    }
    case detail::Op::MapPack: {
      if (type.id() != TypeId::kMap) return cast(expr);
      const auto list = [&](const auto& of, const char* part, const Field& own, const Field& to) {
        return CastUntyped(detail::ExprAccess::Make(*of), Type::List(own.type), UntypedPart("", PartOf(untyped, part)), Type::List(to.type), try_cast);
      };
      return cast(detail::ExprAccess::MapPack(list(node.left, "key", from.key_field(), type.key_field()),
                                              list(node.right, "value", from.item_field(), type.item_field())));
    }
    case detail::Op::StructPack: {
      if (type.id() != TypeId::kStruct) return cast(expr);
      std::vector<std::pair<std::string, Expr>> fields;
      for (const auto& [name, value] : node.fields) fields.emplace_back(name, detail::ExprAccess::Share(value));
      for (auto& [name, value] : fields) {
        const auto own = FieldNamed(from, name), to = FieldNamed(type, name);
        if (own && to) value = CastUntyped(value, own->type, PartOf(untyped, name), to->type, try_cast);
      }
      return cast(StructPack(std::move(fields)));
    }
    default: return cast(expr);
  }
}

}  // namespace

// Order-independent common type across CASE arms or COALESCE arguments.
// When any operand is Decimal128, bare SQL integer literals keep their significant
// digit count so expressions like CASE ... ELSE 0 or COALESCE(d, 0) stay narrow.
std::optional<Type> CommonResultType(std::span<const std::pair<const BoundVal*, Position>> vals,
                                     std::shared_ptr<const Untyped>* untyped) {
  if (std::ranges::any_of(vals, [](const auto& v) { return !v.first->is_untyped_null && v.first->type.is_nested(); })) {
    std::vector<Shaped> values;
    for (const auto& [v, _] : vals) values.push_back(ShapeOf(*v));
    auto common = CommonShape(values, vals.back().second);
    if (untyped) *untyped = std::move(common.untyped);
    return common.type;
  }
  bool any_decimal = false;
  bool any_float = false;
  for (const auto& [v, _] : vals) {
    if (v->is_untyped_null) continue;
    if (v->type.id() == TypeId::Decimal128) any_decimal = true;
    else if (v->type.is_floating()) any_float = true;
  }
  std::optional<Type> result;
  for (const auto& [v, pos] : vals) {
    if (v->is_untyped_null || IsQuotedStringLiteral(*v)) continue;
    Type t = v->type;
    if (any_float && t.id() == TypeId::Decimal128) {
      t = Type::Float64;
    } else if (any_decimal && IsSqlIntegerLiteral(v->literal_ast)) {
      if (auto dt = IntegerOperandAsDecimal(*v)) t = *dt;
    }
    result = result ? CommonSqlType(*result, t, pos) : t;
  }
  for (const auto& [v, pos] : vals)
    if (!v->is_untyped_null && IsQuotedStringLiteral(*v)) result = WithQuotedLiteral(result, *v, pos);
  return result;
}

namespace {
// True when an untyped-null expression contains no conditions or operands that
// could throw if discarded (e.g. bare NULL or COALESCE(NULL, NULL)).
bool IsPureUntypedNullNode(const detail::ExprNode& node) {
  detail::CheckStack();
  switch (node.op) {
    case detail::Op::TypedNull:
      return true;
    case detail::Op::Coalesce:
    case detail::Op::Greatest:
    case detail::Op::Least:
    case detail::Op::NullIf:
      return node.left && node.right && IsPureUntypedNullNode(*node.left) && IsPureUntypedNullNode(*node.right);
    case detail::Op::ListElement: case detail::Op::StructField:
      return node.left && (node.left->op == detail::Op::ListPack || node.left->op == detail::Op::StructPack) &&
             std::ranges::all_of(node.left->fields, [](const auto& value) { return IsPureUntypedNullNode(*value.second); });
    default:
      return false;
  }
}

}  // namespace

Expr RewriteUntypedNullExpr(Expr expr, Type target) {
  detail::CheckStack();
  detail::ChargePlanWork();
  const auto& node = detail::ExprAccess::Get(expr);
  switch (node.op) {
    case detail::Op::TypedNull:
      return LitNull(target);
    case detail::Op::Coalesce:
      if (node.left && node.right) {
        return Coalesce({RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.left), target),
                         RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.right), target)});
      }
      return LitNull(target);
    case detail::Op::Greatest:
      if (node.left && node.right) {
        return Greatest({RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.left), target),
                         RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.right), target)});
      }
      return LitNull(target);
    case detail::Op::Least:
      if (node.left && node.right) {
        return Least({RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.left), target),
                      RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.right), target)});
      }
      return LitNull(target);
    case detail::Op::IfElse:
      if (node.left && node.right && node.otherwise) {
        return IfElse(detail::ExprAccess::Make(*node.left),
                      RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.right), target),
                      RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.otherwise), target));
      }
      return LitNull(target);
    case detail::Op::SimpleCase:
      if (node.left && node.otherwise) {
        std::vector<Expr> wt;
        wt.reserve(node.fields.size());
        for (size_t i = 0; i + 1 < node.fields.size(); i += 2) {
          wt.push_back(detail::ExprAccess::Share(node.fields[i].second));
          wt.push_back(RewriteUntypedNullExpr(detail::ExprAccess::Share(node.fields[i + 1].second), target));
        }
        return detail::ExprAccess::SimpleCase(
            detail::ExprAccess::Make(*node.left), std::move(wt),
            RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.otherwise), target));
      }
      return LitNull(target);
    case detail::Op::NullIf:
      if (node.left && node.right) {
        return NullIf(RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.left), target),
                      RewriteUntypedNullExpr(detail::ExprAccess::Make(*node.right), target));
      }
      return LitNull(target);
    case detail::Op::ListReduce: {
      auto typed = node;
      typed.left = detail::ExprAccess::Node(CastUntyped(detail::ExprAccess::Make(*node.left), Type::List(Type::Int32), UntypedPart("", std::make_shared<Untyped>()),
                                                        Type::List(target), false));
      return detail::ExprAccess::Make(std::move(typed));
    }
    case detail::Op::ListElement:
      return CastUntyped(detail::ExprAccess::Make(*node.left), Type::List(Type::Int32), UntypedPart("", std::make_shared<Untyped>()),
                         Type::List(target), false).ListElement(node.value);
    case detail::Op::StructField:
      return CastField(node, Type::Int32, std::make_shared<Untyped>(), target, false).second;
    default:
      return LitNull(target);
  }
}

bool IsPureUntypedNullExpr(const Expr& expr) {
  return IsPureUntypedNullNode(detail::ExprAccess::Get(expr));
}

Expr BareNullOf(const ColumnRef& c) {
  if (c.plain_null) return LitNull(Type::Int32);
  return IfElse(Col(c.physical).IsNull(), LitNull(Type::Int32), LitNull(Type::Int32));
}

// CAST, which can also do what SQL does not do on its own.
BoundVal CastTo(PlannerState& st, BoundVal val, Type target, Position pos, bool try_cast, const std::shared_ptr<const Untyped>& open) {
  if (open) RecordParamDefault(st, val, target);
  else RecordParamType(st, val, target);
  if (val.untyped_parts && !val.is_untyped_null && target.is_nested()) {
    // What is known of a value already stays, also if the cast makes something else of it.
    RecordUntypedParams(st, val.untyped_parts, ResolveUntyped(val.type, val.untyped_parts, target), open);
    const detail::PlaceScope here(PlaceOf(pos));
    return {CastUntyped(val.expr, val.type, val.untyped_parts, target, try_cast), target, false, nullptr, {}, val.has_param};
  }
  if (val.is_untyped_null) {
    return FoldConstantVal(
        st, {RewriteUntypedNullExpr(std::move(val.expr), target), target, false, val.literal_ast, {}, val.has_param});
  }
  if (val.type == target) return val;
  // The number of a length depends on its unit, which nobody sees.
  if (val.type.is_duration() && IsNumeric(target))
    Fail(pos, "cannot cast an INTERVAL to a number; use epoch(x) for its seconds, or x / INTERVAL 1 MINUTE", ErrorCode::Type);
  if (IsNumeric(val.type) && target.is_duration())
    Fail(pos, "cannot cast a number to INTERVAL; use to_seconds(n) or n * INTERVAL 1 MINUTE", ErrorCode::Type);
  const detail::PlaceScope here(PlaceOf(pos));
  // The converted value no longer equals the source literal (e.g. '1.25' -> DECIMAL(3,0)),
  // so later casts must start from the converted expression.
  return FoldConstantVal(
      st, {SqlCast(std::move(val.expr), val.type, target, pos, val.literal_ast, try_cast), target, false, nullptr, {},
           val.has_param});
}

BoundVal CoerceTo(PlannerState& st, BoundVal val, Type target, Position pos, const std::shared_ptr<const Untyped>& open) {
  // upper(b) must not change the letters in the \xAA of a BLOB. Only a quoted literal turns into one. And nobody who gives a list to
  // a function of texts means the brackets and commas that a CAST writes.
  const bool literal = val.literal_ast && val.literal_ast->kind == ExprKind::String;
  if (!val.is_untyped_null && ((val.type.is_binary() && target.is_text()) || detail::CastWritesNested(val.type, target) || (val.type.is_text() && target.is_binary() && !literal)))
    Fail(pos, "incompatible SQL types: " + val.type.ToString() + " and " + target.ToString() + "; use CAST", ErrorCode::Type);
  const auto* quoted = IsQuotedStringLiteral(val) && (target.integer_bits() || target.is_floating()) ? val.literal_ast : nullptr;
  auto converted = CastTo(st, std::move(val), target, pos, false, open);
  // As for a date, a quoted text that is no number is an error even if no row is read.
  try {
    if (quoted) converted.expr = *FoldConstant(st.session, std::move(converted.expr), target);
  } catch (const EngineError&) {
    Fail(quoted->pos, "'" + quoted->text + "' cannot be converted to " + target.ToString());
  }
  return converted;
}

// The list of the keys or of the values of a map, as the engine makes it.
Type ListOfSide(const Field& side) { return Type::List(Field{"item", side.type, side.nullable, side.metadata}); }

bool HasUntypedParam(const BoundVal& val) {
  return (val.literal_ast && val.literal_ast->kind == ExprKind::Param) || !val.untyped_params.empty();
}

// For an argument that nothing else gives a type: a column that is a bare NULL has one of its own, INTEGER.
void KeepColumnType(const PlannerState& st, BoundVal& val) {
  if (!st.inferred_params && val.null_column) val.is_untyped_null = false;
}

BoundVal DefaultUntypedNull(PlannerState& st, BoundVal val, Type fallback) {
  RecordParamDefault(st, val, fallback);
  const Type t = (st.inferred_params && st.params.empty() && HasUntypedParam(val)) ? st.placeholder_type : fallback;
  return FoldConstantVal(
      st, {RewriteUntypedNullExpr(std::move(val.expr), t), t, false, val.literal_ast, {}, val.has_param});
}

void AppendUniqueParam(std::vector<size_t>& out, size_t idx) {
  if (std::find(out.begin(), out.end(), idx) == out.end()) out.push_back(idx);
}

void CollectUntypedParams(const BoundVal& val, std::vector<size_t>& out) {
  if (val.literal_ast && val.literal_ast->kind == ExprKind::Param) {
    AppendUniqueParam(out, static_cast<size_t>(val.literal_ast->param_index - 1));
  }
  for (size_t idx : val.untyped_params) AppendUniqueParam(out, idx);
}

void RecordParamTypeIndices(PlannerState& st, const std::vector<size_t>& indices, Type target) {
  for (size_t idx : indices) RecordParamIndex(st, idx, target, false);
}

bool IsQuotedStringLiteral(const BoundVal& v) {
  return v.literal_ast && v.literal_ast->kind == ExprKind::String && v.type.is_text();
}

// The type of values of which `typed` is that of all but the quoted literals. A quoted literal beside a
// number, a date or the like is one too: id = '5'. Beside text, or alone, it is text.
Type WithQuotedLiteral(const std::optional<Type>& typed, const BoundVal& quoted, Position pos) {
  if (!typed) return quoted.type;
  if (typed->is_duration()) return CommonSqlType(*typed, LengthOfText(*quoted.literal_ast, *typed).type, pos);
  if (typed->has_unit()) return TypeOfTime(*quoted.literal_ast, *typed);
  return QuotedStringCoercesTo(*typed) || IsNumeric(*typed) ? *typed : CommonSqlType(*typed, quoted.type, pos);
}

bool QuotedStringCoercesTo(const Type& t) {
  return t.is_date() || t.has_unit() || t.id() == TypeId::Decimal128 ||
         t == Type::Boolean || t.is_binary();
}

// `value`, an element of a list.
BoundVal ElementOf(const BoundVal& list, Expr value) {
  const auto type = list.type.value_field().type;
  auto open = PartOf(list.untyped_parts, "");
  // All elements are NULL without a type, so this one is too. The list can still fail, so it stays.
  if (HasNoType(open)) return {std::move(value), type, true, nullptr, open->params, list.has_param};
  return {std::move(value), type, false, nullptr, {}, list.has_param, type.is_nested() ? std::move(open) : nullptr};
}

// list[position], which counts from one, or from the end if it is negative. There is no element at 0.
static BoundVal ListItem(const BoundVal& list, int64_t position) {
  const auto index = position > 0 ? position - 1 : position < 0 ? position : std::numeric_limits<int64_t>::max();
  return ElementOf(list, list.expr.ListElement(index));
}

// The type that the values compared with this one can expect. None if it, or a part of it, takes its type from them.
static std::optional<Type> TypeForOthers(const BoundVal& v) {
  if (v.is_untyped_null || v.untyped_parts || IsQuotedStringLiteral(v)) return std::nullopt;
  return v.type;
}

// The parts that have no type in either of two values, once both have one type.
static std::shared_ptr<const Untyped> CommonUntyped(const BoundVal& a, const BoundVal& b, Position pos) {
  std::shared_ptr<const Untyped> parts;
  if (a.type.is_nested() || b.type.is_nested()) (void)CommonResultType(std::array<std::pair<const BoundVal*, Position>, 2>{{{&a, pos}, {&b, pos}}}, &parts);
  return parts;
}

// Two values that take each other's place, as in IF. Structs among them can have different fields.
static std::pair<BoundVal, BoundVal> UnifyValues(PlannerState& st, BoundVal a, BoundVal b, Position pos) {
  if (a.is_untyped_null && b.is_untyped_null) {
    st.types_depend = true;  // BindExpr does not see both sides of $1 IN (SELECT $2).
    const Type t = (HasUntypedParam(a) || HasUntypedParam(b)) ? PlaceholderType(st) : Type::Int32;
    return {{RewriteUntypedNullExpr(std::move(a.expr), t), t, false, a.literal_ast, {}, a.has_param},
            {RewriteUntypedNullExpr(std::move(b.expr), t), t, false, b.literal_ast, {}, b.has_param}};
  }
  const bool quoted_one = IsQuotedStringLiteral(a) || IsQuotedStringLiteral(b);
  const auto open = st.inferred_params && !quoted_one ? CommonUntyped(a, b, pos) : nullptr;
  if (a.is_untyped_null) return {CoerceTo(st, std::move(a), b.type, pos, open), std::move(b)};
  if (b.is_untyped_null) return {std::move(a), CoerceTo(st, std::move(b), a.type, pos, open)};
  if (a.type == b.type) {
    // That of a parameter can be a guess, which the other value proves right.
    for (const auto* value : {&a, &b}) RecordUntypedParams(st, value->untyped_parts, a.type, open);
    return {std::move(a), std::move(b)};
  }
  if (IsQuotedStringLiteral(a) != IsQuotedStringLiteral(b)) {
    auto& quoted = IsQuotedStringLiteral(a) ? a : b;
    const auto type = WithQuotedLiteral((IsQuotedStringLiteral(a) ? b : a).type, quoted, pos);
    return {CoerceTo(st, std::move(a), type, pos), CoerceTo(st, std::move(b), type, pos)};
  }
  // SQL integer literals meeting Decimal128 keep their own digit count (so COALESCE(d, 0)
  // and CASE ... ELSE 0 stay narrow instead of widening to 19 integer digits).
  if (a.type.id() == TypeId::Decimal128 && IsSqlIntegerLiteral(b.literal_ast)) {
    if (auto dt = IntegerOperandAsDecimal(b)) b = CoerceTo(st, std::move(b), *dt, pos);
  } else if (b.type.id() == TypeId::Decimal128 && IsSqlIntegerLiteral(a.literal_ast)) {
    if (auto dt = IntegerOperandAsDecimal(a)) a = CoerceTo(st, std::move(a), *dt, pos);
  }
  const std::array<std::pair<const BoundVal*, Position>, 2> both{{{&a, pos}, {&b, pos}}};
  const Type common = a.type.is_nested() && b.type.is_nested() ? *CommonResultType(both) : CommonSqlType(a.type, b.type, pos);
  return {CoerceTo(st, std::move(a), common, pos, open), CoerceTo(st, std::move(b), common, pos, open)};
}

// A list can hold structs with other fields than the first, and they get NULL there. But two structs that
// are compared should have the same fields. Another name is more likely a mistake than a difference.
void RequireSameFields(const Type& a, const Type& b, Position pos) {
  detail::CheckStack();
  if (a == b) return;
  if (a.is_list() && b.is_list()) return RequireSameFields(a.value_field().type, b.value_field().type, pos);
  if (a.id() == TypeId::kMap && b.id() == TypeId::kMap) {
    RequireSameFields(a.key_field().type, b.key_field().type, pos);
    return RequireSameFields(a.item_field().type, b.item_field().type, pos);
  }
  if (a.id() != TypeId::kStruct || b.id() != TypeId::kStruct) return;
  const auto check = [&](const Type& in, const Type& from, bool deeper) {
    for (const auto& field : from.fields()) {
      const auto same = std::ranges::find(in.fields(), detail::FoldAscii(field.name), [](const Field& f) { return detail::FoldAscii(f.name); });
      if (same == in.fields().end()) Fail(pos, "only one of the compared structs has a field '" + field.name + "'", ErrorCode::Type);
      if (deeper) RequireSameFields(same->type, field.type, pos);
    }
  };
  check(a, b, true);
  check(b, a, false);
}

// Two values that are compared.
std::pair<BoundVal, BoundVal> UnifyPair(PlannerState& st, BoundVal a, BoundVal b, Position pos);

// Whether a calculation has a length of time in it, or the difference of two times as its result.
bool IsAboutLengths(const std::string& op, const BoundVal& l, const BoundVal& r) {
  if ((l.type.is_duration() && !l.is_untyped_null) || (r.type.is_duration() && !r.is_untyped_null)) return true;
  const auto added = [](const BoundVal& a, const BoundVal& b) { return a.is_untyped_null && !b.is_untyped_null && b.type.id() == TypeId::Timestamp; };
  if (op == "+") return added(l, r) || added(r, l);  // Nothing else can be added to a timestamp.
  if (op != "-") return false;
  const auto time = [](const BoundVal& v) { return !v.is_untyped_null && (v.type.id() == TypeId::Timestamp || v.type.is_time()); };
  const auto fits = [&](const BoundVal& v) { return time(v) || v.is_untyped_null || v.type.is_date() || IsQuotedStringLiteral(v); };
  return (time(l) && fits(r)) || (time(r) && fits(l));
}

BoundVal BindLengths(PlannerState& st, const std::string& op, BoundVal l, BoundVal r, Position pos) {
  const auto open = [](const BoundVal& v) { return v.is_untyped_null || IsQuotedStringLiteral(v); };
  // What has no type gets the one that goes with the other side, and a text also a unit that holds all its digits.
  const auto give = [&](BoundVal& v, const Type& other) {
    // A length can be multiplied and divided by a number, but what is divided by a length is one, too.
    const bool scales = op == "*" || (op == "/" && &v == &r), quoted = IsQuotedStringLiteral(v);
    if (scales && other.is_duration()) v = CoerceTo(st, std::move(v), Type::Float64, pos);
    else if (op == "+" && other.id() == TypeId::Timestamp) v = CoerceTo(st, std::move(v), Type::Duration(other.unit()), pos);
    else if (quoted && other.is_duration()) v = LengthOfText(*v.literal_ast, other);
    else if (quoted && other.has_unit()) v = CoerceTo(st, std::move(v), TypeOfTime(*v.literal_ast, other), pos);
    else v = CoerceTo(st, std::move(v), other, pos);
  };
  if (open(l)) give(l, r.type);
  if (open(r)) give(r, l.type);
  // A timestamp without a zone is one of UTC beside another one.
  const auto stamp = [](const Type& type) { return type.id() == TypeId::Timestamp; };
  if (op == "-" && stamp(l.type) && stamp(r.type) && l.type.timezone().empty() != r.type.timezone().empty()) {
    auto& plain = l.type.timezone().empty() ? l : r;
    plain = CoerceTo(st, std::move(plain), Type::Timestamp(plain.type.unit(), (&plain == &l ? r : l).type.timezone()), pos);
  }
  const auto apply = [&](const Expr& a, const Expr& b) {
    return op == "+" ? a.Add(b) : op == "-" ? a.Subtract(b) : op == "*" ? a.Multiply(b) : op == "/" ? a.Divide(b) : op == "//" ? a.IntDivide(b) : a.Modulo(b);
  };
  try {  // The engine has the rules for the types.
    const auto type = detail::BindSelect(detail::BindInput({{{"l", l.type}, {"r", r.type}}, {}}), {apply(Col("l"), Col("r"))}).schema.fields.front().type;
    return {apply(l.expr, r.expr), type, false, nullptr, {}, l.has_param || r.has_param};
  } catch (const EngineError& error) {
    if (NamesPlace(error)) throw;
    Fail(pos, error.what(), error.code());
  }
}

// Two lengths of time with different units, or more of them, become seconds that hold every length, only to be compared. NULL is left
// as it is.
void CompareAsSeconds(PlannerState& st, std::span<BoundVal* const> values, Position pos) {
  ReadQuotedTimes(st, values, pos);
  const Type* first = nullptr;
  bool differ = false;
  for (const auto* value : values) {
    if (value->is_untyped_null) continue;
    if (!value->type.is_duration()) return;
    differ |= first && *first != value->type;
    if (!first) first = &value->type;
  }
  if (!differ) return;
  for (auto* value : values) {
    if (value->is_untyped_null) continue;
    *value = {value->expr.Cast(detail::kSecondsToCompare), detail::kSecondsToCompare, false, nullptr, {}, value->has_param};
  }
}

// For two sides of a comparison.
std::pair<BoundVal, BoundVal> UnifyPair(PlannerState& st, BoundVal a, BoundVal b, Position pos) {
  CompareAsSeconds(st, std::array{&a, &b}, pos);
  if (!a.is_untyped_null && !b.is_untyped_null) RequireSameFields(a.type, b.type, pos);
  return UnifyValues(st, std::move(a), std::move(b), pos);
}

// Comparison operands: decimals (and integers compared with decimals) keep their own
// precision and scale, because the engine compares mixed-scale decimals exactly and a
// shared type may need more than 38 digits.
std::pair<BoundVal, BoundVal> UnifyForCompare(PlannerState& st, BoundVal a, BoundVal b, Position pos) {
  if (!a.is_untyped_null && !b.is_untyped_null &&
      (a.type.id() == TypeId::Decimal128 || b.type.id() == TypeId::Decimal128)) {
    if (a.type.id() != TypeId::Decimal128) {
      if (auto dt = IntegerOperandAsDecimal(a)) a = CoerceTo(st, std::move(a), *dt, pos);
    } else if (b.type.id() != TypeId::Decimal128) {
      if (auto dt = IntegerOperandAsDecimal(b)) b = CoerceTo(st, std::move(b), *dt, pos);
    }
    if (a.type.id() == TypeId::Decimal128 && b.type.id() == TypeId::Decimal128) return {std::move(a), std::move(b)};
  }
  return UnifyPair(st, std::move(a), std::move(b), pos);
}

// Whether a list contains a value, or the item that a map has for a key. 2.5 is not equal to any integer and must not
// become one.
Expr FindIn(PlannerState& st, detail::Op op, const Expr& in, BoundVal value, const Type& type, Position pos) {
  const bool list = op == detail::Op::ListContains;
  const auto find = [&](const Expr& wanted) { return list ? in.ListContains(wanted) : in.MapGet(wanted); };
  const auto unknown = [&] { return list ? in.ListContains(std::nullopt) : in.MapGet(std::nullopt); };
  if (value.is_untyped_null) return find(CoerceTo(st, std::move(value), type, pos).expr);
  if (IsQuotedStringLiteral(value)) {
    BoundVal element{LitNull(type), type, false, nullptr};
    ReadQuotedTimes(st, std::array{&element, &value}, pos);
  }
  const auto time = [](const Type& t) { return t.is_date() || t.id() == TypeId::Timestamp; };
  const bool lengths = value.type.is_duration() && type.is_duration();
  const bool numbers = IsNumeric(value.type) && IsNumeric(type), integers = value.type.integer_bits() && type.integer_bits();
  if (integers && value.type != type) {
    NarrowComparisonLiterals({LitNull(type), type}, {&value, 1});
    return find(value.expr);  // Integers of any width can be compared.
  }
  // As in DuckDB, 0.1 is a FLOAT among those.
  const bool as_float = type == Type::Float32 && !value.type.is_floating();
  if (as_float || (!numbers && !lengths && !(time(value.type) && time(type)) && !(value.type.is_time() && type.is_time())))
    return find(CoerceTo(st, std::move(value), type, pos).expr);
  const auto own = numbers && type.id() == TypeId::Decimal128 ? IntegerOperandAsDecimal(value).value_or(value.type) : value.type;
  // Not for points in time: finer units reach less far, so that not every date is a timestamp in nanoseconds.
  const auto common = own != type && DecimalCommonFits(own, type) ? CommonSqlType(own, type, pos) : own;
  if (own == type || (numbers && common == type)) return find(CoerceTo(st, std::move(value), type, pos).expr);
  value = FoldConstantVal(st, std::move(value));
  const auto kind = [](const Expr& e) { return detail::ExprAccess::Get(e).op; };
  (void)CastTo(st, value, type, pos, true);  // An error if there is no such cast.
  if (kind(value.expr) == detail::Op::TypedNull) return unknown();
  // Each row decides whether the value has an equal of the other type. For a constant that is known now, but if several
  // numbers can be equal to it, all have to be compared.
  const auto several = [&] {
    if (value.type != Type::Float64 || type.is_floating()) return false;
    const auto number = std::bit_cast<double>(detail::ExprAccess::Get(value.expr).value);
    return std::abs(number) >= detail::EqualsSeveralFrom(type) && detail::IsInRange(number, type);
  };
  if (kind(value.expr) != detail::Op::Literal || several()) return detail::ExprAccess::FindValue(op, in, value.expr);
  const auto equal_in = [&](const Type& to) {
    auto same = CastTo(st, value, to, pos, true);
    same.expr = IfElse(CastTo(st, same, value.type, pos, true).expr.Equal(value.expr), same.expr, LitNull(to));
    return FoldConstantVal(st, std::move(same)).expr;
  };
  if (const auto same = equal_in(type); kind(same) == detail::Op::Literal) return find(same);
  // A DATE64 from Arrow can have a time of day, which the cast of a constant does not give.
  if (type == Type::Date64() || value.type == Type::Date64()) return detail::ExprAccess::FindValue(op, in, value.expr);
  // A decimal from Arrow can be larger than its type, and then it can also equal a constant that is.
  if (type.id() == TypeId::Decimal128 && kind(equal_in(Type::Decimal128(38, type.scale()))) == detail::Op::Literal)
    return detail::ExprAccess::FindValue(op, in, value.expr);
  return list ? IfElse(in.IsNull(), LitNull(Type::Boolean), Lit(false)) : unknown();
}

// MAP {'a': 1, 'b': 2}[key] is CASE key WHEN 'a' THEN 1 WHEN 'b' THEN 2 END, which compares blocks of rows and makes no
// map. Nothing if the keys could be wrong, if a value could fail, or if the keys have another type than `key`.
static std::optional<Expr> LookUpConstantKey(const BoundVal& map, const BoundVal& key) {
  using detail::Op;
  constexpr size_t kMost = 64;
  const auto& type = map.type.key_field().type;
  const auto& node = detail::ExprAccess::Get(map.expr);
  if (node.op != Op::MapPack || node.left->op != Op::ListPack || node.right->op != Op::ListPack || key.type != type || type.is_nested() || type.is_floating()) return {};
  const auto &keys = node.left->fields, &items = node.right->fields;
  if (keys.empty() || keys.size() > kMost || keys.size() != items.size()) return {};
  std::vector<Expr> when_then;
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto& own = *keys[i].second;
    const auto same = [&](const auto& other) { return other.second->value == own.value && other.second->decimal == own.decimal && other.second->name == own.name; };
    if (own.op != Op::Literal || std::any_of(keys.begin(), keys.begin() + static_cast<std::ptrdiff_t>(i), same)) return {};
    if (const auto item = items[i].second->op; item != Op::Literal && item != Op::TypedNull && item != Op::Column) return {};
    when_then.push_back(detail::ExprAccess::Share(keys[i].second));
    when_then.push_back(detail::ExprAccess::Share(items[i].second));
  }
  return detail::ExprAccess::SimpleCase(key.expr, std::move(when_then), LitNull(map.type.item_field().type));
}

// The item that a map has for a key.
static BoundVal MapItem(PlannerState& st, BoundVal map, BoundVal key, Position pos) {
  // Beside a number, true is 1 and false is 0. As a BOOLEAN, the number 2 would be true.
  if (map.type.key_field().type == Type::Boolean && IsNumeric(key.type) && !key.is_untyped_null) {
    const auto numbers = Type::Map(Type::Int8, map.type.item_field().type);
    map = CastTo(st, std::move(map), numbers, pos, false);
  }
  const auto &type = map.type.key_field().type, &item = map.type.item_field().type;
  if (!key.is_untyped_null) {
    // Keys that are written as numbers are BIGINT, which has all smaller integers.
    const bool widens = type == Type::Int64 && key.type.integer_bits() && key.type != Type::UInt64;
    if (const auto found = LookUpConstantKey(map, widens ? CoerceTo(st, key, type, pos) : key)) return {*found, item, false, nullptr};
  }
  return {FindIn(st, detail::Op::MapGet, map.expr, std::move(key), type, pos), item, false, nullptr};
}

// A list and a value, so that the elements and the value have one type in which they can be compared.
std::pair<BoundVal, BoundVal> UnifyWithElements(PlannerState& st, BoundVal list, BoundVal value, Position pos) {
  const bool open = list.is_untyped_null || HasNoType(PartOf(list.untyped_parts, ""));
  if (value.is_untyped_null && open && !st.settle_elements) {
    st.open_elements = true;
    RecordParamDefault(st, value, Type::Int32);
    if (list.is_untyped_null) {
      RecordParamDefault(st, list, Type::List(Type::Int32));
      list = {RewriteUntypedNullExpr(std::move(list.expr), Type::List(Type::Int32)), Type::List(Type::Int32), false, nullptr, {}, list.has_param};
    } else {
      RecordUntypedParams(st, list.untyped_parts, list.type, list.untyped_parts);
    }
    const Type guess = list.type.value_field().type;
    return {std::move(list), {RewriteUntypedNullExpr(std::move(value.expr), guess), guess, false, nullptr, {}, value.has_param}};
  }
  // The elements of NULL, [] and [NULL] have the type of the value.
  if (list.is_untyped_null || (open && !value.is_untyped_null))
    list = CoerceTo(st, std::move(list), Type::List(value.is_untyped_null ? Type::Int32 : value.type), pos);
  const Type type = list.type.value_field().type;
  BoundVal element{LitNull(type), type, false, nullptr, {}, false, PartOf(list.untyped_parts, "")};
  if (value.is_untyped_null) value = CoerceTo(st, std::move(value), type, pos);
  NarrowComparisonLiterals(element, {&value, 1});
  std::tie(value, element) = UnifyForCompare(st, std::move(value), std::move(element), pos);
  if (type.is_duration() && element.type != type)
    list = {list.expr.Cast(Type::List(element.type)), Type::List(element.type), false, nullptr, {}, list.has_param};
  if (element.type != type) list = CoerceTo(st, std::move(list), Type::List(element.type), pos);
  return {std::move(list), std::move(value)};
}

static Expr IsOneOf(PlannerState& st, BoundVal probe, std::vector<BoundVal> items, Position pos);

// value = ANY(list) for a list of constants, as the faster value IN (...). They have become elements of the list by now:
// [1, '1.5'] is [1, 2]. Nothing if there are others, or if the value and the elements have types that a list compares in
// another way. With `contains` it is list_contains(list, value), which finds no NULL and does not round.
static std::optional<Expr> InConstants(PlannerState& st, const BoundVal& value, const BoundVal& list, bool contains, Position pos) {
  if (list.is_untyped_null || value.is_untyped_null || HasNoType(PartOf(list.untyped_parts, "")) || (st.inferred_params && st.params.empty())) return {};
  const auto& node = detail::ExprAccess::Get(list.expr);
  const Type type = list.type.value_field().type;
  const bool numbers = IsNumeric(value.type) && IsNumeric(type) && (type != Type::Float32 || value.type.is_floating());
  const bool comparable = value.type == type || numbers || (value.type.is_text() && type.is_text()) || (value.type.is_binary() && type.is_binary());
  if (node.op != detail::Op::ListPack || node.fields.empty() || type.is_nested() || !comparable) return {};
  // Both compare a DOUBLE as DOUBLE. But FindIn() looks for the exact value of a FLOAT, and IN makes the constants a DOUBLE.
  // For whole numbers of up to 15 digits it is the same, but 0.3 as a FLOAT is in [0.3].
  const bool exact = contains && value.type == Type::Float32 && !type.is_floating();
  if (exact && type.id() == TypeId::Decimal128) return {};
  constexpr detail::Int128 kDigits = 1'000'000'000'000'000;
  std::vector<BoundVal> items;
  bool fit = value.type.integer_bits() && type.integer_bits();
  for (const auto& [_, field] : node.fields) {
    items.push_back(FoldConstantVal(st, {detail::ExprAccess::Share(field), type}));
    const auto& item = detail::ExprAccess::Get(items.back().expr);
    if (item.op == detail::Op::TypedNull && !contains) continue;
    if (item.op != detail::Op::Literal) return {};
    const auto number = type.id() == TypeId::Decimal128 ? item.decimal : type == Type::UInt64 ? detail::Int128{static_cast<uint64_t>(item.value)} : detail::Int128{item.value};
    if (exact && (number <= -kDigits || number >= kDigits)) return {};
    fit = fit && type != Type::UInt64 && detail::FitsInteger(item.value, value.type);
  }
  // Integers get the type of the value, so that a column is compared as it is stored.
  if (fit)
    for (auto& item : items) item = CoerceTo(st, std::move(item), value.type, pos);
  return IsOneOf(st, value, std::move(items), pos);
}

// Whether a list contains a value.
Expr FindInList(PlannerState& st, BoundVal list, BoundVal value, Position pos) {
  // As in MapItem().
  if (list.type.is_list() && list.type.value_field().type == Type::Boolean && IsNumeric(value.type) && !value.is_untyped_null) {
    const auto numbers = list.type.offset_width() == 8 ? Type::LargeList(Type::Int8) : Type::List(Type::Int8);
    list = CastTo(st, std::move(list), numbers, pos, false);
  }
  // IN does not know the answer if there is a NULL, but a list does not contain it.
  if (auto in = InConstants(st, value, list, true, pos)) return std::move(*in);
  const bool open = list.is_untyped_null || HasNoType(PartOf(list.untyped_parts, ""));
  if (!open && !list.type.value_field().type.is_nested())
    return FindIn(st, detail::Op::ListContains, list.expr, std::move(value), list.type.value_field().type, pos);
  std::tie(list, value) = UnifyWithElements(st, std::move(list), std::move(value), pos);
  return list.expr.ListContains(value.expr);
}

// value op ANY(list) and value op ALL(list), with the rules of a subquery that has the elements as its rows.
Expr CompareWithElements(PlannerState& st, BoundVal value, const std::string& op, bool all, BoundVal list, Position pos) {
  using enum detail::ExprAccess::Order;
  if (!list.is_untyped_null && !list.type.is_list()) Fail(pos, "ANY, SOME and ALL require a subquery or a list, got " + list.type.ToString(), ErrorCode::Type);
  if (op == (all ? "!=" : "="))
    if (auto in = InConstants(st, value, list, false, pos)) return all ? in->Not() : std::move(*in);
  std::tie(list, value) = UnifyWithElements(st, std::move(list), std::move(value), pos);
  const int64_t orders = op == "=" ? kSame : op == "!=" ? kBefore | kAfter : op == "<" ? kBefore : op == "<=" ? kBefore | kSame : op == ">" ? kAfter : kAfter | kSame;
  if (!all) return detail::ExprAccess::ListAny(list.expr, value.expr, orders);
  // All are in the order if none is in another one.
  return detail::ExprAccess::ListAny(list.expr, value.expr, (kBefore | kSame | kAfter) & ~orders).Not();
}

// A list of these values.
static BoundVal ListOf(PlannerState& st, std::vector<BoundVal> values, std::span<const Position> at) {
  std::vector<std::pair<const BoundVal*, Position>> refs;
  for (size_t i = 0; i < values.size(); ++i) refs.emplace_back(&values[i], at[i]);
  std::shared_ptr<const Untyped> item_parts;
  const auto common = CommonResultType(refs, &item_parts);
  auto untyped = std::make_shared<Untyped>();
  if (!common)
    for (const auto& value : values) CollectUntypedParams(value, untyped->params);
  const Type item = common.value_or(untyped->params.empty() ? Type::Int32 : PlaceholderType(st));
  std::vector<Expr> items;
  bool has_param = false;
  for (size_t i = 0; i < values.size(); ++i) {
    has_param |= values[i].has_param;
    if (values[i].is_untyped_null && HasUntypedParam(values[i])) st.types_depend = true;
    if (!common) RecordParamDefault(st, values[i], Type::Int32);
    items.push_back(common ? CoerceTo(st, std::move(values[i]), item, at[i], item_parts).expr
                           : RewriteUntypedNullExpr(std::move(values[i].expr), item));
  }
  if (!common) item_parts = std::move(untyped);
  return {ListPack(std::move(items)), Type::List(item), false, nullptr, {}, has_param, UntypedPart("", std::move(item_parts))};
}

// The elements of lists, one list after the other. A NULL list makes the result NULL, or has no elements.
static BoundVal JoinLists(PlannerState& st, std::vector<BoundVal> lists, std::span<const Position> at, const std::string& fn, bool skips_nulls) {
  std::vector<std::pair<const BoundVal*, Position>> values;
  for (size_t i = 0; i < lists.size(); ++i) {
    if (!lists[i].is_untyped_null && !lists[i].type.is_list()) Fail(at[i], fn + " joins lists only with lists, got " + lists[i].type.ToString(), ErrorCode::Type);
    values.emplace_back(&lists[i], at[i]);
  }
  std::shared_ptr<const Untyped> untyped;
  const auto type = CommonResultType(values, &untyped);
  if (!type) {
    // All are NULL without a type, and so is the result. But each one can still fail.
    BoundVal none = lists.front();
    std::vector<Expr> values;
    for (const auto& list : lists) {
      values.push_back(list.expr);
      // A parameter is a list if nothing else decides, so that a NULL can be bound to it.
      RecordParamDefault(st, list, Type::List(Type::Int32));
      CollectUntypedParams(list, none.untyped_params);
      none.has_param |= list.has_param;
    }
    if (values.size() > 1) none.expr = Coalesce(std::move(values));
    none.literal_ast = nullptr;
    return none;
  }
  std::optional<Expr> joined;
  bool has_param = false;
  for (size_t i = 0; i < lists.size(); ++i) {
    has_param |= lists[i].has_param;
    auto list = CoerceTo(st, std::move(lists[i]), *type, at[i], untyped).expr;
    joined = joined ? detail::ExprAccess::ListConcat(std::move(*joined), std::move(list), skips_nulls) : std::move(list);
  }
  if (lists.size() == 1) joined = detail::ExprAccess::ListConcat(std::move(*joined), LitNull(*type), skips_nulls);
  return {std::move(*joined), *type, false, nullptr, {}, has_param, std::move(untyped)};
}

namespace {

// Binds an argument that has to be a constant. Its subqueries are columns by now.
BoundVal BindConstant(PlannerState& st, const ExprAst& ast, const Type& type, const std::string& what) {
  const auto varies = [](const auto& self, const ExprAst& a) -> bool {
    return a.kind == ExprKind::Column || a.subquery ||
           std::ranges::any_of(a.args, [&](const ExprAst& child) { return self(self, child); });
  };
  if (varies(varies, ast)) Fail(ast.pos, what + " must be a constant");
  return BindExpr(st, ast, {}, nullptr, nullptr, type);
}

std::string BindSeparator(PlannerState& st, const ExprAst& ast, const std::string& fn) {
  const auto separator = BindConstant(st, ast, Type::Utf8, fn + " separator");
  if (separator.has_param && st.inferred_params && st.params.empty()) return ",";
  const auto& node = detail::ExprAccess::Get(separator.expr);
  if (separator.is_untyped_null || node.op != detail::Op::Literal || !separator.type.is_text())
    Fail(ast.pos, fn + " separator must be a constant string");
  return node.name;
}

// median, quantile_* and percentile_* over `value`, whose type is known. `integers` is its BoundVal::whole: what lies between two
// whole numbers can have a fraction. A declared DECIMAL keeps its type.
Expr BindQuantile(PlannerState& st, const ExprAst& ast, const std::string& fn, Expr value, bool integers) {
  using detail::QuantileFlags;
  const auto op = fn.ends_with("_cont") || fn == "median" ? detail::Op::QuantileCont : detail::Op::QuantileDisc;
  int64_t flags = (ast.flag ? QuantileFlags::kDistinct : 0) | (integers ? QuantileFlags::kWhole : 0);
  if (fn == "median") return detail::ExprAccess::Quantile(std::move(value), op, 5, 1, flags | QuantileFlags::kMedian);
  const auto& arg = ast.args[ast.order_flags.empty() ? 1 : 0];
  auto fraction = BindConstant(st, arg, Type::Float64, "a quantile");
  detail::Int128 numerator = 0;
  int scale = 0;
  if (!(fraction.has_param && st.inferred_params && st.params.empty())) {
    const auto& node = detail::ExprAccess::Get(fraction.expr);
    if (fraction.is_untyped_null || node.op == detail::Op::TypedNull) Fail(arg.pos, "a quantile must not be null");
    if (node.op != detail::Op::Literal) Fail(arg.pos, "a quantile must be a constant");
    if (node.type.id() == TypeId::Decimal128) {
      numerator = node.decimal;
      scale = node.type.scale();
    } else if (node.type.is_floating()) {
      const double number = detail::FloatValue(node.value, node.type);
      if (!(number >= -1 && number <= 1)) Fail(arg.pos, "a quantile must lie between -1 and 1");
      const detail::ExactFraction exact(std::fabs(number));
      numerator = number < 0 ? -exact.numerator : exact.numerator;
      scale = exact.scale;
    } else if (node.type.integer_bits()) {
      numerator = node.type == Type::UInt64 ? detail::Int128(static_cast<uint64_t>(node.value)) : detail::Int128(node.value);
    } else {
      Fail(arg.pos, "a quantile must be a number", ErrorCode::Type);
    }
  }
  const auto whole = detail::DecimalPower(scale);
  if (numerator < -whole || numerator > whole) Fail(arg.pos, "a quantile must lie between -1 and 1");
  if (fn.starts_with("percentile_") && numerator < 0) Fail(arg.pos, "a percentile must lie between 0 and 1");
  // As in DuckDB, a negative quantile counts from the largest value.
  if ((numerator < 0) != (ast.order_flags == "1" || ast.order_flags == "3")) flags |= QuantileFlags::kDescending;
  return detail::ExprAccess::Quantile(std::move(value), op, numerator < 0 ? -numerator : numerator, scale, flags);
}

BoundVal BindAggregateCall(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                           GroupEnv& group_env, std::optional<Type> expected_type = std::nullopt) {
  const std::string fn = detail::FoldAscii(ast.text);
  const std::string sig = AstSignature(ast);
  for (auto [at, last] = group_env.places.equal_range(sig); at != last; ++at) {
    if (const auto& existing = group_env.aggs[at->second]; AstStructurallyEqual(existing.ast, ast)) {
      st.CountPart(existing.whole);
      if (existing.untyped_null && st.inferred_params && st.params.empty()) {
        ++st.param_refs_seen;
        if (expected_type) {
          RecordParamTypeIndices(st, existing.untyped_params, *expected_type);
          return {LitNull(*expected_type), *expected_type, false, nullptr, {}, true};
        }
        return {Col(existing.physical), existing.result_type, true, nullptr, existing.untyped_params, true};
      }
      return {Col(existing.physical), existing.result_type, existing.untyped_null, nullptr, existing.untyped_params};
    }
  }
  if (!st.outer_scopes.empty()) RefuseOuterAggregate(st, ast, cols);
  // Suspend GroupEnv while binding aggregate arguments (disallow nested aggregates).
  GroupEnv nested_guard;
  nested_guard.active = false;
  const auto refuse_aggregates = [&](const ExprAst& in, const char* error) {
    if (!ContainsAggregate(in)) return;
    const auto refuse_outer = [&](auto& self, const ExprAst& e) -> void {
      if (IsAggregateCall(e)) return RefuseOuterAggregate(st, e, cols);
      ForEachPart(e, [&](const ExprAst& part) { self(self, part); });
    };
    if (!st.outer_scopes.empty()) refuse_outer(refuse_outer, in);
    Fail(in.pos, error);
  };
  // The result comes from one argument, which stands second in percentile_disc(0.5) WITHIN GROUP (ORDER BY x). The others
  // count, weigh or sort.
  const auto* value_at = ast.args.data() + (fn.starts_with("percentile_") ? 1 : 0);
  bool whole = false;
  auto bind_arg = [&](const ExprAst& a, std::optional<Type> expected = std::nullopt) -> BoundVal {
    if (ContainsWindow(a)) Fail(a.pos, "aggregate function calls cannot contain window function calls");
    refuse_aggregates(a, "nested aggregate functions are not allowed");
    auto value = BindExpr(st, a, cols, &nested_guard, nullptr, expected);
    if (&a == value_at) whole = value.whole;
    return value;
  };

  std::optional<Expr> filter_cond;
  if (ast.filter) {
    if (ContainsWindow(*ast.filter)) Fail(ast.filter->pos, "window function is not allowed in FILTER");
    refuse_aggregates(*ast.filter, "aggregate function not allowed in FILTER");
    auto fb = BindExpr(st, *ast.filter, cols, &nested_guard, nullptr, Type::Boolean);
    fb = CoerceTo(st, std::move(fb), Type::Boolean, ast.filter->pos);
    filter_cond = std::move(fb.expr);
  }

  if (ast.host_aggregate) {
    auto [call, type] = BindHostAggregate(st, ast, std::move(filter_cond), bind_arg);
    const std::string physical = st.FreshCol("__agg");
    group_env.places.emplace(sig, group_env.aggs.size());
    group_env.aggs.push_back({ast, physical, call.Alias(physical), type, false, false, {}, true});
    st.whole_parts = false;  // The host has declared the type.
    return {Col(physical), type, false, nullptr};
  }

  const bool quantile = IsQuantileName(fn), within_group = fn.starts_with("percentile_");
  if (within_group && ast.order_flags.empty()) Fail(ast.pos, fn + " requires WITHIN GROUP (ORDER BY ...)");
  if (within_group && ast.order_flags.size() > 1) Fail(ast.pos, fn + " takes one ORDER BY expression");
  if (quantile && !within_group && !ast.order_flags.empty())
    Fail(ast.pos, "ORDER BY is not supported for " + fn + ". Use percentile_cont or percentile_disc WITHIN GROUP",
         ErrorCode::NotImplemented);
  const bool first = fn == "first" || fn == "last" || (fn == "any_value" && !ast.order_flags.empty());
  const bool ordered = IsStringAggName(fn) || IsListAggName(fn) || first;
  const bool extreme = IsArgMaxName(fn) || IsArgMinName(fn);
  const size_t arguments = ast.args.size() - ast.order_flags.size();
  if (!within_group && !ordered && !extreme && !ast.order_flags.empty()) {
    // Floating-point numbers can round or overflow differently when they are added in another order.
    const bool moments = fn.starts_with("stddev") || fn.starts_with("var") || (IsPairName(fn) && !IsCountName(fn));
    if (moments || ((fn == "sum" || fn == "avg") && bind_arg(ast.args[0]).type.is_floating()))
      Fail(ast.pos, "ORDER BY is not supported for " + fn + " where it can change a floating-point result",
           ErrorCode::NotImplemented);
    // No other result depends on the order of the rows.
    ExprAst unordered = ast;
    for (size_t i = arguments; i < ast.args.size(); ++i) (void)bind_arg(ast.args[i]);
    unordered.args.resize(arguments);
    unordered.order_flags.clear();
    return BindAggregateCall(st, unordered, cols, group_env, expected_type);
  }

  // The one boolean argument, null where the filter excludes the row.
  const auto bind_condition = [&]() -> Expr {
    if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
    auto v = bind_arg(ast.args[0], Type::Boolean);
    const bool quoted_str = v.literal_ast && v.literal_ast->kind == ExprKind::String && v.type.is_text();
    if (v.is_untyped_null || (v.type != Type::Boolean && quoted_str)) {
      v = CoerceTo(st, std::move(v), Type::Boolean, ast.args[0].pos);
    } else if (v.type != Type::Boolean) {
      Fail(ast.args[0].pos, fn + " requires a boolean argument", ErrorCode::Type);
    }
    return filter_cond ? IfElse(*filter_cond, std::move(v.expr), LitNull(Type::Boolean)) : std::move(v.expr);
  };

  const auto bind_order = [&] {
    std::vector<detail::ExprAccess::OrderKey> order;
    for (size_t k = 0; k < ast.order_flags.size(); ++k) {
      auto key = bind_arg(ast.args[arguments + k]);
      if (key.is_untyped_null) key = DefaultUntypedNull(st, std::move(key), Type::Int32);
      // The last row is the first one in the opposite order.
      const int flags = (ast.order_flags[k] - '0') ^ (fn == "last" ? 3 : 0);
      order.push_back({std::move(key.expr), (flags & 1) != 0, (flags & 2) != 0});
    }
    return order;
  };

  Expr raw_agg = CountRows();
  Type result_type = Type::Int64;
  bool is_count = false;
  bool defer_type = false;
  std::vector<size_t> untyped_params;
  // An untyped argument that the aggregate returns takes its type from where the result is used.
  const auto type_returned = [&](BoundVal& v) {
    if (!v.is_untyped_null) return;
    defer_type = st.inferred_params && st.params.empty();
    if (defer_type) CollectUntypedParams(v, untyped_params);
    v = DefaultUntypedNull(st, std::move(v), Type::Int32);
  };

  if (fn == "count") {
    is_count = true;
    result_type = Type::Int64;
    if (ast.args.size() == 1 && ast.args[0].kind == ExprKind::Star) {
      if (ast.flag) Fail(ast.pos, "COUNT(DISTINCT *) is invalid");
      if (filter_cond) {
        raw_agg = IfElse(*filter_cond, Lit(int64_t{1}), LitNull(Type::Int64)).Count();
      } else {
        raw_agg = CountRows();
      }
    } else if (ast.args.size() == 1) {
      auto v = bind_arg(ast.args[0]);
      if (v.is_untyped_null) v = DefaultUntypedNull(st, std::move(v), Type::Int64);
      Expr inner = filter_cond ? IfElse(*filter_cond, std::move(v.expr), LitNull(v.type)) : std::move(v.expr);
      raw_agg = ast.flag ? inner.CountDistinct() : inner.Count();
    } else {
      Fail(ast.pos, "COUNT requires 1 argument");
    }
  } else if (IsCountIfName(fn)) {
    is_count = true;
    // The rows that count hold one distinct value.
    const auto counted = IfElse(bind_condition(), Lit(int64_t{1}), LitNull(Type::Int64));
    raw_agg = ast.flag ? counted.CountDistinct() : counted.Count();
  } else if (fn == "bool_and" || fn == "bool_or") {
    // Boolean min/max is idempotent, so DISTINCT produces the same result.
    const auto inner = bind_condition();
    raw_agg = (fn == "bool_and") ? inner.Min() : inner.Max();
    result_type = Type::Boolean;
  } else if (ordered) {
    const bool text = IsStringAggName(fn);
    if (fn == "last" && ast.order_flags.empty())
      Fail(ast.pos, "last() requires an ORDER BY, because rows have no order of their own", ErrorCode::NotImplemented);
    if (first && ast.flag) Fail(ast.pos, fn + "(DISTINCT ...) is not supported", ErrorCode::NotImplemented);
    if (arguments < 1 || arguments > (text ? 2 : 1))
      Fail(ast.pos, fn + (text ? " requires 1 or 2 arguments" : " requires 1 argument"));
    auto v = bind_arg(ast.args[0]);
    if (first) type_returned(v);
    if (v.is_untyped_null) v = DefaultUntypedNull(st, std::move(v), text ? Type(Type::Utf8) : Type(Type::Int32));
    if (text && !v.type.has_byte_offsets()) v = CoerceTo(st, std::move(v), Type::Utf8, ast.args[0].pos);
    std::string separator = ",";
    if (arguments == 2) separator = BindSeparator(st, ast.args[1], fn);
    auto order = bind_order();
    const auto op = first ? detail::Op::FirstKept : text ? detail::Op::StringAgg : detail::Op::ListAgg;
    raw_agg = detail::ExprAccess::OrderedAggregate(op, std::move(v.expr), std::move(order),
                                                   first ? fn : std::move(separator),
                                                   first ? fn == "any_value" : ast.flag, filter_cond, fn == "last");
    result_type = InferExprType(cols, raw_agg);
  } else if (extreme || IsPairName(fn)) {
    const bool pair = !extreme;
    if (arguments != 2)
      Fail(ast.pos, fn + " requires 2 arguments", extreme && arguments == 3 ? ErrorCode::NotImplemented : ErrorCode::Invalid);
    if (pair && ast.flag) Fail(ast.pos, fn + "(DISTINCT ...) is not supported", ErrorCode::NotImplemented);
    auto a = bind_arg(ast.args[0]), b = bind_arg(ast.args[1]);
    if (extreme) type_returned(a);
    for (auto* v : {&a, &b})
      if (v->is_untyped_null) *v = DefaultUntypedNull(st, std::move(*v), pair ? Type(Type::Float64) : Type(Type::Int32));
    if (pair) {
      raw_agg = detail::ExprAccess::PairAggregate(PairStatistic(fn), a.expr, b.expr, filter_cond);
      result_type = Type::Float64;
    } else {
      result_type = a.type;
      raw_agg = detail::ExprAccess::ArgExtreme(std::move(a.expr), std::move(b.expr), IsArgMaxName(fn), filter_cond, bind_order());
    }
    (void)InferExprType(cols, raw_agg);  // Reports arguments of the wrong type.
    if (fn == "regr_count") {
      // The other statistics need totals of the pairs. This one is a count of the rows with a pair.
      is_count = true;
      result_type = Type::Int64;
      auto pair_or_null = IfElse(a.expr.IsNotNull().And(b.expr.IsNotNull()), Lit(int64_t{1}), LitNull(Type::Int64));
      if (filter_cond) pair_or_null = IfElse(*filter_cond, std::move(pair_or_null), LitNull(Type::Int64));
      raw_agg = pair_or_null.Count();
    }
  } else {
    // Repeating a value changes neither its AND nor its OR.
    if (ast.flag && fn != "sum" && fn != "avg" && fn != "bit_and" && fn != "bit_or" && !quantile) {
      Fail(ast.pos, fn + "(DISTINCT ...) is not supported", ErrorCode::NotImplemented);
    }
    const size_t arity = quantile && fn != "median" ? 2 : 1;
    if (ast.args.size() != arity) Fail(ast.pos, fn + " requires " + std::to_string(arity) + " argument" + (arity > 1 ? "s" : ""));
    const auto& value_ast = ast.args[within_group ? 1 : 0];
    auto v = bind_arg(value_ast);
    KeepColumnType(st, v);
    if (v.is_untyped_null) {
      const bool numeric_agg = quantile || fn == "sum" || fn == "avg" || fn == "stddev" || fn == "stddev_samp" ||
                               fn == "stddev_pop" || fn == "var_samp" || fn == "variance" || fn == "var_pop";
      if (numeric_agg || IsBitwiseName(fn)) {
        v = CoerceTo(st, std::move(v), numeric_agg ? Type::Float64 : Type::Int64, value_ast.pos);
      } else {
        type_returned(v);
      }
    }
    Expr inner = filter_cond ? IfElse(*filter_cond, std::move(v.expr), LitNull(v.type)) : std::move(v.expr);
    if (quantile) raw_agg = BindQuantile(st, ast, fn, std::move(inner), whole);
    else if (fn == "sum") raw_agg = ast.flag ? detail::ExprAccess::SumDistinct(std::move(inner)) : inner.Sum();
    else if (fn == "avg") raw_agg = ast.flag ? detail::ExprAccess::AvgDistinct(std::move(inner)) : inner.Avg();
    else if (fn == "min") raw_agg = inner.Min();
    else if (fn == "max") raw_agg = inner.Max();
    else if (fn == "stddev" || fn == "stddev_samp") raw_agg = inner.StddevSamp();
    else if (fn == "stddev_pop") raw_agg = inner.StddevPop();
    else if (fn == "var_samp" || fn == "variance") raw_agg = inner.VarSamp();
    else if (fn == "var_pop") raw_agg = inner.VarPop();
    else if (fn == "any_value") raw_agg = inner.AnyValue();
    else if (fn == "bit_and") raw_agg = inner.BitAnd();
    else if (fn == "bit_or") raw_agg = inner.BitOr();
    else if (fn == "bit_xor") raw_agg = inner.BitXor();
    else Fail(ast.pos, "unsupported aggregate function: " + fn, ErrorCode::NotImplemented);

    // Infer exact Quixote reduction output type using BindSelect/BindGroupBy on input schema.
    const auto sc = ColumnsFor(cols, raw_agg);
    auto plan = ast.flag && !IsBitwiseName(fn) ? detail::BindGroupBy(detail::BindInput(sc), {}, {raw_agg})
                         : detail::BindSelect(detail::BindInput(sc), {raw_agg});
    result_type = plan.schema.fields.front().type;
  }

  std::string phys = st.FreshCol("__agg");
  group_env.places.emplace(sig, group_env.aggs.size());
  group_env.aggs.push_back({ast, phys, raw_agg.Alias(phys), result_type, is_count, defer_type, untyped_params, false, whole});
  st.whole_parts = whole;
  if (defer_type && expected_type) {
    RecordParamTypeIndices(st, untyped_params, *expected_type);
    return {LitNull(*expected_type), *expected_type, false, nullptr};
  }
  return {Col(phys), result_type, defer_type, nullptr, std::move(untyped_params)};
}

bool ContainsColumnRef(const detail::ExprNode& node) {
  if (node.op == detail::Op::Column) return true;
  if (node.left && ContainsColumnRef(*node.left)) return true;
  if (node.right && ContainsColumnRef(*node.right)) return true;
  if (node.otherwise && ContainsColumnRef(*node.otherwise)) return true;
  for (const auto& f : node.fields) {
    if (ContainsColumnRef(*f.second)) return true;
  }
  return false;
}

// A name or a number as in the query, or three dots for anything longer.
std::string WrittenAs(const ExprAst& ast) {
  if (ast.kind == ExprKind::Number) return ast.text;
  if (ast.kind == ExprKind::Unary && ast.text == "-" && ast.args[0].kind == ExprKind::Number) return "-" + ast.args[0].text;
  if (ast.kind != ExprKind::Column) return "...";
  const auto name = [](const std::string& text) {
    const bool plain = std::ranges::all_of(text, [](unsigned char c) { return std::isalnum(c) || c == '_'; });
    return plain ? text : '"' + text + '"';
  };
  return (ast.qualifier.empty() ? "" : name(ast.qualifier) + ".") + name(ast.text);
}

// Refuses to compare a column of texts with numbers, such as the `month` of a folder month=05: nobody can say whether '05' is meant as a
// text or as a number. The error has the comparison of the query as it would be for numbers. `first` is the value of the first operand
// of `ast`, and `others` are the values of the others.
QUIXOTE_OWN_FRAME void RefuseTextBesideNumber(const ExprAst& ast, const BoundVal& first, std::span<const BoundVal> others) {
  const auto is_text = [&](size_t i, const BoundVal& value) {
    return ast.args[i].kind == ExprKind::Column && ast.args[i].physical.empty() && !value.is_untyped_null && value.type.is_text();
  };
  const auto is_number = [](const BoundVal& value) { return !value.is_untyped_null && IsNumeric(value.type); };
  const auto refuse = [&](size_t i, std::span<const BoundVal> numbers, const std::string& before, const std::string& after) {
    const bool whole = std::ranges::all_of(numbers, [&](const BoundVal& value) { return !is_number(value) || value.type.integer_bits(); });
    const auto name = WrittenAs(ast.args[i]);
    const auto other = i ? first.type : std::ranges::find_if(numbers, is_number)->type;
    Fail(ast.pos,
         "incompatible SQL types: " + (i ? other : first.type).ToString() + " and " + (i ? others[0].type : other).ToString() + ". " + name +
             " is a text; to compare it as a number, write " + before + "CAST(" + name + " AS " +
             (whole ? "BIGINT" : "DOUBLE") + ")" + after,
         ErrorCode::Type);
  };
  if (is_text(0, first) && std::ranges::any_of(others, is_number)) {
    if (ast.kind == ExprKind::InList) {
      std::string list;
      for (size_t i = 1; i < ast.args.size() && i < 10; ++i) list += (i == 1 ? "" : ", ") + (i == 9 ? "..." : WrittenAs(ast.args[i]));
      refuse(0, others, "", (ast.flag ? " NOT IN (" : " IN (") + list + ")");
    }
    if (ast.kind == ExprKind::Between) refuse(0, others, "", std::string(ast.flag ? " NOT BETWEEN " : " BETWEEN ") + (ast.flag2 ? "SYMMETRIC " : "") + WrittenAs(ast.args[1]) + " AND " + WrittenAs(ast.args[2]));
    refuse(0, others, "", " " + ast.text + " " + WrittenAs(ast.args[1]));
  }
  if (others.size() == 1 && is_number(first) && is_text(1, others[0])) refuse(1, {&first, 1}, WrittenAs(ast.args[0]) + " " + ast.text + " ", "");
}

// Infers a comparison type across a probe and candidate list independently of candidate order,
// so preceding NULLs or quoted literals do not block a later typed DATE/TIMESTAMP/DECIMAL/BOOL.
// Returns nullopt when exact mixed-scale Decimal128 comparison is needed (no 38-digit common decimal).
std::optional<Type> UnifyComparisonList(PlannerState& st, BoundVal& probe, std::vector<BoundVal>& items, Position pos) {
  std::vector<BoundVal*> values{&probe};
  for (auto& item : items) values.push_back(&item);
  CompareAsSeconds(st, values, pos);
  std::vector<std::pair<const BoundVal*, Position>> all{{&probe, pos}};
  for (const auto& it : items) all.emplace_back(&it, pos);
  if (std::ranges::any_of(all, [](const auto& v) { return !v.first->is_untyped_null && v.first->type.is_nested(); })) {
    for (const auto& it : items)
      if (!it.is_untyped_null && !probe.is_untyped_null) RequireSameFields(probe.type, it.type, pos);
    const Type type = *CommonResultType(all);
    probe = CoerceTo(st, std::move(probe), type, pos);
    for (auto& it : items) it = CoerceTo(st, std::move(it), type, pos);
    return type;
  }
  std::optional<Type> typed;
  bool exact_decimals = false;
  bool any_float = false;
  auto consider = [&](const BoundVal& v, Position vpos) {
    if (v.is_untyped_null || IsQuotedStringLiteral(v)) return;
    any_float = any_float || v.type.is_floating();
    if (!typed) {
      typed = v.type;
    } else if (*typed != v.type) {
      if (!DecimalCommonFits(*typed, v.type)) {
        exact_decimals = true;
      } else if (!exact_decimals) {
        typed = CommonSqlType(*typed, v.type, vpos);
      }
    }
  };
  consider(probe, pos);
  for (const auto& it : items) consider(it, pos);
  if (exact_decimals && any_float) {
    exact_decimals = false;
    typed = Type::Float64;
  }
  const bool has_type = typed.has_value() || !probe.is_untyped_null ||
      std::any_of(items.begin(), items.end(), [](const BoundVal& it) { return !it.is_untyped_null; });
  if (!typed) {
    // Only quoted string literals and/or bare NULLs appeared.
    if (!probe.is_untyped_null) typed = probe.type;
    else {
      for (const auto& it : items) {
        if (!it.is_untyped_null) { typed = it.type; break; }
      }
    }
    typed = typed.value_or(Type::Int32);
  }
  auto check_quoted = [&](const BoundVal& v) {
    // With exact decimals, it is parsed as one below.
    if (IsQuotedStringLiteral(v) && !exact_decimals) (void)WithQuotedLiteral(typed, v, pos);
  };
  check_quoted(probe);
  for (const auto& it : items) check_quoted(it);

  if (exact_decimals) {
    auto as_decimal = [&](BoundVal v) -> BoundVal {
      if (v.is_untyped_null || v.type.id() == TypeId::Decimal128) return v;
      if (IsQuotedStringLiteral(v)) {
        auto lit = LitDecimal(v.literal_ast->text);
        const Type t = detail::ExprAccess::Get(lit).type;
        return {std::move(lit), t, false, nullptr};
      }
      if (auto dt = IntegerOperandAsDecimal(v)) return CoerceTo(st, std::move(v), *dt, pos);
      Fail(pos, "comparison mixes decimals with " + v.type.ToString(), ErrorCode::Type);
    };
    probe = as_decimal(std::move(probe));
    if (probe.is_untyped_null) probe = CoerceTo(st, std::move(probe), Type::Decimal128(38, 0), pos);
    for (auto& it : items) {
      it = as_decimal(std::move(it));
      if (it.is_untyped_null) it = CoerceTo(st, std::move(it), probe.type, pos);
    }
    return std::nullopt;
  }
  if (has_type) {
    probe = CoerceTo(st, std::move(probe), *typed, pos);
    for (auto& it : items) it = CoerceTo(st, std::move(it), *typed, pos);
  } else {
    probe = DefaultUntypedNull(st, std::move(probe), *typed);
    for (auto& it : items) it = DefaultUntypedNull(st, std::move(it), *typed);
  }
  return *typed;
}

// The value of a constant integer expression, or nullopt for NULL.
std::optional<int64_t> BindConstInt(PlannerState& st, const ExprAst& ast, const std::string& what) {
  auto given = BindExpr(st, ast, {}, nullptr, nullptr, Type::Int64);
  if (!given.is_untyped_null && !given.has_param && !given.type.integer_bits() && !(given.type.id() == TypeId::Decimal128 && IsWhole(given.type, given.whole)) &&
      !IsQuotedStringLiteral(given))
    Fail(ast.pos, what + " must be an integer, not " + given.type.ToString(), ErrorCode::Type);
  const auto value = CoerceTo(st, std::move(given), Type::Int64, ast.pos);
  if (st.inferred_params && st.params.empty() && value.has_param) return 1;
  const auto& node = detail::ExprAccess::Get(value.expr);
  if (node.op == detail::Op::TypedNull) return std::nullopt;
  if (node.op != detail::Op::Literal) Fail(ast.pos, what + " must be a constant integer");
  return node.value;
}

// The type with parts that can all be null, except for the keys of a map. These need no order any more either.
Type WithNullableParts(const Type& type) {
  detail::CheckStack();
  const auto part = [](Field field, bool nullable) {
    field.type = WithNullableParts(field.type);
    field.nullable = field.nullable || nullable;
    return field;
  };
  if (type.is_list()) {
    auto item = part(type.value_field(), true);
    return type.offset_width() == 8 ? Type::LargeList(std::move(item)) : Type::List(std::move(item));
  }
  if (type.id() == TypeId::kMap) return Type::Map(part(type.key_field(), false), part(type.item_field(), true));
  if (type.id() != TypeId::kStruct) return type;
  std::vector<Field> fields;
  for (const auto& field : type.fields()) fields.push_back(part(field, true));
  return Type::Struct(std::move(fields));
}

BoundVal BindWindowCall(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                        GroupEnv* group_env, std::vector<WindowBinding>& windows,
                        std::optional<Type> expected_type = std::nullopt) {
  const UnnestScope no_unnest(st, nullptr);
  const std::string fn = detail::FoldAscii(ast.text);
  const bool reads_row = fn == "first" || fn == "last" || fn == "first_value" || fn == "last_value" ||
                         fn == "nth_value" || fn == "lag" || fn == "lead";
  if (IsStringAggName(fn) || IsListAggName(fn) || fn.starts_with("percentile_"))
    Fail(ast.pos, "unsupported window function: " + fn, ErrorCode::NotImplemented);
  if (reads_row || !IsAggregateName(fn)) {
    if (ast.flag) Fail(ast.pos, "DISTINCT is not supported for the window function " + fn, ErrorCode::NotImplemented);
    if (ast.filter) Fail(ast.pos, "FILTER is not supported for the window function " + fn, ErrorCode::NotImplemented);
  }
  const bool ignore_nulls = ast.flag2;
  if (ignore_nulls && !reads_row) Fail(ast.pos, "IGNORE NULLS is not supported for the window function " + fn);
  std::optional<Expr> filter;
  if (ast.filter) {
    filter = CoerceTo(st, BindExpr(st, *ast.filter, cols, group_env, nullptr, Type::Boolean), Type::Boolean,
                      ast.filter->pos).expr;
  }
  const auto filtered = [&](BoundVal val) {
    return filter ? IfElse(*filter, std::move(val.expr), LitNull(val.type)) : std::move(val.expr);
  };

  Expr raw_win = RowNumber();
  std::optional<Expr> computed_default, has_row;  // Of lag and lead: a default that reads the row, and TRUE from the row that they read.
  Type result_type = Type::Int64;
  bool defer_type = false;
  std::vector<size_t> untyped_params;
  bool whole = false;  // The result comes from the first argument.

  if (fn == "percent_rank" || fn == "cume_dist" || fn == "ntile") {
    auto part_only_spec = [&]() {
      auto p = std::make_shared<WindowAst>();
      p->partition_by = ast.window->partition_by;
      return p;
    };
    auto push_win = [&](std::string_view tag, Expr expr, std::shared_ptr<WindowAst> spec) -> std::string {
      ExprAst synth;
      synth.kind = ExprKind::Call;
      synth.text = std::string("__synth_") + std::string(tag);
      synth.window = spec;
      const auto signature = std::hash<std::string>{}(AstSignature(synth));
      for (const auto& existing : windows) {
        if (existing.signature == signature && !existing.untyped_null && existing.result_type == Type::Int64 &&
            AstStructurallyEqual(existing.key_ast, synth)) {
          return existing.physical;
        }
      }
      std::string p = st.FreshCol("__win");
      windows.push_back({std::move(synth), signature, p, std::move(expr).Alias(p), Type::Int64, std::move(spec), false});
      return p;
    };
    if (fn == "percent_rank") {
      if (!ast.args.empty()) Fail(ast.pos, "percent_rank takes no arguments");
      const std::string n_phys = push_win("count_rows", CountRows(), part_only_spec());
      const std::string r_phys = push_win("rank", Rank(), ast.window);
      Expr denom = IfElse(Col(n_phys).LessEqual(Lit(int64_t{1})), Lit(int64_t{1}),
                          Col(n_phys).Subtract(Lit(int64_t{1})));
      Expr res = Col(r_phys).Subtract(Lit(int64_t{1})).Divide(std::move(denom));
      return {std::move(res), Type::Float64, false, nullptr};
    }
    if (fn == "cume_dist") {
      if (!ast.args.empty()) Fail(ast.pos, "cume_dist takes no arguments");
      // A frame changes nothing here, but what it says has to make sense.
      if (ast.window->frame && ast.window->frame->unit != WindowFrame::Unit::Range) (void)BindWindowFrame(st, *ast.window, cols, std::nullopt);
      const std::string n_phys = push_win("count_rows", CountRows(), part_only_spec());
      if (ast.window->order_by.empty()) {
        return {Col(n_phys).Divide(Col(n_phys)), Type::Float64, false, nullptr};
      }
      auto peer_spec = std::make_shared<WindowAst>();
      peer_spec->partition_by = ast.window->partition_by;
      peer_spec->order_by = ast.window->order_by;
      const std::string c_phys = push_win("count_rows", CountRows(), std::move(peer_spec));
      return {Col(c_phys).Divide(Col(n_phys)), Type::Float64, false, nullptr};
    }
    // ntile(k)
    if (ast.args.size() != 1) Fail(ast.pos, "ntile requires 1 argument");
    auto k_val = BindExpr(st, ast.args[0], cols, group_env, nullptr, Type::Int64);
    if (k_val.is_untyped_null || (k_val.type.integer_bits() && k_val.type != Type::UInt64) ||
        IsQuotedStringLiteral(k_val)) {
      k_val = CoerceTo(st, std::move(k_val), Type::Int64, ast.args[0].pos);
    } else {
      Fail(ast.args[0].pos, "ntile requires an integer argument, got " + k_val.type.ToString(), ErrorCode::Type);
    }
    const auto& k_node = detail::ExprAccess::Get(k_val.expr);
    if (!k_val.has_param && k_node.op == detail::Op::Literal && k_node.value <= 0) {
      Fail(ast.args[0].pos, "ntile argument must be greater than zero");
    }
    const std::string n_phys = push_win("count_rows", CountRows(), part_only_spec());
    const std::string r_phys = push_win("row_number", RowNumber(), ast.window);
    // For non-constant bucket counts, map k <= 0 to 0 so the division raises per evaluated row
    // while keeping NULL k as NULL.
    const bool constant = !k_val.has_param && k_node.op == detail::Op::Literal;
    Expr k = constant ? k_val.expr : IfElse(k_val.expr.LessEqual(Lit(int64_t{0})), Lit(int64_t{0}), k_val.expr);
    // The first n % k buckets have q + 1 rows and the others q. Counting in buckets of q + 1 rows is
    // right for the first ones and too low after them. Counting the others back from n % k rows
    // later in buckets of q is right for them and too low before. So the larger count is right.
    Expr row = Col(r_phys).Subtract(Lit(int64_t{1})), n = Col(n_phys), q = n.IntDivide(k);
    Expr res = Greatest({row.IntDivide(q.Add(Lit(int64_t{1}))),
                         row.Subtract(n.Modulo(k)).IntDivide(Greatest({q, Lit(int64_t{1})}))}).Add(Lit(int64_t{1}));
    return {std::move(res), Type::Int64, false, nullptr};
  }

  if (fn == "row_number" || fn == "rank" || fn == "dense_rank") {
    if (!ast.args.empty()) Fail(ast.pos, fn + " takes no arguments");
    if (fn == "row_number") raw_win = RowNumber();
    else if (fn == "rank") raw_win = Rank();
    else raw_win = DenseRank();
    result_type = Type::Int64;
  } else if (fn == "lag" || fn == "lead") {
    if (ast.args.empty() || ast.args.size() > 3) Fail(ast.pos, fn + " requires 1 to 3 arguments");
    auto val = BindExpr(st, ast.args[0], cols, group_env, nullptr, expected_type);
    whole = val.whole;
    int64_t offset = 1;
    if (ast.args.size() >= 2) {
      const auto constant = BindConstInt(st, ast.args[1], fn + " offset");
      if (!constant) Fail(ast.args[1].pos, fn + " offset must not be null");
      offset = *constant;
    }
    std::optional<Expr> fallback;
    if (ast.args.size() == 3) {
      auto fb = BindExpr(st, ast.args[2], cols, group_env, nullptr,
                         val.is_untyped_null ? expected_type : std::optional<Type>(val.type));
      if (!val.is_untyped_null) {
        // The result has the type of the value, as in DuckDB. But a default can have a NULL where no value has one, such as
        // in a list beside map_keys(m).
        if (val.type.is_nested() && !fb.is_untyped_null && fb.type != val.type) {
          const auto type = WithNullableParts(val.type);
          val = CoerceTo(st, std::move(val), type, ast.args[0].pos);
        }
        fb = CoerceTo(st, std::move(fb), val.type, ast.args[2].pos);
      } else if (!fb.is_untyped_null) {
        whole = fb.whole;
        val = CoerceTo(st, std::move(val), fb.type, ast.args[0].pos);
      } else if (expected_type) {
        val = CoerceTo(st, std::move(val), *expected_type, ast.args[0].pos);
        fb = CoerceTo(st, std::move(fb), *expected_type, ast.args[2].pos);
      } else {
        defer_type = st.inferred_params && st.params.empty();
        if (defer_type) {
          CollectUntypedParams(val, untyped_params);
          CollectUntypedParams(fb, untyped_params);
        }
        val = DefaultUntypedNull(st, std::move(val), Type::Int32);
        fb = DefaultUntypedNull(st, std::move(fb), Type::Int32);
      }
      const auto& fb_node = detail::ExprAccess::Get(fb.expr);
      if (fb_node.op == detail::Op::TypedNull) {
        fallback = std::nullopt;
      } else if (!ContainsColumnRef(fb_node) && !val.type.is_nested()) {
        fallback = FoldConstant(st.session, std::move(fb.expr), val.type);
      } else {
        computed_default = std::move(fb.expr);
      }
    } else if (val.is_untyped_null) {
      if (expected_type) {
        val = CoerceTo(st, std::move(val), *expected_type, ast.args[0].pos);
      } else {
        defer_type = st.inferred_params && st.params.empty();
        if (defer_type) CollectUntypedParams(val, untyped_params);
        val = DefaultUntypedNull(st, std::move(val), Type::Int32);
      }
    }
    // A negative offset looks the other way.
    const bool lag = (fn == "lag") == (offset >= 0);
    if (offset < 0) offset = NegateIntervalCount(offset, ast.args[1].pos);
    raw_win = lag ? val.expr.Lag(offset, fallback, ignore_nulls) : val.expr.Lead(offset, fallback, ignore_nulls);
    if (!offset) computed_default.reset();  // A row always finds itself, also with a NULL that IGNORE NULLS would pass over.
    if (computed_default) has_row = lag ? Lit(true).Lag(offset) : Lit(true).Lead(offset);
    result_type = val.type;
  } else if (reads_row) {
    const bool nth = fn == "nth_value";
    if (ast.args.size() != (nth ? 2 : 1)) Fail(ast.pos, fn + (nth ? " requires 2 arguments" : " requires 1 argument"));
    auto val = BindExpr(st, ast.args[0], cols, group_env, nullptr, expected_type);
    whole = val.whole;
    if (val.is_untyped_null && expected_type) {
      val = CoerceTo(st, std::move(val), *expected_type, ast.args[0].pos);
    } else if (val.is_untyped_null) {
      defer_type = st.inferred_params && st.params.empty();
      if (defer_type) CollectUntypedParams(val, untyped_params);
      val = DefaultUntypedNull(st, std::move(val), Type::Int32);
    }
    if (nth) {
      // No row has a position before the first, or a null one.
      const auto n = BindConstInt(st, ast.args[1], "nth_value position").value_or(0);
      raw_win = n < 1 ? LitNull(val.type).FirstValue() : val.expr.NthValue(n, ignore_nulls);
    } else {
      raw_win = fn.starts_with("first") ? val.expr.FirstValue(ignore_nulls) : val.expr.LastValue(ignore_nulls);
    }
  } else if (fn == "count") {
    if (ast.args.size() == 1 && ast.args[0].kind == ExprKind::Star) {
      if (ast.flag) Fail(ast.pos, "COUNT(DISTINCT *) is invalid");
      raw_win = filter ? filtered({Lit(int64_t{1}), Type::Int64}).Count() : CountRows();
    } else if (ast.args.size() == 1) {
      auto val = BindExpr(st, ast.args[0], cols, group_env, nullptr);
      if (val.is_untyped_null) val = DefaultUntypedNull(st, std::move(val), Type::Int64);
      auto value = filtered(std::move(val));
      raw_win = ast.flag ? value.CountDistinct() : value.Count();
    } else {
      Fail(ast.pos, "COUNT requires 1 argument");
    }
    result_type = Type::Int64;
  } else if (fn == "bool_and" || fn == "bool_or") {
    if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
    auto val = BindExpr(st, ast.args[0], cols, group_env, nullptr, Type::Boolean);
    if (val.is_untyped_null || (val.type != Type::Boolean && IsQuotedStringLiteral(val))) {
      val = CoerceTo(st, std::move(val), Type::Boolean, ast.args[0].pos);
    } else if (val.type != Type::Boolean) {
      Fail(ast.args[0].pos, fn + " requires a boolean argument", ErrorCode::Type);
    }
    auto value = filtered(std::move(val));
    raw_win = (fn == "bool_and") ? value.Min() : value.Max();
  } else if (IsQuantileName(fn)) {
    if (ast.flag) Fail(ast.pos, fn + "(DISTINCT ...) is not supported with OVER", ErrorCode::NotImplemented);
    const size_t arity = fn == "median" ? 1 : 2;
    if (ast.args.size() != arity) Fail(ast.pos, fn + " requires " + std::to_string(arity) + " argument" + (arity > 1 ? "s" : ""));
    auto val = BindExpr(st, ast.args[0], cols, group_env, nullptr);
    KeepColumnType(st, val);
    whole = val.whole;
    if (val.is_untyped_null) val = CoerceTo(st, std::move(val), Type::Float64, ast.args[0].pos);
    raw_win = BindQuantile(st, ast, fn, filtered(std::move(val)), whole);
  } else if (const bool extreme = IsArgMaxName(fn) || IsArgMinName(fn); extreme || IsPairName(fn)) {
    if (ast.args.size() != 2)
      Fail(ast.pos, fn + " requires 2 arguments", extreme && ast.args.size() == 3 ? ErrorCode::NotImplemented : ErrorCode::Invalid);
    if (ast.flag && !extreme) Fail(ast.pos, fn + "(DISTINCT ...) is not supported", ErrorCode::NotImplemented);
    auto a = BindExpr(st, ast.args[0], cols, group_env, nullptr, extreme ? expected_type : std::nullopt);
    auto b = BindExpr(st, ast.args[1], cols, group_env, nullptr);
    whole = extreme && a.whole;
    if (extreme && !expected_type) KeepColumnType(st, a);
    if (extreme && a.is_untyped_null) {
      if (expected_type) {
        a = CoerceTo(st, std::move(a), *expected_type, ast.args[0].pos);
      } else {
        defer_type = st.inferred_params && st.params.empty();
        if (defer_type) CollectUntypedParams(a, untyped_params);
      }
    }
    for (auto* v : {&a, &b})
      if (v->is_untyped_null) *v = DefaultUntypedNull(st, std::move(*v), extreme ? Type(Type::Int32) : Type(Type::Float64));
    // A row without one of the two does not count. Neither is computed for a row that the filter leaves out.
    const auto first = filtered(std::move(a)), second = filtered(std::move(b));
    if (extreme) raw_win = detail::ExprAccess::ArgExtreme(first, second, IsArgMaxName(fn));
    else if (IsCountName(fn)) raw_win = IfElse(first.IsNotNull().And(second.IsNotNull()), Lit(int64_t{1}), LitNull(Type::Int64)).Count();
    else raw_win = detail::ExprAccess::PairAggregate(PairStatistic(fn), first, second);
  } else if (IsAggregateName(fn)) {
    if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
    // Only a sum, average or count depends on how often a value occurs.
    const bool numeric_win = fn != "min" && fn != "max" && fn != "any_value";
    if (ast.flag && numeric_win && fn != "sum" && fn != "avg")
      Fail(ast.pos, fn + "(DISTINCT ...) is not supported", ErrorCode::NotImplemented);
    auto val = BindExpr(st, ast.args[0], cols, group_env, nullptr, numeric_win ? std::nullopt : expected_type);
    whole = val.whole;
    if (numeric_win || !expected_type) KeepColumnType(st, val);
    if (val.is_untyped_null) {
      if (numeric_win) {
        val = CoerceTo(st, std::move(val), Type::Float64, ast.args[0].pos);
      } else if (expected_type) {
        val = CoerceTo(st, std::move(val), *expected_type, ast.args[0].pos);
      } else {
        defer_type = st.inferred_params && st.params.empty();
        if (defer_type) CollectUntypedParams(val, untyped_params);
        val = DefaultUntypedNull(st, std::move(val), Type::Int32);
      }
    }
    auto value = filtered(std::move(val));
    if (fn == "sum") raw_win = ast.flag ? detail::ExprAccess::SumDistinct(std::move(value)) : value.Sum();
    else if (fn == "avg") raw_win = ast.flag ? detail::ExprAccess::AvgDistinct(std::move(value)) : value.Avg();
    else if (fn == "min") raw_win = value.Min();
    else if (fn == "max") raw_win = value.Max();
    else if (fn == "any_value") raw_win = value.AnyValue();
    else if (fn == "stddev_pop") raw_win = value.StddevPop();
    else if (fn == "var_pop") raw_win = value.VarPop();
    else if (fn == "variance" || fn == "var_samp") raw_win = value.VarSamp();
    else if (fn == "stddev" || fn == "stddev_samp") raw_win = value.StddevSamp();
    else Fail(ast.pos, "unsupported window function: " + fn, ErrorCode::NotImplemented);
  } else {
    Fail(ast.pos, "unsupported window function: " + fn, ErrorCode::NotImplemented);
  }

  // The column with the result of `raw`. A call that was written as `key` before has one already.
  const auto add = [&](const Expr& raw, ExprAst key) -> BoundVal {
    std::string phys = st.FreshCol("__win");
    Expr aliased = raw.Alias(phys);
    auto sc = ColumnsFor(cols, raw);
    if (group_env) {
      for (const auto& a : group_env->aggs) sc.fields.push_back({a.physical, a.result_type, !a.is_count, {}});
    }
    result_type = detail::BindWindow(detail::BindInput(sc), {}, {}, {aliased}).schema.fields.back().type;
    const auto signature = std::hash<std::string>{}(AstSignature(key));
    if (!defer_type) {
      for (const auto& existing : windows) {
        if (existing.signature == signature && !existing.untyped_null && existing.result_type == result_type && AstStructurallyEqual(existing.key_ast, key))
          return {Col(existing.physical), existing.result_type, false, nullptr};
      }
    }
    windows.push_back({std::move(key), signature, phys, std::move(aliased), result_type, ast.window, defer_type, whole});
    return {Col(phys), result_type, defer_type, nullptr, untyped_params};
  };
  st.whole_parts = whole;
  if (!computed_default) return add(raw_win, ast);
  // lag(x, n, y) is lag(x, n) where that row is there, and y of this row elsewhere. A window passes on a TRUE only from a row
  // that is there. With IGNORE NULLS, it finds no NULL.
  ExprAst key = ast;
  key.args.pop_back();
  auto value = add(raw_win, key);
  auto found = value.expr;
  if (!ignore_nulls) {
    key.args.front() = {};
    key.args.front().kind = ExprKind::Boolean;
    key.args.front().flag = true;
    found = add(*has_row, std::move(key)).expr;
  }
  value.expr = IfElse(found.IsNull(), std::move(*computed_default), std::move(value.expr));
  return value;
}

// A date at a time of the day.
BoundVal AtTime(BoundVal date, BoundVal time, Position pos) {
  // A DATE64 from outside can have a time of the day itself. Only its day counts here.
  if (date.type != Type::Date32) date = {date.expr.Cast(Type::Date32), Type::Date32, false, nullptr};
  const Type type = Type::Timestamp(time.type.unit() == TimeUnit::Nano ? TimeUnit::Nano : TimeUnit::Micro);
  auto since_midnight = time.expr.Subtract(LitTicks(0, time.type));
  return {SqlCast(std::move(date.expr), date.type, type, pos).Add(since_midnight.Cast(Type::Duration(type.unit()))), type, false, nullptr};
}

// current_date, current_timestamp and localtimestamp, which have no parentheses.
// Not if there are columns of that name, also if it is not clear which one is meant.
std::optional<BoundVal> StatementTime(const PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols) {
  if (ScopeHas(cols, ast)) return {};
  if (IsNiladicCurrentDate(ast)) return BoundVal{Lit(st.StatementDate()), Type::Date32, false, nullptr};
  if (!IsCurrentDateOrTimestamp(ast)) return {};
  const Type type = IsNiladicLocalTimestamp(ast) ? Type::TimestampUs() : Type::TimestampUtc();
  return BoundVal{LitTicks(st.statement.time_us, type), type, false, nullptr};
}

// One end of a frame as a signed literal offset, or unbounded.
FrameBound BindFrameBound(PlannerState& st, const FrameBoundAst& ast, WindowFrame::Unit unit,
                          const std::vector<ColumnRef>& cols, std::optional<Type> order_type) {
  if (ast.kind == FrameBoundAst::CurrentRow) return 0;
  if (!ast.offset) return std::nullopt;
  const bool preceding = ast.kind == FrameBoundAst::Preceding;
  const auto pos = ast.offset->pos;
  const auto check_sign = [&](bool negative) {
    if (negative) Fail(pos, "window frame offset must not be negative");
  };
  if (ast.offset->kind == ExprKind::Interval) {
    if (unit != WindowFrame::Unit::Range) Fail(pos, "an interval offset requires a RANGE frame", ErrorCode::Type);
    const auto count = ParseSqlInt64(ast.offset->extra, pos);
    check_sign(count < 0);
    return {preceding ? -count : count, NormalizeIntervalUnit(ast.offset->text, pos, "interval")};
  }
  const bool counts = unit != WindowFrame::Unit::Range;
  const bool numeric_key = order_type && (order_type->integer_bits() || order_type->is_floating() ||
                                          order_type->id() == TypeId::Decimal128);
  const Type expected = counts || !numeric_key ? Type(Type::Int64) : *order_type;
  auto offset = BindExpr(st, *ast.offset, cols, nullptr, nullptr, expected);
  if (counts && !offset.is_untyped_null && !offset.has_param && !IsNumeric(offset.type) && !IsQuotedStringLiteral(offset))
    Fail(pos, "the offset of a ROWS or GROUPS frame must be a number, not " + offset.type.ToString(), ErrorCode::Type);
  if (counts || offset.is_untyped_null) offset = CoerceTo(st, std::move(offset), expected, pos);
  if (st.inferred_params && st.params.empty() && offset.has_param) return 0;
  const auto& node = detail::ExprAccess::Get(offset.expr);
  if (node.op == detail::Op::TypedNull) Fail(pos, "window frame offset must not be null");
  if (node.op != detail::Op::Literal)
    Fail(pos, "window frame offsets must be constants", ErrorCode::NotImplemented);
  // Every integer type, signed or not, becomes a signed 64-bit or a decimal distance.
  if (node.type.is_floating()) {
    const double distance = detail::FloatValue(node.value, node.type);
    check_sign(!(distance >= 0));
    return node.type == Type::Float32 ? LitFloat32(static_cast<float>(preceding ? -distance : distance))
                                      : Lit(preceding ? -distance : distance);
  }
  const bool decimal = node.type.id() == TypeId::Decimal128;
  if (!decimal && !node.type.integer_bits())
    Fail(pos, "window frame offset must be a number or an interval", ErrorCode::Type);
  auto distance = decimal ? node.decimal
      : node.type == Type::UInt64 ? detail::Int128(static_cast<uint64_t>(node.value)) : detail::Int128(node.value);
  check_sign(distance < 0);
  if (preceding) distance = -distance;
  // Dates count whole days, and none are 2^63 apart.
  if (!decimal && !numeric_key) distance = std::clamp<detail::Int128>(distance, INT64_MIN, INT64_MAX);
  if (!decimal && distance >= INT64_MIN && distance <= INT64_MAX) return Lit(static_cast<int64_t>(distance));
  detail::ExprNode exact{detail::Op::Literal, {}, 0, decimal ? node.type : Type::Decimal128(38, 0)};
  exact.decimal = distance;
  return detail::ExprAccess::Make(std::move(exact));
}
}  // namespace

// Whether `probe` is one of `items`, or NULL if it is not and one of them is.
static Expr IsOneOf(PlannerState& st, BoundVal probe, std::vector<BoundVal> items, Position pos) {
  NarrowComparisonLiterals(probe, items);
  const auto type = UnifyComparisonList(st, probe, items, pos);
  if (type && type->has_unit())
    if (auto ticks = InTicks(probe.expr, *type, items)) return std::move(*ticks);
  // Prefer fast Expr::IsIn when all items are literals of a supported type.
  if (type && IsIsInSupportedType(*type)) {
    std::vector<InValue> values;
    for (const auto& item : items) {
      auto value = TryExprToInValue(item, *type);
      if (!value) break;
      values.push_back(std::move(*value));
    }
    if (values.size() == items.size()) return probe.expr.IsIn(std::move(values));
  }
  std::vector<Expr> exprs;
  for (auto& item : items) exprs.push_back(std::move(item.expr));
  return detail::ExprAccess::InExprs(std::move(probe.expr), std::move(exprs));
}

WindowFrame BindWindowFrame(PlannerState& st, const WindowAst& spec, const std::vector<ColumnRef>& cols,
                            std::optional<Type> order_type) {
  if (!spec.frame) return {};
  const auto& frame = *spec.frame;
  return {frame.unit, BindFrameBound(st, frame.start, frame.unit, cols, order_type),
          BindFrameBound(st, frame.end, frame.unit, cols, order_type), frame.exclude};
}

namespace {
// The column that has this physical name, or null. A SELECT mostly names the results of its aggregates one after the other, so the next one is
// tried first. To search all of them for each of thousands takes longer than the rest of the plan.
const ColumnRef* PhysicalIn(PlannerState& st, const std::vector<ColumnRef>& cols, const std::string& name) {
  for (const size_t at : {st.last_column + 1, st.last_column})
    if (at < cols.size() && cols[at].physical == name) return &cols[st.last_column = at];
  const auto found = std::ranges::find(cols, name, &ColumnRef::physical);
  if (found == cols.end()) return nullptr;
  st.last_column = found - cols.begin();
  return &*found;
}

BoundVal BindColumnRef(PlannerState& st, const ColumnRef& c, std::optional<Type> expected_type, Position pos = {}) {
  RequireReadable(c, pos);
  st.CountPart(c.whole);
  if (c.untyped_null && st.inferred_params && st.params.empty()) {
    ++st.param_refs_seen;
    if (expected_type) {
      RecordParamTypeIndices(st, c.untyped_params, *expected_type);
      return {LitNull(*expected_type), *expected_type, false, nullptr, {}, true};
    }
    return {Col(c.physical), c.type, true, nullptr, c.untyped_params, true};
  }
  // A column that is a bare NULL takes the type of what it meets, as the NULL itself does.
  BoundVal value{c.untyped_null && !c.plain_null ? BareNullOf(c) : Col(c.physical), c.type, c.untyped_null, nullptr};
  value.null_column = c.untyped_null;
  return value;
}

BoundVal BindGroupKeyRef(PlannerState& st, const GroupEnv::GroupKeyEntry& gk, std::optional<Type> expected_type) {
  st.CountPart(gk.whole);
  if (gk.untyped_null && st.inferred_params && st.params.empty()) {
    ++st.param_refs_seen;
    if (expected_type) {
      RecordParamTypeIndices(st, gk.untyped_params, *expected_type);
      return {LitNull(*expected_type), *expected_type, false, nullptr, {}, true};
    }
    return {Col(gk.physical), gk.type, true, nullptr, gk.untyped_params, true};
  }
  ColumnRef key;
  key.physical = gk.physical;
  key.type = gk.type;
  key.untyped_null = gk.untyped_null;
  key.whole = gk.whole;
  return BindColumnRef(st, key, expected_type);
}

BoundVal BindExprNode(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                      GroupEnv* group_env, std::vector<WindowBinding>* windows,
                      std::optional<Type> expected_type);

}  // namespace

void RefuseUnsupportedCall(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols) {
  // Calls of the host have their own checks. Binding one here would blame the wrong thing.
  if (ast.kind != ExprKind::Call || HasHostCall(st, ast)) return;
  std::exception_ptr unsupported;  // thrown on after the handler, as in WithCleanup: calls nest
  try {
    std::vector<WindowBinding> windows;
    (void)BindExpr(st, ast, cols, nullptr, &windows);
  } catch (const EngineError& error) {
    if (error.code() == ErrorCode::NotImplemented) unsupported = std::current_exception();
  }
  if (unsupported) std::rethrow_exception(std::move(unsupported));
}

bool IsWhole(const Type& type, bool whole) {
  if (type.id() == TypeId::Decimal128) return whole && type.scale() == 0;
  if (!type.is_nested() || whole) return !type.is_floating();
  detail::CheckStack();
  if (type.is_list()) return IsWhole(type.value_field().type, false);
  if (type.id() == TypeId::kMap) return IsWhole(type.key_field().type, false) && IsWhole(type.item_field().type, false);
  return std::ranges::all_of(type.fields(), [](const Field& field) { return IsWhole(field.type, false); });
}

BoundVal BindExpr(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                  GroupEnv* group_env, std::vector<WindowBinding>* windows,
                  std::optional<Type> expected_type) {
  detail::CheckStack(ast.nesting);
  const detail::PlaceScope here(PlaceOf(ast.pos));
  const uint64_t refs_before = st.param_refs_seen;
  // What a value is made of says whether it is whole. After an error, the value around this one is in doubt.
  struct Parts {
    PlannerState& st;
    const std::optional<bool> others = std::exchange(st.whole_parts, std::nullopt);
    bool whole = false;
    ~Parts() {
      st.whole_parts = others;
      st.CountPart(whole);
    }
  } parts{st};
  auto val = BindExprNode(st, ast, cols, group_env, windows, expected_type);
  if (st.inferred_params && st.params.empty() && st.param_refs_seen != refs_before) {
    val.has_param = true;
    if (st.param_refs_seen - refs_before > 1 && ast.text != "and" && ast.text != "or" && ast.text != "not") st.types_depend = true;
  }
  val = FoldConstantVal(st, std::move(val));
  const bool declared = ast.kind == ExprKind::Cast || ast.kind == ExprKind::Decimal || ast.kind == ExprKind::Param ||
                        (ast.kind == ExprKind::Number && ast.flag);  // `5.` is a DECIMAL.
  const bool open = val.is_untyped_null || val.untyped_parts || ast.kind == ExprKind::Null;  // NULL and [] fit to any.
  val.whole = parts.whole = IsWhole(val.type, st.whole_parts.value_or(open) && !declared);
  return val;
}

Expr FoldBalanced(std::vector<Expr> terms, Expr (Expr::*join)(Expr) const) {
  auto build = [&](auto& self, size_t lo, size_t hi) -> Expr {
    if (lo + 1 == hi) return std::move(terms[lo]);
    const size_t mid = lo + (hi - lo) / 2;
    Expr l = self(self, lo, mid);
    Expr r = self(self, mid, hi);
    return (l.*join)(std::move(r));
  };
  return build(build, 0, terms.size());
}

namespace {

// list[index], which counts from one, or from the end if it is negative.
BoundVal BindListElement(PlannerState& st, const BoundVal& list, const ExprAst& index, const std::vector<ColumnRef>& cols,
                         GroupEnv* group_env, std::vector<WindowBinding>* windows) {
  const Expr at = BindStringPosition(st, index, cols, group_env, windows);
  const auto& node = detail::ExprAccess::Get(at);
  if (node.op == detail::Op::Literal && node.type != Type::UInt64) return ListItem(list, node.value);
  auto one = list;
  one.expr = detail::ExprAccess::SliceAt(list.expr, at);
  return ListItem(one, 1);
}

// list_max(l) and the like, list_aggregate(l, 'max') and array_to_string(l, ','), or nothing for any other function.
std::optional<BoundVal> BindListAggregate(PlannerState& st, const std::string& fn, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                                          GroupEnv* group_env, std::vector<WindowBinding>* windows) {
  using detail::Op;
  const bool to_text = fn == "array_to_string";
  const bool by_name = fn == "list_aggregate" || fn == "list_aggr" || fn == "array_aggregate" || fn == "array_aggr" || fn == "aggregate";
  std::string name = to_text ? "string_agg" : !by_name && fn.starts_with("list_") ? fn.substr(5) : "";
  const auto know = [&]() -> std::optional<Op> {
    if (name == "count") return Op::Count;
    if (name == "sum") return Op::Sum;
    if (name == "avg" || (by_name && name == "mean")) return Op::Avg;
    if (name == "min" || name == "bool_and") return Op::Min;
    if (name == "max" || name == "bool_or") return Op::Max;
    if (name == "any_value") return Op::AnyValue;
    if (name == "first") return Op::FirstValue;
    if (name == "last") return Op::LastValue;
    if (IsStringAggName(name) && (by_name || name == "string_agg")) return Op::StringAgg;
    return std::nullopt;
  };
  auto aggregate = know();
  const auto refuse = [&](Position at, const std::string& what) {
    Fail(at, fn + what + "; a subquery takes any aggregate, as in (SELECT median(x) FROM unnest(l) AS u(x))", ErrorCode::NotImplemented);
  };
  // The other aggregates of DuckDB. A program can register functions with these names.
  if (!aggregate && (IsAggregateName(name) || name == "mode" || name == "product" || name == "histogram")) {
    st.unknown_function = true;
    refuse(ast.pos, " is not supported");
  }
  if (!aggregate && !by_name) return std::nullopt;

  const size_t least = by_name || to_text ? 2 : 1;
  if (by_name && ast.args.size() >= 2) {
    name = detail::FoldAscii(RequireConstString(ast.args[1], "the aggregate of " + fn));
    aggregate = know();
    if (!aggregate) refuse(ast.args[1].pos, " has no aggregate '" + name + "'");
  }
  if (ast.args.size() < least || ast.args.size() > (by_name && aggregate == Op::StringAgg ? 3 : least))
    Fail(ast.pos, fn + (by_name ? " requires a list and the name of an aggregate" : to_text ? " requires a list and a separator" : " requires 1 argument"));

  const bool text = aggregate == Op::StringAgg, truth = name == "bool_and" || name == "bool_or";
  const auto pos = ast.args[0].pos;
  auto list = BindExpr(st, ast.args[0], cols, group_env, windows);
  const bool bare = list.is_untyped_null || (list.type.is_list() && HasNoType(PartOf(list.untyped_parts, "")));
  if (!list.is_untyped_null && !list.type.is_list()) Fail(pos, fn + " requires a list, got " + list.type.ToString(), ErrorCode::Type);
  if (list.is_untyped_null || (bare && (text || truth))) {
    list = CoerceTo(st, std::move(list), Type::List(text ? Type::Utf8 : truth ? Type::Boolean : Type::Int32), pos);
    // The elements of a bare NULL still take their type from what they meet, as those of [] do.
    if (!text && !truth) list.untyped_parts = UntypedPart("", std::make_shared<Untyped>());
  }
  if (aggregate == Op::FirstValue || aggregate == Op::LastValue) return ListItem(list, aggregate == Op::FirstValue ? 1 : -1);

  const auto item = list.type.value_field().type;
  if (truth && item != Type::Boolean) Fail(pos, fn + " requires a list of booleans, got " + list.type.ToString(), ErrorCode::Type);
  std::string separator = ",";
  if (text) {
    if (ast.args.size() > 2 || to_text) separator = BindSeparator(st, ast.args[by_name ? 2 : 1], fn);
    if (to_text ? !item.is_text() : !item.has_byte_offsets()) list = CastTo(st, std::move(list), Type::List(Type::Utf8), pos, false);
  }
  auto value = detail::ExprAccess::ListReduce(list.expr, *aggregate, text ? std::move(separator) : "", to_text);
  if (aggregate == Op::Min || aggregate == Op::Max || aggregate == Op::AnyValue) return ElementOf(list, std::move(value));
  if ((*aggregate == Op::Sum || *aggregate == Op::Avg) && !IsNumeric(item) && !item.is_duration() && (*aggregate == Op::Avg || item != Type::Boolean))
    Fail(pos, fn + " requires a list of numbers or lengths of time, got " + list.type.ToString(), ErrorCode::Type);
  return BoundVal{std::move(value), text ? Type(list.type.value_field().type) : detail::AggregateType(*aggregate, item), false, nullptr, {}, list.has_param};
}

// Functions that make a new list, or that compare two, or nothing for any other function.
std::optional<BoundVal> BindListOrder(PlannerState& st, const std::string& fn, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                                      GroupEnv* group_env, std::vector<WindowBinding>* windows) {
  const auto is = [&](std::string_view name) { return fn == name || (fn.starts_with("array_") && name.starts_with("list_") && fn.substr(6) == name.substr(5)); };
  const bool sorts = is("list_sort"), sorts_back = is("list_reverse_sort"), flattens = fn == "flatten";
  const bool once = is("list_distinct"), counts = is("list_unique"), reverses = is("list_reverse");
  const bool any = is("list_has_any"), all = is("list_has_all"), share = is("list_intersect");
  if (!(sorts || sorts_back || flattens || once || counts || reverses || any || all || share)) return std::nullopt;

  const bool two = any || all || share;
  const size_t most = two ? 2 : sorts ? 3 : sorts_back ? 2 : 1;
  if (ast.args.size() < (two ? 2 : 1) || ast.args.size() > most)
    Fail(ast.pos, fn + (two ? " requires 2 lists" : most == 1 ? " requires 1 argument" : " requires a list and the order"));
  std::vector<BoundVal> lists;
  for (size_t i = 0; i < (two ? 2 : 1); ++i) {
    lists.push_back(BindExpr(st, ast.args[i], cols, group_env, windows));
    if (!lists[i].is_untyped_null && !lists[i].type.is_list()) Fail(ast.args[i].pos, fn + " requires a list, got " + lists[i].type.ToString(), ErrorCode::Type);
  }
  // Until it meets a type, a NULL or [] is a list of integers, and its elements still take their type from what they meet.
  const auto open = [&](BoundVal list, Type type, std::shared_ptr<const Untyped> untyped, Position pos) {
    list = CoerceTo(st, std::move(list), std::move(type), pos);
    list.untyped_parts = UntypedPart("", std::move(untyped));
    return list;
  };
  if (two) {
    if (!lists[0].is_untyped_null && !lists[1].is_untyped_null) RequireSameFields(lists[0].type, lists[1].type, ast.args[1].pos);
    for (size_t i = 0; i < 2; ++i) if (lists[i].is_untyped_null) lists[i] = open(std::move(lists[i]), Type::List(Type::Int32), std::make_shared<Untyped>(), ast.args[i].pos);
    std::vector<std::pair<const BoundVal*, Position>> values;
    for (size_t i = 0; i < 2; ++i) values.emplace_back(&lists[i], ast.args[i].pos);
    std::shared_ptr<const Untyped> untyped;
    const auto type = CommonResultType(values, &untyped).value_or(Type::List(Type::Int32));
    const bool has_param = lists[0].has_param || lists[1].has_param;
    for (size_t i = 0; i < 2; ++i) lists[i] = CoerceTo(st, std::move(lists[i]), type, ast.args[i].pos);
    auto value = detail::ExprAccess::ListMeet(lists[0].expr, lists[1].expr, any ? detail::kFirstHasAny : all ? detail::kFirstHasAll : detail::kListsShare);
    if (share) return BoundVal{std::move(value), type, false, nullptr, {}, has_param, std::move(untyped)};
    return BoundVal{std::move(value), Type::Boolean, false, nullptr, {}, has_param};
  }

  auto& list = lists.front();
  if (flattens) {
    if (list.is_untyped_null || HasNoType(PartOf(list.untyped_parts, "")))
      list = open(std::move(list), Type::List(Type::List(Type::Int32)), UntypedPart("", std::make_shared<Untyped>()), ast.args[0].pos);
    const auto item = list.type.value_field().type;
    if (!item.is_list()) Fail(ast.args[0].pos, "flatten requires a list of lists, got " + list.type.ToString(), ErrorCode::Type);
    return BoundVal{detail::ExprAccess::ListFlatten(list.expr), item, false, nullptr, {}, list.has_param, PartOf(list.untyped_parts, "")};
  }
  if (list.is_untyped_null) list = open(std::move(list), Type::List(Type::Int32), std::make_shared<Untyped>(), ast.args[0].pos);
  int64_t orders = once || counts ? detail::kListOnce : reverses ? detail::kListReverses : detail::kListSorts;
  if (sorts_back) orders |= detail::kListDescends;
  const auto word = [&](size_t i, std::string_view plain, std::string_view other) {
    const auto text = detail::FoldAscii(RequireConstString(ast.args[i], fn + " order"));
    if (text != plain && text != other) Fail(ast.args[i].pos, fn + " takes '" + std::string(plain) + "' or '" + std::string(other) + "' here, got '" + text + "'");
    return text == other;
  };
  if (sorts && ast.args.size() > 1 && word(1, "asc", "desc")) orders |= detail::kListDescends;
  if (const size_t nulls = sorts ? 2 : 1; (sorts || sorts_back) && ast.args.size() > nulls && word(nulls, "nulls last", "nulls first")) orders |= detail::kListNullsFirst;
  auto ordered = detail::ExprAccess::ListOrder(list.expr, orders);
  if (counts) return BoundVal{ordered.ListLength(), Type::Int64, false, nullptr, {}, list.has_param};
  return BoundVal{std::move(ordered), list.type, false, nullptr, {}, list.has_param, list.untyped_parts};
}

// Vector inner product, distance, cosine similarity/distance, and L2 norm on numeric lists.
std::optional<BoundVal> BindListVector(PlannerState& st, const std::string& fn, const ExprAst& ast,
                                       const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                                       std::vector<WindowBinding>* windows) {
  const auto match = [&](std::string_view suffix) {
    return (fn.starts_with("list_") && fn.substr(5) == suffix) ||
           (fn.starts_with("array_") && fn.substr(6) == suffix);
  };
  std::optional<detail::ListVectorOp> op;
  if (match("inner_product") || match("dot_product")) op = detail::kVecInnerProduct;
  else if (match("negative_inner_product") || match("negative_dot_product")) op = detail::kVecNegativeInnerProduct;
  else if (match("cosine_similarity")) op = detail::kVecCosineSimilarity;
  else if (match("cosine_distance")) op = detail::kVecCosineDistance;
  else if (match("distance")) op = detail::kVecDistance;
  else if (match("norm")) op = detail::kVecNorm;
  if (!op) return std::nullopt;

  const bool unary = (*op == detail::kVecNorm);
  const size_t expected = unary ? 1 : 2;
  if (ast.args.size() != expected) {
    Fail(ast.pos, fn + (unary ? " requires 1 list" : " requires 2 lists"));
  }

  std::vector<BoundVal> lists;
  lists.reserve(expected);
  bool has_double = false;
  bool has_float = false;
  bool has_param = false;
  for (size_t i = 0; i < expected; ++i) {
    auto arg = BindExpr(st, ast.args[i], cols, group_env, windows);
    has_param = has_param || arg.has_param;
    if (!arg.is_untyped_null) {
      if (!arg.type.is_list()) Fail(ast.args[i].pos, fn + " requires a list, got " + arg.type.ToString(), ErrorCode::Type);
      const bool open_elem = HasNoType(PartOf(arg.untyped_parts, ""));
      if (!open_elem) {
        const auto& item = arg.type.value_field().type;
        if (!IsNumeric(item)) Fail(ast.args[i].pos, fn + " requires a list of numbers, got " + arg.type.ToString(), ErrorCode::Type);
        if (item == Type::Float64) has_double = true;
        else if (item == Type::Float32) has_float = true;
      }
    }
    lists.push_back(std::move(arg));
  }

  // Matches DuckDB: FLOAT[] stays FLOAT (including with integer/decimal/empty/NULL literals),
  // DOUBLE[] promotes to DOUBLE, and integer/decimal/empty/NULL-only calls use DOUBLE.
  const Type target = has_double ? Type::Float64 : has_float ? Type::Float32 : Type::Float64;
  for (size_t i = 0; i < expected; ++i) {
    const auto pos = ast.args[i].pos;
    if (lists[i].is_untyped_null) {
      lists[i] = CoerceTo(st, std::move(lists[i]), Type::List(target), pos);
    } else if (HasNoType(PartOf(lists[i].untyped_parts, "")) || lists[i].type.value_field().type != target) {
      const Type dst = lists[i].type.offset_width() == 8 ? Type::LargeList(target) : Type::List(target);
      lists[i] = CastTo(st, std::move(lists[i]), dst, pos, false);
    }
  }

  auto expr = unary ? detail::ExprAccess::ListVector(std::move(lists[0].expr), *op)
                    : detail::ExprAccess::ListVector(std::move(lists[0].expr), std::move(lists[1].expr), *op);
  return BoundVal{std::move(expr), target, false, nullptr, {}, has_param};
}

// list_zip(a, b, ...): the first elements of all lists in one struct, then the second ones, and so on.
BoundVal BindListZip(PlannerState& st, const std::string& fn, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                     GroupEnv* group_env, std::vector<WindowBinding>* windows) {
  auto count = ast.args.size();
  bool shortest = false;
  if (count && ast.args.back().kind == ExprKind::Boolean) shortest = ast.args[--count].flag;
  if (!count) Fail(ast.pos, fn + " requires lists");
  std::vector<std::pair<std::string, Expr>> lists;
  std::vector<Field> fields;
  auto untyped = std::make_shared<Untyped>();
  bool has_param = false;
  for (size_t i = 0; i < count; ++i) {
    auto list = BindExpr(st, ast.args[i], cols, group_env, windows);
    const bool bare = list.is_untyped_null;
    if (bare) list = CoerceTo(st, std::move(list), Type::List(Type::Int32), ast.args[i].pos);
    if (!list.type.is_list()) Fail(ast.args[i].pos, fn + " requires lists, got " + list.type.ToString(), ErrorCode::Type);
    has_param |= list.has_param;
    fields.push_back({"element" + std::to_string(i + 1), list.type.value_field().type, true, {}});
    if (auto part = bare ? std::make_shared<const Untyped>() : PartOf(list.untyped_parts, "")) untyped->parts.emplace_back(fields.back().name, std::move(part));
    lists.emplace_back(fields.back().name, std::move(list.expr));
  }
  return {detail::ExprAccess::ListZip(std::move(lists), shortest), Type::List(Type::Struct(std::move(fields))), false, nullptr, {}, has_param,
          untyped->parts.empty() ? nullptr : UntypedPart("", std::move(untyped))};
}

// The field `name` of a struct, or the value of that key in a map with text keys.
BoundVal BindField(BoundVal value, const std::string& name, Position pos) {
  if (value.is_untyped_null) return value;
  const auto type = value.type;
  if (type.id() == TypeId::kMap && type.key_field().type.is_text()) {
    auto key = LitUtf8(name).Cast(type.key_field().type);
    return {value.expr.MapGet(std::move(key)), type.item_field().type, false, nullptr, {}, value.has_param};
  }
  if (type.id() != TypeId::kStruct)
    Fail(pos, "the value before '" + name + "' has no fields: it is " + type.ToString() + ", not a struct",
         ErrorCode::Type);
  const auto folded = detail::FoldAscii(name);
  for (const auto& f : type.fields())
    if (detail::FoldAscii(f.name) == folded) {
      auto open = PartOf(value.untyped_parts, f.name);
      // A field that is NULL without a type. The struct can still fail, so it stays.
      auto field = value.expr.StructField(f.name);
      if (open) field = detail::ExprAccess::WithType(field, type);
      if (HasNoType(open)) return {std::move(field), f.type, true, nullptr, open->params, value.has_param};
      return {std::move(field), f.type, false, nullptr, {}, value.has_param, f.type.is_nested() ? std::move(open) : nullptr};
    }
  Fail(pos, "struct has no field '" + name + "'");
}

BoundVal BindExprNode(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                      GroupEnv* group_env, std::vector<WindowBinding>* windows,
                      std::optional<Type> expected_type) {
  // Check GROUP BY key match first when in post-aggregate scope.
  if (group_env && group_env->active && ast.physical.empty()) {
    for (const auto& gk : group_env->keys) {
      if (gk.ast && AstStructurallyEqual(ast, *gk.ast)) {
        return BindGroupKeyRef(st, gk, expected_type);
      }
    }
  }

  switch (ast.kind) {
    case ExprKind::Column: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      if (!ast.physical.empty()) {
        if (const auto* c = PhysicalIn(st, cols, ast.physical)) return BindColumnRef(st, *c, expected_type, ast.pos);
        RefuseOuterRead(st, ast, cols);
        Fail(ast.pos, "internal error: missing physical column " + ast.physical, ErrorCode::Internal);
      }
      if (group_env && group_env->active && !group_env->allow_bare_cols) {
        // Also check matching by resolved physical column in case qualifier differed (e.g. GROUP BY t.a, SELECT a).
        if (const auto* c = ResolveColumn(cols, ast.qualifier, ast.text, ast.pos, true)) {
          for (const auto& gk : group_env->keys) {
            if (gk.ast && gk.ast->kind == ExprKind::Column) {
              const auto* kc = ResolveColumn(cols, gk.ast->qualifier, gk.ast->text, gk.ast->pos, true);
              if (kc && kc->physical == c->physical) {
                return BindGroupKeyRef(st, gk, expected_type);
              }
            }
          }
        } else {
          if (auto time = StatementTime(st, ast, cols)) return std::move(*time);
        }
        FailUngrouped(st, ast, cols);
      }
      const auto* c = ResolveColumn(cols, ast.qualifier, ast.text, ast.pos, true);
      if (!c && !ast.qualifier.empty()) {
        // Fallback: struct_col.field when qualifier matches an unqualified struct column.
        if (const auto* sc = ResolveColumn(cols, "", ast.qualifier, ast.pos, true)) {
          if (sc->type.id() == TypeId::kStruct) {
            RequireReadable(*sc, ast.pos);
            st.CountPart(sc->whole);
            const auto target_f = detail::FoldAscii(ast.text);
            for (const auto& f : sc->type.fields()) {
              if (detail::FoldAscii(f.name) == target_f) {
                return {Col(sc->physical).StructField(f.name), f.type, false, nullptr};
              }
            }
            Fail(ast.pos, "struct column '" + sc->name + "' has no field '" + ast.text + "'");
          }
        }
      }
      if (!c) {
        if (auto time = StatementTime(st, ast, cols)) return std::move(*time);
        RefuseOuterRead(st, ast, cols);
        // Trigger exact diagnostic (ambiguous vs unknown).
        FailToResolve(cols, ast);
      }
      return BindColumnRef(st, *c, expected_type, ast.pos);
    }();

    case ExprKind::Element:
      for (size_t i = st.elements.size(); i-- > 0;) {
        const auto& [number, element] = st.elements[i];
        if (number != ast.param_index / 2) continue;
        if (ast.param_index % 2) return {detail::ExprAccess::ElementPlace(static_cast<int64_t>(i)), Type::Int64, false, nullptr};
        st.CountPart(element.whole);
        return element;
      }
      // An aggregate or a window function gets its argument for each row, before there are elements.
      Fail(ast.pos, "'" + ast.text + "' is an element of a list, which an aggregate, a window function or a function of the host inside of the lambda cannot read. "
                    "Take the list apart with unnest for that");

    case ExprKind::Outer:
      for (const auto& c : cols) {
        if (c.physical == ast.physical) return BindColumnRef(st, c, expected_type, ast.pos);
      }
      Fail(ast.pos, "internal error: missing outer column " + ast.text, ErrorCode::Internal);

    case ExprKind::Star:
      Fail(ast.pos, "'*' is not allowed in this expression");

    case ExprKind::Null: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      if (expected_type) return {LitNull(*expected_type), *expected_type, false, &ast};
      return {LitNull(Type::Int32), Type::Int32, true, &ast};
    }();

    case ExprKind::Boolean:
      return {Lit(ast.flag), Type::Boolean, false, &ast};

    case ExprKind::Number: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      if (!ast.flag) {
        st.CountPart(true);
        return WholeNumber(ast.text, ast);
      }
      if (ast.flag2) {
        // Fixed-point decimal literal (e.g. 0.06, 100.00, 0.0001000000).
        auto expr = LitDecimal(ast.text);
        const Type t = detail::ExprAccess::Get(expr).type;
        return {std::move(expr), t, false, &ast};
      }
      return {Lit(ParseSqlDouble(ast.text, ast.pos)), Type::Float64, false, &ast};
    }();

    case ExprKind::String:
      return {LitUtf8(ast.text), Type::Utf8, false, &ast};

    case ExprKind::Date:
      return {Lit(ParseIsoDate(ast.text, ast.pos)), Type::Date32, false, &ast};

    case ExprKind::Timestamp: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      // Microseconds, or nanoseconds when the literal writes more than six fraction digits.
      // ast.flag2 marks an explicit WITHOUT TIME ZONE: naive, and any written offset is ignored.
      const auto parts = ParseIsoTimestampParts(ast.text, ast.pos);
      const bool zoned = ast.flag || (parts.zoned && !ast.flag2);
      const Type type = Type::Timestamp(parts.digits > 6 ? TimeUnit::Nano : TimeUnit::Micro, zoned ? "UTC" : "");
      return {LitTicks(ParseTimestampTicks(ast.text, type.unit(), ast.pos, !ast.flag2), type), type, false, &ast};
    }();

    case ExprKind::Decimal: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      auto expr = LitDecimal(ast.text);
      const Type t = detail::ExprAccess::Get(expr).type;
      return {std::move(expr), t, false, &ast};
    }();

    case ExprKind::Interval: return IntervalAsValue(ast);

    case ExprKind::Param: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      const size_t idx = static_cast<size_t>(ast.param_index - 1);
      if (st.inferred_params && st.params.empty()) {
        if (st.known_params && idx < st.known_params->size() && (*st.known_params)[idx]) {
          const auto& p = *(*st.known_params)[idx];
          if (p.unknown) ++st.param_refs_seen;
          return {ParamToExpr(p), p.type, false, &ast, {}, true};
        }
        ++st.param_refs_seen;
        if (expected_type) {
          RecordParamType(st, &ast, *expected_type);
          return {LitNull(*expected_type), *expected_type, false, &ast, {}, true};
        }
        const Type t = PlaceholderType(st);
        return {LitNull(t), t, true, &ast, {}, true};
      }
      if (idx >= st.params.size()) {
        Fail(ast.pos, "unbound SQL parameter $" + std::to_string(ast.param_index));
      }
      const auto& p = st.params[idx];
      if (p.unknown) ++st.param_refs_seen;
      return {ParamToExpr(p), p.type, false, &ast};
    }();

    case ExprKind::Unary: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      if (ast.text == "not") {
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Boolean);
        v = CoerceTo(st, std::move(v), Type::Boolean, ast.pos);
        return {v.expr.Not(), Type::Boolean, false, nullptr};
      }
      if (ast.text == "-") {
        // Handle -9223372036854775808 (INT64_MIN) and negative decimal literals directly.
        if (ast.args[0].kind == ExprKind::Number && !ast.args[0].flag) {
          st.CountPart(true);
          return WholeNumber("-" + ast.args[0].text, ast);
        }
        if (ast.args[0].kind == ExprKind::Number && ast.args[0].flag && ast.args[0].flag2) {
          auto expr = LitDecimal("-" + ast.args[0].text);
          const Type t = detail::ExprAccess::Get(expr).type;
          return {std::move(expr), t, false, nullptr};
        }
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, expected_type);
        if (v.is_untyped_null) {
          if (IsPureUntypedNullExpr(v.expr)) {
            const Type t = expected_type.value_or(Type::Int64);
            return {LitNull(t), t, false, nullptr};
          }
          v = CoerceTo(st, std::move(v), Type::Int64, ast.pos);
        }
        if (v.type.is_unsigned_integer()) {
          v = CoerceTo(st, std::move(v), Type::Int64, ast.pos);
        }
        return {v.expr.Negate(), v.type, false, nullptr};
      }
      if (ast.text == "~") {
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Int64);
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), Type::Int64, ast.pos);
        if (!v.type.integer_bits()) Fail(ast.pos, "operator ~ requires an integer", ErrorCode::Type);
        return {v.expr.BitwiseNot(), v.type, false, nullptr};
      }
      Fail(ast.pos, "unsupported unary operator: " + ast.text);
    }();

    case ExprKind::Binary: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      const auto& op = ast.text;
      if (ast.args[0].kind == ExprKind::Tuple || ast.args[1].kind == ExprKind::Tuple)
        return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (op != "=" && op != "!=") {
          Fail(ast.pos, "tuple comparisons only support = and !=", ErrorCode::NotImplemented);
        }
        if (ast.args[0].kind != ExprKind::Tuple || ast.args[1].kind != ExprKind::Tuple ||
            ast.args[0].args.size() != ast.args[1].args.size()) {
          Fail(ast.pos, "tuple comparison requires tuples of equal length");
        }
        const size_t arity = ast.args[0].args.size();
        std::vector<Expr> eq_terms;
        eq_terms.reserve(arity);
        for (size_t j = 0; j < arity; ++j) {
          auto lj = BindCompared(st, ast.args[0].args[j], cols, group_env, windows);
          auto rj = BindCompared(st, ast.args[1].args[j], cols, group_env, windows);
          auto [lu, ru] = UnifyForCompare(st, std::move(lj), std::move(rj), ast.pos);
          eq_terms.push_back(lu.expr.Equal(ru.expr));
        }
        Expr eq_all = FoldBalanced(std::move(eq_terms), &Expr::And);
        if (op == "!=") eq_all = eq_all.Not();
        return {std::move(eq_all), Type::Boolean, false, nullptr};
      }();
      if (op == "and" || op == "or") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        auto l = CoerceTo(st, BindExpr(st, ast.args[0], cols, group_env, windows, Type::Boolean), Type::Boolean, ast.pos);
        auto r = CoerceTo(st, BindExpr(st, ast.args[1], cols, group_env, windows, Type::Boolean), Type::Boolean, ast.pos);
        return {op == "and" ? l.expr.And(r.expr) : l.expr.Or(r.expr), Type::Boolean, false, nullptr};
      }();
      if (op == "||") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        // A NULL can be a list or a text.
        auto l = BindExpr(st, ast.args[0], cols, group_env, windows), r = BindExpr(st, ast.args[1], cols, group_env, windows);
        const auto is_list = [](const BoundVal& value) { return !value.is_untyped_null && value.type.is_list(); };
        if (is_list(l) || is_list(r)) {
          const Position at[] = {ast.args[0].pos, ast.args[1].pos};
          std::vector<BoundVal> lists;
          lists.push_back(std::move(l));
          lists.push_back(std::move(r));
          return JoinLists(st, std::move(lists), at, op, false);
        }
        // Two of them are neither, and the result has no type yet, as each of them. But a parameter is a text here.
        if (l.is_untyped_null && r.is_untyped_null && !HasUntypedParam(l) && !HasUntypedParam(r)) {
          auto null = Coalesce({std::move(l.expr), std::move(r.expr)});
          if (expected_type) return {RewriteUntypedNullExpr(std::move(null), *expected_type), *expected_type, false, nullptr};
          return {std::move(null), Type::Int32, true, nullptr};
        }
        l = CoerceTo(st, std::move(l), Type::Utf8, ast.pos);
        r = CoerceTo(st, std::move(r), Type::Utf8, ast.pos);
        return {l.expr.Concat(r.expr), Type::Utf8, false, nullptr};
      }();
      if (op == "~" || op == "!~" || op == "~*" || op == "!~*" ||
          op == "similar_to" || op == "not_similar_to") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        const std::string display = op == "similar_to" ? "SIMILAR TO"
                                  : op == "not_similar_to" ? "NOT SIMILAR TO" : op;
        auto lhs = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (lhs.is_untyped_null) lhs = CoerceTo(st, std::move(lhs), Type::Utf8, ast.args[0].pos);
        else RecordParamType(st, lhs, Type::Utf8);
        if (!lhs.type.is_text()) Fail(ast.args[0].pos, display + " requires a string operand", ErrorCode::Type);

        auto pat = BindExpr(st, ast.args[1], cols, group_env, windows, Type::Utf8);
        if (pat.is_untyped_null) pat = CoerceTo(st, std::move(pat), Type::Utf8, ast.args[1].pos);
        else RecordParamType(st, pat, Type::Utf8);
        if (!pat.type.is_text()) Fail(ast.args[1].pos, display + " requires a string pattern", ErrorCode::Type);

        const auto* pat_node = &detail::ExprAccess::Get(pat.expr);
        // Bound LargeUtf8 parameters arrive as Cast(Literal, LargeUtf8) during null-type inference.
        while (pat_node->op == detail::Op::Cast && pat_node->left &&
               pat_node->type.is_text() && pat_node->left->type.is_text()) {
          pat_node = pat_node->left.get();
        }
        if (pat_node->op == detail::Op::TypedNull) {
          return {LitNull(Type::Boolean), Type::Boolean, false, nullptr};
        }
        if (pat_node->op != detail::Op::Literal) {
          Fail(ast.args[1].pos, display + " pattern requires a constant string", ErrorCode::NotImplemented);
        }
        const bool negated = (op == "!~" || op == "!~*" || op == "not_similar_to");
        const bool case_insensitive = (op == "~*" || op == "!~*");
        const bool full_match = (op == "similar_to" || op == "not_similar_to");
        std::string regex = pat_node->name;
        if (case_insensitive || full_match) {
          // Validate the raw pattern first so an unbalanced ')' cannot escape the wrapper group.
          (void)detail::CompileRegex(regex);
          if (case_insensitive) regex = "(?i:" + regex + ")";
          if (full_match) regex = "^(?:" + regex + ")$";
        }
        Expr res = lhs.expr.RegexpLike(std::move(regex));
        if (negated) res = res.Not();
        return {std::move(res), Type::Boolean, false, nullptr};
      }();
      // DATE / TIMESTAMP +/- INTERVAL
      if ((op == "+" || op == "-") && (IsIntervalOrMultiple(ast.args[0]) || IsIntervalOrMultiple(ast.args[1])))
        return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        std::chrono::sys_days cdate;
        if (TryExtractConstDate(st, cols, ast, cdate)) return {Lit(cdate), Type::Date32, false, nullptr};
        ConstTimestamp cts;
        if (TryExtractConstTimestamp(st, cols, ast, cts)) return ConstTimestampValue(cts, ast.pos);
        const bool lhs_intv = IsIntervalOrMultiple(ast.args[0]);
        if (lhs_intv && (op == "-" || IsIntervalOrMultiple(ast.args[1])))
          return BindLengths(st, op, BindExpr(st, ast.args[0], cols, group_env, windows), BindExpr(st, ast.args[1], cols, group_env, windows), ast.pos);
        std::vector<const ExprAst*> factors;
        const auto& intv = *FindInterval(lhs_intv ? ast.args[0] : ast.args[1], &factors);
        const auto& dt_ast = lhs_intv ? ast.args[1] : ast.args[0];
        if (!intv.args.empty()) {
          if (auto length = BindExpr(st, dt_ast, cols, group_env, windows); length.type.is_duration())
            return BindLengths(st, op, std::move(length), BindExpr(st, ast.args[lhs_intv ? 0 : 1], cols, group_env, windows), ast.pos);
          Fail(intv.pos, "an INTERVAL times a number takes a single unit, as in n * INTERVAL 1 DAY", ErrorCode::NotImplemented);
        }
        const std::string unit = NormalizeIntervalUnit(intv.text, intv.pos, "interval");
        const bool date_only = IsDateOnlyIntervalUnit(unit);
        auto dt = BindExpr(st, dt_ast, cols, group_env, windows, date_only ? Type::Date32 : Type::TimestampUs());
        if (dt.is_untyped_null)
          dt = CoerceTo(st, std::move(dt), date_only ? Type::Date32 : Type::TimestampUs(), ast.pos);
        if (dt.type.is_duration()) {
          auto interval = BindExpr(st, ast.args[lhs_intv ? 0 : 1], cols, group_env, windows);
          return lhs_intv ? BindLengths(st, op, std::move(interval), std::move(dt), ast.pos) : BindLengths(st, op, std::move(dt), std::move(interval), ast.pos);
        }
        if (dt.literal_ast && dt.literal_ast->kind == ExprKind::String)
          dt = CoerceTo(st, std::move(dt), Type::TimestampUs(), ast.pos);
        if (!dt.type.is_date() && dt.type.id() != TypeId::Timestamp)
          Fail(ast.pos, "INTERVAL arithmetic requires DATE, TIMESTAMP or INTERVAL operand");
        int64_t cnt = ParseSqlInt64(intv.extra, intv.pos);
        if (op == "-") cnt = NegateIntervalCount(cnt, ast.pos);
        int64_t checked = 0;
        if ((unit == "week" && __builtin_mul_overflow(cnt, int64_t{7}, &checked)) ||
            (unit == "year" && __builtin_mul_overflow(cnt, int64_t{12}, &checked)) ||
            (unit == "quarter" && __builtin_mul_overflow(cnt, int64_t{3}, &checked))) {
          Fail(ast.pos, "interval arithmetic overflow");
        }
        Type out_type = dt.type;
        if (dt.type.is_date()) {
          if (!date_only) out_type = Type::TimestampUs();
        } else if (unit == "millisecond" && dt.type.unit() == TimeUnit::Second) {
          out_type = Type::Timestamp(TimeUnit::Milli, dt.type.timezone());
        } else if (unit == "microsecond" &&
                   (dt.type.unit() == TimeUnit::Second || dt.type.unit() == TimeUnit::Milli)) {
          out_type = Type::Timestamp(TimeUnit::Micro, dt.type.timezone());
        }
        auto count = Lit(cnt);
        bool has_param = dt.has_param;
        for (const auto* factor : factors) {
          auto number = BindExpr(st, *factor, cols, group_env, windows, Type::Int64);
          if (!number.is_untyped_null && !number.type.integer_bits())
            Fail(factor->pos, "an INTERVAL can be multiplied by whole numbers only, got " + number.type.ToString(), ErrorCode::Type);
          has_param |= number.has_param;
          number = CoerceTo(st, std::move(number), Type::Int64, factor->pos);
          count = factor == factors.front() && cnt == 1 ? std::move(number.expr) : count.Multiply(std::move(number.expr));
        }
        return {dt.expr.DateAddInterval(unit, std::move(count)), out_type, false, nullptr, {}, has_param};
      }();
      const bool compares = op == "=" || op == "!=" || op.starts_with("<") || op.starts_with(">") || op.starts_with("is_");
      const auto side = [&](const ExprAst& arg) {
        return compares ? BindCompared(st, arg, cols, group_env, windows) : BindExpr(st, arg, cols, group_env, windows);
      };
      auto l = side(ast.args[0]);
      auto r = side(ast.args[1]);
      if (compares) ReadQuotedTimes(st, std::array{&l, &r}, ast.pos);
      if (op == "is_distinct_from" || op == "is_not_distinct_from") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        NarrowComparisonLiterals(l, r);
        auto [lu, ru] = UnifyForCompare(st, std::move(l), std::move(r), ast.pos);
        return {detail::ExprAccess::IsDistinctFrom(std::move(lu.expr), std::move(ru.expr),
                                                   op == "is_not_distinct_from"),
                Type::Boolean, false, nullptr};
      }();
      if (op == "&" || op == "|" || op == "<<" || op == ">>")
        return BindBitOperator(st, op, std::move(l), std::move(r), ast.pos);
      if (op == "^") return BindPower(st, "operator ^", std::move(l), std::move(r), ast.pos);
      // Arithmetic on decimals: avoid pre-widening both to identical scale if multiplication would overflow scale,
      // and keep exact decimal precision/scale rules from Quixote's Bind().
      if (op == "+" || op == "-" || op == "*" || op == "/" || op == "//" || op == "%")
        return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        const bool whole = l.whole && r.whole;  // before one of them gets the type of the other
        if (l.is_untyped_null && r.is_untyped_null) {
          if (IsPureUntypedNullExpr(l.expr) && IsPureUntypedNullExpr(r.expr)) {
            const Type t = expected_type.value_or(Type::Int64);
            return {LitNull(t), t, false, nullptr};
          }
          l = CoerceTo(st, std::move(l), Type::Int64, ast.pos);
          r = CoerceTo(st, std::move(r), Type::Int64, ast.pos);
        }
        if (IsAboutLengths(op, l, r)) return BindLengths(st, op, std::move(l), std::move(r), ast.pos);
        // A NULL or a parameter added to a date, or subtracted from one, is a number of days, as in DuckDB.
        // Only a date can have a date subtracted from it, so that one is left to take the date's type below.
        if (op == "+" && l.is_untyped_null && r.type.is_date()) l = CoerceTo(st, std::move(l), Type::Int64, ast.pos);
        if ((op == "+" || op == "-") && r.is_untyped_null && l.type.is_date())
          r = CoerceTo(st, std::move(r), Type::Int64, ast.pos);
        if (l.is_untyped_null) l = CoerceTo(st, std::move(l), r.type, ast.pos);
        if (r.is_untyped_null) r = CoerceTo(st, std::move(r), l.type, ast.pos);
        // The rules below go by the types. So a quoted number gets the type of the other one first, or the one that a
        // division computes in: 1 / '2.5' is not 1 / 3.
        const auto quoted_as = [&](const Type& other) { return op != "/" || other == Type::Float32 ? other : Type::Float64; };
        if (IsQuotedStringLiteral(l) && IsNumeric(r.type)) l = CoerceTo(st, std::move(l), quoted_as(r.type), ast.pos);
        if (IsQuotedStringLiteral(r) && IsNumeric(l.type)) r = CoerceTo(st, std::move(r), quoted_as(l.type), ast.pos);
        // DATE - DATE is a number of days. DATE plus or minus an integer is the
        // date that many days away; an integer minus a date has no meaning.
        if ((op == "+" || op == "-") && (l.type.is_date() || r.type.is_date())) {
          if (op == "-" && l.type.is_date() && r.type.is_date())
            return {l.expr.DateDiffDays(r.expr), Type::Int64, false, nullptr};
          const bool date_left = l.type.is_date();
          if (op == "+" && (date_left ? r : l).type.is_time()) return AtTime(date_left ? std::move(l) : std::move(r), date_left ? std::move(r) : std::move(l), ast.pos);
          auto& date = date_left ? l : r;
          auto& days = date_left ? r : l;
          if (days.type.integer_bits() && (date_left || op == "+")) {
            auto count = CoerceTo(st, std::move(days), Type::Int64, ast.pos);
            return {date.expr.DateAddDays(op == "-" ? count.expr.Negate() : count.expr), date.type, false, nullptr};
          }
        }
        if (op == "/" && (l.type != Type::Float32 || r.type != Type::Float32)) {
          // Quixote Divide returns Float64 (except Float32/Float32 -> Float32), and promotes numeric operands.
          if (l.type.id() == TypeId::Decimal128 || r.type.id() == TypeId::Decimal128) {
            // Decimal division returns Float64; convert each side directly rather than
            // through a common decimal type that may not exist.
            l = CoerceTo(st, std::move(l), Type::Float64, ast.pos);
            r = CoerceTo(st, std::move(r), Type::Float64, ast.pos);
          } else if (l.type != r.type) {
            auto [lu, ru] = UnifyPair(st, std::move(l), std::move(r), ast.pos);
            l = std::move(lu);
            r = std::move(ru);
          }
          return {l.expr.Divide(r.expr), Type::Float64, false, nullptr};
        }
        if (op == "//" && !whole && (l.type.id() == TypeId::Decimal128 || r.type.id() == TypeId::Decimal128)) {
          l = CoerceTo(st, std::move(l), Type::Float64, ast.pos);
          r = CoerceTo(st, std::move(r), Type::Float64, ast.pos);
          return {l.expr.IntDivide(r.expr), Type::Float64, false, nullptr};
        }
        if (op == "%" && (l.type.id() == TypeId::Decimal128 || r.type.id() == TypeId::Decimal128) &&
            !DecimalCommonFits(l.type, r.type)) {
          l = CoerceTo(st, std::move(l), Type::Float64, ast.pos);
          r = CoerceTo(st, std::move(r), Type::Float64, ast.pos);
          return {l.expr.Modulo(r.expr), Type::Float64, false, nullptr};
        }
        // Integer operands of decimal arithmetic become Decimal128(p, 0), so decimal(15,2) * int keeps scale 2.
        if (op == "+" || op == "-" || op == "*") {
          if (l.type.id() == TypeId::Decimal128 && r.type.id() != TypeId::Decimal128) {
            if (auto dt = IntegerOperandAsDecimal(r)) r = CoerceTo(st, std::move(r), *dt, ast.pos);
          } else if (r.type.id() == TypeId::Decimal128 && l.type.id() != TypeId::Decimal128) {
            if (auto dt = IntegerOperandAsDecimal(l)) l = CoerceTo(st, std::move(l), *dt, ast.pos);
          }
        }
        if (l.type.id() == TypeId::Decimal128 && r.type.id() == TypeId::Decimal128 && (op == "+" || op == "-" || op == "*")) {
          // Let Quixote compute exact decimal arithmetic precision/scale natively!
          Expr res = (op == "+") ? l.expr.Add(r.expr) : (op == "-") ? l.expr.Subtract(r.expr) : l.expr.Multiply(r.expr);
          const int scale = (op == "*") ? (l.type.scale() + r.type.scale()) : std::max(l.type.scale(), r.type.scale());
          if (scale > 38) Fail(ast.pos, "decimal result scale exceeds 38", ErrorCode::NotImplemented);
          const int prec = (op == "*")
                               ? (l.type.precision() + r.type.precision() + 1)
                               : (std::max(l.type.precision() - l.type.scale(), r.type.precision() - r.type.scale()) + scale + 1);
          return {std::move(res), Type::Decimal128(std::min(38, prec), scale), false, nullptr};
        }
        auto [lu, ru] = UnifyPair(st, std::move(l), std::move(r), ast.pos);
        if (op == "+") {
          Expr res = lu.expr.Add(ru.expr);
          Type rt = lu.type;
          if (rt.id() == TypeId::Decimal128) rt = Type::Decimal128(std::min(38, rt.precision() + 1), rt.scale());
          return {std::move(res), rt, false, nullptr};
        }
        if (op == "-") {
          Expr res = lu.expr.Subtract(ru.expr);
          Type rt = lu.type;
          if (rt.id() == TypeId::Decimal128) rt = Type::Decimal128(std::min(38, rt.precision() + 1), rt.scale());
          return {std::move(res), rt, false, nullptr};
        }
        if (op == "*") {
          Expr res = lu.expr.Multiply(ru.expr);
          Type rt = lu.type;
          if (rt.id() == TypeId::Decimal128) {
            const int sc = rt.scale() * 2;
            if (sc > 38) Fail(ast.pos, "decimal result scale exceeds 38", ErrorCode::NotImplemented);
            rt = Type::Decimal128(std::min(38, rt.precision() * 2 + 1), sc);
          }
          return {std::move(res), rt, false, nullptr};
        }
        if (op == "/") return {lu.expr.Divide(ru.expr), lu.type == Type::Float32 ? Type::Float32 : Type::Float64, false, nullptr};
        if (op == "//") {
          // Two whole numbers. Other DECIMALs were divided above.
          if (lu.type.id() == TypeId::Decimal128)
            return {detail::ExprAccess::WholeQuotient(std::move(lu.expr), std::move(ru.expr)), lu.type, false, nullptr};
          return {lu.expr.IntDivide(ru.expr), lu.type, false, nullptr};
        }
        return {lu.expr.Modulo(ru.expr), lu.type, false, nullptr};
      }();
      // Comparisons
      if (auto compared = CompareTicks(st, op, l, r, ast.pos)) return {std::move(*compared), Type::Boolean, false, nullptr};
      if (!op.starts_with("is_")) RefuseTextBesideNumber(ast, l, {&r, 1});
      NarrowComparisonLiterals(l, r);
      auto [lu, ru] = UnifyForCompare(st, std::move(l), std::move(r), ast.pos);
      if (op == "=") return {lu.expr.Equal(ru.expr), Type::Boolean, false, nullptr};
      if (op == "!=") return {lu.expr.NotEqual(ru.expr), Type::Boolean, false, nullptr};
      if (op == "<") return {lu.expr.Less(ru.expr), Type::Boolean, false, nullptr};
      if (op == "<=") return {lu.expr.LessEqual(ru.expr), Type::Boolean, false, nullptr};
      if (op == ">") return {lu.expr.Greater(ru.expr), Type::Boolean, false, nullptr};
      if (op == ">=") return {lu.expr.GreaterEqual(ru.expr), Type::Boolean, false, nullptr};
      Fail(ast.pos, "unsupported binary operator: " + op);
    }();

    case ExprKind::IsNull: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      auto v = BindExpr(st, ast.args[0], cols, group_env, windows);
      if (v.is_untyped_null) v = DefaultUntypedNull(st, std::move(v), Type::Int32);
      return {ast.flag ? v.expr.IsNotNull() : v.expr.IsNull(), Type::Boolean, false, nullptr};
    }();

    case ExprKind::IsBool: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      auto v = CoerceTo(st, BindExpr(st, ast.args[0], cols, group_env, windows, Type::Boolean), Type::Boolean, ast.pos);
      Expr res = ast.flag2 ? Coalesce({v.expr, Lit(false)}) : Coalesce({v.expr.Not(), Lit(false)});
      if (ast.flag) res = res.Not();
      return {std::move(res), Type::Boolean, false, nullptr};
    }();

    case ExprKind::Between: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      const auto side = [&](const ExprAst& arg) { return BindCompared(st, arg, cols, group_env, windows); };
      std::array<BoundVal, 3> ops{side(ast.args[0]), side(ast.args[1]), side(ast.args[2])};
      ReadQuotedTimes(st, std::array{&ops[0], &ops[1], &ops[2]}, ast.pos);
      if (const auto ticks = TickComparison::Find(st, ops[0], std::span(ops).subspan(1), ast.pos)) {
        Expr res = ticks->Between(ast.flag2);
        return {ast.flag ? res.Not() : std::move(res), Type::Boolean, false, nullptr};
      }
      // Lists and structs are compared in one type, in which the parts of [] and NULL without one take that of the others.
      if (std::ranges::any_of(ops, [](const auto& op) { return !op.is_untyped_null && op.type.is_nested(); })) {
        std::vector<std::pair<const BoundVal*, Position>> vals;
        for (const auto& op : ops) {
          if (!op.is_untyped_null && !vals.empty()) RequireSameFields(vals.front().first->type, op.type, ast.pos);
          if (!op.is_untyped_null) vals.emplace_back(&op, ast.pos);
        }
        const auto common = *CommonResultType(vals);
        for (auto& op : ops) op = CoerceTo(st, std::move(op), common, ast.pos);
        Expr res = detail::ExprAccess::Between(std::move(ops[0].expr), std::move(ops[1].expr), std::move(ops[2].expr), ast.flag2);
        return {ast.flag ? res.Not() : std::move(res), Type::Boolean, false, nullptr};
      }
      CompareAsSeconds(st, std::array{&ops[0], &ops[1], &ops[2]}, ast.pos);
      RefuseTextBesideNumber(ast, ops[0], std::span(ops).subspan(1));
      NarrowComparisonLiterals(ops[0], std::span(ops).subspan(1));
      // As in DuckDB, a quoted bound takes the common type of the other typed operands:
      // 0::DECIMAL(4,0) BETWEEN -1.1 AND '-0.1' reads '-0.1' as DECIMAL(5,1).
      auto quoted = [](const BoundVal& v) {
        return v.literal_ast && v.literal_ast->kind == ExprKind::String && v.type.is_text();
      };
      std::optional<Type> typed;
      bool exact = true;  // a common type exists (decimals that need over 38 digits have none)
      for (const auto& op : ops) {
        if (op.is_untyped_null || quoted(op)) continue;
        if (typed && !DecimalCommonFits(*typed, op.type)) exact = false;
        typed = !typed ? op.type : exact ? CommonSqlType(*typed, op.type, ast.pos) : *typed;
      }
      for (auto& op : ops) {
        if (!typed || !quoted(op)) continue;
        if (exact) {
          op = CoerceTo(st, std::move(op), *typed, ast.pos);
        } else {
          // No common decimal type: read the literal at its own scale; the kernel then
          // compares mixed-scale decimals exactly.
          auto value = LitDecimal(op.literal_ast->text);
          const Type type = detail::ExprAccess::Get(value).type;
          op = {std::move(value), type, false, nullptr};
        }
      }
      // Unify the typed operands; untyped NULLs then take their common type.
      BoundVal* anchor = nullptr;
      for (auto& op : ops) {
        if (op.is_untyped_null) continue;
        if (!anchor) {
          anchor = &op;
          continue;
        }
        auto [a, b] = UnifyForCompare(st, std::move(*anchor), std::move(op), ast.pos);
        *anchor = std::move(a);
        op = std::move(b);
      }
      // Decimal operands keep their own scale (the kernel compares them exactly); others
      // and untyped NULLs take the anchor's type.
      const Type common = anchor ? anchor->type : Type::Int32;
      for (auto& op : ops) {
        if (!anchor) {
          op = DefaultUntypedNull(st, std::move(op), common);
        } else if (const auto own = common.id() == TypeId::Decimal128 && !op.is_untyped_null ? IntegerOperandAsDecimal(op) : std::nullopt) {
          // 10 in 1 BETWEEN 10 AND 2.5, which met only the 1 so far. It has more digits than that.
          op = CoerceTo(st, std::move(op), *own, ast.pos);
        } else if (op.is_untyped_null || op.type.id() != TypeId::Decimal128 || common.id() != TypeId::Decimal128) {
          op = CoerceTo(st, std::move(op), common, ast.pos);
        }
      }
      Expr res = detail::ExprAccess::Between(std::move(ops[0].expr), std::move(ops[1].expr), std::move(ops[2].expr),
                                             ast.flag2);
      if (ast.flag) res = res.Not();
      return {std::move(res), Type::Boolean, false, nullptr};
    }();

    case ExprKind::Like: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      if (ast.extra.size() > 1 || (!ast.extra.empty() && (ast.extra[0] == '\0' || static_cast<unsigned char>(ast.extra[0]) >= 0x80)))
        Fail(ast.pos, "ESCAPE must be a single non-NUL ASCII character");
      auto lhs = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
      if (!lhs.type.is_text() || lhs.is_untyped_null)
        lhs = CoerceTo(st, std::move(lhs), Type::Utf8, ast.args[0].pos);
      else RecordParamType(st, lhs, Type::Utf8);
      auto pat = BindExpr(st, ast.args[1], cols, group_env, windows, Type::Utf8);
      if (!pat.type.is_text() || pat.is_untyped_null)
        pat = CoerceTo(st, std::move(pat), Type::Utf8, ast.args[1].pos);
      else RecordParamType(st, pat, Type::Utf8);
      const auto& pat_node = detail::ExprAccess::Get(pat.expr);
      Expr res = Lit(false);
      if (pat_node.op == detail::Op::Literal) {
        // Ignoring the case of other characters takes the folding table of the regex.
        const bool ascii = std::ranges::all_of(pat_node.name, [](char c) { return static_cast<unsigned char>(c) < 0x80; });
        const bool escapes = !ast.extra.empty() && pat_node.name.find(ast.extra[0]) != std::string::npos;
        // One with ESCAPE has always been a regex, which can skip row groups by how the text begins if that is no letter.
        if (escapes || (ast.flag2 && (!ascii || !ast.extra.empty()))) {
          res = lhs.expr.RegexpLike(detail::LikeToRegex(pat_node.name, escapes ? ast.extra[0] : '\0', ast.flag2));
        } else {
          res = ast.flag2 ? lhs.expr.ILike(std::move(pat.expr)) : lhs.expr.Like(pat_node.name);
        }
      } else {
        res = ast.flag2 ? lhs.expr.ILike(std::move(pat.expr), ast.extra)
                        : lhs.expr.Like(std::move(pat.expr), ast.extra);
      }
      if (ast.flag) res = res.Not();
      return {std::move(res), Type::Boolean, false, nullptr};
    }();

    case ExprKind::InList: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      if (ast.args.size() == 1) return {Lit(ast.flag), Type::Boolean, false, nullptr};
      if (ast.args[0].kind == ExprKind::Tuple) {
        const size_t arity = ast.args[0].args.size();
        const size_t n_items = ast.args.size() - 1;
        for (size_t i = 1; i < ast.args.size(); ++i) {
          if (ast.args[i].kind != ExprKind::Tuple || ast.args[i].args.size() != arity) {
            Fail(ast.args[i].pos, "IN list elements must be tuples of length " + std::to_string(arity));
          }
        }
        std::vector<BoundVal> probes;
        probes.reserve(arity);
        std::vector<std::vector<BoundVal>> col_items(arity);
        for (size_t j = 0; j < arity; ++j) {
          probes.push_back(BindCompared(st, ast.args[0].args[j], cols, group_env, windows));
          const auto hint = TypeForOthers(probes[j]);
          col_items[j].reserve(n_items);
          for (size_t i = 1; i < ast.args.size(); ++i) {
            col_items[j].push_back(BindCompared(st, ast.args[i].args[j], cols, group_env, windows, hint));
          }
          (void)UnifyComparisonList(st, probes[j], col_items[j], ast.pos);
        }
        std::vector<Expr> item_terms;
        item_terms.reserve(n_items);
        for (size_t i = 0; i < n_items; ++i) {
          std::vector<Expr> row_terms;
          row_terms.reserve(arity);
          for (size_t j = 0; j < arity; ++j) {
            row_terms.push_back(probes[j].expr.Equal(col_items[j][i].expr));
          }
          item_terms.push_back(FoldBalanced(std::move(row_terms), &Expr::And));
        }
        Expr any_match = FoldBalanced(std::move(item_terms), &Expr::Or);
        if (ast.flag) any_match = any_match.Not();
        return {std::move(any_match), Type::Boolean, false, nullptr};
      }
      auto probe = BindCompared(st, ast.args[0], cols, group_env, windows);
      bool all_null = true;
      for (size_t i = 1; i < ast.args.size(); ++i) all_null = all_null && ast.args[i].kind == ExprKind::Null;
      if (all_null) {
        // Every comparison with a bare NULL is NULL, which also masks probe errors (as = does).
        return {LitNull(Type::Boolean), Type::Boolean, false, nullptr};
      }
      // Do not lock bare NULLs or quoted literals to a quoted string probe's Utf8 before seeing all items.
      const auto hint = TypeForOthers(probe);
      std::vector<BoundVal> items;
      items.reserve(ast.args.size() - 1);
      for (size_t i = 1; i < ast.args.size(); ++i) {
        items.push_back(BindCompared(st, ast.args[i], cols, group_env, windows, hint));
      }
      std::vector<BoundVal*> compared{&probe};
      for (auto& item : items) compared.push_back(&item);
      ReadQuotedTimes(st, compared, ast.pos);
      if (const auto ticks = TickComparison::Find(st, probe, items, ast.pos)) {
        Expr res = ticks->In();
        return {ast.flag ? res.Not() : std::move(res), Type::Boolean, false, nullptr};
      }
      RefuseTextBesideNumber(ast, probe, items);
      Expr res = IsOneOf(st, std::move(probe), std::move(items), ast.pos);
      return {ast.flag ? res.Not() : std::move(res), Type::Boolean, false, nullptr};
    }();

    case ExprKind::Case: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      const bool simple = ast.flag;
      size_t idx = 0;
      if (simple) {
        auto operand = BindCompared(st, ast.args[idx++], cols, group_env, windows);
        const auto when_hint = TypeForOthers(operand);
        std::vector<BoundVal> when_vals, then_vals;
        std::vector<Position> then_pos;
        while (idx + 1 < ast.args.size()) {
          const auto& w_ast = ast.args[idx++];
          const auto& t_ast = ast.args[idx++];
          when_vals.push_back(BindCompared(st, w_ast, cols, group_env, windows, when_hint));
          then_vals.push_back(BindExpr(st, t_ast, cols, group_env, windows));
          then_pos.push_back(t_ast.pos);
        }
        auto else_val = BindExpr(st, ast.args.back(), cols, group_env, windows);
        st.whole_parts = else_val.whole && std::ranges::all_of(then_vals, &BoundVal::whole);  // The others are only compared.
        (void)UnifyComparisonList(st, operand, when_vals, ast.pos);

        std::vector<std::pair<const BoundVal*, Position>> result_vals;
        result_vals.reserve(then_vals.size() + 1);
        for (size_t i = 0; i < then_vals.size(); ++i) result_vals.emplace_back(&then_vals[i], then_pos[i]);
        result_vals.emplace_back(&else_val, ast.args.back().pos);
        std::shared_ptr<const Untyped> untyped_parts;
        std::optional<Type> result_type = CommonResultType(result_vals, &untyped_parts);
        const bool has_type = result_type.has_value() || expected_type.has_value();
        std::vector<size_t> untyped_params;
        if (!has_type && st.inferred_params && st.params.empty()) {
          for (const auto& tv : then_vals) CollectUntypedParams(tv, untyped_params);
          CollectUntypedParams(else_val, untyped_params);
        }
        const Type target = result_type.value_or(
            expected_type.value_or(!untyped_params.empty() ? PlaceholderType(st) : Type::Int32));
        std::vector<Expr> when_then;
        when_then.reserve(when_vals.size() * 2);
        for (size_t i = 0; i < when_vals.size(); ++i) {
          if (!has_type) RecordParamDefault(st, then_vals[i], Type::Int32);
          auto tv = has_type ? CoerceTo(st, std::move(then_vals[i]), target, then_pos[i], untyped_parts)
                             : BoundVal{RewriteUntypedNullExpr(std::move(then_vals[i].expr), target), target, false,
                                        then_vals[i].literal_ast};
          when_then.push_back(std::move(when_vals[i].expr));
          when_then.push_back(std::move(tv.expr));
        }
        if (!has_type) RecordParamDefault(st, else_val, Type::Int32);
        Expr else_expr = (has_type ? CoerceTo(st, std::move(else_val), target, ast.pos, untyped_parts)
                                   : BoundVal{RewriteUntypedNullExpr(std::move(else_val.expr), target), target, false,
                                              else_val.literal_ast})
                             .expr;
        const auto makes_series = [](const Expr& e) { return detail::MakesSeries(detail::ExprAccess::Get(e)); };
        if (makes_series(else_expr) || std::ranges::any_of(when_then, makes_series)) {
          // A CASE of conditions computes the list of a series only for the rows that take it.
          for (size_t i = when_then.size(); i; i -= 2) else_expr = IfElse(operand.expr.Equal(when_then[i - 2]), when_then[i - 1], std::move(else_expr));
        } else {
          else_expr = detail::ExprAccess::SimpleCase(std::move(operand.expr), std::move(when_then), std::move(else_expr));
        }
        return {std::move(else_expr),
                target, !has_type, nullptr, std::move(untyped_params), false, std::move(untyped_parts)};
      }

      struct Arm { Expr cond; BoundVal then_val; Position pos; };
      std::vector<Arm> arms;
      while (idx + 1 < ast.args.size()) {
        const auto& w_ast = ast.args[idx++];
        const auto& t_ast = ast.args[idx++];
        auto cv = CoerceTo(st, BindExpr(st, w_ast, cols, group_env, windows, Type::Boolean), Type::Boolean, w_ast.pos);
        arms.push_back({std::move(cv.expr), BindExpr(st, t_ast, cols, group_env, windows), t_ast.pos});
      }
      auto else_val = BindExpr(st, ast.args.back(), cols, group_env, windows);
      st.whole_parts = else_val.whole && std::ranges::all_of(arms, [](const Arm& arm) { return arm.then_val.whole; });

      std::vector<std::pair<const BoundVal*, Position>> result_vals;
      result_vals.reserve(arms.size() + 1);
      for (const auto& a : arms) result_vals.emplace_back(&a.then_val, a.pos);
      result_vals.emplace_back(&else_val, ast.args.back().pos);
      std::shared_ptr<const Untyped> untyped_parts;
      std::optional<Type> result_type = CommonResultType(result_vals, &untyped_parts);
      const bool has_type = result_type.has_value() || expected_type.has_value();
      std::vector<size_t> untyped_params;
      if (!has_type && st.inferred_params && st.params.empty()) {
        CollectUntypedParams(else_val, untyped_params);
        for (size_t i = arms.size(); i > 0; --i) CollectUntypedParams(arms[i - 1].then_val, untyped_params);
      }
      const Type target = result_type.value_or(
          expected_type.value_or(!untyped_params.empty() ? PlaceholderType(st) : Type::Int32));
      if (!has_type) RecordParamDefault(st, else_val, Type::Int32);
      Expr cur = (has_type ? CoerceTo(st, std::move(else_val), target, ast.pos, untyped_parts)
                           : BoundVal{RewriteUntypedNullExpr(std::move(else_val.expr), target), target, false,
                                      else_val.literal_ast})
                     .expr;
      for (size_t i = arms.size(); i > 0; --i) {
        if (!has_type) RecordParamDefault(st, arms[i - 1].then_val, Type::Int32);
        auto tv = has_type ? CoerceTo(st, std::move(arms[i - 1].then_val), target, arms[i - 1].pos, untyped_parts)
                           : BoundVal{RewriteUntypedNullExpr(std::move(arms[i - 1].then_val.expr), target), target,
                                      false, arms[i - 1].then_val.literal_ast};
        cur = IfElse(std::move(arms[i - 1].cond), std::move(tv.expr), std::move(cur));
      }
      return {std::move(cur), target, !has_type, nullptr, std::move(untyped_params), false, std::move(untyped_parts)};
    }();

    case ExprKind::Cast: {
      const Type target = ParseSqlType(ast);
      auto inner = BindExpr(st, ast.args[0], cols, group_env, windows, target);
      // A bare NULL that a derived table passes on has a placeholder type until a cast.
      if (const auto& node = detail::ExprAccess::Get(inner.expr); node.op == detail::Op::Column && !inner.is_untyped_null) {
        const auto c = std::ranges::find(cols, node.name, &ColumnRef::physical);
        if (c != cols.end() && c->untyped_null) inner = {LitNull(target), target, false, nullptr};
      }
      auto out = CastTo(st, std::move(inner), target, ast.pos, ast.flag);
      // An explicit CAST fixes the value's SQL type, even when it matches the literal's
      // default type (e.g. CAST(1 AS BIGINT) or CAST('1' AS VARCHAR)).
      out.literal_ast = nullptr;
      return out;
    }

    case ExprKind::Subscript: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      auto container = BindExpr(st, ast.args[0], cols, group_env, windows);
      if (container.is_untyped_null && ast.args[1].kind == ExprKind::String) return container;
      if (container.is_untyped_null) container = CoerceTo(st, std::move(container), Type::Utf8, ast.args[0].pos);
      if (container.type.is_list()) return BindListElement(st, container, ast.args[1], cols, group_env, windows);
      if (container.type.is_text()) {
        const Expr at = BindStringPosition(st, ast.args[1], cols, group_env, windows);
        return {detail::ExprAccess::SliceAt(container.expr, at), container.type, false, nullptr};
      }
      if (container.type.id() == TypeId::kMap) {
        const Type kt = container.type.key_field().type;
        const bool whole = container.whole;
        auto key = BindCompared(st, ast.args[1], cols, group_env, windows, kt);
        st.whole_parts = whole;
        return MapItem(st, container, std::move(key), ast.args[1].pos);
      }
      if (container.type.id() == TypeId::kStruct) {
        const auto& name = ast.args[1];
        if (name.kind != ExprKind::String)
          Fail(name.pos, "the subscript of a struct is the name of a field, as in s['a']", ErrorCode::Type);
        return BindField(std::move(container), name.text, name.pos);
      }
      Fail(ast.pos, "subscript requires a list, a map, a struct or text", ErrorCode::Type);
    }();

    case ExprKind::Call: return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
      const std::string fn = detail::FoldAscii(ast.text);
      if (ast.window) {
        if (ast.host_aggregate)
          Fail(ast.pos, "aggregate function '" + ast.text + "' of the host is not supported with OVER", ErrorCode::NotImplemented);
        if (!windows) Fail(ast.pos, "window function is not allowed in this clause");
        return BindWindowCall(st, ast, cols, group_env, *windows, expected_type);
      }
      if (IsWindowOnlyName(fn)) Fail(ast.pos, "window function '" + fn + "' requires an OVER clause");
      if (ast.host_aggregate || IsAggregateName(fn)) {
        if (!group_env || !group_env->active) {
          RefuseOuterAggregate(st, ast, cols);
          Fail(ast.pos, "aggregate function '" + fn + "' is not allowed here");
        }
        return BindAggregateCall(st, ast, cols, *group_env, expected_type);
      }
      if (ast.filter || ast.flag) {
        auto plain = ast;
        plain.filter.reset();
        plain.flag = false;
        RefuseUnsupportedCall(st, plain, cols);
        Fail(ast.pos, std::string(ast.filter ? "FILTER" : "DISTINCT") + " is only valid on aggregate functions");
      }
      if (auto bound = BindDateFunction(st, fn, ast, cols, group_env, windows)) return std::move(*bound);
      if (auto bound = BindMathFunction(st, fn, ast, cols, group_env, windows)) return std::move(*bound);

      // Conditional & null functions
      if (fn == "coalesce" || fn == "ifnull" || fn == "nvl" || fn == "greatest" || fn == "least")
        return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if ((fn == "ifnull" || fn == "nvl") && ast.args.size() != 2)
          Fail(ast.pos, (fn == "ifnull" ? "IFNULL" : "NVL") + std::string(" requires 2 arguments"));
        if (ast.args.empty()) Fail(ast.pos, fn + " requires at least 1 argument");
        std::vector<BoundVal> vals;
        vals.reserve(ast.args.size());
        for (const auto& a : ast.args) {
          vals.push_back(BindExpr(st, a, cols, group_env, windows));
        }
        std::vector<std::pair<const BoundVal*, Position>> val_refs;
        val_refs.reserve(vals.size());
        for (size_t i = 0; i < vals.size(); ++i) val_refs.emplace_back(&vals[i], ast.args[i].pos);
        std::shared_ptr<const Untyped> untyped_parts;
        std::optional<Type> unified = CommonResultType(val_refs, &untyped_parts);
        const bool has_type = unified.has_value() || expected_type.has_value();
        std::vector<size_t> untyped_params;
        if (!has_type && st.inferred_params && st.params.empty()) {
          for (const auto& bv : vals) CollectUntypedParams(bv, untyped_params);
        }
        const Type target = unified.value_or(
            expected_type.value_or(!untyped_params.empty() ? PlaceholderType(st) : Type::Int32));
        std::vector<Expr> exprs;
        exprs.reserve(vals.size());
        for (auto& bv : vals) {
          if (!has_type) RecordParamDefault(st, bv, Type::Int32);
          auto cv = has_type ? CoerceTo(st, std::move(bv), target, ast.pos, untyped_parts)
                             : BoundVal{RewriteUntypedNullExpr(std::move(bv.expr), target), target, false,
                                        bv.literal_ast};
          exprs.push_back(std::move(cv.expr));
        }
        if (exprs.size() == 1)
          return {std::move(exprs[0]), target, !has_type, nullptr, std::move(untyped_params), false, std::move(untyped_parts)};
        Expr combined = fn == "greatest" ? Greatest(std::move(exprs))
                        : fn == "least"  ? Least(std::move(exprs))
                                         : Coalesce(std::move(exprs));
        if (untyped_parts) combined = detail::ExprAccess::WithType(combined, target);
        return {std::move(combined), target, !has_type, nullptr, std::move(untyped_params), false, std::move(untyped_parts)};
      }();
      if (fn == "typeof") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, "TYPEOF requires 1 argument");
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (!v.is_untyped_null) {
          Schema check_schema;
          std::unordered_set<std::string_view> seen;
          auto add_field = [&](const std::string& phys, const Type& type, bool nullable) {
            if (seen.insert(phys).second) check_schema.fields.push_back({phys, type, nullable, {}});
          };
          for (const auto& c : cols) add_field(c.physical, c.type, c.nullable);
          if (group_env) {
            for (const auto& k : group_env->keys) add_field(k.physical, k.type, true);
            for (const auto& a : group_env->aggs) add_field(a.physical, a.result_type, true);
          }
          if (windows) {
            for (const auto& w : *windows) add_field(w.physical, w.result_type, true);
          }
          // An element has a type only inside of the functions around it.
          for (auto i = st.elements.size(); i-- > 0;)
            v.expr = detail::ExprAccess::ListApply(LitNull(Type::List(st.elements[i].second.type)), static_cast<int64_t>(i), v.expr);
          v.type = detail::BindSelect(detail::BindInput(check_schema), {v.expr}).schema.fields.front().type;
          for (size_t i = 0; i < st.elements.size(); ++i) v.type = Type(v.type.value_field().type);
        }
        auto sql_type_name = [](const auto& self, const Type& t) -> std::string {
          switch (t.id()) {
            case TypeId::Boolean: return "BOOLEAN";
            case TypeId::Int8: return "TINYINT";
            case TypeId::Int16: return "SMALLINT";
            case TypeId::Int32: return "INTEGER";
            case TypeId::Int64: return "BIGINT";
            case TypeId::UInt8: return "UTINYINT";
            case TypeId::UInt16: return "USMALLINT";
            case TypeId::UInt32: return "UINTEGER";
            case TypeId::UInt64: return "UBIGINT";
            case TypeId::Float32: return "FLOAT";
            case TypeId::Float64: return "DOUBLE";
            case TypeId::Decimal128:
              return "DECIMAL(" + std::to_string(t.precision()) + "," + std::to_string(t.scale()) + ")";
            case TypeId::Utf8: case TypeId::kLargeUtf8: return "VARCHAR";
            case TypeId::Binary: case TypeId::kLargeBinary: return "BLOB";
            case TypeId::Date32: case TypeId::kDate64: return "DATE";
            case TypeId::Timestamp:
              if (!t.timezone().empty()) return "TIMESTAMP WITH TIME ZONE";
              if (t.unit() == TimeUnit::Second) return "TIMESTAMP_S";
              if (t.unit() == TimeUnit::Milli) return "TIMESTAMP_MS";
              if (t.unit() == TimeUnit::Nano) return "TIMESTAMP_NS";
              return "TIMESTAMP";
            case TypeId::kTime32: case TypeId::kTime64:
              return t.unit() == TimeUnit::Nano ? "TIME_NS" : "TIME";
            case TypeId::kDuration: return "INTERVAL";
            case TypeId::kList: case TypeId::kLargeList:
              return self(self, t.value_field().type) + "[]";
            case TypeId::kMap:
              return "MAP(" + self(self, t.key_field().type) + ", " + self(self, t.item_field().type) + ")";
            case TypeId::kStruct: {
              std::string s = "STRUCT(";
              for (size_t i = 0; i < t.fields().size(); ++i) {
                if (i) s += ", ";
                const auto& fname = t.fields()[i].name;
                const bool simple = !fname.empty() &&
                    (std::isalpha(static_cast<unsigned char>(fname[0])) || fname[0] == '_') &&
                    std::all_of(fname.begin(), fname.end(), [](unsigned char c) { return std::isalnum(c) || c == '_'; });
                if (simple) {
                  s += fname;
                } else {
                  s += '"';
                  for (char c : fname) { if (c == '"') s += '"'; s += c; }
                  s += '"';
                }
                s += " " + self(self, t.fields()[i].type);
              }
              return s + ")";
            }
          }
          return t.ToString();
        };
        std::string name = v.is_untyped_null ? "\"NULL\"" : sql_type_name(sql_type_name, v.type);
        return {LitUtf8(std::move(name)), Type::Utf8, false, nullptr};
      }();
      if (fn == "nullif") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, "NULLIF requires 2 arguments");
        auto a = BindExpr(st, ast.args[0], cols, group_env, windows);
        auto b = BindCompared(st, ast.args[1], cols, group_env, windows);
        st.whole_parts = a.whole;  // The other one is only compared.
        const bool all_untyped = a.is_untyped_null && b.is_untyped_null;
        const bool untyped = all_untyped && !expected_type;
        std::vector<size_t> untyped_params;
        if (untyped && st.inferred_params && st.params.empty()) {
          CollectUntypedParams(a, untyped_params);
          CollectUntypedParams(b, untyped_params);
          RecordParamDefault(st, a, Type::Int32);
          RecordParamDefault(st, b, Type::Int32);
        }
        if (all_untyped && expected_type) {
          a = CoerceTo(st, std::move(a), *expected_type, ast.args[0].pos);
          b = CoerceTo(st, std::move(b), *expected_type, ast.args[1].pos);
        }
        if (a.is_untyped_null || b.is_untyped_null) {
          auto parts = CommonUntyped(a, b, ast.pos);
          auto [au, bu] = UnifyPair(st, std::move(a), std::move(b), ast.pos);
          return {NullIf(std::move(au.expr), std::move(bu.expr)), au.type, untyped, nullptr, std::move(untyped_params), false, std::move(parts)};
        }
        // The result is the first argument as it was, also if the comparison needs another type. It stands only once in
        // the expression, because one inside of the other would make that grow by powers.
        const auto keep = [&](Expr value) -> BoundVal { return {std::move(value), a.type, false, nullptr}; };
        if (!IsQuotedStringLiteral(a)) ReadQuotedTimes(st, std::array{&a, &b}, ast.pos);
        NarrowComparisonLiterals(a, {&b, 1});
        if ((a.type.is_nested() || b.type.is_nested()) && (a.type != b.type || a.untyped_parts || b.untyped_parts)) {
          const auto value = UnifyForCompare(st, a, std::move(b), ast.pos).second.expr;
          const bool open = a.untyped_parts != nullptr;
          return {detail::ExprAccess::NullIfNested(a.expr, a.type, value, open), a.type, false, nullptr, {}, false, a.untyped_parts};
        }
        if (a.type == b.type) return keep(NullIf(a.expr, b.expr));
        if (IsQuotedStringLiteral(a)) {
          const auto [au, bu] = UnifyPair(st, a, std::move(b), ast.pos);
          return keep(IfElse(au.expr.Equal(bu.expr), LitNull(a.type), a.expr));
        }
        const bool fits = DecimalCommonFits(a.type, b.type);
        const auto common = IsQuotedStringLiteral(b) ? a.type : fits ? CommonSqlType(a.type, b.type, ast.pos) : b.type;
        // A constant takes the first type if a value of that type equals it. 2.5 is not equal to any INTEGER, so the first
        // argument stays. Numbers beside a DOUBLE are compared as DOUBLE, which can round them.
        const bool exact = !a.type.is_floating() && !b.type.is_floating();
        if (exact && !IsQuotedStringLiteral(b) && detail::ExprAccess::Get(b.expr).op == detail::Op::Literal) {
          const auto constant = FoldConstantVal(st, CastTo(st, b, a.type, ast.pos, true));
          const auto back = CastTo(st, constant, b.type, ast.pos, true);
          // But a decimal from Arrow can be larger than its type, and then it can also equal a constant that is.
          const bool too_large = a.type.id() == TypeId::Decimal128 && detail::ExprAccess::Get(constant.expr).op == detail::Op::TypedNull;
          const auto same = too_large ? std::nullopt : TryFoldConstant(st.session, back.expr.Equal(b.expr), Type::Boolean);
          if (same) {
            const auto& equal = detail::ExprAccess::Get(*same);
            return keep(equal.op == detail::Op::Literal && equal.value ? NullIf(a.expr, constant.expr) : a.expr);
          }
        }
        if (common == a.type && !a.type.is_duration()) return keep(NullIf(a.expr, CoerceTo(st, std::move(b), a.type, ast.pos).expr));
        return keep(detail::ExprAccess::NullIfEqual(a.expr, std::move(b.expr)));
      }();
      if (fn == "if" || fn == "iff") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 3) Fail(ast.pos, (fn == "if" ? "IF" : "IFF") + std::string(" requires 3 arguments"));
        auto c = CoerceTo(st, BindExpr(st, ast.args[0], cols, group_env, windows, Type::Boolean), Type::Boolean, ast.pos);
        auto t = BindExpr(st, ast.args[1], cols, group_env, windows);
        auto e = BindExpr(st, ast.args[2], cols, group_env, windows);
        st.whole_parts = t.whole && e.whole;
        const bool all_untyped = t.is_untyped_null && e.is_untyped_null;
        const bool untyped = all_untyped && !expected_type;
        std::vector<size_t> untyped_params;
        if (untyped && st.inferred_params && st.params.empty()) {
          CollectUntypedParams(t, untyped_params);
          CollectUntypedParams(e, untyped_params);
          RecordParamDefault(st, t, Type::Int32);
          RecordParamDefault(st, e, Type::Int32);
        }
        if (all_untyped && expected_type) {
          t = CoerceTo(st, std::move(t), *expected_type, ast.args[1].pos);
          e = CoerceTo(st, std::move(e), *expected_type, ast.args[2].pos);
        }
        auto parts = CommonUntyped(t, e, ast.pos);
        auto [tu, eu] = UnifyValues(st, std::move(t), std::move(e), ast.pos);
        return {IfElse(std::move(c.expr), std::move(tu.expr), std::move(eu.expr)), tu.type, untyped, nullptr, std::move(untyped_params), false, std::move(parts)};
      }();

      // Math functions
      if (fn == "abs" || fn == "floor" || fn == "ceil" || fn == "ceiling") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, expected_type);
        KeepColumnType(st, v);
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), fn == "abs" ? Type(Type::Int64) : Type(Type::Float64), ast.pos);
        if (fn == "abs") return {v.expr.Abs(), v.type, false, nullptr};
        const Type out_t = (v.type.id() == TypeId::Decimal128) ? Type::Decimal128(v.type.precision(), 0) : v.type;
        if (fn == "floor") return {v.expr.Floor(), out_t, false, nullptr};
        return {v.expr.Ceil(), out_t, false, nullptr};
      }();
      if (fn == "round" || fn == "round_even" || fn == "roundbankers") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        const bool to_even = fn != "round";
        if (to_even && ast.args.size() != 2) Fail(ast.pos, fn + " requires 2 arguments: a number and how many digits stay after the point");
        if (ast.args.empty() || ast.args.size() > 2) Fail(ast.pos, "ROUND requires 1 or 2 arguments");
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, expected_type);
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), Type::Float64, ast.pos);
        int32_t digits = 0;
        if (ast.args.size() == 2) {
          const int64_t d64 = RequireConstInt(ast.args[1], to_even ? fn + " digits" : "ROUND digits");
          if (d64 < std::numeric_limits<int32_t>::min() || d64 > std::numeric_limits<int32_t>::max())
            Fail(ast.args[1].pos, (to_even ? fn : "ROUND") + " digits out of range");
          digits = static_cast<int32_t>(d64);
        }
        const Type out_t = (v.type.id() == TypeId::Decimal128)
                               ? Type::Decimal128(v.type.precision(), std::clamp<int>(digits, 0, v.type.scale()))
                               : v.type;
        return {to_even ? detail::ExprAccess::RoundEven(v.expr, digits) : v.expr.Round(digits), out_t, false, nullptr};
      }();
      if (fn == "trunc") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.empty() || ast.args.size() > 2) Fail(ast.pos, "TRUNC requires 1 or 2 arguments");
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, expected_type);
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), Type::Int64, ast.pos);
        int32_t digits = 0;
        if (ast.args.size() == 2) {
          const int64_t d64 = RequireConstInt(ast.args[1], "TRUNC digits");
          if (d64 < std::numeric_limits<int32_t>::min() || d64 > std::numeric_limits<int32_t>::max())
            Fail(ast.args[1].pos, "TRUNC digits out of range");
          digits = static_cast<int32_t>(d64);
        }
        const Type out_t = (v.type.id() == TypeId::Decimal128)
                               ? Type::Decimal128(v.type.precision(), std::clamp<int>(digits, 0, v.type.scale()))
                               : v.type;
        return {v.expr.Trunc(digits), out_t, false, nullptr};
      }();
      if (fn == "sqrt" || fn == "ln" || fn == "log10" || fn == "log2" || fn == "exp" || fn == "sign")
        return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), Type::Float64, ast.pos);
        if (fn == "sign") return {v.expr.Sign(), Type::Int8, false, nullptr};
        if (fn == "sqrt") return {v.expr.Sqrt(), Type::Float64, false, nullptr};
        if (fn == "ln") return {v.expr.Ln(), Type::Float64, false, nullptr};
        if (fn == "log10") return {v.expr.Log10(), Type::Float64, false, nullptr};
        if (fn == "log2") return {v.expr.Log2(), Type::Float64, false, nullptr};
        return {v.expr.Exp(), Type::Float64, false, nullptr};
      }();
      if (fn == "log") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.empty() || ast.args.size() > 2) Fail(ast.pos, "LOG requires 1 or 2 arguments");
        if (ast.args.size() == 1) {
          auto v = BindExpr(st, ast.args[0], cols, group_env, windows);
          if (v.is_untyped_null) v = CoerceTo(st, std::move(v), Type::Float64, ast.pos);
          return {v.expr.Log10(), Type::Float64, false, nullptr};
        }
        auto base = BindExpr(st, ast.args[0], cols, group_env, windows);
        auto x = BindExpr(st, ast.args[1], cols, group_env, windows);
        if (base.is_untyped_null) base = CoerceTo(st, std::move(base), Type::Float64, ast.pos);
        if (x.is_untyped_null) x = CoerceTo(st, std::move(x), Type::Float64, ast.pos);
        return {x.expr.Log10().Divide(base.expr.Log10()), Type::Float64, false, nullptr};
      }();
      if (fn == "power" || fn == "pow") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, fn + " requires 2 arguments");
        auto base = BindExpr(st, ast.args[0], cols, group_env, windows);
        auto exp = BindExpr(st, ast.args[1], cols, group_env, windows);
        return BindPower(st, fn, std::move(base), std::move(exp), ast.pos);
      }();
      if (fn == "mod") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, "MOD requires 2 arguments");
        auto synthetic = Node(ExprKind::Binary, ast.pos, "%");
        synthetic.args = ast.args;
        SetNesting(synthetic);
        return BindExpr(st, synthetic, cols, group_env, windows, expected_type);
      }();
      if (fn == "pi") {
        if (!ast.args.empty()) Fail(ast.pos, "PI takes no arguments");
        return {Lit(std::numbers::pi), Type::Float64, false, nullptr};
      }
      if (fn == "version") {
        if (!ast.args.empty()) Fail(ast.pos, "VERSION takes no arguments");
        return {LitUtf8(QUIXOTE_VERSION), Type::Utf8, false, nullptr};
      }

      // Date / time functions
      if (fn == "current_date" || fn == "today") {
        if (!ast.args.empty()) Fail(ast.pos, fn + " takes no arguments");
        return {Lit(st.StatementDate()), Type::Date32, false, nullptr};
      }
      if (const bool local = fn == "current_localtimestamp"; local || IsNow(fn)) {
        if (!ast.args.empty()) Fail(ast.pos, fn + " takes no arguments");
        const Type type = local ? Type::TimestampUs() : Type::TimestampUtc();
        return {LitTicks(st.statement.time_us, type), type, false, nullptr};
      }
      if (fn == "year" || fn == "month" || fn == "day" || fn == "hour" || fn == "minute" || fn == "second")
        return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
        const Type def_t = (fn == "hour" || fn == "minute" || fn == "second") ? Type::TimestampUs() : Type::Date32;
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, def_t);
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), def_t, ast.pos);
        if (v.literal_ast && v.literal_ast->kind == ExprKind::String) v = CoerceTo(st, std::move(v), def_t, ast.pos);
        // A DATE is midnight. Every DATE fits a TIMESTAMP in milliseconds, and a Date64 keeps its time of day.
        if (def_t == Type::TimestampUs() && v.type.is_date())
          v = CoerceTo(st, std::move(v), Type::Timestamp(TimeUnit::Milli), ast.pos);
        if (fn == "year") return {v.expr.Year(), Type::Int64, false, nullptr};
        if (fn == "month") return {v.expr.Month(), Type::Int64, false, nullptr};
        if (fn == "day") return {v.expr.Day(), Type::Int64, false, nullptr};
        if (fn == "hour") return {v.expr.Hour(), Type::Int64, false, nullptr};
        if (fn == "minute") return {v.expr.Minute(), Type::Int64, false, nullptr};
        return {v.expr.Second(), Type::Int64, false, nullptr};
      }();
      if (fn == "dow" || fn == "dayofweek" || fn == "weekday" || fn == "isodow" ||
          fn == "doy" || fn == "dayofyear" || fn == "week" || fn == "weekofyear" ||
          fn == "quarter" || fn == "epoch") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
        const Type def_t = (fn == "epoch") ? Type::TimestampUs() : Type::Date32;
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, def_t);
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), def_t, ast.pos);
        if (v.literal_ast && v.literal_ast->kind == ExprKind::String) v = CoerceTo(st, std::move(v), def_t, ast.pos);
        if (fn == "dow" || fn == "dayofweek" || fn == "weekday") return {v.expr.DayOfWeek(), Type::Int64, false, nullptr};
        if (fn == "isodow") return {v.expr.IsoDayOfWeek(), Type::Int64, false, nullptr};
        if (fn == "doy" || fn == "dayofyear") return {v.expr.DayOfYear(), Type::Int64, false, nullptr};
        if (fn == "week" || fn == "weekofyear") return {v.expr.Week(), Type::Int64, false, nullptr};
        if (fn == "quarter") return {v.expr.Quarter(), Type::Int64, false, nullptr};
        return {v.expr.Epoch(), Type::Float64, false, nullptr};
      }();
      if (fn == "date_part") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, "DATE_PART requires (unit, expr)");
        const std::string raw_unit = RequireConstString(ast.args[0], "DATE_PART unit");
        std::string unit = detail::FoldAscii(raw_unit);
        if (unit == "years" || unit == "quarters" || unit == "months" || unit == "weeks" ||
            unit == "days" || unit == "hours" || unit == "minutes" || unit == "seconds" ||
            unit == "milliseconds" || unit == "microseconds") {
          unit.pop_back();
        }
        if (unit != "year" && unit != "quarter" && unit != "month" && unit != "week" &&
            unit != "weekofyear" && unit != "day" && unit != "hour" && unit != "minute" &&
            unit != "second" && unit != "millisecond" && unit != "microsecond" && unit != "dow" &&
            unit != "dayofweek" && unit != "weekday" && unit != "isodow" && unit != "doy" &&
            unit != "dayofyear" && unit != "isoyear" && unit != "yearweek" && unit != "epoch") {
          Fail(ast.args[0].pos, "unsupported DATE_PART/EXTRACT unit: " + raw_unit);
        }
        ExprAst synthetic = ast;
        synthetic.text = std::move(unit);
        synthetic.args = {ast.args[1]};
        return BindExpr(st, synthetic, cols, group_env, windows, expected_type);
      }();
      if (fn == "date_trunc") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, "DATE_TRUNC requires (unit, expr)");
        std::string unit = detail::FoldAscii(RequireConstString(ast.args[0], "DATE_TRUNC unit"));
        if (unit == "years" || unit == "quarters" || unit == "months" || unit == "weeks" ||
            unit == "days" || unit == "hours" || unit == "minutes" || unit == "seconds") {
          unit.pop_back();
        }
        const Type null_t = (unit == "hour" || unit == "minute" || unit == "second")
                                ? Type::TimestampUs()
                                : Type::Date32;
        auto v = BindExpr(st, ast.args[1], cols, group_env, windows, Type::TimestampUs());
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), null_t, ast.pos);
        if (v.literal_ast && v.literal_ast->kind == ExprKind::String)
          v = CoerceTo(st, std::move(v), Type::TimestampUs(), ast.pos);
        if (null_t == Type::TimestampUs() && v.type.is_date()) {  // See hour() above.
          const auto date = v.type;
          v = CoerceTo(st, std::move(v), Type::Timestamp(TimeUnit::Milli), ast.pos);
          v = {v.expr.DateTrunc(unit), v.type, false, nullptr};
          return CoerceTo(st, std::move(v), date, ast.pos);
        }
        return {v.expr.DateTrunc(unit), v.type, false, nullptr};
      }();
      if (fn == "date_add_days") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, "DATE_ADD_DAYS requires (date, days)");
        auto d = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Date32);
        if (d.is_untyped_null) d = CoerceTo(st, std::move(d), Type::Date32, ast.pos);
        auto n = CoerceTo(st, BindExpr(st, ast.args[1], cols, group_env, windows, Type::Int64), Type::Int64, ast.pos);
        return {d.expr.DateAddDays(n.expr), d.type, false, nullptr};
      }();
      if (fn == "date_diff_days") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, "DATE_DIFF_DAYS requires (end_date, start_date)");
        auto a = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Date32);
        auto b = BindExpr(st, ast.args[1], cols, group_env, windows, Type::Date32);
        auto [au, bu] = UnifyPair(st, std::move(a), std::move(b), ast.pos);
        return {au.expr.DateDiffDays(bu.expr), Type::Int64, false, nullptr};
      }();
      if (fn == "datediff" || fn == "date_diff") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 3) Fail(ast.pos, "DATEDIFF requires (unit, start, end)");
        const std::string unit = NormalizeIntervalUnit(
            RequireConstString(ast.args[0], "DATEDIFF unit"), ast.args[0].pos, "DATEDIFF");
        const Type def_t = IsDateOnlyIntervalUnit(unit) ? Type::Date32 : Type::TimestampUs();
        auto start = BindExpr(st, ast.args[1], cols, group_env, windows);
        auto end = BindExpr(st, ast.args[2], cols, group_env, windows);
        auto null_target = [&](const BoundVal& peer) {
          return (peer.literal_ast && peer.literal_ast->kind == ExprKind::String) ? def_t : peer.type;
        };
        if (start.is_untyped_null && end.is_untyped_null) {
          start = CoerceTo(st, std::move(start), def_t, ast.pos);
          end = CoerceTo(st, std::move(end), def_t, ast.pos);
        } else if (start.is_untyped_null) {
          start = CoerceTo(st, std::move(start), null_target(end), ast.pos);
        } else if (end.is_untyped_null) {
          end = CoerceTo(st, std::move(end), null_target(start), ast.pos);
        }
        auto string_target = [](Type peer) {
          if (peer.is_time()) return peer.unit() == TimeUnit::Nano ? peer : Type::Time(TimeUnit::Micro);
          if (peer.id() == TypeId::Timestamp) {
            return Type::Timestamp(peer.unit() == TimeUnit::Nano ? TimeUnit::Nano : TimeUnit::Micro, peer.timezone());
          }
          return Type::TimestampUs();
        };
        if (start.literal_ast && start.literal_ast->kind == ExprKind::String)
          start = CoerceTo(st, std::move(start), string_target(end.type), ast.args[1].pos);
        if (end.literal_ast && end.literal_ast->kind == ExprKind::String)
          end = CoerceTo(st, std::move(end), string_target(start.type), ast.args[2].pos);
        return {end.expr.DateDiff(unit, start.expr), Type::Int64, false, nullptr};
      }();

      // String functions
      if (auto bound = BindTextFunction(st, fn, ast, cols, group_env, windows)) return std::move(*bound);
      if (fn == "length" || fn == "char_length" || fn == "character_length")
        return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), Type::Utf8, ast.pos);
        if (v.type.is_list()) return {v.expr.ListLength(), Type::Int64, false, nullptr};
        return {v.expr.Length(), Type::Int64, false, nullptr};
      }();
      if (fn == "octet_length" || fn == "byte_length" || fn == "strlen") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), Type::Utf8, ast.pos);
        return {v.expr.ByteLength(), Type::Int64, false, nullptr};
      }();
      if (fn == "lower" || fn == "lcase" || fn == "upper" || fn == "ucase") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
        auto v = CoerceTo(st, BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8), Type::Utf8, ast.pos);
        if (fn == "lower" || fn == "lcase") return {v.expr.Lower(), v.type, false, nullptr};
        return {v.expr.Upper(), v.type, false, nullptr};
      }();
      if (fn == "from_hex") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        // Hex text to bytes, folded at plan time (X'...' literals parse as from_hex): the
        // argument must be a constant, such as a literal or a bound parameter.
        if (ast.args.size() != 1) Fail(ast.pos, "from_hex takes one argument");
        const auto arg = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        const auto& arg_node = detail::ExprAccess::Get(arg.expr);
        if (arg.is_untyped_null || arg_node.op == detail::Op::TypedNull)
          return {arg.is_untyped_null ? RewriteUntypedNullExpr(arg.expr, Type::Binary()) : LitNull(Type::Binary()), Type::Binary(), false, nullptr};  // from_hex(NULL) is NULL
        if (arg_node.op != detail::Op::Literal || !arg.type.is_text())
          Fail(ast.pos, "from_hex requires a constant string", ErrorCode::NotImplemented);
        const auto& hex = arg_node.name;
        if (hex.size() % 2) Fail(ast.pos, "hex literal needs an even number of digits");
        std::string bytes;
        bytes.reserve(hex.size() / 2);
        const auto digit = [&](char c) -> int {
          if (c >= '0' && c <= '9') return c - '0';
          if (c >= 'a' && c <= 'f') return c - 'a' + 10;
          if (c >= 'A' && c <= 'F') return c - 'A' + 10;
          Fail(ast.pos, "invalid hex digit in literal");
        };
        for (size_t i = 0; i < hex.size(); i += 2) bytes.push_back(static_cast<char>(digit(hex[i]) * 16 + digit(hex[i + 1])));
        return {LitBinary(bytes), Type::Binary(), false, nullptr};
      }();
      if (fn == "concat") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        // SQL CONCAT ignores NULL arguments (unlike || which propagates NULL).
        if (ast.args.empty()) return {LitUtf8(""), Type::Utf8, false, nullptr};
        std::vector<BoundVal> values;
        std::vector<Position> at;
        for (const auto& a : ast.args) {
          values.push_back(BindExpr(st, a, cols, group_env, windows));
          at.push_back(a.pos);
        }
        if (std::ranges::any_of(values, [](const BoundVal& value) { return !value.is_untyped_null && value.type.is_list(); }))
          return JoinLists(st, std::move(values), at, fn, true);
        std::vector<Expr> parts;
        for (size_t i = 0; i < values.size(); ++i)
          parts.push_back(Coalesce({CoerceTo(st, std::move(values[i]), Type::Utf8, at[i]).expr, LitUtf8("")}));
        return {FoldBalanced(std::move(parts), &Expr::Concat), Type::Utf8, false, nullptr};
      }();
      if (fn == "concat_ws") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() < 2) Fail(ast.pos, "CONCAT_WS requires separator and at least 1 value");
        auto sep = CoerceTo(st, BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8), Type::Utf8, ast.args[0].pos);
        std::vector<Expr> parts;
        parts.reserve(ast.args.size() - 1);
        for (size_t i = 1; i < ast.args.size(); ++i) {
          auto v = CoerceTo(st, BindExpr(st, ast.args[i], cols, group_env, windows, Type::Utf8), Type::Utf8, ast.args[i].pos);
          parts.push_back(std::move(v.expr));
        }
        return {detail::ExprAccess::ConcatWs(std::move(sep.expr), std::move(parts)), Type::Utf8, false, nullptr};
      }();
      if (fn == "replace" || fn == "contains" || fn == "starts_with" || fn == "prefix" || fn == "ends_with" || fn == "suffix")
        return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        const size_t count = fn == "replace" ? 3 : 2;
        if (ast.args.size() != count) Fail(ast.pos, fn + " requires " + std::to_string(count) + " arguments");
        std::vector<BoundVal> texts;
        for (const auto& arg : ast.args) {
          auto v = BindExpr(st, arg, cols, group_env, windows, Type::Utf8);
          // Only the first one can be a number, which becomes a text.
          if (!texts.empty() && !v.is_untyped_null && !v.type.is_text()) Fail(arg.pos, fn + " requires a string, got " + v.type.ToString(), ErrorCode::Type);
          texts.push_back(CoerceTo(st, std::move(v), Type::Utf8, arg.pos));
        }
        if (count == 3) return {detail::ExprAccess::Replace(texts[0].expr, texts[1].expr, texts[2].expr), texts[0].type, false, nullptr};
        const auto place = fn == "contains" ? detail::TextPlace::Anywhere : fn == "starts_with" || fn == "prefix" ? detail::TextPlace::Begin : detail::TextPlace::End;
        return {detail::ExprAccess::FindText(texts[0].expr, texts[1].expr, place), Type::Boolean, false, nullptr};
      }();
      if (fn == "string_split" || fn == "str_split" || fn == "split" || fn == "string_to_array")
        return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, fn + " requires a string and a separator");
        const auto text = [&](const ExprAst& arg) {
          auto v = BindExpr(st, arg, cols, group_env, windows, Type::Utf8);
          if (v.is_untyped_null) v = CoerceTo(st, std::move(v), Type::Utf8, arg.pos);
          if (!v.type.is_text()) Fail(arg.pos, fn + " requires a string, got " + v.type.ToString(), ErrorCode::Type);
          return v;
        };
        auto whole = text(ast.args[0]);
        return {detail::ExprAccess::Split(whole.expr, text(ast.args[1]).expr), Type::List(whole.type), false, nullptr};
      }();
      if (fn == "split_part") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 3) Fail(ast.pos, "SPLIT_PART requires 3 arguments");
        auto s = CoerceTo(st, BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8), Type::Utf8, ast.args[0].pos);
        return {s.expr.SplitPart(RequireConstString(ast.args[1], "SPLIT_PART delimiter"),
                                 RequireConstInt(ast.args[2], "SPLIT_PART index")),
                s.type, false, nullptr};
      }();
      if (fn == "left" || fn == "right" || fn == "repeat") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, fn + " requires 2 arguments");
        auto s = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (s.is_untyped_null) s = CoerceTo(st, std::move(s), Type::Utf8, ast.args[0].pos);
        else RecordParamType(st, s, Type::Utf8);
        auto n = BindExpr(st, ast.args[1], cols, group_env, windows, Type::Int64);
        if (n.is_untyped_null) n = CoerceTo(st, std::move(n), Type::Int64, ast.args[1].pos);
        else RecordParamType(st, n, Type::Int64);
        if (!s.type.is_text()) Fail(ast.args[0].pos, fn + " requires a string argument", ErrorCode::Type);
        if (!n.type.integer_bits()) Fail(ast.args[1].pos, fn + " requires an integer count", ErrorCode::Type);
        Expr res = fn == "left" ? s.expr.Left(std::move(n.expr))
                 : fn == "right" ? s.expr.Right(std::move(n.expr))
                 : s.expr.Repeat(std::move(n.expr));
        return {std::move(res), s.type, false, nullptr};
      }();
      if (fn == "lpad" || fn == "rpad") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2 && ast.args.size() != 3) Fail(ast.pos, fn + " requires 2 or 3 arguments");
        auto s = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (s.is_untyped_null) s = CoerceTo(st, std::move(s), Type::Utf8, ast.args[0].pos);
        else RecordParamType(st, s, Type::Utf8);
        auto n = BindExpr(st, ast.args[1], cols, group_env, windows, Type::Int64);
        if (n.is_untyped_null) n = CoerceTo(st, std::move(n), Type::Int64, ast.args[1].pos);
        else RecordParamType(st, n, Type::Int64);
        if (!s.type.is_text()) Fail(ast.args[0].pos, fn + " requires a string argument", ErrorCode::Type);
        if (!n.type.integer_bits()) Fail(ast.args[1].pos, fn + " requires an integer length", ErrorCode::Type);
        Type out_t = s.type;
        std::optional<Expr> pad_expr;
        if (ast.args.size() == 3) {
          auto p = BindExpr(st, ast.args[2], cols, group_env, windows, Type::Utf8);
          if (p.is_untyped_null) p = CoerceTo(st, std::move(p), Type::Utf8, ast.args[2].pos);
          else RecordParamType(st, p, Type::Utf8);
          if (!p.type.is_text()) Fail(ast.args[2].pos, fn + " requires a string pad", ErrorCode::Type);
          if (p.type.offset_width() == 8) out_t = p.type;
          pad_expr = std::move(p.expr);
        }
        Expr res = fn == "lpad" ? s.expr.LPad(std::move(n.expr), std::move(pad_expr))
                                : s.expr.RPad(std::move(n.expr), std::move(pad_expr));
        return {std::move(res), out_t, false, nullptr};
      }();
      if (fn == "reverse") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, "REVERSE requires 1 argument");
        auto s = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (s.is_untyped_null) s = CoerceTo(st, std::move(s), Type::Utf8, ast.args[0].pos);
        else RecordParamType(st, s, Type::Utf8);
        if (!s.type.is_text()) Fail(ast.args[0].pos, "REVERSE requires a string argument", ErrorCode::Type);
        return {s.expr.Reverse(), s.type, false, nullptr};
      }();
      if (fn == "strpos" || fn == "instr") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, fn + " requires 2 arguments");
        auto s = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (s.is_untyped_null) s = CoerceTo(st, std::move(s), Type::Utf8, ast.args[0].pos);
        else RecordParamType(st, s, Type::Utf8);
        auto needle = BindExpr(st, ast.args[1], cols, group_env, windows, Type::Utf8);
        if (needle.is_untyped_null) needle = CoerceTo(st, std::move(needle), Type::Utf8, ast.args[1].pos);
        else RecordParamType(st, needle, Type::Utf8);
        if (!s.type.is_text() || !needle.type.is_text())
          Fail(ast.pos, fn + " requires string arguments", ErrorCode::Type);
        return {s.expr.Strpos(std::move(needle.expr)), Type::Int64, false, nullptr};
      }();
      if (fn == "initcap") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, "INITCAP requires 1 argument");
        auto s = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (s.is_untyped_null) s = CoerceTo(st, std::move(s), Type::Utf8, ast.args[0].pos);
        else RecordParamType(st, s, Type::Utf8);
        if (!s.type.is_text()) Fail(ast.args[0].pos, "INITCAP requires a string argument", ErrorCode::Type);
        return {s.expr.InitCap(), s.type, false, nullptr};
      }();
      if (fn == "ascii") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, "ASCII requires 1 argument");
        auto s = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (s.is_untyped_null) s = CoerceTo(st, std::move(s), Type::Utf8, ast.args[0].pos);
        else RecordParamType(st, s, Type::Utf8);
        if (!s.type.is_text()) Fail(ast.args[0].pos, "ASCII requires a string argument", ErrorCode::Type);
        return {s.expr.Ascii(), Type::Int32, false, nullptr};
      }();
      if (fn == "chr") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, "CHR requires 1 argument");
        auto n = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Int32);
        if (n.is_untyped_null) n = CoerceTo(st, std::move(n), Type::Int32, ast.args[0].pos);
        else RecordParamType(st, n, Type::Int32);
        if (!n.type.integer_bits()) Fail(ast.args[0].pos, "CHR requires an integer argument", ErrorCode::Type);
        return {n.expr.Chr(), Type::Utf8, false, nullptr};
      }();
      if (fn == "translate") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 3) Fail(ast.pos, "TRANSLATE requires 3 arguments");
        auto s = BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8);
        if (s.is_untyped_null) s = CoerceTo(st, std::move(s), Type::Utf8, ast.args[0].pos);
        else RecordParamType(st, s, Type::Utf8);
        auto from = BindExpr(st, ast.args[1], cols, group_env, windows, Type::Utf8);
        if (from.is_untyped_null) from = CoerceTo(st, std::move(from), Type::Utf8, ast.args[1].pos);
        else RecordParamType(st, from, Type::Utf8);
        auto to = BindExpr(st, ast.args[2], cols, group_env, windows, Type::Utf8);
        if (to.is_untyped_null) to = CoerceTo(st, std::move(to), Type::Utf8, ast.args[2].pos);
        else RecordParamType(st, to, Type::Utf8);
        if (!s.type.is_text() || !from.type.is_text() || !to.type.is_text())
          Fail(ast.pos, "TRANSLATE requires string arguments", ErrorCode::Type);
        const Type out_t = (s.type.offset_width() == 8 || to.type.offset_width() == 8) ? Type::LargeUtf8() : Type::Utf8;
        return {s.expr.Translate(std::move(from.expr), std::move(to.expr)), out_t, false, nullptr};
      }();
      if (fn == "regexp_matches" || fn == "regexp_like") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2 && ast.args.size() != 3) Fail(ast.pos, fn + " requires 2 or 3 arguments");
        auto s = CoerceTo(st, BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8), Type::Utf8, ast.args[0].pos);
        const auto* options = ast.args.size() == 3 ? &ast.args[2] : nullptr;
        return {s.expr.RegexpLike(RegexWithOptions(ast.args[1], options, fn)), Type::Boolean, false, nullptr};
      }();
      if (fn == "regexp_extract") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() < 2 || ast.args.size() > 4) Fail(ast.pos, "REGEXP_EXTRACT requires 2 to 4 arguments");
        auto s = CoerceTo(st, BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8), Type::Utf8, ast.args[0].pos);
        // The options can follow the pattern or the group.
        const bool no_group = ast.args.size() == 3 && ast.args[2].kind == ExprKind::String;
        const int64_t grp = ast.args.size() > 2 && !no_group ? RequireConstInt(ast.args[2], "REGEXP_EXTRACT group") : 0;
        const auto* options = no_group || ast.args.size() == 4 ? &ast.args.back() : nullptr;
        return {s.expr.RegexpExtract(RegexWithOptions(ast.args[1], options, "REGEXP_EXTRACT"), grp), s.type, false, nullptr};
      }();
      if (fn == "regexp_replace") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 3 && ast.args.size() != 4) Fail(ast.pos, "REGEXP_REPLACE requires 3 or 4 arguments");
        auto s = CoerceTo(st, BindExpr(st, ast.args[0], cols, group_env, windows, Type::Utf8), Type::Utf8, ast.args[0].pos);
        bool all = false;
        const auto* options = ast.args.size() == 4 ? &ast.args[3] : nullptr;
        if (options && options->kind == ExprKind::Boolean) all = std::exchange(options, nullptr)->flag;
        const auto pattern = RegexWithOptions(ast.args[1], options, "REGEXP_REPLACE", &all);
        return {s.expr.RegexpReplace(pattern, RequireConstString(ast.args[2], "REGEXP_REPLACE replacement"), all), s.type, false, nullptr};
      }();

      // Nested functions
      if (fn == "__list_literal" || fn == "list_value" || fn == "list_pack") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        std::vector<BoundVal> values;
        std::vector<Position> at;
        for (const auto& a : ast.args) {
          values.push_back(BindExpr(st, a, cols, group_env, windows));
          at.push_back(a.pos);
        }
        return ListOf(st, std::move(values), at);
      }();
      if (fn == "struct_pack") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.empty()) Fail(ast.pos, "STRUCT_PACK requires at least 1 field");
        std::vector<std::pair<std::string, Expr>> fields;
        std::vector<Field> type_fields;
        auto untyped = std::make_shared<Untyped>();
        std::unordered_set<std::string> names;
        bool has_param = false;
        for (size_t i = 0; i < ast.args.size(); ++i) {
          std::string fname = i < ast.arg_names.size() ? ast.arg_names[i] : "f" + std::to_string(i);
          if (fname.empty()) Fail(ast.args[i].pos, "a field of a struct needs a name");
          if (!names.insert(detail::FoldAscii(fname)).second) Fail(ast.args[i].pos, "two fields of the struct have the name '" + fname + "'");
          auto v = BindExpr(st, ast.args[i], cols, group_env, windows);
          has_param |= v.has_param;
          if (v.is_untyped_null && HasUntypedParam(v)) st.types_depend = true;
          if (auto shape = ShapeOf(v); shape.untyped) untyped->parts.emplace_back(fname, std::move(shape.untyped));
          if (v.is_untyped_null) v = DefaultUntypedNull(st, std::move(v), Type::Int32);
          type_fields.push_back({fname, v.type, true, {}});
          fields.emplace_back(std::move(fname), std::move(v.expr));
        }
        return {StructPack(std::move(fields)), Type::Struct(std::move(type_fields)), false, nullptr, {}, has_param,
                untyped->parts.empty() ? nullptr : untyped};
      }();
      if (fn == "struct_field" || fn == "struct_extract") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, fn + " requires (struct, field_name)");
        auto value = BindExpr(st, ast.args[0], cols, group_env, windows);
        return BindField(std::move(value), RequireConstString(ast.args[1], fn + " field name"), ast.args[1].pos);
      }();
      if (fn == "__list_apply" && !ast.extra.empty()) return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        auto list = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (list.is_untyped_null) list = CoerceTo(st, std::move(list), Type::List(Type::Int32), ast.args[0].pos);
        if (!list.type.is_list()) Fail(ast.args[0].pos, ast.extra + " requires a list, got " + list.type.ToString(), ErrorCode::Type);
        const auto id = static_cast<int64_t>(st.elements.size());
        auto element = ElementOf(list, detail::ExprAccess::Element(id));
        element.whole = list.whole;
        const PlannerState::ElementScope scope(st, ast.param_index, std::move(element));
        auto value = BindExpr(st, ast.args[1], cols, group_env, windows);
        if (value.is_untyped_null && HasUntypedParam(value)) st.types_depend = true;
        auto untyped = ShapeOf(value).untyped;
        if (value.is_untyped_null) value = DefaultUntypedNull(st, std::move(value), Type::Int32);
        bool has_param = list.has_param || value.has_param;
        std::optional<Expr> condition;
        if (ast.args.size() > 2) {
          auto passes = CoerceTo(st, BindExpr(st, ast.args[2], cols, group_env, windows, Type::Boolean), Type::Boolean, ast.args[2].pos);
          has_param |= passes.has_param;
          condition = std::move(passes.expr);
        }
        st.whole_parts = value.whole;  // The list and the condition are only read.
        return {detail::ExprAccess::ListApply(list.expr, id, value.expr, std::move(condition)),
                list.type.offset_width() == 8 ? Type::LargeList(value.type) : Type::List(value.type), false, nullptr, {}, has_param,
                UntypedPart("", std::move(untyped))};
      }();
      if (fn == "unnest" || fn == "unlist") return BindUnnestCall(st, ast, cols, group_env, windows);
      if (fn == "list_length" || fn == "array_length" || fn == "len" || fn == "cardinality") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, fn + " requires 1 argument");
        auto v = BindExpr(st, ast.args[0], cols, group_env, windows);
        // A parameter gets a type that the function takes, so that a NULL can be bound to it.
        if (v.is_untyped_null) v = CoerceTo(st, std::move(v), fn == "len" ? Type::Utf8 : Type::List(Type::Int32), ast.args[0].pos);
        if (v.type.is_list() || (fn == "cardinality" && v.type.id() == TypeId::kMap)) return {v.expr.ListLength(), Type::Int64, false, nullptr};
        if (v.type.is_text() && fn != "cardinality") return {v.expr.Length(), Type::Int64, false, nullptr};
        Fail(ast.pos, fn + " requires a list or " + (fn == "cardinality" ? "map" : "string"), ErrorCode::Type);
      }();
      if (fn == "list_element" || fn == "list_extract" || fn == "array_extract") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, fn + " requires 2 arguments");
        auto l = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (l.is_untyped_null && fn == "array_extract") l = CoerceTo(st, std::move(l), Type::Utf8, ast.args[0].pos);
        if (l.type.is_text() && fn == "array_extract") {
          const Expr at = BindStringPosition(st, ast.args[1], cols, group_env, windows);
          return {detail::ExprAccess::SliceAt(l.expr, at), l.type, false, nullptr};
        }
        if (!l.type.is_list()) Fail(ast.args[0].pos, fn + " requires a list", ErrorCode::Type);
        return BindListElement(st, l, ast.args[1], cols, group_env, windows);
      }();
      const bool in_list = fn == "__in_list", contains = in_list || fn == "list_contains" || fn == "array_contains" || fn == "list_has" || fn == "array_has";
      if (contains || fn == "list_position" || fn == "list_indexof" || fn == "array_position" || fn == "array_indexof") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, fn + " requires 2 arguments");
        auto l = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (!l.is_untyped_null && !l.type.is_list())
          Fail(ast.args[0].pos, in_list ? "IN requires values in parentheses, a subquery or a list, got " + l.type.ToString() : fn + " requires a list", ErrorCode::Type);
        const bool open = l.is_untyped_null || HasNoType(PartOf(l.untyped_parts, ""));
        auto value = BindCompared(st, ast.args[1], cols, group_env, windows, open ? std::nullopt : std::optional(l.type.value_field().type));
        const auto pos = ast.args[1].pos;
        if (contains) return {FindInList(st, std::move(l), std::move(value), pos), Type::Boolean, false, nullptr};
        const auto [list, wanted] = UnifyWithElements(st, std::move(l), std::move(value), pos);
        return {detail::ExprAccess::ListPosition(list.expr, wanted.expr), Type::Int64, false, nullptr};
      }();
      if (auto series = BindSeriesList(st, fn, ast, cols, group_env, windows)) return std::move(*series);
      if (auto value = BindListAggregate(st, fn, ast, cols, group_env, windows)) return std::move(*value);
      if (auto value = BindListOrder(st, fn, ast, cols, group_env, windows)) return std::move(*value);
      if (auto value = BindListVector(st, fn, ast, cols, group_env, windows)) return std::move(*value);
      if (fn == "list_zip" || fn == "array_zip") return BindListZip(st, fn, ast, cols, group_env, windows);
      if (fn == "list_concat" || fn == "list_cat" || fn == "array_concat" || fn == "array_cat") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.empty()) Fail(ast.pos, fn + " requires at least 1 argument");
        std::vector<BoundVal> lists;
        std::vector<Position> at;
        for (const auto& a : ast.args) {
          lists.push_back(BindExpr(st, a, cols, group_env, windows));
          at.push_back(a.pos);
        }
        return JoinLists(st, std::move(lists), at, fn, true);
      }();
      const bool prepends = fn == "list_prepend" || fn == "array_prepend" || fn == "array_push_front";
      if (prepends || fn == "list_append" || fn == "array_append" || fn == "array_push_back") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, fn + " requires 2 arguments");
        const size_t list = fn == "list_prepend" || fn == "array_prepend";  // The value comes first.
        const Position at[] = {ast.args[0].pos, ast.args[1].pos};
        std::vector<BoundVal> parts;
        for (const auto& a : ast.args) parts.push_back(BindExpr(st, a, cols, group_env, windows));
        std::vector<BoundVal> value;
        value.push_back(std::move(parts[1 - list]));
        parts[1 - list] = ListOf(st, std::move(value), {&at[1 - list], 1});
        if (prepends && !list) std::swap(parts[0], parts[1]);
        return JoinLists(st, std::move(parts), at, fn, true);
      }();
      if ((fn == "__compare_any" || fn == "__compare_all") && !ast.extra.empty()) return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        auto l = BindExpr(st, ast.args[0], cols, group_env, windows), value = BindCompared(st, ast.args[1], cols, group_env, windows);
        return {CompareWithElements(st, std::move(value), ast.extra, fn == "__compare_all", std::move(l), ast.args[0].pos), Type::Boolean, false, nullptr};
      }();
      if (fn == kNullAsValue && !ast.extra.empty()) return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        return NullAsValue(BindExpr(st, ast.args[0], cols, group_env, windows));
      }();
      if (fn == "map") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (!ast.args.empty() && ast.args.size() != 2) Fail(ast.pos, "MAP requires a list of keys and a list of values");
        std::vector<BoundVal> lists;
        for (size_t i = 0; i < 2; ++i) {
          lists.push_back(ast.args.empty() ? ListOf(st, {}, {}) : BindExpr(st, ast.args[i], cols, group_env, windows));
          auto& list = lists.back();
          if (list.is_untyped_null) list = CoerceTo(st, std::move(list), Type::List(Type::Int32), ast.args[i].pos);
          if (!list.type.is_list()) Fail(ast.args[i].pos, "MAP requires a list of keys and a list of values, got " + list.type.ToString(), ErrorCode::Type);
        }
        const auto type = Type::Map(lists[0].type.value_field().type, lists[1].type.value_field().type);
        return {detail::ExprAccess::MapPack(std::move(lists[0].expr), std::move(lists[1].expr)), type, false, nullptr, {},
                lists[0].has_param || lists[1].has_param, UntypedMap(PartOf(lists[0].untyped_parts, ""), PartOf(lists[1].untyped_parts, ""))};
      }();
      if (fn == "map_keys") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, "MAP_KEYS requires 1 argument");
        auto m = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (m.type.id() != TypeId::kMap) Fail(ast.args[0].pos, "MAP_KEYS requires a map", ErrorCode::Type);
        return {m.expr.MapKeys(), ListOfSide(m.type.key_field()), false, nullptr, {}, false, UntypedPart("", PartOf(m.untyped_parts, "key"))};
      }();
      if (fn == "map_contains") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, "MAP_CONTAINS requires 2 arguments");
        auto m = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (m.type.id() != TypeId::kMap) Fail(ast.args[0].pos, "MAP_CONTAINS requires a map", ErrorCode::Type);
        // The keys of an empty map have the type of the one that is looked for.
        const bool open = HasNoType(PartOf(m.untyped_parts, "key"));
        auto key = BindCompared(st, ast.args[1], cols, group_env, windows, open ? std::nullopt : std::optional(m.type.key_field().type));
        if (open && !key.is_untyped_null) {
          const auto type = Type::Map(key.type, m.type.item_field().type);
          m = CoerceTo(st, std::move(m), type, ast.args[0].pos);
        }
        BoundVal keys{m.expr.MapKeys(), ListOfSide(m.type.key_field()), false, nullptr, {}, m.has_param, UntypedPart("", PartOf(m.untyped_parts, "key"))};
        return {FindInList(st, std::move(keys), std::move(key), ast.args[1].pos), Type::Boolean, false, nullptr};
      }();
      if (fn == "map_entries") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, "MAP_ENTRIES requires 1 argument");
        auto m = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (m.type.id() != TypeId::kMap) Fail(ast.args[0].pos, "MAP_ENTRIES requires a map", ErrorCode::Type);
        // An entry has the open parts of the map, but a parameter that is the whole map is not an entry.
        return {detail::ExprAccess::MapEntries(m.expr), detail::MapEntriesType(m.type), false, nullptr, {}, m.has_param,
                UntypedPart("", UntypedMap(PartOf(m.untyped_parts, "key"), PartOf(m.untyped_parts, "value")))};
      }();
      if (fn == "map_from_entries") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, "MAP_FROM_ENTRIES requires 1 argument");
        auto l = BindExpr(st, ast.args[0], cols, group_env, windows);
        const auto item = l.type.is_list() ? l.type.value_field().type : Type(Type::Int32);
        if (item.id() != TypeId::kStruct || item.fields().size() != 2)
          Fail(ast.args[0].pos, "MAP_FROM_ENTRIES requires a list of structs with two fields, a key and a value", ErrorCode::Type);
        const auto id = static_cast<int64_t>(st.elements.size());
        const auto untyped = [&](size_t field) { return PartOf(PartOf(l.untyped_parts, ""), item.fields()[field].name); };
        const auto side = [&](size_t field) {
          // Not as SQL finds a name: Arrow can have fields that differ only in upper and lower case.
          auto part = detail::ExprAccess::Element(id).StructField(item.fields()[field].name);
          if (untyped(field)) part = detail::ExprAccess::WithType(part, item);
          return detail::ExprAccess::ListApply(l.expr, id, std::move(part));
        };
        return {detail::ExprAccess::MapPack(side(0), side(1)), Type::Map(item.fields()[0].type, item.fields()[1].type), false, nullptr, {}, l.has_param, UntypedMap(untyped(0), untyped(1))};
      }();
      if (fn == "map_values") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 1) Fail(ast.pos, "MAP_VALUES requires 1 argument");
        auto m = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (m.type.id() != TypeId::kMap) Fail(ast.args[0].pos, "MAP_VALUES requires a map", ErrorCode::Type);
        return {m.expr.MapValues(), ListOfSide(m.type.item_field()), false, nullptr, {}, false, UntypedPart("", PartOf(m.untyped_parts, "value"))};
      }();
      if (fn == "map_extract" || fn == "element_at") return [&]() QUIXOTE_OWN_FRAME -> BoundVal {
        if (ast.args.size() != 2) Fail(ast.pos, fn + " requires 2 arguments");
        auto m = BindExpr(st, ast.args[0], cols, group_env, windows);
        if (m.type.id() != TypeId::kMap) Fail(ast.args[0].pos, fn + " requires a map", ErrorCode::Type);
        const Type kt = m.type.key_field().type;
        auto k = BindCompared(st, ast.args[1], cols, group_env, windows, kt);
        st.whole_parts = m.whole;
        return MapItem(st, m, std::move(k), ast.args[1].pos);
      }();

      if (fn == "grouping") {
        if (!st.outer_scopes.empty()) RefuseOuterAggregate(st, ast, cols);
        FailGrouping(ast);
      }

      // The clauses of a SELECT that is planned on its own never get here with one.
      RefuseHostCalls(st, ast, "a correlated subquery");
      if (FindTableFunction(st, fn)) Fail(ast.pos, "'" + ast.text + "' is a table function; call it in FROM");
      st.unknown_function = true;
      Fail(ast.pos, "unknown SQL function: " + ast.text, ErrorCode::NotImplemented);
    }();

    case ExprKind::Tuple:
      Fail(ast.pos, "tuple expression is only supported with IN / NOT IN or equality comparison",
           ErrorCode::NotImplemented);

    case ExprKind::Exists:
    case ExprKind::InSubquery:
    case ExprKind::QuantifiedSubquery:
    case ExprKind::ScalarSubquery:
      Fail(ast.pos, "subquery in this expression context is not supported", ErrorCode::NotImplemented);
  }
  Fail(ast.pos, "unsupported expression");
}

}  // namespace

// ============================================================================
// Subquery Decorrelation
// ============================================================================

namespace {

// Helper to project additional expressions onto a Relation's Query, preserving all existing columns.
std::vector<std::string> AppendProjectedCols(PlannerState& st, Relation& rel,
                                             std::vector<std::pair<Expr, Type>> extra) {
  std::vector<Expr> proj;
  proj.reserve(rel.columns.size() + extra.size());
  for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
  std::vector<std::string> names;
  names.reserve(extra.size());
  for (auto& [e, t] : extra) {
    (void)t;
    std::string p = st.FreshCol("__k");
    proj.push_back(std::move(e).Alias(p));
    names.push_back(std::move(p));
  }
  rel.query = rel.query.Select(std::move(proj));
  return names;
}

void RestoreRelationCols(Relation& rel) {
  std::vector<Expr> proj;
  proj.reserve(rel.columns.size());
  for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
  rel.query = rel.query.Select(std::move(proj));
}

struct CorrSplit {
  std::vector<ExprAst> inner_only;
  std::vector<std::pair<ExprAst, ExprAst>> corr_eqs;  // (outer_expr, inner_expr)
  std::vector<ExprAst> corr_other;
};

}  // namespace

const ColumnRef* PlainColumn(const std::vector<ColumnRef>& columns, const ExprAst& ast) {
  if (ast.kind != ExprKind::Column) return nullptr;
  if (ast.physical.empty()) return ResolveColumn(columns, ast.qualifier, ast.text, ast.pos, true);
  const auto found = std::ranges::find(columns, ast.physical, &ColumnRef::physical);
  return found == columns.end() ? nullptr : &*found;
}

namespace {

CorrSplit SplitCorrelatedWhere(const ExprAst& where_ast, const std::vector<ColumnRef>& inner_cols,
                               const std::vector<ColumnRef>& outer_cols) {
  CorrSplit split;
  std::vector<const ExprAst*> conjuncts;
  SplitConjuncts(where_ast, conjuncts);
  for (const ExprAst* c : conjuncts) {
    const bool has_outer = ReferencesOuter(*c, inner_cols, outer_cols);
    if (!has_outer) {
      split.inner_only.push_back(*c);
      continue;
    }
    if (c->kind == ExprKind::Binary && c->text == "=" && c->args.size() == 2) {
      const bool l_out = ReferencesOuter(c->args[0], inner_cols, outer_cols);
      const bool l_in = ReferencesInner(c->args[0], inner_cols);
      const bool r_out = ReferencesOuter(c->args[1], inner_cols, outer_cols);
      const bool r_in = ReferencesInner(c->args[1], inner_cols);
      if (l_out && !l_in && r_in && !r_out) {
        split.corr_eqs.emplace_back(c->args[0], c->args[1]);
        continue;
      }
      if (r_out && !r_in && l_in && !l_out) {
        split.corr_eqs.emplace_back(c->args[1], c->args[0]);
        continue;
      }
    }
    split.corr_other.push_back(*c);
  }
  // Names in the subquery hide those of the outer query.
  const auto outer_column = [&](const ExprAst& ast) {
    return ReferencesOuter(ast, inner_cols, outer_cols) ? PlainColumn(outer_cols, ast) : nullptr;
  };
  const auto inner_column = [&](const ExprAst& ast) { return ReferencesInner(ast, inner_cols) ? PlainColumn(inner_cols, ast) : nullptr; };
  if (split.corr_eqs.empty()) split.corr_eqs = TakeKeysWithNulls(split.corr_other, outer_column, inner_column);
  return split;
}

// The correlation keys the outer relation has, under fresh names, to filter the
// subquery's rows by. Repeats would only enlarge that filter. A declared key
// that is still unique rules them out when the correlated columns include it,
// and finding none costs as much as removing them.
Query DemandedOuterKeys(PlannerState& st, const Relation& rel, const CorrSplit& split,
                        const std::vector<std::string>& outer_key_names, std::vector<std::string>& demand_names) {
  std::vector<Expr> demand_proj;
  for (const auto& key : outer_key_names) {
    demand_names.push_back(st.FreshCol("__dk"));
    demand_proj.push_back(Col(key).Alias(demand_names.back()));
  }
  Query keys = rel.query.Select(std::move(demand_proj));
  std::set<std::string> correlated;
  for (const auto& [outer, _] : split.corr_eqs) {
    if (const auto* column = PlainColumn(rel.columns, outer)) correlated.insert(column->physical);
  }
  const bool unique = std::ranges::any_of(rel.keys, [&](const KeyDependency& dependency) {
    return dependency.unique && std::ranges::includes(correlated, std::set(dependency.key.begin(), dependency.key.end()));
  });
  return unique ? keys : keys.Distinct();
}

// Whether an inner join made `a` and `b` equal on every row of `rel`.
bool EqualOnEveryRow(const Relation& rel, const std::string& a, const std::string& b) {
  std::set<std::string> same{a};
  for (bool grew = true; grew && !same.count(b);) {
    grew = false;
    for (const auto& [x, y] : rel.equal) {
      if (same.count(x) != same.count(y)) grew |= same.insert(x).second | same.insert(y).second;
    }
  }
  return same.count(b) != 0;
}

// Where the outer relation already holds the rows a correlated subquery reads.
struct OuterRows {
  std::vector<std::string> columns;  // for each column of the subquery's table, the outer column holding it
  std::vector<std::string> keys;     // for each correlation, the outer copy of the subquery's column
};

// A lookup of a unique row keeps all rows with a given lookup key or
// none, and drops null keys. If those are exactly the correlation keys,
// each demanded group is present in full, including duplicate rows.
// An additional nullable correlation could group rows that match nothing.
std::optional<OuterRows> OuterRowsOfSubquery(const Relation& rel, const Relation& inner,
                                             const CorrSplit& split, const GroupEnv& group) {
  auto input = MatchLookupInput(inner, rel, group);
  if (!input) return std::nullopt;
  OuterRows found;
  for (const auto& [outer_ast, inner_ast] : split.corr_eqs) {
    const ColumnRef* outer = PlainColumn(rel.columns, outer_ast);
    const ColumnRef* own = PlainColumn(inner.columns, inner_ast);
    if (!outer || !own) return std::nullopt;
    const auto& copy = input->names.at(own->physical);
    if (!EqualOnEveryRow(rel, outer->physical, copy)) return std::nullopt;
    found.keys.push_back(copy);
  }
  if (std::set<std::string>(found.keys.begin(), found.keys.end()) != input->keys) return std::nullopt;
  for (const auto& c : inner.columns) found.columns.push_back(input->names.at(c.physical));
  return found;
}

// Build an AND expression from a list of ASTs.
std::optional<ExprAst> CombineConjuncts(const std::vector<ExprAst>& list) {
  if (list.empty()) return std::nullopt;
  return CombineTerms("and", list);
}

bool HasGroupBy(const SelectAst& sel) {
  return !sel.group_by.empty() || sel.group_by_all || !sel.grouping_sets.empty();
}

}  // namespace

// The windows of `sel` that `uses` names, or that one of those extends.
template <class Find>
std::set<std::string> NamedWindows(const SelectAst& sel, const Find& each_use) {
  std::set<std::string> used;
  auto find = [&](auto& self, const ExprAst& e) -> void {
    for (const auto& a : e.args) self(self, a);
    if (e.window) used.insert(detail::FoldAscii(e.window->ref_name));
  };
  each_use([&](const ExprAst& e) { find(find, e); });
  for (const auto& w : sel.windows | std::views::reverse) {
    if (used.contains(detail::FoldAscii(w.name))) used.insert(detail::FoldAscii(w.spec.ref_name));
  }
  return used;
}

// Settles what each name in `sub` means, given the columns of its own tables: its own column, an
// alias of its SELECT list, or an outer column, in the order in which DuckDB looks. It happens
// once, here. Everything later reads an outer column by its physical name.
//
// In the aggregates of HAVING, DuckDB looks for an outer column before an alias.
OuterReads FindOuterReads(const PlannerState& st, const QueryAst& sub, const std::vector<ColumnRef>& own,
                          const std::vector<ColumnRef>& outer) {
  SelectAst raw = std::get<SelectAst>(sub.body);
  // A WINDOW that nothing uses is never evaluated, so it reads nothing.
  const auto used = NamedWindows(raw, [&](const auto& use) {
    for (const auto& it : raw.items) use(it.expr);
    for (const auto& d : raw.distinct_on) use(d);
    if (raw.qualify) use(*raw.qualify);
    for (const auto& o : sub.order_by) use(o.expr);
  });
  const auto is_used = [&](const NamedWindowAst& w) { return used.contains(detail::FoldAscii(w.name)); };
  auto bind_aggregates = [&](auto& self, ExprAst& e) -> void {
    if (IsAggregateCall(e)) return BindOuterRefsToPhysical(e, own, outer);
    for (auto& a : e.args) self(self, a);
  };
  if (raw.having) bind_aggregates(bind_aggregates, *raw.having);
  RefuseHiddenAliases(st, raw, own);
  OuterReads out{AnnotateSelect(raw, own, outer), sub.order_by, {}, own, false, std::ranges::any_of(raw.windows, is_used)};
  std::set<std::string> read;
  auto note = [&](const ExprAst& e) { read.insert(e.physical); };
  for (auto& o : out.order_by) {
    if (o.expr.kind == ExprKind::Star || NamesOutput(o.expr, raw)) continue;
    ForEachColumn(o.expr, [&](ExprAst& c) { if (!NamesOutput(c, raw)) BindOuterRefsToPhysical(c, own, outer); });
    if (o.expr.kind != ExprKind::Column) ResolveAliases(o.expr, out.sel.items, own);
    ForEachColumn(std::as_const(o.expr), note);
  }
  // An item that only names an earlier one keeps that name.
  for (size_t i = 0; i < raw.items.size(); ++i) {
    const auto& name = raw.items[i];
    if (name.alias.empty() && name.expr.kind == ExprKind::Column && name.expr.qualifier.empty() &&
        name.expr.physical.empty() && !ScopeHas(own, name.expr)) {
      const std::span earlier(raw.items.data(), i);
      const bool alias = std::ranges::any_of(earlier, [&](const auto& it) {
        return detail::FoldAscii(it.alias) == detail::FoldAscii(name.expr.text);
      });
      if (alias) out.sel.items[i].alias = name.expr.text;
    }
  }
  const auto& sel = out.sel;
  const auto note_all = [&](const std::vector<ExprAst>& list) { for (const auto& e : list) ForEachColumn(e, note); };
  for (const auto& it : sel.items) ForEachColumn(it.expr, note);
  if (sel.where) ForEachColumn(*sel.where, note);
  note_all(sel.group_by);
  for (const auto& set : sel.grouping_sets) note_all(set);
  if (sel.having) ForEachColumn(*sel.having, note);
  if (sel.qualify) ForEachColumn(*sel.qualify, note);
  note_all(sel.distinct_on);
  for (const auto& w : sel.windows) {
    if (!is_used(w)) continue;
    note_all(w.spec.partition_by);
    for (const auto& o : w.spec.order_by) ForEachColumn(o.expr, note);
  }
  if (!st.reads.further_in.empty() || !st.reads.aggregates.empty()) {
    ForEachClause(sel, out.order_by, [&](ExprAst e) {
      (void)MapColumnsFurtherIn(e, [&](const ExprAst& c) -> std::optional<ExprAst> {
        if (ScopeHasColumn(outer, c)) {
          read.insert(c.physical);
          out.further_in = true;
        }
        return std::nullopt;
      });
    });
  }
  for (size_t i = 0; i < outer.size(); ++i) {
    if (read.contains(outer[i].physical)) out.columns.push_back(i);
  }
  return out;
}

std::shared_ptr<QueryAst> SettleReadsFurtherIn(PlannerState& st, const std::shared_ptr<QueryAst>& sub, const std::vector<ColumnRef>& outer, bool lateral) {
  if (!st.reads.further_in.contains(sub->pos.offset)) return sub;
  std::optional<ExprAst> aggregate;
  auto settled = ReplaceOuterParts(st, sub, outer, [&](const ExprAst& part, size_t further_in) -> std::optional<ExprAst> {
    if (!further_in) return std::nullopt;
    if (!aggregate && IsAggregateCall(part)) aggregate = part;
    if (part.kind != ExprKind::Column) return std::nullopt;
    ExprAst column = part;
    BindOuterRefsToPhysical(column, {}, outer);
    if (column.kind == ExprKind::Column && column.physical.empty()) return std::nullopt;
    return column;
  });
  if (aggregate) {
    // The outer query has to compute it. With a physical name for its column it would look like one of the subquery.
    const OuterScope scope(st, outer, *sub, lateral);
    const ExprAst* column = nullptr;
    ForEachColumn(std::as_const(*aggregate), [&](const ExprAst& c) { column = &c; });
    FailOuterAggregate(st, *aggregate, *column);
  }
  return settled ? settled : sub;
}

namespace {

// How a subquery is used: for its one value, for whether it has rows, or for the values that a
// row is compared with.
enum class SubqueryUse { Value, Existence, Comparison };

// Whether there is an aggregate in an expression, a table or a query, in any place and at any depth.
template <class Node>
bool HasAggregateAnywhere(const Node& node) {
  detail::CheckStack(node.nesting);
  bool found = false;
  if constexpr (std::same_as<Node, ExprAst>) found = IsAggregateCall(node);
  if (!found) ForEachPartOf(node, [&](const auto& part) { found = found || HasAggregateAnywhere(part); });
  return found;
}

// Whether the functions below can answer a correlated subquery by joining on the equalities in
// its WHERE. They evaluate its SELECT list from its own rows alone.
bool JoinsByEquality(const QueryAst& sub, const SelectAst& sel, const std::vector<ColumnRef>& own,
                     const std::vector<ColumnRef>& outer, SubqueryUse use) {
  if (!sub.ctes.empty() || sub.limit || sub.offset || !sel.where || HasGroupBy(sel) || !sel.windows.empty() ||
      sel.qualify || !sel.distinct_on.empty() || ContainsUnnest(sel, sub.order_by)) {
    return false;
  }
  const CorrSplit split = SplitCorrelatedWhere(*sel.where, own, outer);
  if (split.corr_eqs.empty()) return false;
  // The joins evaluate these conditions as they are.
  if (std::ranges::any_of(split.corr_other, ContainsSubquery) ||
      std::ranges::any_of(split.corr_eqs, [](const auto& eq) {
        return ContainsSubquery(eq.first) || ContainsSubquery(eq.second);
      })) {
    return false;
  }
  if (use == SubqueryUse::Existence) {
    // Nothing reads the SELECT list. But an aggregate in a subquery there can belong to this query and make a total of it,
    // with a row for each outer row. That is rare, so nobody asks here to which query one belongs.
    const auto nested = [](const ExprAst& e) {
      return AnyPart(e, [](const ExprAst& part) { return part.subquery && HasAggregateAnywhere(*part.subquery); });
    };
    return !sel.having && std::ranges::all_of(sel.items, [](const auto& it) { return it.exclude.empty() && it.replace.empty(); }) &&
           std::ranges::none_of(sel.items, nested, &SelectItemAst::expr) && std::ranges::none_of(sub.order_by, nested, &OrderAst::expr);
  }
  bool aggregate = sel.having.has_value();
  for (const auto& it : sel.items) aggregate = aggregate || ContainsAggregate(it.expr);
  for (const auto& o : sub.order_by) aggregate = aggregate || ContainsAggregate(o.expr);
  // The rows that another condition selects for an outer row are not a group of their own.
  if ((aggregate || use == SubqueryUse::Value) && !split.corr_other.empty()) return false;
  // HAVING can leave no row, which a comparison with one value cannot tell from NULL.
  if (aggregate && use == SubqueryUse::Comparison && (sel.items.size() != 1 || sel.having)) return false;
  auto own_rows = [&](const ExprAst& e) {
    return e.kind != ExprKind::Star && !ContainsWindow(e) && !ContainsSubquery(e) &&
           !(aggregate ? AggregateReadsOuter(e, own, outer) : ReferencesOuter(e, own, outer));
  };
  return std::ranges::all_of(sel.items, [&](const auto& it) { return own_rows(it.expr); }) &&
         (!sel.having || own_rows(*sel.having));
}

// While a subquery in ON is planned: the columns of `rel` that are not in that join have no name.
class OnlyNames {
 public:
  OnlyNames(Relation& rel, const OnScope* scope) : rel_(rel) {
    if (!scope) return;
    for (auto& c : rel.columns) {
      if (std::ranges::find(scope->join, c.physical, &ColumnRef::physical) != scope->join.end()) continue;
      names_.emplace(c.physical, std::pair(std::move(c.folded_name), std::move(c.folded_qualifier)));
      c.folded_name.clear();
      c.folded_qualifier.clear();
    }
  }
  ~OnlyNames() {
    for (auto& c : rel_.columns) {
      const auto it = names_.find(c.physical);
      if (it != names_.end()) std::tie(c.folded_name, c.folded_qualifier) = std::move(it->second);
    }
  }
  OnlyNames(const OnlyNames&) = delete;
  OnlyNames& operator=(const OnlyNames&) = delete;

 private:
  Relation& rel_;
  std::map<std::string, std::pair<std::string, std::string>> names_;
};

// A subquery in a form that the functions below can join: itself if it reads no outer column or
// joins by equality, and otherwise its rows for every combination of the outer columns it reads.
class JoinableSubquery {
 public:
  JoinableSubquery(PlannerState& st, Relation& rel, const std::shared_ptr<QueryAst>& subquery, SubqueryUse use)
      : st_(st), names_(rel, subquery->on_scope.get()), settled_(SettleReadsFurtherIn(st, subquery, rel.columns, false)), sub_(*settled_),
        scope_(st, rel.columns, sub_) {
    auto& facts = st.FactsOf(settled_);
    auto& from = facts.from;
    const auto find_reads = [&] { return FindOuterReads(st, query(), *from, rel.columns); };
    if (std::holds_alternative<SelectAst>(sub_.body)) {
      if (facts.parts_read_outer != true && from && find_reads().columns.empty()) return;
    } else if (!PartsReadOuter(st, settled_, rel.columns, false)) {
      return;
    }
    const CteScope ctes = scope_.PlanCtes(sub_);
    if (!from && facts.parts_read_outer != true) from_ = scope_.PlanFromAlone(settled_);
    if (facts.parts_read_outer == true) {
      with_parts_ = PlanPartsForOuter(st, rel, sub_);
      if (!from) from_ = scope_.PlanFrom(query());
    }
    if (!from) from = from_->columns;
    const OuterReads reads = find_reads();
    if (reads.columns.empty()) return;
    // Also those that EXISTS does not evaluate: with an aggregate of its own the subquery always has a row.
    ForEachClause(reads.sel, reads.order_by, [&](const ExprAst& e) { RefuseOuterAggregates(st, e, *from); });
    if (!reads.further_in && JoinsByEquality(query(), reads.sel, *from, rel.columns, use)) {
      columns_ = *from;
      return;
    }
    unnested_ = UnnestSubquery(st, rel, query(), reads);
    const auto& unnested_sel = std::get<SelectAst>(unnested_->query.body);
    const InfoSchemaHintsScope info_hints(st, unnested_sel, {}, std::nullopt, 0);
    from_ = PlanFromClause(st, unnested_sel.from.get());
    columns_ = from_->columns;
  }
  const QueryAst& query() const { return unnested_ ? unnested_->query : with_parts_ ? *with_parts_ : sub_; }
  const std::optional<Unnested>& unnested() const { return unnested_; }
  // The names of its own columns, if it is correlated.
  const std::optional<std::vector<ColumnRef>>& columns() const { return columns_; }
  // Its rows, for a correlated one: those of its FROM that meet the conditions, which read no outer
  // column. FROM is planned with them so that they become join keys and scan filters, and not a
  // filter over a cross product (TPC-H Q02).
  Relation PlanRows(const std::vector<ExprAst>& conditions) {
    if (!unnested_) st_.CountSelect(std::get<SelectAst>(query().body).pos);  // no other step plans this one
    const auto& table = std::get<SelectAst>(query().body).from;
    if (!conditions.empty() && table) return PlanFromWithPredicates(st_, *table, conditions);
    Relation rows = from_ ? std::move(*from_) : scope_.PlanFrom(query());
    if (const auto where = CombineConjuncts(conditions)) {
      const ExprAst rewritten = DecorrelatePredicate(st_, rows, *where, true);
      auto pred = CoerceTo(st_, BindExpr(st_, rewritten, rows.columns, nullptr, nullptr, Type::Boolean),
                           Type::Boolean, rewritten.pos);
      rows.query = rows.query.Filter(std::move(pred.expr));
    }
    return rows;
  }

 private:
  PlannerState& st_;
  OnlyNames names_;
  const std::shared_ptr<QueryAst> settled_;
  const QueryAst& sub_;
  OuterScope scope_;
  std::optional<QueryAst> with_parts_;  // from PlanPartsForOuter
  std::optional<Unnested> unnested_;
  std::optional<Relation> from_;  // the rows of its FROM, if they are planned already
  std::optional<std::vector<ColumnRef>> columns_;
};

// Decorrelate a single ScalarSubquery node, adding its result column to `rel`, and return replacement Column AST.
ExprAst DecorrelateOneScalar(PlannerState& st, Relation& rel, const ExprAst& sq_ast,
                             bool strict_null_rejecting_parent) {
  const detail::PlaceScope here(PlaceOf(sq_ast.pos));
  JoinableSubquery joinable(st, rel, sq_ast.subquery, SubqueryUse::Value);
  if (joinable.unnested() && joinable.unnested()->single_row) {
    return JoinSingleRow(st, rel, *joinable.unnested(), sq_ast.pos);
  }
  const auto& sub = joinable.query();
  const auto& own = joinable.columns();
  const bool correlated = own.has_value();

  if (!correlated) {
    bool pure_ungrouped_agg = false;
    if (std::holds_alternative<SelectAst>(sub.body) && !sub.limit && sub.offset == 0) {
      const auto& sel = std::get<SelectAst>(sub.body);
      if (!HasGroupBy(sel) && sel.distinct_on.empty() && !sel.having && !sel.qualify &&
          sel.items.size() == 1 && ContainsAggregate(sel.items[0].expr) && !ContainsUnnest(sel, sub.order_by)) {
        pure_ungrouped_agg = true;
      }
    }
    Relation inner = PlanQuery(st, sub, pure_ungrouped_agg ? &rel : nullptr);
    if (inner.columns.size() != 1) {
      Fail(sq_ast.pos, "scalar subquery must return exactly 1 column, got " + std::to_string(inner.columns.size()));
    }
    Query sq_q = pure_ungrouped_agg ? inner.query : detail::QueryAccess::SingleRow(inner.query);
    const std::string phys = st.FreshCol("__sq");
    sq_q = sq_q.Select({Col(inner.columns[0].physical).Alias(phys)});
    rel.query = rel.query.Join(sq_q, {}, {}, JoinType::Cross);
    rel.columns.push_back({"", "", phys, detail::FoldAscii(phys), phys, inner.columns[0].type, true, true,
                           inner.columns[0].untyped_null, inner.columns[0].whole, inner.columns[0].untyped_params});
    rel.columns.back().untyped_parts = inner.columns[0].untyped_parts;
    return PhysicalColumn(phys, sq_ast.pos);
  }

  // Correlated scalar subquery
  // Outer references are bound once, here; every later step binds them by physical name.
  const SelectAst sel = AnnotateSelect(std::get<SelectAst>(sub.body), *own, rel.columns);
  if (sel.items.size() != 1 || sel.items[0].expr.kind == ExprKind::Star) {
    Fail(sq_ast.pos, "scalar subquery must return exactly 1 column");
  }

  CorrSplit split;
  if (sel.where) split = SplitCorrelatedWhere(*sel.where, *own, rel.columns);

  Relation inner = joinable.PlanRows(split.inner_only);

  // Bind and coerce correlation key pairs.
  std::vector<std::pair<Expr, Type>> outer_key_exprs, inner_key_exprs;
  outer_key_exprs.reserve(split.corr_eqs.size());
  inner_key_exprs.reserve(split.corr_eqs.size());
  for (const auto& [o_ast, i_ast] : split.corr_eqs) {
    auto ob = BindExpr(st, o_ast, rel.columns);
    auto ib = BindExpr(st, i_ast, inner.columns);
    auto [ou, iu] = UnifyPair(st, std::move(ob), std::move(ib), o_ast.pos);
    outer_key_exprs.emplace_back(std::move(ou.expr), ou.type);
    inner_key_exprs.emplace_back(std::move(iu.expr), iu.type);
  }

  // HAVING without GROUP BY, or an aggregate anywhere in the select item or ORDER BY,
  // forms one global group: an outer row with no match still gets one row.
  bool order_aggregate = false;
  for (const auto& o : sub.order_by) order_aggregate = order_aggregate || ContainsAggregate(o.expr);
  const bool is_ungrouped_agg =
      !HasGroupBy(sel) && (ContainsAggregate(sel.items[0].expr) || sel.having || order_aggregate);
  // ORDER BY does not change a scalar subquery's single value, but it must be valid.
  ValidateUnevaluatedClauses(st, sub, sel, inner.columns, rel.columns, is_ungrouped_agg, false);

  if (is_ungrouped_agg) {
    // 1. Collect raw aggregates from the select item and optional HAVING.
    GroupEnv genv;
    genv.active = true;
    genv.collect_aggs = true;
    // Allow references to outer columns inside post-agg expression by substituting them after join!
    ExprAst post_expr_ast = sel.items[0].expr;
    BindOuterRefsToPhysical(post_expr_ast, inner.columns, rel.columns);
    std::optional<ExprAst> post_having_ast;
    if (sel.having) {
      post_having_ast = *sel.having;
      BindOuterRefsToPhysical(*post_having_ast, inner.columns, rel.columns);
    }

    // Combined scope for collecting aggregates (inner + outer physicals so outer refs bind cleanly).
    // Outer references are already bound to physical names above; hide the outer copies
    // so unqualified inner names shadow same-named outer columns (TPC-H Q02).
    std::vector<ColumnRef> combined_collect = CombinedScope(inner.columns, rel.columns);
    // Also mark outer columns as group keys so post-agg expressions referencing outer cols are accepted.
    for (const auto& oc : rel.columns) {
      genv.keys.push_back({nullptr, oc.physical, oc.type, false, {}, oc.whole});
    }
    genv.allow_bare_cols = true;
    (void)BindExpr(st, post_expr_ast, combined_collect, &genv);
    if (post_having_ast) (void)BindExpr(st, *post_having_ast, combined_collect, &genv, nullptr, Type::Boolean);

    // 2. Match the inputs before projecting correlation keys on each side.
    const auto outer_rows = OuterRowsOfSubquery(rel, inner, split, genv);
    auto outer_key_names = AppendProjectedCols(st, rel, outer_key_exprs);
    auto inner_key_names = AppendProjectedCols(st, inner, inner_key_exprs);

    // 3. Group inner by correlation keys, computing raw aggregates.
    RefuseCorrelated(genv);
    std::vector<Expr> gb_keys;
    for (const auto& ik : inner_key_names) gb_keys.push_back(Col(ik));
    std::vector<Expr> gb_aggs;
    for (const auto& a : genv.aggs) gb_aggs.push_back(a.agg_expr);
    if (gb_aggs.empty()) gb_aggs.push_back(CountRows().Alias(st.FreshCol("__cnt")));
    Query grouped_inner = inner.query.GroupBy(gb_keys, gb_aggs);
    // The subquery is evaluated once per outer row, so a group whose key no outer row
    // has is never read. When the outer relation has fewer rows than the subquery has
    // groups, aggregate only the rows with a demanded key (TPC-H Q17 would otherwise
    // average the quantity of every part to answer for the few parts of one brand).
    // This reads the outer relation a second time, for its keys. The engine evaluates a
    // relation that one query reads twice only once when a second read could differ.
    // Whatever the sizes are, a row that nobody asks for must not fail the query.
    const bool only_demanded = !st.inferred_params &&
        (EstimateCardinality(rel.query) < EstimateCardinality(grouped_inner) ||
         detail::GroupingCanFail(detail::BindGroupBy(detail::BindInput(inner.query.schema()), gb_keys, gb_aggs)));
    if (only_demanded) {
      if (outer_rows) {
        // The outer rows are the rows the subquery reads: group them, under the
        // subquery's names for their columns.
        std::vector<Expr> as_table;
        for (size_t i = 0; i < inner.columns.size(); ++i) {
          as_table.push_back(Col(outer_rows->columns[i]).Alias(inner.columns[i].physical));
        }
        for (size_t i = 0; i < inner_key_names.size(); ++i) {
          as_table.push_back(Col(outer_rows->keys[i]).Alias(inner_key_names[i]));
        }
        grouped_inner = rel.query.Select(std::move(as_table)).GroupBy(std::move(gb_keys), std::move(gb_aggs));
      } else {
        std::vector<std::string> demand_names;
        Query demanded = DemandedOuterKeys(st, rel, split, outer_key_names, demand_names);
        grouped_inner = inner.query.Join(demanded, inner_key_names, demand_names, JoinType::LeftSemi)
                            .GroupBy(std::move(gb_keys), std::move(gb_aggs));
      }
    }

    // 4. Decide Left vs Inner join optimization (only when mathematically identical),
    //    and flip build side to whichever input is smaller. Groups of demanded keys alone
    //    never outnumber the outer rows, whatever the estimate says.
    const bool use_inner = strict_null_rejecting_parent && !sel.having &&
                           IsAbsentGroupGuaranteedNull(sel.items[0].expr);
    const JoinType jtype = use_inner ? JoinType::Inner : JoinType::Left;
    if (use_inner) rel.added.reset();
    const bool flip = !st.inferred_params && !only_demanded &&
                      EstimateCardinality(rel.query) < EstimateCardinality(grouped_inner);
    rel.query = flip
        ? grouped_inner.Join(rel.query, inner_key_names, outer_key_names, FlipJoinType(jtype))
        : rel.query.Join(grouped_inner, outer_key_names, inner_key_names, jtype);

    // 5. Restore COUNT/COUNT(*) NULL -> 0 for absent groups, then apply HAVING & post-agg expression!
    // Outer references were bound to physical names before grouping. Make the outer
    // columns unreachable by name here, so an ungrouped inner column cannot silently
    // bind to a same-named outer column.
    std::vector<ColumnRef> post_cols = rel.columns;
    for (auto& c : post_cols) {
      c.folded_name.clear();
      c.folded_qualifier.clear();
    }
    std::vector<Expr> count_fixups;
    count_fixups.reserve(rel.columns.size() + genv.aggs.size());
    for (const auto& c : rel.columns) count_fixups.push_back(Col(c.physical));
    for (const auto& a : genv.aggs) {
      if (a.is_count) {
        count_fixups.push_back(Coalesce({Col(a.physical), Lit(int64_t{0})}).Alias(a.physical));
      } else {
        count_fixups.push_back(Col(a.physical));
      }
      post_cols.push_back({"", "", a.physical, detail::FoldAscii(a.physical), a.physical, a.result_type, !a.is_count,
                           true, a.untyped_null, a.whole, a.untyped_params});
    }
    rel.query = rel.query.Select(std::move(count_fixups));

    // Bind post-agg expression where each aggregate resolves to its physical column in post_cols!
    // Reuse genv (its aggs vector already has the same aggregates).
    auto val_bv = BindExpr(st, post_expr_ast, post_cols, &genv);
    const bool val_untyped = val_bv.is_untyped_null;
    std::vector<size_t> val_untyped_params;
    if (val_untyped) CollectUntypedParams(val_bv, val_untyped_params);
    if (val_bv.is_untyped_null) val_bv = DefaultUntypedNull(st, std::move(val_bv), Type::Int32);
    Expr final_expr = std::move(val_bv.expr);
    if (post_having_ast) {
      auto hb = CoerceTo(st, BindExpr(st, *post_having_ast, post_cols, &genv, nullptr, Type::Boolean),
                         Type::Boolean, post_having_ast->pos);
      final_expr = IfElse(Coalesce({std::move(hb.expr), Lit(false)}), std::move(final_expr), LitNull(val_bv.type));
    }

    const std::string phys = st.FreshCol("__sq");
    std::vector<Expr> out_proj;
    out_proj.reserve(rel.columns.size() + 1);
    for (const auto& c : rel.columns) out_proj.push_back(Col(c.physical));
    out_proj.push_back(std::move(final_expr).Alias(phys));
    rel.query = rel.query.Select(std::move(out_proj));
    rel.columns.push_back({"", "", phys, detail::FoldAscii(phys), phys, val_bv.type, true, true,
                           val_untyped, val_bv.whole, std::move(val_untyped_params)});

    return PhysicalColumn(phys, sq_ast.pos);
  }

  // Correlated non-aggregate scalar subquery: one join, which fails if it finds a second row for an outer one.
  auto outer_key_names = AppendProjectedCols(st, rel, outer_key_exprs);
  auto inner_key_names = AppendProjectedCols(st, inner, inner_key_exprs);
  auto val_bv = BindExpr(st, sel.items[0].expr, inner.columns);
  const bool val_untyped = val_bv.is_untyped_null;
  std::vector<size_t> val_untyped_params;
  if (val_untyped) CollectUntypedParams(val_bv, val_untyped_params);
  if (val_bv.is_untyped_null) val_bv = DefaultUntypedNull(st, std::move(val_bv), Type::Int32);

  // The value of a row that no outer one asks for must not fail the query. And if there are few outer rows, their keys keep most of a
  // large table from being read. Rows planned for the outer rows have no other keys.
  if (!joinable.unnested() && (st.inferred_params || !IsNonThrowingScalarBound(inner.columns, val_bv.expr) ||
                               EstimateCardinality(rel.query) < EstimateCardinality(inner.query))) {
    std::vector<std::string> demand_names;
    Query demanded = DemandedOuterKeys(st, rel, split, outer_key_names, demand_names);
    inner.query = inner.query.Join(demanded, inner_key_names, demand_names, JoinType::LeftSemi);
  }

  const std::string sq_phys = st.FreshCol("__sq");
  std::vector<Expr> iproj;
  for (const auto& ik : inner_key_names) iproj.push_back(Col(ik));
  iproj.push_back(std::move(val_bv.expr).Alias(sq_phys));
  inner.query = inner.query.Select(std::move(iproj));
  // SELECT DISTINCT counts distinct values per key, so duplicates of one value pass.
  if (sel.distinct) inner.query = inner.query.Distinct();

  rel.query = detail::QueryAccess::OnePartner(rel.query.Join(inner.query, outer_key_names, inner_key_names, JoinType::Left),
                                              "scalar subquery returned more than one row");
  rel.columns.push_back({"", "", sq_phys, detail::FoldAscii(sq_phys), sq_phys, val_bv.type, true, true,
                         val_untyped, val_bv.whole, std::move(val_untyped_params)});
  RestoreRelationCols(rel);

  return PhysicalColumn(sq_phys, sq_ast.pos);
}

// Decorrelate top-level EXISTS / NOT EXISTS conjunct, mutating `rel`.
// Returns optional residual ExprAst (e.g., for uncorrelated EXISTS) or std::nullopt if fully absorbed into `rel`.
std::optional<ExprAst> DecorrelateExists(PlannerState& st, Relation& rel, const ExprAst& ex_ast) {
  const bool negated = ex_ast.flag;
  JoinableSubquery joinable(st, rel, ex_ast.subquery, SubqueryUse::Existence);
  const auto& sub = joinable.query();
  const auto& own = joinable.columns();
  const bool correlated = own.has_value();

  if (!correlated) {
    Relation inner = PlanQuery(st, sub);
    const std::string cnt_phys = st.FreshCol("__ex");
    Query exists_q = inner.query.Limit(1).Select({CountRows().Alias(cnt_phys)});
    rel.query = rel.query.Join(exists_q, {}, {}, JoinType::Cross);
    rel.query = rel.query.Filter(negated ? Col(cnt_phys).Equal(Lit(int64_t{0}))
                                         : Col(cnt_phys).Greater(Lit(int64_t{0})));
    RestoreRelationCols(rel);
    return std::nullopt;
  }

  // Correlated EXISTS / NOT EXISTS
  // Outer references are bound once, here; every later step binds them by physical name.
  const SelectAst sel = AnnotateSelect(std::get<SelectAst>(sub.body), *own, rel.columns);
  // As in ordinary SELECT, an aggregate in the select list or ORDER BY makes one global group.
  bool ungrouped_aggregate = false;
  for (const auto& it : sel.items) ungrouped_aggregate = ungrouped_aggregate || ContainsAggregate(it.expr);
  for (const auto& o : sub.order_by) ungrouped_aggregate = ungrouped_aggregate || ContainsAggregate(o.expr);
  CorrSplit split;
  if (sel.where) split = SplitCorrelatedWhere(*sel.where, *own, rel.columns);
  Relation inner = joinable.PlanRows(split.inner_only);

  std::vector<std::pair<Expr, Type>> outer_key_exprs, inner_key_exprs;
  for (const auto& [o_ast, i_ast] : split.corr_eqs) {
    auto ob = BindExpr(st, o_ast, rel.columns);
    auto ib = BindExpr(st, i_ast, inner.columns);
    auto [ou, iu] = UnifyPair(st, std::move(ob), std::move(ib), o_ast.pos);
    auto [outer_key, inner_key] = LookUpKeys(rel.columns, std::move(ou.expr), inner.columns, std::move(iu.expr));
    outer_key_exprs.emplace_back(std::move(outer_key), ou.type);
    inner_key_exprs.emplace_back(std::move(inner_key), iu.type);
  }
  auto outer_key_names = AppendProjectedCols(st, rel, outer_key_exprs);
  auto inner_key_names = AppendProjectedCols(st, inner, inner_key_exprs);

  std::optional<Expr> residual;
  if (auto res_ast = CombineConjuncts(split.corr_other)) {
    // Outer references are bound to physical names first; the outer copies are hidden so
    // unqualified inner names shadow same-named outer columns.
    std::vector<ColumnRef> combined = CombinedScope(inner.columns, rel.columns);
    ExprAst bound_res = *res_ast;
    BindOuterRefsToPhysical(bound_res, inner.columns, rel.columns);
    auto rb = CoerceTo(st, BindExpr(st, bound_res, combined, nullptr, nullptr, Type::Boolean),
                       Type::Boolean, bound_res.pos);
    residual = std::move(rb.expr);
  }

  // EXISTS evaluates neither its select list nor its ORDER BY, but both must be valid.
  ValidateUnevaluatedClauses(st, sub, sel, inner.columns, rel.columns, ungrouped_aggregate, true);
  if (ungrouped_aggregate) {
    // A global aggregate returns exactly one row for every outer row, matched or not.
    if (negated) rel.query = rel.query.Filter(Lit(false));
    RestoreRelationCols(rel);
    return std::nullopt;
  }
  const JoinType jtype = negated ? JoinType::LeftAnti : JoinType::LeftSemi;
  std::vector<ColumnRef> combined_scope;
  if (residual) combined_scope = CombinedScope(inner.columns, rel.columns);
  rel.query = KeepLeft(st, rel.query, inner.query, jtype, combined_scope, residual)
      ? inner.query.Join(rel.query, inner_key_names, outer_key_names, FlipJoinType(jtype), residual)
      : rel.query.Join(inner.query, outer_key_names, inner_key_names, jtype, residual);
  RestoreRelationCols(rel);
  return std::nullopt;
}

ExprAst DecorrelateInMark(PlannerState& st, Relation& rel, const ExprAst& in_ast);

ExprAst RewriteScalarsInExpr(PlannerState& st, Relation& rel, const ExprAst& expr,
                             const ExprAst* top_conjunct);

// Decorrelate tuple (x1, ..., xk) IN / NOT IN (SELECT y1, ..., yk ...) into a nullable Boolean
// mark column on `rel`, with exact SQL-standard partial-null three-valued logic (matching DuckDB
// 2.0.1 for uncorrelated subqueries and PostgreSQL/SQL-standard 3VL for correlated subqueries).
ExprAst DecorrelateTupleInMark(PlannerState& st, Relation& rel, const ExprAst& in_ast) {
  const bool negated = in_ast.flag;
  JoinableSubquery joinable(st, rel, in_ast.subquery, SubqueryUse::Comparison);
  const auto& sub = joinable.query();
  const auto& raw_tuple = in_ast.args[0].args;
  const size_t arity = raw_tuple.size();
  std::vector<ExprAst> probe_elems;
  probe_elems.reserve(arity);
  for (const auto& elem : raw_tuple) {
    probe_elems.push_back(RewriteScalarsInExpr(st, rel, elem, nullptr));
  }

  auto finish_mark = [&](Expr mark_expr) -> ExprAst {
    const std::string mark_p = st.FreshCol("__mk");
    std::vector<Expr> proj;
    proj.reserve(rel.columns.size() + 1);
    for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
    proj.push_back(std::move(mark_expr).Alias(mark_p));
    rel.query = rel.query.Select(std::move(proj));
    rel.columns.push_back({"", "", mark_p, detail::FoldAscii(mark_p), mark_p, Type::Boolean, true, true});
    return PhysicalColumn(mark_p, in_ast.pos);
  };

  const auto& own = joinable.columns();
  const bool correlated = own.has_value();

  if (!correlated) {
    Relation inner = PlanQuery(st, sub);
    if (inner.columns.size() != arity) {
      Fail(in_ast.pos, "IN subquery must return " + std::to_string(arity) + " columns");
    }
    std::vector<std::pair<Expr, Type>> outer_exprs, inner_exprs;
    outer_exprs.reserve(arity);
    inner_exprs.reserve(arity);
    for (size_t j = 0; j < arity; ++j) {
      auto pb = BindExpr(st, probe_elems[j], rel.columns);
      BoundVal yb = BindColumnRef(st, inner.columns[j], std::nullopt);
      if (inner.columns[j].untyped_null) {
        yb.expr = BareNullOf(inner.columns[j]);
        yb.is_untyped_null = true;
        yb.untyped_params = inner.columns[j].untyped_params;
      }
      auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), in_ast.pos);
      outer_exprs.emplace_back(std::move(pu.expr), pu.type);
      inner_exprs.emplace_back(std::move(yu.expr), yu.type);
    }
    auto outer_k = AppendProjectedCols(st, rel, std::move(outer_exprs));
    auto inner_k = AppendProjectedCols(st, inner, std::move(inner_exprs));

    // Step 1: exact non-null tuple match via hash join on all k columns.
    std::vector<Expr> inner_nn_terms, inner_null_terms, outer_null_terms, ik_cols;
    inner_nn_terms.reserve(arity);
    inner_null_terms.reserve(arity);
    outer_null_terms.reserve(arity);
    ik_cols.reserve(arity + 2);
    for (size_t j = 0; j < arity; ++j) {
      inner_nn_terms.push_back(Col(inner_k[j]).IsNotNull());
      inner_null_terms.push_back(Col(inner_k[j]).IsNull());
      outer_null_terms.push_back(Col(outer_k[j]).IsNull());
      ik_cols.push_back(Col(inner_k[j]));
    }
    Expr inner_all_not_null = FoldBalanced(std::move(inner_nn_terms), &Expr::And);
    Expr inner_any_null = FoldBalanced(std::move(inner_null_terms), &Expr::Or);
    Expr outer_any_null = FoldBalanced(std::move(outer_null_terms), &Expr::Or);
    const std::string hit_p = st.FreshCol("__thit");
    Query exact_keys = inner.query.Filter(std::move(inner_all_not_null)).Select(ik_cols).Distinct();
    {
      auto proj = ik_cols;
      proj.push_back(Lit(true).Alias(hit_p));
      exact_keys = exact_keys.Select(std::move(proj));
    }
    const bool flip_exact = !st.inferred_params &&
                            EstimateCardinality(rel.query) < EstimateCardinality(exact_keys);
    rel.query = flip_exact
        ? exact_keys.Join(rel.query, inner_k, outer_k, JoinType::Right)
        : rel.query.Join(exact_keys, outer_k, inner_k, JoinType::Left);

    // Step 2: single-pass null-match check using bucket key (0=already matched, 1=outer has null,
    // 2=outer non-null checking only null-bearing inner rows) + row_number() + GroupBy(rid).
    const std::string pbk_p = st.FreshCol("__tpb");
    const std::string bk_p = st.FreshCol("__tib");
    const std::string tag_p = st.FreshCol("__ttag");
    const std::string rid_p = st.FreshCol("__rid");
    const std::string nm_cnt_p = st.FreshCol("__tnm");

    {
      std::vector<Expr> mid_proj;
      mid_proj.reserve(rel.columns.size() + arity + 2);
      for (const auto& c : rel.columns) mid_proj.push_back(Col(c.physical));
      for (const auto& ok : outer_k) mid_proj.push_back(Col(ok));
      mid_proj.push_back(Col(hit_p));
      mid_proj.push_back(
          IfElse(Col(hit_p).IsNotNull(), Lit(int64_t{0}),
                 IfElse(std::move(outer_any_null), Lit(int64_t{1}), Lit(int64_t{2})))
              .Alias(pbk_p));
      rel.query = rel.query.Select(std::move(mid_proj)).Window({}, {}, {RowNumber().Alias(rid_p)});
    }

    Query distinct_inner = inner.query.Select(ik_cols).Distinct();
    Query null_inner = distinct_inner.Filter(std::move(inner_any_null));
    auto proj_b1 = ik_cols;
    proj_b1.push_back(Lit(int64_t{1}).Alias(bk_p));
    proj_b1.push_back(Lit(int64_t{1}).Alias(tag_p));
    auto proj_b2 = ik_cols;
    proj_b2.push_back(Lit(int64_t{2}).Alias(bk_p));
    proj_b2.push_back(Lit(int64_t{1}).Alias(tag_p));
    Query bucketed_inner = distinct_inner.Select(std::move(proj_b1)).UnionAll(null_inner.Select(std::move(proj_b2)));

    std::vector<Expr> nf_terms;
    nf_terms.reserve(arity);
    for (size_t j = 0; j < arity; ++j) {
      nf_terms.push_back(
          Col(outer_k[j]).IsNull().Or(Col(inner_k[j]).IsNull()).Or(Col(outer_k[j]).Equal(Col(inner_k[j]))));
    }
    Expr nonfalse = FoldBalanced(std::move(nf_terms), &Expr::And);
    const bool flip_nm = !st.inferred_params &&
                         EstimateCardinality(rel.query) < EstimateCardinality(bucketed_inner);
    rel.query = flip_nm
        ? bucketed_inner.Join(rel.query, {bk_p}, {pbk_p}, JoinType::Right, nonfalse)
        : rel.query.Join(bucketed_inner, {pbk_p}, {bk_p}, JoinType::Left, nonfalse);

    std::vector<Expr> aggs;
    aggs.reserve(rel.columns.size() + 2);
    for (const auto& c : rel.columns) aggs.push_back(Col(c.physical).AnyValue().Alias(c.physical));
    aggs.push_back(Col(hit_p).AnyValue().Alias(hit_p));
    aggs.push_back(Col(tag_p).Count().Alias(nm_cnt_p));
    rel.query = rel.query.GroupBy({Col(rid_p)}, std::move(aggs));

    Expr in_val = IfElse(
        Col(hit_p).IsNotNull(),
        Lit(true),
        IfElse(Col(nm_cnt_p).Greater(Lit(int64_t{0})), LitNull(Type::Boolean), Lit(false)));
    return finish_mark(negated ? in_val.Not() : std::move(in_val));
  }

  // Correlated tuple IN / NOT IN mark
  const SelectAst sel = AnnotateSelect(std::get<SelectAst>(sub.body), *own, rel.columns);
  if (sel.items.size() != arity) {
    Fail(in_ast.pos, "IN subquery must return " + std::to_string(arity) + " columns");
  }
  // ORDER BY does not affect IN membership, but its expressions must still be valid.
  ValidateUnevaluatedClauses(st, sub, sel, *own, rel.columns, false, false);
  CorrSplit split;
  if (sel.where) split = SplitCorrelatedWhere(*sel.where, *own, rel.columns);
  Relation inner = joinable.PlanRows(split.inner_only);

  std::vector<std::pair<Expr, Type>> outer_all_exprs, inner_all_exprs;
  for (const auto& [o_ast, i_ast] : split.corr_eqs) {
    auto ob = BindExpr(st, o_ast, rel.columns);
    auto ib = BindExpr(st, i_ast, inner.columns);
    auto [ou, iu] = UnifyPair(st, std::move(ob), std::move(ib), o_ast.pos);
    outer_all_exprs.emplace_back(std::move(ou.expr), ou.type);
    inner_all_exprs.emplace_back(std::move(iu.expr), iu.type);
  }
  const size_t n_corr = split.corr_eqs.size();
  for (size_t j = 0; j < arity; ++j) {
    auto pb = BindExpr(st, probe_elems[j], rel.columns);
    auto yb = BindExpr(st, sel.items[j].expr, inner.columns);
    auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), in_ast.pos);
    outer_all_exprs.emplace_back(std::move(pu.expr), pu.type);
    inner_all_exprs.emplace_back(std::move(yu.expr), yu.type);
  }

  auto all_outer_keys = AppendProjectedCols(st, rel, std::move(outer_all_exprs));
  auto all_inner_keys = AppendProjectedCols(st, inner, std::move(inner_all_exprs));
  std::vector<std::string> outer_corr_names(all_outer_keys.begin(), all_outer_keys.begin() + static_cast<ptrdiff_t>(n_corr));
  std::vector<std::string> inner_corr_names(all_inner_keys.begin(), all_inner_keys.begin() + static_cast<ptrdiff_t>(n_corr));
  std::vector<std::string> outer_probe_names(all_outer_keys.begin() + static_cast<ptrdiff_t>(n_corr), all_outer_keys.end());
  std::vector<std::string> inner_val_names(all_inner_keys.begin() + static_cast<ptrdiff_t>(n_corr), all_inner_keys.end());

  std::optional<Expr> residual;
  std::vector<ColumnRef> combined_scope;
  if (auto res_ast = CombineConjuncts(split.corr_other)) {
    combined_scope = CombinedScope(inner.columns, rel.columns);
    ExprAst bound_res = *res_ast;
    BindOuterRefsToPhysical(bound_res, inner.columns, rel.columns);
    auto rb = CoerceTo(st, BindExpr(st, bound_res, combined_scope, nullptr, nullptr, Type::Boolean),
                       Type::Boolean, bound_res.pos);
    residual = std::move(rb.expr);
  }

  const std::string rid_p = st.FreshCol("__rid");
  const std::string tag_p = st.FreshCol("__ttag");
  const std::string exact_cnt_p = st.FreshCol("__tex");
  const std::string nf_cnt_p = st.FreshCol("__tnf");
  rel.query = rel.query.Window({}, {}, {RowNumber().Alias(rid_p)});

  if (!residual) {
    // No residual referencing other inner columns: collapse duplicate (corr, val...) tuples first.
    std::vector<Expr> ik_proj;
    ik_proj.reserve(all_inner_keys.size() + 1);
    for (const auto& ik : all_inner_keys) ik_proj.push_back(Col(ik));
    Query dist = inner.query.Select(ik_proj).Distinct();
    ik_proj.push_back(Lit(int64_t{1}).Alias(tag_p));
    inner.query = dist.Select(std::move(ik_proj));
  } else {
    const auto inner_fields = inner.query.schema().fields;
    std::vector<Expr> tag_proj;
    tag_proj.reserve(inner_fields.size() + 1);
    for (const auto& f : inner_fields) tag_proj.push_back(Col(f.name));
    tag_proj.push_back(Lit(int64_t{1}).Alias(tag_p));
    inner.query = inner.query.Select(std::move(tag_proj));
  }

  rel.query = KeepLeft(st, rel.query, inner.query, JoinType::Left, combined_scope, residual)
      ? inner.query.Join(rel.query, inner_corr_names, outer_corr_names, JoinType::Right, residual)
      : rel.query.Join(inner.query, outer_corr_names, inner_corr_names, JoinType::Left, residual);

  std::vector<Expr> exact_terms, nf_terms;
  exact_terms.reserve(arity + 1);
  nf_terms.reserve(arity + 1);
  exact_terms.push_back(Col(tag_p).IsNotNull());
  nf_terms.push_back(Col(tag_p).IsNotNull());
  for (size_t j = 0; j < arity; ++j) {
    exact_terms.push_back(Col(outer_probe_names[j]).Equal(Col(inner_val_names[j])));
    nf_terms.push_back(
        Col(outer_probe_names[j]).IsNull().Or(Col(inner_val_names[j]).IsNull())
            .Or(Col(outer_probe_names[j]).Equal(Col(inner_val_names[j]))));
  }
  Expr pair_exact = FoldBalanced(std::move(exact_terms), &Expr::And);
  Expr pair_nonfalse = FoldBalanced(std::move(nf_terms), &Expr::And);
  std::vector<Expr> aggs;
  aggs.reserve(rel.columns.size() + 2);
  for (const auto& c : rel.columns) aggs.push_back(Col(c.physical).AnyValue().Alias(c.physical));
  aggs.push_back(IfElse(std::move(pair_exact), Lit(int64_t{1}), LitNull(Type::Int64)).Count().Alias(exact_cnt_p));
  aggs.push_back(IfElse(std::move(pair_nonfalse), Lit(int64_t{1}), LitNull(Type::Int64)).Count().Alias(nf_cnt_p));
  rel.query = rel.query.GroupBy({Col(rid_p)}, std::move(aggs));

  Expr in_val = IfElse(
      Col(exact_cnt_p).Greater(Lit(int64_t{0})),
      Lit(true),
      IfElse(Col(nf_cnt_p).Greater(Lit(int64_t{0})), LitNull(Type::Boolean), Lit(false)));
  return finish_mark(negated ? in_val.Not() : std::move(in_val));
}

// The last projected key on each side is the IN value after coercion.
// With two required values, NOT IN is an anti join even for an empty
// group. Null correlation keys simply find no group.
bool NonNullInValues(const Relation& outer, const Relation& inner) {
  return !outer.query.schema().fields.back().nullable && !inner.query.schema().fields.back().nullable;
}

// Decorrelate top-level IN / NOT IN subquery conjunct with exact 3VL semantics.
std::optional<ExprAst> DecorrelateInSubquery(PlannerState& st, Relation& rel, const ExprAst& in_ast) {
  const bool negated = in_ast.flag;
  if (negated && in_ast.args[0].kind == ExprKind::Tuple) return DecorrelateTupleInMark(st, rel, in_ast);
  JoinableSubquery joinable(st, rel, in_ast.subquery, SubqueryUse::Comparison);
  const auto& sub = joinable.query();
  if (in_ast.args[0].kind == ExprKind::Tuple) {
    const auto& raw_tuple = in_ast.args[0].args;
    const size_t arity = raw_tuple.size();
    std::vector<ExprAst> probe_elems;
    probe_elems.reserve(arity);
    for (const auto& elem : raw_tuple) probe_elems.push_back(DecorrelateScalarSubqueries(st, rel, elem));
    const auto& own = joinable.columns();
    const bool correlated = own.has_value();
    if (!correlated) {
      Relation inner = PlanQuery(st, sub);
      if (inner.columns.size() != arity) {
        Fail(in_ast.pos, "IN subquery must return " + std::to_string(arity) + " columns");
      }
      std::vector<std::pair<Expr, Type>> outer_exprs, inner_exprs;
      outer_exprs.reserve(arity);
      inner_exprs.reserve(arity);
      for (size_t j = 0; j < arity; ++j) {
        auto pb = BindExpr(st, probe_elems[j], rel.columns);
        BoundVal yb = BindColumnRef(st, inner.columns[j], std::nullopt);
        if (inner.columns[j].untyped_null) {
          yb.expr = BareNullOf(inner.columns[j]);
          yb.is_untyped_null = true;
          yb.untyped_params = inner.columns[j].untyped_params;
        }
        auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), in_ast.pos);
        outer_exprs.emplace_back(std::move(pu.expr), pu.type);
        inner_exprs.emplace_back(std::move(yu.expr), yu.type);
      }
      auto outer_k = AppendProjectedCols(st, rel, std::move(outer_exprs));
      auto inner_k = AppendProjectedCols(st, inner, std::move(inner_exprs));
      const bool flip = !st.inferred_params &&
                        EstimateCardinality(rel.query) < EstimateCardinality(inner.query);
      rel.query = flip
          ? inner.query.Join(rel.query, inner_k, outer_k, JoinType::RightSemi)
          : rel.query.Join(inner.query, outer_k, inner_k, JoinType::LeftSemi);
      RestoreRelationCols(rel);
      return std::nullopt;
    }
    // Top-level correlated positive tuple IN -> multi-key LeftSemi / RightSemi.
    const SelectAst sel = AnnotateSelect(std::get<SelectAst>(sub.body), *own, rel.columns);
    if (sel.items.size() != arity) {
      Fail(in_ast.pos, "IN subquery must return " + std::to_string(arity) + " columns");
    }
    // ORDER BY does not affect IN membership, but its expressions must still be valid.
    ValidateUnevaluatedClauses(st, sub, sel, *own, rel.columns, false, false);
    CorrSplit split;
    if (sel.where) split = SplitCorrelatedWhere(*sel.where, *own, rel.columns);
    Relation inner = joinable.PlanRows(split.inner_only);
    std::vector<std::pair<Expr, Type>> outer_exprs, inner_exprs;
    for (const auto& [o_ast, i_ast] : split.corr_eqs) {
      auto ob = BindExpr(st, o_ast, rel.columns);
      auto ib = BindExpr(st, i_ast, inner.columns);
      auto [ou, iu] = UnifyPair(st, std::move(ob), std::move(ib), o_ast.pos);
      outer_exprs.emplace_back(std::move(ou.expr), ou.type);
      inner_exprs.emplace_back(std::move(iu.expr), iu.type);
    }
    for (size_t j = 0; j < arity; ++j) {
      auto pb = BindExpr(st, probe_elems[j], rel.columns);
      auto yb = BindExpr(st, sel.items[j].expr, inner.columns);
      auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), in_ast.pos);
      outer_exprs.emplace_back(std::move(pu.expr), pu.type);
      inner_exprs.emplace_back(std::move(yu.expr), yu.type);
    }
    auto all_outer_keys = AppendProjectedCols(st, rel, std::move(outer_exprs));
    auto all_inner_keys = AppendProjectedCols(st, inner, std::move(inner_exprs));
    std::optional<Expr> residual;
    std::vector<ColumnRef> combined_scope;
    if (auto res_ast = CombineConjuncts(split.corr_other)) {
      combined_scope = CombinedScope(inner.columns, rel.columns);
      ExprAst bound_res = *res_ast;
      BindOuterRefsToPhysical(bound_res, inner.columns, rel.columns);
      auto rb = CoerceTo(st, BindExpr(st, bound_res, combined_scope, nullptr, nullptr, Type::Boolean),
                         Type::Boolean, bound_res.pos);
      residual = std::move(rb.expr);
    }
    rel.query = KeepLeft(st, rel.query, inner.query, JoinType::LeftSemi, combined_scope, residual)
        ? inner.query.Join(rel.query, all_inner_keys, all_outer_keys, JoinType::RightSemi, residual)
        : rel.query.Join(inner.query, all_outer_keys, all_inner_keys, JoinType::LeftSemi, residual);
    RestoreRelationCols(rel);
    return std::nullopt;
  }
  ExprAst probe_ast = DecorrelateScalarSubqueries(st, rel, in_ast.args[0]);
  std::optional<Relation> cached_uncorr;
  for (auto it = st.cached_uncorr_in.begin(); it != st.cached_uncorr_in.end(); ++it) {
    if (it->first == in_ast.subquery.get()) {
      cached_uncorr = std::move(it->second);
      st.cached_uncorr_in.erase(it);
      break;
    }
  }
  const auto& own = joinable.columns();
  const bool correlated = own.has_value();

  if (!correlated) {
    Relation inner = cached_uncorr ? std::move(*cached_uncorr) : PlanQuery(st, sub);
    if (inner.columns.size() != 1) {
      Fail(in_ast.pos, "IN subquery must return exactly 1 column");
    }
    auto pb = BindExpr(st, probe_ast, rel.columns);
    BoundVal yb = BindColumnRef(st, inner.columns[0], std::nullopt);
    if (inner.columns[0].untyped_null) {
      yb.expr = BareNullOf(inner.columns[0]);
      yb.is_untyped_null = true;
      yb.untyped_params = inner.columns[0].untyped_params;
    }
    auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), in_ast.pos);

    auto outer_k = AppendProjectedCols(st, rel, {{std::move(pu.expr), pu.type}});
    auto inner_k = AppendProjectedCols(st, inner, {{std::move(yu.expr), yu.type}});

    const bool flip = !st.inferred_params &&
                      EstimateCardinality(rel.query) < EstimateCardinality(inner.query);
    const JoinType type = negated ? JoinType::LeftAnti : JoinType::LeftSemi;
    const bool needs_counts = negated && !NonNullInValues(rel, inner);
    rel.query = flip
        ? inner.query.Join(rel.query, inner_k, outer_k, FlipJoinType(type))
        : rel.query.Join(inner.query, outer_k, inner_k, type);
    if (!needs_counts) {
      RestoreRelationCols(rel);
      return std::nullopt;
    }

    // Exact 3VL NOT IN:
    // non_empty = (cnt > 0), has_null = (cnt > nn)
    // Keep row iff (cnt == 0) OR (cnt == nn AND probe IS NOT NULL AND probe not matched).
    const std::string cnt_p = st.FreshCol("__nic");
    const std::string nn_p = st.FreshCol("__ninn");
    Query stats = inner.query.Select({CountRows().Alias(cnt_p), Col(inner_k[0]).Count().Alias(nn_p)});
    rel.query = rel.query.Join(stats, {}, {}, JoinType::Cross);
    Expr keep = Col(cnt_p).Equal(Lit(int64_t{0})).Or(
        Col(cnt_p).Equal(Col(nn_p)).And(Col(outer_k[0]).IsNotNull()));
    rel.query = rel.query.Filter(std::move(keep));
    RestoreRelationCols(rel);
    return std::nullopt;
  }

  // Correlated IN / NOT IN
  {
    // A global aggregate (no GROUP BY; an aggregate in the select list, HAVING or ORDER BY)
    // returns exactly one row per outer row, so x IN (sub) is x = (sub) under SQL's
    // three-valued logic, and NOT IN is <>.
    const auto& raw = std::get<SelectAst>(sub.body);
    bool global_aggregate = false;
    for (const auto& it : raw.items) global_aggregate = global_aggregate || ContainsAggregate(it.expr);
    for (const auto& o : sub.order_by) global_aggregate = global_aggregate || ContainsAggregate(o.expr);
    if (global_aggregate) {
      auto scalar = Node(ExprKind::ScalarSubquery, in_ast.pos);
      scalar.subquery = in_ast.subquery;
      auto compare = Node(ExprKind::Binary, in_ast.pos, negated ? "!=" : "=");
      compare.args = {probe_ast, DecorrelateOneScalar(st, rel, scalar, false)};
      SetNesting(compare);
      return compare;
    }
  }
  // Outer references are bound once, here; every later step binds them by physical name.
  const SelectAst sel = AnnotateSelect(std::get<SelectAst>(sub.body), *own, rel.columns);
  if (sel.items.size() != 1) Fail(in_ast.pos, "IN subquery must return exactly 1 column");
  // ORDER BY does not affect IN membership, but its expressions must still be valid.
  ValidateUnevaluatedClauses(st, sub, sel, *own, rel.columns, false, false);
  CorrSplit split;
  if (sel.where) split = SplitCorrelatedWhere(*sel.where, *own, rel.columns);
  if (negated && !split.corr_other.empty()) {
    ExprAst mark_in = in_ast;
    mark_in.args[0] = std::move(probe_ast);
    return DecorrelateInMark(st, rel, mark_in);
  }
  Relation inner = joinable.PlanRows(split.inner_only);

  std::vector<std::pair<Expr, Type>> outer_corr_exprs, inner_corr_exprs;
  for (const auto& [o_ast, i_ast] : split.corr_eqs) {
    auto ob = BindExpr(st, o_ast, rel.columns);
    auto ib = BindExpr(st, i_ast, inner.columns);
    auto [ou, iu] = UnifyPair(st, std::move(ob), std::move(ib), o_ast.pos);
    outer_corr_exprs.emplace_back(std::move(ou.expr), ou.type);
    inner_corr_exprs.emplace_back(std::move(iu.expr), iu.type);
  }
  auto pb = BindExpr(st, probe_ast, rel.columns);
  auto yb = BindExpr(st, sel.items[0].expr, inner.columns);
  auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), in_ast.pos);

  outer_corr_exprs.emplace_back(std::move(pu.expr), pu.type);
  inner_corr_exprs.emplace_back(std::move(yu.expr), yu.type);
  auto all_outer_keys = AppendProjectedCols(st, rel, std::move(outer_corr_exprs));
  auto all_inner_keys = AppendProjectedCols(st, inner, std::move(inner_corr_exprs));
  if (!negated || NonNullInValues(rel, inner)) {
    std::optional<Expr> residual;
    if (auto res_ast = CombineConjuncts(split.corr_other)) {
      std::vector<ColumnRef> combined = CombinedScope(inner.columns, rel.columns);
      ExprAst bound_res = *res_ast;
      BindOuterRefsToPhysical(bound_res, inner.columns, rel.columns);
      auto rb = CoerceTo(st, BindExpr(st, bound_res, combined, nullptr, nullptr, Type::Boolean),
                         Type::Boolean, bound_res.pos);
      residual = std::move(rb.expr);
    }
    std::vector<ColumnRef> combined_scope;
    if (residual) combined_scope = CombinedScope(inner.columns, rel.columns);
    const JoinType type = negated ? JoinType::LeftAnti : JoinType::LeftSemi;
    rel.query = KeepLeft(st, rel.query, inner.query, type, combined_scope, residual)
        ? inner.query.Join(rel.query, all_inner_keys, all_outer_keys, FlipJoinType(type), residual)
        : rel.query.Join(inner.query, all_outer_keys, all_inner_keys, type, residual);
    RestoreRelationCols(rel);
    return std::nullopt;
  }

  std::vector<std::string> outer_corr_names(all_outer_keys.begin(), all_outer_keys.end() - 1);
  std::vector<std::string> inner_corr_names(all_inner_keys.begin(), all_inner_keys.end() - 1);
  const std::string outer_probe_name = all_outer_keys.back();
  const std::string inner_val_name = all_inner_keys.back();

  // Correlated NOT IN with exact per-group 3VL:
  const std::string cnt_p = st.FreshCol("__nic");
  const std::string nn_p = st.FreshCol("__ninn");
  std::vector<Expr> gb_keys;
  for (const auto& ik : inner_corr_names) gb_keys.push_back(Col(ik));
  Query stats = inner.query.GroupBy(std::move(gb_keys),
                                    {CountRows().Alias(cnt_p), Col(inner_val_name).Count().Alias(nn_p)});
  const bool flip_anti = !st.inferred_params &&
                         EstimateCardinality(rel.query) < EstimateCardinality(inner.query);
  rel.query = flip_anti
      ? inner.query.Join(rel.query, all_inner_keys, all_outer_keys, JoinType::RightAnti)
      : rel.query.Join(inner.query, all_outer_keys, all_inner_keys, JoinType::LeftAnti);
  const bool flip_stats = !st.inferred_params &&
                          EstimateCardinality(rel.query) < EstimateCardinality(stats);
  rel.query = flip_stats
      ? stats.Join(rel.query, inner_corr_names, outer_corr_names, JoinType::Right)
      : rel.query.Join(stats, outer_corr_names, inner_corr_names, JoinType::Left);
  Expr cnt0 = Coalesce({Col(cnt_p), Lit(int64_t{0})});
  Expr nn0 = Coalesce({Col(nn_p), Lit(int64_t{0})});
  Expr keep = cnt0.Equal(Lit(int64_t{0})).Or(cnt0.Equal(nn0).And(Col(outer_probe_name).IsNotNull()));
  rel.query = rel.query.Filter(std::move(keep));
  RestoreRelationCols(rel);
  return std::nullopt;
}

ExprAst RewriteScalarsInExpr(PlannerState& st, Relation& rel, const ExprAst& expr,
                             const ExprAst* top_conjunct);

ExprAst MakeMarkColAst(Relation& rel, std::string mark_phys, bool nullable, Position pos) {
  rel.columns.push_back({"", "", mark_phys, detail::FoldAscii(mark_phys), mark_phys, Type::Boolean, nullable, true});
  return PhysicalColumn(mark_phys, pos);
}

// Decorrelate EXISTS / NOT EXISTS in expression context (OR / NOT / CASE / SELECT / HAVING)
// by attaching a non-nullable Boolean mark column to `rel`.
ExprAst DecorrelateExistsMark(PlannerState& st, Relation& rel, const ExprAst& ex_ast) {
  const bool negated = ex_ast.flag;
  JoinableSubquery joinable(st, rel, ex_ast.subquery, SubqueryUse::Existence);
  const auto& sub = joinable.query();
  const auto& own = joinable.columns();
  const bool correlated = own.has_value();

  if (!correlated) {
    Relation inner = PlanQuery(st, sub);
    const std::string cnt_p = st.FreshCol("__ex");
    const std::string mark_p = st.FreshCol("__mk");
    Query exists_q = inner.query.Limit(1).Select({CountRows().Alias(cnt_p)});
    rel.query = rel.query.Join(exists_q, {}, {}, JoinType::Cross);
    std::vector<Expr> proj;
    proj.reserve(rel.columns.size() + 1);
    for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
    Expr mark_expr = negated ? Col(cnt_p).Equal(Lit(int64_t{0})) : Col(cnt_p).Greater(Lit(int64_t{0}));
    proj.push_back(std::move(mark_expr).Alias(mark_p));
    rel.query = rel.query.Select(std::move(proj));
    return MakeMarkColAst(rel, mark_p, false, ex_ast.pos);
  }

  const SelectAst sel = AnnotateSelect(std::get<SelectAst>(sub.body), *own, rel.columns);
  bool ungrouped_aggregate = false;
  for (const auto& it : sel.items) ungrouped_aggregate = ungrouped_aggregate || ContainsAggregate(it.expr);
  for (const auto& o : sub.order_by) ungrouped_aggregate = ungrouped_aggregate || ContainsAggregate(o.expr);
  CorrSplit split;
  if (sel.where) split = SplitCorrelatedWhere(*sel.where, *own, rel.columns);
  Relation inner = joinable.PlanRows(split.inner_only);

  std::vector<std::pair<Expr, Type>> outer_key_exprs, inner_key_exprs;
  for (const auto& [o_ast, i_ast] : split.corr_eqs) {
    auto ob = BindExpr(st, o_ast, rel.columns);
    auto ib = BindExpr(st, i_ast, inner.columns);
    auto [ou, iu] = UnifyPair(st, std::move(ob), std::move(ib), o_ast.pos);
    auto [outer_key, inner_key] = LookUpKeys(rel.columns, std::move(ou.expr), inner.columns, std::move(iu.expr));
    outer_key_exprs.emplace_back(std::move(outer_key), ou.type);
    inner_key_exprs.emplace_back(std::move(inner_key), iu.type);
  }

  std::optional<Expr> residual;
  std::vector<ColumnRef> combined_scope;
  if (auto res_ast = CombineConjuncts(split.corr_other)) {
    combined_scope = CombinedScope(inner.columns, rel.columns);
    ExprAst bound_res = *res_ast;
    BindOuterRefsToPhysical(bound_res, inner.columns, rel.columns);
    auto rb = CoerceTo(st, BindExpr(st, bound_res, combined_scope, nullptr, nullptr, Type::Boolean),
                       Type::Boolean, bound_res.pos);
    residual = std::move(rb.expr);
  }

  ValidateUnevaluatedClauses(st, sub, sel, inner.columns, rel.columns, ungrouped_aggregate, true);
  if (ungrouped_aggregate) {
    const std::string mark_p = st.FreshCol("__mk");
    std::vector<Expr> proj;
    proj.reserve(rel.columns.size() + 1);
    for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
    proj.push_back(Lit(!negated).Alias(mark_p));
    rel.query = rel.query.Select(std::move(proj));
    return MakeMarkColAst(rel, mark_p, false, ex_ast.pos);
  }

  auto outer_key_names = AppendProjectedCols(st, rel, std::move(outer_key_exprs));
  auto inner_key_names = AppendProjectedCols(st, inner, std::move(inner_key_exprs));

  if (!residual) {
    Expr not_null = Col(inner_key_names[0]).IsNotNull();
    for (size_t i = 1; i < inner_key_names.size(); ++i) {
      not_null = not_null.And(Col(inner_key_names[i]).IsNotNull());
    }
    std::vector<Expr> key_cols;
    key_cols.reserve(inner_key_names.size() + 1);
    for (const auto& ik : inner_key_names) key_cols.push_back(Col(ik));
    Query distinct_keys = inner.query.Filter(std::move(not_null)).Select(key_cols).Distinct();
    const std::string hit_p = st.FreshCol("__exh");
    key_cols.push_back(Lit(true).Alias(hit_p));
    distinct_keys = distinct_keys.Select(std::move(key_cols));

    const bool flip = !st.inferred_params &&
                      EstimateCardinality(rel.query) < EstimateCardinality(distinct_keys);
    rel.query = flip
        ? distinct_keys.Join(rel.query, inner_key_names, outer_key_names, JoinType::Right)
        : rel.query.Join(distinct_keys, outer_key_names, inner_key_names, JoinType::Left);
    const std::string mark_p = st.FreshCol("__mk");
    std::vector<Expr> proj;
    proj.reserve(rel.columns.size() + 1);
    for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
    Expr mark_expr = negated ? Col(hit_p).IsNull() : Col(hit_p).IsNotNull();
    proj.push_back(std::move(mark_expr).Alias(mark_p));
    rel.query = rel.query.Select(std::move(proj));
    return MakeMarkColAst(rel, mark_p, false, ex_ast.pos);
  }

  // Correlated EXISTS / NOT EXISTS with non-equality residual: single-pass outer row-id
  // Left/Right join collapsed by row_id so multiple marks scale linearly in plan size.
  const std::string rid_p = st.FreshCol("__rid");
  const std::string tag_p = st.FreshCol("__exh");
  const std::string cnt_p = st.FreshCol("__exc");
  rel.query = rel.query.Window({}, {}, {RowNumber().Alias(rid_p)});
  {
    const auto inner_fields = inner.query.schema().fields;
    std::vector<Expr> tag_proj;
    tag_proj.reserve(inner_fields.size() + 1);
    for (const auto& f : inner_fields) tag_proj.push_back(Col(f.name));
    tag_proj.push_back(Lit(int64_t{1}).Alias(tag_p));
    inner.query = inner.query.Select(std::move(tag_proj));
  }
  rel.query = KeepLeft(st, rel.query, inner.query, JoinType::Left, combined_scope, residual)
      ? inner.query.Join(rel.query, inner_key_names, outer_key_names, JoinType::Right, residual)
      : rel.query.Join(inner.query, outer_key_names, inner_key_names, JoinType::Left, residual);
  std::vector<Expr> aggs;
  aggs.reserve(rel.columns.size() + 1);
  for (const auto& c : rel.columns) aggs.push_back(Col(c.physical).AnyValue().Alias(c.physical));
  aggs.push_back(Col(tag_p).Count().Alias(cnt_p));
  rel.query = rel.query.GroupBy({Col(rid_p)}, std::move(aggs));

  const std::string mark_p = st.FreshCol("__mk");
  std::vector<Expr> proj;
  proj.reserve(rel.columns.size() + 1);
  for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
  Expr mark_expr = negated ? Col(cnt_p).Equal(Lit(int64_t{0})) : Col(cnt_p).Greater(Lit(int64_t{0}));
  proj.push_back(std::move(mark_expr).Alias(mark_p));
  rel.query = rel.query.Select(std::move(proj));
  return MakeMarkColAst(rel, mark_p, false, ex_ast.pos);
}

// Decorrelate IN / NOT IN subquery in expression context (OR / NOT / CASE / SELECT / HAVING)
// with exact SQL three-valued logic by attaching a nullable Boolean mark column to `rel`.
ExprAst DecorrelateInMark(PlannerState& st, Relation& rel, const ExprAst& in_ast) {
  const bool negated = in_ast.flag;
  JoinableSubquery joinable(st, rel, in_ast.subquery, SubqueryUse::Comparison);
  const auto& sub = joinable.query();
  ExprAst probe_ast = RewriteScalarsInExpr(st, rel, in_ast.args[0], nullptr);
  std::optional<Relation> cached_uncorr;
  for (auto it = st.cached_uncorr_in.begin(); it != st.cached_uncorr_in.end(); ++it) {
    if (it->first == in_ast.subquery.get()) {
      cached_uncorr = std::move(it->second);
      st.cached_uncorr_in.erase(it);
      break;
    }
  }
  const auto& own = joinable.columns();
  const bool correlated = own.has_value();

  if (!correlated) {
    Relation inner = cached_uncorr ? std::move(*cached_uncorr) : PlanQuery(st, sub);
    if (inner.columns.size() != 1) {
      Fail(in_ast.pos, "IN subquery must return exactly 1 column");
    }
    auto pb = BindExpr(st, probe_ast, rel.columns);
    BoundVal yb = BindColumnRef(st, inner.columns[0], std::nullopt);
    if (inner.columns[0].untyped_null) {
      yb.expr = BareNullOf(inner.columns[0]);
      yb.is_untyped_null = true;
      yb.untyped_params = inner.columns[0].untyped_params;
    }
    auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), in_ast.pos);

    auto outer_k = AppendProjectedCols(st, rel, {{std::move(pu.expr), pu.type}});
    auto inner_k = AppendProjectedCols(st, inner, {{std::move(yu.expr), yu.type}});

    const std::string cnt_p = st.FreshCol("__nic");
    const std::string nn_p = st.FreshCol("__ninn");
    const std::string hit_p = st.FreshCol("__inh");
    Query stats = inner.query.Select({CountRows().Alias(cnt_p), Col(inner_k[0]).Count().Alias(nn_p)});
    Query distinct_nonnull = inner.query.Filter(Col(inner_k[0]).IsNotNull())
                                 .Select({Col(inner_k[0])})
                                 .Distinct()
                                 .Select({Col(inner_k[0]), Lit(true).Alias(hit_p)});

    const bool flip = !st.inferred_params &&
                      EstimateCardinality(rel.query) < EstimateCardinality(distinct_nonnull);
    rel.query = flip
        ? distinct_nonnull.Join(rel.query, inner_k, outer_k, JoinType::Right)
        : rel.query.Join(distinct_nonnull, outer_k, inner_k, JoinType::Left);
    rel.query = rel.query.Join(stats, {}, {}, JoinType::Cross);

    Expr in_val = IfElse(
        Col(cnt_p).Equal(Lit(int64_t{0})),
        Lit(false),
        IfElse(
            Col(hit_p).IsNotNull(),
            Lit(true),
            IfElse(
                Col(outer_k[0]).IsNull().Or(Col(cnt_p).Greater(Col(nn_p))),
                LitNull(Type::Boolean),
                Lit(false))));
    Expr mark_expr = negated ? in_val.Not() : std::move(in_val);

    const std::string mark_p = st.FreshCol("__mk");
    std::vector<Expr> proj;
    proj.reserve(rel.columns.size() + 1);
    for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
    proj.push_back(std::move(mark_expr).Alias(mark_p));
    rel.query = rel.query.Select(std::move(proj));
    return MakeMarkColAst(rel, mark_p, true, in_ast.pos);
  }

  // Correlated IN / NOT IN mark
  {
    const auto& raw = std::get<SelectAst>(sub.body);
    bool global_aggregate = false;
    for (const auto& it : raw.items) global_aggregate = global_aggregate || ContainsAggregate(it.expr);
    for (const auto& o : sub.order_by) global_aggregate = global_aggregate || ContainsAggregate(o.expr);
    if (global_aggregate) {
      auto scalar = Node(ExprKind::ScalarSubquery, in_ast.pos);
      scalar.subquery = in_ast.subquery;
      auto compare = Node(ExprKind::Binary, in_ast.pos, negated ? "!=" : "=");
      compare.args = {probe_ast, DecorrelateOneScalar(st, rel, scalar, false)};
      SetNesting(compare);
      return compare;
    }
  }

  const SelectAst sel = AnnotateSelect(std::get<SelectAst>(sub.body), *own, rel.columns);
  if (sel.items.size() != 1) Fail(in_ast.pos, "IN subquery must return exactly 1 column");
  // ORDER BY does not affect IN membership, but its expressions must still be valid.
  ValidateUnevaluatedClauses(st, sub, sel, *own, rel.columns, false, false);
  CorrSplit split;
  if (sel.where) split = SplitCorrelatedWhere(*sel.where, *own, rel.columns);
  Relation inner = joinable.PlanRows(split.inner_only);

  std::vector<std::pair<Expr, Type>> outer_corr_exprs, inner_corr_exprs;
  for (const auto& [o_ast, i_ast] : split.corr_eqs) {
    auto ob = BindExpr(st, o_ast, rel.columns);
    auto ib = BindExpr(st, i_ast, inner.columns);
    auto [ou, iu] = UnifyPair(st, std::move(ob), std::move(ib), o_ast.pos);
    outer_corr_exprs.emplace_back(std::move(ou.expr), ou.type);
    inner_corr_exprs.emplace_back(std::move(iu.expr), iu.type);
  }
  auto pb = BindExpr(st, probe_ast, rel.columns);
  auto yb = BindExpr(st, sel.items[0].expr, inner.columns);
  auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), in_ast.pos);

  outer_corr_exprs.emplace_back(std::move(pu.expr), pu.type);
  inner_corr_exprs.emplace_back(std::move(yu.expr), yu.type);
  auto all_outer_keys = AppendProjectedCols(st, rel, std::move(outer_corr_exprs));
  auto all_inner_keys = AppendProjectedCols(st, inner, std::move(inner_corr_exprs));
  std::vector<std::string> outer_corr_names(all_outer_keys.begin(), all_outer_keys.end() - 1);
  std::vector<std::string> inner_corr_names(all_inner_keys.begin(), all_inner_keys.end() - 1);
  const std::string outer_probe_name = all_outer_keys.back();
  const std::string inner_val_name = all_inner_keys.back();

  if (split.corr_other.empty()) {
    const std::string cnt_p = st.FreshCol("__nic");
    const std::string nn_p = st.FreshCol("__ninn");
    const std::string hit_p = st.FreshCol("__inh");
    std::vector<Expr> gb_keys;
    gb_keys.reserve(inner_corr_names.size());
    for (const auto& ik : inner_corr_names) gb_keys.push_back(Col(ik));
    Query stats = inner.query.GroupBy(std::move(gb_keys),
                                      {CountRows().Alias(cnt_p), Col(inner_val_name).Count().Alias(nn_p)});

    Expr not_null = Col(all_inner_keys[0]).IsNotNull();
    for (size_t i = 1; i < all_inner_keys.size(); ++i) {
      not_null = not_null.And(Col(all_inner_keys[i]).IsNotNull());
    }
    std::vector<Expr> key_cols;
    key_cols.reserve(all_inner_keys.size() + 1);
    for (const auto& ik : all_inner_keys) key_cols.push_back(Col(ik));
    Query distinct_nonnull = inner.query.Filter(std::move(not_null)).Select(key_cols).Distinct();
    key_cols.push_back(Lit(true).Alias(hit_p));
    distinct_nonnull = distinct_nonnull.Select(std::move(key_cols));

    const bool flip_hit = !st.inferred_params &&
                          EstimateCardinality(rel.query) < EstimateCardinality(distinct_nonnull);
    rel.query = flip_hit
        ? distinct_nonnull.Join(rel.query, all_inner_keys, all_outer_keys, JoinType::Right)
        : rel.query.Join(distinct_nonnull, all_outer_keys, all_inner_keys, JoinType::Left);
    // Drop inner key columns from Join 1 before joining `stats` on `inner_corr_names`.
    {
      std::vector<Expr> mid_proj;
      mid_proj.reserve(rel.columns.size() + all_outer_keys.size() + 1);
      for (const auto& c : rel.columns) mid_proj.push_back(Col(c.physical));
      for (const auto& ok : all_outer_keys) mid_proj.push_back(Col(ok));
      mid_proj.push_back(Col(hit_p));
      rel.query = rel.query.Select(std::move(mid_proj));
    }

    const bool flip_stats = !st.inferred_params &&
                            EstimateCardinality(rel.query) < EstimateCardinality(stats);
    rel.query = flip_stats
        ? stats.Join(rel.query, inner_corr_names, outer_corr_names, JoinType::Right)
        : rel.query.Join(stats, outer_corr_names, inner_corr_names, JoinType::Left);

    Expr cnt0 = Coalesce({Col(cnt_p), Lit(int64_t{0})});
    Expr nn0 = Coalesce({Col(nn_p), Lit(int64_t{0})});
    Expr in_val = IfElse(
        cnt0.Equal(Lit(int64_t{0})),
        Lit(false),
        IfElse(
            Col(hit_p).IsNotNull(),
            Lit(true),
            IfElse(
                Col(outer_probe_name).IsNull().Or(cnt0.Greater(nn0)),
                LitNull(Type::Boolean),
                Lit(false))));
    Expr mark_expr = negated ? in_val.Not() : std::move(in_val);

    const std::string mark_p = st.FreshCol("__mk");
    std::vector<Expr> proj;
    proj.reserve(rel.columns.size() + 1);
    for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
    proj.push_back(std::move(mark_expr).Alias(mark_p));
    rel.query = rel.query.Select(std::move(proj));
    return MakeMarkColAst(rel, mark_p, true, in_ast.pos);
  }

  // Correlated IN / NOT IN with non-equality residual predicates: single-pass outer row-id
  // Left/Right join collapsed by row_id so multiple marks scale linearly in plan size.
  std::vector<ColumnRef> combined_scope = CombinedScope(inner.columns, rel.columns);
  ExprAst bound_res = *CombineConjuncts(split.corr_other);
  BindOuterRefsToPhysical(bound_res, inner.columns, rel.columns);
  auto rb = CoerceTo(st, BindExpr(st, bound_res, combined_scope, nullptr, nullptr, Type::Boolean),
                     Type::Boolean, bound_res.pos);
  const Expr residual = std::move(rb.expr);

  const std::string rid_p = st.FreshCol("__rid");
  const std::string tag_p = st.FreshCol("__inh");
  const std::string cnt_p = st.FreshCol("__nic");
  const std::string nn_p = st.FreshCol("__ninn");
  const std::string hit_p = st.FreshCol("__inhc");
  rel.query = rel.query.Window({}, {}, {RowNumber().Alias(rid_p)});
  {
    const auto inner_fields = inner.query.schema().fields;
    std::vector<Expr> tag_proj;
    tag_proj.reserve(inner_fields.size() + 1);
    for (const auto& f : inner_fields) tag_proj.push_back(Col(f.name));
    tag_proj.push_back(Lit(int64_t{1}).Alias(tag_p));
    inner.query = inner.query.Select(std::move(tag_proj));
  }
  rel.query = KeepLeft(st, rel.query, inner.query, JoinType::Left, combined_scope, residual)
      ? inner.query.Join(rel.query, inner_corr_names, outer_corr_names, JoinType::Right, residual)
      : rel.query.Join(inner.query, outer_corr_names, inner_corr_names, JoinType::Left, residual);

  Expr pair_hit = IfElse(
      Col(tag_p).IsNotNull().And(Col(outer_probe_name).Equal(Col(inner_val_name))),
      Lit(int64_t{1}),
      LitNull(Type::Int64));
  std::vector<Expr> aggs;
  aggs.reserve(rel.columns.size() + 4);
  for (const auto& c : rel.columns) aggs.push_back(Col(c.physical).AnyValue().Alias(c.physical));
  aggs.push_back(Col(outer_probe_name).AnyValue().Alias(outer_probe_name));
  aggs.push_back(Col(tag_p).Count().Alias(cnt_p));
  aggs.push_back(Col(inner_val_name).Count().Alias(nn_p));
  aggs.push_back(std::move(pair_hit).Count().Alias(hit_p));
  rel.query = rel.query.GroupBy({Col(rid_p)}, std::move(aggs));

  Expr in_val = IfElse(
      Col(cnt_p).Equal(Lit(int64_t{0})),
      Lit(false),
      IfElse(
          Col(hit_p).Greater(Lit(int64_t{0})),
          Lit(true),
          IfElse(
              Col(outer_probe_name).IsNull().Or(Col(cnt_p).Greater(Col(nn_p))),
              LitNull(Type::Boolean),
              Lit(false))));
  Expr mark_expr = negated ? in_val.Not() : std::move(in_val);

  const std::string mark_p = st.FreshCol("__mk");
  std::vector<Expr> proj;
  proj.reserve(rel.columns.size() + 1);
  for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
  proj.push_back(std::move(mark_expr).Alias(mark_p));
  rel.query = rel.query.Select(std::move(proj));
  return MakeMarkColAst(rel, mark_p, true, in_ast.pos);
}

Expr MakeComparisonExpr(const Expr& lhs, const Expr& rhs, std::string_view op) {
  if (op == "=") return lhs.Equal(rhs);
  if (op == "!=") return lhs.NotEqual(rhs);
  if (op == "<") return lhs.Less(rhs);
  if (op == "<=") return lhs.LessEqual(rhs);
  if (op == ">") return lhs.Greater(rhs);
  return lhs.GreaterEqual(rhs);
}

// Build exact 3VL expression for x <op> ANY/ALL (S) from (cnt, nn, min, max) statistics,
// for all operators other than = ANY and != ALL (which use equality membership).
Expr BuildQuantifiedMinMaxMark(const Expr& probe, const Expr& cnt, const Expr& nn,
                               const std::optional<Expr>& mn, const std::optional<Expr>& mx,
                               std::string_view op, bool is_all) {
  if (is_all) {
    Expr counterexample = Lit(false);
    if (op == ">") counterexample = probe.LessEqual(*mx);
    else if (op == ">=") counterexample = probe.Less(*mx);
    else if (op == "<") counterexample = probe.GreaterEqual(*mn);
    else if (op == "<=") counterexample = probe.Greater(*mn);
    else counterexample = probe.NotEqual(*mn).Or(probe.NotEqual(*mx));  // op == "="
    return IfElse(
        cnt.Equal(Lit(int64_t{0})),
        Lit(true),
        IfElse(
            probe.IsNull(),
            LitNull(Type::Boolean),
            IfElse(
                nn.Greater(Lit(int64_t{0})).And(std::move(counterexample)),
                Lit(false),
                IfElse(cnt.Greater(nn), LitNull(Type::Boolean), Lit(true)))));
  }
  Expr witness = Lit(false);
  if (op == ">") witness = probe.Greater(*mn);
  else if (op == ">=") witness = probe.GreaterEqual(*mn);
  else if (op == "<") witness = probe.Less(*mx);
  else if (op == "<=") witness = probe.LessEqual(*mx);
  else witness = probe.NotEqual(*mn).Or(probe.NotEqual(*mx));  // op == "!="
  return IfElse(
      cnt.Equal(Lit(int64_t{0})),
      Lit(false),
      IfElse(
          probe.IsNull(),
          LitNull(Type::Boolean),
          IfElse(
              nn.Greater(Lit(int64_t{0})).And(std::move(witness)),
              Lit(true),
              IfElse(cnt.Greater(nn), LitNull(Type::Boolean), Lit(false)))));
}

// Decorrelate x <op> ANY/SOME/ALL (subquery) into a nullable Boolean mark column on `rel`,
// with exact SQL three-valued logic matching DuckDB 2.0.1.
ExprAst DecorrelateQuantifiedMark(PlannerState& st, Relation& rel, const ExprAst& q_ast) {
  const std::string& op = q_ast.text;
  const bool is_all = q_ast.flag;
  const bool is_in_equiv = (op == "=" && !is_all) || (op == "!=" && is_all);
  const bool need_min = !is_in_equiv &&
      (op == "=" || op == "!=" || (is_all ? (op == "<" || op == "<=") : (op == ">" || op == ">=")));
  const bool need_max = !is_in_equiv &&
      (op == "=" || op == "!=" || (is_all ? (op == ">" || op == ">=") : (op == "<" || op == "<=")));
  JoinableSubquery joinable(st, rel, q_ast.subquery, SubqueryUse::Comparison);
  const auto& sub = joinable.query();
  ExprAst probe_ast = RewriteScalarsInExpr(st, rel, q_ast.args[0], nullptr);

  auto finish_mark = [&](Expr mark_expr) -> ExprAst {
    const std::string mark_p = st.FreshCol("__mk");
    std::vector<Expr> proj;
    proj.reserve(rel.columns.size() + 1);
    for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
    proj.push_back(std::move(mark_expr).Alias(mark_p));
    rel.query = rel.query.Select(std::move(proj));
    rel.columns.push_back({"", "", mark_p, detail::FoldAscii(mark_p), mark_p, Type::Boolean, true, true});
    return PhysicalColumn(mark_p, q_ast.pos);
  };

  const auto& own = joinable.columns();
  const bool correlated = own.has_value();

  if (!correlated) {
    Relation inner = PlanQuery(st, sub);
    if (inner.columns.size() != 1) {
      Fail(q_ast.pos, "ANY/ALL subquery must return exactly 1 column");
    }
    auto pb = BindExpr(st, probe_ast, rel.columns);
    BoundVal yb = BindColumnRef(st, inner.columns[0], std::nullopt);
    if (inner.columns[0].untyped_null) {
      yb.expr = BareNullOf(inner.columns[0]);
      yb.is_untyped_null = true;
      yb.untyped_params = inner.columns[0].untyped_params;
    }
    auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), q_ast.pos);

    auto outer_k = AppendProjectedCols(st, rel, {{std::move(pu.expr), pu.type}});
    auto inner_k = AppendProjectedCols(st, inner, {{std::move(yu.expr), yu.type}});

    if (is_in_equiv) {
      const std::string cnt_p = st.FreshCol("__qic");
      const std::string nn_p = st.FreshCol("__qinn");
      const std::string hit_p = st.FreshCol("__qih");
      Query stats = inner.query.Select({CountRows().Alias(cnt_p), Col(inner_k[0]).Count().Alias(nn_p)});
      Query distinct_nonnull = inner.query.Filter(Col(inner_k[0]).IsNotNull())
                                   .Select({Col(inner_k[0])})
                                   .Distinct()
                                   .Select({Col(inner_k[0]), Lit(true).Alias(hit_p)});
      const bool flip = !st.inferred_params &&
                        EstimateCardinality(rel.query) < EstimateCardinality(distinct_nonnull);
      rel.query = flip
          ? distinct_nonnull.Join(rel.query, inner_k, outer_k, JoinType::Right)
          : rel.query.Join(distinct_nonnull, outer_k, inner_k, JoinType::Left);
      rel.query = rel.query.Join(stats, {}, {}, JoinType::Cross);
      Expr in_val = IfElse(
          Col(cnt_p).Equal(Lit(int64_t{0})),
          Lit(false),
          IfElse(
              Col(hit_p).IsNotNull(),
              Lit(true),
              IfElse(
                  Col(outer_k[0]).IsNull().Or(Col(cnt_p).Greater(Col(nn_p))),
                  LitNull(Type::Boolean),
                  Lit(false))));
      return finish_mark(is_all ? in_val.Not() : std::move(in_val));
    }

    const std::string cnt_p = st.FreshCol("__qc");
    const std::string nn_p = st.FreshCol("__qnn");
    std::string mn_p, mx_p;
    std::vector<Expr> stat_aggs;
    stat_aggs.push_back(CountRows().Alias(cnt_p));
    stat_aggs.push_back(Col(inner_k[0]).Count().Alias(nn_p));
    if (need_min) {
      mn_p = st.FreshCol("__qmn");
      stat_aggs.push_back(Col(inner_k[0]).Min().Alias(mn_p));
    }
    if (need_max) {
      mx_p = st.FreshCol("__qmx");
      stat_aggs.push_back(Col(inner_k[0]).Max().Alias(mx_p));
    }
    Query stats = inner.query.Select(std::move(stat_aggs));
    rel.query = rel.query.Join(stats, {}, {}, JoinType::Cross);
    std::optional<Expr> mn = need_min ? std::optional<Expr>(Col(mn_p)) : std::nullopt;
    std::optional<Expr> mx = need_max ? std::optional<Expr>(Col(mx_p)) : std::nullopt;
    return finish_mark(BuildQuantifiedMinMaxMark(Col(outer_k[0]), Col(cnt_p), Col(nn_p), mn, mx, op, is_all));
  }

  // Correlated ANY/ALL subquery
  {
    const auto& raw = std::get<SelectAst>(sub.body);
    bool global_aggregate = false;
    for (const auto& it : raw.items) global_aggregate = global_aggregate || ContainsAggregate(it.expr);
    for (const auto& o : sub.order_by) global_aggregate = global_aggregate || ContainsAggregate(o.expr);
    if (global_aggregate) {
      auto scalar = Node(ExprKind::ScalarSubquery, q_ast.pos);
      scalar.subquery = q_ast.subquery;
      auto compare = Node(ExprKind::Binary, q_ast.pos, op);
      compare.args = {probe_ast, DecorrelateOneScalar(st, rel, scalar, false)};
      SetNesting(compare);
      return compare;
    }
  }

  const SelectAst sel = AnnotateSelect(std::get<SelectAst>(sub.body), *own, rel.columns);
  if (sel.items.size() != 1) Fail(q_ast.pos, "ANY/ALL subquery must return exactly 1 column");
  // ORDER BY does not affect ANY/ALL comparisons, but its expressions must still be valid.
  ValidateUnevaluatedClauses(st, sub, sel, *own, rel.columns, false, false);
  CorrSplit split;
  if (sel.where) split = SplitCorrelatedWhere(*sel.where, *own, rel.columns);
  Relation inner = joinable.PlanRows(split.inner_only);

  std::vector<std::pair<Expr, Type>> outer_corr_exprs, inner_corr_exprs;
  for (const auto& [o_ast, i_ast] : split.corr_eqs) {
    auto ob = BindExpr(st, o_ast, rel.columns);
    auto ib = BindExpr(st, i_ast, inner.columns);
    auto [ou, iu] = UnifyPair(st, std::move(ob), std::move(ib), o_ast.pos);
    outer_corr_exprs.emplace_back(std::move(ou.expr), ou.type);
    inner_corr_exprs.emplace_back(std::move(iu.expr), iu.type);
  }
  auto pb = BindExpr(st, probe_ast, rel.columns);
  auto yb = BindExpr(st, sel.items[0].expr, inner.columns);
  auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), q_ast.pos);

  outer_corr_exprs.emplace_back(std::move(pu.expr), pu.type);
  inner_corr_exprs.emplace_back(std::move(yu.expr), yu.type);
  auto all_outer_keys = AppendProjectedCols(st, rel, std::move(outer_corr_exprs));
  auto all_inner_keys = AppendProjectedCols(st, inner, std::move(inner_corr_exprs));
  std::vector<std::string> outer_corr_names(all_outer_keys.begin(), all_outer_keys.end() - 1);
  std::vector<std::string> inner_corr_names(all_inner_keys.begin(), all_inner_keys.end() - 1);
  const std::string outer_probe_name = all_outer_keys.back();
  const std::string inner_val_name = all_inner_keys.back();

  if (split.corr_other.empty()) {
    const std::string cnt_p = st.FreshCol("__qc");
    const std::string nn_p = st.FreshCol("__qnn");
    std::vector<Expr> gb_keys;
    gb_keys.reserve(inner_corr_names.size());
    for (const auto& ik : inner_corr_names) gb_keys.push_back(Col(ik));

    if (is_in_equiv) {
      const std::string hit_p = st.FreshCol("__qih");
      Query stats = inner.query.GroupBy(std::move(gb_keys),
                                        {CountRows().Alias(cnt_p), Col(inner_val_name).Count().Alias(nn_p)});
      Expr not_null = Col(all_inner_keys[0]).IsNotNull();
      for (size_t i = 1; i < all_inner_keys.size(); ++i) {
        not_null = not_null.And(Col(all_inner_keys[i]).IsNotNull());
      }
      std::vector<Expr> key_cols;
      key_cols.reserve(all_inner_keys.size() + 1);
      for (const auto& ik : all_inner_keys) key_cols.push_back(Col(ik));
      Query distinct_nonnull = inner.query.Filter(std::move(not_null)).Select(key_cols).Distinct();
      key_cols.push_back(Lit(true).Alias(hit_p));
      distinct_nonnull = distinct_nonnull.Select(std::move(key_cols));

      const bool flip_hit = !st.inferred_params &&
                            EstimateCardinality(rel.query) < EstimateCardinality(distinct_nonnull);
      rel.query = flip_hit
          ? distinct_nonnull.Join(rel.query, all_inner_keys, all_outer_keys, JoinType::Right)
          : rel.query.Join(distinct_nonnull, all_outer_keys, all_inner_keys, JoinType::Left);
      {
        std::vector<Expr> mid_proj;
        mid_proj.reserve(rel.columns.size() + all_outer_keys.size() + 1);
        for (const auto& c : rel.columns) mid_proj.push_back(Col(c.physical));
        for (const auto& ok : all_outer_keys) mid_proj.push_back(Col(ok));
        mid_proj.push_back(Col(hit_p));
        rel.query = rel.query.Select(std::move(mid_proj));
      }
      const bool flip_stats = !st.inferred_params &&
                              EstimateCardinality(rel.query) < EstimateCardinality(stats);
      rel.query = flip_stats
          ? stats.Join(rel.query, inner_corr_names, outer_corr_names, JoinType::Right)
          : rel.query.Join(stats, outer_corr_names, inner_corr_names, JoinType::Left);
      Expr cnt0 = Coalesce({Col(cnt_p), Lit(int64_t{0})});
      Expr nn0 = Coalesce({Col(nn_p), Lit(int64_t{0})});
      Expr in_val = IfElse(
          cnt0.Equal(Lit(int64_t{0})),
          Lit(false),
          IfElse(
              Col(hit_p).IsNotNull(),
              Lit(true),
              IfElse(
                  Col(outer_probe_name).IsNull().Or(cnt0.Greater(nn0)),
                  LitNull(Type::Boolean),
                  Lit(false))));
      return finish_mark(is_all ? in_val.Not() : std::move(in_val));
    }

    std::string mn_p, mx_p;
    std::vector<Expr> stat_aggs;
    stat_aggs.push_back(CountRows().Alias(cnt_p));
    stat_aggs.push_back(Col(inner_val_name).Count().Alias(nn_p));
    if (need_min) {
      mn_p = st.FreshCol("__qmn");
      stat_aggs.push_back(Col(inner_val_name).Min().Alias(mn_p));
    }
    if (need_max) {
      mx_p = st.FreshCol("__qmx");
      stat_aggs.push_back(Col(inner_val_name).Max().Alias(mx_p));
    }
    Query stats = inner.query.GroupBy(std::move(gb_keys), std::move(stat_aggs));
    const bool flip = !st.inferred_params &&
                      EstimateCardinality(rel.query) < EstimateCardinality(stats);
    rel.query = flip
        ? stats.Join(rel.query, inner_corr_names, outer_corr_names, JoinType::Right)
        : rel.query.Join(stats, outer_corr_names, inner_corr_names, JoinType::Left);
    Expr cnt0 = Coalesce({Col(cnt_p), Lit(int64_t{0})});
    Expr nn0 = Coalesce({Col(nn_p), Lit(int64_t{0})});
    std::optional<Expr> mn = need_min ? std::optional<Expr>(Col(mn_p)) : std::nullopt;
    std::optional<Expr> mx = need_max ? std::optional<Expr>(Col(mx_p)) : std::nullopt;
    return finish_mark(BuildQuantifiedMinMaxMark(Col(outer_probe_name), cnt0, nn0, mn, mx, op, is_all));
  }

  // Correlated ANY/ALL with non-equality residual: single-pass row_number() + Left/Right join + GroupBy(rid).
  std::vector<ColumnRef> combined_scope = CombinedScope(inner.columns, rel.columns);
  ExprAst bound_res = *CombineConjuncts(split.corr_other);
  BindOuterRefsToPhysical(bound_res, inner.columns, rel.columns);
  auto rb = CoerceTo(st, BindExpr(st, bound_res, combined_scope, nullptr, nullptr, Type::Boolean),
                     Type::Boolean, bound_res.pos);
  const Expr residual = std::move(rb.expr);

  const std::string rid_p = st.FreshCol("__rid");
  const std::string tag_p = st.FreshCol("__qtag");
  const std::string cnt_p = st.FreshCol("__qc");
  const std::string nn_p = st.FreshCol("__qnn");
  const std::string dec_p = st.FreshCol("__qdec");
  rel.query = rel.query.Window({}, {}, {RowNumber().Alias(rid_p)});
  {
    const auto inner_fields = inner.query.schema().fields;
    std::vector<Expr> tag_proj;
    tag_proj.reserve(inner_fields.size() + 1);
    for (const auto& f : inner_fields) tag_proj.push_back(Col(f.name));
    tag_proj.push_back(Lit(int64_t{1}).Alias(tag_p));
    inner.query = inner.query.Select(std::move(tag_proj));
  }
  rel.query = KeepLeft(st, rel.query, inner.query, JoinType::Left, combined_scope, residual)
      ? inner.query.Join(rel.query, inner_corr_names, outer_corr_names, JoinType::Right, residual)
      : rel.query.Join(inner.query, outer_corr_names, inner_corr_names, JoinType::Left, residual);

  Expr pair_cmp = MakeComparisonExpr(Col(outer_probe_name), Col(inner_val_name), op);
  Expr deciding = is_all ? pair_cmp.Not() : std::move(pair_cmp);
  Expr pair_dec = IfElse(Col(tag_p).IsNotNull().And(std::move(deciding)), Lit(int64_t{1}), LitNull(Type::Int64));
  std::vector<Expr> aggs;
  aggs.reserve(rel.columns.size() + 4);
  for (const auto& c : rel.columns) aggs.push_back(Col(c.physical).AnyValue().Alias(c.physical));
  aggs.push_back(Col(outer_probe_name).AnyValue().Alias(outer_probe_name));
  aggs.push_back(Col(tag_p).Count().Alias(cnt_p));
  aggs.push_back(Col(inner_val_name).Count().Alias(nn_p));
  aggs.push_back(std::move(pair_dec).Count().Alias(dec_p));
  rel.query = rel.query.GroupBy({Col(rid_p)}, std::move(aggs));

  Expr mark_expr = is_all
      ? IfElse(
            Col(cnt_p).Equal(Lit(int64_t{0})),
            Lit(true),
            IfElse(
                Col(dec_p).Greater(Lit(int64_t{0})),
                Lit(false),
                IfElse(
                    Col(outer_probe_name).IsNull().Or(Col(cnt_p).Greater(Col(nn_p))),
                    LitNull(Type::Boolean),
                    Lit(true))))
      : IfElse(
            Col(cnt_p).Equal(Lit(int64_t{0})),
            Lit(false),
            IfElse(
                Col(dec_p).Greater(Lit(int64_t{0})),
                Lit(true),
                IfElse(
                    Col(outer_probe_name).IsNull().Or(Col(cnt_p).Greater(Col(nn_p))),
                    LitNull(Type::Boolean),
                    Lit(false))));
  return finish_mark(std::move(mark_expr));
}

ExprAst RewriteScalarsInExpr(PlannerState& st, Relation& rel, const ExprAst& expr,
                             const ExprAst* top_conjunct) {
  detail::CheckStack(expr.nesting);
  // Each of these joins one value to every row and keeps the rows as they are, unless it says
  // otherwise by clearing `added`.
  auto add_column = [&](auto decorrelate) {
    KeepOuterRows(rel);
    ExprAst column = decorrelate();
    if (rel.added) rel.added->after = rel.query;
    return column;
  };
  if (expr.kind == ExprKind::ScalarSubquery) {
    const bool strict = top_conjunct && IsStrictNullRejectingConjunct(*top_conjunct, &expr);
    return add_column([&] { return DecorrelateOneScalar(st, rel, expr, strict); });
  }
  if (expr.kind == ExprKind::Exists) {
    return add_column([&] { return DecorrelateExistsMark(st, rel, expr); });
  }
  if (expr.kind == ExprKind::InSubquery) {
    if (!expr.args.empty() && expr.args[0].kind == ExprKind::Tuple) {
      return add_column([&] { return DecorrelateTupleInMark(st, rel, expr); });
    }
    return add_column([&] { return DecorrelateInMark(st, rel, expr); });
  }
  if (expr.kind == ExprKind::QuantifiedSubquery) {
    return add_column([&] { return DecorrelateQuantifiedMark(st, rel, expr); });
  }
  ExprAst out = expr;
  for (size_t i = 0; i < expr.args.size(); ++i) {
    // Only pass top_conjunct when we are directly at the top conjunct level.
    const ExprAst* pass_top = (top_conjunct == &expr) ? top_conjunct : nullptr;
    out.args[i] = RewriteScalarsInExpr(st, rel, expr.args[i], pass_top);
  }
  if (expr.filter) {
    out.filter = std::make_shared<ExprAst>(RewriteScalarsInExpr(st, rel, *expr.filter, nullptr));
  }
  if (expr.window) {
    auto win = std::make_shared<WindowAst>(*expr.window);
    for (auto& p : win->partition_by) p = RewriteScalarsInExpr(st, rel, p, nullptr);
    for (auto& o : win->order_by) o.expr = RewriteScalarsInExpr(st, rel, o.expr, nullptr);
    out.window = std::move(win);
  }
  return out;
}

}  // namespace

ExprAst DecorrelateScalarSubqueries(PlannerState& st, Relation& rel, const ExprAst& expr) {
  if (!ContainsSubquery(expr)) return expr;
  return RewriteScalarsInExpr(st, rel, expr, nullptr);
}

ExprAst DecorrelatePredicate(PlannerState& st, Relation& rel, const ExprAst& pred, bool is_top_level_filter) {
  detail::CheckStack();
  if (!ContainsSubquery(pred)) return pred;
  if (!is_top_level_filter) {
    return RewriteScalarsInExpr(st, rel, pred, nullptr);
  }
  std::vector<const ExprAst*> conjuncts;
  SplitConjuncts(pred, conjuncts);
  std::vector<ExprAst> remaining;
  for (const ExprAst* c : conjuncts) {
    if (!ContainsSubquery(*c)) {
      remaining.push_back(*c);
      continue;
    }
    if (c->kind == ExprKind::Exists) {
      if (auto r = DecorrelateExists(st, rel, *c)) remaining.push_back(std::move(*r));
      continue;
    }
    if (c->kind == ExprKind::InSubquery) {
      if (auto r = DecorrelateInSubquery(st, rel, *c)) remaining.push_back(std::move(*r));
      continue;
    }
    if (c->kind == ExprKind::QuantifiedSubquery) {
      if (c->text == "=" && !c->flag) {
        ExprAst as_in = *c;
        as_in.kind = ExprKind::InSubquery;
        as_in.flag = false;
        if (auto r = DecorrelateInSubquery(st, rel, as_in)) remaining.push_back(std::move(*r));
      } else {
        remaining.push_back(DecorrelateQuantifiedMark(st, rel, *c));
      }
      continue;
    }
    // Check for NOT (x IN (subquery)) parsed as Unary("not", InSubquery)
    if (c->kind == ExprKind::Unary && c->text == "not" && c->args.size() == 1 &&
        (c->args[0].kind == ExprKind::InSubquery || c->args[0].kind == ExprKind::Exists)) {
      ExprAst flipped = c->args[0];
      flipped.flag = !flipped.flag;
      if (flipped.kind == ExprKind::Exists) {
        if (auto r = DecorrelateExists(st, rel, flipped)) remaining.push_back(std::move(*r));
      } else {
        if (auto r = DecorrelateInSubquery(st, rel, flipped)) remaining.push_back(std::move(*r));
      }
      continue;
    }
    // Scalar subquery inside conjunct (e.g. a = (SELECT ...))
    remaining.push_back(RewriteScalarsInExpr(st, rel, *c, c));
  }
  if (remaining.empty()) {
    auto tr = Node(ExprKind::Boolean, pred.pos);
    tr.flag = true;
    return tr;
  }
  return *CombineConjuncts(remaining);
}

bool TryApplyUncorrelatedPositiveIn(PlannerState& st, Relation& rel, const ExprAst& probe_ast,
                                    Relation& inner, Position pos) {
  auto pb = BindExpr(st, probe_ast, rel.columns);
  BoundVal yb = BindColumnRef(st, inner.columns[0], std::nullopt);
  if (inner.columns[0].untyped_null) {
    yb.expr = BareNullOf(inner.columns[0]);
    yb.is_untyped_null = true;
    yb.untyped_params = inner.columns[0].untyped_params;
  }
  auto [pu, yu] = UnifyPair(st, std::move(pb), std::move(yb), pos);
  // Reject pushdown if UnifyPair wrapped the probe in a potentially throwing cast
  // (e.g. timestamp[s] -> timestamp[ns] or integer -> decimal narrowing) that would
  // now execute on rows the downstream join discards. An integer overflow fails there, as in any condition on one table.
  if (!IsNonThrowingScalarBound(rel.columns, pu.expr, detail::Overflow::MayHide)) {
    return false;
  }
  const Query before = rel.query;
  std::string probe;
  if (inner.grouped_keys && detail::ExprAccess::Get(pu.expr).op == detail::Op::Column &&
      detail::ExprAccess::Get(yu.expr).op == detail::Op::Column) {
    probe = detail::ExprAccess::Get(pu.expr).name;
  }
  auto outer_k = AppendProjectedCols(st, rel, {{std::move(pu.expr), pu.type}});
  auto inner_k = AppendProjectedCols(st, inner, {{std::move(yu.expr), yu.type}});
  const bool flip = !st.inferred_params &&
                    EstimateCardinality(rel.query) < EstimateCardinality(inner.query);
  rel.query = flip
      ? inner.query.Join(rel.query, inner_k, outer_k, JoinType::RightSemi)
      : rel.query.Join(inner.query, outer_k, inner_k, JoinType::LeftSemi);
  RestoreRelationCols(rel);
  if (!probe.empty()) {
    rel.group_filter = std::make_shared<const GroupFilter>(
        GroupFilter{std::move(probe), inner.grouped_keys, before, rel.query});
  }
  return true;
}

}  // namespace quixote::sql
