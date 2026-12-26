// SPDX-License-Identifier: MIT
// SQL date and time functions that are built from engine expressions.
#include "expression.h"
#include "sql/interval.h"
#include "sql/planner_internal.h"
#include "temporal.h"

namespace quixote::sql {
namespace {

class DateFunctionBinder {
 public:
  DateFunctionBinder(PlannerState& st, const std::string& fn, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                     GroupEnv* group_env, std::vector<WindowBinding>* windows)
      : st_(st), fn_(fn), ast_(ast), cols_(cols), group_env_(group_env), windows_(windows) {}

  std::optional<BoundVal> Bind() {
    if (fn_ == "dayname" || fn_ == "monthname") {
      Arguments(1, "a date");
      return Value(Temporal(0, Type::Date32).expr.Strftime(fn_ == "dayname" ? "%A" : "%B"), Type::Utf8);
    }
    if (fn_ == "last_day") {
      Arguments(1, "a date");
      return Value(detail::ExprAccess::LastDay(AsDate(Temporal(0, Type::Date32))), Type::Date32);
    }
    if (fn_ == "strftime") return Strftime();
    if (fn_ == "strptime" || fn_ == "try_strptime") return Strptime();
    if (fn_ == "make_date") {
      Arguments(3, "a year, month and day");
      return Value(MakeDate(Integer(0), Integer(1), Integer(2)), Type::Date32);
    }
    if (fn_ == "make_time") {
      Arguments(3, "an hour, minute and second");
      return Value(MakeTime(Integer(0), Integer(1), Number(2)), Type::Time(TimeUnit::Micro));
    }
    if (fn_ == "make_timestamp") {
      Arguments(6, "a year, month, day, hour, minute and second");
      return Value(MakeTimestamp(Integer(0), Integer(1), Integer(2), Integer(3), Integer(4), Number(5)),
                   Type::TimestampUs());
    }
    if (fn_ == "to_timestamp") return ToTimestamp();
    if (fn_ == "epoch_ms") return EpochMs();
    if (fn_ == "millisecond" || fn_ == "microsecond") return PartsOfMinute(fn_ == "millisecond" ? 1000 : 1'000'000);
    if (fn_ == "time_bucket") return TimeBucket();
    if (fn_ == "datepart") {
      auto call = ast_;
      call.text = "date_part";
      return BindExpr(st_, call, cols_, group_env_, windows_);
    }
    return std::nullopt;
  }

 private:
  static BoundVal Value(Expr expr, Type type) { return {std::move(expr), type, false, nullptr}; }

  void Arguments(size_t count, std::string_view what) {
    if (ast_.args.size() != count) Fail(ast_.pos, fn_ + " requires " + std::string(what));
  }

  BoundVal Argument(size_t i, Type untyped) {
    return Typed(i, BindExpr(st_, ast_.args[i], cols_, group_env_, windows_, untyped), untyped);
  }
  BoundVal Typed(size_t i, BoundVal v, Type untyped) {
    return v.is_untyped_null ? CoerceTo(st_, std::move(v), untyped, ast_.args[i].pos) : v;
  }

  static bool IsTemporal(const Type& type) { return type.is_date() || type.id() == TypeId::Timestamp; }

  // A date or timestamp. As for year() and its kind, a string literal is read as one.
  BoundVal Temporal(size_t i, Type untyped) { return Temporal(i, Argument(i, untyped)); }
  BoundVal Temporal(size_t i, BoundVal v) {
    if (v.literal_ast && v.literal_ast->kind == ExprKind::String)
      v = CoerceTo(st_, std::move(v), Type::TimestampUs(), ast_.args[i].pos);
    if (!IsTemporal(v.type)) Fail(ast_.args[i].pos, fn_ + " requires a DATE or TIMESTAMP", ErrorCode::Type);
    return v;
  }
  Expr AsDate(BoundVal v) {
    return v.type == Type::Date32 ? v.expr : SqlCast(std::move(v.expr), v.type, Type::Date32, ast_.pos);
  }

  Expr Integer(size_t i) {
    auto v = Argument(i, Type::Int64);
    const bool text = v.literal_ast && v.literal_ast->kind == ExprKind::String;
    if (!text && !v.type.integer_bits()) Fail(ast_.args[i].pos, fn_ + " requires integers", ErrorCode::Type);
    return CoerceTo(st_, std::move(v), Type::Int64, ast_.args[i].pos).expr;
  }
  Expr Number(size_t i) {
    auto v = Argument(i, Type::Float64);
    const bool text = v.literal_ast && v.literal_ast->kind == ExprKind::String;
    if (!text && !v.type.integer_bits() && !v.type.is_floating() && v.type.id() != TypeId::Decimal128)
      Fail(ast_.args[i].pos, fn_ + " requires a number", ErrorCode::Type);
    return CoerceTo(st_, std::move(v), Type::Float64, ast_.args[i].pos).expr;
  }

  // A format is read when the query is planned. Null when it is NULL.
  std::optional<std::string> Format(size_t i) { return Format(i, Argument(i, Type::Utf8)); }
  std::optional<std::string> Format(size_t i, const BoundVal& v) {
    const auto& node = detail::ExprAccess::Get(v.expr);
    if (!v.type.is_text()) Fail(ast_.args[i].pos, fn_ + " requires a format string", ErrorCode::Type);
    // While the types of parameters are inferred, a format that depends on one is not known.
    if (node.op == detail::Op::TypedNull || v.has_param) return std::nullopt;
    if (node.op != detail::Op::Literal)
      Fail(ast_.args[i].pos, fn_ + " requires a constant format", ErrorCode::NotImplemented);
    return node.name;
  }
  template <typename Build>
  auto Checked(size_t format, Build&& build) {
    try {
      return build();
    } catch (const EngineError& e) {
      Fail(ast_.args[format].pos, fn_ + ": " + e.what(), e.code());
    }
  }

  // The text of a constant, or nullptr.
  static const std::string* ConstantText(const BoundVal& v) {
    const auto& node = detail::ExprAccess::Get(v.expr);
    return !v.is_untyped_null && !v.has_param && v.type.is_text() && node.op == detail::Op::Literal ? &node.name : nullptr;
  }

  // SQLite puts the format first, and DuckDB takes either order. A typed date settles it. If there
  // is none, a constant with a % is the format, and so is text that is not constant. A NULL, a
  // parameter or a constant without a % can be either, and then the date comes first.
  BoundVal Strftime() {
    Arguments(2, "a date and a format");
    enum class Part { Date, Format, Either };
    // A NULL or a parameter gets its type once it is clear which part it is.
    auto first = BindExpr(st_, ast_.args[0], cols_, group_env_, windows_);
    auto second = BindExpr(st_, ast_.args[1], cols_, group_env_, windows_);
    const auto part = [](const BoundVal& v) {
      if (v.is_untyped_null) return Part::Either;
      if (IsTemporal(v.type)) return Part::Date;
      const auto* text = ConstantText(v);
      return text ? text->find('%') == std::string::npos ? Part::Either : Part::Format
                  : v.type.is_text() ? Part::Format : Part::Either;
    };
    const auto a = part(first), b = part(second);
    const bool format_first = b == Part::Date ? a != Part::Date : a == Part::Format && b != Part::Format;
    const size_t date = format_first ? 1 : 0, format = 1 - date;
    auto v = Typed(date, std::move(format_first ? second : first), Type::Date32);
    if (ConstantText(v)) v = CoerceTo(st_, std::move(v), Type::TimestampUs(), ast_.args[date].pos);
    const auto value = Temporal(date, std::move(v));
    auto& pattern = format_first ? first : second;
    const bool null_format = pattern.is_untyped_null && !pattern.has_param;
    pattern = Typed(format, std::move(pattern), Type::Utf8);
    if (null_format) return Value(std::move(pattern.expr), Type::Utf8);  // with the conditions of a CASE
    const auto text = Format(format, pattern);
    if (!text) return Value(LitNull(Type::Utf8), Type::Utf8);
    return Checked(format, [&] { return Value(value.expr.Strftime(*text), Type::Utf8); });
  }

  BoundVal Strptime() {
    Arguments(2, "a string and a format");
    auto v = Argument(0, Type::Utf8);
    if (!v.type.is_text()) Fail(ast_.args[0].pos, fn_ + " requires a string", ErrorCode::Type);
    const auto format = Format(1);
    if (!format) return Value(LitNull(Type::TimestampUs()), Type::TimestampUs());
    return Checked(1, [&] {
      auto parsed = fn_ == "strptime" ? v.expr.Strptime(*format) : v.expr.TryStrptime(*format);
      const Type type = detail::ExprAccess::Get(parsed).type;
      return Value(std::move(parsed), type);
    });
  }

  BoundVal ToTimestamp() {
    Arguments(1, "a number of seconds");
    const auto epoch = LitTicks(0, Type::TimestampUtc());
    auto v = Argument(0, Type::Float64);
    if (v.type.integer_bits())
      return Value(epoch.DateAddInterval("second", Integer(0)), Type::TimestampUtc());
    // Ties go to even, as in a cast.
    auto micros = SqlCast(Number(0).Multiply(Lit(1e6)), Type::Float64, Type::Int64, ast_.pos);
    return Value(epoch.DateAddInterval("microsecond", std::move(micros)), Type::TimestampUtc());
  }

  // Milliseconds since 1970 as a timestamp, or of a date, timestamp or time.
  BoundVal EpochMs() {
    Arguments(1, "a number of milliseconds or a timestamp");
    auto v = Argument(0, Type::Int64);
    if (v.type.integer_bits())
      return Value(LitTicks(0, Type::TimestampUs()).DateAddInterval("millisecond", Integer(0)), Type::TimestampUs());
    if (!v.type.is_time()) v = Temporal(0, Type::TimestampUs());
    auto epoch = v.type.is_date() ? Lit(std::chrono::sys_days{}) : LitTicks(0, v.type);
    return Value(v.expr.DateDiff("millisecond", std::move(epoch)), Type::Int64);
  }

  // Like second(), but in milliseconds or microseconds, so they count the seconds too, as in DuckDB.
  BoundVal PartsOfMinute(int64_t parts) {
    Arguments(1, "a timestamp or time");
    auto v = Argument(0, Type::TimestampUs());
    if (!v.type.is_time()) v = Temporal(0, std::move(v));
    if (v.type.is_date()) Fail(ast_.args[0].pos, fn_ + " requires a TIMESTAMP or TIME", ErrorCode::Type);
    return Value(detail::ExprAccess::PartsOfMinute(std::move(v.expr), parts), Type::Int64);
  }

  // The last multiple of `width` up to `value`. The width is at most a third of the largest number.
  static Expr Floor(const Expr& value, int64_t width) {
    return value.Subtract(value.Modulo(Lit(width)).Add(Lit(width)).Modulo(Lit(width)));
  }

  // Buckets of months start from January 2000 and all others from Monday, 3 January 2000,
  // as in DuckDB, so that weeks start on a Monday.
  BoundVal TimeBucket() {
    Arguments(2, "an interval and a date; an origin or offset is not supported");
    auto v = Temporal(1, Type::TimestampUs());
    const auto& width = ast_.args[0];
    if (width.kind == ExprKind::Null) return Value(LitNull(v.type), v.type);
    const auto interval = ReadInterval(width, fn_);
    const __int128 months = interval.months, micros = interval.days * kDay + interval.micros;
    if (months && micros) Fail(width.pos, "time_bucket cannot mix months with days or time", ErrorCode::NotImplemented);
    if (months < 0 || micros < 0 || months + micros == 0) Fail(width.pos, "time_bucket requires a positive interval");
    if (months > INT32_MAX || micros > INT64_MAX / 3) Fail(width.pos, "time_bucket interval is out of range");

    const Type source = v.type.is_date() ? Type::Date32 : v.type;
    Type type = source;
    const Expr value = v.type.is_date() ? AsDate(std::move(v)) : std::move(v.expr);
    // Midnight starts a bucket if the width divides a day.
    if (type.is_date() && micros && kDay % micros == 0) return Value(value, type);
    if (months) {
      // One of these units is what date_trunc computes, faster.
      if (const char* unit = months == 12 ? "year" : months == 3 ? "quarter" : months == 1 ? "month" : nullptr)
        return Value(value.DateTrunc(unit), type);
      const auto index = value.Year().Subtract(Lit(int64_t{2000})).Multiply(Lit(int64_t{12}))
                             .Add(value.Month().Cast(Type::Int64)).Subtract(Lit(int64_t{1}));
      const auto origin = Lit(kJanuary2000);
      return Value((type.is_date() ? origin : origin.Cast(type)).DateAddInterval("month", Floor(index, static_cast<int64_t>(months))), type);
    }
    // Whole seconds or milliseconds cannot hold the start of a bucket that is no multiple of them.
    if (const auto unit = type.is_date() ? TimeUnit::Micro : type.unit();
        (unit == TimeUnit::Second && micros % 1'000'000) || (unit == TimeUnit::Milli && micros % 1000))
      type = Type::Timestamp(TimeUnit::Micro, type.timezone());
    if (type.is_date() && micros % kDay == 0)
      return Value(detail::ExprAccess::TimeBucket(value, static_cast<int64_t>(micros / kDay)), type);
    // Seconds and milliseconds reach every date. A width that nanoseconds cannot hold is whole microseconds.
    const Type stamp = type.is_date() ? micros % 1000      ? Type::TimestampUs()
                                      : micros % 1'000'000 ? Type::Timestamp(TimeUnit::Milli)
                                                           : Type::Timestamp(TimeUnit::Second)
                       : type.unit() == TimeUnit::Nano && micros > INT64_MAX / 1000
                           ? Type::Timestamp(TimeUnit::Micro, type.timezone())
                           : type;
    const auto ticks = static_cast<int64_t>(micros * detail::TicksPerSecond(stamp.unit()) / 1'000'000);
    auto start = detail::ExprAccess::TimeBucket(source == stamp ? value : value.Cast(stamp), ticks);
    return Value(stamp == type ? std::move(start) : SqlCast(std::move(start), stamp, type, ast_.pos), type);
  }

  static constexpr int64_t kDay = 86'400'000'000;
  static constexpr std::chrono::sys_days kJanuary2000{std::chrono::days{10957}};

  PlannerState& st_;
  const std::string& fn_;
  const ExprAst& ast_;
  const std::vector<ColumnRef>& cols_;
  GroupEnv* group_env_;
  std::vector<WindowBinding>* windows_;
};

}  // namespace

std::optional<BoundVal> BindDateFunction(PlannerState& st, const std::string& fn, const ExprAst& ast,
                                         const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                                         std::vector<WindowBinding>* windows) {
  return DateFunctionBinder(st, fn, ast, cols, group_env, windows).Bind();
}

}  // namespace quixote::sql
