// SPDX-License-Identifier: MIT
// SQL date and time functions that are built from engine expressions.
#include "expression.h"
#include "sql/interval.h"
#include "sql/planner_internal.h"
#include "temporal.h"
#include "time_zone.h"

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
    if (fn_ == "epoch_us" || fn_ == "epoch_ns") return TicksSince1970(fn_ == "epoch_us" ? TimeUnit::Micro : TimeUnit::Nano);
    if (fn_ == "make_timestamp_ms" || fn_ == "make_timestamp_ns") {
      Arguments(1, "a whole number");
      auto count = Integer(0);
      if (fn_ == "make_timestamp_ms") return Value(LitTicks(0, Type::TimestampUs()).DateAddInterval("millisecond", std::move(count)), Type::TimestampUs());
      const auto type = Type::Timestamp(TimeUnit::Nano);
      return Value(LitTicks(0, type).Add(count.Cast(Type::Duration(TimeUnit::Nano))), type);
    }
    if (fn_ == "isoyear") {  // The year that the Thursday of the week is in.
      Arguments(1, "a date");
      return Value(AsDate(Temporal(0, Type::Date32)).DateTrunc("week").DateAddDays(Lit(int64_t{3})).Year(), Type::Int64);
    }
    if (fn_ == "yearweek") {
      Arguments(1, "a date");
      // By way of a text, which has both numbers and needs the date only once. As in DuckDB, the week counts backwards before the
      // year 1, and the year 0 has no sign for it.
      return Value(AsDate(Temporal(0, Type::Date32)).Strftime("%G%V").RegexpReplace("^0000", "-").Cast(Type::Int64), Type::Int64);
    }
    if (fn_ == "millisecond" || fn_ == "microsecond") return PartsOfMinute(fn_ == "millisecond" ? 1000 : 1'000'000);
    if (fn_ == "time_bucket") return TimeBucket();
    if (fn_ == "timezone") return AtTimeZone();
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

  Expr Integer(size_t i) { return Integer(i, Argument(i, Type::Int64)); }
  Expr Integer(size_t i, BoundVal v) {
    const bool text = v.literal_ast && v.literal_ast->kind == ExprKind::String;
    if (!text && !v.type.integer_bits()) Fail(ast_.args[i].pos, fn_ + " requires integers", ErrorCode::Type);
    return CoerceTo(st_, std::move(v), Type::Int64, ast_.args[i].pos).expr;
  }
  Expr Number(size_t i) { return Number(i, Argument(i, Type::Float64)); }
  Expr Number(size_t i, BoundVal v) {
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
      return Value(epoch.DateAddInterval("second", Integer(0, std::move(v))), Type::TimestampUtc());
    // Ties go to even, as in a cast.
    auto micros = SqlCast(Number(0, std::move(v)).Multiply(Lit(1e6)), Type::Float64, Type::Int64, ast_.pos);
    return Value(epoch.DateAddInterval("microsecond", std::move(micros)), Type::TimestampUtc());
  }

  // Milliseconds since 1970 as a timestamp, or of a date, timestamp or time.
  BoundVal EpochMs() {
    Arguments(1, "a number of milliseconds or a timestamp");
    auto v = Argument(0, Type::Int64);
    if (v.type.integer_bits())
      return Value(LitTicks(0, Type::TimestampUs()).DateAddInterval("millisecond", Integer(0, std::move(v))), Type::TimestampUs());
    if (v.type.is_duration()) return InUnit(std::move(v), 1000);
    if (!v.type.is_time()) v = Temporal(0, std::move(v));
    auto epoch = v.type.is_date() ? Lit(std::chrono::sys_days{}) : LitTicks(0, v.type);
    return Value(v.expr.DateDiff("millisecond", std::move(epoch)), Type::Int64);
  }

  // A length of time as a number of units, of which a second has `parts`.
  static BoundVal InUnit(BoundVal length, int64_t parts) {
    const auto second = detail::TicksPerSecond(length.type.unit());
    auto ticks = length.expr.Cast(Type::Int64);
    return Value(second >= parts ? ticks.IntDivide(Lit(second / parts)) : ticks.Multiply(Lit(parts / second)), Type::Int64);
  }

  // Since midnight for a time of the day, and all of an interval.
  BoundVal TicksSince1970(TimeUnit unit) {
    Arguments(1, "a timestamp");
    auto v = Argument(0, Type::TimestampUs());
    // All digits of a quoted time count.
    if (unit == TimeUnit::Nano && v.literal_ast && v.literal_ast->kind == ExprKind::String) v = CoerceTo(st_, std::move(v), Type::Timestamp(unit), ast_.args[0].pos);
    if (v.type.is_duration()) return InUnit(std::move(v), detail::TicksPerSecond(unit));
    if (!v.type.is_time()) v = Temporal(0, std::move(v));
    if (unit == TimeUnit::Micro) {
      auto epoch = v.type.is_date() ? Lit(std::chrono::sys_days{}) : LitTicks(0, v.type);
      return Value(v.expr.DateDiff("microsecond", std::move(epoch)), Type::Int64);
    }
    const auto type = v.type.is_time() ? v.type : Type::Timestamp(unit, v.type.is_date() ? "" : v.type.timezone());
    if (v.type != type) v.expr = SqlCast(std::move(v.expr), v.type, type, ast_.pos);
    return InUnit(Value(v.expr.Subtract(LitTicks(0, type)), Type::Duration(type.unit())), detail::TicksPerSecond(unit));
  }

  // Like second(), but in milliseconds or microseconds, so they count the seconds too, as in DuckDB.
  BoundVal PartsOfMinute(int64_t parts) {
    Arguments(1, "a timestamp, a time or an interval");
    auto v = Argument(0, Type::TimestampUs());
    if (v.type.is_duration()) {
      const auto second = detail::TicksPerSecond(v.type.unit());
      auto ticks = v.expr.Modulo(LitTicks(60 * second, v.type)).Cast(Type::Int64);
      return Value(second >= parts ? ticks.IntDivide(Lit(second / parts)) : ticks.Multiply(Lit(parts / second)), Type::Int64);
    }
    if (!v.type.is_time()) v = Temporal(0, std::move(v));
    if (v.type.is_date()) v = CoerceTo(st_, std::move(v), Type::Timestamp(TimeUnit::Milli), ast_.args[0].pos);
    return Value(detail::ExprAccess::PartsOfMinute(std::move(v.expr), parts), Type::Int64);
  }

  // Also `value AT TIME ZONE zone`.
  BoundVal AtTimeZone() {
    Arguments(2, "a time zone and a timestamp");
    auto v = Argument(1, Type::TimestampUs());
    if (v.literal_ast && v.literal_ast->kind == ExprKind::String)
      Fail(ast_.args[1].pos, "a string does not say whether its time is local; write TIMESTAMP '...' or TIMESTAMPTZ '...' before AT TIME ZONE", ErrorCode::Type);
    if (!IsTemporal(v.type)) Fail(ast_.args[1].pos, "AT TIME ZONE requires a DATE or TIMESTAMP, got " + v.type.ToString(), ErrorCode::Type);
    if (v.type.is_date()) v = CoerceTo(st_, std::move(v), Type::TimestampUs(), ast_.args[1].pos);
    const auto type = Type::Timestamp(v.type.unit(), v.type.timezone().empty() ? "UTC" : "");
    const auto zone = ZoneName(0, "AT TIME ZONE");
    return Value(zone ? detail::ExprAccess::AtTimeZone(std::move(v.expr), *zone) : LitNull(type), type);
  }
  // Null if it is NULL.
  std::optional<std::string> ZoneName(size_t i, const std::string& function) {
    const auto pos = ast_.args[i].pos;
    const auto zone = Argument(i, Type::Utf8);
    if (!zone.type.is_text()) Fail(pos, function + " requires the name of a time zone, such as 'Europe/Paris'", ErrorCode::Type);
    const auto& node = detail::ExprAccess::Get(zone.expr);
    // While the types of parameters are inferred, a name that depends on one is not known.
    if (node.op == detail::Op::TypedNull || zone.has_param) return std::nullopt;
    if (node.op != detail::Op::Literal)
      Fail(pos, function + " requires a constant name; a time zone from a column is not supported", ErrorCode::NotImplemented);
    if (!detail::TimeZone::Exists(node.name)) {
      const auto similar = detail::TimeZone::Similar(node.name);
      Fail(pos, "unknown time zone '" + node.name + "'; " +
           (similar.empty() ? "write a name of the IANA database, such as 'Europe/Paris'" : "did you mean '" + std::string(similar) + "'?"));
    }
    return node.name;
  }

  // Buckets of months start from January 2000 and all others from Monday, 3 January 2000,
  // as in DuckDB, so that weeks start on a Monday.
  BoundVal TimeBucket() {
    if (ast_.args.size() == 3) {
      const auto& third = ast_.args[2];
      if (IsInterval(third)) return TimeBucketWithOffset();
      auto v = BindExpr(st_, third, cols_, group_env_, windows_);
      if (!v.is_untyped_null) return v.type.is_text() ? TimeBucketInZone() : TimeBucketFromOrigin(DateOrTime(), v);
      // A NULL, or a parameter without a value yet. Only a TIMESTAMPTZ can have a zone.
      auto value = DateOrTime();
      if (value.type.id() == TypeId::Timestamp && !value.type.timezone().empty()) return TimeBucketInZone(std::move(value));
      const auto type = value.type;
      return TimeBucketFromOrigin(std::move(value), Typed(2, std::move(v), type));
    }
    Arguments(2, "an interval and a date, and at most an origin, an offset or the name of a time zone");
    auto v = Temporal(1, Type::TimestampUs());
    const auto& width = ast_.args[0];
    if (width.kind == ExprKind::Null) return Value(LitNull(v.type), v.type);
    const auto interval = ReadInterval(width, fn_);
    const __int128 months = interval.months, micros = interval.days * kDay + interval.micros;
    if (months && micros) Fail(width.pos, "time_bucket cannot mix months with days or time", ErrorCode::NotImplemented);
    return Bucket(std::move(v), months, micros);
  }

  // The width is one of months or one of microseconds, and the other is zero.
  BoundVal Bucket(BoundVal v, __int128 months, __int128 micros) {
    const auto steps = [&] {
      try {
        return detail::StepsToBucket(v.type, months, micros);
      } catch (const EngineError& e) {
        Fail(ast_.args[0].pos, e.what(), e.code());
      }
    }();
    Expr start = v.type.is_date() ? AsDate(v) : v.expr;
    if (steps.from != (v.type.is_date() ? Type(Type::Date32) : v.type)) start = start.Cast(steps.from);
    constexpr const char* units[]{"year", "quarter", "month"};
    if (steps.unit) start = start.DateTrunc(units[static_cast<int>(*steps.unit)]);
    else if (steps.width) start = detail::ExprAccess::TimeBucket(std::move(start), steps.width);
    return Value(steps.from == steps.type ? std::move(start) : SqlCast(std::move(start), steps.from, steps.type, ast_.pos), steps.type);
  }

  // With a zone, buckets of days or months begin at midnight there, and the shorter ones count from midnight of
  // 3 January 2000.
  BoundVal TimeBucketInZone(std::optional<BoundVal> value = {}) {
    const auto& width = ast_.args[0];
    auto v = value ? std::move(*value) : Argument(1, Type::Timestamp(TimeUnit::Micro, "UTC"));
    if (v.type.id() != TypeId::Timestamp || v.type.timezone().empty())
      Fail(ast_.args[1].pos, "time_bucket with a time zone requires a TIMESTAMPTZ, got " + v.type.ToString(), ErrorCode::Type);
    const auto zone = ZoneName(2, "time_bucket");
    if (width.kind == ExprKind::Null || !zone) return Value(LitNull(v.type), v.type);
    const auto interval = ReadInterval(width, fn_);
    if ((interval.months != 0) + (interval.days != 0) + (interval.micros != 0) > 1)
      Fail(width.pos, "time_bucket with a time zone cannot mix months, days and time", ErrorCode::NotImplemented);
    if (!interval.months && !interval.days) {
      const auto offset = detail::TimeZone::Find(*zone)->at_local_times().At(detail::DaysFromCivil(int64_t{2000}, 1, 3) * 86'400);
      if (interval.micros <= 0 || offset * 1'000'000 % interval.micros == 0) return Bucket(std::move(v), 0, interval.micros);
      v.expr = v.expr.DateAddInterval("second", Lit(offset));
      auto start = Bucket(std::move(v), 0, interval.micros);
      start.expr = start.expr.DateAddInterval("second", Lit(-offset));
      return start;
    }
    const auto local = Type::Timestamp(v.type.unit());
    auto start = Bucket(Value(detail::ExprAccess::AtTimeZone(v.expr, *zone), local), interval.months, __int128{interval.days} * kDay);
    // Where midnight comes twice, a bucket begins with the first one, so every time is in the bucket of its local date.
    auto instant = detail::ExprAccess::InstantOf(std::move(start.expr), *zone, detail::InstantRule::First);
    // A column of Arrow can name another zone in its type. The bucket keeps it.
    if (v.type.timezone() != "UTC") instant = instant.Cast(v.type);
    return Value(std::move(instant), v.type);
  }

  // The value of time_bucket. A Date64 can hold a time of day, which does not count.
  BoundVal DateOrTime() {
    auto v = Temporal(1, Type::TimestampUs());
    return v.type.is_date() ? Value(AsDate(std::move(v)), Type::Date32) : v;
  }

  // The buckets of `value - offset`, put back by the offset. A date is a timestamp in between if it has to be, and a date again.
  // `nanos` are a part of the offset that only values in nanoseconds can have.
  BoundVal BucketWithOffset(BoundVal v, const IntervalValue& width, IntervalValue offset, int64_t nanos = 0) {
    const __int128 months = width.months, micros = width.days * kDay + width.micros;
    if (months && micros) Fail(ast_.args[0].pos, "time_bucket cannot mix months with days or time", ErrorCode::NotImplemented);
    if (micros > 0 && !offset.months) {  // Whole buckets change nothing, and could lead out of the range.
      const auto shift = Modulo(offset.days * kDay + offset.micros, micros);
      offset = shift % kDay ? IntervalValue{0, 0, shift} : IntervalValue{0, shift / kDay, 0};
    }
    const auto type = v.type;
    const bool of_day = type.is_date() && (offset.micros || micros % kDay);
    if (of_day) v = Value(SqlCast(std::move(v.expr), type, Type::TimestampUs(), ast_.pos), Type::TimestampUs());
    const auto add = [&](BoundVal& value, const char* unit, __int128 count) {
      if (!count) return;
      if (count > INT64_MAX || count < INT64_MIN) Fail(ast_.args[2].pos, "the origin or offset of time_bucket is out of range");
      value.expr = value.expr.DateAddInterval(unit, Lit(static_cast<int64_t>(count)));
    };
    const auto move = [&](BoundVal& value, int sign) {
      add(value, "month", sign * offset.months);
      add(value, "day", sign * offset.days);
      // The largest unit, so that a timestamp in seconds stays one.
      const auto part = offset.micros % 1'000'000 == 0 ? 1'000'000 : offset.micros % 1000 == 0 ? 1000 : 1;
      add(value, part == 1'000'000 ? "second" : part == 1000 ? "millisecond" : "microsecond", sign * offset.micros / part);
      if (!value.type.is_date() && offset.micros) value.type = TypeAfter(value.type, part);
    };
    const auto move_nanos = [&](BoundVal& value, int sign) {
      if (nanos) value.expr = value.expr.Cast(Type::Int64).Add(Lit(sign * nanos)).Cast(value.type);
    };
    move(v, -1);
    move_nanos(v, -1);
    auto start = Bucket(std::move(v), months, micros);
    move_nanos(start, 1);
    move(start, 1);
    return of_day ? Value(SqlCast(std::move(start.expr), start.type, type, ast_.pos), type) : start;
  }
  // The type of a timestamp after whole seconds, milliseconds or microseconds have been added.
  static Type TypeAfter(const Type& type, int64_t part) {
    if (part == 1000 && type.unit() == TimeUnit::Second) return Type::Timestamp(TimeUnit::Milli, type.timezone());
    if (part == 1 && (type.unit() == TimeUnit::Second || type.unit() == TimeUnit::Milli)) return Type::Timestamp(TimeUnit::Micro, type.timezone());
    return type;
  }

  BoundVal TimeBucketWithOffset() {
    auto v = DateOrTime();
    if (ast_.args[0].kind == ExprKind::Null) return Value(LitNull(v.type), v.type);
    return BucketWithOffset(std::move(v), ReadInterval(ast_.args[0], fn_), ReadInterval(ast_.args[2], fn_));
  }

  // One bucket begins at the origin, or for months with its month.
  BoundVal TimeBucketFromOrigin(BoundVal v, const BoundVal& origin) {
    const auto pos = ast_.args[2].pos;
    if (!IsTemporal(origin.type)) Fail(pos, "time_bucket takes an origin, an offset or the name of a time zone, not " + origin.type.ToString(), ErrorCode::Type);
    // A date with a timestamp as the origin gives timestamps, as in DuckDB.
    if (v.type.is_date() && !origin.type.is_date()) v = CoerceTo(st_, std::move(v), Type::TimestampUs(), ast_.args[1].pos);
    if (origin.has_param && st_.inferred_params && st_.params.empty()) return Value(LitNull(v.type), v.type);
    if (!IsStandaloneExpr(ast_.args[2], true)) Fail(pos, "time_bucket requires a constant origin", ErrorCode::NotImplemented);
    // In its own unit, so that nothing is cut off, and from there in 128 bits.
    const bool day = origin.type.is_date();
    const auto constant = FoldConstant(st_.session, day ? AsDate(origin) : origin.expr, day ? Type(Type::Date32) : origin.type);
    if (!constant || ast_.args[0].kind == ExprKind::Null) return Value(LitNull(v.type), v.type);
    constexpr __int128 kNanos = 1'000'000'000, kDayNanos = 86'400 * kNanos;
    const auto at = detail::ExprAccess::Get(*constant).value * (day ? kDayNanos : kNanos / detail::TicksPerSecond(origin.type.unit()));
    const auto width = ReadInterval(ast_.args[0], fn_);
    const __int128 length = (width.days * kDay + width.micros) * 1000;
    IntervalValue offset;
    int64_t nanos = 0;
    if (width.months > 0) {
      const auto date = detail::GregorianDate(static_cast<int64_t>((at - Modulo(at, kDayNanos)) / kDayNanos));
      offset.months = Modulo(__int128{date.year} * 12 + date.month - 1 - 24000, width.months);
      v.expr = v.expr.DateTrunc("month");  // So that no day is cut off where a month is shorter.
    } else if (length > 0) {
      const auto shift = Modulo(at - detail::DaysFromCivil(int64_t{2000}, 1, 3) * kDayNanos, length);
      offset.micros = shift / 1000;
      nanos = static_cast<int64_t>(shift % 1000);
      if (nanos && (v.type.is_date() || v.type.unit() != TimeUnit::Nano))
        Fail(pos, "time_bucket with an origin in nanoseconds requires a timestamp in nanoseconds, got " + v.type.ToString(), ErrorCode::NotImplemented);
    }
    return BucketWithOffset(std::move(v), width, offset, nanos);
  }

  static __int128 Modulo(__int128 value, __int128 by) { return (value % by + by) % by; }
  static constexpr int64_t kDay = 86'400'000'000;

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
