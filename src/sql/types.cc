// SPDX-License-Identifier: MIT
#include "sql/types.h"
#include "cast_text.h"
#include "temporal.h"
#include "sql/catalog.h"
#include "expression.h"
#include "kernels.h"
#include "kernels_ext.h"
#include "nested.h"
#include "runtime.h"
#include "quixote/error.h"
#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <new>
#include <unordered_set>
#include "c_locale.h"

namespace quixote::sql {

namespace {
uint64_t Packed(Position pos) { return uint64_t{pos.line} << 32 | pos.column; }

std::string ErrorAt(uint64_t at, const std::string& where, const std::string& message) {
  return "SQL error at line " + std::to_string(at >> 32) + ", column " + std::to_string(static_cast<uint32_t>(at)) + where + ": " + message;
}

class StatementText final : public detail::SourceText {
  std::string Describe(uint64_t at, const std::string& message) const override { return ErrorAt(at, "", message); }
};
}  // namespace

std::string ViewText::Describe(uint64_t at, const std::string& message) const {
  return ErrorAt(at, " of view '" + name_ + "'", message);
}

detail::Place PlaceOf(Position pos) {
  static const StatementText statement;
  if (pos.line == 1 && pos.column == 1) return {};
  // Nobody has to count who holds the text of the statement: it says nothing of its own.
  if (!pos.view) return {std::shared_ptr<const detail::SourceText>(std::shared_ptr<void>(), &statement), Packed(pos)};
  return {pos.view->shared_from_this(), Packed(pos)};
}

bool NamesPlace(const EngineError& error) { return std::string_view(error.what()).starts_with("SQL error at line "); }

[[noreturn]] void Fail(Position pos, std::string message, ErrorCode code) {
  throw EngineError(code, pos.view ? pos.view->Describe(Packed(pos), message) : ErrorAt(Packed(pos), "", message));
}

int64_t ParseSqlInt64(std::string_view text, Position pos) {
  int64_t value = 0;
  auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
  if (ec != std::errc{} || end != text.data() + text.size())
    Fail(pos, "invalid integer literal: " + std::string(text));
  return value;
}

double ParseSqlDouble(const std::string& text, Position pos) {
  const auto& c_locale = detail::CNumericLocale::Get();
  char* end = nullptr;
  errno = 0;
  const double value = c_locale.ToDouble(text.c_str(), &end);
  const bool range_error = errno == ERANGE;
  if (end == text.c_str() || end != text.c_str() + text.size() || !std::isfinite(value) ||
      (range_error && (value == 0.0 || std::abs(value) == std::numeric_limits<double>::max()))) {
    Fail(pos, "invalid floating-point literal: " + text);
  }
  return value;
}

std::chrono::sys_days ParseIsoDate(std::string_view text, Position pos) {
  int64_t days = 0;
  if (!detail::ParseTemporal(text, Type::Date32, days))
    Fail(pos, "expected ISO date YYYY-MM-DD, got: " + std::string(text));
  return std::chrono::sys_days{std::chrono::days{days}};
}

namespace {
// Seconds and nanoseconds since midnight of 'HH:MM[:SS[.fffffffff]]'.
void ParseClock(std::string_view clock, std::string_view text, Position pos, int64_t& seconds, int64_t& nanos,
                int& digits) {
  const auto read_digits = [&](size_t& i, size_t min_d, size_t max_d, int64_t& val) -> bool {
    size_t n = 0;
    int64_t acc = 0;
    while (i + n < clock.size() && clock[i + n] >= '0' && clock[i + n] <= '9') {
      if (n == max_d) return false;
      acc = acc * 10 + (clock[i + n] - '0');
      ++n;
    }
    if (n < min_d) return false;
    i += n;
    val = acc;
    return true;
  };
  size_t i = 0;
  int64_t hour = 0, minute = 0, second = 0;
  if (!read_digits(i, 1, 2, hour) || i >= clock.size() || clock[i] != ':')
    Fail(pos, "invalid time component: " + std::string(text));
  ++i;
  if (!read_digits(i, 2, 2, minute))
    Fail(pos, "invalid time component: " + std::string(text));
  nanos = 0;
  digits = 0;
  if (i < clock.size()) {
    if (clock[i] != ':') Fail(pos, "invalid time component: " + std::string(text));
    ++i;
    if (!read_digits(i, 2, 2, second))
      Fail(pos, "invalid time component: " + std::string(text));
    if (i < clock.size()) {
      if (clock[i] != '.') Fail(pos, "invalid fractional seconds: " + std::string(text));
      const auto frac = clock.substr(i + 1);
      if (frac.empty() || frac.size() > 9) Fail(pos, "fractional seconds allow 1 to 9 digits: " + std::string(text));
      for (char c : frac) {
        if (c < '0' || c > '9') Fail(pos, "invalid fractional seconds: " + std::string(text));
        nanos = nanos * 10 + (c - '0');
      }
      digits = static_cast<int>(frac.size());
      for (int k = digits; k < 9; ++k) nanos *= 10;
    }
  }
  if (hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 59)
    Fail(pos, "time component out of range: " + std::string(text));
  seconds = hour * 3600 + minute * 60 + second;
}

int64_t ScaleTicks(int64_t seconds, int64_t nanos, TimeUnit unit, std::string_view what, std::string_view text,
                   Position pos) {
  // In 128 bits: floored seconds near the int64 limit come back in range once the fraction is added.
  const int64_t per_second = detail::TicksPerSecond(unit);
  const __int128 ticks = static_cast<__int128>(seconds) * per_second + nanos / (1000000000 / per_second);
  if (ticks < std::numeric_limits<int64_t>::min() || ticks > std::numeric_limits<int64_t>::max())
    Fail(pos, std::string(what) + " is out of range for " + Type::Timestamp(unit).ToString() + ": " + std::string(text));
  return static_cast<int64_t>(ticks);
}
}  // namespace

ParsedTimestamp ParseIsoTimestampParts(std::string_view text, Position pos) {
  while (!text.empty() && text.front() == ' ') text.remove_prefix(1);
  while (!text.empty() && text.back() == ' ') text.remove_suffix(1);
  // Split date prefix (which may end with " (BC)") from optional separator + clock.
  size_t sep = std::string_view::npos;
  const size_t bc_pos = text.find(" (BC)");
  const size_t search_from = bc_pos != std::string_view::npos ? bc_pos + 5 : 0;
  if (search_from < text.size()) {
    sep = text.find_first_of(" Tt", search_from);
  }
  const auto date_part = sep == std::string_view::npos ? text : text.substr(0, sep);
  if (date_part.size() < 8) Fail(pos, "invalid timestamp literal: " + std::string(text));
  ParsedTimestamp out;
  const int64_t days = ParseIsoDate(date_part, pos).time_since_epoch().count();
  int64_t clock_seconds = 0, offset_seconds = 0;
  if (sep != std::string_view::npos) {
    auto rest = text.substr(sep + 1);
    if (!rest.empty() && (rest.back() == 'Z' || rest.back() == 'z')) {
      out.zoned = true;
      rest.remove_suffix(1);
    } else if (const auto sign = rest.find_first_of("+-"); sign != std::string_view::npos) {
      if (sign < 4) Fail(pos, "invalid timestamp UTC offset: " + std::string(text));
      // A UTC offset: +HH, +HHMM or +HH:MM. The value is converted to UTC.
      auto offset = rest.substr(sign + 1);
      if (!(offset.size() == 2 || offset.size() == 4 || (offset.size() == 5 && offset[2] == ':')))
        Fail(pos, "invalid timestamp UTC offset: " + std::string(text));
      for (size_t i = 0; i < offset.size(); ++i)
        if (!(i == 2 && offset.size() == 5) && (offset[i] < '0' || offset[i] > '9'))
          Fail(pos, "invalid timestamp UTC offset: " + std::string(text));
      const int64_t hours = ParseSqlInt64(offset.substr(0, 2), pos);
      const int64_t minutes = offset.size() == 2 ? 0 : ParseSqlInt64(offset.substr(offset.size() - 2), pos);
      if (hours > 23 || minutes > 59) Fail(pos, "timestamp UTC offset out of range: " + std::string(text));
      out.zoned = true;
      offset_seconds = (rest[sign] == '+' ? 1 : -1) * (hours * 3600 + minutes * 60);
      rest = rest.substr(0, sign);
    }
    ParseClock(rest, text, pos, clock_seconds, out.nanos, out.digits);
  }
  out.seconds = days * 86400 + clock_seconds - offset_seconds;
  out.offset_seconds = offset_seconds;
  return out;
}

TimestampValue ParseIsoTimestamp(std::string_view text, Position pos) {
  const auto parts = ParseIsoTimestampParts(text, pos);
  if (parts.digits > 6) Fail(pos, "timestamp supports up to microsecond precision here: " + std::string(text));
  return TimestampValue{ScaleTicks(parts.seconds, parts.nanos, TimeUnit::Micro, "timestamp", text, pos), parts.zoned};
}

int64_t ParseTimestampTicks(std::string_view text, TimeUnit unit, Position pos, bool apply_offset) {
  const auto parts = ParseIsoTimestampParts(text, pos);
  const int64_t seconds = apply_offset ? parts.seconds : parts.seconds + parts.offset_seconds;
  return ScaleTicks(seconds, parts.nanos, unit, "timestamp", text, pos);
}

int64_t ParseTimeTicks(std::string_view text, TimeUnit unit, Position pos) {
  while (!text.empty() && text.front() == ' ') text.remove_prefix(1);
  while (!text.empty() && text.back() == ' ') text.remove_suffix(1);
  int64_t seconds, nanos;
  int digits;
  ParseClock(text, text, pos, seconds, nanos, digits);
  return ScaleTicks(seconds, nanos, unit, "time", text, pos);
}

namespace {
int64_t CheckedAdd(int64_t a, int64_t b, Position pos) {
  int64_t out = 0;
  if (__builtin_add_overflow(a, b, &out)) Fail(pos, "interval arithmetic overflow");
  return out;
}
int64_t CheckedMul(int64_t a, int64_t b, Position pos) {
  int64_t out = 0;
  if (__builtin_mul_overflow(a, b, &out)) Fail(pos, "interval arithmetic overflow");
  return out;
}
}  // namespace

std::chrono::sys_days AddIntervalToDate(std::chrono::sys_days d, int64_t value, std::string_view unit, Position pos) {
  using namespace std::chrono;
  const auto u = detail::FoldAscii(unit);
  auto check_date32 = [&](int64_t total_days) {
    if (total_days < std::numeric_limits<int32_t>::min() || total_days > std::numeric_limits<int32_t>::max())
      Fail(pos, "date interval result is outside the Date32 range");
    return sys_days{days{static_cast<int32_t>(total_days)}};
  };
  if (u == "day" || u == "days") return check_date32(CheckedAdd(d.time_since_epoch().count(), value, pos));
  if (u == "week" || u == "weeks") return check_date32(CheckedAdd(d.time_since_epoch().count(), CheckedMul(value, 7, pos), pos));
  if (u == "month" || u == "months" || u == "quarter" || u == "quarters" || u == "year" || u == "years") {
    constexpr int64_t kMinYearDays = sys_days{year::min() / January / 1}.time_since_epoch().count();
    constexpr int64_t kMaxYearDays = sys_days{year::max() / December / 31}.time_since_epoch().count();
    const int64_t cur_days = d.time_since_epoch().count();
    if (cur_days < kMinYearDays || cur_days > kMaxYearDays)
      Fail(pos, "date interval result year is out of range");
    const year_month_day ymd{d};
    const int64_t base_months = static_cast<int64_t>(int{ymd.year()}) * 12 +
                                static_cast<int64_t>(unsigned{ymd.month()}) - 1;
    const int64_t delta_months = (u[0] == 'y') ? CheckedMul(value, 12, pos) :
                                 (u[0] == 'q') ? CheckedMul(value, 3, pos) : value;
    const int64_t total_months = CheckedAdd(base_months, delta_months, pos);
    int64_t ny = total_months / 12;
    int64_t nm = total_months % 12;
    if (nm < 0) { nm += 12; --ny; }
    if (ny < int{year::min()} || ny > int{year::max()})
      Fail(pos, "date interval result year is out of range");
    const year_month_day_last last_day{year{static_cast<int>(ny)} / month{static_cast<unsigned>(nm + 1)} / last};
    const unsigned clamped = std::min(unsigned{ymd.day()}, unsigned{last_day.day()});
    const auto shifted = sys_days{year{static_cast<int>(ny)} / month{static_cast<unsigned>(nm + 1)} / day{clamped}};
    return check_date32(shifted.time_since_epoch().count());
  }
  Fail(pos, "unsupported date interval unit: " + std::string(unit));
}

TimestampValue AddIntervalToTimestamp(TimestampValue ts, int64_t value, std::string_view unit, Position pos) {
  const auto u = detail::FoldAscii(unit);
  constexpr int64_t kSec = 1000000LL;
  if (u == "microsecond" || u == "microseconds") return {CheckedAdd(ts.micros, value, pos), ts.utc};
  if (u == "millisecond" || u == "milliseconds") return {CheckedAdd(ts.micros, CheckedMul(value, 1000LL, pos), pos), ts.utc};
  if (u == "second" || u == "seconds") return {CheckedAdd(ts.micros, CheckedMul(value, kSec, pos), pos), ts.utc};
  if (u == "minute" || u == "minutes") return {CheckedAdd(ts.micros, CheckedMul(value, 60LL * kSec, pos), pos), ts.utc};
  if (u == "hour" || u == "hours") return {CheckedAdd(ts.micros, CheckedMul(value, 3600LL * kSec, pos), pos), ts.utc};
  if (u == "day" || u == "days") return {CheckedAdd(ts.micros, CheckedMul(value, 86400LL * kSec, pos), pos), ts.utc};
  if (u == "week" || u == "weeks") return {CheckedAdd(ts.micros, CheckedMul(value, 7LL * 86400LL * kSec, pos), pos), ts.utc};
  if (u == "month" || u == "months" || u == "quarter" || u == "quarters" || u == "year" || u == "years") {
    constexpr int64_t kDayUs = 86400LL * kSec;
    int64_t days = ts.micros / kDayUs;
    int64_t rem = ts.micros % kDayUs;
    if (rem < 0) { rem += kDayUs; --days; }
    if (days < std::numeric_limits<int32_t>::min() || days > std::numeric_limits<int32_t>::max())
      Fail(pos, "date interval result year is out of range");
    const auto shifted = AddIntervalToDate(std::chrono::sys_days{std::chrono::days{static_cast<int32_t>(days)}},
                                           value, unit, pos);
    const int64_t shifted_us = CheckedMul(shifted.time_since_epoch().count(), kDayUs, pos);
    return {CheckedAdd(shifted_us, rem, pos), ts.utc};
  }
  Fail(pos, "unsupported timestamp interval unit: " + std::string(unit));
}

Type ParseSqlType(const ExprAst& cast_node) {
  const auto name = detail::FoldAscii(cast_node.text);
  auto int_arg = [&](size_t idx) -> int64_t {
    const auto& a = cast_node.args[idx];
    if (a.kind == ExprKind::Unary && a.text == "-" && a.args.size() == 1 && a.args[0].kind == ExprKind::Number)
      return ParseSqlInt64("-" + a.args[0].text, a.pos);
    if (a.kind != ExprKind::Number || a.flag) Fail(a.pos, "expected integer type parameter");
    return ParseSqlInt64(a.text, a.pos);
  };
  if (name == "decimal" || name == "numeric" || name == "dec") {
    if (cast_node.args.size() > 3) Fail(cast_node.pos, "DECIMAL accepts at most precision and scale");
    const int64_t p = cast_node.args.size() > 1 ? int_arg(1) : 18;
    const int64_t s = cast_node.args.size() > 2 ? int_arg(2) : (cast_node.args.size() == 1 ? 3 : 0);
    if (p < 1 || p > 38 || s < 0 || s > p) Fail(cast_node.pos, "invalid DECIMAL precision or scale");
    return Type::Decimal128(static_cast<int>(p), static_cast<int>(s));
  }
  if (name == "varchar" || name == "char" || name == "character" || name == "character varying" ||
      name == "text" || name == "string" || name == "utf8") {
    return Type::Utf8;
  }
  // Byte strings; a VARBINARY(n) length is accepted and not enforced, as for VARCHAR(n).
  if (name == "blob" || name == "bytea" || name == "varbinary" || name == "binary") {
    if (cast_node.args.size() > 2) Fail(cast_node.pos, "a binary type takes at most one length");
    if (cast_node.args.size() == 2) (void)int_arg(1);
    return Type::Binary();
  }
  if (cast_node.resolved_type) return *cast_node.resolved_type;
  // TIMESTAMP(p) and TIME(p): fractional-second digits choose the unit.
  const auto unit_arg = [&]() {
    if (cast_node.args.size() == 1) return TimeUnit::Micro;
    if (cast_node.args.size() != 2) Fail(cast_node.pos, "unexpected type parameters for " + cast_node.text);
    const int64_t digits = int_arg(1);
    if (digits < 0 || digits > 9) Fail(cast_node.pos, "fractional-second precision must be 0 to 9");
    return digits == 0 ? TimeUnit::Second : digits <= 3 ? TimeUnit::Milli : digits <= 6 ? TimeUnit::Micro : TimeUnit::Nano;
  };
  if (name == "timestamp" || name == "datetime") return Type::Timestamp(unit_arg());
  if (name == "timestamptz" || name == "timestamp with time zone") return Type::Timestamp(unit_arg(), "UTC");
  if (name == "time") return Type::Time(unit_arg());
  if (cast_node.args.size() != 1) Fail(cast_node.pos, "unexpected type parameters for " + cast_node.text);
  if (name == "int8") {
    // One byte in some systems, and eight in DuckDB and PostgreSQL.
    Fail(cast_node.pos, "INT8 can mean one byte or eight; use TINYINT for one byte or BIGINT for eight");
  }
  if (name == "tinyint" || name == "int1") return Type::Int8;
  if (name == "smallint" || name == "int2" || name == "int16") return Type::Int16;
  if (name == "int" || name == "integer" || name == "int4" || name == "int32") return Type::Int32;
  if (name == "bigint" || name == "int8_64" || name == "int64") return Type::Int64;
  if (name == "utinyint" || name == "uint8") return Type::UInt8;
  if (name == "usmallint" || name == "uint16") return Type::UInt16;
  if (name == "uinteger" || name == "uint" || name == "uint32") return Type::UInt32;
  if (name == "ubigint" || name == "uint64") return Type::UInt64;
  if (name == "real" || name == "float" || name == "float4" || name == "float32") return Type::Float32;
  if (name == "double" || name == "double precision" || name == "float8" || name == "float64") return Type::Float64;
  if (name == "bool" || name == "boolean") return Type::Boolean;
  if (name == "date" || name == "date32") return Type::Date32;
  if (name == "timestamp_s") return Type::Timestamp(TimeUnit::Second);
  if (name == "timestamp_ms") return Type::Timestamp(TimeUnit::Milli);
  if (name == "timestamp_us") return Type::Timestamp(TimeUnit::Micro);
  if (name == "timestamp_ns") return Type::Timestamp(TimeUnit::Nano);
  if (name == "time_ns") return Type::Time(TimeUnit::Nano);
  if (name == "date64") return Type::Date64();
  if (name == "large_varchar" || name == "large_utf8") return Type::LargeUtf8();

  if (name == "large_binary") return Type::LargeBinary();
  Fail(cast_node.pos, "unsupported SQL type: " + cast_node.text);
}

bool IsNumeric(Type t) {
  return t.integer_bits() || t.is_floating() || t.id() == TypeId::Decimal128;
}

namespace {
int IntegerDecimalDigits(Type t) {
  switch (t.id()) {
    case TypeId::Int8: case TypeId::UInt8: return 3;
    case TypeId::Int16: case TypeId::UInt16: return 5;
    case TypeId::Int32: case TypeId::UInt32: return 10;
    case TypeId::Int64: return 19;
    case TypeId::UInt64: return 20;
    default: return 0;
  }
}
}  // namespace

std::optional<Type> IntegerAsDecimal(Type t) {
  const int digits = IntegerDecimalDigits(t);
  if (digits == 0) return std::nullopt;
  return Type::Decimal128(digits, 0);
}

void RequireDistinctFields(const Type& type, Position pos) {
  std::unordered_set<std::string> names;
  for (const auto& field : type.fields())
    if (!names.insert(detail::FoldAscii(field.name)).second)
      Fail(pos, "two fields of the struct have the name '" + field.name + "', so it cannot be combined with another", ErrorCode::Type);
}

bool DecimalCommonFits(Type a, Type b) {
  if (a.id() != TypeId::Decimal128 && b.id() != TypeId::Decimal128) return true;
  const int ap = a.id() == TypeId::Decimal128 ? a.precision() : IntegerDecimalDigits(a);
  const int as = a.id() == TypeId::Decimal128 ? a.scale() : 0;
  const int bp = b.id() == TypeId::Decimal128 ? b.precision() : IntegerDecimalDigits(b);
  const int bs = b.id() == TypeId::Decimal128 ? b.scale() : 0;
  if (ap == 0 || bp == 0) return true;  // not decimal/integer: CommonSqlType decides
  return std::max(ap - as, bp - bs) + std::max(as, bs) <= 38;
}

Type CommonSqlType(Type a, Type b, Position pos) {
  if (a == b) return a;
  if (a.is_text() && b.is_text()) return (a.offset_width() == 8 || b.offset_width() == 8) ? Type::LargeUtf8() : Type::Utf8;
  if (a.is_binary() && b.is_binary()) return (a.offset_width() == 8 || b.offset_width() == 8) ? Type::LargeBinary() : Type::Binary();
  if (a.is_date() && b.is_date()) return Type::Date64();
  if ((a.is_date() && b.id() == TypeId::Timestamp) || (b.is_date() && a.id() == TypeId::Timestamp)) {
    const Type& d = a.is_date() ? a : b;
    const Type& ts = a.is_date() ? b : a;
    const auto unit = (d == Type::Date64() && detail::TicksPerSecond(ts.unit()) < 1000) ? TimeUnit::Milli : ts.unit();
    return Type::Timestamp(unit, ts.timezone());
  }
  if (a.id() == TypeId::Timestamp && b.id() == TypeId::Timestamp) {
    // The finer unit; a zone wins over naive, and two different zones meet in UTC.
    const auto unit = detail::TicksPerSecond(a.unit()) >= detail::TicksPerSecond(b.unit()) ? a.unit() : b.unit();
    const auto zone = a.timezone() == b.timezone() ? a.timezone()
                      : a.timezone().empty()       ? b.timezone()
                      : b.timezone().empty()       ? a.timezone()
                                                   : std::string_view("UTC");
    return Type::Timestamp(unit, zone);
  }
  if (a.is_list() && b.is_list()) {
    const auto item = CommonSqlType(a.value_field().type, b.value_field().type, pos);
    return a.offset_width() == 8 || b.offset_width() == 8 ? Type::LargeList(item) : Type::List(item);
  }
  if (a.id() == TypeId::kMap && b.id() == TypeId::kMap)
    return Type::Map(CommonSqlType(a.key_field().type, b.key_field().type, pos),
                     CommonSqlType(a.item_field().type, b.item_field().type, pos));
  if (a.id() == TypeId::kStruct && b.id() == TypeId::kStruct) {
    // All fields of both, by name. A value has NULL where it has no such field.
    std::vector<Field> fields;
    for (const auto& type : {a, b}) {
      RequireDistinctFields(type, pos);
      for (const auto& f : type.fields()) {
        const auto same = std::ranges::find(fields, detail::FoldAscii(f.name), [](const Field& g) { return detail::FoldAscii(g.name); });
        if (same == fields.end()) fields.push_back({f.name, f.type});
        else same->type = CommonSqlType(same->type, f.type, pos);
      }
    }
    return Type::Struct(std::move(fields));
  }
  if (a.is_time() && b.is_time())
    return Type::Time(detail::TicksPerSecond(a.unit()) >= detail::TicksPerSecond(b.unit()) ? a.unit() : b.unit());
  if (!IsNumeric(a) || !IsNumeric(b))
    Fail(pos, "incompatible SQL types: " + a.ToString() + " and " + b.ToString(), ErrorCode::Type);
  if (a.is_floating() || b.is_floating()) {
    if (a == Type::Float32 && b == Type::Float32) return Type::Float32;
    return Type::Float64;
  }
  if (a.id() == TypeId::Decimal128 || b.id() == TypeId::Decimal128) {
    const int ap = a.id() == TypeId::Decimal128 ? a.precision() : IntegerDecimalDigits(a);
    const int as = a.id() == TypeId::Decimal128 ? a.scale() : 0;
    const int bp = b.id() == TypeId::Decimal128 ? b.precision() : IntegerDecimalDigits(b);
    const int bs = b.id() == TypeId::Decimal128 ? b.scale() : 0;
    const int scale = std::max(as, bs);
    const int digits = std::max(ap - as, bp - bs) + scale;
    if (digits > 38) {
      Fail(pos, "no exact common type for " + a.ToString() + " and " + b.ToString() +
                    "; it would need more than 38 decimal digits", ErrorCode::Type);
    }
    return Type::Decimal128(digits, scale);
  }
  // Both integers
  if (a.is_unsigned_integer() == b.is_unsigned_integer())
    return a.integer_bits() >= b.integer_bits() ? a : b;
  if (a.is_unsigned_integer()) std::swap(a, b);
  // a is signed, b is unsigned
  for (Type t : {Type::Int8, Type::Int16, Type::Int32, Type::Int64}) {
    if (t.integer_bits() >= a.integer_bits() && t.integer_bits() > b.integer_bits()) return t;
  }
  return Type::Decimal128(20, 0);
}

Expr SqlCast(Expr expr, Type source_type, Type target_type, Position pos, const ExprAst* literal_ast, bool try_cast) {
  if (source_type == target_type) return expr;
  if (detail::ExprAccess::Get(expr).op == detail::Op::TypedNull) return LitNull(target_type);
  // A constant string that is not a SQL literal (e.g. a bound parameter or a
  // same-type VARCHAR cast) becomes a decimal or a Boolean here, as a quoted literal
  // does, so that one that cannot be converted fails when the query is planned.
  ExprAst constant;
  const auto& node = detail::ExprAccess::Get(expr);
  if (!(literal_ast && literal_ast->kind == ExprKind::String) && node.op == detail::Op::Literal && source_type.is_text() &&
      (target_type.id() == TypeId::Decimal128 || target_type == Type::Boolean)) {
    constant.kind = ExprKind::String;
    constant.pos = pos;
    constant.text = node.name;
    literal_ast = &constant;
  }
  if (literal_ast && literal_ast->kind == ExprKind::String) {
    try {
      if (target_type == Type::Date32) return Lit(ParseIsoDate(literal_ast->text, literal_ast->pos));
      if (target_type == Type::Date64()) {
        const auto days = ParseIsoDate(literal_ast->text, literal_ast->pos).time_since_epoch().count();
        return Lit(std::chrono::sys_days{std::chrono::days{days}}).Cast(Type::Date64());
      }
      if (target_type.id() == TypeId::Timestamp)
        return LitTicks(ParseTimestampTicks(literal_ast->text, target_type.unit(), literal_ast->pos,
                                            !target_type.timezone().empty()),
                        target_type);
      if (target_type.is_time()) {
        int64_t ticks = 0;
        if (detail::ParseTemporal(literal_ast->text, target_type, ticks)) return LitTicks(ticks, target_type);
        return LitTicks(ParseTimeTicks(literal_ast->text, target_type.unit(), literal_ast->pos), target_type);
      }
      if (target_type.id() == TypeId::Decimal128) {
        // As in DuckDB, a quoted number rounds half away from zero to the target scale.
        detail::ExprNode number{detail::Op::Literal, {}, 0, target_type};
        if (!detail::ParseSqlDecimal(literal_ast->text, target_type, true, number.decimal))
          Fail(literal_ast->pos, "'" + literal_ast->text + "' cannot be converted to " + target_type.ToString());
        return detail::ExprAccess::Make(std::move(number));
      }
      if (target_type.is_binary()) {
        const auto size = detail::ParsedBlobSize(literal_ast->text);
        if (!size) Fail(literal_ast->pos, std::string(detail::kInvalidBlobText));
        std::string bytes(*size, '\0');
        detail::ParseBlob(literal_ast->text, bytes.data());
        return target_type == Type::Binary() ? LitBinary(bytes) : LitBinary(bytes).Cast(target_type);
      }
      if (target_type == Type::Boolean) {
        bool value = false;
        if (detail::ParseSqlBoolean(literal_ast->text, value)) return Lit(value);
        Fail(literal_ast->pos, "'" + literal_ast->text + "' cannot be converted to bool");
      }
    } catch (const EngineError&) {
      if (try_cast) return LitNull(target_type);
      throw;
    }
  }
  if (literal_ast && literal_ast->kind == ExprKind::Number && target_type.id() == TypeId::Decimal128 && !literal_ast->flag) {
    try {
      return detail::ExprAccess::SqlCast(LitDecimal(literal_ast->text), target_type, try_cast);
    } catch (const EngineError&) {
      if (try_cast) return LitNull(target_type);
      throw;
    }
  }
  return detail::ExprAccess::SqlCast(std::move(expr), target_type, try_cast);
}

namespace {
constexpr size_t kMaxFoldedStringBytes = 64 * 1024;
constexpr uint64_t kMaxFoldBudgetBytes = 16ULL << 20;

std::optional<Expr> EvaluateConstant(const Session& session, Expr expr, Type target_type,
                                     bool return_null_expr, std::optional<size_t> max_string_bytes, bool nested = false) {
  if (target_type.is_nested() != nested) return std::nullopt;
  const auto& node = detail::ExprAccess::Get(expr);
  if (node.op == detail::Op::TypedNull) {
    return return_null_expr ? std::optional<Expr>(LitNull(target_type)) : std::nullopt;
  }
  if (node.op == detail::Op::Literal && node.type == target_type) return expr;
  auto plan = detail::BindSelect(detail::BindInput({}), {expr.Cast(target_type, Rounding::Truncate)});
  const auto session_limit = detail::RuntimeAccess::MemoryLimit(detail::RuntimeAccess::Bind(session), {});
  // Planning takes this memory outside of the runtime's limit, so there is a small one for each constant.
  const auto limit = std::min<uint64_t>(session_limit, kMaxFoldBudgetBytes);
  auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), limit);
  detail::BudgetResource resource(budget);
  detail::KernelScratch scratch(&resource);
  const auto batch = [&] {
    try {
      return detail::Project(budget, &resource, scratch, plan, {}, 0, 1, {});
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit || session_limit <= limit) throw;
      throw EngineError(ErrorCode::ResourceLimit, "a constant takes more than " + std::to_string(limit >> 20) +
                        " MiB to compute while the statement is planned");
    }
  }();
  const auto col = detail::Columns(batch).front();
  const auto vec = detail::ColumnVector(target_type, col);
  if (vec.validity && !(vec.validity[0] & 1)) {
    return return_null_expr ? std::optional<Expr>(LitNull(target_type)) : std::nullopt;
  }
  detail::ExprNode lit{detail::Op::Literal, {}, 0, target_type};
  if (nested) {
    std::pmr::string bytes(&resource);
    detail::AppendCell(bytes, target_type, detail::CellAt(target_type, vec, 0));
    lit.name = bytes;
  } else if (target_type.has_byte_offsets()) {
    const auto str = *detail::ReadString(vec, 0);
    if (max_string_bytes && str.size() > *max_string_bytes) return std::nullopt;
    lit.name = std::string(str);
  } else if (target_type.id() == TypeId::Decimal128) {
    lit.decimal = detail::ReadLane(vec, 0);
  } else {
    lit.value = static_cast<int64_t>(detail::ReadLane(vec, 0));
  }
  return detail::ExprAccess::Make(std::move(lit));
}
}  // namespace

std::optional<Expr> FoldConstant(const Session& session, Expr expr, Type target_type) {
  return EvaluateConstant(session, std::move(expr), std::move(target_type), false, std::nullopt);
}

std::optional<Expr> TryFoldConstant(const Session& session, Expr expr, Type target_type) {
  try {
    return EvaluateConstant(session, std::move(expr), std::move(target_type), true, kMaxFoldedStringBytes);
  } catch (const EngineError&) {
    return std::nullopt;
  }
}

std::optional<Expr> TryFoldNested(const Session& session, Expr expr, Type target_type) {
  try {
    return EvaluateConstant(session, std::move(expr), std::move(target_type), true, {}, true);
  } catch (const EngineError&) {
    return std::nullopt;
  }
}

Expr ParamToExpr(const BoundParam& p) {
  if (p.is_null) return LitNull(p.type);
  switch (p.type.id()) {
    case TypeId::Boolean: return Lit(p.bool_val);
    case TypeId::Int8: return LitInt8(static_cast<int8_t>(p.int_val));
    case TypeId::Int16: return LitInt16(static_cast<int16_t>(p.int_val));
    case TypeId::Int32: return detail::ExprAccess::Make({detail::Op::Literal, {}, p.int_val, Type::Int32});
    case TypeId::Int64: return Lit(p.int_val);
    case TypeId::UInt8: return LitUInt8(static_cast<uint8_t>(p.uint_val));
    case TypeId::UInt16: return LitUInt16(static_cast<uint16_t>(p.uint_val));
    case TypeId::UInt32: return LitUInt32(static_cast<uint32_t>(p.uint_val));
    case TypeId::UInt64: return LitUInt64(p.uint_val);
    case TypeId::Float32: return LitFloat32(p.float32_val);
    case TypeId::Float64: return Lit(p.float_val);
    case TypeId::Utf8: return LitUtf8(p.text_val);
    case TypeId::kLargeUtf8: return LitUtf8(p.text_val).Cast(Type::LargeUtf8());
    case TypeId::Binary: return LitBinary(p.text_val);
    case TypeId::kLargeBinary: return LitBinary(p.text_val).Cast(Type::LargeBinary());
    case TypeId::Date32: return Lit(std::chrono::sys_days{std::chrono::days{p.int_val}});
    case TypeId::kDate64: return detail::ExprAccess::Make({detail::Op::Literal, {}, p.int_val, Type::Date64()});
    case TypeId::Timestamp: case TypeId::kTime32: case TypeId::kTime64: return LitTicks(p.int_val, p.type);
    case TypeId::Decimal128: return LitDecimal(p.decimal_str).Cast(p.type);
    default: throw EngineError(ErrorCode::NotImplemented, "unsupported parameter type: " + p.type.ToString());
  }
}

}  // namespace quixote::sql
