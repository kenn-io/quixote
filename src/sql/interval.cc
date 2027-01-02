// SPDX-License-Identifier: MIT
#include "sql/interval.h"

#include <algorithm>
#include <cctype>
#include <span>
#include <utility>

#include "made_once.h"
#include "sql/catalog.h"
#include "sql/types.h"

namespace quixote::sql {
namespace {

using Int128 = __int128;
constexpr int64_t kSecond = 1'000'000;
constexpr int64_t kDay = 86'400 * kSecond;
constexpr int64_t kNanos = 1000;  // in a microsecond

// A unit is a number of months, of days or of microseconds.
enum class Field : uint8_t { Months, Days, Micros };
struct Unit {
  Field field;
  int64_t size;
  std::vector<std::string_view> names;
};

const Unit* FindUnit(std::string_view name) {
  const auto& units = detail::MadeOnce([] { return std::vector<Unit>{
      {Field::Months, 12'000, {"millennium", "millennia", "mil", "mils"}},
      {Field::Months, 1200, {"century", "centuries", "cent", "c"}},
      {Field::Months, 120, {"decade", "decades", "dec", "decs"}},
      {Field::Months, 12, {"year", "years", "yr", "yrs", "y"}},
      {Field::Months, 3, {"quarter", "quarters"}},
      {Field::Months, 1, {"month", "months", "mon", "mons"}},
      {Field::Days, 7, {"week", "weeks", "w"}},
      {Field::Days, 1, {"day", "days", "d"}},
      {Field::Micros, 3600 * kSecond, {"hour", "hours", "hr", "hrs", "h"}},
      {Field::Micros, 60 * kSecond, {"minute", "minutes", "min", "mins", "m"}},
      {Field::Micros, kSecond, {"second", "seconds", "sec", "secs", "s"}},
      {Field::Micros, 1000, {"millisecond", "milliseconds", "msec", "msecs", "ms"}},
      {Field::Micros, 1, {"microsecond", "microseconds", "usec", "usecs", "us"}},
  }; });
  for (const auto& unit : units) {
    for (const auto known : unit.names) if (known == name) return &unit;
  }
  return nullptr;
}

class Reader {
 public:
  // `parts` says how many parts of a microsecond are counted.
  Reader(std::string_view text, Position pos, int64_t parts = 1) : parts_(parts), text_(text), pos_(pos) { Read(); }

  // The time is in those parts.
  Int128 months() const { return fields_[0]; }
  Int128 days() const { return fields_[1]; }
  Int128 time() const { return fields_[2]; }

  // As Interval nodes to add in turn.
  std::vector<ExprAst> Parts() const {
    std::vector<ExprAst> parts;
    auto part = [&](std::string unit, Int128 count) {
      ExprAst e;
      e.kind = ExprKind::Interval;
      e.pos = pos_;
      e.text = std::move(unit);
      e.extra = std::to_string(static_cast<int64_t>(count));
      parts.push_back(std::move(e));
    };
    if (present_[0]) part("month", fields_[0]);
    if (present_[1]) part("day", fields_[1]);
    // The coarsest unit that holds the value leaves a TIMESTAMP(0) or TIMESTAMP(3) as it is.
    const Int128 micros = fields_[2];
    if (present_[2]) {
      if (micros % kSecond == 0) part("second", micros / kSecond);
      else if (micros % 1000 == 0) part("millisecond", micros / 1000);
      else part("microsecond", micros);
    }
    return parts;
  }

 private:
  void Read() {
    std::string_view rest = text_;
    // Drop trailing spaces once. Scanning them from the end on every element
    // (to recognise a trailing "ago") made a long literal take time quadratic
    // in its length.
    rest = rest.substr(0, rest.find_last_not_of(" \t\n\r\v\f") + 1);
    bool any = false, time_of_day = false;
    for (SkipSpace(rest); !rest.empty(); SkipSpace(rest)) {
      // A trailing "ago" negates the whole interval; it is the entire remainder.
      if (any && rest.size() == 3 &&
          std::ranges::equal(rest, std::string_view("ago"), [](char a, char b) { return (a | 0x20) == (b | 0x20); })) {
        for (const auto field : {Field::Months, Field::Days, Field::Micros}) {
          auto& value = fields_[static_cast<size_t>(field)];
          value = -value;
          Check(field);
        }
        break;
      }
      if (time_of_day) Invalid();
      const bool negative = rest.front() == '-';
      if (negative) rest.remove_prefix(1);
      const Int128 sign = negative ? -1 : 1;
      const Int128 whole = Digits(rest);
      if (!rest.empty() && rest.front() == ':') {
        time_of_day = true;
        Add(Field::Micros, sign * ClockTime(rest, whole));
      } else {
        Amount(rest, sign, whole, !any);
      }
      any = true;
    }
    if (!any) Invalid();
  }

  [[noreturn]] void Invalid() { Fail(pos_, "invalid INTERVAL '" + std::string(text_) + "'"); }

  static void SkipSpace(std::string_view& rest) {
    while (!rest.empty() && std::isspace(static_cast<unsigned char>(rest.front()))) rest.remove_prefix(1);
  }
  static bool AtDigit(std::string_view rest) { return !rest.empty() && rest.front() >= '0' && rest.front() <= '9'; }

  Int128 Digits(std::string_view& rest) {
    if (!AtDigit(rest)) Invalid();
    Int128 value = 0;
    for (; AtDigit(rest); rest.remove_prefix(1)) {
      value = value * 10 + (rest.front() - '0');
      if (value > -Int128{INT64_MIN}) Fail(pos_, "INTERVAL is out of range");  // One more than INT64_MAX is right behind a minus.
    }
    return value;
  }

  // The digits after a decimal point as parts of `size`, rounded to the nearest.
  Int128 Fraction(std::string_view& rest, Int128 size) {
    if (rest.empty() || rest.front() != '.') return 0;
    rest.remove_prefix(1);
    if (!AtDigit(rest)) Invalid();
    Int128 numerator = 0, denominator = 1;
    for (; AtDigit(rest); rest.remove_prefix(1)) {
      if (denominator > INT64_MAX / 10) continue;  // below any part
      numerator = numerator * 10 + (rest.front() - '0');
      denominator *= 10;
    }
    return (numerator * size + denominator / 2) / denominator;
  }

  // The rest of 02:03 or 02:03:04.5, after the hour.
  Int128 ClockTime(std::string_view& rest, Int128 hour) {
    Int128 parts[2] = {0, 0};
    size_t count = 0;
    for (; count < 2 && !rest.empty() && rest.front() == ':'; ++count) {
      rest.remove_prefix(1);
      parts[count] = Digits(rest);
      if (parts[count] > 59) Invalid();
    }
    const Int128 second = Int128{kSecond} * parts_, fraction = count == 2 ? Fraction(rest, second) : 0;  // 02:03.5 is not a time
    return (hour * 3600 + parts[0] * 60 + parts[1]) * second + fraction;
  }

  // A number and its unit. A number alone counts seconds.
  void Amount(std::string_view& rest, Int128 sign, Int128 whole, bool first) {
    std::string_view number_end = rest;
    if (!rest.empty() && rest.front() == '.') {
      rest.remove_prefix(1);
      while (AtDigit(rest)) rest.remove_prefix(1);
    }
    const bool fractional = rest.size() != number_end.size();
    SkipSpace(rest);
    size_t length = 0;
    while (length < rest.size() && std::isalpha(static_cast<unsigned char>(rest[length]))) ++length;
    const std::string name = detail::FoldAscii(rest.substr(0, length));
    rest.remove_prefix(length);
    if (name.empty() && !(first && rest.empty())) Invalid();
    const Unit* unit = FindUnit(name.empty() ? "second" : name);
    if (!unit) Fail(pos_, "unknown unit '" + name + "' in INTERVAL '" + std::string(text_) + "'");
    if (fractional && unit->field == Field::Months)
      Fail(pos_, "INTERVAL does not support fractions of months, quarters or years", ErrorCode::NotImplemented);
    const Int128 day = Int128{kDay} * parts_;
    Add(unit->field, sign * whole * unit->size * (unit->field == Field::Micros ? parts_ : 1));
    if (!fractional) return;
    const Int128 time = Fraction(number_end, unit->size * (unit->field == Field::Days ? day : parts_));
    if (unit->field == Field::Days) Add(Field::Days, sign * (time / day));
    Add(Field::Micros, sign * (unit->field == Field::Days ? time % day : time));
  }

  void Add(Field field, Int128 value) {
    const auto at = static_cast<size_t>(field);
    present_[at] = true;
    fields_[at] += value;
    Check(field);
  }

  void Check(Field field) const {
    // A length in seconds can have more of the parts than 64 bits count.
    const Int128 value = fields_[static_cast<size_t>(field)], unit = parts_ > 1 && field == Field::Micros ? kSecond * parts_ : 1;
    if (value > INT64_MAX * unit || value < INT64_MIN * unit) Fail(pos_, "INTERVAL is out of range");
  }

  const int64_t parts_;
  std::string_view text_;
  Position pos_;
  Int128 fields_[3] = {0, 0, 0};
  bool present_[3] = {false, false, false};
};

}  // namespace

std::optional<std::string> TryNormalizeIntervalUnit(std::string_view raw) {
  std::string u = detail::FoldAscii(raw);
  if (u == "years" || u == "quarters" || u == "months" || u == "weeks" || u == "days" ||
      u == "hours" || u == "minutes" || u == "seconds" || u == "milliseconds" || u == "microseconds") {
    u.pop_back();
  }
  if (u == "year" || u == "quarter" || u == "month" || u == "week" || u == "day" ||
      u == "hour" || u == "minute" || u == "second" || u == "millisecond" || u == "microsecond") {
    return u;
  }
  return std::nullopt;
}

std::vector<ExprAst> ParseIntervalText(std::string_view text, Position pos) { return Reader(text, pos).Parts(); }

bool IsInterval(const ExprAst& arg) {
  return arg.kind == ExprKind::Interval ||
         (arg.kind == ExprKind::Unary && arg.text == "-" && arg.args[0].kind == ExprKind::Interval);
}

IntervalValue ReadInterval(const ExprAst& ast, const std::string& what) {
  if (ast.kind == ExprKind::Unary && ast.text == "-" && ast.args[0].kind == ExprKind::Interval) {
    const auto value = ReadInterval(ast.args[0], what);
    return {-value.months, -value.days, -value.micros};
  }
  std::vector<ExprAst> parts;
  if (ast.kind == ExprKind::String) parts = ParseIntervalText(ast.text, ast.pos);
  else if (ast.kind != ExprKind::Interval) Fail(ast.pos, what + " requires a constant INTERVAL", ErrorCode::NotImplemented);
  else if (ast.args.empty()) parts = {ast};
  else for (const auto& part : ast.args) parts.push_back(part);

  IntervalValue value;
  for (const auto& part : parts) {
    const auto unit = TryNormalizeIntervalUnit(part.text);
    if (!unit) Fail(part.pos, "unsupported interval unit: " + part.text);
    const Int128 count = ParseSqlInt64(part.extra, part.pos);
    if (*unit == "year") value.months += count * 12;
    else if (*unit == "quarter") value.months += count * 3;
    else if (*unit == "month") value.months += count;
    else if (*unit == "week") value.days += count * 7;
    else if (*unit == "day") value.days += count;
    else if (*unit == "hour") value.micros += count * 3600 * kSecond;
    else if (*unit == "minute") value.micros += count * 60 * kSecond;
    else if (*unit == "second") value.micros += count * kSecond;
    else value.micros += count * (*unit == "millisecond" ? 1000 : 1);
  }
  return value;
}

// The days of a length of time.
static Int128 DaysOf(Int128 months, Int128 days, Position pos, bool compared) {
  if (months && !compared)
    Fail(pos, "an INTERVAL with months or years has no fixed length, so it can only be added to a DATE or TIMESTAMP, subtracted from one, or compared with another INTERVAL. Write a sum of two as one, as in INTERVAL '1 month 2 days'");
  return months * 30 + days;
}

int64_t MicrosOfInterval(const ExprAst& ast, bool compared) {
  const auto [months, days, micros] = ReadInterval(ast, "a length of time");
  const auto total = DaysOf(months, days, ast.pos, compared) * kDay + micros;
  if (total < INT64_MIN || total > INT64_MAX) Fail(ast.pos, "an INTERVAL is longer than 292,000 years");
  return static_cast<int64_t>(total);
}

Int128 NanosOfText(std::string_view text, Position pos, bool compared) {
  const Reader length(text, pos, kNanos);
  return DaysOf(length.months(), length.days(), pos, compared) * kDay * kNanos + length.time();
}

}  // namespace quixote::sql
