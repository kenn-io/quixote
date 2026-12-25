// SPDX-License-Identifier: MIT
#include "time_format.h"

#include <algorithm>
#include <array>
#include <charconv>

#include "decimal.h"
#include "quixote/error.h"
#include "temporal.h"

namespace quixote::detail {
namespace {

constexpr std::array<std::string_view, 7> kDays{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"};
constexpr std::array<std::string_view, 12> kMonths{"January", "February", "March", "April", "May", "June", "July",
                                                   "August", "September", "October", "November", "December"};
constexpr int64_t kNanosPerSecond = 1'000'000'000;

bool IsSpace(char c) { return c == ' ' || (c >= '\t' && c <= '\r'); }

int64_t FloorModulo(int64_t value, int64_t divisor) {
  const int64_t rest = value % divisor;
  return rest < 0 ? rest + divisor : rest;
}

void AppendNumber(std::pmr::string& out, int64_t value, int width) {
  char buf[24];
  const auto end = std::to_chars(buf, std::end(buf), value).ptr;
  for (auto digits = end - buf; digits < width; ++digits) out.push_back('0');
  out.append(buf, end);
}

// Reads one to `most` digits.
bool TakeNumber(std::string_view& text, size_t most, int64_t& value, size_t* digits = nullptr) {
  size_t n = 0;
  value = 0;
  while (n < most && n < text.size() && text[n] >= '0' && text[n] <= '9') value = value * 10 + (text[n++] - '0');
  text.remove_prefix(n);
  if (digits) *digits = n;
  return n > 0;
}

// Reads one of `names`, or its first `length` letters, without regard to case.
template <size_t N>
bool TakeName(std::string_view& text, const std::array<std::string_view, N>& names, size_t length, int64_t& index) {
  for (size_t i = 0; i < N; ++i) {
    const auto name = names[i].substr(0, length);
    if (text.size() < name.size()) continue;
    if (!std::ranges::equal(text.substr(0, name.size()), name,
                            [](char a, char b) { return (a | 0x20) == (b | 0x20); }))
      continue;
    text.remove_prefix(name.size());
    index = static_cast<int64_t>(i);
    return true;
  }
  return false;
}

}  // namespace

TimeFormat::TimeFormat(std::string_view format) {
  if (format.empty()) throw EngineError(ErrorCode::Invalid, "empty time format");
  auto literal = [&](char c) {
    if (pieces_.empty() || pieces_.back().specifier) pieces_.push_back({});
    pieces_.back().literal.push_back(c);
  };
  // %c, %x, %X and %T each expand to several pieces, and a format may be tens of
  // kilobytes, so a format of those specifiers could build hundreds of thousands
  // of pieces that nothing charges. No real format needs this many.
  constexpr size_t kMaxPieces = 4096;
  for (size_t i = 0; i < format.size(); ++i) {
    if (pieces_.size() > kMaxPieces) throw EngineError(ErrorCode::Invalid, "time format is too long");
    if (format[i] != '%') { literal(format[i]); continue; }
    if (++i == format.size()) throw EngineError(ErrorCode::Invalid, "time format ends with %");
    const bool padded = format[i] != '-';
    if (!padded && ++i == format.size()) throw EngineError(ErrorCode::Invalid, "time format ends with %-");
    const char c = format[i];
    if (padded && c == '%') { literal('%'); continue; }
    // %x, %X and %c stand for ISO forms, as in DuckDB.
    const std::string_view whole = !padded ? "" : c == 'x' ? "%Y-%m-%d" : c == 'X' || c == 'T' ? "%H:%M:%S" :
                                   c == 'c' ? "%Y-%m-%d %H:%M:%S" : "";
    if (!whole.empty()) {
      for (auto& piece : TimeFormat(whole).pieces_) pieces_.push_back(std::move(piece));
      continue;
    }
    if (std::string_view(padded ? "aAwudbhBmyYHIpMSfngjUWVGzZ" : "dmyHIMSj").find(c) == std::string_view::npos)
      throw EngineError(ErrorCode::Invalid, std::string("unknown time format specifier: %") + (padded ? "" : "-") + c);
    pieces_.push_back({c == 'h' ? 'b' : c, padded, {}});
  }
}

std::shared_ptr<const TimeFormat> TimeFormat::ForFormatting(std::string_view format) {
  return std::shared_ptr<const TimeFormat>(new TimeFormat(format));
}

std::shared_ptr<const TimeFormat> TimeFormat::ForParsing(std::string_view format) {
  auto parsed = std::shared_ptr<const TimeFormat>(new TimeFormat(format));
  for (const auto& piece : parsed->pieces_) {
    if (piece.specifier && std::string_view("UWVGZ").find(piece.specifier) != std::string_view::npos)
      throw EngineError(ErrorCode::NotImplemented, std::string("strptime does not support %") + piece.specifier);
  }
  return parsed;
}

Type TimeFormat::parsed_type() const {
  const auto has = [&](char c) { return std::ranges::any_of(pieces_, [&](const Piece& p) { return p.specifier == c; }); };
  return Type::Timestamp(has('n') ? TimeUnit::Nano : TimeUnit::Micro, has('z') ? "UTC" : "");
}

void TimeFormat::Format(int64_t value, const Type& type, std::pmr::string& out) const {
  const bool date = type == Type::Date32;  // a number of days
  const int64_t per_second = type.is_date() ? 1000 : TicksPerSecond(type.unit());
  const int64_t per_day = date ? 1 : per_second * 86400;
  const int64_t days = FloorQuotient(value, per_day);
  const int64_t ticks = FloorModulo(value, per_day);
  const int64_t second = date ? 0 : ticks / per_second;
  const int64_t nanos = date ? 0 : ticks % per_second * (kNanosPerSecond / per_second);
  const int64_t hour = second / 3600;
  const auto [year, month, day] = GregorianDate(days);
  const int64_t weekday = FloorModulo(days + 4, 7);  // Sunday is 0
  const int64_t yearday = days - DaysFromCivil(year, 1, 1);
  // The Thursday of a week is in the year that ISO 8601 counts the week in.
  const int64_t thursday = days - FloorModulo(days + 3, 7) + 3;
  for (const auto& [specifier, padded, literal] : pieces_) {
    const auto two = [&](int64_t n) { AppendNumber(out, n, padded ? 2 : 0); };
    switch (specifier) {
      case 0: out += literal; break;
      case 'a': out += kDays[weekday].substr(0, 3); break;
      case 'A': out += kDays[weekday]; break;
      case 'w': AppendNumber(out, weekday, 0); break;
      case 'u': AppendNumber(out, weekday ? weekday : 7, 0); break;
      case 'd': two(day); break;
      case 'b': out += kMonths[month - 1].substr(0, 3); break;
      case 'B': out += kMonths[month - 1]; break;
      case 'm': two(month); break;
      case 'y': two(year < 0 ? -(year % 100) : year % 100); break;
      case 'Y': AppendNumber(out, year, year < 0 ? 0 : 4); break;
      case 'H': two(hour); break;
      case 'I': two(hour % 12 ? hour % 12 : 12); break;
      case 'p': out += hour < 12 ? "AM" : "PM"; break;
      case 'M': two(second / 60 % 60); break;
      case 'S': two(second % 60); break;
      case 'f': AppendNumber(out, nanos / 1000, 6); break;
      case 'n': AppendNumber(out, nanos, 9); break;
      case 'g': AppendNumber(out, nanos / 1'000'000, 3); break;
      case 'j': AppendNumber(out, yearday + 1, padded ? 3 : 0); break;
      case 'U': two((yearday + 7 - weekday) / 7); break;
      case 'W': two((yearday + 7 - (weekday + 6) % 7) / 7); break;
      case 'V': two((thursday - DaysFromCivil(GregorianDate(thursday).year, 1, 1)) / 7 + 1); break;
      case 'G': {
        const int64_t iso_year = GregorianDate(thursday).year;
        AppendNumber(out, iso_year, iso_year < 0 ? 0 : 4);
        break;
      }
      case 'z': out += "+00"; break;
      case 'Z': if (!type.timezone().empty()) out += "UTC"; break;
    }
  }
}

bool TimeFormat::Parse(std::string_view text, int64_t& out) const {
  // Space around the text does not matter, unless the format starts with some.
  const bool starts_with_space = !pieces_.empty() && !pieces_[0].specifier && IsSpace(pieces_[0].literal[0]);
  while (!starts_with_space && !text.empty() && IsSpace(text.front())) text.remove_prefix(1);
  int64_t year = 1900, month = 1, day = 1, hour = 0, minute = 0, second = 0, nanos = 0, offset = 0, ignored = 0;
  int64_t yearday = 0;  // 0: not given
  bool month_or_day = false;
  int half = -1;  // 0: AM, 1: PM
  // Digits of a second's fraction count from the left: .5 is 500 ms.
  auto fraction = [&](size_t most) {
    size_t digits = 0;
    if (!TakeNumber(text, most, nanos, &digits)) return false;
    for (; digits < 9; ++digits) nanos *= 10;
    return true;
  };
  for (const auto& [specifier, padded, literal] : pieces_) {
    switch (specifier) {
      case 0:
        for (size_t i = 0; i < literal.size(); ++i) {
          if (!IsSpace(literal[i])) {
            if (text.empty() || text.front() != literal[i]) return false;
            text.remove_prefix(1);
            continue;
          }
          // A run of space matches any other.
          while (i + 1 < literal.size() && IsSpace(literal[i + 1])) ++i;
          if (text.empty() || !IsSpace(text.front())) return false;
          while (!text.empty() && IsSpace(text.front())) text.remove_prefix(1);
        }
        break;
      case 'a': if (!TakeName(text, kDays, 3, ignored)) return false; break;
      case 'A': if (!TakeName(text, kDays, std::string_view::npos, ignored)) return false; break;
      case 'w': if (!TakeNumber(text, 1, ignored) || ignored > 6) return false; break;
      case 'u': if (!TakeNumber(text, 1, ignored) || ignored < 1 || ignored > 7) return false; break;
      case 'b': case 'B':
        if (!TakeName(text, kMonths, specifier == 'b' ? 3 : std::string_view::npos, month)) return false;
        ++month;
        month_or_day = true;
        break;
      case 'm': if (!TakeNumber(text, 2, month) || month < 1 || month > 12) return false; month_or_day = true; break;
      case 'd': if (!TakeNumber(text, 2, day) || day < 1 || day > 31) return false; month_or_day = true; break;
      case 'j': if (!TakeNumber(text, 3, yearday) || yearday < 1 || yearday > 366) return false; break;
      case 'Y': if (!TakeNumber(text, 4, year)) return false; break;
      case 'y': if (!TakeNumber(text, 2, year)) return false; year += year < 69 ? 2000 : 1900; break;
      case 'H': if (!TakeNumber(text, 2, hour) || hour > 23) return false; break;
      case 'I': if (!TakeNumber(text, 2, hour) || hour < 1 || hour > 12) return false; break;
      case 'M': if (!TakeNumber(text, 2, minute) || minute > 59) return false; break;
      case 'S': if (!TakeNumber(text, 2, second) || second > 59) return false; break;
      case 'f': if (!fraction(6)) return false; break;
      case 'n': if (!fraction(9)) return false; break;
      case 'g': if (!fraction(3)) return false; break;
      case 'p': {
        if (text.size() < 2 || (text[1] | 0x20) != 'm') return false;
        const char c = static_cast<char>(text[0] | 0x20);
        if (c != 'a' && c != 'p') return false;
        half = c == 'p';
        text.remove_prefix(2);
        break;
      }
      case 'z': {
        if (text.empty() || (text[0] != '+' && text[0] != '-')) return false;
        const int64_t sign = text[0] == '-' ? -1 : 1;
        text.remove_prefix(1);
        int64_t hours = 0, minutes = 0;
        size_t digits = 0;
        if (!TakeNumber(text, 2, hours, &digits) || digits != 2 || hours > 23) return false;
        const bool colon = !text.empty() && text[0] == ':';
        if (colon) text.remove_prefix(1);
        if (colon || (!text.empty() && text[0] >= '0' && text[0] <= '9')) {
          if (!TakeNumber(text, 2, minutes, &digits) || digits != 2 || minutes > 59) return false;
        }
        offset = sign * (hours * 3600 + minutes * 60);
        break;
      }
    }
  }
  while (!text.empty() && IsSpace(text.front())) text.remove_prefix(1);
  if (!text.empty()) return false;
  if (half >= 0) {
    if (hour > 12) return false;  // %I takes no 0, and %H can read one
    hour = hour % 12 + half * 12;
  }
  int64_t days;
  if (yearday && !month_or_day) {
    if (yearday == 366 && !IsLeapYear(year)) return false;
    days = DaysFromCivil(year, 1, 1) + yearday - 1;
  } else {
    if (day > DaysInMonth(year, static_cast<int>(month))) return false;
    days = DaysFromCivil(year, static_cast<int>(month), static_cast<int>(day));
  }
  const int64_t seconds = days * 86400 + hour * 3600 + minute * 60 + second - offset;
  const int64_t per_second = parsed_type().unit() == TimeUnit::Nano ? kNanosPerSecond : 1'000'000;
  // The start of the lowest second is out of range when a fraction of it is not.
  const Int128 ticks = Int128{seconds} * per_second + nanos / (kNanosPerSecond / per_second);
  out = static_cast<int64_t>(ticks);
  return ticks == out;
}

}  // namespace quixote::detail
