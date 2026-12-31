// SPDX-License-Identifier: MIT
#pragma once
#include <charconv>
#include <climits>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "quixote/batch.h"

namespace quixote::detail {
// Ticks of a Timestamp or time-of-day type per second.
constexpr int64_t TicksPerSecond(TimeUnit unit) {
  switch (unit) {
    case TimeUnit::Second: return 1;
    case TimeUnit::Milli: return 1000;
    case TimeUnit::Micro: return 1000000;
    case TimeUnit::Nano: return 1000000000;
  }
  return 1000000;
}
// Lengths of time with different units are compared as seconds with nine digits behind the point. Those hold every length of every
// unit, while a finer unit does not hold the longest ones of a coarser one.
inline const Type kSecondsToCompare = Type::Decimal128(28, 9);
constexpr TimeUnit FinerUnit(TimeUnit a, TimeUnit b) { return TicksPerSecond(a) >= TicksPerSecond(b) ? a : b; }
// Ticks of a date, timestamp or time of day per day.
inline int64_t TicksPerDay(const Type& type) {
  if (type == Type::Date32) return 1;
  return type == Type::Date64() ? 86400'000 : 86400 * TicksPerSecond(type.unit());
}

// Converts a tick count between units: exact when finer, floored when coarser.
// Returns false if the result does not fit in int64.
inline bool ConvertTicks(int64_t value, TimeUnit from, TimeUnit to, int64_t& result) {
  const int64_t f = TicksPerSecond(from), t = TicksPerSecond(to);
  if (t >= f) return !__builtin_mul_overflow(value, t / f, &result);
  const int64_t divisor = f / t;
  result = value / divisor - (value % divisor < 0);
  return true;
}

inline int64_t FloorQuotient(int64_t value, int64_t divisor) {
  return value / divisor - (value % divisor < 0);
}

// March-based Gregorian eras have 146097 days. Use wide day arithmetic
// because Date32 extends beyond std::chrono::year's representable range.
struct CivilDate { int64_t year, month, day; };

inline CivilDate GregorianDate(int64_t days) {
  const auto z = days + 719468;
  const auto era = (z >= 0 ? z : z - 146096) / 146097;
  // The day within a 400-year era is always in [0, 146096].
  const auto day = static_cast<uint32_t>(z - era * 146097);
  const auto year = (day - day / 1460 + day / 36524 - day / 146096) / 365;
  const auto ordinal = day - (365 * year + year / 4 - year / 100);
  const auto march_month = (5 * ordinal + 2) / 153;
  return {era * 400 + year + (ordinal >= 306),
          static_cast<int>(march_month) + (march_month < 10 ? 3 : -9),
          ordinal - (153 * march_month + 2) / 5 + 1};
}

constexpr bool IsLeapYear(int64_t year) {
  return year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
}

constexpr int DaysInMonth(int64_t year, int month) {
  constexpr int kDays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  return month == 2 && IsLeapYear(year) ? 29 : kDays[month - 1];
}

constexpr int64_t DaysFromCivil(int64_t y, int m, int d) {
  y -= (m <= 2);
  const int64_t era = (y >= 0 ? y : y - 399) / 400;
  const uint64_t yoe = static_cast<uint64_t>(y - era * 400);
  const uint64_t doy = (153 * static_cast<uint64_t>(m + (m > 2 ? -3 : 9)) + 2) / 5 + static_cast<uint64_t>(d) - 1;
  const uint64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  return era * 146097 + static_cast<int64_t>(doe) - 719468;
}

// Clamps to the last day of a shorter month, as adding an interval to a date does. The
// result can be out of the range of its type.
inline __int128 AddMonths(int64_t ticks, int64_t months, int64_t ticks_per_day) {
  const auto days = FloorQuotient(ticks, ticks_per_day);
  const auto [year, month, day] = GregorianDate(days);
  const auto total = year * 12 + (month - 1) + months;
  const auto new_year = FloorQuotient(total, 12);
  const int new_month = static_cast<int>(total - new_year * 12) + 1;
  const auto new_day = std::min<int64_t>(day, DaysInMonth(new_year, new_month));
  // The first day of the type's range starts before the range does.
  return __int128{DaysFromCivil(new_year, new_month, static_cast<int>(new_day))} * ticks_per_day +
         (__int128{ticks} - __int128{days} * ticks_per_day);
}

inline size_t FormatTemporal(int64_t value, const Type& type, char* buf) {
  if (type.is_duration()) {
    // As DuckDB does: "33 days 01:30:00.5", and "-33 days -01:30:00.5" for as long before.
    char* p = buf;
    const auto day = 86400 * TicksPerSecond(type.unit());
    const auto days = value / day, rest = value % day;
    if (days) {
      p = std::to_chars(p, p + 24, days).ptr;
      const std::string_view name = days == 1 || days == -1 ? " day" : " days";
      std::memcpy(p, name.data(), name.size());
      p += name.size();
      if (!rest) return static_cast<size_t>(p - buf);
      *p++ = ' ';
    }
    return static_cast<size_t>(p - buf) + FormatTemporal(rest, Type::Time(type.unit()), p);
  }
  char* p = buf;
  const auto write2 = [&](uint64_t v) {
    *p++ = static_cast<char>('0' + v / 10);
    *p++ = static_cast<char>('0' + v % 10);
  };
  const auto append_date = [&](int64_t days) {
    const auto [year, month, day] = GregorianDate(days);
    const bool bc = year <= 0;
    const uint64_t y = bc ? static_cast<uint64_t>(1 - year) : static_cast<uint64_t>(year);
    char ybuf[24];
    const auto res = std::to_chars(ybuf, std::end(ybuf), y);
    const size_t ylen = static_cast<size_t>(res.ptr - ybuf);
    for (size_t i = ylen; i < 4; ++i) *p++ = '0';
    std::memcpy(p, ybuf, ylen);
    p += ylen;
    *p++ = '-';
    write2(static_cast<uint64_t>(month));
    *p++ = '-';
    write2(static_cast<uint64_t>(day));
    if (bc) {
      std::memcpy(p, " (BC)", 5);
      p += 5;
    }
  };
  const auto append_time = [&](int64_t ticks, TimeUnit unit) {
    uint64_t mag = static_cast<uint64_t>(ticks);
    if (ticks < 0) {
      *p++ = '-';
      mag = uint64_t{0} - mag;
    }
    const uint64_t per_sec = static_cast<uint64_t>(TicksPerSecond(unit));
    const uint64_t secs = mag / per_sec;
    const uint64_t frac = mag % per_sec;
    const uint64_t hours = secs / 3600;
    if (hours < 100) {
      write2(hours);
    } else {
      p = std::to_chars(p, p + 24, hours).ptr;
    }
    *p++ = ':';
    write2((secs / 60) % 60);
    *p++ = ':';
    write2(secs % 60);
    if (frac > 0) {
      const int width = unit == TimeUnit::Milli ? 3 : unit == TimeUnit::Micro ? 6 : 9;
      char fbuf[9];
      uint64_t rem = frac;
      for (int i = width - 1; i >= 0; --i) {
        fbuf[i] = static_cast<char>('0' + rem % 10);
        rem /= 10;
      }
      int trimmed = width;
      while (trimmed > 0 && fbuf[trimmed - 1] == '0') --trimmed;
      *p++ = '.';
      std::memcpy(p, fbuf, static_cast<size_t>(trimmed));
      p += trimmed;
    }
  };

  if (type == Type::Date32) {
    append_date(value);
  } else if (type == Type::Date64()) {
    append_date(FloorQuotient(value, 86400000LL));
  } else if (type.id() == TypeId::Timestamp) {
    const int64_t tpd = 86400LL * TicksPerSecond(type.unit());
    const int64_t days = FloorQuotient(value, tpd);
    int64_t tod = value % tpd;
    if (tod < 0) tod += tpd;
    append_date(days);
    *p++ = ' ';
    append_time(tod, type.unit());
    if (!type.timezone().empty()) {
      std::memcpy(p, "+00", 3);
      p += 3;
    }
  } else {
    append_time(value, type.unit());
  }
  return static_cast<size_t>(p - buf);
}

inline bool ParseTemporal(std::string_view text, const Type& target, int64_t& out) {
  const auto is_space = [](char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f';
  };
  while (!text.empty() && is_space(text.front())) text.remove_prefix(1);
  while (!text.empty() && is_space(text.back())) text.remove_suffix(1);
  if (text.empty()) return false;

  const auto read_digits = [](std::string_view& s, size_t min_d, size_t max_d, int64_t& val) -> bool {
    size_t n = 0;
    int64_t acc = 0;
    while (n < s.size() && s[n] >= '0' && s[n] <= '9') {
      if (n == max_d) return false;
      acc = acc * 10 + (s[n] - '0');
      ++n;
    }
    if (n < min_d) return false;
    s.remove_prefix(n);
    val = acc;
    return true;
  };
  const auto parse_clock = [&](std::string_view s, int64_t& clock_sec, int64_t& nanos) -> bool {
    int64_t hour = 0, minute = 0, second = 0;
    if (!read_digits(s, 1, 2, hour) || s.empty() || s[0] != ':') return false;
    s.remove_prefix(1);
    if (!read_digits(s, 1, 2, minute)) return false;
    nanos = 0;
    if (!s.empty()) {
      if (s[0] != ':') return false;
      s.remove_prefix(1);
      if (!read_digits(s, 1, 2, second)) return false;
      if (!s.empty()) {
        if (s[0] != '.') return false;
        s.remove_prefix(1);
        if (s.empty() || s.size() > 9) return false;
        int64_t frac = 0;
        const size_t digits = s.size();
        for (char c : s) {
          if (c < '0' || c > '9') return false;
          frac = frac * 10 + (c - '0');
        }
        for (size_t i = digits; i < 9; ++i) frac *= 10;
        nanos = frac;
      }
    }
    if (hour > 23 || minute > 59 || second > 59) return false;
    clock_sec = hour * 3600 + minute * 60 + second;
    return true;
  };
  const auto parse_offset = [&](std::string_view& rest, int64_t& offset_sec) -> bool {
    offset_sec = 0;
    if (!rest.empty() && (rest.back() == 'Z' || rest.back() == 'z')) {
      rest.remove_suffix(1);
      return true;
    }
    const auto sign = rest.find_first_of("+-");
    if (sign == std::string_view::npos) return true;
    if (sign < 4) return false;
    auto off = rest.substr(sign + 1);
    if (!(off.size() == 2 || off.size() == 4 || (off.size() == 5 && off[2] == ':'))) return false;
    for (size_t i = 0; i < off.size(); ++i) {
      if (!(i == 2 && off.size() == 5) && (off[i] < '0' || off[i] > '9')) return false;
    }
    const int64_t oh = (off[0] - '0') * 10 + (off[1] - '0');
    const int64_t om = off.size() == 2 ? 0 : (off[off.size() - 2] - '0') * 10 + (off[off.size() - 1] - '0');
    if (oh > 23 || om > 59) return false;
    offset_sec = (rest[sign] == '+' ? 1 : -1) * (oh * 3600 + om * 60);
    rest = rest.substr(0, sign);
    return true;
  };

  const auto parse_date_prefix = [&](std::string_view& s, int64_t& days) -> bool {
    int64_t year = 0, month = 0, day = 0;
    if (!read_digits(s, 4, 12, year) || s.empty() || s[0] != '-') return false;
    s.remove_prefix(1);
    if (!read_digits(s, 1, 2, month) || s.empty() || s[0] != '-') return false;
    s.remove_prefix(1);
    if (!read_digits(s, 1, 2, day)) return false;
    if (s.starts_with(" (BC)")) {
      if (year == 0) return false;
      year = 1 - year;
      s.remove_prefix(5);
    }
    if (month < 1 || month > 12 || day < 1 || day > DaysInMonth(year, static_cast<int>(month))) return false;
    days = DaysFromCivil(year, static_cast<int>(month), static_cast<int>(day));
    return true;
  };

  if (target.is_time()) {
    int64_t clock_sec = 0, nanos = 0;
    std::string_view clock_text = text;
    if (!parse_clock(clock_text, clock_sec, nanos)) {
      int64_t ignored_days = 0, ignored_offset = 0;
      std::string_view s = text;
      if (!parse_date_prefix(s, ignored_days) || s.empty() || (s[0] != ' ' && s[0] != 'T' && s[0] != 't')) return false;
      auto rest = s.substr(1);
      if (!parse_offset(rest, ignored_offset)) return false;
      if (!parse_clock(rest, clock_sec, nanos)) return false;
    }
    const int64_t per_sec = TicksPerSecond(target.unit());
    const int64_t ticks = clock_sec * per_sec + nanos / (1000000000 / per_sec);
    if (target.id() == TypeId::kTime32 && (ticks < INT32_MIN || ticks > INT32_MAX)) return false;
    out = ticks;
    return true;
  }

  int64_t days = 0;
  if (!parse_date_prefix(text, days)) return false;

  int64_t clock_sec = 0, nanos = 0, offset_sec = 0;
  if (!text.empty()) {
    if (text[0] != ' ' && text[0] != 'T' && text[0] != 't') return false;
    auto rest = text.substr(1);
    if (!parse_offset(rest, offset_sec)) return false;
    if (!parse_clock(rest, clock_sec, nanos)) return false;
  }

  if (target == Type::Date32) {
    if (days < INT32_MIN || days > INT32_MAX) return false;
    out = days;
    return true;
  }
  if (target == Type::Date64()) {
    return !__builtin_mul_overflow(days, int64_t{86400000}, &out);
  }
  if (target.id() == TypeId::Timestamp) {
    const bool apply_offset = !target.timezone().empty();
    const __int128 total_sec = static_cast<__int128>(days) * 86400 + clock_sec - (apply_offset ? offset_sec : 0);
    const int64_t per_sec = TicksPerSecond(target.unit());
    const __int128 ticks = total_sec * per_sec + nanos / (1000000000 / per_sec);
    if (ticks < INT64_MIN || ticks > INT64_MAX) return false;
    out = static_cast<int64_t>(ticks);
    return true;
  }
  return false;
}
}  // namespace quixote::detail
