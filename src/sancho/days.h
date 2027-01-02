// SPDX-License-Identifier: MIT
// How far the days of a time zone reach, for the proof that a program uses nothing from the future.
#pragma once
#include <cstdint>
#include <string_view>

namespace quixote::sancho {
// The years for which the rules of the zones are used, as days since 1970.
inline constexpr int64_t kFirstZoneDay = 0, kEndOfZoneDays = 84'006;  // 2200-01-01

// The first moment of a day in the zone, in nanoseconds since 1970. The zone exists.
int64_t BeginningOfDay(std::string_view zone, int64_t day);

// In nanoseconds. A day begins with the first moment that has its date, and ends with the first one from which on every date is later.
struct DayLengths {
  int64_t longest = 0;  // From the beginning to the end of a day.
  int64_t step = 0;     // Between the ends of two days that follow each other.
  int64_t back = 0;     // From the beginning of a day to the end of the one before. More than 0 if a date can come back after it seemed over.
  int64_t apart = 0;    // Between two distances of its clocks from UTC.
};
// The most that each of them is in the zone. The zone exists.
DayLengths LengthsOfDays(std::string_view zone);

struct Period;
// How much later than its first day such a period ends, or than its beginning if that is a `moment`: at most, and at least.
int64_t RestOfPeriod(const Period& period, bool moment);
int64_t LeastRestOfPeriod(const Period& period, bool moment);
}  // namespace quixote::sancho
