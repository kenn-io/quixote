// SPDX-License-Identifier: MIT
#pragma once
// Dates from 1900 to 2099 in blocks, in steps of 32 bits without a branch or a load, which a compiler puts into vector
// registers.
#include <algorithm>
#include <array>
#include <cstdint>

#include "kernels_ext.h"
#include "lane_status.h"
#include "temporal.h"

namespace quixote::detail {
// Days and months count from the first ones of 1900 here.
inline constexpr int kLaneYear = 1900;
inline constexpr int64_t kLaneDay = DaysFromCivil(int64_t{kLaneYear}, 1, 1);
inline constexpr uint32_t kLaneDays = static_cast<uint32_t>(DaysFromCivil(int64_t{kLaneYear + 200}, 1, 1) - kLaneDay);
inline constexpr uint32_t kLaneMonths = 12 * 200;
using Days = std::array<uint32_t, kLaneBlock>;

// Weeks are those of ISO 8601. The last three are the first day of the year, quarter or month.
enum class DatePart {
  Year, Quarter, Month, Week, Day, DayOfYear, DayOfWeek, IsoDayOfWeek, MonthNumber, YearStart, QuarterStart, MonthStart
};
// The result goes to another block.
void DateParts(DatePart, const Days& days, uint64_t count, Days& to);
// The days with these numbers in these months, or the last ones of shorter months.
void DaysInMonths(const Days& months, const Days& numbers, uint64_t count, Days& to);

// The same code for each target. A `Target` of the including file keeps the functions apart for the linker.
template <class Target>
struct DateSteps {
  // In a calendar in which 1900 is a leap year, too, every fourth year is one, until 2100. A day from March 1900 on
  // is one later there.
  struct Place { uint32_t year, day, leap; };  // From 1900 on, and from the first day of the year on.
  static Place YearOf(uint32_t day) {
    const auto shifted = day + (day >= 59);
    const auto year = 4 * shifted / 1461;
    return {year, shifted - (1461 * year + 3) / 4, year % 4 == 0};
  }
  // With February as long as 30 days, the days before a month are a multiple of its number, rounded.
  static uint32_t Before(uint32_t month) { return (367 * month - 362) / 12; }
  static uint32_t Padded(const Place& at) { return at.day + (at.day >= 59 + at.leap ? 2 - at.leap : 0); }
  static uint32_t MonthOf(const Place& at) { return (12 * Padded(at) + 373) / 367; }
  static uint32_t FirstOf(uint32_t year, uint32_t month) {
    const uint32_t leap = year % 4 == 0;
    return (1461 * year + 3) / 4 + Before(month) - (month > 2 ? 2 - leap : 0) - ((year > 0) | (month > 2));
  }
  static uint32_t DayOfYear(uint32_t day) {
    return YearOf(day).day + 1 - ((day >= 59) & (day < 365));
  }

  template <class Fn>
  static void Each(const Days& days, uint64_t count, Days& to, const Fn& fn) {
    for (uint64_t i = 0; i < count; ++i) to[i] = fn(days[i]);
  }
  static void Parts(DatePart part, const Days& days, uint64_t count, Days& to) {
    switch (part) {
      case DatePart::Year: return Each(days, count, to, [](uint32_t day) { return kLaneYear + YearOf(day).year; });
      case DatePart::Quarter: return Each(days, count, to, [](uint32_t day) { return (MonthOf(YearOf(day)) + 2) / 3; });
      case DatePart::Month: return Each(days, count, to, [](uint32_t day) { return MonthOf(YearOf(day)); });
      // 1900 began on a Monday. A week has the number that its Thursday gives.
      case DatePart::Week: return Each(days, count, to, [](uint32_t day) { return (DayOfYear(day + 3 - day % 7) + 6) / 7; });
      case DatePart::Day: return Each(days, count, to, [](uint32_t day) {
        const auto at = YearOf(day);
        return Padded(at) - Before(MonthOf(at)) + 1;
      });
      case DatePart::DayOfYear: return Each(days, count, to, [](uint32_t day) { return DayOfYear(day); });
      case DatePart::DayOfWeek: return Each(days, count, to, [](uint32_t day) { return (day + 1) % 7; });
      case DatePart::IsoDayOfWeek: return Each(days, count, to, [](uint32_t day) { return day % 7 + 1; });
      case DatePart::MonthNumber: return Each(days, count, to, [](uint32_t day) {
        const auto at = YearOf(day);
        return 12 * at.year + MonthOf(at) - 1;
      });
      case DatePart::YearStart: return Each(days, count, to, [](uint32_t day) { return FirstOf(YearOf(day).year, 1); });
      case DatePart::QuarterStart: return Each(days, count, to, [](uint32_t day) {
        const auto at = YearOf(day);
        return FirstOf(at.year, (MonthOf(at) - 1) / 3 * 3 + 1);
      });
      case DatePart::MonthStart: return Each(days, count, to, [](uint32_t day) {
        const auto at = YearOf(day);
        return FirstOf(at.year, MonthOf(at));
      });
    }
  }
  static void InMonths(const Days& months, const Days& numbers, uint64_t count, Days& to) {
    for (uint64_t i = 0; i < count; ++i) {
      const auto year = months[i] / 12, month = months[i] % 12 + 1;
      to[i] = std::min(FirstOf(year, month) + numbers[i], FirstOf(year, month + 1)) - 1;
    }
  }
};

// Splits dates and timestamps into days and the time of day.
class DaySplitter {
 public:
  explicit DaySplitter(const Type& type) : ticks_(TicksPerDay(type)), day_(static_cast<uint64_t>(std::max<int64_t>(ticks_, 2))) {}
  int64_t ticks_per_day() const { return ticks_; }
  // Days since 1970.
  int64_t DayOf(int64_t ticks) const { return ticks_ == 1 ? ticks : day_.Floor(ticks); }
  // Loads a block, and says whether all its days are from 1900 to 2099. If not, the results have no use. A type with
  // more than one tick a day also gets the ticks since midnight.
  bool Load(const Vector& from, const LaneRows& rows, Days& days, LaneBlock& since_midnight) const;

 private:
  int64_t ticks_;
  Reciprocal day_;
};
}  // namespace quixote::detail
