// SPDX-License-Identifier: MIT
#pragma once
// Dates from 1900 to 2099 in blocks, in steps of 32 bits without a branch or a table.
#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <span>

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

// Weeks are those of ISO 8601. The last four are the first day of the year, quarter or month, and the last one of the month.
enum class DatePart {
  Year, Quarter, Month, Week, Day, DayOfYear, DayOfWeek, IsoDayOfWeek, MonthNumber, YearStart, QuarterStart, MonthStart, MonthEnd
};
// The result goes to another block.
void DateParts(DatePart, const Days& days, uint64_t count, Days& to);
// The days with these numbers in these months, or the last ones of shorter months.
void DaysInMonths(const Days& months, const Days& numbers, uint64_t count, Days& to);

// The steps, for a vector of 32-bit numbers and for a single one. `Target::U` is the vector.
template <class Target>
struct DateSteps {
  using U = typename Target::U;
  // In a calendar in which 1900 is a leap year, too, every fourth year is one, until 2100. A day from March 1900 on
  // is one later there.
  template <class T>
  struct Place { T year, day, leap; };  // From 1900 on, and from the first day of the year on.
  // A comparison of vectors has all bits set for true.
  template <class T>
  static T Flag(auto condition) { return condition ? T{} + 1 : T{}; }
  template <class T>
  static T Leap(T year) { return Flag<T>((year & 3) == 0); }
  template <class T>
  static Place<T> YearOf(T day) {
    const T shifted = day + Flag<T>(day >= 59), year = 4 * shifted / 1461;
    return {year, shifted - (1461 * year + 3) / 4, Leap(year)};
  }
  // With February as long as 30 days, the days before a month are a multiple of its number, rounded.
  template <class T>
  static T Before(T month) { return (367 * month - 362) / 12; }
  template <class T>
  static T Padded(const Place<T>& at) { return at.day >= 59 + at.leap ? at.day + 2 - at.leap : at.day; }
  template <class T>
  static T MonthOf(const Place<T>& at) { return (12 * Padded(at) + 373) / 367; }
  template <class T>
  static T FirstOf(T year, T month) {
    const T padded = (1461 * year + 3) / 4 + Before(month), day = month > 2 ? padded + Leap(year) - 2 : padded;
    return day - Flag<T>(day >= 59);
  }
  template <class T>
  static T DayOfYear(T day) {
    const auto at = YearOf(day);
    return at.day + 1 - Flag<T>(at.year == 0) * Flag<T>(day >= 59);
  }

  template <class Fn>
  static void Each(uint64_t count, const Fn& fn) {
    constexpr uint64_t kWidth = sizeof(U) / sizeof(uint32_t);
    uint64_t i = 0;
    for (; i + kWidth <= count; i += kWidth) fn(i, U{});
    for (; i < count; ++i) fn(i, uint32_t{});
  }
  template <class T>
  static T Get(const Days& from, uint64_t i) {
    T value;
    std::memcpy(&value, from.data() + i, sizeof(value));
    return value;
  }
  template <class T>
  static void Put(Days& to, uint64_t i, T value) { std::memcpy(to.data() + i, &value, sizeof(value)); }

  static void Parts(DatePart part, const Days& days, uint64_t count, Days& to) {
    const auto each = [&](const auto& fn) {
      Each(count, [&]<class T>(uint64_t i, T) { Put<T>(to, i, fn(Get<T>(days, i))); });
    };
    const auto in_year = [&](const auto& fn) {
      each([&]<class T>(T day) { return fn(YearOf(day)); });
    };
    switch (part) {
      case DatePart::Year: return in_year([](const auto& at) { return at.year + kLaneYear; });
      case DatePart::Quarter: return in_year([](const auto& at) { return (MonthOf(at) + 2) / 3; });
      case DatePart::Month: return in_year([](const auto& at) { return MonthOf(at); });
      // 1900 began on a Monday. A week has the number that its Thursday gives.
      case DatePart::Week: return each([]<class T>(T day) -> T { return (DayOfYear<T>(day + 3 - day % 7) + 6) / 7; });
      case DatePart::Day: return in_year([](const auto& at) { return Padded(at) - Before(MonthOf(at)) + 1; });
      case DatePart::DayOfYear: return each([]<class T>(T day) { return DayOfYear(day); });
      case DatePart::DayOfWeek: return each([]<class T>(T day) -> T { return (day + 1) % 7; });
      case DatePart::IsoDayOfWeek: return each([]<class T>(T day) -> T { return day % 7 + 1; });
      case DatePart::MonthNumber: return in_year([](const auto& at) { return 12 * at.year + MonthOf(at) - 1; });
      case DatePart::YearStart: return in_year([]<class T>(const Place<T>& at) { return FirstOf<T>(at.year, T{} + 1); });
      case DatePart::QuarterStart: return in_year([]<class T>(const Place<T>& at) { return FirstOf<T>(at.year, (MonthOf(at) - 1) / 3 * 3 + 1); });
      case DatePart::MonthStart: return in_year([]<class T>(const Place<T>& at) { return FirstOf<T>(at.year, MonthOf(at)); });
      case DatePart::MonthEnd: return in_year([]<class T>(const Place<T>& at) -> T { return FirstOf<T>(at.year, MonthOf(at) + 1) - 1; });
    }
  }
  static void InMonths(const Days& months, const Days& numbers, uint64_t count, Days& to) {
    Each(count, [&]<class T>(uint64_t i, T) {
      const T number = Get<T>(months, i), year = number / 12, month = number % 12 + 1;
      const T day = FirstOf<T>(year, month) + Get<T>(numbers, i), next = FirstOf<T>(year, month + 1);
      Put<T>(to, i, (day < next ? day : next) - 1);
    });
  }
};

// The rows of a block that these steps cannot do, by their places. They go one by one, so that a date such as 9999-12-31
// for "no end" does not slow down the rows beside it.
class Outside {
 public:
  void Clear() { count_ = 0; }
  bool empty() const { return !count_; }
  bool All(uint64_t rows) const { return count_ == rows; }
  // Adds the places whose number is not below `end`, and puts zero there.
  void Collect(Days& numbers, uint64_t count, uint32_t end) {
    // Usually there are few, so most groups of rows are done after one look.
    constexpr uint64_t kGroup = 32;
    for (uint64_t at = 0; at < count; at += kGroup) {
      const auto rows = std::min(kGroup, count - at);
      auto* const group = numbers.data() + at;
      uint32_t last = 0;
      for (uint64_t i = 0; i < rows; ++i) last = std::max(last, group[i]);
      if (last < end) continue;
      std::array<uint8_t, kGroup> flags{};
      for (uint64_t i = 0; i < rows; ++i) flags[i] = group[i] >= end;
      for (uint64_t i = 0; i < rows; ++i) group[i] = group[i] >= end ? 0 : group[i];
      for (uint64_t i = 0; i < kGroup; i += 8) {
        uint64_t bits;
        std::memcpy(&bits, flags.data() + i, sizeof(bits));
        for (; bits; bits &= bits - 1) places_[count_++] = static_cast<uint16_t>(at + i + static_cast<uint64_t>(std::countr_zero(bits)) / 8);
      }
    }
  }
  std::span<const uint16_t> places() const { return std::span(places_).first(count_); }

 private:
  // An operation has up to three blocks that can be out of range.
  std::array<uint16_t, 3 * kLaneBlock> places_;
  size_t count_ = 0;
};

// Splits dates and timestamps into days and the time of day.
class DaySplitter {
 public:
  explicit DaySplitter(const Type& type) : ticks_(TicksPerDay(type)), day_(static_cast<uint64_t>(std::max<int64_t>(ticks_, 2))) {}
  int64_t ticks_per_day() const { return ticks_; }
  // Days since 1970.
  int64_t DayOf(int64_t ticks) const { return ticks_ == 1 ? ticks : day_.Floor(ticks); }
  // Loads a block. The places of days before 1900, or from `end` on, are added to `outside`, and the first day stands in
  // for them. A type with more than one tick a day also gets the ticks since midnight, for all days.
  void Load(const Vector& from, const LaneRows& rows, Days& days, LaneBlock& since_midnight, Outside& outside, uint32_t end = kLaneDays) const;

 private:
  int64_t ticks_;
  Reciprocal day_;
};
}  // namespace quixote::detail
