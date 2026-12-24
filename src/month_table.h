// SPDX-License-Identifier: MIT
#pragma once
// The month of a day, from a table for two centuries: a few loads instead of several divisions.
#include <algorithm>
#include <array>
#include <cstdint>

#include "kernels_ext.h"
#include "lane_status.h"
#include "temporal.h"

namespace quixote::detail {
// The months from 1900 to 2099. Days and months count from the first of them.
inline constexpr int kTableYear = 1900, kTableMonths = 12 * 200;
inline constexpr int64_t kTableDay = DaysFromCivil(int64_t{kTableYear}, 1, 1);
inline constexpr uint32_t kTableDays = static_cast<uint32_t>(DaysFromCivil(int64_t{kTableYear + 200}, 1, 1) - kTableDay);
struct MonthTable {
  std::array<uint32_t, kTableMonths + 1> start{};         // The first day of each month, and of the one after them.
  std::array<uint16_t, (kTableDays + 15) / 16> of_day{};  // The month of each sixteenth day. The next month can start in between.
};
inline constexpr MonthTable kMonthTable = [] {
  MonthTable table;
  uint32_t day = 0;
  for (int month = 0; month < kTableMonths; ++month) {
    table.start[month] = day;
    const auto next = day + static_cast<uint32_t>(DaysInMonth(int64_t{kTableYear + month / 12}, month % 12 + 1));
    for (auto i = (day + 15) / 16; i * 16 < next; ++i) table.of_day[i] = static_cast<uint16_t>(month);
    day = next;
  }
  table.start[kTableMonths] = day;
  return table;
}();
static_assert(kMonthTable.start[kTableMonths] == kTableDays);

using Days = std::array<uint32_t, kLaneBlock>;
// Days since 1970 from the ticks of a type.
class DaysOf {
 public:
  explicit DaysOf(const Type& type) : ticks_(TicksPerDay(type)), day_(static_cast<uint64_t>(std::max<int64_t>(ticks_, 2))) {}
  // The days are in `from` itself or in `space`.
  const LaneBlock& operator()(const LaneBlock& from, uint64_t count, LaneBlock& space) const {
    if (ticks_ == 1) return from;
    ForAll(count, [&](uint64_t i) { space[i] = day_.Floor(from[i]); });
    return space;
  }
  int64_t ticks() const { return ticks_; }

 private:
  int64_t ticks_;
  Reciprocal day_;
};

// Counts the days from the first one of the table, and says whether all are in it. No day of a type is so far from
// 1970 that these differences overflow.
inline bool FindDays(const LaneBlock& since_1970, uint64_t count, Days& days) {
  uint64_t outside = 0;
  ForAll(count, [&](uint64_t i) {
    const auto day = static_cast<uint64_t>(since_1970[i]) - static_cast<uint64_t>(kTableDay);
    outside |= day | (kTableDays - 1 - day);  // Negative, as a signed number, for each day outside.
    days[i] = static_cast<uint32_t>(day);
  });
  return !(outside >> 63);
}
inline uint32_t MonthOf(uint32_t day) {
  const uint32_t month = kMonthTable.of_day[day / 16];
  return month + (day >= kMonthTable.start[month + 1]);
}
}  // namespace quixote::detail
