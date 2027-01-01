// SPDX-License-Identifier: MIT
#include "sancho/days.h"

#include <algorithm>
#include <limits>
#include <utility>

#include "sancho/values.h"
#include "time_zone.h"

namespace quixote::sancho {
namespace {
using Rule = detail::InstantRule;
constexpr int64_t kSeconds = 86'400, kNanos = 1'000'000'000;

// The moment with this rule for a midnight, in seconds.
int64_t Midnight(const detail::TimeZone& rules, int64_t day, Rule rule) {
  const auto limits = rules.LimitsAt(day * kSeconds, true, rule);
  return std::clamp(day * kSeconds - limits.offset, limits.earliest, limits.latest);
}
}  // namespace

int64_t BeginningOfDay(std::string_view zone, int64_t day) { return Midnight(*detail::TimeZone::Find(zone), day, Rule::First) * kNanos; }

DayLengths LengthsOfDays(std::string_view zone) {
  const auto rules = detail::TimeZone::Find(zone);
  const auto beginning = [&](int64_t day) { return Midnight(*rules, day, Rule::First); };
  const auto end = [&](int64_t day) { return Midnight(*rules, day + 1, Rule::Over); };
  // All days have 24 hours but for those near a change of the clocks.
  DayLengths most{kSeconds, kSeconds, 0, 0};
  auto [least_ahead, most_ahead] = std::pair(std::numeric_limits<int64_t>::max(), std::numeric_limits<int64_t>::min());
  for (int64_t time = kFirstZoneDay * kSeconds; time < kEndOfZoneDays * kSeconds;) {
    const auto span = rules->at_instants().SpanAt(time);
    least_ahead = std::min(least_ahead, span.offset), most_ahead = std::max(most_ahead, span.offset);
    if (span.end >= kEndOfZoneDays * kSeconds) break;
    time = span.end;
    // The change can be a day long, so a date near it can lie on either side.
    for (auto day = time / kSeconds - 3; day <= time / kSeconds + 3; ++day) {
      if (day < kFirstZoneDay || day >= kEndOfZoneDays) continue;
      most.longest = std::max(most.longest, end(day) - beginning(day));
      most.step = std::max(most.step, end(day + 1) - end(day));
      most.back = std::max(most.back, end(day - 1) - beginning(day));
    }
  }
  return {most.longest * kNanos, most.step * kNanos, most.back * kNanos, (most_ahead - least_ahead) * kNanos};
}

int64_t RestOfPeriod(const Period& period, bool moment) {
  const auto lengths = LengthsOfDays(period.zone);
  return (moment ? lengths.longest : 0) + DaysAfterFirst(period.length) * lengths.step;
}

// A day begins and ends where its clocks pass midnight. So n days have n times 24 hours, but for how much the clocks are moved between two midnights.
int64_t LeastRestOfPeriod(const Period& period, bool moment) {
  return std::max<int64_t>(0, (moment + LeastDaysAfterFirst(period.length)) * kSeconds * kNanos - LengthsOfDays(period.zone).apart);
}
}  // namespace quixote::sancho
