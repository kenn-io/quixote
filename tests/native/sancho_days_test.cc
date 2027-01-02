// SPDX-License-Identifier: MIT
// The proof that a Sancho program uses nothing from the future relies on how the days of a time zone follow each other. No answer
// shows it if a new version of the rules breaks that, so this goes through all days of all zones.
#include "check.h"
#include "run_test.h"
#include "sancho/days.h"
#include "time_zone.h"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <string>
#include <string_view>
#include <vector>

using namespace quixote::sancho;
using quixote::detail::TimeZone;

namespace {
constexpr int64_t kDay = 86'400, kNanos = 1'000'000'000, kHour = 3'600 * kNanos;
constexpr int64_t kFrom = kFirstZoneDay - 4, kCount = kEndOfZoneDays + 4 - kFrom;  // Some days around the years that count.

int64_t DayOf(int64_t second) { return (second - (second % kDay + kDay) % kDay) / kDay; }

// When each day begins and ends, found from the clocks alone: from one change of them to the next the dates simply follow each other.
struct Days {
  std::vector<int64_t> begin = std::vector<int64_t>(kCount, INT64_MAX), end = std::vector<int64_t>(kCount, INT64_MIN);

  explicit Days(const TimeZone& zone) {
    for (auto time = kFrom * kDay; time < (kFrom + kCount) * kDay;) {
      const auto span = zone.at_instants().SpanAt(time);
      const auto stop = std::min(span.end, (kFrom + kCount) * kDay);
      for (auto day = DayOf(time + span.offset); day * kDay - span.offset < stop; ++day) {
        const auto at = day - kFrom;
        if (at < 0 || at >= kCount) continue;
        begin[at] = std::min(begin[at], std::max(time, day * kDay - span.offset));
        end[at] = std::max(end[at], std::min(stop, (day + 1) * kDay - span.offset));
      }
      time = stop;
    }
    // A day ends when no earlier one can come back either. One that never was begins and ends with the day before.
    for (int64_t at = 1; at < kCount; ++at) {
      end[at] = std::max(end[at], end[at - 1]);
      if (begin[at] == INT64_MAX) begin[at] = end[at - 1];
    }
  }
};

void Zone(std::string_view name) {
  const Days days(*TimeZone::Find(name));
  DayLengths most{kDay, kDay, 0};
  for (auto at = kFirstZoneDay - kFrom; at < kEndOfZoneDays - kFrom; ++at) {
    // No date is left out, so that a later one comes first. And a date does not come back after a whole other day.
    CHECK(days.begin[at] <= days.end[at - 1]);
    CHECK(days.end[at - 2] <= days.begin[at]);
    const auto length = days.end[at] - days.begin[at];
    most = {std::max(most.longest, length), std::max(most.step, days.end[at + 1] - days.end[at]), std::max(most.back, days.end[at - 1] - days.begin[at])};
    if (length != kDay) CHECK(BeginningOfDay(name, at + kFrom) == days.begin[at] * kNanos);
  }
  const auto known = LengthsOfDays(name);
  if (known.longest != most.longest * kNanos || known.step != most.step * kNanos || known.back != most.back * kNanos) std::printf("%s\n", std::string(name).c_str());
  CHECK(known.longest == most.longest * kNanos && known.step == most.step * kNanos && known.back == most.back * kNanos);
}

void Lengths(std::string_view name, int64_t longest, int64_t step, int64_t back) {
  const auto known = LengthsOfDays(name);
  CHECK(known.longest == longest * kHour && known.step == step * kHour && known.back == back * kHour);
}
}  // namespace

int main() {
  RUN(Lengths("UTC", 24, 24, 0));
  RUN(Lengths("America/New_York", 25, 25, 0));
  RUN(Lengths("America/St_Johns", 26, 26, 2));  // The clocks went back by two hours at 00:01 in 1988.
  RUN({
    CHECK(TimeZone::Names().size() > 400);
    for (const auto name : TimeZone::Names()) Zone(name);
  });
}
