// SPDX-License-Identifier: MIT
// What no timestamp of SQL shows of a time zone: that it knows every number of seconds, and says from when to when its
// answer holds. What the answers are is tested in tests/sql/expressions/time_zones.test.
#include "check.h"
#include "run_test.h"
#include "time_zone.h"

#include <initializer_list>

using quixote::detail::TimeZone;

namespace {
constexpr int64_t kCycle = int64_t{146'097} * 86'400;  // 400 years

// Walks from a time to the end of 64 bits, or for some cycles, from change to change.
void Spans(const char* name) {
  const auto zone = TimeZone::Find(name);
  CHECK(zone);
  for (const auto* offsets : {&zone->at_instants(), &zone->at_local_times()}) {
    auto span = offsets->SpanAt(INT64_MIN);
    CHECK(span.begin == INT64_MIN);
    for (int steps = 0; steps < 2500 && span.end != INT64_MAX; ++steps) {
      CHECK(offsets->At(span.end - 1) == span.offset);
      const auto next = offsets->SpanAt(span.end);
      CHECK(next.begin == span.end && next.end > next.begin && next.offset == offsets->At(span.end));
      span = next;
    }
  }
}

// After the last law each 400 years are like the ones before, up to the last second.
void Cycles(const char* name) {
  const auto zone = TimeZone::Find(name);
  CHECK(zone);
  for (const auto* offsets : {&zone->at_instants(), &zone->at_local_times()})
    for (int64_t time = 4'102'444'800; time < 4'102'444'800 + kCycle; time += 5'000'011)
      for (const int64_t cycles : {int64_t{1}, int64_t{2}, (INT64_MAX - time) / kCycle}) {
        const auto now = offsets->SpanAt(time), later = offsets->SpanAt(time + cycles * kCycle);
        CHECK(later.offset == now.offset && offsets->At(time + cycles * kCycle) == now.offset);
        CHECK(now.end == INT64_MAX || later.end == INT64_MAX || later.end - now.end == cycles * kCycle);
      }
}

void Ends(const char* name, int64_t first, int64_t last) {
  const auto zone = TimeZone::Find(name);
  CHECK(zone);
  for (const auto* offsets : {&zone->at_instants(), &zone->at_local_times()}) {
    CHECK(offsets->At(INT64_MIN) == first && offsets->SpanAt(INT64_MIN).offset == first);
    CHECK(offsets->At(INT64_MAX) == last && offsets->SpanAt(INT64_MAX).offset == last);
  }
}
}  // namespace

int main() {
  // With a yearly rule, a rule that begins some years after the last change, many changes, one, and none.
  for (const char* name : {"America/New_York", "Pacific/Norfolk", "Antarctica/Troll", "Africa/Casablanca", "Asia/Gaza", "Asia/Tokyo", "Etc/GMT+5", "UTC"}) {
    RUN(Spans(name));
    RUN(Cycles(name));
  }
  RUN(Ends("America/New_York", -17762, -18000));
  RUN(Ends("asia/tokyo", 33539, 32400));
  RUN(Ends("Etc/GMT+5", -18000, -18000));
  CHECK(!TimeZone::Find("") && !TimeZone::Find("Asia/Toky") && !TimeZone::Find("Asia/Tokyoo") && !TimeZone::Exists("Tokyo"));
  CHECK(TimeZone::Version().size() == 5);
}
