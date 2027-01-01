// SPDX-License-Identifier: MIT
#include "time_zone.h"

#include <algorithm>
#include <iterator>
#include <ranges>
#include <utility>

#include "temporal.h"

namespace quixote::detail {
namespace {
struct YearlyRule {
  struct Turn { int month, week, day, second; };  // The last week of a month is the fifth. Sunday is day 0.
  int32_t winter, summer;
  Turn begin, end;  // of summer, in the local time before it
};
struct ZoneData { int64_t begin; uint32_t first; uint16_t count, offset; int16_t rule; };
struct ZoneName { const char* name; uint16_t zone; };
#include "time_zones.inc"

constexpr int64_t kDay = 86'400;

// The second of a turn in a year, in local time.
int64_t LocalSecond(int64_t year, const YearlyRule::Turn& turn) {
  const auto first = DaysFromCivil(year, turn.month, 1);
  const auto weekday = (first % 7 + 11) % 7;  // 1970 began on a Thursday.
  auto day = first + (turn.day - weekday + 7) % 7 + 7 * (turn.week - 1);
  const auto next_month = turn.month == 12 ? DaysFromCivil(year + 1, 1, 1) : DaysFromCivil(year, turn.month + 1, 1);
  if (day >= next_month) day -= 7;
  return day * kDay + turn.second;
}

char Lower(char c) { return c >= 'A' && c <= 'Z' ? static_cast<char>(c + 32) : c; }
int Compare(std::string_view a, std::string_view b) {
  for (size_t i = 0; i < std::min(a.size(), b.size()); ++i)
    if (Lower(a[i]) != Lower(b[i])) return static_cast<unsigned char>(Lower(a[i])) < static_cast<unsigned char>(Lower(b[i])) ? -1 : 1;
  return a.size() < b.size() ? -1 : a.size() > b.size();
}

const ZoneName* Search(std::string_view name) {
  const auto* const found = std::ranges::lower_bound(kNames, name, [](auto a, auto b) { return Compare(a, b) < 0; }, &ZoneName::name);
  return found != std::end(kNames) && Compare(found->name, name) == 0 ? found : nullptr;
}

// How many letters to add, drop or change to get from one text to the other.
size_t Distance(std::string_view a, std::string_view b) {
  std::vector<size_t> row(b.size() + 1);
  for (size_t j = 0; j <= b.size(); ++j) row[j] = j;
  for (size_t i = 1; i <= a.size(); ++i) {
    auto before = std::exchange(row[0], i);
    for (size_t j = 1; j <= b.size(); ++j)
      before = std::exchange(row[j], std::min({row[j] + 1, row[j - 1] + 1, before + (Lower(a[i - 1]) != Lower(b[j - 1]))}));
  }
  return row.back();
}
}  // namespace

std::string_view TimeZone::Version() { return kTimeZoneVersion; }

std::string_view TimeZone::Spelled(std::string_view name) {
  const auto* const found = Search(name);
  return found ? found->name : std::string_view();
}

std::shared_ptr<const TimeZone> TimeZone::Find(std::string_view name) {
  const auto* const found = Search(name);
  if (!found) return nullptr;
  const auto& data = kZones[found->zone];
  auto zone = std::make_shared<TimeZone>();
  for (auto* offsets : {&zone->instants_, &zone->local_times_}) offsets->offsets_.push_back(kOffsets[data.offset]);
  auto last = data.begin;
  for (size_t i = data.first; i < data.first + size_t{data.count}; ++i) zone->Add(last += kGaps[i], kOffsets[kOffsetsAfter[i]]);
  const auto year = GregorianDate(FloorQuotient(last, kDay)).year;
  // One year later, all that is left are the turns of the rule, also in local time.
  const auto repeats = std::max<int64_t>(year + 2, 1970);
  if (data.rule >= 0) {
    const auto& rule = kRules[data.rule];
    for (auto y = year; y <= repeats + 401; ++y) {
      const std::pair<int64_t, int32_t> begin{LocalSecond(y, rule.begin) - rule.winter, rule.summer}, end{LocalSecond(y, rule.end) - rule.summer, rule.winter};
      for (const auto& [instant, offset] : {std::min(begin, end), std::max(begin, end)})
        if (instant > last && offset != zone->instants_.offsets_.back()) zone->Add(instant, offset);
    }
  }
  for (auto* offsets : {&zone->instants_, &zone->local_times_}) offsets->Finish(DaysFromCivil(repeats, 1, 1) * kDay);
  return zone;
}

void TimeZone::Add(int64_t instant, int32_t offset) {
  instants_.starts_.push_back(instant);
  instants_.offsets_.push_back(offset);
  local_times_.starts_.push_back(instant + offset);
  local_times_.offsets_.push_back(offset);
}

void TimeZone::Offsets::Finish(int64_t repeats_from) {
  repeats_from_ = repeats_from;
  if (starts_.size() > 1) origin_ = starts_[1];
  starts_.push_back(INT64_MAX);
  const auto last = static_cast<uint64_t>(repeats_from + kCycle - origin_) >> kNear;
  near_.reserve(last + 1);
  for (size_t i = 0, place = 0; place <= last; ++place) {
    while (starts_[i + 1] <= origin_ + static_cast<int64_t>(place << kNear)) ++i;
    near_.push_back(static_cast<uint16_t>(i));
  }
}

TimeZone::Span TimeZone::Offsets::SpanAt(int64_t time) const {
  const auto i = PlaceOf(time);
  const auto cycles = CyclesTo(time);
  return {Later(starts_[i], cycles), Later(starts_[i + 1], cycles), offsets_[i]};
}

TimeZone::Limits TimeZone::LimitsAt(int64_t second, bool whole, InstantRule rule) const {
  const auto cycles = local_times_.CyclesTo(second);
  second -= cycles;
  // The offsets of both lists have the same places.
  auto i = local_times_.PlaceOf(second);
  const auto& offsets = instants_.offsets_;
  const auto begin = [&](size_t place) { return instants_.starts_[place]; };
  const auto ends_after = [&](size_t place) { return begin(place + 1) == INT64_MAX || begin(place + 1) + offsets[place] > second; };
  if (rule == InstantRule::First) {
    while (i && ends_after(i - 1)) --i;  // Twice.
    if (!ends_after(i)) ++i;             // Skipped, so the first instant after the change.
    return {offsets[i], Offsets::Later(begin(i), cycles), INT64_MAX};
  }
  if (rule == InstantRule::Over) {
    if (i && whole && local_times_.starts_[i] == second) --i;
    return {offsets[i], INT64_MIN, Offsets::Later(begin(i + 1), cycles)};
  }
  return {offsets[i], INT64_MIN, INT64_MAX};
}

TimeZone::Span TimeZone::PlainSpanAt(int64_t local) const {
  const auto cycles = local_times_.CyclesTo(local);
  const auto i = local_times_.PlaceOf(local);
  const auto& offsets = instants_.offsets_;
  const auto& starts = instants_.starts_;
  const auto begin = i ? starts[i] + std::max(offsets[i - 1], offsets[i]) + 1 : INT64_MIN;
  const auto end = starts[i + 1] == INT64_MAX ? INT64_MAX : starts[i + 1] + std::min(offsets[i], offsets[i + 1]);
  return {Offsets::Later(begin, cycles), Offsets::Later(end, cycles), offsets[i]};
}

std::vector<std::string_view> TimeZone::Names() {
  const auto names = std::views::transform(kNames, &ZoneName::name);
  return {names.begin(), names.end()};
}

std::string_view TimeZone::Similar(std::string_view name) {
  std::string_view best;
  // A short name such as PST is near many others that mean something else.
  size_t least = name.size() < 5 ? 1 : name.size() < 9 ? 2 : 3;
  for (const std::string_view zone : std::views::transform(kNames, &ZoneName::name)) {
    // Often the region is missing: Tokyo.
    for (const auto part : {zone, zone.substr(zone.rfind('/') + 1)}) {
      if (part.size() + 3 < name.size() || name.size() + 3 < part.size()) continue;
      if (const auto distance = Distance(name, part); distance < least) best = zone, least = distance;
    }
  }
  return best;
}
}  // namespace quixote::detail
