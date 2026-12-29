// SPDX-License-Identifier: MIT
#pragma once
// The local times of all places, by the rules of IANA's time zone database, which are part of the library.
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>
#include <vector>

namespace quixote::detail {
// Which instant a local time means where the clocks skip it or show it twice: the one of SQL, the first one whose local time
// is not earlier, or the first one from which on no local time is earlier. With midnight, the last two are the beginning of
// a day and the end of the day before.
enum class InstantRule : int64_t { Sql, First, Over };

// A time zone knows every time that 64 bits can hold: before the first law the mean time of the place counts, and after the
// last one what it says for each year. All numbers are seconds, for a local time those since 1970-01-01 00:00 in local time.
class TimeZone {
 public:
  // Nullptr if no zone has this name. The case of its letters does not matter.
  static std::shared_ptr<const TimeZone> Find(std::string_view name);
  static bool Exists(std::string_view name) { return !Spelled(name).empty(); }
  // The name as IANA writes it, or nothing if no zone has it.
  static std::string_view Spelled(std::string_view name);
  static std::vector<std::string_view> Names();
  // For an error about such a name: a similar one, or nothing.
  static std::string_view Similar(std::string_view name);
  // The version of the rules, such as 2026f.
  static std::string_view Version();

  // From when to when an offset holds. It is what to add to an instant for its local time.
  struct Span { int64_t begin, end, offset; };
  // The offsets in the order of their times. The first holds since ever.
  class Offsets {
   public:
    int64_t At(int64_t time) const { return offsets_[PlaceOf(time)]; }
    Span SpanAt(int64_t time) const;

   private:
    friend class TimeZone;
    // How long to go back from a time to one in the arrays.
    int64_t CyclesTo(int64_t time) const { return time >= repeats_from_ + kCycle ? (time - repeats_from_) / kCycle * kCycle : 0; }
    static int64_t Later(int64_t start, int64_t cycles) {
      return start == INT64_MIN ? start : start < INT64_MAX - cycles ? start + cycles : INT64_MAX;
    }
    size_t PlaceOf(int64_t time) const {
      if (time >= repeats_from_ + kCycle) [[unlikely]] time -= CyclesTo(time);
      size_t i = time < origin_ ? 0 : near_[static_cast<uint64_t>(time - origin_) >> kNear];
      while (time >= starts_[i + 1]) ++i;
      return i;
    }
    void Finish(int64_t repeats_from);

    // The calendar with its weekdays repeats after 400 years, and the rules for later years with it.
    static constexpr int64_t kCycle = int64_t{146'097} * 86'400;
    // Every 48 days from `origin_` on have the place of the offset with which they begin, so that few steps are left.
    static constexpr int kNear = 22;
    std::vector<int64_t> starts_{INT64_MIN};  // and INT64_MAX after the last one
    std::vector<int32_t> offsets_;
    std::vector<uint16_t> near_;
    int64_t origin_ = 0, repeats_from_ = 0;
  };
  const Offsets& at_instants() const { return instants_; }
  // By the local time, as DuckDB and PostgreSQL have it: a time that comes twice is the later one, and one that is skipped
  // counts with the offset before.
  const Offsets& at_local_times() const { return local_times_; }

  // The local time minus `offset`, but not before `earliest` and not after `latest`.
  struct Limits { int64_t offset, earliest, latest; };
  // For the local time `second`, or if it is not a whole one, that and a part of the next.
  Limits LimitsAt(int64_t second, bool whole, InstantRule rule) const;
  // Near `local`, where all rules give the same. It may lie outside.
  Span PlainSpanAt(int64_t local) const;

 private:
  void Add(int64_t instant, int32_t offset);
  Offsets instants_, local_times_;
};
}  // namespace quixote::detail
