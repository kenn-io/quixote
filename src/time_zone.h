// SPDX-License-Identifier: MIT
#pragma once
// The local times of all places, by the rules of IANA's time zone database, which are part of the library.
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>
#include <vector>

namespace quixote::detail {
// A time zone knows every time that 64 bits can hold: before the first law the mean time of the place counts, and after the
// last one what it says for each year. All numbers are seconds, for a local time those since 1970-01-01 00:00 in local time.
class TimeZone {
 public:
  // Nullptr if no zone has this name. The case of its letters does not matter.
  static std::shared_ptr<const TimeZone> Find(std::string_view name);
  static bool Exists(std::string_view name);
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
    size_t PlaceOf(int64_t time) const {
      if (time >= repeats_from_ + kCycle) [[unlikely]] time -= (time - repeats_from_) / kCycle * kCycle;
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

 private:
  void Add(int64_t instant, int32_t offset);
  Offsets instants_, local_times_;
};
}  // namespace quixote::detail
