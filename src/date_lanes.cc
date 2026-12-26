// SPDX-License-Identifier: MIT
#include "date_lanes.h"
#if defined(__aarch64__)
#include <arm_neon.h>
#endif

namespace quixote::detail {
namespace {
#if defined(__aarch64__)
struct Baseline { using U = uint32x4_t; };
#else
struct Baseline { using U = uint32_t __attribute__((vector_size(16))); };
#endif
}  // namespace

#if defined(QUIXOTE_HAS_DATE_AVX2)
void DatePartsAvx2(DatePart, const Days& days, uint64_t count, Days& to);
void DaysInMonthsAvx2(const Days& months, const Days& numbers, uint64_t count, Days& to);
#endif

void DateParts(DatePart part, const Days& days, uint64_t count, Days& to) {
#if defined(QUIXOTE_HAS_DATE_AVX2)
  if (__builtin_cpu_supports("avx2")) return DatePartsAvx2(part, days, count, to);
#endif
  DateSteps<Baseline>::Parts(part, days, count, to);
}

void DaysInMonths(const Days& months, const Days& numbers, uint64_t count, Days& to) {
#if defined(QUIXOTE_HAS_DATE_AVX2)
  if (__builtin_cpu_supports("avx2")) return DaysInMonthsAvx2(months, numbers, count, to);
#endif
  DateSteps<Baseline>::InMonths(months, numbers, count, to);
}

void DaySplitter::Load(const Vector& from, const LaneRows& rows, Days& days, LaneBlock& since_midnight, Outside& outside) const {
  uint32_t last = 0;
  if (from.kind == Vector::Integers32) {
    const auto add = [&](uint64_t i, uint64_t row) {
      days[i] = static_cast<uint32_t>(LoadLane<int32_t>(from, row)) - static_cast<uint32_t>(kLaneDay);
      last = std::max(last, days[i]);
    };
    if (rows.selected) for (uint64_t i = 0; i < rows.count; ++i) add(i, rows.selected[i]);
    else for (uint64_t i = 0; i < rows.count; ++i) add(i, rows.begin + i);
  } else {
    auto& ticks = since_midnight;
    LoadLanes(from, rows, ticks);
    for (uint64_t i = 0; i < rows.count; ++i) {
      const auto since_1970 = static_cast<uint64_t>(DayOf(ticks[i]));
      // No day of a type is so far from 1970 that these overflow. The first midnight can be out of range, but not the
      // distance to it.
      const auto day = since_1970 - static_cast<uint64_t>(kLaneDay);
      days[i] = day < kLaneDays ? static_cast<uint32_t>(day) : UINT32_MAX;
      last = std::max(last, days[i]);
      ticks[i] = static_cast<int64_t>(static_cast<uint64_t>(ticks[i]) - since_1970 * static_cast<uint64_t>(ticks_));
    }
  }
  if (last >= kLaneDays) outside.Collect(days, rows.count, kLaneDays);
}
}  // namespace quixote::detail
