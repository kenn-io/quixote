// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <memory>
#include <optional>
#include "scan.h"

namespace quixote::detail {
// A scan of one column with `rows` values: first, first + step, first + 2 * step and so on.
// All of them must fit the type, Int64 or a timestamp. Contexts compute separate parts of it.
std::shared_ptr<ScanPlan> MakeSeries(std::string name, Type type, int64_t first, int64_t step, uint64_t rows);
// The same for microsecond timestamps up to `stop`, or before it. Each is that many months
// and then that many microseconds after the one before. Neither count may point back.
struct CalendarStep { int64_t months, micros; };
// The value after this one, or nothing where the type ends.
std::optional<int64_t> NextInCalendar(int64_t value, CalendarStep step);
// How many values there are from `start` to `stop`, or before it, but at most 2^64 - 1. None for a step of zero.
uint64_t SeriesLength(int64_t start, int64_t stop, int64_t step, bool with_stop);
std::shared_ptr<ScanPlan> MakeCalendarSeries(std::string name, Type type, int64_t first, CalendarStep step,
                                             int64_t stop, bool with_stop);
}  // namespace quixote::detail
