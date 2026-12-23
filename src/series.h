// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <memory>
#include "scan.h"

namespace quixote::detail {
// A scan of one column with `rows` values: first, first + step, first + 2 * step and so on.
// All of them must fit the type, Int64 or a timestamp. Contexts compute separate parts of it.
std::shared_ptr<ScanPlan> MakeSeries(std::string name, Type type, int64_t first, int64_t step, uint64_t rows);
// The same for microsecond timestamps up to `stop`, or before it. Each is that many months
// and then that many microseconds after the one before. Neither count may point back.
struct CalendarStep { int64_t months, micros; };
std::shared_ptr<ScanPlan> MakeCalendarSeries(std::string name, Type type, int64_t first, CalendarStep step,
                                             int64_t stop, bool with_stop);
}  // namespace quixote::detail
