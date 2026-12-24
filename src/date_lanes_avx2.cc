// SPDX-License-Identifier: MIT
#include "date_lanes.h"

namespace quixote::detail {
namespace {
struct Avx2 {};
}  // namespace
void DatePartsAvx2(DatePart part, const Days& days, uint64_t count, Days& to) { DateSteps<Avx2>::Parts(part, days, count, to); }
void DaysInMonthsAvx2(const Days& months, const Days& numbers, uint64_t count, Days& to) {
  DateSteps<Avx2>::InMonths(months, numbers, count, to);
}
}  // namespace quixote::detail
