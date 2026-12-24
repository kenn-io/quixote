// SPDX-License-Identifier: MIT
// Parts of dates and timestamps, their truncation to months and more, intervals added to them, and their
// differences, in blocks. All of it needs the month of a day. It comes from a table for two centuries, so that a
// block takes a few loads for each row. A block with any other date goes to the functions for one row.
#include <algorithm>
#include <array>
#include <bit>

#include "kernels_ext.h"
#include "lane_status.h"
#include "temporal.h"

namespace quixote::detail {
namespace {
// One row. The blocks below give the same, and leave to these what they cannot do.
// Count complete units since the epoch, then wrap into the clock field.
// Flooring first also handles partial units before 1970 and INT64_MIN.
int64_t ClockPart(int64_t ticks, Op op, int64_t second) {
  const auto width = op == Op::Hour ? 3600 * second : op == Op::Minute ? 60 * second : second;
  const auto units = FloorQuotient(ticks, width);
  const auto part = op == Op::Hour ? units % 24 : units % 60;
  return part < 0 ? part + (op == Op::Hour ? 24 : 60) : part;
}

int64_t DayOfYearOf(int64_t year, int64_t month, int64_t day) {
  constexpr int starts[]{0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334};
  const bool leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
  return starts[month - 1] + (leap && month > 2) + day;
}

int64_t IsoDayOfWeekOf(int64_t days) {
  int64_t rem = (days + 3) % 7;
  if (rem < 0) rem += 7;
  return rem + 1;
}

// The start of a year, quarter or month.
bool TruncateDate(int64_t value, Type type, DateUnit unit, int64_t& output) {
  const int64_t ticks_per_day = TicksPerDay(type);
  auto days = FloorQuotient(value, ticks_per_day);
  const auto [year, month, day] = GregorianDate(days);
  days -= day - 1;
  if (unit == DateUnit::Year) {
    days -= DayOfYearOf(year, month, 1) - 1;
  } else if (unit == DateUnit::Quarter) {
    const int64_t q_month = ((month - 1) / 3) * 3 + 1;
    days -= DayOfYearOf(year, month, 1) - DayOfYearOf(year, q_month, 1);
  }
  if (ticks_per_day != 1) return !__builtin_mul_overflow(days, ticks_per_day, &output);
  output = days;
  return days >= INT32_MIN;
}

Int128 FloorDiv128(Int128 value, int64_t divisor) {
  return value / divisor - (value % divisor < 0);
}

int64_t DaysInMonth(Int128 year, int64_t month) {
  constexpr int days[]{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  if (month != 2) return days[month - 1];
  const bool leap = (year % 4 == 0) && ((year % 100 != 0) || (year % 400 == 0));
  return leap ? 29 : 28;
}

Int128 DaysFromCivil(Int128 year, int64_t month, int64_t day) {
  year -= (month <= 2);
  const Int128 era = (year >= 0 ? year : year - 399) / 400;
  const Int128 yoe = year - era * 400;
  const Int128 doy = (153 * (month + (month > 2 ? -3 : 9)) + 2) / 5 + day - 1;
  const Int128 doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  return era * 146097 + doe - 719468;
}

// The ticks of a date or timestamp in one of a coarser type, or of the same one.
int64_t TicksIn(const Type& coarse, const Type& fine) { return TicksPerDay(fine) / TicksPerDay(coarse); }
// The ticks in an interval of a week or less. The type is fine enough for the unit.
int64_t TicksIn(IntervalUnit unit, const Type& type) {
  const auto day = TicksPerDay(type);
  switch (unit) {
    case IntervalUnit::Week: return 7 * day;
    case IntervalUnit::Day: return day;
    case IntervalUnit::Hour: return day / 24;
    case IntervalUnit::Minute: return day / 1440;
    case IntervalUnit::Second: return day / 86400;
    case IntervalUnit::Millisecond: return day / 86400'000;
    default: return day / 86400'000'000;
  }
}

bool AddIntervalValue(int64_t raw, Type src, Type dst, IntervalUnit unit, int64_t count, int64_t& output) {
  auto store = [&](Int128 value) {
    if (dst == Type::Date32) {
      if (value < INT32_MIN || value > INT32_MAX) return false;
    } else if (value < INT64_MIN || value > INT64_MAX) {
      return false;
    }
    output = static_cast<int64_t>(value);
    return true;
  };
  if (unit == IntervalUnit::Year || unit == IntervalUnit::Quarter || unit == IntervalUnit::Month) {
    const int64_t tpd = TicksPerDay(src);
    const int64_t days = FloorQuotient(raw, tpd);
    int64_t rem = raw % tpd;
    if (rem < 0) rem += tpd;
    const auto [year, month, day] = GregorianDate(days);
    const int64_t mult = unit == IntervalUnit::Year ? 12 : unit == IntervalUnit::Quarter ? 3 : 1;
    const Int128 total_months = Int128(year) * 12 + (month - 1) + Int128(count) * mult;
    const Int128 ny = FloorDiv128(total_months, 12);
    const int64_t nm = static_cast<int64_t>(total_months - ny * 12) + 1;
    const int64_t clamped = std::min(day, DaysInMonth(ny, nm));
    const Int128 new_days = DaysFromCivil(ny, nm, clamped);
    return store(new_days * TicksPerDay(dst) + rem);
  }
  return store(Int128(raw) * TicksIn(src, dst) + Int128(count) * TicksIn(unit, dst));
}

Int128 ToDiffUnitTicks(int64_t raw, Type type, IntervalUnit unit) {
  if (type == Type::Date32) {
    switch (unit) {
      case IntervalUnit::Hour: return Int128(raw) * 24;
      case IntervalUnit::Minute: return Int128(raw) * 1440;
      case IntervalUnit::Second: return Int128(raw) * 86400;
      case IntervalUnit::Millisecond: return Int128(raw) * 86400000LL;
      case IntervalUnit::Microsecond: return Int128(raw) * 86400000000LL;
      default: return raw;
    }
  }
  const int64_t src_tps = type == Type::Date64() ? 1000 : TicksPerSecond(type.unit());
  if (unit == IntervalUnit::Hour || unit == IntervalUnit::Minute || unit == IntervalUnit::Second) {
    const int64_t sec_mult = unit == IntervalUnit::Hour ? 3600 : unit == IntervalUnit::Minute ? 60 : 1;
    return FloorQuotient(raw, src_tps * sec_mult);
  }
  const int64_t dst_tps = unit == IntervalUnit::Millisecond ? 1000 : 1000000;
  if (src_tps >= dst_tps) return FloorQuotient(raw, src_tps / dst_tps);
  return Int128(raw) * (dst_tps / src_tps);
}

bool DiffTemporalValues(int64_t end_raw, Type end_type, int64_t start_raw, Type start_type,
                        IntervalUnit unit, int64_t& output) {
  Int128 diff = 0;
  if (unit <= IntervalUnit::Day) {
    const int64_t end_days = FloorQuotient(end_raw, TicksPerDay(end_type));
    const int64_t start_days = FloorQuotient(start_raw, TicksPerDay(start_type));
    if (unit == IntervalUnit::Day) {
      diff = Int128(end_days) - Int128(start_days);
    } else if (unit == IntervalUnit::Week) {
      diff = (Int128(end_days) - Int128(start_days)) / 7;
    } else {
      const auto e = GregorianDate(end_days), s = GregorianDate(start_days);
      if (unit == IntervalUnit::Year) {
        diff = Int128(e.year) - Int128(s.year);
      } else if (unit == IntervalUnit::Quarter) {
        diff = (Int128(e.year) * 4 + (e.month - 1) / 3) - (Int128(s.year) * 4 + (s.month - 1) / 3);
      } else {
        diff = (Int128(e.year) * 12 + (e.month - 1)) - (Int128(s.year) * 12 + (s.month - 1));
      }
    }
  } else {
    diff = ToDiffUnitTicks(end_raw, end_type, unit) - ToDiffUnitTicks(start_raw, start_type, unit);
  }
  if (diff < INT64_MIN || diff > INT64_MAX) return false;
  output = static_cast<int64_t>(diff);
  return true;
}

// Seconds since 1970 or, of a time, since midnight.
class EpochOf {
 public:
  explicit EpochOf(const Type& type)
      : days_(type == Type::Date32), second_(type == Type::Date64() ? 1000 : days_ ? 1 : TicksPerSecond(type.unit())) {}
  double operator()(int64_t ticks) const { return days_ ? static_cast<double>(ticks) * 86400 : static_cast<double>(ticks) / second_; }

 private:
  const bool days_;
  const double second_;
};

bool DateValue(const BoundExpr& expr, int64_t left, int64_t right, int64_t& output) {
  const auto& type = expr.left->type;
  switch (expr.op) {
    case Op::Hour: case Op::Minute: case Op::Second:
      output = ClockPart(left, expr.op, TicksPerSecond(type.unit()));
      return true;
    case Op::DateTrunc: return TruncateDate(left, expr.type, static_cast<DateUnit>(expr.value), output);
    case Op::DateAddInterval:
      return AddIntervalValue(left, type, expr.type, static_cast<IntervalUnit>(expr.value), right, output);
    case Op::DateDiff:
      return DiffTemporalValues(left, type, right, expr.right->type, static_cast<IntervalUnit>(expr.value), output);
    case Op::Epoch:
      output = std::bit_cast<int64_t>(EpochOf(type)(left));
      return true;
    default: break;
  }
  auto days = FloorQuotient(left, TicksPerDay(type));
  if (expr.op == Op::DayOfWeek) {
    output = IsoDayOfWeekOf(days) % 7;
    return true;
  }
  if (expr.op == Op::IsoDayOfWeek) {
    output = IsoDayOfWeekOf(days);
    return true;
  }
  if (expr.op == Op::Week) days += 4 - IsoDayOfWeekOf(days);  // The week of its Thursday.
  const auto [year, month, day] = GregorianDate(days);
  switch (expr.op) {
    case Op::Year: output = year; break;
    case Op::Quarter: output = (month - 1) / 3 + 1; break;
    case Op::Month: output = month; break;
    case Op::Day: output = day; break;
    case Op::DayOfYear: output = DayOfYearOf(year, month, day); break;
    default: output = (DayOfYearOf(year, month, day) - 1) / 7 + 1; break;
  }
  return true;
}
}  // namespace

bool MakeDate(Int128 year, Int128 month, Int128 day, int64_t& days) {
  if (month < 1 || month > 12 || day < 1 || day > DaysInMonth(year, static_cast<int64_t>(month))) return false;
  const auto wide = DaysFromCivil(year, static_cast<int64_t>(month), static_cast<int64_t>(day));
  days = static_cast<int64_t>(wide);
  return wide >= INT32_MIN && wide <= INT32_MAX;
}

namespace {
// The months from 1900 to 2099. Days and months count from the first of them.
constexpr int kFirstYear = 1900, kMonths = 12 * 200;
constexpr int64_t kFirstDay = quixote::detail::DaysFromCivil(int64_t{kFirstYear}, 1, 1);
constexpr uint32_t kDays = static_cast<uint32_t>(quixote::detail::DaysFromCivil(int64_t{kFirstYear + 200}, 1, 1) - kFirstDay);
struct MonthTable {
  std::array<uint32_t, kMonths + 1> start{};         // The first day of each month, and of the one after them.
  std::array<uint16_t, (kDays + 15) / 16> of_day{};  // The month of each sixteenth day. The next month can start in between.
};
constexpr MonthTable kMonthTable = [] {
  MonthTable table;
  uint32_t day = 0;
  for (int month = 0; month < kMonths; ++month) {
    table.start[month] = day;
    const auto next = day + static_cast<uint32_t>(quixote::detail::DaysInMonth(int64_t{kFirstYear + month / 12}, month % 12 + 1));
    for (auto i = (day + 15) / 16; i * 16 < next; ++i) table.of_day[i] = static_cast<uint16_t>(month);
    day = next;
  }
  table.start[kMonths] = day;
  return table;
}();
static_assert(kMonthTable.start[kMonths] == kDays);

using Days = std::array<uint32_t, kLaneBlock>;
template <class Fn>
void ForAll(uint64_t count, const Fn& fn) { for (uint64_t i = 0; i < count; ++i) fn(i); }

// Days since 1970 from the ticks of a type.
class DaysOf {
 public:
  explicit DaysOf(const Type& type) : ticks_(TicksPerDay(type)), day_(static_cast<uint64_t>(std::max<int64_t>(ticks_, 2))) {}
  // The days are in `from` itself or in `space`.
  const LaneBlock& operator()(const LaneBlock& from, uint64_t count, LaneBlock& space) const {
    if (ticks_ == 1) return from;
    ForAll(count, [&](uint64_t i) { space[i] = day_.Floor(from[i]); });
    return space;
  }
  int64_t ticks() const { return ticks_; }

 private:
  int64_t ticks_;
  Reciprocal day_;
};

// Counts the days from the first one of the table, and says whether all are in it. No day of a type is so far from
// 1970 that these differences overflow.
bool FindDays(const LaneBlock& since_1970, uint64_t count, Days& days) {
  uint64_t outside = 0;
  ForAll(count, [&](uint64_t i) {
    const auto day = static_cast<uint64_t>(since_1970[i]) - static_cast<uint64_t>(kFirstDay);
    outside |= day | (kDays - 1 - day);  // Negative, as a signed number, for each day outside.
    days[i] = static_cast<uint32_t>(day);
  });
  return !(outside >> 63);
}
inline uint32_t MonthOf(uint32_t day) {
  const uint32_t month = kMonthTable.of_day[day / 16];
  return month + (day >= kMonthTable.start[month + 1]);
}

// Evaluates blocks of an expression. A function gives false for a block that it cannot do.
class DateBlocks {
 public:
  explicit DateBlocks(const BoundExpr& expr)
      : expr_(expr), left_days_(expr.left->type), right_days_(expr.right ? expr.right->type : Type::Date32) {}

  bool operator()(const LaneBlock& left, const LaneBlock& right, uint64_t count, LaneBlock& to) {
    switch (expr_.op) {
      case Op::Hour: case Op::Minute: case Op::Second: return Clock(left, count, to);
      case Op::DateAddInterval: return static_cast<IntervalUnit>(expr_.value) <= IntervalUnit::Month ? AddMonths(left, right, count, to)
                                                                                                       : AddTicks(left, right, count, to);
      case Op::Epoch:
        ForAll(count, [&, seconds = EpochOf(expr_.left->type)](uint64_t i) { to[i] = std::bit_cast<int64_t>(seconds(left[i])); });
        return true;
      case Op::DateDiff: return static_cast<IntervalUnit>(expr_.value) <= IntervalUnit::Day ? DiffDates(left, right, count, to)
                                                                                             : DiffTicks(left, right, count, to);
      default: return Part(left, count, to);
    }
  }

 private:
  bool Clock(const LaneBlock& ticks, uint64_t count, LaneBlock& to) const {
    const auto second = TicksPerSecond(expr_.left->type.unit());
    const auto width = expr_.op == Op::Hour ? 3600 * second : expr_.op == Op::Minute ? 60 * second : second;
    const Reciprocal unit(static_cast<uint64_t>(std::max<int64_t>(width, 2))), turn(expr_.op == Op::Hour ? 24 : 60);
    ForAll(count, [&](uint64_t i) {
      const auto units = width == 1 ? ticks[i] : unit.Floor(ticks[i]);
      // The start of the first turn can be out of range, but not the distance to it.
      to[i] = static_cast<int64_t>(static_cast<uint64_t>(units) - static_cast<uint64_t>(turn.Floor(units)) * turn.divisor);
    });
    return true;
  }

  bool Part(const LaneBlock& ticks, uint64_t count, LaneBlock& to) {
    const auto& since_1970 = left_days_(ticks, count, space_);
    const auto op = expr_.op;
    if (op == Op::DayOfWeek || op == Op::IsoDayOfWeek || op == Op::Week) {
      // 1970 began on a Thursday. The days of any type, plus this many weeks, are positive.
      constexpr uint64_t kWeeks = uint64_t{7} << 58;
      const auto weekday = [&](uint64_t i, uint64_t first) { return static_cast<int64_t>((static_cast<uint64_t>(since_1970[i]) + kWeeks + first) % 7); };
      if (op == Op::DayOfWeek) ForAll(count, [&](uint64_t i) { to[i] = weekday(i, 4); });
      if (op == Op::IsoDayOfWeek) ForAll(count, [&](uint64_t i) { to[i] = weekday(i, 3) + 1; });
      if (op != Op::Week) return true;
      ForAll(count, [&](uint64_t i) { space_[i] = since_1970[i] + 3 - weekday(i, 3); });
    }
    if (!FindDays(op == Op::Week ? space_ : since_1970, count, days_)) return false;
    const auto& start = kMonthTable.start;
    const auto each = [&](const auto& value) { ForAll(count, [&](uint64_t i) { to[i] = value(days_[i], MonthOf(days_[i])); }); };
    switch (op) {
      case Op::Year: each([](uint32_t, uint32_t month) { return kFirstYear + month / 12; }); break;
      case Op::Quarter: each([](uint32_t, uint32_t month) { return month % 12 / 3 + 1; }); break;
      case Op::Month: each([](uint32_t, uint32_t month) { return month % 12 + 1; }); break;
      case Op::Day: each([&](uint32_t day, uint32_t month) { return day - start[month] + 1; }); break;
      case Op::DayOfYear: each([&](uint32_t day, uint32_t month) { return day - start[month - month % 12] + 1; }); break;
      case Op::Week: each([&](uint32_t day, uint32_t month) { return (day - start[month - month % 12]) / 7 + 1; }); break;
      default: {  // DateTrunc
        const auto unit = static_cast<DateUnit>(expr_.value);
        const uint32_t length = unit == DateUnit::Year ? 12 : unit == DateUnit::Quarter ? 3 : 1;
        each([&, ticks = left_days_.ticks()](uint32_t, uint32_t month) { return (start[month - month % length] + kFirstDay) * ticks; });
      }
    }
    return true;
  }

  bool AddMonths(const LaneBlock& ticks, const LaneBlock& numbers, uint64_t count, LaneBlock& to) {
    const auto& since_1970 = left_days_(ticks, count, space_);
    if (!FindDays(since_1970, count, days_)) return false;
    const auto& start = kMonthTable.start;
    const auto unit = static_cast<IntervalUnit>(expr_.value);
    const int64_t length = unit == IntervalUnit::Year ? 12 : unit == IntervalUnit::Quarter ? 3 : 1;
    uint64_t outside = 0;
    ForAll(count, [&](uint64_t i) {
      // A number that is too large for the table must not come back into it by overflow.
      outside |= static_cast<uint64_t>(numbers[i]) + kMonths > 2 * kMonths;
      const auto month = MonthOf(days_[i]);
      const auto later = month + static_cast<uint64_t>(numbers[i]) * static_cast<uint64_t>(length);
      outside |= later >= kMonths;
      days_[i] -= start[month];
      later_[i] = static_cast<uint32_t>(later);
    });
    if (outside) return false;
    const auto from = left_days_.ticks(), into = TicksPerDay(expr_.type);
    ForAll(count, [&](uint64_t i) {
      const auto first = start[later_[i]], next = start[later_[i] + 1];
      // The last day of a shorter month.
      to[i] = (std::min(first + days_[i], next - 1) + kFirstDay) * into + (ticks[i] - since_1970[i] * from);
    });
    return true;
  }

  bool AddTicks(const LaneBlock& ticks, const LaneBlock& numbers, uint64_t count, LaneBlock& to) const {
    const auto scale = TicksIn(expr_.left->type, expr_.type), length = TicksIn(static_cast<IntervalUnit>(expr_.value), expr_.type);
    const bool narrow = expr_.type == Type::Date32;
    bool outside = false;
    ForAll(count, [&](uint64_t i) {
      int64_t start, added;
      outside |= __builtin_mul_overflow(ticks[i], scale, &start);
      outside |= __builtin_mul_overflow(numbers[i], length, &added);
      outside |= __builtin_add_overflow(start, added, &to[i]);
      outside |= narrow & (to[i] != static_cast<int32_t>(to[i]));
    });
    return !outside;
  }

  bool DiffDates(const LaneBlock& ends, const LaneBlock& starts, uint64_t count, LaneBlock& to) {
    const auto& end = left_days_(ends, count, space_);
    const auto& start = right_days_(starts, count, to);
    const auto unit = static_cast<IntervalUnit>(expr_.value);
    if (unit == IntervalUnit::Day || unit == IntervalUnit::Week) {
      ForAll(count, [&](uint64_t i) { to[i] = end[i] - start[i]; });
      if (unit == IntervalUnit::Week) ForAll(count, [&](uint64_t i) { to[i] /= 7; });
      return true;
    }
    if (!FindDays(end, count, days_) || !FindDays(start, count, later_)) return false;
    const uint32_t length = unit == IntervalUnit::Year ? 12 : unit == IntervalUnit::Quarter ? 3 : 1;
    ForAll(count, [&](uint64_t i) { to[i] = static_cast<int64_t>(MonthOf(days_[i]) / length) - static_cast<int64_t>(MonthOf(later_[i]) / length); });
    return true;
  }

  // Both sides become whole units since 1970, rounded down.
  bool DiffTicks(const LaneBlock& ends, const LaneBlock& starts, uint64_t count, LaneBlock& to) {
    if (!Units(expr_.left->type, ends, count, to) || !Units(expr_.right->type, starts, count, space_)) return false;
    bool overflow = false;
    ForAll(count, [&](uint64_t i) { overflow |= __builtin_sub_overflow(to[i], space_[i], &to[i]); });
    return !overflow;
  }
  bool Units(const Type& type, const LaneBlock& ticks, uint64_t count, LaneBlock& to) const {
    constexpr int64_t kPerDay[] = {24, 1440, 86400, 86400'000, 86400'000'000};
    const auto units = kPerDay[expr_.value - static_cast<int64_t>(IntervalUnit::Hour)], day = TicksPerDay(type);
    if (units >= day) {
      bool overflow = false;
      ForAll(count, [&](uint64_t i) { overflow |= __builtin_mul_overflow(ticks[i], units / day, &to[i]); });
      return !overflow;
    }
    const Reciprocal unit(static_cast<uint64_t>(day / units));
    ForAll(count, [&](uint64_t i) { to[i] = unit.Floor(ticks[i]); });
    return true;
  }

  const BoundExpr& expr_;
  const DaysOf left_days_, right_days_;
  LaneBlock space_;
  Days days_, later_;
};
}  // namespace

bool EvaluateDates(const BoundExpr& expr, const Vector& left, const Vector& right, uint64_t count, Selection selection,
                   KernelScratch::Slot& out, Vector& result) {
  switch (expr.op) {
    case Op::Year: case Op::Quarter: case Op::Month: case Op::Week: case Op::Day: case Op::DayOfYear: case Op::DayOfWeek:
    case Op::IsoDayOfWeek: case Op::Hour: case Op::Minute: case Op::Second: case Op::Epoch: case Op::DateAddInterval:
    case Op::DateDiff: break;
    case Op::DateTrunc:
      // The other units have the same length everywhere.
      if (static_cast<DateUnit>(expr.value) <= DateUnit::Month) break;
      return false;
    default: return false;
  }
  LaneStatus status(left, right, count, expr.op == Op::DateTrunc || expr.op == Op::DateAddInterval || expr.op == Op::DateDiff, out, result);
  out.values.resize(count);
  result.kind = Vector::Integers;
  result.values = reinterpret_cast<const std::byte*>(out.values.data());
  DateBlocks evaluate(expr);
  LaneBlock a, b, values;
  if (!expr.right) b.fill(0);
  const auto total = selection ? selection->size() : count;
  for (uint64_t at = 0; at < total; at += kLaneBlock) {
    const LaneRows rows{at, std::min(kLaneBlock, total - at), selection ? selection->data() + at : nullptr};
    status.Begin(rows);
    LoadLanes(left, rows, a);
    if (expr.right) LoadLanes(right, rows, b);
    if (!evaluate(a, b, rows.count, values)) ForAll(rows.count, [&](uint64_t i) {
      values[i] = 0;
      if (status.Needs(rows[i]) && !DateValue(expr, a[i], b[i], values[i])) status.Fail(rows[i]);
    });
    if (rows.selected) ForAll(rows.count, [&](uint64_t i) { out.values[rows.selected[i]] = values[i]; });
    else std::copy_n(values.data(), rows.count, out.values.data() + at);
  }
  return true;
}
}  // namespace quixote::detail
