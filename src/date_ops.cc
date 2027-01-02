// SPDX-License-Identifier: MIT
// Parts of dates and timestamps, their truncation to months and more, intervals added to them, and their
// differences, in blocks. A block with a date that date_lanes.h does not have goes to the functions for one row.
#include <algorithm>
#include <array>
#include <bit>

#include "date_lanes.h"
#include "kernels_ext.h"
#include "lane_status.h"
#include "temporal.h"
#include "time_zone.h"

namespace quixote::detail {
namespace {
// One row. The blocks below give the same, and leave to these what they cannot do.
// Count complete units since the epoch, then wrap into the clock field.
// Flooring first also handles partial units before 1970 and INT64_MIN.
// With `parts`, a second counts as so many, and the seconds of the minute are counted in them.
int64_t ClockPart(int64_t ticks, Op op, int64_t second, int64_t parts) {
  if (parts) {
    const auto minute = 60 * second, since = ticks - FloorQuotient(ticks, minute) * minute;
    return second < parts ? since * (parts / second) : since / (second / parts);
  }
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

// The start of the bucket of so many months. One begins in January 2000.
bool StartOfMonths(int64_t value, const Type& type, int64_t months, int64_t& output) {
  const auto ticks_per_day = TicksPerDay(type);
  const auto [year, month, day] = GregorianDate(FloorQuotient(value, ticks_per_day));
  const Int128 first = 12 * 2000 + FloorDiv128(12 * (Int128{year} - 2000) + month - 1, months) * months;
  const Int128 start_year = FloorDiv128(first, 12);
  const auto start = DaysFromCivil(start_year, static_cast<int64_t>(first - 12 * start_year) + 1, 1) * ticks_per_day;
  output = static_cast<int64_t>(start);
  return start >= (type == Type::Date32 ? INT32_MIN : INT64_MIN);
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

// How many ticks of the finer one of two units a tick of either type is.
std::pair<int64_t, int64_t> FinerTicks(const Type& a, const Type& b) {
  const auto second = [](const Type& type) { return type == Type::Date32 ? 1 : type.is_date() ? 1000 : TicksPerSecond(type.unit()); };
  const auto finer = std::max(second(a), second(b));
  const auto ticks = [&](const Type& type) { return type == Type::Date32 ? 86400 * finer : finer / second(type); };
  return {ticks(a), ticks(b)};
}

bool CalculateWide(const BoundExpr& expr, int64_t left, int64_t right, int64_t& output) {
  const auto [left_ticks, right_ticks] = FinerTicks(expr.left->type, expr.right->type);
  const auto a = Int128{left} * left_ticks, b = Int128{right} * right_ticks;
  Int128 result = 0;
  switch (static_cast<Op>(expr.value)) {
    case Op::Add: result = a + b; break;
    case Op::Subtract: result = a - b; break;
    case Op::Divide: output = std::bit_cast<int64_t>(static_cast<double>(a) / static_cast<double>(b)); return true;
    case Op::IntDivide: if (!b) return false; result = a / b; break;
    default: if (!b) return false; result = a % b; break;
  }
  output = static_cast<int64_t>(result);
  return output == result;
}

// `ticks` times `factor`, divided by `divisor`. What lies between two ticks is cut off, or `round`s to the nearest and the even one of
// two that are as near. False if it does not fit, or without a divisor.
bool ScaleTicks(int64_t ticks, Int128 factor, Int128 divisor, bool round, int64_t& output) {
  using UInt128 = unsigned __int128;
  if (!divisor) return false;
  const bool negative = (ticks < 0) != ((factor < 0) != (divisor < 0));
  const auto magnitude = [](Int128 value) { return value < 0 ? -static_cast<UInt128>(value) : static_cast<UInt128>(value); };
  const auto count = magnitude(ticks), times = magnitude(factor), by = magnitude(divisor);
  UInt128 whole, rest;
  if (times <= UINT64_MAX) {
    whole = count * times / by, rest = count * times % by;
  } else {
    // The product of a tick and a DECIMAL has up to 190 bits. So its quotient grows with each bit of the ticks, and the rest stays below
    // the divisor, which has 127 bits.
    const auto more = times % by;
    whole = rest = 0;
    for (int bit = 63; bit >= 0; --bit) {
      const bool set = count >> bit & 1;
      rest = 2 * rest;
      whole = 2 * whole + (rest >= by);
      if (rest >= by) rest -= by;
      if (set) rest += more;
      if (rest >= by) rest -= by, ++whole;
    }
    UInt128 large;
    if (__builtin_mul_overflow(count, times / by, &large) || __builtin_add_overflow(whole, large, &whole)) return false;
  }
  const auto most = static_cast<UInt128>(INT64_MAX) + negative;
  if (whole > most) return false;  // Before it is rounded, because the next number of 128 bits can be 0.
  if (round && (rest > by - rest || (rest == by - rest && whole % 2))) ++whole;
  if (whole > most) return false;
  output = static_cast<int64_t>(negative ? -whole : whole);
  return true;
}

// A length of time and a number that DOUBLE could not hold. A whole number cuts, as it does with other integers.
bool ScaleByNumber(const BoundExpr& expr, int64_t ticks, Int128 number, int64_t& output) {
  const auto& type = expr.right->type;
  const bool decimal = type.id() == TypeId::Decimal128;
  const auto one = decimal ? DecimalPower(type.scale()) : Int128{1};
  if (!decimal) number = static_cast<uint64_t>(number);  // A lane has its bits.
  return static_cast<Op>(expr.value) == Op::Multiply ? ScaleTicks(ticks, number, one, decimal, output) : ScaleTicks(ticks, one, number, decimal, output);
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
      output = ClockPart(left, expr.op, TicksPerSecond(type.unit()), expr.value);
      return true;
    case Op::DateTrunc: return TruncateDate(left, expr.type, static_cast<DateUnit>(expr.value), output);
    case Op::TimeBucket: return StartOfMonths(left, expr.type, -expr.value, output);
    case Op::DateAddInterval:
      return AddIntervalValue(left, type, expr.type, static_cast<IntervalUnit>(expr.value), right, output);
    case Op::DateDiff:
      return DiffTemporalValues(left, type, right, expr.right->type, static_cast<IntervalUnit>(expr.value), output);
    case Op::WideTicks: return CalculateWide(expr, left, right, output);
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
    case Op::LastDay:
      output = days + DaysInMonth(year, month) - day;
      return output <= INT32_MAX;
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
// Evaluates blocks of an expression.
class DateBlocks {
 public:
  DateBlocks(const BoundExpr& expr, const Vector& left, const Vector& right)
      : expr_(expr), left_(left), right_(right), left_days_(expr.left->type), right_days_(expr.right ? expr.right->type : Type::Date32) {}

  // False for a block that this cannot do. The rows in `outside` have no result yet.
  bool operator()(const LaneRows& rows, int64_t* to, Outside& outside) {
    switch (expr_.op) {
      case Op::Hour: case Op::Minute: case Op::Second: Clock(rows, to); return true;
      case Op::Epoch:
        LoadLanes(left_, rows, a_);
        ForAll(rows.count, [&, seconds = EpochOf(expr_.left->type)](uint64_t i) { to[i] = std::bit_cast<int64_t>(seconds(a_[i])); });
        return true;
      case Op::DateAddInterval: return static_cast<IntervalUnit>(expr_.value) <= IntervalUnit::Month ? AddMonths(rows, to, outside) : AddTicks(rows, to);
      case Op::TimeBucket: return StartBuckets(rows, to, outside);
      case Op::DateDiff: return static_cast<IntervalUnit>(expr_.value) <= IntervalUnit::Day ? DiffDates(rows, to, outside) : DiffTicks(rows, to);
      case Op::WideTicks: return AddTwoUnits(rows, to);
      default: break;
    }
    left_days_.Load(left_, rows, days_, a_, outside);
    if (outside.All(rows.count)) return true;
    DateParts(Part(), days_, rows.count, others_);
    if (expr_.op == Op::DateTrunc || expr_.op == Op::LastDay) ForAll(rows.count, [&, ticks = left_days_.ticks_per_day()](uint64_t i) { to[i] = (others_[i] + kLaneDay) * ticks; });
    else ForAll(rows.count, [&](uint64_t i) { to[i] = others_[i]; });
    return true;
  }

 private:
  DatePart Part() const {
    switch (expr_.op) {
      case Op::Year: return DatePart::Year;
      case Op::Quarter: return DatePart::Quarter;
      case Op::Month: return DatePart::Month;
      case Op::Week: return DatePart::Week;
      case Op::Day: return DatePart::Day;
      case Op::DayOfYear: return DatePart::DayOfYear;
      case Op::DayOfWeek: return DatePart::DayOfWeek;
      case Op::IsoDayOfWeek: return DatePart::IsoDayOfWeek;
      case Op::LastDay: return DatePart::MonthEnd;
      default: break;
    }
    const auto unit = static_cast<DateUnit>(expr_.value);
    return unit == DateUnit::Year ? DatePart::YearStart : unit == DateUnit::Quarter ? DatePart::QuarterStart : DatePart::MonthStart;
  }
  // The months in the unit of an interval.
  uint32_t Months() const {
    const auto unit = static_cast<IntervalUnit>(expr_.value);
    return unit == IntervalUnit::Year ? 12 : unit == IntervalUnit::Quarter ? 3 : 1;
  }

  void Clock(const LaneRows& rows, int64_t* to) {
    const auto second = TicksPerSecond(expr_.left->type.unit()), parts = expr_.value;
    const auto step = expr_.op == Op::Hour ? 3600 * second : expr_.op == Op::Minute ? 60 * second : second;
    // Milliseconds or microseconds are narrower than a second, or a tick is several of them.
    const auto width = !parts ? step : std::max<int64_t>(second / parts, 1);
    // First the ticks since the clock part was zero.
    const Reciprocal turn(static_cast<uint64_t>(step * (expr_.op == Op::Hour ? 24 : 60)));
    const auto since = [&](int64_t ticks) { return static_cast<uint64_t>(ticks) - static_cast<uint64_t>(turn.Floor(ticks)) * turn.divisor; };
    const auto* ticks = LanesOf(left_, rows, a_);
    if (width == 1) return ForAll(rows.count, [&, times = std::max<int64_t>(parts / second, 1)](uint64_t i) {
      to[i] = static_cast<int64_t>(since(ticks[i])) * times;
    });
    const Reciprocal unit(static_cast<uint64_t>(width));
    ForAll(rows.count, [&](uint64_t i) { to[i] = static_cast<int64_t>(unit.Quotient(since(ticks[i]))); });
  }

  bool AddMonths(const LaneRows& rows, int64_t* to, Outside& outside) {
    left_days_.Load(left_, rows, days_, a_, outside);
    if (outside.All(rows.count)) return true;
    LoadLanes(right_, rows, b_);
    DateParts(DatePart::MonthNumber, days_, rows.count, others_);
    uint32_t last = 0;
    ForAll(rows.count, [&, length = Months()](uint64_t i) {
      // A number that is too large for the range must not come back into it by overflow.
      const bool in_reach = static_cast<uint64_t>(b_[i]) + kLaneMonths <= 2 * kLaneMonths;
      const auto later = others_[i] + static_cast<uint64_t>(b_[i]) * length;
      others_[i] = in_reach & (later < kLaneMonths) ? static_cast<uint32_t>(later) : UINT32_MAX;
      last = std::max(last, others_[i]);
    });
    if (last >= kLaneMonths) outside.Collect(others_, rows.count, kLaneMonths);
    DateParts(DatePart::Day, days_, rows.count, more_);
    DaysInMonths(others_, more_, rows.count, days_);
    const auto into = TicksPerDay(expr_.type);
    ForAll(rows.count, [&](uint64_t i) { to[i] = (days_[i] + kLaneDay) * into; });
    if (left_days_.ticks_per_day() > 1) ForAll(rows.count, [&](uint64_t i) { to[i] += a_[i]; });
    return true;
  }

  bool StartBuckets(const LaneRows& rows, int64_t* to, Outside& outside) {
    const auto width = static_cast<uint64_t>(-expr_.value);
    if (width > kLaneMonths) return false;
    left_days_.Load(left_, rows, days_, a_, outside);
    if (outside.All(rows.count)) return true;
    DateParts(DatePart::MonthNumber, days_, rows.count, others_);
    // The first start of a bucket from 1900 on. The months before it are outside.
    const auto first = static_cast<uint32_t>(12 * (2000 - kLaneYear) % width);
    ForAll(rows.count, [&](uint64_t i) { others_[i] -= first; });
    outside.Collect(others_, rows.count, kLaneMonths);
    ForAll(rows.count, [&, turn = Reciprocal(width)](uint64_t i) {
      others_[i] = first + static_cast<uint32_t>(turn.Quotient(others_[i]) * width);
    });
    more_.fill(1);
    DaysInMonths(others_, more_, rows.count, days_);
    ForAll(rows.count, [&, ticks = left_days_.ticks_per_day()](uint64_t i) { to[i] = (days_[i] + kLaneDay) * ticks; });
    return true;
  }

  bool AddTicks(const LaneRows& rows, int64_t* to) {
    LoadLanes(left_, rows, a_);
    LoadLanes(right_, rows, b_);
    const auto scale = TicksIn(expr_.left->type, expr_.type), length = TicksIn(static_cast<IntervalUnit>(expr_.value), expr_.type);
    const bool narrow = expr_.type == Type::Date32;
    bool outside = false;
    ForAll(rows.count, [&](uint64_t i) {
      int64_t start, added;
      outside |= __builtin_mul_overflow(a_[i], scale, &start);
      outside |= __builtin_mul_overflow(b_[i], length, &added);
      outside |= __builtin_add_overflow(start, added, &to[i]);
      outside |= narrow & (to[i] != static_cast<int32_t>(to[i]));
    });
    return !outside;
  }

  bool DiffDates(const LaneRows& rows, int64_t* to, Outside& outside) {
    const auto unit = static_cast<IntervalUnit>(expr_.value);
    if (unit == IntervalUnit::Day || unit == IntervalUnit::Week) {
      LoadLanes(left_, rows, a_);
      LoadLanes(right_, rows, b_);
      // Days are far from overflow, but a row that is null or failed can have any number.
      ForAll(rows.count, [&](uint64_t i) {
        to[i] = static_cast<int64_t>(static_cast<uint64_t>(left_days_.DayOf(a_[i])) - static_cast<uint64_t>(right_days_.DayOf(b_[i])));
      });
      if (unit == IntervalUnit::Week) ForAll(rows.count, [&](uint64_t i) { to[i] /= 7; });
      return true;
    }
    left_days_.Load(left_, rows, days_, a_, outside);
    DateParts(DatePart::MonthNumber, days_, rows.count, others_);
    right_days_.Load(right_, rows, days_, a_, outside);
    DateParts(DatePart::MonthNumber, days_, rows.count, more_);
    ForAll(rows.count, [&, length = Months()](uint64_t i) {
      to[i] = static_cast<int32_t>(others_[i] / length - more_[i] / length);
    });
    return true;
  }

  // Both sides become whole units since 1970, rounded down.
  bool DiffTicks(const LaneRows& rows, int64_t* to) {
    LoadLanes(left_, rows, a_);
    LoadLanes(right_, rows, b_);
    if (!Units(expr_.left->type, rows.count, a_) || !Units(expr_.right->type, rows.count, b_)) return false;
    bool overflow = false;
    ForAll(rows.count, [&](uint64_t i) { overflow |= __builtin_sub_overflow(a_[i], b_[i], &to[i]); });
    return !overflow;
  }
  // Mostly both fit into the finer unit. If one does not, the rows are done one by one, as other operators are.
  bool AddTwoUnits(const LaneRows& rows, int64_t* to) {
    const auto op = static_cast<Op>(expr_.value);
    if (op != Op::Add && op != Op::Subtract) return false;
    LoadLanes(left_, rows, a_);
    LoadLanes(right_, rows, b_);
    const auto [left_ticks, right_ticks] = FinerTicks(expr_.left->type, expr_.right->type);
    bool overflow = false;
    const auto calculate = [&, x = left_ticks, y = right_ticks](const auto& both) {
      ForAll(rows.count, [&](uint64_t i) {
        int64_t a, b;
        overflow |= __builtin_mul_overflow(a_[i], x, &a);
        overflow |= __builtin_mul_overflow(b_[i], y, &b);
        overflow |= both(a, b, &to[i]);
      });
    };
    if (op == Op::Add) calculate([](int64_t a, int64_t b, int64_t* sum) { return __builtin_add_overflow(a, b, sum); });
    else calculate([](int64_t a, int64_t b, int64_t* difference) { return __builtin_sub_overflow(a, b, difference); });
    return !overflow;
  }
  bool Units(const Type& type, uint64_t count, LaneBlock& ticks) const {
    constexpr int64_t kPerDay[] = {24, 1440, 86400, 86400'000, 86400'000'000};
    const auto units = kPerDay[expr_.value - static_cast<int64_t>(IntervalUnit::Hour)], day = TicksPerDay(type);
    if (units >= day) {
      bool overflow = false;
      ForAll(count, [&](uint64_t i) { overflow |= __builtin_mul_overflow(ticks[i], units / day, &ticks[i]); });
      return !overflow;
    }
    const Reciprocal unit(static_cast<uint64_t>(day / units));
    ForAll(count, [&](uint64_t i) { ticks[i] = unit.Floor(ticks[i]); });
    return true;
  }

  const BoundExpr& expr_;
  const Vector& left_;
  const Vector& right_;
  const DaySplitter left_days_, right_days_;
  LaneBlock a_, b_;
  Days days_, others_, more_;
};

// From January 1901 through December 2100 the starts of successive years follow a four-year cycle. The omitted leap day
// in 2100 changes the start of 2101, which is outside this interval.
constexpr uint32_t kFirstCycleDay = static_cast<uint32_t>(-25202);  // 1901-01-01
constexpr uint32_t kCycleDays = 47847 + 25202;  // Ends at 2101-01-01, exclusive.

uint32_t CycleYear(uint32_t offset) { return 1901 + (4 * offset + 3) / 1461; }

int64_t YearOf(int64_t days) {
  if (days >= -25202 && days < 47847) return CycleYear(static_cast<uint32_t>(days) - kFirstCycleDay);
  return GregorianDate(days).year;
}

// The years of a DATE column without nulls. This takes less time than the blocks do, also with a few dates far away.
void YearsOfColumn(const Vector& dates, std::span<int64_t> years) {
  constexpr size_t kWidth = 16;
  size_t row = 0;
  for (; years.size() - row >= kWidth; row += kWidth) {
    std::array<uint32_t, kWidth> offsets;
    std::memcpy(offsets.data(), dates.values + (dates.offset + row) * sizeof(uint32_t), sizeof(offsets));
    uint32_t largest = 0;
    for (auto& offset : offsets) {
      offset -= kFirstCycleDay;
      largest = std::max(largest, offset);
    }
    if (largest < kCycleDays) {
      for (size_t i = 0; i < kWidth; ++i) years[row + i] = CycleYear(offsets[i]);
    } else {
      for (size_t i = 0; i < kWidth; ++i) years[row + i] = YearOf(LoadLane<int32_t>(dates, row + i));
    }
  }
  for (; row < years.size(); ++row) years[row] = YearOf(LoadLane<int32_t>(dates, row));
}

void EvaluateRow(const BoundExpr& expr, const Vector& left, const Vector& right, uint64_t row, LaneStatus& status, int64_t& to) {
  to = 0;
  if (!status.Needs(row)) return;
  const auto value = static_cast<int64_t>(ReadLane(left, row));
  const auto other = expr.right ? ReadLane(right, row) : 0;
  const bool number = expr.op == Op::WideTicks && (expr.right->type == Type::UInt64 || expr.right->type.id() == TypeId::Decimal128);
  if (!(number ? ScaleByNumber(expr, value, other, to) : DateValue(expr, value, static_cast<int64_t>(other), to))) status.Fail(row);
}
}  // namespace

// Op::AtTimeZone. Rows that follow each other mostly have one offset, so a block tries that of its first row, and only if
// it does not hold for all looks for that of each.
static void EvaluateTimeZone(const BoundExpr& expr, const Vector& left, const Vector& right, uint64_t count, Selection selection,
                             KernelScratch::Slot& out, Vector& result) {
  const auto& type = expr.left->type;
  const bool from_instant = !type.timezone().empty();
  const auto& offsets = from_instant ? expr.time_zone->at_instants() : expr.time_zone->at_local_times();
  const auto second = TicksPerSecond(type.unit());
  const Reciprocal seconds(static_cast<uint64_t>(std::max<int64_t>(second, 2)));
  const auto second_of = [&](int64_t ticks) { return second == 1 ? ticks : seconds.Floor(ticks); };
  const auto ticks_of = [&](int64_t offset) { return (from_instant ? offset : -offset) * second; };
  const auto rule = static_cast<InstantRule>(expr.value);
  const auto limit = [&](int64_t time) { return time <= INT64_MIN / second ? INT64_MIN : time >= INT64_MAX / second ? INT64_MAX : time * second; };
  // False if the result is out of range.
  const auto convert = [&](int64_t ticks, int64_t& to) {
    const auto time = second_of(ticks);
    if (rule == InstantRule::Sql) return !__builtin_add_overflow(ticks, ticks_of(offsets.At(time)), &to);
    const auto limits = expr.time_zone->LimitsAt(time, static_cast<uint64_t>(time) * static_cast<uint64_t>(second) == static_cast<uint64_t>(ticks), rule);
    const bool fits = !__builtin_add_overflow(ticks, ticks_of(limits.offset), &to);
    to = std::min(std::max(to, limit(limits.earliest)), limit(limits.latest));
    return fits;
  };
  LaneStatus status(left, right, count, true, out, result);
  LaneBlock values, space;
  const auto total = selection ? selection->size() : count;
  for (uint64_t at = 0; at < total; at += kLaneBlock) {
    const LaneRows rows{at, std::min(kLaneBlock, total - at), selection ? selection->data() + at : nullptr};
    status.Begin(rows);
    auto* const to = rows.selected ? values.data() : out.values.data() + at;
    const auto* const from = LanesOf(left, rows, space);
    const auto first = second_of(from[0]);
    const auto span = rule == InstantRule::Sql ? offsets.SpanAt(first) : expr.time_zone->PlainSpanAt(first);
    const auto begin = limit(span.begin), end = limit(span.end);
    const auto width = static_cast<uint64_t>(end) - static_cast<uint64_t>(begin);
    bool other = false;
    ForAll(rows.count, [&, add = ticks_of(span.offset)](uint64_t i) {
      other |= (static_cast<uint64_t>(from[i]) - static_cast<uint64_t>(begin) >= width) | __builtin_add_overflow(from[i], add, &to[i]);
    });
    if (other) ForAll(rows.count, [&](uint64_t i) {
      if (!convert(from[i], to[i]) && status.Needs(rows[i])) status.Fail(rows[i]);
    });
    if (rows.selected) ForAll(rows.count, [&](uint64_t i) { out.values[rows.selected[i]] = to[i]; });
  }
}

bool EvaluateDates(const BoundExpr& expr, const Vector& left, const Vector& right, uint64_t count, Selection selection,
                   KernelScratch::Slot& out, Vector& result) {
  switch (expr.op) {
    case Op::Year: case Op::Quarter: case Op::Month: case Op::Week: case Op::Day: case Op::DayOfYear: case Op::DayOfWeek:
    case Op::IsoDayOfWeek: case Op::Hour: case Op::Minute: case Op::Second: case Op::Epoch: case Op::LastDay:
    case Op::DateAddInterval: case Op::DateDiff: case Op::WideTicks: break;
    case Op::DateTrunc:
      // The other units have the same length everywhere.
      if (static_cast<DateUnit>(expr.value) <= DateUnit::Month) break;
      return false;
    case Op::TimeBucket:
      if (expr.value < 0) break;
      return false;
    case Op::AtTimeZone:
      out.values.resize(count);
      result = {.kind = Vector::Integers, .values = reinterpret_cast<const std::byte*>(out.values.data())};
      EvaluateTimeZone(expr, left, right, count, selection, out, result);
      return true;
    default: return false;
  }
  if (expr.op == Op::Year && left.kind == Vector::Integers32 && !left.validity && !left.errors && !selection) {
    out.values.resize(count);
    result = {.kind = Vector::Integers, .values = reinterpret_cast<const std::byte*>(out.values.data())};
    YearsOfColumn(left, out.values);
    return true;
  }
  LaneStatus status(left, right, count, expr.op == Op::DateTrunc || expr.op == Op::TimeBucket || expr.op == Op::LastDay || expr.op == Op::DateAddInterval || expr.op == Op::DateDiff || expr.op == Op::WideTicks, out, result);
  out.values.resize(count);
  result.kind = Vector::Integers;
  result.values = reinterpret_cast<const std::byte*>(out.values.data());
  DateBlocks evaluate(expr, left, right);
  LaneBlock values;
  Outside outside;
  const auto total = selection ? selection->size() : count;
  for (uint64_t at = 0; at < total; at += kLaneBlock) {
    const LaneRows rows{at, std::min(kLaneBlock, total - at), selection ? selection->data() + at : nullptr};
    status.Begin(rows);
    auto* const to = rows.selected ? values.data() : out.values.data() + at;
    outside.Clear();
    if (!evaluate(rows, to, outside)) ForAll(rows.count, [&](uint64_t i) { EvaluateRow(expr, left, right, rows[i], status, to[i]); });
    else if (expr.op == Op::Year && left.kind == Vector::Integers32) for (const auto i : outside.places()) to[i] = YearOf(LoadLane<int32_t>(left, rows[i]));
    else for (const auto i : outside.places()) EvaluateRow(expr, left, right, rows[i], status, to[i]);
    if (rows.selected) ForAll(rows.count, [&](uint64_t i) { out.values[rows.selected[i]] = to[i]; });
  }
  return true;
}
}  // namespace quixote::detail
