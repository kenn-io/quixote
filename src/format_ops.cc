// SPDX-License-Identifier: MIT
// Numbers, dates and timestamps as text, in blocks. The texts of a block go one after another into storage that has
// room for the longest ones, without a copy or an allocation for each row.
#include <algorithm>
#include <bit>
#include <string_view>

#include "cast_text.h"
#include "digits.h"
#include "kernels_ext.h"
#include "lane_status.h"
#include "month_table.h"
#include "temporal.h"
#include "time_format.h"

namespace quixote::detail {
namespace {
// Has all that any number, date or timestamp needs as text.
constexpr size_t kMostBytes = 64;

// "2024-01-31" for a year of four digits.
inline char* PutDate(char* at, uint64_t year, uint64_t month, uint64_t day) {
  const auto digits = DigitBytes(year * 10'000 + month * 100 + day) | kZeroDigits;
  PutWord(at, (digits & 0xffff'ffff) | uint64_t{'-'} << 32 | (digits >> 32 & 0xffff) << 40 | uint64_t{'-'} << 56);
  PutWord(at + 8, digits >> 48);
  return at + 10;
}

// "23:59:59"
inline char* PutTime(char* at, uint64_t second) {
  const auto digits = DigitBytes(second / 3600 * 10'000 + second / 60 % 60 * 100 + second % 60) | kZeroDigits;
  PutWord(at, (digits >> 16 & 0xffff) | uint64_t{':'} << 16 | (digits >> 32 & 0xffff) << 24 | uint64_t{':'} << 40 | digits >> 48 << 48);
  return at + 8;
}

// ".25" for the nanoseconds since a second, without zeros at the end. Nothing for none.
inline char* PutFraction(char* at, uint64_t nanos) {
  if (!nanos) return at;
  *at++ = '.';
  const auto digits = DigitBytes(nanos / 10);
  PutWord(at, digits | kZeroDigits);
  if (nanos % 10) {
    at[8] = static_cast<char>('0' + nanos % 10);
    return at + 9;
  }
  return at + 8 - std::countl_zero(digits) / 8;
}

class Texts {
 public:
  Texts(const BoundExpr& expr, const Vector& from, LaneStatus& status, KernelScratch::Slot& out)
      : expr_(expr), type_(expr.left->type), from_(from), status_(status), out_(out), days_of_(type_) {}

  void Block(const LaneRows& rows) {
    if (type_ == Type::Boolean) {
      return ForAll(rows.count, [&](uint64_t i) {
        if (status_.Needs(rows[i])) out_.strings[rows[i]] = ReadLane(from_, rows[i]) ? "true" : "false";
      });
    }
    if (expr_.op == Op::FormatDecimal) return Decimals(rows);
    LoadLanes(from_, rows, lanes_);
    if (expr_.op == Op::FormatFloat32) {
      if (type_ == Type::Float32) return Write(rows, kMostBytes, [&](char* at, uint64_t i) { return at + FormatFloat(Float32Value(lanes_[i]), at); });
      return Write(rows, kMostBytes, [&](char* at, uint64_t i) { return at + FormatFloat(std::bit_cast<double>(lanes_[i]), at); });
    }
    if (expr_.op == Op::FormatInteger) {
      // Up to 20 characters.
      if (type_.is_unsigned_integer()) return Write(rows, 20, [&](char* at, uint64_t i) { return PutNumber(at, static_cast<uint64_t>(lanes_[i])); });
      return Write(rows, 20, [&](char* at, uint64_t i) { return PutNumber(PutSign(at, lanes_[i]), Magnitude(lanes_[i])); });
    }
    Dates(rows);
  }

 private:
  static char* PutSign(char* at, int64_t value) {
    *at = '-';
    return at + (value < 0);
  }
  static uint64_t Magnitude(int64_t value) { return value < 0 ? -static_cast<uint64_t>(value) : static_cast<uint64_t>(value); }

  // Stores the text of each row, which `put` writes, before it returns the end. A text has up to `most` bytes, and
  // kDigitSlack more can change.
  template <class Put>
  void Write(const LaneRows& rows, size_t most, const Put& put) {
    auto texts = rows.count;
    if (!status_.NeedsAll()) {
      texts = 0;
      ForAll(rows.count, [&](uint64_t i) { texts += status_.Needs(rows[i]); });
    }
    const auto room = texts * most + kDigitSlack;
    char* const begin = out_.built.Allocate(room);
    auto* at = begin;
    const auto each = [&](const auto& needs) {
      ForAll(rows.count, [&](uint64_t i) {
        // A null has any number in storage, and leaves no text.
        const auto size = needs(i) ? static_cast<size_t>(put(at, i) - at) : 0;
        out_.strings[rows[i]] = {at, size};
        at += size;
      });
    };
    if (status_.NeedsAll()) each([](uint64_t) { return true; });
    else each([&](uint64_t i) { return status_.Needs(rows[i]); });
    out_.built.Return(static_cast<size_t>(begin + room - at));
  }

  void Decimals(const LaneRows& rows) {
    const auto scale = type_.scale();
    if (scale > 18 || !LoadDecimals(from_, rows, lanes_))
      return Write(rows, kMostBytes, [&](char* at, uint64_t i) { return at + FormatDecimal(ReadLane(from_, rows[i]), scale, at); });
    // Up to 19 digits, a sign, a point, and a zero before it.
    if (!scale) return Write(rows, 20, [&](char* at, uint64_t i) { return PutNumber(PutSign(at, lanes_[i]), Magnitude(lanes_[i])); });
    const Reciprocal power(static_cast<uint64_t>(DecimalPower(scale)));
    Write(rows, 22, [&](char* at, uint64_t i) {
      const auto magnitude = Magnitude(lanes_[i]), whole = power.Quotient(magnitude);
      at = PutNumber(PutSign(at, lanes_[i]), whole);
      *at++ = '.';
      PutDigits(at, magnitude - whole * power.divisor, scale);
      return at + scale;
    });
  }

  void Dates(const LaneRows& rows) {
    const bool formatted = expr_.op == Op::Strftime;
    const bool date = type_.is_date();
    const auto second = type_ == Type::Date32 ? 0 : date ? 1000 : TicksPerSecond(type_.unit());
    const Reciprocal seconds(static_cast<uint64_t>(std::max<int64_t>(second, 2)));
    // Splits the ticks since midnight.
    const auto split = [&](uint64_t ticks) {
      const auto whole = second > 1 ? seconds.Quotient(ticks) : ticks;
      const auto nanos = second > 1 ? (ticks - whole * seconds.divisor) * (1'000'000'000 / seconds.divisor) : 0;
      return std::pair{whole, nanos};
    };
    if (type_.is_time()) {
      const auto day = TicksPerDay(type_);
      return Write(rows, kMostBytes, [&](char* at, uint64_t i) {
        const auto ticks = static_cast<uint64_t>(lanes_[i]);
        if (ticks >= static_cast<uint64_t>(day)) return at + FormatTemporal(lanes_[i], type_, at);
        const auto [whole, nanos] = split(ticks);
        return PutFraction(PutTime(at, whole), nanos);
      });
    }
    const auto& since_1970 = days_of_(lanes_, rows.count, space_);
    // The first midnight can be out of range, but not the distance to it.
    const auto since_midnight = [&, day = static_cast<uint64_t>(days_of_.ticks())](uint64_t i) {
      return static_cast<uint64_t>(lanes_[i]) - static_cast<uint64_t>(since_1970[i]) * day;
    };
    const bool in_table = FindDays(since_1970, rows.count, days_);
    if (formatted) {
      const auto& format = *expr_.time_format;
      const bool with_zone = !type_.timezone().empty();
      return Write(rows, format.most_bytes(), [&](char* at, uint64_t i) {
        Moment moment{since_1970[i], 0, 0, 0, 0, 0};
        if (in_table) {
          const auto month = MonthOf(days_[i]);
          moment.year = kTableYear + month / 12;
          moment.month = static_cast<int>(month % 12 + 1);
          moment.day = static_cast<int>(days_[i] - kMonthTable.start[month] + 1);
        } else {
          const auto [year, month, day] = GregorianDate(since_1970[i]);
          moment.year = year;
          moment.month = static_cast<int>(month);
          moment.day = static_cast<int>(day);
        }
        if (second) {
          const auto [whole, nanos] = split(since_midnight(i));
          moment.second = static_cast<int64_t>(whole);
          moment.nanos = static_cast<int64_t>(nanos);
        }
        return format.Format(moment, with_zone, at);
      });
    }
    if (!in_table) return Write(rows, kMostBytes, [&](char* at, uint64_t i) { return at + FormatTemporal(lanes_[i], type_, at); });
    const auto put_date = [&](char* at, uint64_t i) {
      const auto month = MonthOf(days_[i]);
      return PutDate(at, kTableYear + month / 12, month % 12 + 1, days_[i] - kMonthTable.start[month] + 1);
    };
    if (date) return Write(rows, 10, put_date);
    const bool zone = !type_.timezone().empty();
    Write(rows, 32, [&](char* at, uint64_t i) {
      const auto [whole, nanos] = split(since_midnight(i));
      at = put_date(at, i);
      *at++ = ' ';
      at = PutFraction(PutTime(at, whole), nanos);
      if (zone) std::memcpy(at, "+00", 3);
      return at + (zone ? 3 : 0);
    });
  }

  const BoundExpr& expr_;
  const Type& type_;
  const Vector& from_;
  LaneStatus& status_;
  KernelScratch::Slot& out_;
  const DaysOf days_of_;
  LaneBlock lanes_, space_;
  Days days_;
};
}  // namespace

bool EvaluateFormat(const BoundExpr& expr, const Vector& from, uint64_t count, Selection selection, KernelScratch::Slot& out,
                    Vector& result) {
  switch (expr.op) {
    case Op::FormatInteger: case Op::FormatDecimal: case Op::FormatFloat32: case Op::FormatTemporal: case Op::Strftime: break;
    default: return false;
  }
  const Vector none;
  LaneStatus status(from, none, count, false, out, result);
  // Skipped rows must not keep views into a previous batch.
  out.strings.assign(count, std::string_view{});
  result.strings = out.strings.data();
  out.ResetBuilt();
  Texts texts(expr, from, status, out);
  const auto total = selection ? selection->size() : count;
  for (uint64_t at = 0; at < total; at += kLaneBlock) {
    const LaneRows rows{at, std::min(kLaneBlock, total - at), selection ? selection->data() + at : nullptr};
    status.Begin(rows);
    texts.Block(rows);
  }
  return true;
}
}  // namespace quixote::detail
