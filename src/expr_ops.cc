// SPDX-License-Identifier: MIT
#include "temporal.h"
#include "time_format.h"
#include "cast_text.h"
#include "utf8_check.h"
#include "collected.h"
#include "kernels_ext.h"
#include "regex_engine.h"
#include "runtime.h"
#include "digest.h"
#include "string_ops.h"
#include "vendor/arrow/bit_util.h"
#include <algorithm>
#include <charconv>
#include <cerrno>
#include <cstdlib>
#include <numbers>
#include "c_locale.h"

namespace quixote::detail {
namespace {
bool Valid(const Vector& v, size_t row) {
  return !v.validity || bits::GetBit(v.validity, v.offset + row);
}
bool Failed(const Vector& v, size_t row) {
  return v.errors && bits::GetBit(v.errors, row);
}

// Arrow strings need not have a terminating NUL. Reuse budgeted storage for
// the C parser and keep decimal punctuation independent of the process locale.
// In SQL mode (DuckDB semantics), overflow produces +/-inf and C99 hex floats
// are rejected.
template <typename Float>
bool ParseFloat(std::string_view text, std::pmr::string& scratch, Float& value, bool sql_mode) {
  const auto& numeric = CNumericLocale::Get();
  constexpr std::string_view spaces = " \t\n\r\v\f";
  const auto first = text.find_first_not_of(spaces);
  if (first == text.npos) return false;
  const auto last = text.find_last_not_of(spaces);
  const auto trimmed = text.substr(first, last - first + 1);
  if (sql_mode) {
    const size_t start = (!trimmed.empty() && (trimmed[0] == '+' || trimmed[0] == '-')) ? 1 : 0;
    if (trimmed.size() >= start + 2 && trimmed[start] == '0' &&
        (trimmed[start + 1] == 'x' || trimmed[start + 1] == 'X')) {
      return false;
    }
  }
  scratch.assign(trimmed);
  char* end;
  errno = 0;
  if constexpr (std::is_same_v<Float, float>) value = numeric.ToFloat(scratch.c_str(), &end);
  else value = numeric.ToDouble(scratch.c_str(), &end);
  return end == scratch.data() + scratch.size() && (sql_mode || !(errno == ERANGE && std::isinf(value)));
}

// Changes the letters of eight, four or one bytes at once, and collects the bits of all bytes in `all`. The high bit of
// a byte in `letters` says whether it reaches `first`, and is not past the last letter.
template <class Word>
[[gnu::always_inline]] inline void ChangeAsciiWord(const char* from, char* to, uint64_t first, uint64_t& all) {
  constexpr auto kOnes = static_cast<Word>(0x0101010101010101);
  Word word;
  std::memcpy(&word, from, sizeof(word));
  all |= word;
  const auto low = static_cast<Word>(word & static_cast<Word>(kOnes * 0x7f));
  const auto letters = static_cast<Word>((low + kOnes * (0x80 - first)) ^ (low + kOnes * (0x80 - 26 - first)));
  word ^= static_cast<Word>((letters & static_cast<Word>(kOnes * 0x80)) >> 2);
  std::memcpy(to, &word, sizeof(word));
}

// The same for sixteen bytes. `seen` stays in a register of its own, so that a long loop does not wait for it.
using AsciiBlock = unsigned char __attribute__((vector_size(16)));
[[gnu::always_inline]] inline void ChangeAsciiBlock(const char* from, char* to, unsigned char first, AsciiBlock& seen) {
  AsciiBlock block;
  std::memcpy(&block, from, sizeof(block));
  seen |= block;
  block ^= reinterpret_cast<AsciiBlock>(block - first < 26) & 32;
  std::memcpy(to, &block, sizeof(block));
}

// Returns whether the text is ASCII. If not, the result is of no use. EvaluateExprOp is so large that any change to it
// could make this loop a call for each row.
[[gnu::always_inline]] inline bool ChangeAsciiCase(std::string_view text, char* dst, bool lower) {
  const unsigned char first = lower ? 'A' : 'a';
  const auto* const from = text.data();
  const auto size = text.size();
  uint64_t all = 0;
  size_t i = 0;
  if (size >= 16) {
    AsciiBlock seen{};
    for (size_t block = 0; block + 16 < size; block += 16) ChangeAsciiBlock(from + block, dst + block, first, seen);
    // The last block overlaps the one before it.
    ChangeAsciiBlock(from + size - 16, dst + size - 16, first, seen);
    i = size;
    const auto words = std::bit_cast<std::array<uint64_t, 2>>(seen);
    all = words[0] | words[1];
  }
  // The last word overlaps the one before it.
  const auto rest = [&]<class Word>(Word) {
    const auto last = size - sizeof(Word);
    ChangeAsciiWord<Word>(from + i, dst + i, first, all);
    ChangeAsciiWord<Word>(from + last, dst + last, first, all);
  };
  if (size - i >= 8) {
    rest(uint64_t{});
  } else if (size - i >= 4) {
    rest(uint32_t{});
  } else {
    for (; i < size; ++i) ChangeAsciiWord<uint8_t>(from + i, dst + i, first, all);
  }
  return !(all & 0x8080808080808080);
}

[[gnu::noinline]] std::string_view OtherCase(std::string_view text, bool lower, BuiltText& built) {
  const auto room = LetterCaseRoom(text.size());
  auto* const value = built.Allocate(room);
  const auto size = ChangeLetterCase(text, value, lower);
  built.Return(room - size);
  return {value, size};
}

// ReplaceText points here if the result would be longer than `max_bytes`. An optional would not fit into registers.
constexpr char kTooLong = 0;

std::string_view ReplaceText(std::string_view text, std::string_view needle, std::string_view replacement,
                             bool stable_input, size_t max_bytes, LiteralSearch search, KernelScratch::Slot& out) {
  auto find = [&](std::string_view input) {
    if (input.size() < needle.size()) return input.npos;
    return needle.size() == 1 ? input.find(needle.front()) : search(input, needle);
  };
  const auto fits = [&](size_t size, size_t extra) { return size <= max_bytes && extra <= max_bytes - size; };
  const auto pos = needle.empty() ? text.npos : find(text);
  if (pos == text.npos) {
    if (!fits(text.size(), 0)) return {&kTooLong, 0};
    // A sibling can reuse a computed child's scratch, but columns and literals stay live.
    return stable_input ? text : out.built.Copy(text);
  }

  auto tail = text.substr(pos + needle.size());
  auto next = find(tail);
  if (next == text.npos) {
    // One match gives the exact output size without a temporary string.
    const size_t kept = text.size() - needle.size();
    if (!fits(kept, replacement.size())) return {&kTooLong, 0};
    const size_t size = kept + replacement.size();
    if (!size) return {};
    auto* dst = out.built.Allocate(size);
    if (pos) std::memcpy(dst, text.data(), pos);
    if (!replacement.empty()) std::memcpy(dst + pos, replacement.data(), replacement.size());
    if (!tail.empty()) std::memcpy(dst + pos + replacement.size(), tail.data(), tail.size());
    return {dst, size};
  }

  auto& value = out.building;
  value.clear();
  const auto append = [&](std::string_view bytes) {
    if (!fits(value.size(), bytes.size())) return false;
    value.append(bytes);
    return true;
  };
  bool whole = append(text.substr(0, pos)) && append(replacement);
  while (whole && next != tail.npos) {
    whole = append(tail.substr(0, next)) && append(replacement);
    tail.remove_prefix(next + needle.size());
    next = find(tail);
  }
  if (whole && append(tail)) return out.built.Copy(value);
  value.clear();
  value.shrink_to_fit();  // It can have two gigabytes here.
  return {&kTooLong, 0};
}

// For four to eight bytes two (possibly overlapping) loads cover the value.
uint64_t ShortWord(std::string_view text) {
  uint32_t head, tail;
  std::memcpy(&head, text.data(), 4);
  std::memcpy(&tail, text.data() + text.size() - 4, 4);
  return (uint64_t(head) << 32) | tail;
}

struct ShortStringSet {
  std::array<uint64_t, 4> words{};
  std::array<unsigned, 4> lengths{};
  std::array<uint32_t, 8> small{};

  // The leading one keeps empty strings and leading zero bytes distinct,
  // and leaves zero free for unused entries.
  static uint32_t Pack(std::string_view text) {
    uint32_t key = 1;
    for (unsigned char byte : text) key = (key << 8) | byte;
    return key;
  }

  explicit ShortStringSet(const BoundExpr& expr) {
    if (expr.op != Op::IsIn || !expr.left->type.has_byte_offsets()) return;
    const auto& strings = expr.membership->strings;
    if (strings.size() <= small.size() && std::ranges::all_of(strings, [](const auto& s) {
          return s.size() <= 3;
        })) {
      std::ranges::transform(strings, small.begin(), Pack);
      return;
    }
    if (strings.size() > words.size() || !std::ranges::all_of(strings, [](const auto& s) {
          return s.size() >= 4 && s.size() <= 8;
        })) return;
    for (size_t i = 0; i < strings.size(); ++i) {
      words[i] = ShortWord(strings[i]);
      lengths[i] = strings[i].size();
    }
  }

  bool Contains(std::string_view text, const InList& list) const {
    if (small[0]) {
      if (text.size() > 3) return false;
      const auto key = Pack(text);
      unsigned match = 0;
      for (auto word : small) match |= key == word;
      return match != 0;
    }
    if (!lengths[0]) return std::ranges::binary_search(list.strings, text);
    if (text.size() < 4 || text.size() > 8) return false;
    const auto word = ShortWord(text);
    for (size_t i = 0; i < words.size(); ++i)
      if (lengths[i] == text.size() && words[i] == word) return true;
    return false;
  }
};

constexpr int64_t day_us = 86400LL * 1000000;

// Buckets of one width, counted from Monday, 3 January 2000, so that weeks start on a Monday.
struct FixedBuckets {
  int64_t width, first;  // In ticks of the type. `first` is the first start from zero on.

  // No step leaves the range, but a start before the first value of the type wraps to a later one.
  int64_t Start(int64_t value) const {
    auto above = value % width;
    above += above < 0 ? width : 0;
    above -= first;
    above += above < 0 ? width : 0;
    return static_cast<int64_t>(static_cast<uint64_t>(value) - static_cast<uint64_t>(above));
  }
};

// Nothing for units of months, which differ in length.
std::optional<FixedBuckets> BucketsOf(const BoundExpr& expr) {
  if (expr.op != Op::TimeBucket && expr.op != Op::DateTrunc) return {};
  const int64_t day = TicksPerDay(expr.type);
  int64_t width = expr.value;
  if (width < 0) return {};
  if (expr.op == Op::DateTrunc) {
    switch (static_cast<DateUnit>(expr.value)) {
      case DateUnit::Week: width = 7 * day; break;
      case DateUnit::Day: width = day; break;
      case DateUnit::Hour: width = day / 24; break;
      case DateUnit::Minute: width = day / 1440; break;
      case DateUnit::Second: width = day / 86400; break;
      default: return {};
    }
  }
  constexpr int64_t kMonday = 10959;
  return FixedBuckets{width, kMonday * day % width};
}

// Whether the bucket of `value` starts before the first value of the type.
bool StartsTooEarly(int64_t start, int64_t value, bool date32) {
  return start > value || (date32 && start < INT32_MIN);
}

double ToDouble(Int128 v, Type t) {
  if (t.is_floating()) return FloatValue(v, t);
  return DecimalToFloat64(v, t.id() == TypeId::Decimal128 ? t.scale() : 0);
}

}

// The starts of the buckets for values of type T in memory. A computed date has 64 bits there.
template <class T>
[[gnu::noinline]] void StartBuckets(const FixedBuckets& buckets, const Vector& left, uint64_t count, Selection selection,
                                    bool date32, KernelScratch::Slot& out, Vector& result) {
  const auto each = [&](auto visit) {
    if (selection) for (const size_t row : *selection) visit(row);
    else for (size_t row = 0; row < count; ++row) visit(row);
  };
  bool early = false;  // Also for what lies below a null.
  each([&](size_t row) {
    const int64_t value = LoadLane<T>(left, row), start = buckets.Start(value);
    early |= StartsTooEarly(start, value, date32);
    out.values[row] = start;
  });
  if (!left.validity && !early) return;
  if (left.validity) {
    out.validity.assign((count + 7) / 8, 0);
    result.validity = out.validity.data();
  }
  if (early) out.errors.assign((count + 7) / 8, 0);
  each([&](size_t row) {
    if (!Valid(left, row)) return;
    if (left.validity) bits::SetBitTo(out.validity.data(), row, true);
    if (!early || !StartsTooEarly(out.values[row], LoadLane<T>(left, row), date32)) return;
    bits::SetBitTo(out.errors.data(), row, true);
    result.errors = out.errors.data();
  });
}

namespace {
// Whether two numbers of which one is a floating-point number, or two points in time, are equal, whatever their types
// are. The numbers are compared as DOUBLE, as = does it.
bool SameValue(Int128 a, const Type& a_type, Int128 b, const Type& b_type) {
  if (a_type.is_floating() || b_type.is_floating()) {
    const auto number = [](Int128 lane, const Type& type) {
      if (type.is_floating()) return FloatValue(lane, type);
      Int128 converted = 0;
      ConvertNumeric(lane, type, Type::Float64, converted);
      return FloatValue(converted, Type::Float64);
    };
    return !FloatCompare(number(a, a_type), number(b, b_type));
  }
  const auto nanos = [](Int128 ticks, const Type& type) {
    if (type == Type::Date32) return ticks * 86'400 * 1'000'000'000;
    return ticks * (1'000'000'000 / (type.is_date() ? 1000 : TicksPerSecond(type.unit())));
  };
  return a_type == b_type ? a == b : nanos(a, a_type) == nanos(b, b_type);
}

// NULLIF, BETWEEN, GREATEST and LEAST go row by row if EvaluateChoice does not know their types. Each has a loop of its own.
// In that of the other functions, how fast they are depended on what else a compiler had to place there.

// The texts of a vector where they are not null.
class Texts {
 public:
  explicit Texts(const Vector& from) : views_(from.strings), literal_(from.string_literal) {
    if (views_ || !from.string_column) return;
    width_ = from.string_column->offset_width;
    offsets_ = from.string_column->offsets.data() + from.offset * width_;
    bytes_ = reinterpret_cast<const char*>(from.string_column->values.data());
  }
  std::string_view operator()(size_t row) const {
    if (views_) return views_[row];
    if (!offsets_) return literal_;
    const auto first = StringOffset(offsets_, row, width_), last = StringOffset(offsets_, row + 1, width_);
    return first == last ? std::string_view{} : std::string_view(bytes_ + first, static_cast<size_t>(last - first));
  }

 private:
  const std::string_view* views_;
  const std::byte* offsets_ = nullptr;
  const char* bytes_ = nullptr;
  uint8_t width_ = 4;
  std::string_view literal_;
};

// Calls compute(row, valid, failed) for each row, which sets both, and stores them.
template <class Compute>
void ComputeRows(const BoundExpr& expr, uint64_t count, const Selection& selection, KernelScratch::Slot& out, Vector& result, const Compute& compute) {
  if (expr.nullable) {
    out.validity.assign((count + 7) / 8, 0);
    result.validity = out.validity.data();
  }
  out.errors.assign((count + 7) / 8, 0);
  for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
    const auto row = selection ? (*selection)[j] : j;
    bool valid = false, failed = false;
    compute(row, valid, failed);
    if (failed) {
      bits::SetBitTo(out.errors.data(), row, true);
      result.errors = out.errors.data();
    }
    if (result.validity) bits::SetBitTo(out.validity.data(), row, valid || failed);
  }
}

void NullIfByRow(const BoundExpr& expr, const Vector& left, const Vector& right, uint64_t count, const Selection& selection,
                 KernelScratch::Slot& out, Vector& result) {
  // Calls equal(row) where neither side is null, and keep(row) for the rows that keep their value.
  const auto run = [&](const auto& equal, const auto& keep) {
    ComputeRows(expr, count, selection, out, result, [&](size_t row, bool& valid, bool& failed) {
      valid = Valid(left, row);
      failed = Failed(left, row);
      if (valid && Valid(right, row)) {
        failed |= Failed(right, row);
        if (!failed) valid = !equal(row);
      }
      if (valid && !failed) failed = !keep(row);
    });
  };
  const auto &a = expr.left->type, &b = expr.right->type;
  if (a.has_byte_offsets()) {
    const Texts texts(left), others(right);
    return run([&](size_t row) { return texts(row) == others(row); }, [&](size_t row) { out.strings[row] = texts(row); return true; });
  }
  const bool decimal = expr.type.id() == TypeId::Decimal128;
  // The digits after the point of a whole number or a decimal, and -1 for other types.
  const auto digits = [](const Type& type) { return type.id() == TypeId::Decimal128 ? type.scale() : type.integer_bits() ? 0 : -1; };
  const int a_digits = digits(a), b_digits = digits(b);
  run([&](size_t row) {
    const auto x = ReadLane(left, row), y = ReadLane(right, row);
    return a_digits >= 0 && b_digits >= 0 ? !CompareDecimal(x, a_digits, y, b_digits) : SameValue(x, a, y, b);
  }, [&](size_t row) {
    const auto x = ReadLane(left, row);
    if (!decimal) out.values[row] = static_cast<int64_t>(x);
    else if (a == expr.type) out.decimals[row] = x;  // Also one that is larger than its type.
    else return ConvertNumeric(x, a, expr.type, out.decimals[row]);
    return true;
  });
}

// Of two texts. The other types are compared in blocks.
void GreatestByRow(const BoundExpr& expr, const Vector& left, const Vector& right, uint64_t count, const Selection& selection,
                   KernelScratch::Slot& out, Vector& result) {
  const Texts texts(left), others(right);
  ComputeRows(expr, count, selection, out, result, [&, greatest = expr.op == Op::Greatest](size_t row, bool& valid, bool& failed) {
    failed = Failed(left, row) || Failed(right, row);
    const bool first = Valid(left, row), second = Valid(right, row);
    valid = first || second;
    if (!valid || failed) return;
    const auto a = first ? texts(row) : std::string_view{}, b = second ? others(row) : std::string_view{};
    const int cmp = first && second ? a.compare(b) : first ? 0 : greatest ? -1 : 1;
    out.strings[row] = (greatest ? cmp >= 0 : cmp <= 0) ? a : b;
  });
}

// (value >= low) AND (value <= high) under the rules for errors and nulls: a null, but not an error, hides the error of the
// other side in its comparison. An error in a comparison that is left fails the row. compare(upper, row) has the sign of the
// value against a bound. Not inline, so that the loop of one type is the same whatever else is around it.
template <class Compare>
[[gnu::noinline]] void BetweenByRow(const BoundExpr& expr, const Vector& value, const Vector& low, const Vector& high, uint64_t count,
                                    const Selection& selection, KernelScratch::Slot& out, Vector& result, const Compare& compare) {
  struct Truth { bool valid, value, failed; };
  ComputeRows(expr, count, selection, out, result, [&](size_t row, bool& valid, bool& failed) {
    const bool value_failed = Failed(value, row), value_null = !value_failed && !Valid(value, row);
    const auto test = [&](const Vector& bound, bool at_least) -> Truth {
      const bool bound_failed = Failed(bound, row);
      if (value_null || (!bound_failed && !Valid(bound, row))) return {false, false, false};
      if (value_failed || bound_failed) return {false, false, true};
      const int cmp = compare(&bound == &high, row);
      return {true, at_least ? cmp >= 0 : cmp <= 0, false};
    };
    const auto within = [&](const Vector& from, const Vector& to) -> Truth {
      const auto a = test(from, true), b = test(to, false);
      if (a.failed || b.failed) return {false, false, true};
      return {(a.valid && b.valid) || (a.valid && !a.value) || (b.valid && !b.value), a.value && b.value, false};
    };
    auto truth = within(low, high);
    if (expr.value) {  // SYMMETRIC
      const auto other = within(high, low);
      if (truth.failed || other.failed) truth = {false, false, true};
      else truth = {(truth.valid && other.valid) || (truth.valid && truth.value) || (other.valid && other.value), truth.value || other.value, false};
    }
    failed = truth.failed;
    valid = truth.valid;
    out.values[row] = truth.value;
  });
}

void BetweenByRow(const BoundExpr& expr, const Vector& value, const Vector& low, const Vector& high, uint64_t count,
                  const Selection& selection, KernelScratch::Slot& out, Vector& result) {
  const auto run = [&](const auto& compare) { BetweenByRow(expr, value, low, high, count, selection, out, result, compare); };
  const auto &type = expr.left->type, &low_type = expr.right->type, &high_type = expr.otherwise->type;
  const auto sign = [](const auto& a, const auto& b) { return (a > b) - (a < b); };
  const auto lane = [&](bool upper, size_t row) { return ReadLane(upper ? high : low, row); };
  if (type.has_byte_offsets()) {
    const Texts texts(value), lows(low), highs(high);
    return run([&](bool upper, size_t row) { const int cmp = texts(row).compare(upper ? highs(row) : lows(row)); return sign(cmp, 0); });
  }
  if (type.is_floating())
    return run([&](bool upper, size_t row) { return FloatCompare(FloatValue(ReadLane(value, row), type), FloatValue(lane(upper, row), upper ? high_type : low_type)); });
  if (type.id() == TypeId::Decimal128)
    return run([&, scale = type.scale(), low_scale = low_type.scale(), high_scale = high_type.scale()](bool upper, size_t row) {
      return CompareDecimal(ReadLane(value, row), scale, lane(upper, row), upper ? high_scale : low_scale);
    });
  run([&](bool upper, size_t row) { return sign(ReadLane(value, row), lane(upper, row)); });
}
}  // namespace

Vector EvaluateExprOp(const BoundExpr& expr, const Vector& left, const Vector& right,
                      const Vector& other, uint64_t count, Selection selection, KernelScratch::Slot& out,
                      const QueryState* query) {
  // A non-null input column wins every row and outlives this expression.
  // Computed vectors may point into slots reused by the next sibling.
  if (expr.op == Op::Coalesce && expr.left->op == Op::Column && !left.validity) return left;
  if (Vector done; EvaluateMath(expr, left, right, count, selection, out, done) ||
                   EvaluateDates(expr, left, right, count, selection, out, done) ||
                   EvaluateFormat(expr, left, count, selection, out, done) ||
                   EvaluateLengths(expr, left, count, selection, out, done)) return done;
  const bool decimal = expr.type.id() == TypeId::Decimal128;
  const bool string = expr.type.has_byte_offsets();
  Vector result;
  if (EvaluateChoice(expr, left, right, other, count, selection, out, result)) return result;
  if (string) {
    // Skipped lanes must not retain views into a previous batch.
    out.strings.assign(count, std::string_view{});
    result.strings = out.strings.data();
    if (OwnsStringBytes(expr.op)) out.ResetBuilt();
  } else if (decimal) {
    out.decimals.resize(count);
    result.kind = Vector::Decimal128;
    result.values = reinterpret_cast<const std::byte*>(out.decimals.data());
  } else {
    out.values.resize(count);
    result.kind = expr.type == Type::UInt64 ? Vector::UInt64 : Vector::Integers;
    result.values = reinterpret_cast<const std::byte*>(out.values.data());
  }
  if (expr.op == Op::NullIf || expr.op == Op::Between || expr.op == Op::Greatest || expr.op == Op::Least) {
    if (expr.op == Op::NullIf) NullIfByRow(expr, left, right, count, selection, out, result);
    else if (expr.op != Op::Between) GreatestByRow(expr, left, right, count, selection, out, result);
    else if (!EvaluateBetween(expr, left, right, other, count, selection, out, result))
      BetweenByRow(expr, left, right, other, count, selection, out, result);
    return result;
  }
  const auto buckets = BucketsOf(expr);
  if (buckets && !left.errors && (left.kind == Vector::Integers || left.kind == Vector::Integers32)) {
    const bool date32 = expr.type == Type::Date32;
    left.kind == Vector::Integers ? StartBuckets<int64_t>(*buckets, left, count, selection, date32, out, result)
                                  : StartBuckets<int32_t>(*buckets, left, count, selection, date32, out, result);
    return result;
  }
  // Borrow physical string buffers once. Arrow inputs can have unaligned
  // offsets and sliced validity. Call this only after checking the lane.
  const auto* offsets = left.string_column ? left.string_column->offsets.data() : nullptr;
  const auto* bytes = left.string_column ? left.string_column->values.data() : nullptr;
  const size_t max_bytes = expr.type.offset_width() == 8 ? INT64_MAX : INT32_MAX;
  auto text_at = [&](size_t row) -> std::string_view {
    if (!offsets || left.string_column->offset_width == 8) return *ReadString(left, row);
    int32_t bounds[2];
    std::memcpy(bounds, offsets + (left.offset + row) * sizeof(int32_t), sizeof(bounds));
    if (bounds[0] == bounds[1]) return {};
    return {reinterpret_cast<const char*>(bytes) + bounds[0], size_t(bounds[1] - bounds[0])};
  };
  // A column outlives this evaluation. Computed strings may be recycled
  // as soon as a sibling expression starts using the same scratch slots.
  if (expr.op == Op::RegexpReplace && left.string_column && !left.errors &&
      left.string_column->offset_width <= expr.type.offset_width()) {
    if (auto rewrite = BorrowedRewrite(*expr.regex)) {
      if (left.validity) {
        out.validity.assign((count + 7) / 8, 0);
        result.validity = out.validity.data();
      }
      for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
        const auto row = selection ? (*selection)[j] : j;
        if (left.validity) {
          if (!Valid(left, row)) continue;
          bits::SetBitTo(out.validity.data(), row, true);
        }
        out.strings[row] = rewrite(*expr.regex, text_at(row));
      }
      return result;
    }
  }
  if (expr.nullable) {
    out.validity.assign((count + 7) / 8, 0);
    result.validity = out.validity.data();
  }
  if (ReadsCollected(expr.op)) {
    EvaluateCollected(expr, left, count, selection, out, query);
    return result;
  }
  const bool can_fail = decimal || CanFailOnARow(expr.op) || left.errors || right.errors || other.errors;
  if (can_fail) out.errors.assign((count + 7) / 8, 0);
  const bool has_nulls = expr.nullable && (left.validity || right.validity);
  if (bool failed = false; EvaluateNumbers(expr, left, right, count, selection, out.values.data(),
                                            has_nulls ? out.validity.data() : nullptr,
                                            CanFailOnARow(expr.op) ? out.errors.data() : nullptr, failed)) {
    if (!has_nulls) result.validity = nullptr;
    if (failed) result.errors = out.errors.data();
    return result;
  }
  std::optional<RegexMatcher> regex;
  if (expr.regex) regex.emplace(*expr.regex, out.values.get_allocator().resource(), query ? query->TableOf(expr.regex) : nullptr);
  const ShortStringSet short_set(expr);
  // Keep the origin and differences wide enough for both signed and unsigned
  // 64-bit keys. Only the final bit index is restricted to the word.
  Int128 first_integer = 0;
  uint64_t integer_mask = 0;
  if (expr.op == Op::IsIn && !expr.membership->integers.empty()) {
    const auto& integers = expr.membership->integers;
    first_integer = integers.front();
    if (integers.size() <= 64 && integers.back() - first_integer < 64) {
      for (auto n : integers) integer_mask |= uint64_t{1} << (n - first_integer);
    }
  }
  const auto search = NativeByteSearch();
  const auto count_utf8 = expr.op == Op::Strpos ? NativeUtf8Counter() : nullptr;
  const bool ignore_case = expr.op == Op::Like && expr.value;
  const auto any_case_search = ignore_case ? NativeLiteralSearch(true) : nullptr;
  const auto literals = expr.op == Op::Like ? LikeLiterals::Parse(expr.text, ignore_case) : LikeLiterals{};
  const auto literal_search = !literals.first.empty() || expr.op == Op::Strpos || expr.op == Op::Replace
                                  ? NativeLiteralSearch() : nullptr;
  for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
    const auto row = selection ? (*selection)[j] : j;
    bool valid = Valid(left, row);
    bool failed = Failed(left, row);
    if (expr.right) {
      valid = valid && Valid(right, row);
      failed = valid && (failed || Failed(right, row));
    }
    if (expr.otherwise) {
      valid = valid && Valid(other, row);
      failed = valid && (failed || Failed(other, row));
    }
    if (valid && !failed) {
      switch (expr.op) {
        case Op::ParseInteger: {
          if (expr.value & kCastOfSql) {
            Int128 n = 0;
            failed = !ParseSqlInteger(text_at(row), expr.type, n);
            if (!failed) out.values[row] = static_cast<int64_t>(n);
          } else {
            auto text = TrimSpaces(text_at(row), true, true);
            const bool minus = text.starts_with('-');
            if (minus || text.starts_with('+')) text.remove_prefix(1);
            uint64_t magnitude = 0;
            failed = text.empty();
            if (!failed) {
              const auto end = text.data() + text.size();
              const auto parsed = std::from_chars(text.data(), end, magnitude);
              const Int128 n = minus ? -Int128(magnitude) : Int128(magnitude);
              failed = parsed.ec != std::errc{} || parsed.ptr != end || !FitsInteger(n, expr.type);
              if (!failed) out.values[row] = static_cast<int64_t>(n);
            }
          }
          if (failed && (expr.value & kCastTries)) {
            failed = false;
            valid = false;
          }
          break;
        }
        case Op::ParseDecimal:
          failed = !ParseSqlDecimal(text_at(row), expr.type, !(expr.value & kCastTruncates), out.decimals[row]);
          if (failed && (expr.value & kCastTries)) failed = valid = false;
          break;
        case Op::ParseBlob: {
          const auto text = text_at(row);
          const auto size = ParsedBlobSize(text);
          failed = !size || *size > max_bytes;
          if (!failed) {
            char* dst = out.built.Allocate(*size);
            ParseBlob(text, dst);
            out.strings[row] = {dst, *size};
          }
          if (failed && (expr.value & kCastTries)) failed = valid = false;
          break;
        }
        case Op::FormatBlob: {
          const auto bytes = text_at(row);
          const auto size = FormattedBlobSize(bytes);
          failed = size > max_bytes;
          if (!failed) {
            char* dst = out.built.Allocate(size);
            FormatBlob(bytes, dst);
            out.strings[row] = {dst, size};
          }
          if (failed && (expr.value & kCastTries)) failed = valid = false;
          break;
        }
        case Op::DecodeUtf8: {
          const auto bytes = text_at(row);
          failed = bytes.size() > max_bytes || !ValidUtf8(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size());
          if (!failed) out.strings[row] = bytes;
          if (failed && (expr.value & kCastTries)) failed = valid = false;
          break;
        }
        case Op::ParseBoolean: {
          bool value = false;
          failed = !ParseSqlBoolean(text_at(row), value);
          out.values[row] = value;
          if (failed && (expr.value & kCastTries)) failed = valid = false;
          break;
        }
        case Op::ParseFloat32: {
          const bool sql_mode = (expr.value & kCastOfSql) != 0;
          if (expr.type == Type::Float64) {
            double value{};
            failed = !ParseFloat(text_at(row), out.building, value, sql_mode);
            out.values[row] = std::bit_cast<int64_t>(value);
          } else {
            float value{};
            failed = !ParseFloat(text_at(row), out.building, value, sql_mode);
            out.values[row] = std::bit_cast<int32_t>(value);
          }
          if (failed && (expr.value & kCastTries)) {
            failed = false;
            valid = false;
          }
          break;
        }
        case Op::ParseTemporal: {
          int64_t val = 0;
          failed = !ParseTemporal(text_at(row), expr.type, val);
          if (!failed) out.values[row] = val;
          if (failed && (expr.value & kCastTries)) {
            failed = false;
            valid = false;
          }
          break;
        }
        case Op::DateTrunc: case Op::TimeBucket: {
          const auto value = static_cast<int64_t>(ReadLane(left, row));
          out.values[row] = buckets->Start(value);
          failed = StartsTooEarly(out.values[row], value, expr.type == Type::Date32);
          break;
        }
        case Op::Strptime:
          failed = !expr.time_format->Parse(text_at(row), out.values[row]);
          if (failed && expr.value) failed = valid = false;
          break;
        case Op::MakeDate:
          failed = !MakeDate(ReadLane(left, row), ReadLane(right, row), ReadLane(other, row), out.values[row]);
          break;
        case Op::MakeTime: {
          const Int128 hour = ReadLane(left, row), minute = ReadLane(right, row);
          const double second = ToDouble(ReadLane(other, row), expr.otherwise->type);
          // 60 seconds are the next minute, and 24:00:00 is the end of the day.
          failed = hour < 0 || hour > 24 || minute < 0 || minute > 59 || !(second >= 0 && second < 61);
          if (failed) break;
          const int64_t micros = static_cast<int64_t>(hour * 60 + minute) * 60'000'000 +
                                 static_cast<int64_t>(std::round(second * 1e6));
          constexpr int64_t kDay = 86'400'000'000;
          failed = expr.type == Type::Int64 ? micros > kDay : micros >= kDay;
          if (!failed) out.values[row] = micros;
          break;
        }
        case Op::Abs: case Op::Floor: case Op::Ceil: case Op::Round: case Op::RoundEven: case Op::Trunc: {
          const auto value = ReadLane(left, row);
          if (expr.op == Op::Abs && value < 0) {
            failed = value == IntegerMinimum(expr.type);
            if (!failed) out.values[row] = -value;
          } else if (TakesDigits(expr.op) && expr.value < 0) {
            if (expr.value <= -20) out.values[row] = 0;
            else {
              const auto tens = static_cast<uint64_t>(DecimalPower(static_cast<int>(-expr.value)));
              const auto whole = static_cast<uint64_t>(value < 0 ? -value : value), rest = whole % tens;
              const bool up = expr.op == Op::Round ? rest >= tens / 2 : (expr.op == Op::RoundEven && rest + ((whole / tens) & 1) > tens / 2);
              const auto rounded = whole - rest + (up ? tens : 0);
              if (up) failed = rounded < whole || !FitsInteger(value < 0 ? -Int128{rounded} : Int128{rounded}, expr.type);
              if (!failed) out.values[row] = static_cast<int64_t>(value < 0 ? -rounded : rounded);
            }
          } else out.values[row] = static_cast<int64_t>(value);
          break;
        }
        case Op::IsNan: case Op::IsInfinite: case Op::IsFinite: {
          const double x = ToDouble(ReadLane(left, row), expr.left->type);
          out.values[row] = expr.op == Op::IsNan ? std::isnan(x) : expr.op == Op::IsInfinite ? std::isinf(x) : std::isfinite(x);
          break;
        }
        case Op::Gcd: case Op::Lcm: {
          Int128 a = ReadLane(left, row), b = ReadLane(right, row);
          if (a < 0) a = -a;
          if (b < 0) b = -b;
          Int128 divisor = a, rest = b;
          while (rest) divisor = std::exchange(rest, divisor % rest);
          // The multiple of two UInt64 values may not fit even here.
          const Int128 factor = expr.op == Op::Gcd ? 1 : divisor ? a / divisor : 0;
          const Int128 value = expr.op == Op::Gcd ? divisor : b;
          failed = factor && value > INT64_MAX / factor;
          if (!failed) out.values[row] = static_cast<int64_t>(factor * value);
          break;
        }
        case Op::BitwiseAnd: out.values[row] = static_cast<int64_t>(ReadLane(left, row) & ReadLane(right, row)); break;
        case Op::BitwiseOr: out.values[row] = static_cast<int64_t>(ReadLane(left, row) | ReadLane(right, row)); break;
        case Op::BitwiseXor: out.values[row] = static_cast<int64_t>(ReadLane(left, row) ^ ReadLane(right, row)); break;
        case Op::BitwiseNot: {
          const Int128 flipped = ~ReadLane(left, row);
          const Int128 mask = (Int128{1} << expr.type.integer_bits()) - 1;
          out.values[row] = static_cast<int64_t>(expr.type.is_unsigned_integer() ? flipped & mask : flipped);
          break;
        }
        case Op::ShiftLeft: {
          const auto value = ReadLane(left, row), count = ReadLane(right, row);
          const int bits = expr.type.integer_bits();
          const int value_bits = bits - !expr.type.is_unsigned_integer();
          // Nothing may leave the type: a count of 64 is only possible for zero.
          failed = value < 0 || count < 0 || (value && (count >= bits || value >> static_cast<int>(value_bits - count) != 0));
          if (!failed) out.values[row] = value ? static_cast<int64_t>(value << static_cast<int>(count)) : 0;
          break;
        }
        case Op::ShiftRight: {
          const auto count = ReadLane(right, row);
          out.values[row] = count < 0 || count >= expr.type.integer_bits()
                                ? 0 : static_cast<int64_t>(ReadLane(left, row) >> static_cast<int>(count));
          break;
        }
        case Op::Sign: {
          const auto value = ReadLane(left, row);
          if (expr.left->type.is_floating()) {
            const double x = FloatValue(value, expr.left->type);
            out.values[row] = std::isnan(x) ? 0 : (x > 0.0) - (x < 0.0);
          } else {
            out.values[row] = (value > 0) - (value < 0);
          }
          break;
        }
        case Op::DateAddDays: {
          // ReadLane widens both inputs to Int128 before addition.
          const bool millis = expr.type == Type::Date64();
          const auto days = ReadLane(left, row) + ReadLane(right, row) * (millis ? day_us / 1000 : 1);
          failed = millis ? days < INT64_MIN || days > INT64_MAX : days < INT32_MIN || days > INT32_MAX;
          if (!failed) out.values[row] = static_cast<int64_t>(days);
          break;
        }
        case Op::DateDiffDays: {
          const auto days = [&](const Vector& v, Type t) {
            return FloorQuotient(static_cast<int64_t>(ReadLane(v, row)), t == Type::Date64() ? day_us / 1000 : 1);
          };
          out.values[row] = days(left, expr.left->type) - days(right, expr.right->type);
          break;
        }
        case Op::Trim: case Op::LTrim: case Op::RTrim:
          out.strings[row] =
              expr.right ? TrimCharacters(text_at(row), *ReadString(right, row), expr.op != Op::RTrim, expr.op != Op::LTrim)
                         : TrimSpaces(text_at(row), expr.op != Op::RTrim, expr.op != Op::LTrim);
          break;
        case Op::Concat: {
          const auto prefix = text_at(row);
          const auto suffix = *ReadString(right, row);
          failed = prefix.size() > max_bytes || suffix.size() > max_bytes - prefix.size();
          if (failed) break;
          auto* value = out.built.Allocate(prefix.size() + suffix.size());
          if (!prefix.empty()) std::memcpy(value, prefix.data(), prefix.size());
          if (!suffix.empty()) std::memcpy(value + prefix.size(), suffix.data(), suffix.size());
          out.strings[row] = {value, prefix.size() + suffix.size()};
          break;
        }
        case Op::Lower: case Op::Upper: {
          const auto text = text_at(row);
          const bool lower = expr.op == Op::Lower;
          auto* value = out.built.Allocate(text.size());
          out.strings[row] = {value, text.size()};
          if (!ChangeAsciiCase(text, value, lower)) {
            out.built.Return(text.size());
            out.strings[row] = OtherCase(text, lower, out.built);
          }
          break;
        }
        case Op::IsIn: {
          const auto& list = *expr.membership;
          bool match;
          if (expr.left->type.has_byte_offsets()) {
            match = short_set.Contains(text_at(row), list);
          } else if (integer_mask) {
            const auto bit = static_cast<UInt128>(ReadLane(left, row) - first_integer);
            match = bit < 64 && ((integer_mask >> bit) & 1);
          } else {
            match = std::ranges::binary_search(list.integers, ReadLane(left, row));
          }
          out.values[row] = match;
          valid = match || !list.has_null;
          break;
        }
        case Op::StartsWith: out.values[row] = text_at(row).starts_with(expr.text); break;
        case Op::EndsWith: out.values[row] = text_at(row).ends_with(expr.text); break;
        case Op::Contains: out.values[row] = ContainsString(text_at(row), expr.text, search); break;
        case Op::Like: {
          const auto text = text_at(row);
          if (ignore_case)
            out.values[row] = literal_search ? literals.MatchesIgnoringCase(text, any_case_search) : ILikeString(text, expr.text);
          else
            out.values[row] = literal_search ? literals.Matches(text, literal_search) : LikeString(text, expr.text, search);
          break;
        }
        case Op::RegexpLike: out.values[row] = regex->Like(text_at(row)); break;
        case Op::RegexpExtract: out.strings[row] = regex->Extract(text_at(row), expr.value); break;
        case Op::RegexpReplace: {
          const auto input_text = text_at(row);
          std::string_view replaced;
          failed = !regex->ReplaceView(input_text, expr.value != 0, max_bytes, out.building, replaced);
          if (!failed) {
            // Only borrow views directly from stable column/literal inputs;
            // computed scratch inputs may be recycled when OwnsStringBytes reuses child slots.
            const bool stable_input = !left.strings;
            const bool borrowed = replaced.empty() ||
                (stable_input && replaced.data() >= input_text.data() &&
                 replaced.data() + replaced.size() <= input_text.data() + input_text.size());
            out.strings[row] = borrowed ? replaced : out.built.Copy(replaced);
          }
          break;
        }
        case Op::Replace:
          out.strings[row] = ReplaceText(text_at(row), expr.otherwise ? *ReadString(other, row) : expr.text, *ReadString(right, row),
                                         !left.strings, max_bytes, literal_search, out);
          failed = out.strings[row].data() == &kTooLong;
          break;
        case Op::SplitPart: out.strings[row] = SplitPart(text_at(row), expr.text, expr.value); break;
        case Op::Substr:
          out.strings[row] = !expr.right ? Substring(text_at(row), expr.value, expr.length)
              : Substring(text_at(row), ReadLane(right, row), expr.otherwise ? ReadLane(other, row) : Int128{1} << 100);
          break;
        case Op::Slice: {
          const auto [first, last] = SlicePositions(expr.value, ReadLane(right, row), ReadLane(expr.otherwise ? other : right, row));
          out.strings[row] = SliceString(text_at(row), first, last);
          break;
        }
        case Op::Left: {
          const auto n = ReadLane(right, row);
          const bool neg = n < 0;
          out.strings[row] = LeftString(text_at(row), static_cast<uint64_t>(neg ? -n : n), neg);
          break;
        }
        case Op::Right: {
          const auto n = ReadLane(right, row);
          const bool neg = n < 0;
          out.strings[row] = RightString(text_at(row), static_cast<uint64_t>(neg ? -n : n), neg);
          break;
        }
        case Op::Reverse: {
          const auto text = text_at(row);
          if (text.empty()) {
            out.strings[row] = {};
          } else {
            char* dst = out.built.Allocate(text.size());
            ReverseString(text, dst);
            out.strings[row] = {dst, text.size()};
          }
          break;
        }
        case Op::Repeat: {
          const auto text = text_at(row);
          const auto n = ReadLane(right, row);
          if (n <= 0 || text.empty()) {
            out.strings[row] = {};
            break;
          }
          const size_t limit = std::min<size_t>(max_bytes, std::numeric_limits<size_t>::max());
          if (n > Int128(limit / text.size())) {
            failed = true;
            break;
          }
          const size_t copies = static_cast<size_t>(n);
          const size_t total = copies * text.size();
          char* dst = out.built.Allocate(total);
          std::memcpy(dst, text.data(), text.size());
          for (size_t done = text.size(); done < total;) {
            const size_t chunk = std::min(done, total - done);
            std::memcpy(dst + done, dst, chunk);
            done += chunk;
          }
          out.strings[row] = {dst, total};
          break;
        }
        case Op::LPad: case Op::RPad: {
          const auto text = text_at(row);
          const auto target = ReadLane(right, row);
          const auto pad = *ReadString(other, row);
          if (target <= 0) {
            out.strings[row] = {};
            break;
          }
          const uint64_t target_u64 = static_cast<uint64_t>(target);
          size_t src_chars = 0;
          const size_t keep_bytes = PrefixBytes(text, target_u64, &src_chars);
          if (src_chars == target_u64) {
            // OwnsStringBytes is true, so copy into out.built rather than borrowing left.
            out.strings[row] = out.built.Copy(text.substr(0, keep_bytes));
            break;
          }
          if (pad.empty()) {
            failed = true;
            break;
          }
          const uint64_t needed = target_u64 - src_chars;
          const size_t pad_chars = CountCharacters(pad);
          const uint64_t full_copies = needed / pad_chars;
          const size_t rem_chars = static_cast<size_t>(needed % pad_chars);
          const size_t rem_bytes = PrefixBytes(pad, rem_chars);
          const size_t limit = std::min<size_t>(max_bytes, std::numeric_limits<size_t>::max());
          if (text.size() > limit || rem_bytes > limit - text.size() ||
              full_copies > (limit - text.size() - rem_bytes) / pad.size()) {
            failed = true;
            break;
          }
          const size_t full_bytes = static_cast<size_t>(full_copies) * pad.size();
          const size_t pad_bytes = full_bytes + rem_bytes;
          const size_t total = text.size() + pad_bytes;
          char* dst = out.built.Allocate(total);
          auto write_pad = [&](char* p) {
            if (full_copies > 0) {
              std::memcpy(p, pad.data(), pad.size());
              for (size_t done = pad.size(); done < full_bytes;) {
                const size_t chunk = std::min(done, full_bytes - done);
                std::memcpy(p + done, p, chunk);
                done += chunk;
              }
            }
            if (rem_bytes > 0) std::memcpy(p + full_bytes, pad.data(), rem_bytes);
          };
          if (expr.op == Op::LPad) {
            write_pad(dst);
            if (!text.empty()) std::memcpy(dst + pad_bytes, text.data(), text.size());
          } else {
            if (!text.empty()) std::memcpy(dst, text.data(), text.size());
            write_pad(dst + text.size());
          }
          out.strings[row] = {dst, total};
          break;
        }
        case Op::Strpos:
          out.values[row] = StrposString(text_at(row), *ReadString(right, row), literal_search, count_utf8);
          break;
        case Op::FindText: {
          const auto text = text_at(row), part = *ReadString(right, row);
          const auto place = static_cast<TextPlace>(expr.value);
          out.values[row] = place == TextPlace::Begin ? text.starts_with(part) : place == TextPlace::End ? text.ends_with(part) : ContainsString(text, part, search);
          break;
        }
        case Op::LikeExpr: {
          const char esc = expr.text.empty() ? '\0' : expr.text[0];
          bool valid_pattern = true;
          out.values[row] = LikeStringDynamic(text_at(row), *ReadString(right, row), esc,
                                              expr.value != 0, search, valid_pattern);
          failed = !valid_pattern;
          break;
        }
        case Op::InitCap: {
          const auto text = text_at(row);
          if (text.empty()) {
            out.strings[row] = {};
          } else {
            const auto room = LetterCaseRoom(text.size());
            char* dst = out.built.Allocate(room);
            const auto size = InitCapString(text, dst);
            out.built.Return(room - size);
            out.strings[row] = {dst, size};
          }
          break;
        }
        case Op::Ascii: out.values[row] = AsciiCodePoint(text_at(row)); break;
        case Op::Chr: {
          const auto cp = ReadLane(left, row);
          if (cp < 0 || cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) {
            failed = true;
            break;
          }
          char buf[4];
          const size_t n = EncodeUtf8(static_cast<uint32_t>(cp), buf);
          out.strings[row] = out.built.Copy({buf, n});
          break;
        }
        case Op::Hex: {
          if (expr.left->type.integer_bits()) {
            char digits[16];
            const auto end = HexNumber(static_cast<uint64_t>(ReadLane(left, row)), digits);
            out.strings[row] = out.built.Copy({digits, end});
            break;
          }
          const auto text = text_at(row);
          if (text.size() > max_bytes / 2) {
            failed = true;
            break;
          }
          char* dst = out.built.Allocate(2 * text.size());
          HexBytes(text, dst);
          out.strings[row] = {dst, 2 * text.size()};
          break;
        }
        case Op::Md5: {
          char* dst = out.built.Allocate(32);
          Md5Digest(text_at(row), dst);
          out.strings[row] = {dst, 32};
          break;
        }
        case Op::Translate: {
          const auto text = text_at(row);
          const auto from = *ReadString(right, row);
          const auto to = *ReadString(other, row);
          if (text.empty()) {
            out.strings[row] = {};
            break;
          }
          if (from.empty()) {
            // OwnsStringBytes is true, so copy into out.built rather than borrowing left.
            out.strings[row] = out.built.Copy(text);
            break;
          }
          auto next_char = [](std::string_view s, size_t p) {
            ++p;
            while (p < s.size() && (static_cast<unsigned char>(s[p]) & 0xc0) == 0x80) ++p;
            return p;
          };
          auto& value = out.building;
          value.clear();
          auto append = [&](std::string_view piece) -> bool {
            if (piece.size() > max_bytes - value.size()) {
              failed = true;
              return false;
            }
            value.append(piece);
            return true;
          };
          bool from_ascii = true;
          for (unsigned char c : from) {
            if (c >= 128) { from_ascii = false; break; }
          }
          if (from_ascii) {
            constexpr size_t kUnmapped = std::numeric_limits<size_t>::max();
            constexpr size_t kDelete = kUnmapped - 1;
            std::array<size_t, 128> map_off;
            std::array<size_t, 128> map_len{};
            map_off.fill(kUnmapped);
            size_t to_pos = 0;
            for (size_t i = 0; i < from.size(); ++i) {
              const auto key = static_cast<unsigned char>(from[i]);
              size_t to_next = to_pos;
              if (to_pos < to.size()) to_next = next_char(to, to_pos);
              if (map_off[key] == kUnmapped) {
                if (to_pos < to.size()) {
                  map_off[key] = to_pos;
                  map_len[key] = to_next - to_pos;
                } else {
                  map_off[key] = kDelete;
                }
              }
              to_pos = to_next;
            }
            for (size_t p = 0; p < text.size();) {
              const auto c = static_cast<unsigned char>(text[p]);
              if (c < 128) {
                const size_t off = map_off[c];
                if (off == kUnmapped) {
                  if (!append(text.substr(p, 1))) break;
                } else if (off != kDelete) {
                  if (!append(to.substr(off, map_len[c]))) break;
                }
                ++p;
              } else {
                const size_t next = next_char(text, p);
                if (!append(text.substr(p, next - p))) break;
                p = next;
              }
            }
          } else {
            for (size_t p = 0; p < text.size();) {
              const size_t next = next_char(text, p);
              const auto ch = text.substr(p, next - p);
              size_t fp = 0, tp = 0;
              bool matched = false;
              while (fp < from.size()) {
                const size_t fn = next_char(from, fp);
                const size_t tn = tp < to.size() ? next_char(to, tp) : tp;
                if (from.substr(fp, fn - fp) == ch) {
                  matched = true;
                  if (tp < to.size() && !append(to.substr(tp, tn - tp))) break;
                  break;
                }
                fp = fn;
                tp = tn;
              }
              if (failed) break;
              if (!matched && !append(ch)) break;
              p = next;
            }
          }
          if (!failed) out.strings[row] = out.built.Copy(value);
          break;
        }
        default: throw EngineError(ErrorCode::Internal, "unexpected scalar operation");
      }
    }
    if (failed) {
      // Too long a text is so rare that Concat and Replace do not prepare for it.
      if (!can_fail && !result.errors) out.errors.assign((count + 7) / 8, 0);
      bits::SetBitTo(out.errors.data(), row, true);
      result.errors = out.errors.data();
    }
    if (result.validity) bits::SetBitTo(out.validity.data(), row, valid || failed);
  }
  return result;
}
}
