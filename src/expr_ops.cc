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

void ChangeAsciiCase(std::string_view text, char* dst, bool lower) {
  const unsigned char first = lower ? 'A' : 'a';
  auto change = [first](unsigned char c) {
    return static_cast<unsigned char>(c ^ (static_cast<unsigned char>(c - first) < 26 ? 32 : 0));
  };
  // Fixed-size blocks let the compiler vectorize without assuming alignment.
  size_t i = 0;
  for (; text.size() - i >= 16; i += 16) {
    unsigned char bytes[16];
    std::memcpy(bytes, text.data() + i, sizeof(bytes));
    for (auto& byte : bytes) byte = change(byte);
    std::memcpy(dst + i, bytes, sizeof(bytes));
  }
  for (; i < text.size(); ++i) dst[i] = static_cast<char>(change(text[i]));
}

std::string_view ReplaceText(std::string_view text, std::string_view needle, std::string_view replacement,
                             bool stable_input, size_t max_bytes, LiteralSearch search, KernelScratch::Slot& out) {
  auto find = [&](std::string_view input) {
    if (input.size() < needle.size()) return input.npos;
    return needle.size() == 1 ? input.find(needle.front()) : search(input, needle);
  };
  auto check_size = [&](size_t size, size_t extra) {
    if (size > max_bytes || extra > max_bytes - size)
      throw EngineError(ErrorCode::ResourceLimit, "replacement text exceeds the output offset limit");
  };
  const auto pos = needle.empty() ? text.npos : find(text);
  if (pos == text.npos) {
    check_size(text.size(), 0);
    // A sibling can reuse a computed child's scratch, but columns and literals stay live.
    return stable_input ? text : out.built.Copy(text);
  }

  auto tail = text.substr(pos + needle.size());
  auto next = find(tail);
  if (next == text.npos) {
    // One match gives the exact output size without a temporary string.
    const size_t kept = text.size() - needle.size();
    check_size(kept, replacement.size());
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
  auto append = [&](std::string_view bytes) {
    check_size(value.size(), bytes.size());
    value.append(bytes);
  };
  append(text.substr(0, pos));
  append(replacement);
  do {
    append(tail.substr(0, next));
    append(replacement);
    tail.remove_prefix(next + needle.size());
    next = find(tail);
  } while (next != tail.npos);
  append(tail);
  return out.built.Copy(value);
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

Vector EvaluateExprOp(const BoundExpr& expr, const Vector& left, const Vector& right,
                      const Vector& other, uint64_t count, Selection selection, KernelScratch::Slot& out,
                      const QueryState* query) {
  // A non-null input column wins every row and outlives this expression.
  // Computed vectors may point into slots reused by the next sibling.
  if (expr.op == Op::Coalesce && expr.left->op == Op::Column && !left.validity) return left;
  if (Vector done; EvaluateMath(expr, left, right, count, selection, out, done) ||
                   EvaluateDates(expr, left, right, count, selection, out, done)) return done;
  const bool decimal = expr.type.id() == TypeId::Decimal128;
  const bool string = expr.type.has_byte_offsets();
  Vector result;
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
  if (expr.op == Op::IfElse && !string && !decimal && !selection &&
      left.kind == Vector::Integers && !left.validity && !left.errors &&
      !right.validity && !right.errors && !other.validity && !other.errors) {
    if (right.kind == Vector::Scalar && other.kind == Vector::Scalar) {
      for (size_t row = 0; row < count; ++row)
        out.values[row] = LoadLane<int64_t>(left, row) ? right.scalar : other.scalar;
      return result;
    }
    if (right.kind == Vector::Integers && other.kind == Vector::Integers) {
      for (size_t row = 0; row < count; ++row)
        out.values[row] = LoadLane<int64_t>(left, row) ? LoadLane<int64_t>(right, row)
                                                       : LoadLane<int64_t>(other, row);
      return result;
    }
  }
  const auto buckets = BucketsOf(expr);
  if (buckets && !left.errors && (left.kind == Vector::Integers || left.kind == Vector::Integers32)) {
    const bool date32 = expr.type == Type::Date32;
    left.kind == Vector::Integers ? StartBuckets<int64_t>(*buckets, left, count, selection, date32, out, result)
                                  : StartBuckets<int32_t>(*buckets, left, count, selection, date32, out, result);
    return result;
  }
  if (expr.op == Op::ByteLength && left.string_column && !left.validity && !left.errors) {
    const auto* offsets = left.string_column->offsets.data();
    const auto width = left.string_column->offset_width;
    for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
      const auto row = selection ? (*selection)[j] : j;
      const auto i = left.offset + row;
      out.values[row] = StringOffset(offsets, i + 1, width) - StringOffset(offsets, i, width);
    }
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
  if (expr.op == Op::RegexpReplace && left.string_column && !left.validity && !left.errors &&
      left.string_column->offset_width <= expr.type.offset_width()) {
    if (auto rewrite = BorrowedRewrite(*expr.regex)) {
      for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
        const auto row = selection ? (*selection)[j] : j;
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
  if (decimal || CanFailOnARow(expr.op) || left.errors || right.errors || other.errors)
    out.errors.assign((count + 7) / 8, 0);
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
  const auto count_utf8 = expr.op == Op::Length || expr.op == Op::Strpos ? NativeUtf8Counter() : nullptr;
  const bool ignore_case = expr.op == Op::Like && expr.value;
  const auto any_case_search = ignore_case ? NativeLiteralSearch(true) : nullptr;
  const auto literals = expr.op == Op::Like ? LikeLiterals::Parse(expr.text, ignore_case) : LikeLiterals{};
  const auto literal_search = !literals.first.empty() || expr.op == Op::Strpos || expr.op == Op::Replace
                                  ? NativeLiteralSearch() : nullptr;
  for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
    const auto row = selection ? (*selection)[j] : j;
    bool valid = Valid(left, row);
    bool failed = Failed(left, row);
    if (expr.right && expr.op != Op::IfElse && expr.op != Op::Coalesce &&
        expr.op != Op::Greatest && expr.op != Op::Least && expr.op != Op::NullIf && expr.op != Op::Between) {
      valid = valid && Valid(right, row);
      failed = valid && (failed || Failed(right, row));
    }
    if (expr.otherwise && expr.op != Op::IfElse && expr.op != Op::Between) {
      valid = valid && Valid(other, row);
      failed = valid && (failed || Failed(other, row));
    }
    if (expr.op == Op::NullIf) {
      if (valid && Valid(right, row)) {
        failed |= Failed(right, row);
        if (!failed) {
          if (string) valid = text_at(row) != *ReadString(right, row);
          else if (expr.type.is_floating())
            valid = FloatCompare(FloatValue(ReadLane(left, row), expr.type),
                                 FloatValue(ReadLane(right, row), expr.type)) != 0;
          else if (decimal)
            valid = CompareDecimal(ReadLane(left, row), expr.left->type.scale(),
                                   ReadLane(right, row), expr.right->type.scale()) != 0;
          else valid = ReadLane(left, row) != ReadLane(right, row);
        }
      }
      if (valid && !failed) {
        if (string) out.strings[row] = text_at(row);
        else if (decimal) failed = !ConvertNumeric(ReadLane(left, row), expr.left->type, expr.type, out.decimals[row]);
        else out.values[row] = static_cast<int64_t>(ReadLane(left, row));
      }
    } else if (expr.op == Op::Between) {
      const auto p_type = expr.left->type;
      const auto lo_type = expr.right->type;
      const auto hi_type = expr.otherwise->type;
      // Match (probe >= lo) AND (probe <= hi) under the engine's strict-comparison
      // and eager-boolean error contract: a non-error NULL masks the peer's error in
      // that comparison, while any surviving comparison error fails the conjunction/disjunction.
      const bool p_err = Failed(left, row), lo_err = Failed(right, row), hi_err = Failed(other, row);
      const bool p_null = !p_err && !Valid(left, row);
      const bool lo_null = !lo_err && !Valid(right, row);
      const bool hi_null = !hi_err && !Valid(other, row);
      auto cmp = [&](const Vector& a, Type at, const Vector& b, Type bt) -> int {
        if (at.has_byte_offsets()) {
          const int c = ReadString(a, row)->compare(*ReadString(b, row));
          return (c > 0) - (c < 0);
        }
        if (at.is_floating()) return FloatCompare(FloatValue(ReadLane(a, row), at), FloatValue(ReadLane(b, row), bt));
        if (at.id() == TypeId::Decimal128) return CompareDecimal(ReadLane(a, row), at.scale(), ReadLane(b, row), bt.scale());
        const auto av = ReadLane(a, row), bv = ReadLane(b, row);
        return (av > bv) - (av < bv);
      };
      struct Tri { bool valid, value, err; };
      auto eval_cmp = [&](const Vector& bound, Type bt, bool b_null, bool b_err, bool ge_mode) -> Tri {
        if (p_null || b_null) return {false, false, false};
        if (p_err || b_err) return {false, false, true};
        const int c = cmp(left, p_type, bound, bt);
        return {true, ge_mode ? (c >= 0) : (c <= 0), false};
      };
      auto range = [&](const Vector& lo, Type lt, bool l_null, bool l_err,
                       const Vector& hi, Type ht, bool h_null, bool h_err) -> Tri {
        const Tri ge = eval_cmp(lo, lt, l_null, l_err, true);
        const Tri le = eval_cmp(hi, ht, h_null, h_err, false);
        if (ge.err || le.err) return {false, false, true};
        const bool v = (ge.valid && le.valid) || (ge.valid && !ge.value) || (le.valid && !le.value);
        return {v, ge.value && le.value, false};
      };
      Tri r = range(right, lo_type, lo_null, lo_err, other, hi_type, hi_null, hi_err);
      if (expr.value) {
        const Tri r2 = range(other, hi_type, hi_null, hi_err, right, lo_type, lo_null, lo_err);
        if (r.err || r2.err) {
          r = {false, false, true};
        } else {
          const bool v = (r.valid && r2.valid) || (r.valid && r.value) || (r2.valid && r2.value);
          r = {v, r.value || r2.value, false};
        }
      }
      failed = r.err;
      valid = r.valid;
      out.values[row] = r.value ? 1 : 0;
    } else if (expr.op == Op::IfElse || expr.op == Op::Coalesce) {
      const bool coalesce = expr.op == Op::Coalesce;
      const bool first = coalesce ? valid : !failed && valid && ReadLane(left, row);
      const auto& arm = coalesce ? (first ? left : right) : (first ? right : other);
      failed |= Failed(arm, row);
      valid = Valid(arm, row);
      if (valid && !failed) {
        if (string) out.strings[row] = *ReadString(arm, row);
        else if (decimal) {
          const auto input_type = coalesce ? expr.type : first ? expr.right->type : expr.otherwise->type;
          const auto value = ReadLane(arm, row);
          if (value == 0 || input_type.scale() == expr.type.scale()) out.decimals[row] = value;
          else failed = !ConvertNumeric(value, input_type, expr.type, out.decimals[row]);
        } else out.values[row] = static_cast<int64_t>(ReadLane(arm, row));
      }
    } else if (expr.op == Op::Greatest || expr.op == Op::Least) {
      const bool l_err = Failed(left, row), r_err = Failed(right, row);
      const bool l_val = !l_err && Valid(left, row), r_val = !r_err && Valid(right, row);
      failed = l_err || r_err;
      if (!failed) {
        valid = l_val || r_val;
        if (valid) {
          bool pick_left = !r_val;
          if (l_val && r_val) {
            int cmp = 0;
            if (string) {
              const int c = ReadString(left, row)->compare(*ReadString(right, row));
              cmp = (c > 0) - (c < 0);
            } else if (expr.type.is_floating()) {
              cmp = FloatCompare(FloatValue(ReadLane(left, row), expr.type),
                                 FloatValue(ReadLane(right, row), expr.type));
            } else if (decimal) {
              cmp = CompareDecimal(ReadLane(left, row), expr.left->type.scale(),
                                   ReadLane(right, row), expr.right->type.scale());
            } else {
              const auto a = ReadLane(left, row), b = ReadLane(right, row);
              cmp = (a > b) - (a < b);
            }
            pick_left = expr.op == Op::Greatest ? (cmp >= 0) : (cmp <= 0);
          }
          const auto& arm = pick_left ? left : right;
          if (string) out.strings[row] = *ReadString(arm, row);
          else if (decimal) out.decimals[row] = ReadLane(arm, row);
          else out.values[row] = static_cast<int64_t>(ReadLane(arm, row));
        }
      }
    } else if (valid && !failed) {
      switch (expr.op) {
        case Op::FormatInteger: {
          char buf[32];
          const auto value = ReadLane(left, row);
          if (expr.left->type == Type::Boolean) {
            out.strings[row] = out.built.Copy(value ? "true" : "false");
            break;
          }
          auto end = expr.left->type.is_unsigned_integer()
              ? std::to_chars(buf, std::end(buf), static_cast<uint64_t>(value)).ptr
              : std::to_chars(buf, std::end(buf), static_cast<int64_t>(value)).ptr;
          out.strings[row] = out.built.Copy({buf, static_cast<size_t>(end - buf)});
          break;
        }
        case Op::ParseInteger: {
          if (expr.value & 1) {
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
          if (failed && (expr.value & 2)) {
            failed = false;
            valid = false;
          }
          break;
        }
        case Op::FormatFloat32: {
          char text[48];
          const auto value = ReadLane(left, row);
          const size_t n = expr.left->type == Type::Float32
              ? FormatFloat(Float32Value(value), text)
              : FormatFloat(std::bit_cast<double>(static_cast<int64_t>(value)), text);
          out.strings[row] = out.built.Copy({text, n});
          break;
        }
        case Op::FormatDecimal: {
          char text[48];
          out.strings[row] = out.built.Copy({text, FormatDecimal(ReadLane(left, row), expr.left->type.scale(), text)});
          break;
        }
        case Op::ParseDecimal:
          failed = !ParseSqlDecimal(text_at(row), expr.type, (expr.value & 1) != 0, out.decimals[row]);
          if (failed && (expr.value & 2)) failed = valid = false;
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
          if (failed && (expr.value & 2)) failed = valid = false;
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
          if (failed && (expr.value & 2)) failed = valid = false;
          break;
        }
        case Op::DecodeUtf8: {
          const auto bytes = text_at(row);
          failed = bytes.size() > max_bytes || !ValidUtf8(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size());
          if (!failed) out.strings[row] = bytes;
          if (failed && (expr.value & 2)) failed = valid = false;
          break;
        }
        case Op::ParseBoolean: {
          bool value = false;
          failed = !ParseSqlBoolean(text_at(row), value);
          out.values[row] = value;
          if (failed && (expr.value & 2)) failed = valid = false;
          break;
        }
        case Op::ParseFloat32: {
          const bool sql_mode = (expr.value & 1) != 0;
          if (expr.type == Type::Float64) {
            double value{};
            failed = !ParseFloat(text_at(row), out.building, value, sql_mode);
            out.values[row] = std::bit_cast<int64_t>(value);
          } else {
            float value{};
            failed = !ParseFloat(text_at(row), out.building, value, sql_mode);
            out.values[row] = std::bit_cast<int32_t>(value);
          }
          if (failed && (expr.value & 2)) {
            failed = false;
            valid = false;
          }
          break;
        }
        case Op::FormatTemporal: {
          char buf[96];
          const size_t n = FormatTemporal(static_cast<int64_t>(ReadLane(left, row)), expr.left->type, buf);
          out.strings[row] = out.built.Copy({buf, n});
          break;
        }
        case Op::ParseTemporal: {
          int64_t val = 0;
          failed = !ParseTemporal(text_at(row), expr.type, val);
          if (!failed) out.values[row] = val;
          if (failed && (expr.value & 2)) {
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
        case Op::Strftime: {
          auto& value = out.building;
          value.clear();
          expr.time_format->Format(static_cast<int64_t>(ReadLane(left, row)), expr.left->type, value);
          out.strings[row] = out.built.Copy(value);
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
        case Op::Abs: case Op::Floor: case Op::Ceil: case Op::Round: case Op::Trunc: {
          const auto value = ReadLane(left, row);
          if (expr.op == Op::Abs && value < 0) {
            failed = value == IntegerMinimum(expr.type);
            if (!failed) out.values[row] = -value;
          } else if (expr.op == Op::Trunc && expr.value < 0) {
            if (expr.value <= -20) out.values[row] = 0;
            else {
              const auto p = DecimalPower(static_cast<int>(-expr.value));
              out.values[row] = static_cast<int64_t>((value / p) * p);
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
        case Op::Length: out.values[row] = count_utf8(text_at(row)); break;
        case Op::ByteLength: out.values[row] = text_at(row).size(); break;
        case Op::Trim: case Op::LTrim: case Op::RTrim:
          out.strings[row] =
              expr.right ? TrimCharacters(text_at(row), *ReadString(right, row), expr.op != Op::RTrim, expr.op != Op::LTrim)
                         : TrimSpaces(text_at(row), expr.op != Op::RTrim, expr.op != Op::LTrim);
          break;
        case Op::Concat: {
          const auto prefix = text_at(row);
          const auto suffix = *ReadString(right, row);
          if (prefix.size() > max_bytes || suffix.size() > max_bytes - prefix.size())
            throw EngineError(ErrorCode::ResourceLimit, "concatenated text exceeds the output offset limit");
          auto* value = out.built.Allocate(prefix.size() + suffix.size());
          if (!prefix.empty()) std::memcpy(value, prefix.data(), prefix.size());
          if (!suffix.empty()) std::memcpy(value + prefix.size(), suffix.data(), suffix.size());
          out.strings[row] = {value, prefix.size() + suffix.size()};
          break;
        }
        case Op::Lower: case Op::Upper: {
          const auto text = text_at(row);
          auto* value = out.built.Allocate(text.size());
          ChangeAsciiCase(text, value, expr.op == Op::Lower);
          out.strings[row] = {value, text.size()};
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
          out.strings[row] = ReplaceText(text_at(row), expr.text, *ReadString(right, row),
                                         !left.strings, max_bytes, literal_search, out);
          break;
        case Op::SplitPart: out.strings[row] = SplitPart(text_at(row), expr.text, expr.value); break;
        case Op::Substr:
          out.strings[row] = !expr.right ? Substring(text_at(row), expr.value, expr.length)
              : Substring(text_at(row), ReadLane(right, row), expr.otherwise ? ReadLane(other, row) : Int128{1} << 100);
          break;
        case Op::Slice: out.strings[row] = SliceString(text_at(row), ReadLane(right, row), ReadLane(other, row)); break;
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
            char* dst = out.built.Allocate(text.size());
            InitCapString(text, dst);
            out.strings[row] = {dst, text.size()};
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
      bits::SetBitTo(out.errors.data(), row, true);
      result.errors = out.errors.data();
    }
    if (result.validity) bits::SetBitTo(out.validity.data(), row, valid || failed);
  }
  return result;
}
}
