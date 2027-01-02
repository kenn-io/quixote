// SPDX-License-Identifier: MIT
// CASE, COALESCE, GREATEST, LEAST and NULLIF: each takes one of two values in every row. They run in blocks,
// with a mask that says which. A loop that looks at types, nulls and errors for each row took several times
// as long.
#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <string_view>
#include <type_traits>

#include "decimal.h"
#include "expression_reuse.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "range_selection.h"
#include "stack_guard.h"
#include "temporal.h"

namespace quixote::detail {
namespace {
// Lanes are int64_t for values of up to 64 bits, also decimals of up to 18 digits, Int128 for other decimals,
// and std::string_view.
template <class Lane>
using Block = std::array<Lane, sizeof(LaneBlock) / sizeof(Lane)>;
// All ones or zero for each row. A block of wider lanes uses the first ones.
using Mask = LaneBlock;

template <class T, class Lane>
void Load(const Vector& from, const LaneRows& rows, Block<Lane>& to) {
  if (rows.selected) for (uint64_t i = 0; i < rows.count; ++i) to[i] = LoadLane<T>(from, rows.selected[i]);
  else for (uint64_t i = 0; i < rows.count; ++i) to[i] = LoadLane<T>(from, rows.begin + i);
}

void LoadBlock(const Vector& from, const LaneRows& rows, Block<int64_t>& to) {
  if (from.kind == Vector::Decimal32) return Load<int32_t, int64_t>(from, rows, to);
  if (from.kind != Vector::Bitmap) return LoadLanes(from, rows, to);
  for (uint64_t i = 0; i < rows.count; ++i)
    to[i] = bits::GetBit(reinterpret_cast<const uint8_t*>(from.values), from.offset + rows[i]);
}

void LoadBlock(const Vector& from, const LaneRows& rows, Block<Int128>& to) {
  if (from.kind == Vector::Decimal32) return Load<int32_t, Int128>(from, rows, to);
  if (from.kind == Vector::Decimal64) return Load<int64_t, Int128>(from, rows, to);
  Load<Int128, Int128>(from, rows, to);
}

void LoadBlock(const Vector& from, const LaneRows& rows, Block<std::string_view>& to) {
  if (from.strings) {
    for (uint64_t i = 0; i < rows.count; ++i) to[i] = from.strings[rows[i]];
    return;
  }
  // The bytes under a null are never read, only their place.
  const auto& column = *from.string_column;
  if (Dictionary(column)) {
    const StringColumnView view(column);
    const uint64_t base = from.offset - column.offset;
    for (uint64_t i = 0; i < rows.count; ++i) {
      const auto sv = view.Get(base + rows[i]);
      to[i] = sv.value_or(std::string_view{});
    }
    return;
  }
  const auto* bytes = reinterpret_cast<const char*>(column.values.data());
  for (uint64_t i = 0; i < rows.count; ++i) {
    const auto row = from.offset + rows[i];
    const auto start = StringOffset(column, row), end = StringOffset(column, row + 1);
    to[i] = start == end ? std::string_view{} : std::string_view(bytes + start, end - start);
  }
}

// The lanes of a block where they lie in memory, or null if they have another form there or are not next to each other.
template <class Lane>
const Lane* LanesInPlace(const Vector& from, const LaneRows& rows) {
  if (rows.selected) return nullptr;
  if constexpr (std::is_same_v<Lane, std::string_view>) {
    return from.strings ? from.strings + rows.begin : nullptr;
  } else {
    if (std::is_same_v<Lane, Int128> ? from.kind != Vector::Decimal128
                                     : from.kind != Vector::Integers && from.kind != Vector::UInt64 && from.kind != Vector::Decimal64)
      return nullptr;
    const auto* at = from.values + (from.offset + rows.begin) * sizeof(Lane);
    return reinterpret_cast<uintptr_t>(at) % alignof(Lane) ? nullptr : reinterpret_cast<const Lane*>(at);
  }
}

// A bit for each row of a block.
struct RowBits {
  std::array<uint64_t, kLaneBlock / 64> words;
};

// The bits of the rows in a bitmap. Without one they are all `otherwise`.
RowBits ReadBits(const uint8_t* bitmap, uint64_t offset, const LaneRows& rows, bool otherwise) {
  RowBits to;
  to.words.fill(bitmap ? 0 : -uint64_t{otherwise});
  if (!bitmap) return to;
  for (uint64_t at = 0; at < rows.count; at += 64) {
    const auto count = std::min<uint64_t>(64, rows.count - at);
    auto& word = to.words[at / 64];
    if (rows.selected) {
      for (uint64_t i = 0; i < count; ++i) word |= uint64_t{bits::GetBit(bitmap, offset + rows[at + i])} << i;
      continue;
    }
    // Up to nine bytes, of which none after the last row is read.
    const auto first = offset + rows[at], shift = first % 8, bytes = (shift + count + 7) / 8;
    std::memcpy(&word, bitmap + first / 8, std::min<uint64_t>(8, bytes));
    word >>= shift;
    if (bytes == 9) word |= uint64_t{bitmap[first / 8 + 8]} << (64 - shift);
  }
  return to;
}

void WriteBits(const RowBits& from, const LaneRows& rows, uint8_t* bitmap) {
  if (rows.selected) {
    for (uint64_t i = 0; i < rows.count; ++i) bits::SetBitTo(bitmap, rows[i], from.words[i / 64] >> (i % 64) & 1);
    return;
  }
  const auto bytes = (rows.count + 7) / 8;
  std::memcpy(bitmap + rows.begin / 8, from.words.data(), bytes);
  if (rows.count % 8) bitmap[rows.begin / 8 + bytes - 1] &= (1 << rows.count % 8) - 1;
}

// All ones or zero for each of four bits.
constexpr auto kFourLanes = [] {
  std::array<std::array<int64_t, 4>, 16> lanes{};
  for (int bits = 0; bits < 16; ++bits)
    for (int i = 0; i < 4; ++i) lanes[bits][i] = -int64_t{(bits >> i) & 1};
  return lanes;
}();

void Unpack(const RowBits& from, uint64_t count, Mask& mask) {
  for (uint64_t i = 0; i < count; i += 4) {
    const auto& lanes = kFourLanes[from.words[i / 64] >> (i % 64) & 15];
    std::memcpy(mask.data() + i, lanes.data(), sizeof(lanes));
  }
}

RowBits Pack(const Mask& mask, uint64_t count) {
  RowBits to{};
  for (uint64_t at = 0; at < count; at += 64) {
    uint64_t word = 0;
    for (uint64_t i = at; i < std::min(count, at + 64); ++i) word |= static_cast<uint64_t>(mask[i] & 1) << (i - at);
    to.words[at / 64] = word;
  }
  return to;
}

template <class Fn>
RowBits Combine(const Fn& fn) {
  RowBits to;
  for (size_t w = 0; w < to.words.size(); ++w) to.words[w] = fn(w);
  return to;
}

// One of the values to take, as lanes of the result.
template <class Lane>
class Side {
 public:
  Side(const Vector& from, const Type& type, const Type& to) : from_(from) {
    lanes = block_.data();
    constant_ = from.kind == Vector::DecimalScalar || (from.kind == Vector::Scalar && !from.string_column && !from.strings);
    if constexpr (std::is_same_v<Lane, std::string_view>) {
      if (constant_) block_.fill(from.string_literal);
    } else {
      const bool rescale = to.id() == TypeId::Decimal128 && type.scale() != to.scale();
      if (constant_) {
        Int128 value = ReadLane(from, 0);
        if (rescale && value != 0 && !ConvertNumeric(value, type, to, value)) value = 0, too_large_.fill(-1), checks_ = true;
        block_.fill(static_cast<Lane>(value));
      } else if (rescale) {
        factor_ = static_cast<Lane>(DecimalPower(to.scale() - type.scale()));
        limit_ = static_cast<Lane>((DecimalPower(to.precision()) - 1) / factor_);
        checks_ = true;
      }
    }
  }

  void Load(const LaneRows& rows) {
    if (constant_) return;
    const auto* const in_place = LanesInPlace<Lane>(from_, rows);
    if (!in_place) LoadBlock(from_, rows, block_);
    lanes = in_place ? in_place : block_.data();
    if constexpr (!std::is_same_v<Lane, std::string_view>) {
      if (!checks_) return;
      for (uint64_t i = 0; i < rows.count; ++i) {
        const bool fits = lanes[i] <= limit_ && lanes[i] >= -limit_;
        too_large_[i] = -int64_t{!fits};
        block_[i] = fits ? lanes[i] * factor_ : 0;
      }
      lanes = block_.data();
    }
  }
  // The lanes from this row on if they can be read as they are, else null.
  const Lane* Ready(uint64_t row) const {
    if (constant_) return block_.data();
    return checks_ ? nullptr : LanesInPlace<Lane>(from_, {row, 1, nullptr});
  }
  bool HasNulls() const { return from_.validity; }
  bool CanFail() const { return from_.errors || checks_; }
  RowBits Valid(const LaneRows& rows) const { return ReadBits(from_.validity, from_.offset, rows, true); }
  RowBits Failed(const LaneRows& rows) const {
    const auto failed = ReadBits(from_.errors, 0, rows, false);
    if (!checks_) return failed;
    // A null has any value in storage. That one is too large says nothing.
    const auto valid = Valid(rows), too_large = Pack(too_large_, rows.count);
    return Combine([&](size_t w) { return failed.words[w] | (too_large.words[w] & valid.words[w]); });
  }

  const Vector& from() const { return from_; }

  // Of the rows that were loaded last.
  const Lane* lanes;

 private:
  const Vector& from_;
  Block<Lane> block_;
  bool constant_ = false;
  // For a decimal with fewer digits after the point than the result.
  bool checks_ = false;
  Lane factor_{}, limit_{};
  Mask too_large_;
};

template <class Lane>
void Select(const Mask& mask, const Lane* yes, const Lane* no, uint64_t count, Lane* to) {
  if constexpr (std::is_same_v<Lane, std::string_view>) {
    for (uint64_t i = 0; i < count; ++i) to[i] = mask[i] ? yes[i] : no[i];
  } else {
    for (uint64_t i = 0; i < count; ++i) to[i] = (yes[i] & Lane{mask[i]}) | (no[i] & ~Lane{mask[i]});
  }
}

// The rows where a >= b. A NaN is the greatest number, and equal to another one.
template <class Lane>
void AtLeast(const Type& type, const Lane* a, const Lane* b, uint64_t count, Mask& mask) {
  const auto compare = [&](const auto& key) {
    for (uint64_t i = 0; i < count; ++i) {
      const auto x = key(a[i]), y = key(b[i]);
      mask[i] = -int64_t{(x >= y) | (x != x)};
    }
  };
  if constexpr (std::is_same_v<Lane, int64_t>) {
    if (type == Type::Float64) return compare([](int64_t lane) { return std::bit_cast<double>(lane); });
    if (type == Type::Float32) return compare([](int64_t lane) { return Float32Value(lane); });
    if (type == Type::UInt64) return compare([](int64_t lane) { return static_cast<uint64_t>(lane); });
  }
  compare([](Lane lane) { return lane; });
}

// How NULLIF compares its arguments in blocks. What it cannot compare so goes row by row.
enum class SameBy { Lane, Number, Double, Midnight, Row };

SameBy HowToCompare(const Type& a, const Type& b) {
  const bool decimal = a.id() == TypeId::Decimal128, other_decimal = b.id() == TypeId::Decimal128;
  if (a.is_floating() || b.is_floating()) return decimal || other_decimal ? SameBy::Double : SameBy::Number;
  if (decimal && other_decimal) return a.scale() == b.scale() ? SameBy::Lane : SameBy::Row;
  if (a == b || (a.integer_bits() && b.integer_bits() && a != Type::UInt64 && b != Type::UInt64)) return SameBy::Lane;
  if ((a == Type::Date32 && b.id() == TypeId::Timestamp) || (a.id() == TypeId::Timestamp && b == Type::Date32)) return SameBy::Midnight;
  return SameBy::Row;
}

// The rows where two numbers, or points in time, differ. A NaN is equal to another one.
template <class Lane>
void Differ(SameBy by, const Type& a_type, const Vector& left, const Lane* a, const Type& b_type, const Vector& right,
            const Lane* b, const LaneRows& rows, Mask& mask) {
  const auto unless = [&](const auto& same) {
    for (uint64_t i = 0; i < rows.count; ++i) mask[i] = -int64_t{!same(i)};
  };
  const auto numbers = [&](const auto& x, const auto& y) { unless([&](uint64_t i) { return (x(i) == y(i)) | ((x(i) != x(i)) & (y(i) != y(i))); }); };
  if (by == SameBy::Double) {
    Doubles x, y;
    LoadDoubles(left, a_type, rows, x);
    LoadDoubles(right, b_type, rows, y);
    return numbers([&](uint64_t i) { return x[i]; }, [&](uint64_t i) { return y[i]; });
  }
  if constexpr (std::is_same_v<Lane, int64_t>) {
    if (by == SameBy::Number) {
      // Calls then(x), where x(i) is a lane of this type as a DOUBLE.
      const auto as_double = [](const Type& type, const int64_t* lanes, const auto& then) {
        if (type == Type::Float64) then([=](uint64_t i) { return std::bit_cast<double>(lanes[i]); });
        else if (type == Type::Float32) then([=](uint64_t i) { return static_cast<double>(Float32Value(lanes[i])); });
        else if (type == Type::UInt64) then([=](uint64_t i) { return static_cast<double>(static_cast<uint64_t>(lanes[i])); });
        else then([=](uint64_t i) { return static_cast<double>(lanes[i]); });
      };
      return as_double(a_type, a, [&](const auto& x) { as_double(b_type, b, [&](const auto& y) { numbers(x, y); }); });
    }
    if (by == SameBy::Midnight) {
      // A day that the timestamps do not reach equals none.
      const bool day_first = a_type == Type::Date32;
      const auto *days = day_first ? a : b, *ticks = day_first ? b : a;
      const auto day = 86'400 * TicksPerSecond((day_first ? b_type : a_type).unit());
      return unless([&](uint64_t i) {
        int64_t start;
        const bool reached = !__builtin_mul_overflow(days[i], day, &start);
        return reached & (start == ticks[i]);
      });
    }
  }
  unless([&](uint64_t i) { return a[i] == b[i]; });
}

struct Results {
  uint8_t* validity;  // Null if no result can be null.
  uint8_t* errors;    // Null if none can fail.
  bool failed = false;
};

template <class Lane>
void Choose(const BoundExpr& expr, const Vector& condition, Side<Lane>& yes, Side<Lane>& no, uint64_t count,
            Selection selection, Lane* values, Results& results) {
  Mask take;
  Block<Lane> chosen;
  const auto same_by = expr.op == Op::NullIf ? HowToCompare(expr.left->type, expr.right->type) : SameBy::Lane;
  // Without nulls and errors the lanes of the mask are enough.
  const bool needs_bits = results.validity || results.errors ||
                          (expr.op != Op::IfElse && expr.op != Op::NullIf && (yes.HasNulls() || no.HasNulls()));
  const auto total = selection ? selection->size() : count;
  for (uint64_t at = 0; at < total; at += chosen.size()) {
    const LaneRows rows{at, std::min<uint64_t>(chosen.size(), total - at), selection ? selection->data() + at : nullptr};
    const auto n = rows.count;
    yes.Load(rows);
    if (same_by != SameBy::Double) no.Load(rows);
    const auto valid_yes = yes.Valid(rows), valid_no = no.Valid(rows);
    RowBits taken, undecided{};  // Undecided by an error in the condition.
    if (expr.op == Op::IfElse) {
      if (condition.kind == Vector::Bitmap) {
        taken = ReadBits(reinterpret_cast<const uint8_t*>(condition.values), condition.offset, rows, false);
      } else {
        const auto* holds = LanesInPlace<int64_t>(condition, rows);
        if (!holds) LoadBlock(condition, rows, take), holds = take.data();
        for (uint64_t i = 0; i < n; ++i) take[i] = -int64_t{holds[i] != 0};
        if (needs_bits || condition.validity || condition.errors) taken = Pack(take, n);
      }
      if (condition.validity || condition.errors) {
        const auto valid = ReadBits(condition.validity, condition.offset, rows, true);
        undecided = ReadBits(condition.errors, 0, rows, false);
        taken = Combine([&](size_t w) { return taken.words[w] & valid.words[w] & ~undecided.words[w]; });
      }
      if (condition.kind == Vector::Bitmap || condition.validity || condition.errors) Unpack(taken, n, take);
    } else if (expr.op == Op::Coalesce) {
      taken = valid_yes;
      Unpack(taken, n, take);
    } else if constexpr (!std::is_same_v<Lane, std::string_view>) {
      // GREATEST and LEAST take a value beside a null, and the first one of two that are equal. NULLIF takes
      // the second side, a null, if both are equal.
      if (expr.op == Op::NullIf)
        Differ(same_by, expr.left->type, yes.from(), yes.lanes, expr.right->type, no.from(), no.lanes, rows, take);
      else if (expr.op == Op::Least) AtLeast(expr.type, no.lanes, yes.lanes, n, take);
      else AtLeast(expr.type, yes.lanes, no.lanes, n, take);
      if (needs_bits) taken = Pack(take, n);
      if (expr.op != Op::NullIf && (yes.HasNulls() || no.HasNulls())) {
        taken = Combine([&](size_t w) { return (taken.words[w] & valid_yes.words[w]) | ~valid_no.words[w]; });
        Unpack(taken, n, take);
      }
    }
    auto* to = selection ? chosen.data() : values + at;
    if (expr.op == Op::NullIf) std::copy_n(yes.lanes, n, to);
    else Select(take, yes.lanes, no.lanes, n, to);
    if (selection) for (uint64_t i = 0; i < n; ++i) values[rows.selected[i]] = to[i];
    if (!needs_bits) continue;

    RowBits failed{};
    if (results.errors) {
      const auto failed_yes = yes.Failed(rows), failed_no = no.Failed(rows);
      failed = Combine([&](size_t w) {
        const auto a = failed_yes.words[w], b = failed_no.words[w];
        switch (expr.op) {
          case Op::IfElse: return undecided.words[w] | (taken.words[w] & a) | (~taken.words[w] & b);
          case Op::Coalesce: return a | (~taken.words[w] & b);
          case Op::NullIf: return a | (valid_yes.words[w] & valid_no.words[w] & b);
          default: return a | b;
        }
      });
      WriteBits(failed, rows, results.errors);
      for (uint64_t i = 0; i < n; i += 64)
        results.failed |= (failed.words[i / 64] & (n - i < 64 ? (uint64_t{1} << (n - i)) - 1 : UINT64_MAX)) != 0;
    }
    // A row that failed counts as valid, so that its error is found.
    if (results.validity) WriteBits(Combine([&](size_t w) {
      const auto t = taken.words[w], a = valid_yes.words[w], b = valid_no.words[w];
      return failed.words[w] | (expr.op == Op::NullIf ? a & (t | ~b) : (t & a) | (~t & b));
    }), rows, results.validity);
  }
}

// The most arms of a CASE that are done in one go.
constexpr size_t kMostArms = 16;

// For the first conditions of a chain of CASEs in one another, the rows that take each arm, as one bit for each row
// and `words` words for each arm. The last ones are the rows that no arm takes. An arm looks only at the rows
// that are still open. Returns how many arms that are, or none if the chain is not that simple.
QUIXOTE_OWN_FRAME size_t RowsOfArms(const BoundExpr& expr, const KernelScratch& scratch, std::span<const Column> batch,
                                    uint64_t begin, uint64_t count, Selection selection, bool narrow_decimals,
                                    std::pmr::vector<int64_t>& bits, std::array<const BoundExpr*, kMostArms>& arms) {
  const auto words = (count + 63) / 64;
  const KeptResults::Rows rows{begin, count, selection, narrow_decimals};
  PredicateMask test;
  size_t size = 0;
  uint64_t left = selection ? selection->size() : count;  // The rows that are still open.
  const auto* next = &expr;
  for (; size < kMostArms && next->op == Op::IfElse && next->type == expr.type; next = next->otherwise.get()) {
    // A part that something else needs too is computed on its own.
    if (size && scratch.reuse && scratch.reuse->Repeats(*next, rows) != RepeatedParts::kNone) break;
    if (!test.Bind(*next->left, batch, begin, left)) break;
    if (!size) {
      bits.resize((kMostArms + 1) * words);
      std::fill_n(bits.data(), words, selection ? 0 : -1);
      if (selection) for (const auto row : *selection) bits[row / 64] |= static_cast<int64_t>(uint64_t{1} << (row % 64));
      else if (count % 64) bits[words - 1] = static_cast<int64_t>((uint64_t{1} << (count % 64)) - 1);
    }
    auto *taken = bits.data() + size * words, *open = taken + words;
    for (uint64_t w = 0; w < words; ++w) {
      const auto before = static_cast<uint64_t>(taken[w]);
      const auto hits = before ? test.Mask(w * 64, static_cast<unsigned>(std::min<uint64_t>(64, count - w * 64)), before) : 0;
      taken[w] = static_cast<int64_t>(hits);
      open[w] = static_cast<int64_t>(before & ~hits);
      left -= static_cast<uint64_t>(std::popcount(hits));
    }
    arms[size++] = next;
    if (!left) break;
  }
  return size;
}

// Writes the values of one arm to the rows that take it.
template <class Lane>
void TakeArm(Side<Lane>& arm, const int64_t* rows_taken, uint64_t count, Lane* values, Results& results) {
  constexpr uint64_t kBlock = std::tuple_size_v<Block<Lane>>;
  std::array<uint32_t, kBlock> few;
  for (uint64_t at = 0; at < count; at += kBlock) {
    const auto n = std::min(kBlock, count - at), words = (n + 63) / 64;
    RowBits taken{};
    std::memcpy(taken.words.data(), rows_taken + at / 64, words * 8);
    uint64_t size = 0;
    for (uint64_t w = 0; w < words; ++w) size += std::popcount(taken.words[w]);
    if (!size) continue;
    LaneRows rows{at, n, nullptr};
    if (size <= n / 4) {
      auto* next = few.data();
      for (uint64_t w = 0; w < words; ++w)
        for (auto word = taken.words[w]; word; word &= word - 1) *next++ = static_cast<uint32_t>(at + w * 64 + std::countr_zero(word));
      if (const auto* const lanes = arm.Ready(at)) {
        for (uint64_t i = 0; i < size; ++i) values[few[i]] = lanes[few[i] - at];
      } else {
        rows = {at, size, few.data()};
        taken.words.fill(UINT64_MAX);
        arm.Load(rows);
        for (uint64_t i = 0; i < size; ++i) values[few[i]] = arm.lanes[i];
      }
    } else {
      arm.Load(rows);
      if (size == n) {
        std::copy_n(arm.lanes, n, values + at);
      } else {
        Mask take;
        Unpack(taken, n, take);
        Select(take, arm.lanes, values + at, n, values + at);
      }
    }
    // The bitmaps begin with zeros, and every row takes one arm.
    const auto write = [&](const RowBits& bits, uint8_t* bitmap) {
      if (rows.selected) return WriteBits(bits, rows, bitmap);
      std::array<uint64_t, kLaneBlock / 64> all;
      std::memcpy(all.data(), bitmap + at / 8, words * 8);
      for (uint64_t w = 0; w < words; ++w) all[w] |= bits.words[w] & taken.words[w];
      std::memcpy(bitmap + at / 8, all.data(), words * 8);
    };
    RowBits failed{};
    if (results.errors && arm.CanFail()) {
      failed = arm.Failed(rows);
      write(failed, results.errors);
      for (uint64_t w = 0; w < words; ++w) results.failed |= (failed.words[w] & taken.words[w]) != 0;
    }
    // A row that failed counts as valid, so that its error is found.
    if (results.validity) {
      const auto valid = arm.Valid(rows);
      write(Combine([&](size_t w) { return valid.words[w] | failed.words[w]; }), results.validity);
    }
  }
}

// An arm, the rows that take it as bits, and its values.
struct Arm {
  const BoundExpr* expr;
  const int64_t* rows;
  Vector values;
};

// Not inline, because EvaluateArms calls itself for a CASE in an arm, and the blocks here are large.
QUIXOTE_OWN_FRAME Vector TakeArms(const BoundExpr& expr, std::span<const Arm> taken, uint64_t count, Selection selection,
                                  KernelScratch::Slot& out) {
  const auto words = (count + 63) / 64;
  Vector result;
  const auto run = [&]<class Lane>(std::pmr::vector<Lane>& values) {
    if (std::is_same_v<Lane, std::string_view> && selection) values.assign(count, Lane{});  // As in EvaluateChoice.
    else values.resize(count);
    Results results{};
    const auto any = [&](const auto& test) { return std::ranges::any_of(taken, test); };
    if (any([](const Arm& arm) { return arm.values.validity; })) {
      out.validity.assign(words * 8, 0);
      result.validity = results.validity = out.validity.data();
    }
    const auto rescales = [&](const Arm& arm) { return expr.type.id() == TypeId::Decimal128 && arm.expr->type.scale() != expr.type.scale(); };
    if (any([&](const Arm& arm) { return arm.values.errors || rescales(arm); })) {
      out.errors.assign(words * 8, 0);
      results.errors = out.errors.data();
    }
    for (const auto& arm : taken) {
      Side<Lane> side(arm.values, arm.expr->type, expr.type);
      TakeArm(side, arm.rows, count, values.data(), results);
    }
    if (results.failed) result.errors = out.errors.data();
    if constexpr (std::is_same_v<Lane, std::string_view>) result.strings = values.data();
    else result.values = reinterpret_cast<const std::byte*>(values.data());
  };
  if (expr.type.has_byte_offsets()) {
    run(out.strings);
  } else if (expr.type.id() != TypeId::Decimal128) {
    result.kind = expr.type == Type::UInt64 ? Vector::UInt64 : Vector::Integers;
    run(out.values);
  } else if (expr.type.precision() <= 18 && std::ranges::none_of(taken, [](const Arm& arm) { return arm.values.kind == Vector::Decimal128; })) {
    result.kind = Vector::Decimal64;
    run(out.values);
  } else {
    result.kind = Vector::Decimal128;
    run(out.decimals);
  }
  return result;
}

// What it costs to compute an expression for a row that does not need it.
enum class Cost {
  Low,   // It runs in blocks, or its result is there already.
  Kept,  // Something else needs it too, and then reads the result of all rows.
  High,
};

Cost CostOf(const BoundExpr& expr, const KernelScratch& scratch, const KeptResults::Rows& rows) {
  CheckStack();
  bool kept = false;
  if (scratch.reuse) {
    const auto id = scratch.reuse->Repeats(expr, rows);
    if (id != RepeatedParts::kNone && scratch.reuse->IsHeld(id)) return Cost::Low;
    kept = id != RepeatedParts::kNone;
  }
  auto cost = RunsInBlocks(expr.op) ? Cost::Low : Cost::High;
  const auto add = [&](const auto& part) { if (part && cost != Cost::High) cost = std::max(cost, CostOf(*part, scratch, rows)); };
  add(expr.left);
  add(expr.right);
  add(expr.otherwise);
  for (const auto& field : expr.fields) add(field);
  return kept ? std::min(cost, Cost::Kept) : cost;
}
}  // namespace

bool RunsInBlocks(Op op) {
  switch (op) {
    case Op::Column: case Op::Literal: case Op::TypedNull: case Op::CastPart: case Op::Cast: case Op::Add: case Op::Subtract:
    case Op::Multiply: case Op::Divide: case Op::Modulo: case Op::IntDivide: case Op::Negate: case Op::Less:
    case Op::LessEqual: case Op::Equal: case Op::NotEqual: case Op::And: case Op::Or: case Op::Not: case Op::IsNull:
    case Op::IsNotNull: case Op::IsDistinctFrom: case Op::Between: case Op::InExprs: case Op::IsIn: case Op::IfElse:
    case Op::SimpleCase: case Op::Coalesce: case Op::NullIf: case Op::Greatest: case Op::Least: case Op::Year: case Op::Month:
    case Op::Day: case Op::Hour: case Op::Minute: case Op::Second: case Op::TimeBucket: case Op::AtTimeZone: case Op::DateAddDays:
    case Op::DateDiffDays: case Op::ByteLength: case Op::Abs: case Op::Sign: case Op::IsNan: case Op::IsInfinite:
    case Op::IsFinite: case Op::BitwiseAnd: case Op::BitwiseOr: case Op::BitwiseXor: case Op::BitwiseNot:
    case Op::ShiftLeft: case Op::ShiftRight: case Op::StructField: case Op::ListLength:
      return true;
    default: return false;
  }
}

bool SecondGoesFirst(const KernelScratch& scratch, const BoundExpr& expr, uint64_t begin, uint64_t count,
                     Selection selection, bool narrow_decimals) {
  const KeptResults::Rows rows{begin, count, selection, narrow_decimals};
  return CostOf(*expr.left, scratch, rows) == Cost::High && CostOf(*expr.right, scratch, rows) == Cost::Low &&
         !CanFailOnAnyRow(*expr.left) && !CanFailOnAnyRow(*expr.right);
}

Selection RowsThatNeed(KernelScratch& scratch, Op op, const BoundExpr& operand, bool otherwise, const Vector& decides,
                       uint64_t begin, uint64_t count, Selection selection, bool narrow_decimals) {
  const auto cost = CostOf(operand, scratch, {begin, count, selection, narrow_decimals});
  if (cost == Cost::Low) return selection;
  if ((op == Op::And || op == Op::Or) && CanFailOnAnyRow(operand) && !MakesSeries(operand)) return selection;
  const auto total = selection ? selection->size() : count;
  LaneBlock lanes;
  // Calls word(row, bits) for each 64 rows, with a bit for each that needs the operand.
  const auto each = [&](const auto& word) {
    for (uint64_t at = 0; at < total; at += lanes.size()) {
      const LaneRows rows{at, std::min<uint64_t>(lanes.size(), total - at), selection ? selection->data() + at : nullptr};
      const auto valid = ReadBits(decides.validity, decides.offset, rows, true);
      const auto failed = ReadBits(decides.errors, 0, rows, false);
      RowBits is_true{};
      if (decides.kind == Vector::Bitmap) {
        is_true = ReadBits(reinterpret_cast<const uint8_t*>(decides.values), decides.offset, rows, false);
      } else if (op != Op::Coalesce) {
        LoadBlock(decides, rows, lanes);
        for (uint64_t i = 0; i < rows.count; ++i) lanes[i] = -int64_t{lanes[i] != 0};
        is_true = Pack(lanes, rows.count);
      }
      for (uint64_t i = 0; i < rows.count; i += 64) {
        const auto known = valid.words[i / 64], yes = is_true.words[i / 64] & known & ~failed.words[i / 64];
        const auto needed = op == Op::Coalesce ? ~known : op == Op::And ? ~known | is_true.words[i / 64] | failed.words[i / 64] :
                            op == Op::Or || otherwise ? ~yes : yes;
        word(at + i, needed & (UINT64_MAX >> (64 - std::min<uint64_t>(64, rows.count - i))));
      }
    }
  };
  uint64_t size = 0;
  each([&](uint64_t, uint64_t bits) { size += std::popcount(bits); });
  // A row costs a little more when it is one of a list. What is kept for all rows anyway would cost these twice.
  if (size > (cost == Cost::High ? total - total / 8 : total / 4) && (size == total || !MakesSeries(operand))) return selection;
  if (scratch.next == scratch.slots.size()) scratch.slots.emplace_back(scratch.slots.get_allocator().resource());
  auto& rows = scratch.slots[scratch.next++].rows;
  rows.resize(std::max<uint64_t>(size, 1));  // A list of no rows has a place too.
  auto* to = rows.data();
  each([&](uint64_t row, uint64_t bits) {
    for (; bits; bits &= bits - 1) {
      const auto next = row + std::countr_zero(bits);
      *to++ = selection ? (*selection)[next] : static_cast<uint32_t>(next);
    }
  });
  return Selection(std::span<const uint32_t>(rows.data(), size));
}

bool EvaluateCondition(KernelScratch& scratch, const BoundExpr& condition, std::span<const Column> batch, uint64_t begin,
                       uint64_t count, Selection selection, Vector& result) {
  // The test reads all rows, 64 at a time.
  if (selection && selection->size() < count / 16) return false;
  PredicateMask test;
  if (!test.Bind(condition, batch, begin, count)) return false;
  if (scratch.next == scratch.slots.size()) scratch.slots.emplace_back(scratch.slots.get_allocator().resource());
  auto& bits = scratch.slots[scratch.next++].validity;
  bits.resize((count + 63) / 64 * 8);
  for (uint64_t row = 0; row < count; row += 64) {
    const auto word = test.Mask(row, static_cast<unsigned>(std::min<uint64_t>(64, count - row)));
    std::memcpy(bits.data() + row / 8, &word, sizeof(word));
  }
  result = {Vector::Bitmap, reinterpret_cast<const std::byte*>(bits.data())};
  return true;
}

bool EvaluateChoice(const BoundExpr& expr, const Vector& left, const Vector& right, const Vector& other, uint64_t count,
                    Selection selection, KernelScratch::Slot& out, Vector& result) {
  const bool decide = expr.op == Op::IfElse, null_if = expr.op == Op::NullIf;
  if (!decide && !null_if && expr.op != Op::Coalesce && expr.op != Op::Greatest && expr.op != Op::Least) return false;
  const bool text = expr.type.has_byte_offsets(), decimal = expr.type.id() == TypeId::Decimal128;
  if (text && !decide && expr.op != Op::Coalesce) return false;
  const auto &yes = decide ? right : left, &no = decide ? other : right;
  const auto &yes_type = decide ? expr.right->type : expr.left->type, &no_type = decide ? expr.otherwise->type : expr.right->type;
  if (null_if && HowToCompare(yes_type, no_type) == SameBy::Row) return false;

  const auto run = [&]<class Lane>(std::pmr::vector<Lane>& values) {
    Side<Lane> a(yes, yes_type, expr.type), b(no, no_type, null_if ? no_type : expr.type);
    if (text && selection) values.assign(count, Lane{});  // Skipped rows must not keep views into another batch.
    else values.resize(count);
    Results results{};
    const auto bytes = (count + 7) / 8;
    // A null needs two of them, except in CASE.
    if (null_if || (decide ? a.HasNulls() || b.HasNulls() : a.HasNulls() && b.HasNulls())) {
      out.validity.assign(bytes, 0);
      result.validity = results.validity = out.validity.data();
    }
    if ((decide && left.errors) || a.CanFail() || b.CanFail()) {
      out.errors.assign(bytes, 0);
      results.errors = out.errors.data();
    }
    Choose(expr, left, a, b, count, selection, values.data(), results);
    if (results.failed) result.errors = out.errors.data();
    if constexpr (std::is_same_v<Lane, std::string_view>) result.strings = values.data();
    else result.values = reinterpret_cast<const std::byte*>(values.data());
  };
  // The second side of NULLIF can be a constant of more digits than the result has.
  const auto narrow = [](const Vector& side) {
    return side.kind == Vector::DecimalScalar ? static_cast<int64_t>(side.decimal) == side.decimal : side.kind != Vector::Decimal128;
  };
  if (text) {
    run(out.strings);
  } else if (!decimal) {
    result.kind = expr.type == Type::UInt64 ? Vector::UInt64 : Vector::Integers;
    run(out.values);
  } else if (expr.type.precision() <= 18 && narrow(yes) && narrow(no)) {
    result.kind = Vector::Decimal64;
    run(out.values);
  } else {
    result.kind = Vector::Decimal128;
    run(out.decimals);
  }
  return true;
}

bool EvaluateArms(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch,
                  uint64_t begin, uint64_t count, Selection selection, bool narrow_decimals, Vector& result) {
  if (expr.op != Op::IfElse || expr.otherwise->op != Op::IfElse || !count) return false;
  if (scratch.next == scratch.slots.size()) scratch.slots.emplace_back(scratch.slots.get_allocator().resource());
  auto* const memory = scratch.slots.get_allocator().resource();
  std::array<const BoundExpr*, kMostArms> arms;
  const auto size = RowsOfArms(expr, scratch, batch, begin, count, selection, narrow_decimals,
                               scratch.slots[scratch.next].values, arms);
  if (!size) return false;
  const auto* const bits = scratch.slots[scratch.next++].values.data();
  const auto words = (count + 63) / 64;
  // Of the arms that some row takes, and of the rest.
  std::pmr::vector<Arm> taken(memory);
  taken.reserve(size + 1);
  for (size_t k = 0; k <= size; ++k) {
    const auto* const rows_taken = bits + k * words;
    if (std::all_of(rows_taken, rows_taken + words, [](int64_t word) { return !word; })) continue;
    const auto& value = k < size ? *arms[k]->right : *arms[size - 1]->otherwise;
    const Vector decides{Vector::Bitmap, reinterpret_cast<const std::byte*>(rows_taken)};
    const auto rows = RowsThatNeed(scratch, Op::IfElse, value, false, decides, begin, count, selection, narrow_decimals);
    const KeptResults::Some some(scratch, selection, rows);
    taken.push_back({&value, rows_taken, Evaluate(scratch, value, batch, begin, count, rows, narrow_decimals)});
  }
  // Texts can borrow the bytes of what is below.
  if (!expr.type.has_byte_offsets()) scratch.next = slot + 1;
  result = TakeArms(expr, taken, count, selection, scratch.slots[slot]);
  return true;
}
}  // namespace quixote::detail
