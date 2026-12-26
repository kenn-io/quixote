// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <bit>
#include <cstring>

#include "decimal.h"
#include "kernels_ext.h"
#include "simd_filter.h"

namespace quixote::detail {
template <class Fn>
inline void ForAll(uint64_t count, const Fn& fn) { for (uint64_t i = 0; i < count; ++i) fn(i); }

// The nulls and errors of a function of one or two operands that runs in blocks of rows. The result is null
// where an operand is, and fails where one failed, unless the other one is null.
class LaneStatus {
 public:
  // Without `can_fail`, only the operands can have errors.
  LaneStatus(const Vector& left, const Vector& right, uint64_t count, bool can_fail, KernelScratch::Slot& out, Vector& result)
      : left_(left), right_(right), out_(out), result_(result), nullable_(left.validity || right.validity),
        operands_fail_(left.errors || right.errors) {
    const auto bytes = (count + 7) / 8;
    if (nullable_) {
      out.validity.assign(bytes, 0);
      result.validity = out.validity.data();
    }
    if (can_fail || operands_fail_) out.errors.assign(bytes, 0);
  }

  // Calls this for each block before the others.
  void Begin(const LaneRows& rows) {
    if (nullable_ && rows.selected) for (uint64_t i = 0; i < rows.count; ++i) bits::SetBitTo(out_.validity.data(), rows[i], Valid(rows[i]));
    if (nullable_ && !rows.selected) for (uint64_t i = 0; i < rows.count; i += 64) {
      const auto count = static_cast<unsigned>(std::min<uint64_t>(64, rows.count - i));
      auto word = UINT64_MAX >> (64 - count);
      for (const auto* side : {&left_, &right_})
        if (side->validity) word &= ValidityMask(side->validity, side->offset + rows.begin + i, count);
      std::memcpy(out_.validity.data() + (rows.begin + i) / 8, &word, (count + 7) / 8);
    }
    if (operands_fail_) for (uint64_t i = 0; i < rows.count; ++i) if (Valid(rows[i]) && OperandFailed(rows[i])) Fail(rows[i]);
  }
  bool NeedsAll() const { return !nullable_ && !operands_fail_; }
  // Calls this for each null in a block that has no filter, by its place in the block. Use it after Begin().
  template <class Fn>
  void ForNulls(const LaneRows& rows, const Fn& fn) const {
    if (nullable_) for (uint64_t at = 0; at < rows.count; at += 64) {
      const auto count = std::min<uint64_t>(64, rows.count - at);
      uint64_t valid = 0;
      std::memcpy(&valid, out_.validity.data() + (rows.begin + at) / 8, (count + 7) / 8);
      for (auto nulls = ~valid & (UINT64_MAX >> (64 - count)); nulls; nulls &= nulls - 1) fn(at + std::countr_zero(nulls));
    }
  }
  // Whether the row needs a value. A null has any in storage, which must not lead to an error.
  bool Needs(uint64_t row) const { return Valid(row) && !OperandFailed(row); }
  void Fail(uint64_t row) {
    bits::SetBitTo(out_.errors.data(), row, true);
    result_.errors = out_.errors.data();
  }

 private:
  bool Valid(uint64_t row) const { return IsValid(left_, row) && IsValid(right_, row); }
  bool OperandFailed(uint64_t row) const {
    return (left_.errors && bits::GetBit(left_.errors, row)) || (right_.errors && bits::GetBit(right_.errors, row));
  }
  const Vector& left_;
  const Vector& right_;
  KernelScratch::Slot& out_;
  Vector& result_;
  const bool nullable_, operands_fail_;
};

// Divides numbers from 0 to 2^63 by the same divisor, from 2 on: the product with the rounded-up reciprocal has an
// error of less than one part of the divisor.
struct Reciprocal {
  explicit constexpr Reciprocal(uint64_t divisor) : divisor(divisor), shift(std::bit_width(divisor - 1) - 1) {
    factor = static_cast<uint64_t>(((UInt128{1} << (64 + shift)) + divisor - 1) / divisor);
  }
  constexpr uint64_t Quotient(uint64_t value) const { return static_cast<uint64_t>(UInt128{value} * factor >> 64) >> shift; }
  // Rounds toward the smaller number. The complement of a negative number is one less than its magnitude.
  constexpr int64_t Floor(int64_t value) const {
    const auto sign = value >> 63;
    return static_cast<int64_t>(Quotient(static_cast<uint64_t>(value ^ sign))) ^ sign;
  }
  uint64_t divisor, factor = 0;
  int shift;
};
}  // namespace quixote::detail
