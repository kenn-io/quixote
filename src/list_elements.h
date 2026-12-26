// SPDX-License-Identifier: MIT
#pragma once
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "nested.h"

namespace quixote::detail {
// The elements of all new lists, one after the other.
class Elements {
 public:
  Elements(const Type& type, uint64_t total, NestedRow* nested, uint8_t* validity, KernelScratch::Slot& out)
      : type_(type), nested_(nested), validity_(validity), out_(out) {
    if (type.is_nested()) vector_.nested_rows = nested;
    else if (type.has_byte_offsets()) {
      out.strings.resize(total);
      vector_.strings = out.strings.data();
    } else if (type.id() == TypeId::Decimal128) {
      out.decimals.resize(total);
      vector_.kind = Vector::Decimal128;
      vector_.values = reinterpret_cast<const std::byte*>(out.decimals.data());
    } else {
      out.values.resize(total);
      vector_.kind = type == Type::UInt64 ? Vector::UInt64 : Vector::Integers;
      vector_.values = reinterpret_cast<const std::byte*>(out.values.data());
    }
  }
  void Set(uint64_t to, const CellValue& value) {
    if (!value.valid) SetNull(to);
    else if (type_.is_nested()) nested_[to] = value.nested;
    else if (type_.has_byte_offsets()) out_.strings[to] = value.text;
    else if (type_.id() == TypeId::Decimal128) out_.decimals[to] = value.number;
    else out_.values[to] = static_cast<int64_t>(value.number);
  }
  // Copies values that are not nested. `runs(copy)` calls copy(to, at, size) for those that follow each other.
  template <class Runs>
  void Copy(const Vector& from, const Runs& runs) {
    const auto copy = [&](const auto& set) {
      if (!from.validity) return runs([&](uint64_t to, uint64_t at, uint64_t size) { for (uint64_t i = 0; i < size; ++i) set(to + i, at + i); });
      runs([&](uint64_t to, uint64_t at, uint64_t size) {
        for (uint64_t i = 0; i < size; ++i)
          if (IsValid(from, at + i)) set(to + i, at + i);
          else SetNull(to + i);
      });
    };
    if (type_.has_byte_offsets())
      return copy([&, to_ = out_.strings.data()](uint64_t to, uint64_t at) { to_[to] = *ReadString(from, at); });
    VisitTypedValues(type_, from, [&](const auto& read) {
      if constexpr (std::is_same_v<decltype(read(0)), Int128>) copy([&, to_ = out_.decimals.data()](uint64_t to, uint64_t at) { to_[to] = read(at); });
      else copy([&, to_ = out_.values.data()](uint64_t to, uint64_t at) { to_[to] = read(at); });
    });
  }
  Vector vector() {
    if (nulls_) vector_.validity = validity_;
    return vector_;
  }

 private:
  void SetNull(uint64_t to) {
    bits::SetBitTo(validity_, static_cast<int64_t>(to), false);
    nulls_ = true;
  }
  const Type& type_;
  NestedRow* const nested_;
  uint8_t* const validity_;
  KernelScratch::Slot& out_;
  bool nulls_ = false;
  Vector vector_;
};
}  // namespace quixote::detail
