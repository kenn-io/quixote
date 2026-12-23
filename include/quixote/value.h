// SPDX-License-Identifier: MIT
#pragma once
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "quixote/batch.h"

namespace quixote {
namespace detail { struct ValueAccess; }

// EXPERIMENTAL: this can still change.
// One value of a column type, or NULL. Hints for a table source hold them.
class QUIXOTE_EXPORT Value {
 public:
  // An Int64, a Float64, a Boolean or a Utf8 value. Each constructor takes only its own kind: a
  // string literal would turn into a bool otherwise, and 1 could be any number.
  template <std::signed_integral T>
  Value(T value) : Value(Type::Int64, value, {}) {}
  template <std::floating_point T>
  Value(T value) : Value(static_cast<double>(value), Type::Float64) {}
  template <std::same_as<bool> T>
  Value(T value) : Value(Type::Boolean, value, {}) {}
  template <std::convertible_to<std::string_view> T>
  Value(const T& text) : Value(Type::Utf8, 0, std::string(std::string_view(text))) {}
  Value(std::nullptr_t) = delete;
  static Value Null(Type type);

  const Type& type() const noexcept { return type_; }
  bool is_null() const noexcept { return null_; }

  // The value in C++. Each fails with ErrorCode::Type for NULL and for the wrong kind of type.
  // An integer type. Also the stored number of a date, time or timestamp in the unit of its type,
  // such as days for Date32. A UInt64 above INT64_MAX fails with ErrorCode::Invalid.
  int64_t as_int64() const;
  uint64_t as_uint64() const;            // An integer type. A negative value fails with ErrorCode::Invalid.
  double as_double() const;              // A floating-point or integer type.
  bool as_bool() const;                  // Boolean.
  const std::string& as_string() const;  // A text or binary type.

  // The text of a cast in SQL, with every digit of a decimal. "NULL" for NULL, and hexadecimal
  // digits for binary types.
  std::string ToString() const;

  // The same type and exactly the same value. So NaN equals itself, and -0.0 differs from 0.0.
  bool operator==(const Value& other) const;

 private:
  friend struct detail::ValueAccess;
  Value(Type type, int64_t bits, std::string text)
      : type_(std::move(type)), bits_(bits), high_(bits < 0 ? -1 : 0), text_(std::move(text)) {}
  Value(double value, Type type);
  [[noreturn]] void Reject(const char* wanted) const;

  Type type_;
  bool null_ = false;
  int64_t bits_;  // Integers, dates and times as they are, floating point as its bits.
  int64_t high_;  // With bits_ the 128 bits of a decimal.
  std::string text_;
};
}  // namespace quixote
