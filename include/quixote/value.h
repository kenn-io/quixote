// SPDX-License-Identifier: MIT
#pragma once
#include <bit>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>

#include "quixote/batch.h"

namespace quixote {
namespace detail { struct ValueAccess; }

namespace detail {
// No bool, character or floating-point number, which C++ would convert.
template <class T>
concept WholeNumber = std::integral<T> && sizeof(T) <= 8 && !std::same_as<T, bool> && !std::same_as<T, char> &&
                      !std::same_as<T, wchar_t> && !std::same_as<T, char8_t> && !std::same_as<T, char16_t> &&
                      !std::same_as<T, char32_t>;
}  // namespace detail

// EXPERIMENTAL: this can still change.
// One value of a column type, or NULL. Nothing converts to it on its own: the name of the function says
// the type. A number that does not fit the type fails with ErrorCode::Invalid. C++ does not get to
// convert it first.
class QUIXOTE_EXPORT Value {
 public:
  static Value Null(Type type);
  static Value Int64(detail::WholeNumber auto value) { return Integer(Type::Int64, value); }
  static Value UInt64(detail::WholeNumber auto value) { return Integer(Type::UInt64, value); }
  static Value Float64(std::same_as<double> auto value) { return {Type::Float64, std::bit_cast<int64_t>(value), {}}; }
  static Value Float64(std::same_as<float> auto value) { return Float64(static_cast<double>(value)); }
  static Value Float32(std::same_as<float> auto value) { return {Type::Float32, std::bit_cast<int32_t>(value), {}}; }
  static Value Boolean(std::same_as<bool> auto value) { return {Type::Boolean, value, {}}; }
  static Value Utf8(std::string_view text) { return {Type::Utf8, 0, std::string(text)}; }
  static Value LargeUtf8(std::string_view text) { return {Type::LargeUtf8(), 0, std::string(text)}; }
  static Value Binary(std::string_view bytes) { return {Type::Binary(), 0, std::string(bytes)}; }
  static Value LargeBinary(std::string_view bytes) { return {Type::LargeBinary(), 0, std::string(bytes)}; }
  static Value Utf8(std::nullptr_t) = delete;
  static Value LargeUtf8(std::nullptr_t) = delete;
  static Value Binary(std::nullptr_t) = delete;
  static Value LargeBinary(std::nullptr_t) = delete;
  // These three fail with ErrorCode::Type for another kind of type.
  static Value Integer(Type type, detail::WholeNumber auto value) {  // Any type of whole numbers.
    return FromNumber(std::move(type), false, value < 0, static_cast<uint64_t>(value));
  }
  // Any date, time or timestamp type, with the number that a column of it stores: days since 1970 for
  // Date32, milliseconds for Date64, and else the unit of the type. Checks the width of the column only,
  // so a time can be negative or past the end of the day.
  static Value Temporal(Type type, detail::WholeNumber auto value) {
    return FromNumber(std::move(type), true, value < 0, static_cast<uint64_t>(value));
  }
  // The 128 bits of the number without its decimal point.
  static Value Decimal(Type type, detail::WholeNumber auto high, detail::WholeNumber auto low) {
    return FromDecimal(std::move(type), static_cast<int64_t>(high), static_cast<uint64_t>(low),
                       std::in_range<int64_t>(high) && std::in_range<uint64_t>(low));
  }

  const Type& type() const& noexcept { return type_; }
  Type type() const&& { return type(); }
  bool is_null() const noexcept { return null_; }

  // The value in C++, exactly. Each fails with ErrorCode::Type for NULL and for another kind of type.
  // An integer type, or the stored number of a date, time or timestamp in the unit of its type. A
  // UInt64 above INT64_MAX fails with ErrorCode::Invalid.
  int64_t as_int64() const;
  uint64_t as_uint64() const;  // An integer type. ErrorCode::Invalid if it is negative.
  double as_double() const;    // A floating-point type.
  bool as_bool() const;        // Boolean.
  // A text or binary type. The bytes can contain zeros. Valid as long as this Value.
  std::string_view as_string() const&;
  std::string_view as_string() const&& = delete;
  std::pair<int64_t, uint64_t> as_decimal() const;  // As for Decimal(): the high and the low half.

  // The text of a cast in SQL, with every digit of a decimal. "NULL" for NULL, and hexadecimal
  // digits for binary types.
  std::string ToString() const;

  // The same type and the same value. Any NaN equals any other, and -0.0 differs from 0.0.
  bool operator==(const Value& other) const;

 private:
  friend struct detail::ValueAccess;
  // `bits` in two's complement if the number is negative.
  static Value FromNumber(Type type, bool temporal, bool negative, uint64_t bits);
  static Value FromDecimal(Type type, int64_t high, uint64_t low, bool halves_fit);
  Value(Type type, int64_t bits, std::string text)
      : type_(std::move(type)), bits_(bits), high_(bits < 0 ? -1 : 0), text_(std::move(text)) {}
  [[noreturn]] void Reject(const char* wanted) const;

  Type type_;
  bool null_ = false;
  int64_t bits_;  // Integers, dates and times as they are, floating point as its bits.
  int64_t high_;  // With bits_ the 128 bits of a decimal.
  std::string text_;
};
}  // namespace quixote
