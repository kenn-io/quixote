// SPDX-License-Identifier: MIT
#include "value.h"
#include "batch.h"
#include "cast_text.h"
#include "temporal.h"
#include "quixote/error.h"
#include <bit>
#include <cmath>

namespace quixote {
namespace {
bool IsTemporal(const Type& type) { return type.is_date() || type.has_unit(); }
}  // namespace

Value Value::Null(Type type) {
  Value result(std::move(type), 0, {});
  result.null_ = true;
  return result;
}

Value Value::FromNumber(Type type, bool temporal, bool negative, uint64_t bits) {
  if (temporal ? !IsTemporal(type) : !type.integer_bits())
    throw EngineError(ErrorCode::Type, (temporal ? "not a type of dates, times or lengths of time: " : "not an integer type: ") + type.ToString());
  const auto width = detail::ValueBitWidth(type);
  const auto value = static_cast<int64_t>(bits);
  const bool fits = type.is_unsigned_integer() ? !negative && (width == 64 || bits >> width == 0)
                    : negative                 ? value >> (width - 1) == -1
                                               : bits >> (width - 1) == 0;
  if (!fits)
    throw EngineError(ErrorCode::Invalid, (negative ? std::to_string(value) : std::to_string(bits)) + " does not fit type " + type.ToString());
  return {std::move(type), value, {}};
}

Value Value::FromDecimal(Type type, int64_t high, uint64_t low, bool halves_fit) {
  if (type.id() != TypeId::Decimal128) throw EngineError(ErrorCode::Type, "not a decimal type: " + type.ToString());
  if (!halves_fit) throw EngineError(ErrorCode::Invalid, "the halves of a decimal are a signed and an unsigned 64-bit number");
  Value result(std::move(type), static_cast<int64_t>(low), {});
  result.high_ = high;
  const auto number = detail::ValueAccess::Decimal(result);
  if (!detail::FitsDecimal(number, result.type_))
    throw EngineError(ErrorCode::Invalid, result.ToString() + " does not fit type " + result.type_.ToString());
  return result;
}

void Value::Reject(const char* wanted) const {
  throw EngineError(ErrorCode::Type, (null_ ? "NULL" : "a value of type " + type_.ToString()) + " is not " + wanted);
}

int64_t Value::as_int64() const {
  if (null_ || !(type_.integer_bits() || IsTemporal(type_))) Reject("an integer, a date, a time or a length of time");
  if (type_ == Type::UInt64 && bits_ < 0)
    throw EngineError(ErrorCode::Invalid, ToString() + " does not fit a signed 64-bit integer");
  return bits_;
}

uint64_t Value::as_uint64() const {
  if (null_ || !type_.integer_bits()) Reject("an integer");
  if (type_ != Type::UInt64 && bits_ < 0)
    throw EngineError(ErrorCode::Invalid, ToString() + " does not fit an unsigned 64-bit integer");
  return static_cast<uint64_t>(bits_);
}

double Value::as_double() const {
  if (null_ || !type_.is_floating()) Reject("a floating-point number");
  if (type_ == Type::Float32) return std::bit_cast<float>(static_cast<int32_t>(bits_));
  return std::bit_cast<double>(bits_);
}

bool Value::as_bool() const {
  if (null_ || type_ != Type::Boolean) Reject("a boolean");
  return bits_ != 0;
}

std::string_view Value::as_string() const& {
  if (null_ || !type_.has_byte_offsets()) Reject("text or binary");
  return text_;
}

std::pair<int64_t, uint64_t> Value::as_decimal() const {
  if (null_ || type_.id() != TypeId::Decimal128) Reject("a decimal");
  return {high_, static_cast<uint64_t>(bits_)};
}

std::string Value::ToString() const {
  if (null_) return "NULL";
  if (type_.is_text()) return text_;
  if (type_.is_binary()) {
    constexpr char digits[] = "0123456789ABCDEF";
    std::string hex;
    for (const unsigned char byte : text_) (hex += digits[byte >> 4]) += digits[byte & 15];
    return hex;
  }
  char out[64];
  if (IsTemporal(type_))
    return {out, detail::FormatTemporal(bits_, type_, out)};
  if (type_.id() == TypeId::Decimal128)
    return {out, detail::FormatDecimal(detail::ValueAccess::Decimal(*this), type_.scale(), out)};
  if (type_ == Type::Float32) return {out, detail::FormatFloat(std::bit_cast<float>(static_cast<int32_t>(bits_)), out)};
  if (type_ == Type::Float64) return {out, detail::FormatFloat(std::bit_cast<double>(bits_), out)};
  if (type_ == Type::Boolean) return bits_ ? "true" : "false";
  return type_ == Type::UInt64 ? std::to_string(static_cast<uint64_t>(bits_)) : std::to_string(bits_);
}

bool Value::operator==(const Value& other) const {
  if (type_ != other.type_ || null_ != other.null_) return false;
  if (!null_ && type_.is_floating() && std::isnan(as_double())) return std::isnan(other.as_double());
  return bits_ == other.bits_ && high_ == other.high_ && text_ == other.text_;
}
}  // namespace quixote
