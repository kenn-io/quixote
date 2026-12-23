// SPDX-License-Identifier: MIT
#include "value.h"
#include "cast_text.h"
#include "temporal.h"
#include "quixote/error.h"
#include <bit>

namespace quixote {
Value::Value(double value, Type type) : Value(std::move(type), std::bit_cast<int64_t>(value), {}) {}

Value Value::Null(Type type) {
  Value result(std::move(type), 0, {});
  result.null_ = true;
  return result;
}

void Value::Reject(const char* wanted) const {
  throw EngineError(ErrorCode::Type, (null_ ? "NULL" : "a value of type " + type_.ToString()) + " is not " + wanted);
}

int64_t Value::as_int64() const {
  if (null_ || !(type_.integer_bits() || type_.is_date() || type_.is_time() || type_.id() == TypeId::Timestamp))
    Reject("an integer, date or time");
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
  if (null_ || !(type_.is_floating() || type_.integer_bits())) Reject("a number");
  if (type_ == Type::Float64) return std::bit_cast<double>(bits_);
  if (type_ == Type::Float32) return std::bit_cast<float>(static_cast<int32_t>(bits_));
  return type_ == Type::UInt64 ? static_cast<double>(static_cast<uint64_t>(bits_)) : static_cast<double>(bits_);
}

bool Value::as_bool() const {
  if (null_ || type_ != Type::Boolean) Reject("a boolean");
  return bits_ != 0;
}

const std::string& Value::as_string() const {
  if (null_ || !type_.has_byte_offsets()) Reject("text or binary");
  return text_;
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
  if (type_.is_date() || type_.is_time() || type_.id() == TypeId::Timestamp)
    return {out, detail::FormatTemporal(bits_, type_, out)};
  if (type_.id() == TypeId::Decimal128)
    return {out, detail::FormatDecimal(detail::ValueAccess::Decimal(*this), type_.scale(), out)};
  if (type_ == Type::Float32) return {out, detail::FormatFloat(std::bit_cast<float>(static_cast<int32_t>(bits_)), out)};
  if (type_ == Type::Float64) return {out, detail::FormatFloat(std::bit_cast<double>(bits_), out)};
  if (type_ == Type::Boolean) return bits_ ? "true" : "false";
  return type_ == Type::UInt64 ? std::to_string(static_cast<uint64_t>(bits_)) : std::to_string(bits_);
}

bool Value::operator==(const Value& other) const {
  return type_ == other.type_ && null_ == other.null_ && bits_ == other.bits_ && high_ == other.high_ && text_ == other.text_;
}
}  // namespace quixote
