// SPDX-License-Identifier: MIT
#pragma once
#include "decimal.h"
#include "quixote/value.h"

namespace quixote::detail {
struct ValueAccess {
  // `bits` and `text` as a literal expression of this type holds them.
  static Value Make(Type type, int64_t bits, std::string text = {}) {
    if (type == Type::Float32) bits = static_cast<int32_t>(bits);  // A literal can lack the sign extension.
    return {std::move(type), bits, std::move(text)};
  }
  static Value Decimal(Type type, Int128 value) {
    Value result(std::move(type), static_cast<int64_t>(value), {});
    result.high_ = static_cast<int64_t>(value >> 64);
    return result;
  }
  static int64_t Bits(const Value& value) { return value.bits_; }
  static Int128 Decimal(const Value& value) {
    return static_cast<Int128>((static_cast<unsigned __int128>(static_cast<uint64_t>(value.high_)) << 64) |
                               static_cast<uint64_t>(value.bits_));
  }
};
}  // namespace quixote::detail
