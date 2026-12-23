// SPDX-License-Identifier: MIT
// quixote::Value: one value of a column type, as a host gets it.
#include <cmath>
#include <functional>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "check.h"
#include "quixote/error.h"
#include "quixote/value.h"
#include "value.h"

using namespace quixote;
using detail::ValueAccess;

namespace {
template <class F>
std::optional<ErrorCode> Fails(F read) {
  try { (void)read(); }
  catch (const EngineError& error) { return error.code(); }
  return {};
}

// What a value gives in each way to read it.
struct Expected {
  Value value;
  std::optional<int64_t> integer;
  std::optional<double> number;
  std::optional<bool> boolean;
  std::optional<std::string> bytes;
  std::string text;
};

void EachTypeReadsAsItsOwnKind() {
  const auto int128 = [](int64_t high, uint64_t low) { return (static_cast<detail::Int128>(high) << 64) + low; };
  const std::vector<Expected> values{
      {5, 5, 5.0, {}, {}, "5"},
      {int8_t{-3}, -3, -3.0, {}, {}, "-3"},
      {ValueAccess::Make(Type::UInt8, 255), 255, 255.0, {}, {}, "255"},
      {ValueAccess::Make(Type::UInt64, 7), 7, 7.0, {}, {}, "7"},
      {0.5, {}, 0.5, {}, {}, "0.5"},
      {0.5F, {}, 0.5, {}, {}, "0.5"},
      {ValueAccess::Make(Type::Float32, std::bit_cast<int32_t>(-0.1F)), {}, -0.1F, {}, {}, "-0.1"},
      {true, {}, {}, true, {}, "true"},
      {false, {}, {}, false, {}, "false"},
      {"row_7", {}, {}, {}, "row_7", "row_7"},
      {std::string("a\0b", 3), {}, {}, {}, std::string("a\0b", 3), std::string("a\0b", 3)},
      {std::string_view(), {}, {}, {}, "", ""},
      {ValueAccess::Make(Type::LargeUtf8(), 0, "x"), {}, {}, {}, "x", "x"},
      {ValueAccess::Make(Type::Binary(), 0, "\x01\xff"), {}, {}, {}, "\x01\xff", "01FF"},
      {ValueAccess::Make(Type::Date32, 31), 31, {}, {}, {}, "1970-02-01"},
      {ValueAccess::Make(Type::Date64(), 86400000), 86400000, {}, {}, {}, "1970-01-02"},
      {ValueAccess::Make(Type::TimestampUs(), -1), -1, {}, {}, {}, "1969-12-31 23:59:59.999999"},
      {ValueAccess::Make(Type::Time(TimeUnit::Second), 61), 61, {}, {}, {}, "00:01:01"},
      {ValueAccess::Decimal(Type::Decimal128(10, 2), -5), {}, {}, {}, {}, "-0.05"},
      {ValueAccess::Decimal(Type::Decimal128(38, 0), int128(1, 1)), {}, {}, {}, {}, "18446744073709551617"},
      {Value::Null(Type::Int64), {}, {}, {}, {}, "NULL"},
      {Value::Null(Type::Utf8), {}, {}, {}, {}, "NULL"},
  };
  for (const auto& [value, integer, number, boolean, bytes, text] : values) {
    const auto check = [&](const auto& expected, auto read) {
      if (expected) CHECK(read() == *expected);
      else CHECK(Fails(read) == ErrorCode::Type);
    };
    try {
      check(integer, [&] { return value.as_int64(); });
      check(number, [&] { return value.as_double(); });
      check(boolean, [&] { return value.as_bool(); });
      check(bytes, [&] { return value.as_string(); });
      if (value.ToString() != text) throw std::runtime_error("text is " + value.ToString());
    } catch (const std::exception& error) {
      throw std::runtime_error(value.type().ToString() + " " + text + ": " + error.what());
    }
  }
  // No signed type holds the first of these, and no unsigned type the second.
  const auto large = ValueAccess::Make(Type::UInt64, -1);
  CHECK(Fails([&] { return large.as_int64(); }) == ErrorCode::Invalid && large.as_uint64() == UINT64_MAX);
  CHECK(Fails([] { return Value(-1).as_uint64(); }) == ErrorCode::Invalid && Value(5).as_uint64() == 5);
  for (const auto& other : {Value(0.5), Value("5"), Value(true), Value::Null(Type::UInt64), ValueAccess::Make(Type::Date32, 5)})
    CHECK(Fails([&] { return other.as_uint64(); }) == ErrorCode::Type);
  CHECK(large.as_double() == 18446744073709551615.0 && large.ToString() == "18446744073709551615");
}

// Conversions that C++ would make on its own.
void EachConstructorTakesOnlyItsKind() {
  const char* text = "a";
  char buffer[] = "a";
  CHECK(Value("a").type() == Type::Utf8 && Value(text).type() == Type::Utf8 && Value(buffer).type() == Type::Utf8);
  CHECK(Value(std::string("a")).type() == Type::Utf8 && Value(std::string_view("a")).type() == Type::Utf8);
  CHECK(Value(1).type() == Type::Int64 && Value(1L).type() == Type::Int64 && Value(1LL).type() == Type::Int64);
  CHECK(Value(1.0).type() == Type::Float64 && Value(1.0F).type() == Type::Float64);
  CHECK(Value(true).type() == Type::Boolean && Value(1 == 1).type() == Type::Boolean);
  static_assert(!std::is_constructible_v<Value, std::nullptr_t>);
  static_assert(!std::is_constructible_v<Value, const void*>);
  static_assert(!std::is_constructible_v<Value, const int*>);
  static_assert(!std::is_constructible_v<Value, unsigned>);
  static_assert(!std::is_constructible_v<Value, uint64_t>);
}

void EqualMeansTheSameTypeAndValue() {
  CHECK(Value(5) == Value(int64_t{5}) && Value("a") == Value(std::string("a")));
  CHECK(Value(5) != Value(6) && Value("a") != Value("b"));
  CHECK(Value(1) != Value(1.0) && Value(1) != Value(true));
  CHECK(Value("a") != ValueAccess::Make(Type::Binary(), 0, "a"));
  CHECK(Value::Null(Type::Int64) == Value::Null(Type::Int64));
  CHECK(Value::Null(Type::Int64) != Value::Null(Type::Utf8) && Value::Null(Type::Int64) != Value(0));
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  CHECK(Value(nan) == Value(nan) && Value(0.0) != Value(-0.0));
  const auto decimal = [](detail::Int128 value) { return ValueAccess::Decimal(Type::Decimal128(38, 0), value); };
  CHECK(decimal(5) == decimal(5) && decimal(5) != decimal(5 + (detail::Int128{1} << 64)));
  CHECK(ValueAccess::Decimal(decimal(-7)) == -7);
}
}  // namespace

int main() {
  try {
    EachTypeReadsAsItsOwnKind();
    EachConstructorTakesOnlyItsKind();
    EqualMeansTheSameTypeAndValue();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
