// SPDX-License-Identifier: MIT
// quixote::Value: one value of a column type, as a host gets it.
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "check.h"
#include "quixote/error.h"
#include "quixote/query.h"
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
  std::optional<uint64_t> unsigned_integer;
  std::optional<double> number;
  std::optional<bool> boolean;
  std::optional<std::string> bytes;
  std::optional<std::pair<int64_t, uint64_t>> decimal;
  std::string text;
};

template <class T> concept Literal = requires(T value) { Lit(value); };
static_assert(Literal<const char*> && Literal<char*> && Literal<std::string> && Literal<std::string_view> && Literal<bool>);
static_assert(!Literal<std::nullptr_t> && !Literal<int*> && !Literal<const void*> && !Literal<const Type*>);

// A view of a part of a temporary would point to nothing, so there is none. In place of a reference it gives a copy.
template <class T> concept HasBatches = requires(T&& value) { std::forward<T>(value).batches(); };
template <class T> concept HasFields = requires(T&& value) { std::forward<T>(value).fields(); };
template <class T> concept HasZone = requires(T&& value) { std::forward<T>(value).timezone(); };
template <class T> concept HasText = requires(T&& value) { std::forward<T>(value).as_string(); };
static_assert(HasBatches<const Table&> && !HasBatches<Table> && !HasBatches<const Table>);
static_assert(HasText<const Value&> && !HasText<Value> && !HasText<const Value>);
static_assert(HasFields<const Type&> && !HasFields<Type> && !HasFields<const Type>);
static_assert(HasZone<const Type&> && !HasZone<Type> && !HasZone<const Type>);
template <class T> using SchemaOf = decltype(std::declval<T>().schema());
static_assert(std::is_same_v<SchemaOf<const Table&>, const Schema&> && std::is_same_v<SchemaOf<Table>, Schema>);
static_assert(std::is_same_v<SchemaOf<const Batch&>, const Schema&> && std::is_same_v<SchemaOf<Batch>, Schema>);
static_assert(std::is_same_v<SchemaOf<const Query&>, const Schema&> && std::is_same_v<SchemaOf<Query>, Schema>);
static_assert(std::is_same_v<SchemaOf<const ResultStream&>, const Schema&> && std::is_same_v<SchemaOf<ResultStream>, Schema>);
static_assert(std::is_same_v<SchemaOf<const Table>, Schema> && std::is_same_v<SchemaOf<const Batch>, Schema> && std::is_same_v<SchemaOf<const Query>, Schema>);
static_assert(std::is_same_v<decltype(std::declval<const Type>().key_field()), Field> && std::is_same_v<decltype(std::declval<const Type>().item_field()), Field>);
static_assert(std::is_same_v<decltype(std::declval<Type>().value_field()), Field> && std::is_same_v<decltype(std::declval<Value>().type()), Type>);

void TextIsATextLiteral() {
  char written[] = "east";
  const std::string text(written);
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  const auto runtime = Runtime::Make({.cpu_threads = 1, .memory_limit = 64 << 20});
  Session session(runtime, 16 << 20);
  const auto query = session.FromTable(Table::FromBatches(schema, {})).Select(
      {Lit("east").Alias("a"), Lit(written).Alias("b"), Lit(text).Alias("c"), Lit(std::string_view(text)).Alias("d"), Lit(true).Alias("e")});
  for (size_t i = 0; i < 4; ++i) CHECK(query.schema().fields[i].type == Type::Utf8);
  CHECK(query.schema().fields[4].type == Type::Boolean);
  // The copy that a temporary gives lives as long as the loop.
  std::string names;
  for (const auto& field : session.FromTable(Table::FromBatches(schema, {})).Select({Lit("a").Alias("one"), Lit("b").Alias("two")}).schema().fields)
    names += field.name + ' ';
  CHECK(names == "one two ");
}

void EachTypeReadsAsItsOwnKind() {
  const auto integer = [](Value value, int64_t number, std::string text) {
    return Expected{std::move(value), number, number < 0 ? std::nullopt : std::optional<uint64_t>(number), {}, {}, {}, {}, std::move(text)};
  };
  const auto temporal = [](Type type, int64_t number, std::string text) {
    return Expected{Value::Temporal(type, number), number, {}, {}, {}, {}, {}, std::move(text)};
  };
  const auto floating = [](Value value, double number, std::string text) {
    return Expected{std::move(value), {}, {}, number, {}, {}, {}, std::move(text)};
  };
  const auto bytes = [](Value value, std::string content, std::string text) {
    return Expected{std::move(value), {}, {}, {}, {}, std::move(content), {}, std::move(text)};
  };
  const auto decimal = [](Type type, int64_t high, uint64_t low, std::string text) {
    return Expected{Value::Decimal(type, high, low), {}, {}, {}, {}, {}, std::pair(high, low), std::move(text)};
  };
  const std::string with_zero("a\0b", 3);
  const std::vector<Expected> values{
      integer(Value::Int64(5), 5, "5"),
      integer(Value::Int64(INT64_MIN), INT64_MIN, "-9223372036854775808"),
      integer(Value::Integer(Type::Int64, -1), -1, "-1"),
      integer(Value::Integer(Type::Int8, -3), -3, "-3"),
      integer(Value::Integer(Type::UInt8, 255), 255, "255"),
      integer(Value::UInt64(7), 7, "7"),
      floating(Value::Float64(0.5), 0.5, "0.5"),
      floating(Value::Float32(-0.1F), -0.1F, "-0.1"),
      {Value::Boolean(true), {}, {}, {}, true, {}, {}, "true"},
      {Value::Boolean(false), {}, {}, {}, false, {}, {}, "false"},
      bytes(Value::Utf8("row_7"), "row_7", "row_7"),
      bytes(Value::Utf8(with_zero), with_zero, with_zero),
      bytes(Value::Utf8(""), "", ""),
      bytes(Value::Binary("\x01\xff"), "\x01\xff", "01FF"),
      bytes(Value::LargeUtf8("x"), "x", "x"),
      bytes(Value::LargeBinary("\x01"), "\x01", "01"),
      temporal(Type::Date32, 31, "1970-02-01"),
      temporal(Type::Date64(), 86400000, "1970-01-02"),
      temporal(Type::TimestampUs(), -1, "1969-12-31 23:59:59.999999"),
      temporal(Type::Time(TimeUnit::Second), 61, "00:01:01"),
      temporal(Type::Duration(TimeUnit::Micro), -5400000001, "-01:30:00.000001"),
      temporal(Type::Duration(TimeUnit::Second), INT64_MIN, "-106751991167300 days -15:30:08"),
      decimal(Type::Decimal128(10, 2), -1, static_cast<uint64_t>(-5), "-0.05"),
      decimal(Type::Decimal128(38, 0), 1, 1, "18446744073709551617"),
      {Value::Null(Type::Int64), {}, {}, {}, {}, {}, {}, "NULL"},
      {Value::Null(Type::Utf8), {}, {}, {}, {}, {}, {}, "NULL"},
      {Value::Null(Type::Decimal128(10, 2)), {}, {}, {}, {}, {}, {}, "NULL"},
  };
  for (const auto& expected : values) {
    const auto& value = expected.value;
    const auto check = [&](const auto& wanted, auto read) {
      if (wanted) CHECK(read() == *wanted);
      else CHECK(Fails(read) == ErrorCode::Type);
    };
    try {
      check(expected.integer, [&] { return value.as_int64(); });
      if (expected.unsigned_integer || !expected.integer || !value.type().integer_bits())
        check(expected.unsigned_integer, [&] { return value.as_uint64(); });
      else
        CHECK(Fails([&] { return value.as_uint64(); }) == ErrorCode::Invalid);  // negative
      check(expected.number, [&] { return value.as_double(); });
      check(expected.boolean, [&] { return value.as_bool(); });
      check(expected.bytes, [&] { return value.as_string(); });
      check(expected.decimal, [&] { return value.as_decimal(); });
      if (value.ToString() != expected.text) throw std::runtime_error("text is " + value.ToString());
    } catch (const std::exception& error) {
      throw std::runtime_error(value.type().ToString() + " " + expected.text + ": " + error.what());
    }
  }
  // No signed type holds this one.
  const auto large = Value::UInt64(UINT64_MAX);
  CHECK(Fails([&] { return large.as_int64(); }) == ErrorCode::Invalid && large.as_uint64() == UINT64_MAX);
  CHECK(large.ToString() == "18446744073709551615");
}

void AValueFitsItsType() {
  struct Limits { Type type; int64_t low, high; };
  for (const auto& [type, low, high] : {Limits{Type::Int8, -128, 127}, {Type::Int16, -32768, 32767}, {Type::UInt8, 0, 255},
                                        {Type::UInt32, 0, 4294967295}, {Type::Date32, INT32_MIN, INT32_MAX},
                                        {Type::Time(TimeUnit::Second), INT32_MIN, INT32_MAX}}) {
    const auto make = [](const Type& t, int64_t value) { return t.integer_bits() ? Value::Integer(t, value) : Value::Temporal(t, value); };
    CHECK(make(type, low).as_int64() == low && make(type, high).as_int64() == high);
    CHECK(Fails([&] { return make(type, low - 1); }) == ErrorCode::Invalid);
    CHECK(Fails([&] { return make(type, high + 1); }) == ErrorCode::Invalid);
  }
  for (const auto end : {INT64_MIN, INT64_MAX}) {
    CHECK(Value::Integer(Type::Int64, end).as_int64() == end);
    for (const auto& type : {Type::TimestampUs(), Type::Date64()}) CHECK(Value::Temporal(type, end).as_int64() == end);
  }
  CHECK(Value::Integer(Type::UInt64, INT64_MAX) == Value::UInt64(INT64_MAX));
  CHECK(Value::Integer(Type::UInt64, UINT64_MAX).as_uint64() == UINT64_MAX);
  // C++ would make other numbers of these.
  CHECK(Fails([] { return Value::Integer(Type::UInt64, -1); }) == ErrorCode::Invalid);
  CHECK(Fails([] { return Value::UInt64(-1); }) == ErrorCode::Invalid);
  CHECK(Fails([] { return Value::Int64(UINT64_MAX); }) == ErrorCode::Invalid);
  CHECK(Fails([] { return Value::Integer(Type::Int8, UINT64_MAX); }) == ErrorCode::Invalid);
  CHECK(Fails([] { return Value::Integer(Type::UInt8, int8_t{-1}); }) == ErrorCode::Invalid);
  CHECK(Fails([] { return Value::Temporal(Type::Date32, UINT64_MAX); }) == ErrorCode::Invalid);
  for (const auto& type : {Type(Type::Boolean), Type(Type::Float64), Type(Type::Utf8), Type::Decimal128(10, 2)}) {
    CHECK(Fails([&] { return Value::Integer(type, 1); }) == ErrorCode::Type);
    CHECK(Fails([&] { return Value::Temporal(type, 1); }) == ErrorCode::Type);
  }
  // A number of days is not a number, and the other way round.
  CHECK(Fails([] { return Value::Integer(Type::Date32, 1); }) == ErrorCode::Type);
  CHECK(Fails([] { return Value::Temporal(Type::Int64, 1); }) == ErrorCode::Type);

  CHECK(Value::Decimal(Type::Decimal128(3, 1), 0, 999).ToString() == "99.9");
  CHECK(Fails([] { return Value::Decimal(Type::Decimal128(3, 1), 0, 1000); }) == ErrorCode::Invalid);
  CHECK(Fails([] { return Value::Decimal(Type::Decimal128(3, 1), -1, static_cast<uint64_t>(-1000)); }) == ErrorCode::Invalid);
  CHECK(Fails([] { return Value::Decimal(Type::Decimal128(38, 0), INT64_MIN, 0); }) == ErrorCode::Invalid);
  CHECK(Fails([] { return Value::Decimal(Type::Int64, 0, 1); }) == ErrorCode::Type);
  CHECK(Fails([] { return Value::Decimal(Type::Decimal128(38, 2), 0, -5); }) == ErrorCode::Invalid);
  CHECK(Fails([] { return Value::Decimal(Type::Decimal128(38, 2), UINT64_MAX, 5); }) == ErrorCode::Invalid);
}

void EqualMeansTheSameTypeAndValue() {
  CHECK(Value::Int64(5) == Value::Integer(Type::Int64, 5) && Value::Int64(5) != Value::Int64(6));
  CHECK(Value::Int64(5) != Value::UInt64(5) && Value::Int64(1) != Value::Float64(1.0) && Value::Int64(1) != Value::Boolean(true));
  CHECK(Value::Utf8("a") == Value::Utf8(std::string("a")) && Value::Utf8("a") != Value::Utf8("b"));
  CHECK(Value::Utf8("a") != Value::Binary("a"));
  CHECK(Value::Null(Type::Int64) == Value::Null(Type::Int64) && Value::Null(Type::Int64) != Value::Null(Type::Utf8));
  CHECK(Value::Null(Type::Int64) != Value::Int64(0) && Value::Null(Type::Utf8) != Value::Utf8(""));
  const auto nan = std::numeric_limits<double>::quiet_NaN();
  CHECK(Value::Float64(nan) == Value::Float64(-nan) && Value::Float64(nan) != Value::Float64(1.0));
  CHECK(Value::Float32(std::nanf("1")) == Value::Float32(-std::nanf("2")) && Value::Float32(1.0F) != Value::Float32(std::nanf("")));
  CHECK(Value::Float64(nan) != Value::Null(Type::Float64) && Value::Float64(nan) != Value::Float32(std::nanf("")));
  CHECK(Value::Float64(0.0) != Value::Float64(-0.0) && Value::Float32(0.0F) != Value::Float32(-0.0F));
  const auto wide = Type::Decimal128(38, 0);
  CHECK(Value::Decimal(wide, 0, 5) == Value::Decimal(wide, 0, 5) && Value::Decimal(wide, 0, 5) != Value::Decimal(wide, 1, 5));
  CHECK(ValueAccess::Decimal(Value::Decimal(wide, -1, static_cast<uint64_t>(-7))) == -7);
}

// C++ would turn a text into a bool and take 1 for any number.
static_assert(!std::is_convertible_v<const char*, Value> && !std::is_constructible_v<Value, const char*>);
static_assert(!std::is_constructible_v<Value, int> && !std::is_constructible_v<Value, bool>);
static_assert(!std::is_constructible_v<Value, double> && !std::is_constructible_v<Value, std::string>);
template <class T> concept MakesBoolean = requires(T value) { Value::Boolean(value); };
static_assert(MakesBoolean<bool> && !MakesBoolean<const char*> && !MakesBoolean<int>);
template <class T> concept MakesInt64 = requires(T value) { Value::Int64(value); };
static_assert(MakesInt64<int> && MakesInt64<uint8_t> && MakesInt64<uint64_t> && MakesInt64<long long>);
static_assert(!MakesInt64<bool> && !MakesInt64<char> && !MakesInt64<double>);
template <class T> concept MakesFloat = requires(T value) { Value::Float32(value); };
static_assert(MakesFloat<float> && !MakesFloat<double> && !MakesFloat<int>);
template <class T> concept MakesFloat64 = requires(T value) { Value::Float64(value); };
static_assert(MakesFloat64<double> && MakesFloat64<float> && !MakesFloat64<long double> && !MakesFloat64<int64_t>);
template <class T> concept MakesUtf8 = requires(T value) { Value::Utf8(value); };
static_assert(MakesUtf8<const char*> && MakesUtf8<std::string> && !MakesUtf8<std::nullptr_t>);
}  // namespace

int main() {
  try {
    TextIsATextLiteral();
    EachTypeReadsAsItsOwnKind();
    AValueFitsItsType();
    EqualMeansTheSameTypeAndValue();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
