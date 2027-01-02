// SPDX-License-Identifier: MIT
#pragma once
// Every type that a column of a file can have, with values for it, how SQL writes them and how a result has them. So a test knows
// what a query has to answer without a reader or a writer.
#include <array>
#include <chrono>
#include <functional>
#include <random>

#include "parquet_pages.h"

namespace quixote::test {
using Physical = format::Type;
using Converted = format::ConvertedType;
using Random = std::mt19937_64;
using Values = std::vector<std::optional<std::string>>;
using Cells = std::vector<std::optional<std::string>>;

// A type of a column. Its values are bytes, once as the file stores them and once as the result has them.
struct Kind {
  std::string name;
  format::SchemaElement type;
  Type read;
  std::function<std::string(Random&)> any;
  std::function<std::string(const std::string&)> literal;
  std::function<std::string(const std::string&)> result = [](const std::string& stored) { return stored; };
};

template <class T>
inline std::string Raw(T value) { return std::string(reinterpret_cast<const char*>(&value), sizeof(value)); }
inline int64_t Number(const std::string& stored) { return stored.size() == 4 ? pages::As<int32_t>(stored) : pages::As<int64_t>(stored); }
inline std::string Cast(const std::string& text, const std::string& type) { return "CAST('" + text + "' AS " + type + ")"; }

// Often one of the ends or a small number, so that differences and bounds are as large as they can be.
template <class T>
T Any(Random& random) {
  using Limits = std::numeric_limits<T>;
  const T ends[] = {Limits::min(), Limits::max(), static_cast<T>(Limits::min() + 1), static_cast<T>(Limits::max() - 1), T{0}, T{1}, static_cast<T>(-1)};
  const auto bits = random();
  return bits % 4 == 0 ? ends[bits / 4 % 7] : bits % 4 == 1 ? static_cast<T>(bits / 4 % 100) : static_cast<T>(bits >> 2);
}
// An integer that the file stores in the type `Stored`.
template <class T, class Stored>
inline Kind Integer(const std::string& sql, Type read, std::optional<Converted::type> converted) {
  auto type = PageType(sql, sizeof(Stored) == 4 ? Physical::INT32 : Physical::INT64);
  if (converted) type.__set_converted_type(*converted);
  return {sql, type, read, [](Random& random) { return Raw(static_cast<Stored>(Any<T>(random))); },
          [sql](const std::string& stored) { return Cast(std::to_string(static_cast<T>(Number(stored))), sql); },
          [](const std::string& stored) { return Raw(static_cast<T>(Number(stored))); }};
}
template <class T>
inline Kind Floating(const std::string& sql, Type read) {
  return {sql, PageType(sql, sizeof(T) == 4 ? Physical::FLOAT : Physical::DOUBLE), read,
          [](Random& random) {
            const T ends[] = {T{0}, -T{0}, std::numeric_limits<T>::infinity(), -std::numeric_limits<T>::infinity(), std::numeric_limits<T>::quiet_NaN(), std::numeric_limits<T>::denorm_min()};
            const auto bits = random();
            return Raw(bits % 4 == 0 ? ends[bits / 4 % 6] : static_cast<T>(static_cast<int64_t>(bits / 4 % 4000) - 2000) / T{16});
          },
          [sql](const std::string& stored) {
            char text[64];
            std::snprintf(text, sizeof(text), "%.17g", static_cast<double>(pages::As<T>(stored)));
            return Cast(text, sql);
          }};
}
inline Kind Date() {
  auto type = PageType("DATE", Physical::INT32);
  type.__set_converted_type(Converted::DATE);
  return {"DATE", type, Type::Date32, [](Random& random) { return Raw(static_cast<int32_t>(random() % 40000) - 20000); },
          [](const std::string& stored) { return "(DATE '1970-01-01' + (" + std::to_string(Number(stored)) + "))"; }};
}
inline int64_t TicksOf(TimeUnit unit) { return unit == TimeUnit::Milli ? 1000 : unit == TimeUnit::Micro ? 1000000 : 1000000000; }  // In a second.
template <class Annotation>
Annotation Unit(TimeUnit unit, bool utc) {
  Annotation out;
  out.__set_isAdjustedToUTC(utc);
  if (unit == TimeUnit::Milli) out.unit.__set_MILLIS({});
  else if (unit == TimeUnit::Micro) out.unit.__set_MICROS({});
  else out.unit.__set_NANOS({});
  return out;
}
// The digits behind the point of a time, as many as its unit has.
inline std::string Fraction(int64_t ticks, int64_t second) { return "." + std::to_string(second + ticks % second).substr(1); }
inline std::string Clock(int64_t ticks, int64_t second) {
  const auto seconds = ticks / second;
  char text[40];
  std::snprintf(text, sizeof(text), "%02d:%02d:%02d", static_cast<int>(seconds / 3600), static_cast<int>(seconds / 60 % 60), static_cast<int>(seconds % 60));
  return text + Fraction(ticks, second);
}
inline std::string Moment(int64_t ticks, int64_t second) {  // Since 1970.
  const auto day = 86400 * second, days = ticks / day - (ticks % day < 0);
  const std::chrono::year_month_day date{std::chrono::sys_days(std::chrono::days(days))};
  char text[40];
  std::snprintf(text, sizeof(text), "%04d-%02u-%02u ", static_cast<int>(date.year()), static_cast<unsigned>(date.month()), static_cast<unsigned>(date.day()));
  return text + Clock(ticks - days * day, second);
}
inline Kind Timestamp(TimeUnit unit, bool utc = false) {
  const auto second = TicksOf(unit);
  const std::string sql = utc ? "TIMESTAMPTZ" : unit == TimeUnit::Milli ? "TIMESTAMP_MS" : unit == TimeUnit::Micro ? "TIMESTAMP" : "TIMESTAMP_NS";
  auto type = PageType(utc ? "UTC, " + std::to_string(second) : sql, Physical::INT64);
  type.logicalType.__set_TIMESTAMP(Unit<format::TimestampType>(unit, utc));
  type.__isset.logicalType = true;
  // All of them are whole milliseconds.
  return {type.name, type, Type::Timestamp(unit, utc ? "UTC" : ""), [second](Random& random) { return Raw((static_cast<int64_t>(random() % 4000000000000) - 2000000000000) * (second / 1000)); },
          [=](const std::string& stored) { return Cast(Moment(Number(stored) / (second / 1000), 1000) + (utc ? "+00" : ""), sql); }};
}
inline Kind Time(TimeUnit unit) {
  const auto second = TicksOf(unit);
  auto type = PageType("TIME, " + std::to_string(second), unit == TimeUnit::Milli ? Physical::INT32 : Physical::INT64);
  type.logicalType.__set_TIME(Unit<format::TimeType>(unit, true));
  type.__isset.logicalType = true;
  const auto raw = [milli = unit == TimeUnit::Milli](int64_t ticks) { return milli ? Raw(static_cast<int32_t>(ticks)) : Raw(ticks); };
  return {type.name, type, Type::Time(unit), [=](Random& random) { return raw(random() % 4 ? static_cast<int64_t>(random() % static_cast<uint64_t>(86400 * second)) : random() % 2 ? 86400 * second - 1 : 0); },
          [=](const std::string& stored) { return (unit == TimeUnit::Nano ? "TIME_NS '" : "TIME '") + Clock(Number(stored), second) + "'"; }};
}
// A FLOAT of two bytes, which a scan reads as one of four.
inline Kind HalfFloat() {
  auto type = PageType("FLOAT16", Physical::FIXED_LEN_BYTE_ARRAY);
  type.__set_type_length(2);
  type.logicalType.__set_FLOAT16({});
  type.__isset.logicalType = true;
  return {type.name, type, Type::Float32, [](Random& random) { return Raw(static_cast<uint16_t>(random())); },
          [](const std::string& stored) { return Floating<float>("FLOAT", Type::Float32).literal(Raw(pages::Half(stored))); }, [](const std::string& stored) { return Raw(pages::Half(stored)); }};
}
// Timestamps as Impala, Hive and Spark wrote them, which a scan reads as microseconds.
inline Kind Int96() {
  const auto micros = [](const std::string& stored) {
    const auto nanos = pages::Nanoseconds(stored);
    return static_cast<int64_t>(nanos / 1000 - (nanos % 1000 < 0));
  };
  return {"INT96", PageType("INT96", Physical::INT96), Type::TimestampUs(),
          [](Random& random) { return Raw(static_cast<int64_t>(random() % 86400000000000)) + Raw(static_cast<int32_t>(2440588 - 30000 + random() % 60000)); },
          [=](const std::string& stored) { return Cast(Moment(micros(stored), 1000000), "TIMESTAMP"); }, [=](const std::string& stored) { return Raw(micros(stored)); }};
}
inline detail::Int128 Signed(const std::string& stored, bool high_first) {
  auto wide = stored;
  if (high_first) std::ranges::reverse(wide);
  wide.resize(16, static_cast<signed char>(wide.back()) < 0 ? '\xff' : '\0');
  return pages::As<detail::Int128>(wide);
}
// As an integer, or as an array of the fewest bytes that its digits need.
inline Kind Decimal(int precision, bool integer) {
  detail::Int128 most = 1;
  for (int i = 0; i < precision; ++i) most *= 10;
  size_t bytes = 1;
  while (bytes < 16 && (detail::Int128{1} << (8 * bytes - 1)) < most) ++bytes;
  if (integer) bytes = precision > 9 ? 8 : 4;
  const auto sql = "DECIMAL(" + std::to_string(precision) + ", 1)";
  auto type = PageType(sql + (integer ? " as an integer" : ""), !integer ? Physical::FIXED_LEN_BYTE_ARRAY : bytes == 8 ? Physical::INT64 : Physical::INT32);
  type.__set_converted_type(Converted::DECIMAL);
  type.__set_precision(precision);
  type.__set_scale(1);
  if (!integer) type.__set_type_length(static_cast<int32_t>(bytes));
  return {type.name, type, Type::Decimal128(precision, 1),
          [=](Random& random) {
            const detail::Int128 ends[] = {most - 1, 1 - most, 0, 1, -1};
            const auto choice = random();
            const auto value = choice % 3 == 0 ? ends[choice / 3 % 5] : static_cast<detail::Int128>((static_cast<unsigned __int128>(random()) << 64 | random()) % static_cast<unsigned __int128>(most)) * (choice % 2 ? 1 : -1);
            auto stored = Raw(value).substr(0, bytes);
            if (!integer) std::ranges::reverse(stored);
            return stored;
          },
          [=](const std::string& stored) {
            const auto value = Signed(stored, !integer);
            auto digits = Digits(value < 0 ? -value : value);
            if (digits.size() == 1) digits.insert(0, "0");
            return Cast((value < 0 ? "-" : "") + digits.substr(0, digits.size() - 1) + "." + digits.back(), sql);
          },
          [=](const std::string& stored) { return Raw(Signed(stored, !integer)); }};
}
inline std::string AnyBytes(Random& random, size_t count) {
  std::string out;
  for (size_t i = 0; i < count; ++i) out += static_cast<char>(random());
  return out;
}
inline std::string Blob(const std::string& bytes) { return "X'" + Hex(bytes) + "'"; }
inline Kind FixedBytes(size_t bytes) {
  auto type = PageType("BLOB of " + std::to_string(bytes), Physical::FIXED_LEN_BYTE_ARRAY);
  type.__set_type_length(static_cast<int32_t>(bytes));
  return {type.name, type, Type::Binary(), [bytes](Random& random) { return AnyBytes(random, bytes); }, Blob};
}
// SQL compares a UUID with text, so a scan reads it as text.
inline Kind Uuid() {
  auto type = PageType("UUID", Physical::FIXED_LEN_BYTE_ARRAY);
  type.__set_type_length(16);
  type.logicalType.__set_UUID({});
  type.__isset.logicalType = true;
  return {"UUID", type, Type::Utf8, [](Random& random) { return AnyBytes(random, 16); }, [](const std::string& stored) { return "'" + UuidText(stored) + "'"; }, UuidText};
}
inline Kind Text(bool utf8) {
  auto type = PageType(utf8 ? "VARCHAR" : "BLOB", Physical::BYTE_ARRAY);
  if (utf8) type.__set_converted_type(Converted::UTF8);
  return {type.name, type, utf8 ? Type::Utf8 : Type::Binary(),
          [utf8](Random& random) {
            const auto length = std::array<size_t, 6>{0, 1, 3, 12, 13, 40}[random() % 6];
            if (!utf8) return AnyBytes(random, length);
            std::string out = random() % 2 ? "a common start " : "";
            for (size_t i = 0; i < length; ++i) out += std::array{"a", "b", "é", "😀"}[random() % 4];
            return out;
          },
          [utf8](const std::string& stored) { return utf8 ? "'" + stored + "'" : Blob(stored); }};
}
inline Kind Boolean() {
  return {"BOOLEAN", PageType("BOOLEAN", Physical::BOOLEAN), Type::Boolean, [](Random& random) { return std::string(1, static_cast<char>(random() % 2)); },
          [](const std::string& stored) { return stored[0] ? "true" : "false"; }};
}
inline const std::vector<Kind>& Kinds() {
  static const auto kinds = [] {
    std::vector<Kind> out{Boolean(), Integer<int8_t, int32_t>("TINYINT", Type::Int8, Converted::INT_8), Integer<int16_t, int32_t>("SMALLINT", Type::Int16, Converted::INT_16),
                          Integer<int32_t, int32_t>("INTEGER", Type::Int32, {}), Integer<int64_t, int64_t>("BIGINT", Type::Int64, {}),
                          Integer<uint8_t, int32_t>("UTINYINT", Type::UInt8, Converted::UINT_8), Integer<uint16_t, int32_t>("USMALLINT", Type::UInt16, Converted::UINT_16),
                          Integer<uint32_t, int32_t>("UINTEGER", Type::UInt32, Converted::UINT_32), Integer<uint64_t, int64_t>("UBIGINT", Type::UInt64, Converted::UINT_64),
                          Floating<float>("FLOAT", Type::Float32), Floating<double>("DOUBLE", Type::Float64), Date(), Timestamp(TimeUnit::Milli), Timestamp(TimeUnit::Micro),
                          Timestamp(TimeUnit::Nano), Timestamp(TimeUnit::Milli, true), Timestamp(TimeUnit::Micro, true), Timestamp(TimeUnit::Nano, true),
                          Time(TimeUnit::Milli), Time(TimeUnit::Micro), Time(TimeUnit::Nano), HalfFloat(), Int96(), Text(true), Text(false), Uuid(), Decimal(9, true), Decimal(18, true)};
    for (const size_t bytes : {1, 3, 16, 300}) out.push_back(FixedBytes(bytes));
    // Each of these needs another number of bytes, from 1 to 16.
    for (const int precision : {2, 4, 6, 9, 11, 14, 16, 18, 21, 23, 26, 28, 31, 33, 35, 38}) out.push_back(Decimal(precision, false));
    return out;
  }();
  return kinds;
}

// Whether a comes before b in SQL, where NaN is the greatest number.
inline bool Less(const Kind& kind, const std::string& a, const std::string& b) {
  if (pages::IsNan(kind.type, a) || pages::IsNan(kind.type, b)) return !pages::IsNan(kind.type, a);  // NaN is the greatest.
  return pages::Before(kind.type, a, b);
}
// Each value of a column of a result, as its bytes.
inline void Append(Cells& out, const Batch& batch, size_t c) {
  const auto& column = detail::Columns(batch)[c];
  const auto& type = batch.schema().fields[c].type;
  const auto bit = [](const detail::Buffer& bits, uint64_t at) { return std::to_integer<unsigned>(bits.data()[at / 8]) >> (at % 8) & 1; };
  for (uint64_t r = 0; r < batch.num_rows(); ++r) {
    const auto at = column.offset + r;
    auto& cell = out.emplace_back();
    if (column.validity.size() && !bit(column.validity, at)) continue;
    if (type.has_byte_offsets()) cell = std::string(*detail::StringAt(column, r));
    else if (type == Type::Boolean) cell = std::string(1, static_cast<char>(bit(column.values, at)));
    else cell = std::string(reinterpret_cast<const char*>(column.values.data()) + detail::ValueBitWidth(type) / 8 * at, detail::ValueBitWidth(type) / 8);
  }
}
inline Cells CellsOf(const Table& table, size_t c) {
  Cells out;
  for (const auto& batch : table.batches()) Append(out, batch, c);
  return out;
}

// `rows` values of one column. The first `group` of them are only NULL if that is allowed, the second ones have few different
// values, the third ones any, and among the fourth ones many in a row are equal.
inline Values AnyValues(const Kind& kind, size_t rows, size_t group, bool nulls, Random& random) {
  std::vector<std::string> few;
  for (int i = 0; i < 5; ++i) few.push_back(kind.any(random));
  Values out;
  for (size_t i = 0; i < rows; ++i) {
    if (i / group == 3 && random() % 40) out.push_back(out.back());
    else if (nulls && (i < group || random() % 5 == 0)) out.emplace_back();
    else out.push_back(i / group == 1 ? few[random() % 5] : kind.any(random));
  }
  return out;
}

// A column for each kind, or for those that a test wants, behind one with the number of the row.
struct KindRows {
  std::vector<PageColumn> columns;
  std::vector<Cells> cells;  // As a result has them.
  std::vector<const Kind*> kinds;  // Without the first column.
};
inline KindRows AnyRows(size_t count, size_t group, bool nulls, uint64_t seed, const std::function<bool(const Kind&)>& wanted = {}) {
  Random random(seed);
  KindRows out;
  std::vector<int64_t> ids(count);
  for (size_t i = 0; i < count; ++i) ids[i] = static_cast<int64_t>(i);
  out.columns.push_back(Integers("id", ids));
  out.cells.push_back(out.columns[0].values);
  for (const auto& kind : Kinds()) {
    if (wanted && !wanted(kind)) continue;
    out.kinds.push_back(&kind);
    PageColumn column{kind.type, AnyValues(kind, count, group, nulls, random)};
    column.type.__set_repetition_type(nulls ? format::FieldRepetitionType::OPTIONAL : format::FieldRepetitionType::REQUIRED);
    column.page_rows = 40 + random() % 200;  // Pages of two columns end at different rows.
    auto& cells = out.cells.emplace_back();
    for (const auto& value : column.values) cells.push_back(value ? std::optional(kind.result(*value)) : std::nullopt);
    out.columns.push_back(std::move(column));
  }
  return out;
}
}  // namespace quixote::test
