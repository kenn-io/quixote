// SPDX-License-Identifier: MIT
#include "profile.h"
#include "file_metadata.h"
#include "arrow_schema.h"
#include "compact_reader.h"
#include "made_up_column.h"
#include "hidden_rows.h"
#include "integer.h"
#include "kernels_ext.h"
#include "file.h"
#include "file_names.h"
#include "scan_predicate.h"
#include "table_columns.h"
#include "temporal.h"
#include "runtime_filter.h"
#include "utf8_check.h"
#include "quixote/error.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace quixote::detail::parquet_scan {

std::atomic<std::atomic<uint64_t>*>& EntriesDecoded() {
  static constinit std::atomic<std::atomic<uint64_t>*> count{nullptr};
  return count;
}

namespace {
namespace format = parquet_format;
namespace thrift = quixote_thrift::thrift;
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }
[[noreturn]] void Unsupported(const std::string& message) { throw EngineError(ErrorCode::NotImplemented, message); }

Codec ReadCodec(format::CompressionCodec::type codec) {
  switch (codec) {
    case format::CompressionCodec::UNCOMPRESSED: return Codec::Uncompressed;
    case format::CompressionCodec::GZIP: return Codec::Gzip;
    case format::CompressionCodec::BROTLI: return Codec::Brotli;
    case format::CompressionCodec::ZSTD: return Codec::Zstd;
    case format::CompressionCodec::SNAPPY: return Codec::Snappy;
    case format::CompressionCodec::LZ4_RAW: return Codec::Lz4Raw;
    default: return Codec::Unsupported;
  }
}

// What a file says about a type that Quixote does not have.
std::string TypeInFile(const format::SchemaElement& field) {
  constexpr const char* physical[] = {"BOOLEAN", "INT32", "INT64", "INT96", "FLOAT", "DOUBLE", "BYTE_ARRAY", "FIXED_LEN_BYTE_ARRAY"};
  const auto type = static_cast<size_t>(field.type);
  std::string text = type < std::size(physical) ? physical[type] : std::to_string(type);
  if (field.type == format::Type::FIXED_LEN_BYTE_ARRAY) text += "(" + std::to_string(field.type_length) + ")";
  std::string annotation;
  if (field.__isset.logicalType) {
    const auto& set = field.logicalType.__isset;
    const std::pair<bool, const char*> names[] = {{set.STRING, "STRING"}, {set.ENUM, "ENUM"}, {set.DECIMAL, "DECIMAL"},
        {set.DATE, "DATE"}, {set.TIME, "TIME"}, {set.TIMESTAMP, "TIMESTAMP"}, {set.INTEGER, "INTEGER"}, {set.UNKNOWN, "UNKNOWN"},
        {set.JSON, "JSON"}, {set.BSON, "BSON"}, {set.UUID, "UUID"}, {set.FLOAT16, "FLOAT16"}, {set.VARIANT, "VARIANT"},
        {set.GEOMETRY, "GEOMETRY"}, {set.GEOGRAPHY, "GEOGRAPHY"}};
    const auto found = std::ranges::find_if(names, [](const auto& name) { return name.first; });
    annotation = found == std::end(names) ? "a newer one" : found->second;
  } else if (field.__isset.converted_type) {
    const auto name = format::_ConvertedType_VALUES_TO_NAMES.find(field.converted_type);
    annotation = name == format::_ConvertedType_VALUES_TO_NAMES.end() ? std::to_string(field.converted_type) : name->second;
  }
  if (!annotation.empty()) text += " with the annotation " + annotation;
  return text;
}
[[noreturn]] void RefuseType(const format::SchemaElement& field) { Unsupported("the type " + TypeInFile(field) + " is not supported"); }

// The unit of a TIME, or nothing for another type. Whether a time is in UTC has no place in an Arrow type, as in PyArrow.
std::optional<TimeUnit> TimeOfDay(const format::SchemaElement& field) {
  const bool legacy_millis = field.__isset.converted_type && field.converted_type == format::ConvertedType::TIME_MILLIS;
  const bool legacy_micros = field.__isset.converted_type && field.converted_type == format::ConvertedType::TIME_MICROS;
  const bool logical = field.__isset.logicalType && field.logicalType.__isset.TIME;
  if (!logical && !legacy_millis && !legacy_micros) return {};
  // The annotations of old files have no nanoseconds. If both kinds are there, they must agree.
  const auto& unit = field.logicalType.TIME.unit.__isset;
  const bool millis = logical ? unit.MILLIS : legacy_millis, micros = logical ? unit.MICROS : legacy_micros,
             nanos = logical && unit.NANOS;
  if (millis + micros + nanos != 1 || (field.__isset.logicalType && !logical) ||
      (field.__isset.converted_type && !(legacy_millis && millis) && !(legacy_micros && micros)) ||
      field.type != (millis ? format::Type::INT32 : format::Type::INT64))
    Unsupported("its annotations of a TIME do not agree");
  return millis ? TimeUnit::Milli : micros ? TimeUnit::Micro : TimeUnit::Nano;
}

// With `binary_as_string`, bytes without an annotation are text. Old writers left it out.
bool OnlyNulls(const format::SchemaElement& field) {
  return field.type == format::Type::INT32 && field.__isset.logicalType && field.logicalType.__isset.UNKNOWN && !field.__isset.converted_type;
}

Type ReadType(const format::SchemaElement& field, ValueEncoding& encoding, bool binary_as_string) {
  const auto& logical = field.logicalType;
  const auto& set = logical.__isset;
  const bool flags[] = {set.STRING, set.MAP, set.LIST, set.ENUM, set.DECIMAL,
      set.DATE, set.TIME, set.TIMESTAMP, set.INTEGER, set.UNKNOWN, set.JSON,
      set.BSON, set.UUID, set.FLOAT16, set.VARIANT, set.GEOMETRY, set.GEOGRAPHY, set.FILE};
  if (field.__isset.logicalType && std::count(std::begin(flags), std::end(flags), true) > 1)
    Invalid("multiple Parquet logical type annotations");
  const bool legacy_decimal = field.__isset.converted_type && field.converted_type == format::ConvertedType::DECIMAL;
  const bool logical_decimal = field.__isset.logicalType && set.DECIMAL;
  if (legacy_decimal || logical_decimal) {
    if ((field.__isset.converted_type && !legacy_decimal) || (field.__isset.logicalType && !logical_decimal))
      Invalid("conflicting Parquet decimal annotations");
    if (legacy_decimal && (!field.__isset.precision || !field.__isset.scale))
      Invalid("missing Parquet decimal precision or scale");
    const int precision = logical_decimal ? logical.DECIMAL.precision : field.precision;
    const int scale = logical_decimal ? logical.DECIMAL.scale : field.scale;
    if (logical_decimal && ((field.__isset.precision && field.precision != precision) ||
                            (field.__isset.scale && field.scale != scale)))
      Invalid("conflicting Parquet decimal precision or scale");
    if (precision < 1 || scale < 0 || scale > precision) Invalid("invalid Parquet decimal precision or scale");
    if (field.type == format::Type::INT32 || field.type == format::Type::INT64) {
      const bool narrow = field.type == format::Type::INT32;
      if (precision > (narrow ? 9 : 18)) Invalid("Parquet decimal precision exceeds integer width");
      encoding = {uint8_t(narrow ? 4 : 8), false};
    } else if (field.type == format::Type::FIXED_LEN_BYTE_ARRAY) {
      if (!field.__isset.type_length || field.type_length < 1) Invalid("invalid Parquet decimal byte width");
      if (field.type_length > 16) Unsupported("Parquet decimal byte widths above 16 are unsupported");
      constexpr int capacity[] = {2, 4, 6, 9, 11, 14, 16, 18, 21, 23, 26, 28, 31, 33, 35, 38};
      if (precision > capacity[field.type_length - 1]) Invalid("Parquet decimal precision exceeds byte width");
      encoding = {static_cast<uint8_t>(field.type_length), true};
    } else Unsupported("Parquet decimal requires integer or fixed-length bytes");
    if (precision > 38) Unsupported("Parquet decimal precision above 38 is unsupported");
    return Type::Decimal128(precision, scale);
  }
  if (field.type == format::Type::BOOLEAN && !field.__isset.converted_type &&
      !field.__isset.logicalType) {
    encoding = {1, false};  // Statistics use one byte per bound.
    return Type::Boolean;
  }
  if (field.type == format::Type::FLOAT && !field.__isset.converted_type && !field.__isset.logicalType) {
    encoding = {4, false};
    return Type::Float32;
  }
  if (field.type == format::Type::DOUBLE && !field.__isset.converted_type &&
      !field.__isset.logicalType) {
    encoding = {8, false};
    return Type::Float64;
  }
  if (field.type == format::Type::FIXED_LEN_BYTE_ARRAY && field.type_length == 2 && field.__isset.logicalType && set.FLOAT16 &&
      !field.__isset.converted_type) {
    encoding = {4, false, 2};
    return Type::Float32;
  }
  // Without an annotation or with that of a UUID. Everything else with a fixed length, like an INTERVAL, is not known here.
  if (field.type == format::Type::FIXED_LEN_BYTE_ARRAY && !field.__isset.converted_type &&
      (field.__isset.logicalType ? set.UUID && field.type_length == int32_t{kUuidBytes} : field.type_length > 0)) {
    const bool uuid = field.__isset.logicalType;
    encoding = {.bytes = 0, .big_endian = false, .fixed = static_cast<uint32_t>(field.type_length), .uuid = uuid, .unmarked = !uuid};
    return uuid || binary_as_string ? Type(Type::Utf8) : Type::Binary();
  }
  // A column of a program that has a type for NULL alone. An untyped NULL is an INTEGER in SQL too.
  if (OnlyNulls(field)) {
    encoding = {.bytes = 4, .big_endian = false, .only_nulls = true};
    return Type::Int32;
  }
  if (field.type == format::Type::BYTE_ARRAY) {
    const bool annotated = field.__isset.logicalType || field.__isset.converted_type;
    const auto is = [&](bool logical, format::ConvertedType::type converted) {
      return annotated && (!field.__isset.logicalType || logical) && (!field.__isset.converted_type || field.converted_type == converted);
    };
    encoding = {.bytes = 0, .big_endian = false, .unmarked = !annotated};
    if (!annotated) return binary_as_string ? Type(Type::Utf8) : Type::Binary();
    if (is(set.BSON, format::ConvertedType::BSON)) return Type::Binary();
    if (is(set.STRING, format::ConvertedType::UTF8) || is(set.JSON, format::ConvertedType::JSON) ||
        is(set.ENUM, format::ConvertedType::ENUM)) return Type::Utf8;
  }
  if (field.type == format::Type::INT96 && !field.__isset.logicalType && !field.__isset.converted_type) {
    encoding = {8, false, kInt96Bytes};
    return Type::Timestamp(TimeUnit::Micro);  // Nanoseconds would end in 2262, and many files have the year 9999.
  }
  if (field.type != format::Type::INT64 && field.type != format::Type::INT32)
    RefuseType(field);
  if (!field.__isset.logicalType && !field.__isset.converted_type) {
    const bool wide = field.type == format::Type::INT64;
    encoding = {uint8_t(wide ? 8 : 4), false};
    return wide ? Type::Int64 : Type::Int32;
  }
  for (const auto& [type, converted] : parquet_integers) {
    const bool logical_integer = set.INTEGER && logical.INTEGER.bitWidth == type.integer_bits() &&
                                 logical.INTEGER.isSigned != type.is_unsigned_integer();
    const bool legacy_integer = field.__isset.converted_type && field.converted_type == converted;
    if (!logical_integer && !legacy_integer) continue;
    if ((field.__isset.logicalType && !logical_integer) || (field.__isset.converted_type && !legacy_integer) ||
        (field.type == format::Type::INT64) != (type.integer_bits() == 64))
      Invalid("inconsistent Parquet integer annotations or physical type");
    encoding = {uint8_t(type.integer_bits() == 64 ? 8 : 4), false};
    return type;
  }
  if (const auto unit = TimeOfDay(field)) {
    encoding = {uint8_t(*unit == TimeUnit::Milli ? 4 : 8), false};
    return Type::Time(*unit);
  }
  if (field.type == format::Type::INT32) {
    const bool date = (field.__isset.converted_type && field.converted_type == format::ConvertedType::DATE) ||
                      (field.__isset.logicalType && set.DATE);
    if (!date || (field.__isset.converted_type && field.converted_type != format::ConvertedType::DATE) ||
        (field.__isset.logicalType && !set.DATE))
      RefuseType(field);
    encoding = {4, false};
    return Type::Date32;
  }
  const bool legacy_millis = field.__isset.converted_type && field.converted_type == format::ConvertedType::TIMESTAMP_MILLIS;
  const bool legacy_micros = field.__isset.converted_type && field.converted_type == format::ConvertedType::TIMESTAMP_MICROS;
  if (set.TIMESTAMP || legacy_millis || legacy_micros) {
    const auto& stamp = logical.TIMESTAMP;
    const auto& unit = stamp.unit.__isset;
    // The annotations of old files have no nanoseconds. If both kinds are there, they must agree.
    const bool millis = set.TIMESTAMP ? unit.MILLIS : legacy_millis, micros = set.TIMESTAMP ? unit.MICROS : legacy_micros,
               nanos = set.TIMESTAMP && unit.NANOS;
    if (millis + micros + nanos != 1 || (field.__isset.logicalType && !set.TIMESTAMP) ||
        (field.__isset.converted_type && !(legacy_millis && millis) && !(legacy_micros && micros)))
      Unsupported("its annotations of a TIMESTAMP do not agree");
    encoding = {8, false};
    const bool utc = !set.TIMESTAMP || stamp.isAdjustedToUTC;
    return Type::Timestamp(nanos ? TimeUnit::Nano : micros ? TimeUnit::Micro : TimeUnit::Milli, utc ? "UTC" : "");
  }
  RefuseType(field);
}
}

namespace {
// Decode a signed physical statistic without alignment or host-endian assumptions.
Int128 DecodeBound(std::string_view bytes, bool big_endian) {
  // Planning decodes the bounds of every row group, and nearly all are plain integers.
  const auto load = [&]<class T>(T value) {
    std::memcpy(&value, bytes.data(), sizeof(value));
    return value;
  };
  if (big_endian == (std::endian::native == std::endian::big)) {
    if (bytes.size() == sizeof(int64_t)) return load(int64_t{});
    if (bytes.size() == sizeof(int32_t)) return load(int32_t{});
  }
  UInt128 word = 0;
  for (size_t i = 0; i < bytes.size(); ++i)
    word = word << 8 | uint8_t(bytes[big_endian ? i : bytes.size() - 1 - i]);
  unsigned shift = 128 - 8 * bytes.size();
  return static_cast<Int128>(word << shift) >> shift;
}

const BoundExpr* LiteralBound(const BoundExpr* e) {
  if (!e) return nullptr;
  if (e->op == Op::Literal) return e;
  if (e->op == Op::Cast && e->type == Type::Int32 && e->left->op == Op::Literal &&
      e->left->type == Type::Int64 && e->left->value >= INT32_MIN && e->left->value <= INT32_MAX)
    return e->left.get();
  return nullptr;
}

const BoundExpr* PhysicalColumn(const BoundExpr* e) {
  if (!e || e->op != Op::Cast) return e;
  const auto from = e->left->type, to = e->type;
  auto int_digits = [](Type t) {
    return t.integer_bits() == 64 ? (t.is_unsigned_integer() ? 20 : 19)
         : t.integer_bits() == 32 ? 10
         : t.integer_bits() == 16 ? 5 : 3;
  };
  // Lossless widening preserves every value and its ordering.
  if ((from == Type::Float32 && to == Type::Float64) ||
      (from.integer_bits() && to.integer_bits() &&
       ((from.is_unsigned_integer() == to.is_unsigned_integer() && to.integer_bits() >= from.integer_bits()) ||
        (!to.is_unsigned_integer() && to.integer_bits() > from.integer_bits()))) ||
      (from.integer_bits() && to.id() == TypeId::Decimal128 && !to.scale() && to.precision() >= int_digits(from))) {
    return e->left.get();
  }
  return e;
}

struct PageStats {
  std::optional<std::string_view> lower, upper;
  int64_t null_count = -1, nan_count = -1;
  bool all_null = false;
};

// A column, or the same characters of each text in it: substr(column, start, length) or left(column, length).
struct StatsSource {
  const BoundExpr* column = nullptr;  // Not set for another expression.
  bool part = false;
  int64_t start = 1, length = 0;
};

StatsSource SourceOf(const BoundExpr* e) {
  e = PhysicalColumn(e);
  if (!e) return {};
  if (e->op == Op::Column) return {e};
  if ((e->op != Op::Substr && e->op != Op::Left) || e->left->op != Op::Column || !e->left->type.is_text()) return {};
  const auto number = [](const BoundExpr* value) {
    const auto* literal = LiteralBound(value);
    return literal && literal->type.integer_bits() ? literal->value : -1;
  };
  StatsSource result{e->left.get(), true};
  if (e->op == Op::Left) {
    result.length = number(e->right.get());
  } else if (e->right) {
    result.start = number(e->right.get());
    result.length = e->otherwise ? number(e->otherwise.get()) : INT64_MAX;
  } else {
    result.start = e->value;
    result.length = e->length;
  }
  // The rest counts from the end of the text, or takes characters before the start.
  if (result.start < 1 || result.length < 0) return {};
  return result;
}

// Texts between two bounds that agree on the characters before `start` agree on them too.
// What follows keeps its order when it is cut to a length, if the bounds are whole characters.
template <class Stats>
PageStats StatsOf(const StatsSource& source, const Stats& whole) {
  PageStats stats{whole.lower, whole.upper, whole.null_count, whole.nan_count};
  // Bounds in the wrong order mean nothing. Those of numbers are compared where they are decoded.
  if (source.column->type.has_byte_offsets() && stats.lower && stats.upper && *stats.lower > *stats.upper) {
    stats.lower.reset();
    stats.upper.reset();
  }
  if (!source.part) return stats;
  for (auto* bound : {&stats.lower, &stats.upper})
    if (*bound && !ValidUtf8(reinterpret_cast<const uint8_t*>((*bound)->data()), (*bound)->size())) bound->reset();
  const bool both = stats.lower && stats.upper;
  bool usable = true;
  if (source.start > 1) {
    const auto before = Substring(stats.lower.value_or(""), int64_t{1}, source.start - 1);
    usable = both && CountCharacters(before) == static_cast<uint64_t>(source.start - 1) && stats.upper->starts_with(before);
  }
  for (auto* bound : {&stats.lower, &stats.upper}) {
    if (!usable) bound->reset();
    else if (*bound) *bound = Substring(**bound, source.start, source.length);
  }
  return stats;
}

// nullopt also fences expressions which might raise an evaluation error.
// Conjuncts after that fence cannot be used to suppress evaluation.
template<class StatsAt>
std::optional<bool> Matches(const BoundExpr& expr, const FileLayout& file,
                            int64_t rows, std::span<const size_t> columns, const StatsAt& stats_at) {
  CheckStack();
  const bool negated = expr.op == Op::Not;
  const auto& term = negated ? *expr.left : expr;
  if (term.op == Op::Column && term.type == Type::Boolean) {
    const auto& stats = stats_at(term.column);
    if (stats.null_count == rows) return false;
    const auto& bound = negated ? stats.lower : stats.upper;
    return !bound || bound->front() != (negated ? 1 : 0);
  }
  if (expr.op == Op::Not) {
    // Nothing is left if all texts have the prefix, or if the only value is in the list.
    if (const auto source = SourceOf(term.left.get());
        source.column && (term.op == Op::StartsWith || term.op == Op::IsIn) && !source.column->type.is_floating()) {
      const auto stats = StatsOf(source, stats_at(source.column->column));
      if (stats.null_count == rows) return false;
      if (!stats.lower || !stats.upper) return true;
      if (term.op == Op::StartsWith) return !stats.lower->starts_with(term.text) || !stats.upper->starts_with(term.text);
      if (*stats.lower != *stats.upper || (!source.column->type.has_byte_offsets() &&
          stats.lower->size() != file.encodings[columns[source.column->column]].bytes)) return true;
      const auto matches = Matches(term, file, rows, columns, stats_at);
      return !matches || !*matches;
    }
    // A negated string predicate still rejects nulls. Keep later bounds
    // available even when the footer cannot decide which strings match.
    if (auto term = StringPredicate::Bind(expr))
      return stats_at(term->column).null_count != rows;
    return {};
  }
  if (expr.op == Op::And || expr.op == Op::Or) {
    auto a = Matches(*expr.left, file, rows, columns, stats_at);
    auto b = Matches(*expr.right, file, rows, columns, stats_at);
    if (!a || !b) return {};
    return expr.op == Op::And ? *a && *b : *a || *b;
  }
  if (!expr.left) return {};
  if (expr.op == Op::Between) {
    if (!expr.right || !expr.otherwise) return {};
    const auto source = SourceOf(expr.left.get());
    const auto* column = source.column;
    if (!column) return {};
    const auto* lo_lit = LiteralBound(expr.right.get());
    const auto* hi_lit = LiteralBound(expr.otherwise.get());
    const bool lo_null = expr.right->op == Op::TypedNull;
    const bool hi_null = expr.otherwise->op == Op::TypedNull;
    if ((lo_lit || lo_null) && (hi_lit || hi_null) && (lo_null || hi_null)) return false;
    const auto stats = StatsOf(source, stats_at(column->column));
    if (!lo_lit || !hi_lit) {
      const auto* lo_col = lo_lit ? nullptr : PhysicalColumn(expr.right.get());
      const auto* hi_col = hi_lit ? nullptr : PhysicalColumn(expr.otherwise.get());
      if ((lo_lit || (lo_col && lo_col->op == Op::Column)) &&
          (hi_lit || (hi_col && hi_col->op == Op::Column))) {
        return stats.null_count != rows &&
               (lo_lit || stats_at(lo_col->column).null_count != rows) &&
               (hi_lit || stats_at(hi_col->column).null_count != rows);
      }
      return {};
    }
    const bool symmetric = expr.value != 0;
    const auto type = column->type;
    if (type.is_floating()) {
      auto as_double = [](const BoundExpr& lit) {
        return lit.type == Type::Float32
            ? static_cast<double>(std::bit_cast<float>(static_cast<int32_t>(lit.value)))
            : std::bit_cast<double>(lit.value);
      };
      double a = as_double(*lo_lit), b = as_double(*hi_lit);
      if (FloatCompare(a, b) > 0) {
        if (!symmetric) return false;
        std::swap(a, b);
      }
      if (stats.null_count == rows) return false;
      const bool nan_matches = std::isnan(b);
      if (nan_matches && stats.nan_count != 0) return true;
      if (stats.null_count >= 0 && stats.nan_count == rows - stats.null_count) return false;
      if (std::isnan(a)) return false;
      auto bound = [type](const auto& bytes, double fallback) {
        if (!bytes || bytes->size() != (type == Type::Float32 ? 4 : 8)) return fallback;
        const auto bits = DecodeBound(*bytes, false);
        const double x = type == Type::Float32 ? std::bit_cast<float>(static_cast<uint32_t>(bits))
                                               : std::bit_cast<double>(static_cast<uint64_t>(bits));
        return std::isnan(x) ? fallback : x;
      };
      const double lo = bound(stats.lower, -std::numeric_limits<double>::infinity());
      const double hi = bound(stats.upper, std::numeric_limits<double>::infinity());
      if (lo > hi) return true;
      return a <= hi && (std::isnan(b) || lo <= b);
    }
    const int bound_ord = type.has_byte_offsets()
        ? lo_lit->text.compare(hi_lit->text)
        : CompareDecimal(LiteralNumber(*lo_lit), lo_lit->type.scale(),
                         LiteralNumber(*hi_lit), hi_lit->type.scale());
    if (bound_ord > 0) {
      if (!symmetric) return false;
      std::swap(lo_lit, hi_lit);
    }
    if (stats.null_count == rows) return false;
    const auto encoding = file.encodings[columns[column->column]];
    auto numeric_bound = [&](std::string_view bytes) -> Int128 {
      const auto value = DecodeBound(bytes, encoding.big_endian);
      if (type == Type::UInt64) return static_cast<uint64_t>(value);
      if (type == Type::UInt32) return static_cast<uint32_t>(value);
      return value;
    };
    auto compare = [&](std::string_view bytes, const BoundExpr& lit) {
      if (type.has_byte_offsets()) return std::string_view(bytes).compare(lit.text);
      return CompareDecimal(numeric_bound(bytes),
          type.id() == TypeId::Decimal128 ? type.scale() : 0,
          LiteralNumber(lit), lit.type.scale());
    };
    if (!type.has_byte_offsets() &&
        ((stats.lower && stats.lower->size() != encoding.bytes) ||
         (stats.upper && stats.upper->size() != encoding.bytes))) return true;
    if (stats.lower && stats.upper && (type.has_byte_offsets() ? *stats.lower > *stats.upper :
        numeric_bound(*stats.lower) > numeric_bound(*stats.upper)))
      return true;
    return (!stats.upper || compare(*stats.upper, *lo_lit) >= 0) &&
           (!stats.lower || compare(*stats.lower, *hi_lit) <= 0);
  }
  auto source = SourceOf(expr.left.get());
  const bool reversed = !source.column;
  if (reversed) source = SourceOf(expr.right.get());
  const auto* column = source.column;
  if (!column) return {};
  const auto stats = StatsOf(source, stats_at(column->column));
  if (expr.op == Op::IsNull) return stats.null_count != 0;
  if (expr.op == Op::IsNotNull) return stats.null_count != rows;
  const bool comparison = expr.op == Op::Less || expr.op == Op::LessEqual ||
                          expr.op == Op::Equal || expr.op == Op::NotEqual;
  // What every text that matches begins with. ILIKE has no such text here, since bounds do not ignore case.
  std::string_view prefix;
  bool whole = false;  // Without a wildcard, it is all of the text.
  if (expr.op == Op::StartsWith && column->type.has_byte_offsets()) prefix = expr.text;
  if (expr.op == Op::Like && !expr.value) {
    prefix = std::string_view(expr.text).substr(0, expr.text.find_first_of("%_"));
    whole = prefix.size() == expr.text.size();
  }
  if (expr.op == Op::RegexpLike) {  // Also LIKE with ESCAPE.
    const auto& beginning = BeginningOf(*expr.regex);
    prefix = beginning.text;
    whole = beginning.whole;
  }
  const bool starts_with = expr.op == Op::StartsWith ? column->type.has_byte_offsets() : !prefix.empty();
  if (expr.op == Op::EndsWith || expr.op == Op::Contains || ((expr.op == Op::Like || expr.op == Op::RegexpLike) && !starts_with))
    return stats.null_count != rows;
  if (!comparison && expr.op != Op::IsIn && !starts_with) return {};
  const auto* operand = reversed ? expr.left.get() : expr.right.get();
  if (comparison && operand->op == Op::Column)
    return stats.null_count != rows && stats_at(operand->column).null_count != rows;
  operand = LiteralBound(operand);
  if (comparison && !operand) return {};
  if (stats.null_count == rows) return false;
  const auto type = column->type;
  if (type.is_floating() && comparison) {
    const double literal = operand->type == Type::Float32
        ? std::bit_cast<float>(static_cast<int32_t>(operand->value)) : std::bit_cast<double>(operand->value);
    // Scalar comparisons put every NaN after +inf. TYPE_ORDER bounds omit
    // NaNs, so a matching NaN must keep the group unless the count excludes it.
    const bool nan_literal = std::isnan(literal);
    const bool nan_matches = expr.op == Op::Equal ? nan_literal :
        expr.op == Op::NotEqual ? !nan_literal :
        nan_literal ? expr.op == Op::LessEqual : reversed;
    if (nan_matches && stats.nan_count != 0) return true;
    if (stats.null_count >= 0 && stats.nan_count == rows - stats.null_count) return false;
    if (nan_literal) return expr.op == Op::NotEqual ||
        (!reversed && (expr.op == Op::Less || expr.op == Op::LessEqual));
    auto bound = [type](const auto& bytes, double fallback) {
      if (!bytes || bytes->size() != (type == Type::Float32 ? 4 : 8)) return fallback;
      const auto bits = DecodeBound(*bytes, false);
      const double x = type == Type::Float32 ? std::bit_cast<float>(static_cast<uint32_t>(bits))
                                             : std::bit_cast<double>(static_cast<uint64_t>(bits));
      return std::isnan(x) ? fallback : x;
    };
    const double lo = bound(stats.lower, -std::numeric_limits<double>::infinity());
    const double hi = bound(stats.upper, std::numeric_limits<double>::infinity());
    if (lo > hi) return true;
    if (expr.op == Op::Equal) return lo <= literal && literal <= hi;
    if (expr.op == Op::NotEqual) return lo != literal || hi != literal;
    if (expr.op == Op::Less) return reversed ? literal < hi : lo < literal;
    return reversed ? literal <= hi : lo <= literal;
  }
  if (type.is_floating()) return true;
  const auto encoding = file.encodings[columns[column->column]];
  auto numeric_bound = [&](std::string_view bytes) -> Int128 {
    const auto value = DecodeBound(bytes, encoding.big_endian);
    if (type == Type::UInt64) return static_cast<uint64_t>(value);
    if (type == Type::UInt32) return static_cast<uint32_t>(value);
    return value;
  };
  auto compare = [&](std::string_view bytes, Int128 number, int scale, std::string_view text) {
    if (type.has_byte_offsets()) return std::string_view(bytes).compare(text);
    return CompareDecimal(numeric_bound(bytes),
        type.id() == TypeId::Decimal128 ? type.scale() : 0, number, scale);
  };
  if (!type.has_byte_offsets() &&
      ((stats.lower && stats.lower->size() != encoding.bytes) ||
       (stats.upper && stats.upper->size() != encoding.bytes))) return true;
  if (stats.lower && stats.upper && (type.has_byte_offsets() ? *stats.lower > *stats.upper :
      numeric_bound(*stats.lower) > numeric_bound(*stats.upper)))
    return true;
  if (starts_with) {
    return (!stats.upper || *stats.upper >= prefix) &&
        (!stats.lower || std::string_view(*stats.lower).substr(0, whole ? std::string_view::npos : prefix.size()) <= prefix);
  }
  auto allows = [&](Int128 value, int scale, std::string_view text) {
    int lo = stats.lower ? compare(*stats.lower, value, scale, text) : -1;
    int hi = stats.upper ? compare(*stats.upper, value, scale, text) : 1;
    if (expr.op == Op::Less) return reversed ? hi > 0 : lo < 0;
    if (expr.op == Op::LessEqual) return reversed ? hi >= 0 : lo <= 0;
    if (expr.op == Op::NotEqual) return lo != 0 || hi != 0;
    return lo <= 0 && hi >= 0;
  };
  if (expr.op == Op::IsIn) {
    for (const auto& text : expr.membership->strings) if (allows(0, 0, text)) return true;
    for (auto n : expr.membership->integers) if (allows(n, 0, {})) return true;
    return false;
  }
  if (type.id() == TypeId::Decimal128) return allows(operand->decimal, operand->type.scale(), {});
  return allows(LiteralNumber(*operand), operand->type.scale(), operand->text);
}
}

namespace {
// Each INT96 has the nanoseconds of a day, and then the number of that day, counted from the year 4714 BC. What a column
// has no digits for is cut off towards the past, as in DuckDB.
bool ConvertInt96(TimeUnit unit, std::span<const std::byte> from, std::byte* to) {
  constexpr int64_t kDayOf1970 = 2'440'588;
  const int64_t ticks = TicksPerSecond(unit), nanos_per_tick = 1'000'000'000 / ticks;
  bool fit = true;
  for (size_t i = 0; i < from.size() / kInt96Bytes; ++i) {
    int64_t nanos;
    int32_t day;
    std::memcpy(&nanos, from.data() + i * kInt96Bytes, sizeof(nanos));
    std::memcpy(&day, from.data() + i * kInt96Bytes + sizeof(nanos), sizeof(day));
    const Int128 time = Int128(day - kDayOf1970) * (86'400 * ticks) + nanos / nanos_per_tick - (nanos % nanos_per_tick < 0);
    const auto value = static_cast<int64_t>(time);
    fit &= value == time;
    std::memcpy(to + i * sizeof(value), &value, sizeof(value));
  }
  return fit;
}

struct Half { uint16_t bits; };
float FromHalf(Half half) {
  const uint32_t sign = (half.bits & 0x8000U) << 16, bits = half.bits & 0x7FFFU;
  // Below the normal numbers, it counts steps of one size.
  if (bits < 0x0400) return std::bit_cast<float>(std::bit_cast<uint32_t>(static_cast<float>(bits) * 0x1p-24F) | sign);
  // Infinity and NaN have the largest exponent in both types.
  const uint32_t exponent = bits < 0x7C00 ? 127 - 15 : 255 - 31;
  return std::bit_cast<float>(sign | ((bits << 13) + (exponent << 23)));
}

// False if one of the integers is none of the values of a DOUBLE.
template <class Whole>
bool ToDoubles(std::span<const std::byte> from, std::byte* to) {
  uint64_t largest = 0;  // or a larger one
  const auto each = [&](const auto& visit) {
    for (size_t i = 0; i < from.size() / sizeof(Whole); ++i) {
      Whole value;
      std::memcpy(&value, from.data() + i * sizeof(Whole), sizeof(Whole));
      visit(i, value, value < 0 ? -static_cast<uint64_t>(value) : static_cast<uint64_t>(value));
    }
  };
  each([&](size_t i, Whole value, uint64_t size) {
    const auto number = static_cast<double>(value);
    std::memcpy(to + i * sizeof(number), &number, sizeof(number));
    largest |= size;
  });
  constexpr uint64_t kDigits = uint64_t{1} << 53;
  if (largest < kDigits) return true;
  bool exact = true;  // Zeros behind the last digit need no place.
  each([&](size_t, Whole, uint64_t size) { exact &= size < kDigits || size >> std::countr_zero(size) < kDigits; });
  return exact;
}

// False if a number has more digits than the type of the column. Then it has more than its own type allows, too.
template <class Number>
bool ToDecimals(const Type& type, const ValueEncoding& encoding, std::span<const std::byte> from, std::byte* to) {
  const auto factor = DecimalPower(encoding.zeros), limit = DecimalPower(type.precision() - encoding.zeros);
  const auto mask = encoding.no_sign ? (Int128{1} << (8 * encoding.stored)) - 1 : Int128{-1};
  bool fit = true;
  for (size_t i = 0; i < from.size() / encoding.stored; ++i) {
    const std::string_view bytes(reinterpret_cast<const char*>(from.data()) + i * encoding.stored, encoding.stored);
    const auto value = DecodeBound(bytes, encoding.stored_big_endian) & mask;
    const bool fits = value < limit && value > -limit;
    fit &= fits;
    const auto number = static_cast<Number>(fits ? value * factor : 0);
    std::memcpy(to + i * sizeof(number), &number, sizeof(number));
  }
  return fit;
}

template <class Whole>
bool ToFinerTicks(int64_t factor, std::span<const std::byte> from, std::byte* to) {
  bool fit = true;
  for (size_t i = 0; i < from.size() / sizeof(Whole); ++i) {
    Whole value;
    std::memcpy(&value, from.data() + i * sizeof(Whole), sizeof(Whole));
    const auto ticks = Int128{value} * factor;
    const auto stored = static_cast<int64_t>(ticks);
    fit &= stored == ticks;
    std::memcpy(to + i * sizeof(stored), &stored, sizeof(stored));
  }
  return fit;
}
}  // namespace

void WriteUuid(const std::byte* from, std::byte* to) {
  static constexpr auto digits = [] {
    std::array<std::array<char, 2>, 256> pairs{};
    for (size_t i = 0; i < pairs.size(); ++i) pairs[i] = {"0123456789abcdef"[i / 16], "0123456789abcdef"[i % 16]};
    return pairs;
  }();
  for (size_t i = 0; i < kUuidBytes; ++i) {
    if (i == 4 || i == 6 || i == 8 || i == 10) *to++ = std::byte{'-'};
    std::memcpy(to, digits[std::to_integer<uint8_t>(from[i])].data(), 2);
    to += 2;
  }
}

bool ConvertNumbers(Type to_type, const ValueEncoding& encoding, std::span<const std::byte> from, std::byte* to) {
  const auto stored = encoding.stored;
  if (encoding.decimals) return encoding.bytes == sizeof(int64_t) ? ToDecimals<int64_t>(to_type, encoding, from, to) : ToDecimals<Int128>(to_type, encoding, from, to);
  if (stored == kInt96Bytes) return ConvertInt96(to_type.unit(), from, to);
  if (const auto factor = encoding.factor(); factor != 1) return stored == sizeof(int32_t) ? ToFinerTicks<int32_t>(factor, from, to) : ToFinerTicks<int64_t>(factor, from, to);
  if (encoding.integers) {
    if (stored == sizeof(int32_t)) return encoding.no_sign ? ToDoubles<uint32_t>(from, to) : ToDoubles<int32_t>(from, to);
    return encoding.no_sign ? ToDoubles<uint64_t>(from, to) : ToDoubles<int64_t>(from, to);
  }
  const auto widen = [&]<class Narrow, class Wide>(Narrow, Wide) {
    const auto* in = from.data();
    const auto count = from.size() / sizeof(Narrow);
    for (size_t i = 0; i < count; ++i) {
      Narrow value;
      std::memcpy(&value, in + i * sizeof(Narrow), sizeof(Narrow));
      Wide number;
      if constexpr (std::is_same_v<Narrow, Half>) number = FromHalf(value);
      else number = value;
      std::memcpy(to + i * sizeof(Wide), &number, sizeof(Wide));
    }
  };
  if (to_type == Type::Float32) widen(Half{}, float{});
  else if (to_type.is_floating()) stored == sizeof(Half) ? widen(Half{}, double{}) : widen(float{}, double{});
  else if (to_type.is_unsigned_integer() || encoding.no_sign) widen(uint32_t{}, uint64_t{});
  else widen(int32_t{}, int64_t{});
  return true;
}

namespace {
std::optional<std::pair<int64_t, int64_t>> IntegerBounds(const std::optional<std::string_view>& lower, const std::optional<std::string_view>& upper,
                                                         ValueEncoding encoding, const Type& type) {
  if (!lower || !upper || lower->size() != encoding.bytes || upper->size() != encoding.bytes) return {};
  int64_t low = DecodeBound(*lower, encoding.big_endian), high = DecodeBound(*upper, encoding.big_endian);
  if (type == Type::UInt32) {
    low = static_cast<uint32_t>(low);
    high = static_cast<uint32_t>(high);
  }
  if (low > high) return {};
  if (type.is_time() && (low < 0 || high >= TicksPerDay(type))) return {};
  return std::pair{low, high};
}
}  // namespace

bool HasIntegerBounds(const Type& type) {
  switch (type.id()) {
    case TypeId::Int8:
    case TypeId::Int16:
    case TypeId::Int32:
    case TypeId::Int64:
    case TypeId::Date32:
    case TypeId::kDate64:
    case TypeId::Timestamp:
    case TypeId::kTime32:
    case TypeId::kTime64:
    case TypeId::kDuration:
    case TypeId::Decimal128:
      return true;
    default:
      return false;
  }
}

std::optional<std::pair<int64_t, int64_t>> IntegerBounds(const ColumnRange& stats, ValueEncoding encoding, const Type& type) {
  return IntegerBounds(stats.lower, stats.upper, encoding, type);
}

std::optional<std::pair<Int128, Int128>> ExtremeNumbers(const ColumnRange& stats, ValueEncoding encoding, Type type) {
  // Floating-point statistics leave out NaN, which is the greatest value here, and may name either zero.
  if (!encoding.bytes || type == Type::Boolean || type.is_floating() || !stats.lower || !stats.upper ||
      stats.lower->size() != encoding.bytes || stats.upper->size() != encoding.bytes) return {};
  if (!stats.extremes) return {};
  Int128 low = DecodeBound(*stats.lower, encoding.big_endian), high = DecodeBound(*stats.upper, encoding.big_endian);
  if (type.is_unsigned_integer()) {
    const auto mask = (Int128{1} << (8 * encoding.bytes)) - 1;
    low &= mask;
    high &= mask;
  }
  if (low > high) return {};
  // The reader reports a value that is too large for its type.
  if (type.id() == TypeId::Decimal128) {
    const auto limit = DecimalPower(type.precision());
    if (high >= limit || low <= -limit) return {};
  }
  if (const int bits = type.integer_bits(); bits && bits < 8 * encoding.bytes) {
    const auto limit = Int128{1} << (type.is_unsigned_integer() ? bits : bits - 1);
    if (high >= limit || low < (type.is_unsigned_integer() ? Int128{0} : -limit)) return {};
  }
  if (type.is_time() && (low < 0 || high >= TicksPerDay(type))) return {};
  return std::pair{low, high};
}

std::optional<std::pair<Int128, Int128>> ExtremeFloats(const ColumnRange& stats, ValueEncoding encoding, Type type, const FloatEntries* entries) {
  if (!stats.all_coded) entries = nullptr;  // It says nothing about the pages that do not use it.
  if (!stats.extremes || !(stats.nan_count == 0 || (entries && !entries->nan))) return {};
  const auto bits = [&]<class Float, class Bits>(Float, Bits) -> std::optional<std::pair<Int128, Int128>> {
    // A column of the file can have another type than that of the table.
    if (encoding.stored || encoding.integers || encoding.bytes != sizeof(Float) || stats.lower->size() != sizeof(Float) || stats.upper->size() != sizeof(Float)) return {};
    const auto low = std::bit_cast<Float>(static_cast<Bits>(DecodeBound(*stats.lower, false)));
    const auto high = std::bit_cast<Float>(static_cast<Bits>(DecodeBound(*stats.upper, false)));
    if (!(low <= high)) return {};  // Also if one of them is NaN.
    if ((!low || !high) && (!entries || entries->zero == entries->minus_zero)) return {};
    const auto zero = entries && entries->minus_zero ? -Float{} : Float{};
    return std::pair{Int128{std::bit_cast<Bits>(low ? low : zero)}, Int128{std::bit_cast<Bits>(high ? high : zero)}};
  };
  return type == Type::Float32 ? bits(float{}, int32_t{}) : bits(double{}, int64_t{});
}

std::optional<std::pair<std::string_view, std::string_view>> ExtremeStrings(const ColumnRange& stats, Type type) {
  if (!stats.extremes || *stats.lower > *stats.upper) return {};
  // The reader reports text that is not UTF-8.
  const auto valid = [](std::string_view s) { return ValidUtf8(reinterpret_cast<const uint8_t*>(s.data()), s.size()); };
  if (type.is_text() && (!valid(*stats.lower) || !valid(*stats.upper))) return {};
  return std::pair{*stats.lower, *stats.upper};
}

namespace {
using Transport = thrift::transport::TMemoryBuffer;
using namespace thrift::protocol;
using Locations = std::pmr::vector<PageLocation>;
using WireBytes = std::pmr::vector<uint8_t>;

class IndexProtocol : public TCompactProtocolT<Transport> {
 public:
  explicit IndexProtocol(WireBytes& bytes)
      : TCompactProtocolT(std::make_shared<Transport>(bytes.data(), bytes.size(), Transport::OBSERVE),
                          bytes.size(), bytes.size()) {}
  bool finished() const { return !trans_->available_read(); }
  std::string_view Bound() {
    int32_t length;
    readVarint32(length);
    if (length < 0 || uint32_t(length) > trans_->available_read())
      throw TProtocolException(TProtocolException::INVALID_DATA);
    uint8_t* data;
    uint32_t remaining;
    trans_->getBuffer(&data, &remaining);
    trans_->consume(length);
    return {reinterpret_cast<const char*>(data), size_t(length)};
  }
};

// An unusable optional block leaves the ordinary column reader in charge.
template<class Parse>
bool ReadIndex(const File& file, IndexBlock block, int64_t end, WireBytes& bytes, Parse parse) {
  if (!block.valid(end) || block.length > kLargestIndex) return false;
  bytes.resize(block.length);
  file.Read(block.offset, std::as_writable_bytes(std::span(bytes)));
  try {
    IndexProtocol p(bytes);
    std::string name;
    p.readStructBegin(name);
    for (;;) {
      TType type;
      int16_t id;
      p.readFieldBegin(name, type, id);
      if (type == T_STOP) break;
      if (!parse(p, id, type)) return false;
      p.readFieldEnd();
    }
    p.readStructEnd();
    return p.finished();
  } catch (const thrift::TException&) {
    return false;
  }
}

}

bool ReadLocations(const File& file, const ColumnRange& chunk, const ColumnIndexes& indexes,
                   int64_t end, int64_t rows, Locations& pages) {
  WireBytes bytes(pages.get_allocator().resource());
  const auto finish = chunk.offset + chunk.length; // validated at group open
  int64_t pos = indexes.data_offset;
  if (pos < chunk.offset || pos >= finish) return false;
  std::optional<uint32_t> byte_count_pages;
  const bool valid = ReadIndex(file, indexes.offsets, end, bytes, [&](IndexProtocol& p, int id, TType type) {
    if (type != T_LIST) return false;
    TType item;
    uint32_t n;
    p.readListBegin(item, n);
    if (id == 1 && item == T_STRUCT && pages.empty() && n && n <= rows && n <= bytes.size() / 4) {
      pages.reserve(n);
      for (uint32_t i = 0; i < n; ++i) {
        format::PageLocation loc;
        loc.read(&p);
        if (loc.offset != pos || loc.compressed_page_size <= 0 || loc.compressed_page_size > finish - pos ||
            loc.first_row_index < 0 || loc.first_row_index >= rows) return false;
        if (i) {
          const auto count = loc.first_row_index - pages.back().first_row;
          if (count <= 0 || count > INT32_MAX) return false;
          pages.back().rows = static_cast<int32_t>(count);
        } else if (loc.first_row_index != 0) return false;
        pages.push_back({pos, loc.first_row_index, loc.compressed_page_size, 0});
        pos += loc.compressed_page_size;
      }
    } else if (id == 2 && item == T_I64 && !byte_count_pages && n <= rows) {
      byte_count_pages = n;
      for (uint32_t i = 0; i < n; ++i) {
        int64_t count;
        p.readI64(count);
        if (count < 0) return false;
      }
    } else return false;
    p.readListEnd();
    return true;
  });
  if (!valid || pages.empty() || pos != finish || rows - pages.back().first_row > INT32_MAX ||
      (byte_count_pages && *byte_count_pages != pages.size())) {
    pages.clear();
    return false;
  }
  pages.back().rows = static_cast<int32_t>(rows - pages.back().first_row);
  return true;
}

namespace {
struct FilterIndex {
  explicit FilterIndex(std::pmr::memory_resource* resource) : bytes(resource), converted(resource), stats(resource) {}
  WireBytes bytes; // owns the strings referenced by stats
  std::pmr::vector<char> converted; // or these values, if those of the column are not as in the file
  std::pmr::vector<PageStats> stats;
  size_t page = 0;
  PageStats segment; // Bounds and null counts for the current row interval.
};

// How many bytes a bound has in the file and in the column. Zeros if it is the same in both.
struct BoundSizes { size_t stored, converted; };
BoundSizes SizesOfBound(Type type, const ValueEncoding& encoding) {
  if (encoding.uuid) return {kUuidBytes, encoding.fixed_length()};
  if (!encoding.stored) return {0, 0};
  return {encoding.stored, encoding.decimals ? encoding.bytes : type == Type::Float32 ? sizeof(float) : sizeof(int64_t)};
}

// Nothing for a bound that the column cannot hold. Then the file has a value that is an error, or a bound that is none of its values.
std::optional<std::string_view> ConvertBound(Type type, const ValueEncoding& encoding, std::string_view bound, char* to) {
  const auto from = std::as_bytes(std::span(bound));
  auto* const bytes = reinterpret_cast<std::byte*>(to);
  if (encoding.uuid) WriteUuid(from.data(), bytes);
  else if (!ConvertNumbers(type, encoding, from, bytes)) return {};
  return std::string_view(to, SizesOfBound(type, encoding).converted);
}

bool ReadBounds(const File& file, const ColumnRange& chunk, IndexBlock bounds, int64_t end, Type type,
                ValueEncoding encoding, std::span<const PageLocation> pages, FilterIndex& dest) {
  unsigned fields = 0;
  dest.stats.resize(pages.size());
  bool valid = ReadIndex(file, bounds, end, dest.bytes, [&](IndexProtocol& p, int id, TType wire) {
    if (id < 1 || id > 8 || (fields & (1U << id))) return false;
    fields |= 1U << id;
    if (id == 4) {
      if (wire != T_I32) return false;
      int32_t order;
      p.readI32(order);
      return order >= 0 && order <= 2;
    }
    if (wire != T_LIST) return false;
    TType item;
    uint32_t n;
    p.readListBegin(item, n);
    if ((id <= 5 || id == 8) && n != pages.size()) return false;
    if (item != (id == 1 ? T_BOOL : id <= 3 ? T_STRING : T_I64)) return false;
    for (uint32_t i = 0; i < n; ++i) {
      if (id == 1) {
        int8_t b;
        p.readByte(b);
        if (b != 1 && b != 2) return false;
        dest.stats[i].all_null = b == 1;
      } else if (id <= 3) {
        (id == 2 ? dest.stats[i].lower : dest.stats[i].upper) = p.Bound();
      } else {
        int64_t count;
        p.readI64(count);
        if (count < 0) return false;
        if (id == 5) dest.stats[i].null_count = count;
      }
    }
    p.readListEnd();
    return true;
  });
  if (!valid || (fields & 30) != 30) return false;
  const auto [stored, converted] = SizesOfBound(type, encoding);
  const size_t width = stored ? stored : encoding.bytes;  // Zero if it can be any.
  dest.converted.resize(2 * pages.size() * converted);
  for (size_t i = 0; i < pages.size(); ++i) {
    auto& s = dest.stats[i];
    if (s.null_count > pages[i].rows ||
        (s.null_count >= 0 && s.all_null != (s.null_count == pages[i].rows))) return false;
    if (s.all_null) {
      if (!s.lower->empty() || !s.upper->empty()) return false;
      s.lower.reset();
      s.upper.reset();
    } else {
      if (width && (s.lower->size() != width || s.upper->size() != width)) return false;
      if (type.has_byte_offsets() && *s.lower > *s.upper) return false;
      if (stored) {
        auto* const to = dest.converted.data() + 2 * i * converted;
        s.lower = ConvertBound(type, encoding, *s.lower, to);
        s.upper = ConvertBound(type, encoding, *s.upper, to + converted);
      }
      if (type == Type::Boolean && (uint8_t(s.lower->front()) > 1 || uint8_t(s.upper->front()) > 1 ||
                                    *s.lower > *s.upper)) return false;
    }
    // A chunk count of zero applies to every subdivision. A positive count
    // cannot be assigned to any particular page or subrange.
    s.nan_count = chunk.nan_count == 0 ? 0 : -1;
  }
  return true;
}
}

void SelectPages(const File& file, const FileLayout& layout, const RowGroup& group,
                 std::span<const size_t> selected, std::span<const size_t> bounded,
                 std::span<const std::shared_ptr<const BoundExpr>> predicates, std::span<const ScanKeyFilter> keys,
                 std::span<const std::shared_ptr<const BoundExpr>> hints, PageSelection& out, int64_t begin, int64_t limit,
                 const HiddenRows* hidden, const std::function<void()>& before_rest) {
  auto* resource = out.ranges.get_allocator().resource();
  std::pmr::vector<FilterIndex> filters(resource);
  const auto places = bounded.empty() ? 0 : std::ranges::max(bounded) + 1;
  filters.reserve(places);
  while (filters.size() < places) filters.emplace_back(resource);
  out.locations.resize(selected.size());
  bool indexed = false;
  for (const auto i : bounded) {
    const auto c = selected[i];
    const auto& chunk = group.Column(c);
    auto& f = filters[i];
    const auto& indexes = group.Indexes(c);
    if (indexes.bounds.valid(layout.footer_start) &&
        ReadLocations(file, chunk, indexes, layout.footer_start, group.rows, out.locations[i]) &&
        ReadBounds(file, chunk, indexes.bounds, layout.footer_start, layout.schema.fields[c].type,
                   layout.encodings[c], out.locations[i], f)) indexed = true;
    else f.stats.clear();
  }
  if (!indexed) { out.locations.clear(); return; }

  // Evaluate the same expression on intervals delimited by every indexed
  // filter column. A null count is exact on a subinterval only for all/none.
  const auto stats_at = [&](size_t slot) -> const PageStats& { return filters[slot].segment; };
  // As for a row group, only a condition that can fail keeps those behind it from being used.
  const auto can_fail = std::ranges::find_if(predicates, [](const auto& e) { return CanFailOnAnyRow(*e, Overflow::AllMayHide); }) - predicates.begin();
  uint64_t runtime_pruned = 0;
  for (int64_t start = begin; start < limit;) {
    int64_t end = limit;
    for (const auto i : bounded) {
      auto& f = filters[i];
      if (f.stats.empty()) continue;
      const auto& pages = out.locations[i];
      while (f.page + 1 < pages.size() && pages[f.page + 1].first_row <= start) ++f.page;
      const auto& page = pages[f.page];
      end = std::min(end, page.first_row + page.rows);
    }
    const auto rows = end - start;
    for (const auto i : bounded) {
      auto& f = filters[i];
      auto& stats = f.segment;
      if (!f.stats.empty()) stats = f.stats[f.page];
      else {
        const auto& s = group.Column(selected[i]);
        stats = {s.lower, s.upper, s.null_count, s.nan_count == 0 ? 0 : -1, s.null_count == group.rows};
      }
      stats.null_count = stats.all_null ? rows : stats.null_count == 0 ? 0 : -1;
    }
    bool match = true;
    for (const auto& expr : predicates) {
      auto result = Matches(*expr, layout, rows, selected, stats_at);
      if (!result && &expr - predicates.data() >= can_fail) break;
      if (result && !*result) { match = false; break; }
    }
    const bool static_match = match;
    for (const auto& key : keys) {
      const auto c = selected[key.column];
      const auto& s = stats_at(key.column);
      if (s.all_null) match = false;
      if (const auto bounds = IntegerBounds(s.lower, s.upper, layout.encodings[c], layout.schema.fields[c].type);
          bounds && !key.filter->MayMatchRange(bounds->first, bounds->second)) match = false;
    }
    for (const auto& hint : hints) {
      const auto result = Matches(*hint, layout, rows, selected, stats_at);
      if (result && !*result) match = false;
    }
    if (static_match && !match)
      runtime_pruned += rows - (hidden ? hidden->Count(group.ordinal + start, group.ordinal + end) : 0);
    if (match) {
      if (!out.ranges.empty() && out.ranges.back().second == start) out.ranges.back().second = end;
      else out.ranges.emplace_back(start, end);
    }
    start = end;
  }
  if (out.ranges.size() == 1 && out.ranges.front() == std::pair<int64_t,int64_t>{0, group.rows}) {
    out.ranges.clear();
    out.locations.clear();
    return;
  }
  if (before_rest && !out.ranges.empty()) before_rest();
  for (size_t i = 0; i < selected.size(); ++i)
    if (!out.ranges.empty() && out.locations[i].empty())
      ReadLocations(file, group.Column(selected[i]), group.Indexes(selected[i]), layout.footer_start, group.rows, out.locations[i]);
  if (auto* op = ProfileScope::Current()) {
    ProfileSlot::Add(op->op.runtime_filter_rows_in, runtime_pruned);
    ProfileSlot::Add(op->op.runtime_filter_rows_pruned, runtime_pruned);
  }
}

bool ContradictoryRanges(const ScanProjection& projection) {
  struct Endpoint { const BoundExpr* value = nullptr; bool open = false; };
  auto compare = [](const BoundExpr& a, const BoundExpr& b) {
    if (a.type.has_byte_offsets()) return a.text.compare(b.text);
    if (a.type.id() == TypeId::Decimal128 || b.type.id() == TypeId::Decimal128)
      return CompareDecimal(LiteralNumber(a), a.type.scale(), LiteralNumber(b), b.type.scale());
    return (LiteralNumber(a) > LiteralNumber(b)) - (LiteralNumber(a) < LiteralNumber(b));
  };
  for (size_t i = 0; i < projection.filters.size(); ++i) {
    Endpoint lower, upper;
    auto tighten = [&](Endpoint& end, bool is_lower, const BoundExpr* value, bool open) {
      int cmp = end.value ? compare(*value, *end.value) : 0;
      if (!end.value || (is_lower ? cmp > 0 : cmp < 0) || (cmp == 0 && open)) end = {value, open};
    };
    auto intersect = [&](auto&& self, const BoundExpr& expr) -> bool {
      CheckStack();
      if (expr.op == Op::And) return self(self, *expr.left) && self(self, *expr.right);
      if (expr.op == Op::Between) {
        if (!expr.left || !expr.right || !expr.otherwise) return false;
        const auto* column = PhysicalColumn(expr.left.get());
        const auto* lo = LiteralBound(expr.right.get());
        const auto* hi = LiteralBound(expr.otherwise.get());
        if (!column || column->op != Op::Column || !lo || !hi) return false;
        if (column->column != i || column->type.is_floating()) return true;
        if (expr.value && compare(*lo, *hi) > 0) std::swap(lo, hi);
        tighten(lower, true, lo, false);
        tighten(upper, false, hi, false);
        return true;
      }
      if (expr.op != Op::Less && expr.op != Op::LessEqual && expr.op != Op::Equal) return false;
      const auto* lhs_col = PhysicalColumn(expr.left.get());
      const auto* rhs_col = PhysicalColumn(expr.right.get());
      bool reversed = rhs_col && rhs_col->op == Op::Column;
      const auto* column = reversed ? rhs_col : lhs_col;
      const auto* value = LiteralBound(reversed ? expr.left.get() : expr.right.get());
      if (!column || column->op != Op::Column || !value) return false;
      if (column->column != i || column->type.is_floating()) return true;
      bool open = expr.op == Op::Less;
      if (reversed || expr.op == Op::Equal) tighten(lower, true, value, open);
      if (!reversed || expr.op == Op::Equal) tighten(upper, false, value, open);
      return true;
    };
    for (const auto& expr : projection.predicates) {
      if (!intersect(intersect, *expr) && CanFailOnAnyRow(*expr, Overflow::AllMayHide)) break;
      if (lower.value && upper.value) {
        int cmp = compare(*lower.value, *upper.value);
        if (cmp > 0 || (cmp == 0 && (lower.open || upper.open))) return true;
      }
    }
  }
  return false;
}

Int128 ValueWithinBounds(const ColumnRange& stats, ValueEncoding encoding) {
  for (const auto& bound : {stats.lower, stats.upper})
    if (bound && bound->size() == encoding.bytes) return DecodeBound(*bound, encoding.big_endian);
  return 0;
}

namespace {
// The statistics of the columns of a condition: those of a row group, or without one what all of the file have in common. One type for
// both, or Matches() would be there twice.
struct StatsOfFilters {
  std::span<const size_t> filters;
  const FileLayout& file;
  const RowGroup* group = nullptr;
  GroupStats* kept = nullptr;
  ColumnRange operator()(size_t slot) const {
    if (kept) return kept->Column(filters[slot]);
    return group ? group->Column(filters[slot]) : *file.columns->TogetherOf(filters[slot])->shared;
  }
};
}  // namespace

// Whether a condition reads a part of a text. A bound that is cut inside of a character says nothing about that, and the one of each row group
// has to be looked at.
static bool ReadsPartOfText(const BoundExpr& expr) {
  CheckStack();
  const auto reads = [](const auto& part) { return part && ReadsPartOfText(*part); };
  return expr.op == Op::Substr || expr.op == Op::Left || reads(expr.left) || reads(expr.right) || reads(expr.otherwise) || std::ranges::any_of(expr.fields, reads);
}

// Whether a condition can be tested by statistics at all depends on its form alone. So one that is dropped here has an answer in each row group,
// and could not have kept the conditions behind it from counting, see Excluding().
std::vector<std::shared_ptr<const BoundExpr>> ThatMayExclude(const FileLayout& file, std::span<const size_t> filters,
                                                              std::span<const std::shared_ptr<const BoundExpr>> predicates) {
  std::vector<std::shared_ptr<const BoundExpr>> out(predicates.begin(), predicates.end());
  std::erase_if(out, [&](const auto& expr) {
    bool known = !ReadsPartOfText(*expr);
    VisitColumnRefs(*expr, [&](size_t slot) {
      const auto* together = file.columns->TogetherOf(filters[slot]);
      known = known && together && together->shared;
    });
    if (!known) return false;
    const auto possible = Matches(*expr, file, 2, filters, StatsOfFilters{filters, file});
    return possible && *possible;
  });
  return out;
}

const BoundExpr* Excluding(const FileLayout& file, const RowGroup& group, std::span<const size_t> filters,
                           std::span<const std::shared_ptr<const BoundExpr>> predicates, GroupStats* kept) {
  const StatsOfFilters stats_at{filters, file, &group, kept};
  for (const auto& expr : predicates) {
    auto possible = Matches(*expr, file, group.rows, filters, stats_at);
    // A condition behind this one counts too, unless this one can fail: then its rows have to be computed.
    if (!possible && CanFailOnAnyRow(*expr, Overflow::AllMayHide)) break;
    if (possible && !*possible) return expr.get();
  }
  return nullptr;
}

bool MayMatch(const FileLayout& file, const RowGroup& group, std::span<const size_t> filters,
              std::span<const std::shared_ptr<const BoundExpr>> predicates, GroupStats* kept) {
  return !Excluding(file, group, filters, predicates, kept);
}

std::shared_ptr<const BoundExpr> Negation(const std::shared_ptr<const BoundExpr>& expr) {
  CheckStack();
  if (expr->op == Op::Not) return expr->left;
  auto result = std::make_shared<BoundExpr>(*expr);
  switch (expr->op) {
    case Op::Equal: result->op = Op::NotEqual; return result;
    case Op::NotEqual: result->op = Op::Equal; return result;
    case Op::IsNotNull: result->op = Op::IsNull; return result;
    case Op::Less: case Op::LessEqual:
      result->op = expr->op == Op::Less ? Op::LessEqual : Op::Less;
      std::swap(result->left, result->right);
      return result;
    case Op::And: case Op::Or:
      result->op = expr->op == Op::And ? Op::Or : Op::And;
      result->left = Negation(expr->left);
      result->right = Negation(expr->right);
      return result->left && result->right ? result : nullptr;
    case Op::Between: {
      if (expr->value) return nullptr;  // The bounds of BETWEEN SYMMETRIC can be in either order.
      result->otherwise = nullptr;
      result->op = Op::Less;
      auto above = std::make_shared<BoundExpr>(*result), either = std::make_shared<BoundExpr>(*result);
      above->left = expr->otherwise;
      above->right = expr->left;
      either->op = Op::Or;
      either->left = std::move(result);
      either->right = std::move(above);
      return either;
    }
    case Op::Column: case Op::StartsWith: case Op::IsIn:
      *result = {};
      result->op = Op::Not;
      result->type = Type::Boolean;
      result->left = expr;
      return result;
    default: return nullptr;
  }
}

// Whether the bounds can be values of the type. The reader reports a value that cannot.
static bool BoundsFit(const ColumnRange& stats, ValueEncoding encoding, Type type) {
  for (const auto& bound : {stats.lower, stats.upper}) {
    if (!bound) continue;
    if (type.is_text() && !ValidUtf8(reinterpret_cast<const uint8_t*>(bound->data()), bound->size())) return false;
    if (!encoding.bytes || bound->size() != encoding.bytes || type.is_floating()) continue;
    const auto value = DecodeBound(*bound, encoding.big_endian);
    Int128 limit = 0;
    if (type.id() == TypeId::Decimal128) limit = DecimalPower(type.precision());
    else if (const int bits = type.integer_bits(); bits && bits < 8 * encoding.bytes)
      limit = Int128{1} << (type.is_unsigned_integer() ? bits : bits - 1);
    if (limit && (value >= limit || value < (type.is_unsigned_integer() ? 0 : -limit))) return false;
  }
  return true;
}

bool NoneMatches(const FileLayout& file, const RowGroup& group, std::span<const size_t> columns, const BoundExpr& expr,
                 GroupStats* kept) {
  const auto stats_of = [&](size_t c) { return kept ? kept->Column(c) : group.Column(c); };
  // A NULL from a column, a bound or a list can make the condition NULL, and that is not false.
  const auto unsure = [&](const auto& self, const BoundExpr& e) -> bool {
    CheckStack();
    if (e.op == Op::Column) {
      const auto c = columns[e.column];
      const auto stats = stats_of(c);
      return stats.null_count > 0 || (stats.null_count < 0 && file.schema.fields[c].nullable) ||
             !BoundsFit(stats, file.encodings[c], file.schema.fields[c].type);
    }
    return e.op == Op::TypedNull || (e.membership && e.membership->has_null) || (e.left && self(self, *e.left)) ||
           (e.right && self(self, *e.right)) || (e.otherwise && self(self, *e.otherwise));
  };
  if (unsure(unsure, expr)) return false;
  const auto possible = Matches(expr, file, group.rows, columns, [&](size_t slot) { return stats_of(columns[slot]); });
  return possible && !*possible;
}

void ColumnRange::Validate(int64_t rows, int64_t footer_start) const {
  if (external) Unsupported("external Parquet column files are unsupported");
  if (encrypted) Unsupported("encrypted Parquet column is unsupported");
  if (values != rows) Invalid("Parquet column row counts disagree");
  if (codec == Codec::Unsupported)
    throw EngineError(ErrorCode::NotImplemented, "unsupported Parquet compression codec " +
        to_string(static_cast<format::CompressionCodec::type>(wire_codec)));
  if (!supported_encoding) Unsupported("unsupported Parquet encoding");
  if (offset < 4 || length <= 0 || offset > footer_start || length > footer_start - offset)
    Invalid("Parquet column range exceeds data region");
}

namespace {
// The names of the fields that lead to a leaf, in the schema that was read. Not copies: many leaves can lie
// below one long name.
using WirePath = std::vector<std::string_view>;

struct WireNode {
  const format::SchemaElement& field;
  size_t first_leaf;
  std::vector<WireNode> children;
};

WireNode ReadNode(std::span<const format::SchemaElement> schema, size_t& index,
                  std::vector<size_t>& leaves, std::vector<WirePath>& paths, WirePath& path) {
  if (index >= schema.size() || path.size() > 64) Invalid("invalid Parquet schema nesting");
  const auto pos = index++;
  const auto& field = schema[pos];
  if (!field.__isset.repetition_type || field.repetition_type < format::FieldRepetitionType::REQUIRED ||
      field.repetition_type > format::FieldRepetitionType::REPEATED) Invalid("invalid Parquet field repetition");
  path.push_back(field.name);
  WireNode node{field, leaves.size()};
  if (field.__isset.type) {
    if (field.__isset.num_children || field.type < format::Type::BOOLEAN ||
        field.type > format::Type::FIXED_LEN_BYTE_ARRAY) Invalid("invalid Parquet leaf type");
    leaves.push_back(pos);
    paths.push_back(path);
  } else {
    if (!field.__isset.num_children || field.num_children <= 0 ||
        size_t(field.num_children) > schema.size() - index) Invalid("invalid Parquet group size");
    for (int i = 0; i < field.num_children; ++i)
      node.children.push_back(ReadNode(schema, index, leaves, paths, path));
  }
  path.pop_back();
  return node;
}

bool IsList(const format::SchemaElement& f) {
  return f.logicalType.__isset.LIST || (f.__isset.converted_type && f.converted_type == format::ConvertedType::LIST);
}
bool IsMap(const format::SchemaElement& f) {
  return f.logicalType.__isset.MAP || (f.__isset.converted_type &&
      (f.converted_type == format::ConvertedType::MAP || f.converted_type == format::ConvertedType::MAP_KEY_VALUE));
}
// Whether the repeated group in a list only wraps the element. The historical array and <name>_tuple groups are
// themselves elements.
bool WrapsElement(const WireNode& list) {
  const auto& wrapper = list.children.front();
  return wrapper.children.size() == 1 && wrapper.children[0].field.repetition_type != format::FieldRepetitionType::REPEATED &&
         wrapper.field.name != "array" && wrapper.field.name != list.field.name + "_tuple";
}

// A repeated field without a LIST around it is a list and its element in one. A file has one ID for both. This has
// another one for the element, if there is a mapping by name.
using ElementIds = std::unordered_map<const format::SchemaElement*, int32_t>;
// The IDs of a field and of those inside it, depth first, or -1 for one that has none.
struct FieldIds {
  const ElementIds& elements;
  std::vector<int32_t> found = {};
  void Add(const format::SchemaElement& f, bool element) {
    if (const auto own = element ? elements.find(&f) : elements.end(); own != elements.end()) found.push_back(own->second);
    else found.push_back(f.__isset.field_id && f.field_id >= 0 ? f.field_id : -1);
  }
};

BloomType BloomTypeOf(const Type& type, const ValueEncoding& encoding) noexcept {
  if (encoding.only_nulls || encoding.uuid || encoding.fixed != 0 || encoding.big_endian) return BloomType::None;
  switch (type.id()) {
    case TypeId::Int8: return BloomType::Int8;
    case TypeId::Int16: return BloomType::Int16;
    case TypeId::Int32: return BloomType::Int32;
    case TypeId::Int64: return BloomType::Int64;
    case TypeId::UInt8: return BloomType::UInt8;
    case TypeId::UInt16: return BloomType::UInt16;
    case TypeId::UInt32: return BloomType::UInt32;
    case TypeId::UInt64: return BloomType::UInt64;
    case TypeId::Utf8:
    case TypeId::kLargeUtf8:
    case TypeId::Binary:
    case TypeId::kLargeBinary: return BloomType::Bytes;
    default: return BloomType::None;
  }
}

Field ResolveField(const WireNode& node, const ArrowFieldHint* hint, std::vector<ValueEncoding>& encodings,
                   std::vector<BloomType>& bloom_types, FieldIds& ids, bool binary_as_string, bool repeated_element = false) {
  const auto& f = node.field;
  const bool nullable = f.repetition_type == format::FieldRepetitionType::OPTIONAL;
  const auto repeated = format::FieldRepetitionType::REPEATED;
  ids.Add(f, repeated_element);
  if (f.repetition_type == repeated && !repeated_element) {
    auto item = ResolveField(node, hint ? hint->Child(0) : nullptr, encodings, bloom_types, ids, binary_as_string, true);
    return {f.name, hint && hint->kind == TypeId::kLargeList ? Type::LargeList(std::move(item)) : Type::List(std::move(item)), false};
  }
  const bool list = IsList(f), map = IsMap(f);
  if (list || map) {
    if (list == map || node.children.size() != 1 || node.children[0].field.repetition_type != repeated)
      Invalid("invalid Parquet repeated container");
    const auto& wrapper = node.children.front();
    const auto* item_hint = hint ? hint->Child(0) : nullptr;
    if (map) {
      if (wrapper.children.size() != 2 || wrapper.children[0].field.repetition_type != format::FieldRepetitionType::REQUIRED ||
          wrapper.children[1].field.repetition_type == repeated) Invalid("invalid Parquet map entries");
      auto key = ResolveField(wrapper.children[0], item_hint ? item_hint->Child(0) : nullptr, encodings, bloom_types, ids, binary_as_string);
      auto value = ResolveField(wrapper.children[1], item_hint ? item_hint->Child(1) : nullptr, encodings, bloom_types, ids, binary_as_string);
      if (item_hint && item_hint->Child(0)) key.name = item_hint->Child(0)->name;
      if (item_hint && item_hint->Child(1)) value.name = item_hint->Child(1)->name;
      return {f.name, Type::Map(std::move(key), std::move(value), hint && hint->sorted), nullable};
    }
    auto item = WrapsElement(node) ? ResolveField(wrapper.children[0], item_hint, encodings, bloom_types, ids, binary_as_string)
                                   : ResolveField(wrapper, item_hint, encodings, bloom_types, ids, binary_as_string, true);
    if (item_hint) item.name = item_hint->name;
    return {f.name, hint && hint->kind == TypeId::kLargeList ? Type::LargeList(std::move(item)) :
                                                               Type::List(std::move(item)), nullable};
  }
  if (!node.children.empty()) {
    std::vector<Field> fields;
    for (size_t i = 0; i < node.children.size(); ++i)
      fields.push_back(ResolveField(node.children[i], hint ? hint->Child(i) : nullptr, encodings, bloom_types, ids, binary_as_string));
    return {f.name, Type::Struct(std::move(fields)), nullable};
  }
  ValueEncoding encoding{};
  auto type = ReadType(f, encoding, binary_as_string);
  if (hint && type == Type::Utf8 && (hint->kind == TypeId::kLargeUtf8 || hint->kind == TypeId::kLargeBinary)) type = Type::LargeUtf8();
  if (hint && type == Type::Binary() && hint->kind == TypeId::kLargeBinary) type = Type::LargeBinary();
  if (hint && type == Type::Int64 && hint->kind == TypeId::kDuration) type = Type::Duration(hint->unit);
  encodings.push_back(encoding);
  bloom_types.push_back(BloomTypeOf(type, encoding));
  return {f.name, type, nullable};
}

// The schema leaves a scan reads, and the wire schema they come from.
struct LeafPlan {
  std::vector<format::SchemaElement> schema;
  std::unordered_map<std::string_view, std::size_t> positions;
  std::vector<WireNode> roots;
  std::vector<size_t> leaves;
  std::vector<WirePath> paths;
  std::vector<std::size_t> selected;
  // For each leaf, its position among the leaves of the selected fields.
  std::vector<size_t> slots;
  size_t slot_count = 0;
  // For each leaf, whether it is a whole field, neither repeated nor inside another one.
  std::vector<bool> whole;
  // Whether the field IDs are those of ParquetFile::field_ids and not of the file.
  bool ids_by_name = false;
  ElementIds element_ids;
};

// Gives each field of a file the ID that its name has in the table, or none.
class IdsByName {
 public:
  IdsByName(LeafPlan& plan, const ParquetFieldIds& ids) : schema_(plan.schema), elements_(plan.element_ids), ids_(ids) {}
  // `name` is that of the field, or its role in a list or a map. `element` says that a LIST around it repeats it.
  void Set(const WireNode& node, const std::string& name, bool element = false) {
    CheckStack();
    path_.push_back(name);
    auto& field = schema_[static_cast<size_t>(&node.field - schema_.data())];
    const auto id = [&] {
      const auto found = ids_.by_name.find(path_);
      return found == ids_.by_name.end() ? -1 : found->second;
    };
    field.__set_field_id(id());
    const bool both = field.repetition_type == format::FieldRepetitionType::REPEATED && !element;
    if (both) {
      path_.push_back("element");
      elements_.emplace(&field, id());
    }
    // The group between a list or a map and what is in it is no field. If the file has another number of groups
    // there, ResolveField() says so.
    const bool list = IsList(field), map = IsMap(field);
    if ((list || map) && node.children.size() == 1) {
      const auto& group = node.children.front();
      if (map) for (size_t i = 0; i < std::min<size_t>(group.children.size(), 2); ++i) Set(group.children[i], i ? "value" : "key");
      else if (WrapsElement(node)) Set(group.children.front(), "element");
      else Set(group, "element", true);
    } else {
      for (const auto& child : node.children) Set(child, child.field.name);
    }
    if (both) path_.pop_back();
    path_.pop_back();
  }

 private:
  std::vector<format::SchemaElement>& schema_;
  ElementIds& elements_;
  const ParquetFieldIds& ids_;
  std::vector<std::string> path_;
};

// The places of the columns of a table among the fields of a file, or `absent` for one that the file surely
// does not have.
constexpr size_t absent = SIZE_MAX;
// Where a file has the columns that it calls so.
std::vector<size_t> FindNames(const LeafPlan& plan, const std::vector<std::optional<std::string>>& names) {
  std::vector<size_t> found;
  for (const auto& name : names) {
    const auto root = name ? plan.positions.find(*name) : plan.positions.end();
    if (name && root == plan.positions.end()) throw EngineError(ErrorCode::Internal, "a Parquet file has other columns than before");
    found.push_back(name ? root->second : absent);
  }
  return found;
}

std::vector<size_t> FindColumns(const LeafPlan& plan, const TableColumns& table) {
  const auto missing = [](const ParquetColumn& column, const std::string& what) {
    throw EngineError(ErrorCode::Invalid, "no column '" + column.name + "' of the table: " + what);
  };
  std::vector<size_t> found;
  if (!table.by_id()) {
    for (const auto& column : table.columns()) {
      const auto root = table.numbers(found.size()) ? plan.positions.end() : plan.positions.find(column.name);
      found.push_back(root == plan.positions.end() ? absent : root->second);
    }
    return found;
  }
  // The IDs of all fields, and the place of those that are not inside another one.
  std::unordered_map<int32_t, std::optional<size_t>> ids;
  bool unnamed = false;
  const auto put = [&](int32_t id, std::optional<size_t> root) {
    if (!ids.emplace(id, root).second) throw EngineError(ErrorCode::Invalid, "two fields have the field ID " + std::to_string(id));
  };
  const auto add = [&](auto&& self, const WireNode& node, std::optional<size_t> root) -> void {
    CheckStack();
    if (!node.field.__isset.field_id || node.field.field_id < 0) unnamed |= root.has_value();
    else put(node.field.field_id, root);
    if (const auto element = plan.element_ids.find(&node.field); element != plan.element_ids.end() && element->second >= 0)
      put(element->second, {});
    for (const auto& child : node.children) self(self, child, {});
  };
  for (size_t i = 0; i < plan.roots.size(); ++i) add(add, plan.roots[i], i);
  for (const auto& column : table.columns()) {
    if (table.numbers(found.size())) {
      found.push_back(absent);
      continue;
    }
    const auto id = column.field_ids.front();
    const auto field = ids.find(id);
    if (field != ids.end() && field->second) {
      found.push_back(*field->second);
      continue;
    }
    const auto text = std::to_string(id);
    if (field != ids.end()) missing(column, "its field ID " + text + " is that of a field inside another one");
    if (plan.ids_by_name) {
      found.push_back(absent);
      continue;
    }
    if (ids.empty()) missing(column, "the file has no field IDs");
    // One of these could be the column.
    if (unnamed) missing(column, "no field has the ID " + text + ", and some have none");
    found.push_back(absent);
  }
  return found;
}

std::unique_ptr<LeafPlan> MakeLeafPlan(std::vector<format::SchemaElement> schema,
    const std::optional<std::vector<std::string>>& columns, bool require_all, const TableColumns* table,
    const ParquetFieldIds* field_ids, const UnreadColumns* unread, const std::vector<std::optional<std::string>>* names) {
  auto plan = std::make_unique<LeafPlan>();
  plan->schema = std::move(schema);
  if (plan->schema.empty()) Invalid("missing Parquet schema");
  const auto& root = plan->schema.front();
  if (root.__isset.type || !root.__isset.num_children || root.num_children < 0)
    Invalid("invalid Parquet schema root");
  WirePath path;
  size_t pos = 1;
  for (int i = 0; i < root.num_children; ++i) {
    auto node = ReadNode(plan->schema, pos, plan->leaves, plan->paths, path);
    if (!plan->positions.emplace(node.field.name, i).second) Invalid("duplicate Parquet field name");
    plan->whole.resize(plan->leaves.size(), node.children.empty() &&
        node.field.repetition_type != format::FieldRepetitionType::REPEATED);
    plan->roots.push_back(std::move(node));
  }
  if (pos != plan->schema.size()) Invalid("Parquet schema child count disagrees");
  std::vector<bool> included(plan->roots.size());
  if (table) {
    const auto has_id = [](const auto& field) { return field.__isset.field_id && field.field_id >= 0; };
    if (field_ids && (field_ids->always || std::none_of(plan->schema.begin() + 1, plan->schema.end(), has_id))) {
      // Also those of the groups between a list or a map and what is in it, which have no name in the table.
      for (auto& field : plan->schema) field.__isset.field_id = false;
      IdsByName ids(*plan, *field_ids);
      for (const auto& node : plan->roots) ids.Set(node, node.field.name);
      plan->ids_by_name = true;
    }
    plan->selected = names ? FindNames(*plan, *names) : FindColumns(*plan, *table);
  } else if (names) {
    plan->selected = FindNames(*plan, *names);
  } else if (columns) {
    plan->selected.reserve(columns->size());
    for (const auto& name : *columns) {
      const auto found = plan->positions.find(name);
      if (found == plan->positions.end()) throw EngineError(ErrorCode::Invalid, "unknown Parquet column: " + name);
      if (included[found->second])
        throw EngineError(ErrorCode::Invalid, "duplicate Parquet column: " + name);
      included[found->second] = true;
      plan->selected.push_back(found->second);
    }
  } else {
    plan->selected.reserve(plan->positions.size());
    for (std::size_t i = 0; i < plan->positions.size(); ++i) plan->selected.push_back(i);
  }
  if (require_all && unread) {
    for (const auto& column : *unread) {
      const auto found = plan->positions.find(column.name);
      if (found == plan->positions.end()) throw EngineError(ErrorCode::Invalid, "unknown Parquet column: " + column.name);
      included[found->second] = true;
    }
  }
  if (require_all && plan->selected.size() + (unread ? unread->size() : 0) != plan->positions.size()) {
    for (const auto& [name, index] : plan->positions)
      if (!included[index])
        throw EngineError(ErrorCode::Invalid, "unexpected Parquet column: " + std::string(name));
  }
  plan->slots.assign(plan->leaves.size(), SIZE_MAX);
  for (auto index : plan->selected) {
    if (index == absent) continue;
    const auto end = index + 1 < plan->roots.size() ? plan->roots[index + 1].first_leaf : plan->leaves.size();
    for (auto leaf = plan->roots[index].first_leaf; leaf < end; ++leaf) plan->slots[leaf] = plan->slot_count++;
  }
  return plan;
}

// What a scan uses from one ColumnChunk and its ColumnMetaData.
struct ChunkStatistics {
  std::optional<int64_t> null_count, nan_count;
  // Views into the footer. Only one pair of bounds is usable.
  std::optional<std::string_view> max, min, max_value, min_value;
  std::optional<bool> max_exact, min_exact;
};
struct Chunk {
  bool encrypted = false, external = false;
  bool supported_encodings = true, literal_strings = false;
  // No value has another encoding than a dictionary's, or than that and PLAIN, as far as the list of encodings tells.
  bool only_coded = false, plain_or_coded = false;
  int32_t type = 0, codec = 0;
  int64_t num_values = 0, uncompressed_bytes = 0, compressed_bytes = 0, data_page_offset = 0;
  std::optional<int64_t> index_page_offset, dictionary_page_offset;
  std::optional<int64_t> offset_index_offset, column_index_offset;
  std::optional<int32_t> offset_index_length, column_index_length;
  std::optional<int64_t> bloom_filter_offset;
  std::optional<int32_t> bloom_filter_length;
  std::optional<int64_t> string_bytes;
  std::optional<ChunkStatistics> statistics;
  int64_t data_pages = 0;  // Zero if the writer does not say.
  int64_t coded_pages = 0;  // Those of them with the numbers of dictionary entries.
};
// What the first pass needs from every chunk, selected or not.
struct ChunkCheck {
  int32_t type = 0;
  bool has_meta_data = false, encrypted = false, path_matches = false;
  bool has_index_offset = false, has_index_length = false, has_bloom = false;
};
// What the first pass keeps. Positions count from the start of the footer.
struct GroupList {
  std::vector<int64_t> rows;
  std::vector<bool> indexed;
  std::vector<uint32_t> positions;  // For each row group, one for each selected leaf.
  bool has_bloom = false;
};

// A file with many row groups has a footer of many megabytes, almost all of
// it row groups, and planning a scan reads it on one thread. The generated
// Thrift reader builds an object for every column chunk. This decoder reads
// the row groups in place. The first pass checks every chunk and notes where
// the selected ones begin. ReadChunk then decodes the chunks that are used.
// It walks the same fields as the generated readers of RowGroup, ColumnChunk,
// ColumnMetaData, Statistics and SizeStatistics. It passes over the structs
// no scan uses without checking their required fields.
class GroupDecoder {
  using In = CompactReader;

 public:
  // Adds the row group at `in` to `out`, in the footer that begins at `footer`. If this throws,
  // `out` can hold more positions than its row groups need.
  static void Read(In& in, const uint8_t* footer, const LeafPlan& plan, GroupList& out) {
    ReadGroup(in, footer, &plan, out);
  }

  // Passes over a row group list exactly as Read does, keeping nothing and
  // judging nothing against a schema. A generic skip would follow the element
  // types on the wire, which Read and the generated readers ignore.
  static void Skip(In& in) {
    GroupList unused;
    const auto groups = in.Sequence();
    for (uint32_t i = 0; i < groups.count; ++i) ReadGroup(in, nullptr, nullptr, unused);
  }

  // Decodes a chunk that Read has passed over.
  static Chunk ReadChunk(In in) {
    if (auto* count = EntriesDecoded().load(std::memory_order_relaxed)) count->fetch_add(1, std::memory_order_relaxed);
    Chunk chunk;
    ChunkCheck check;
    ReadChunk<true>(in, chunk, check, nullptr);
    return chunk;
  }

 private:
  [[noreturn]] static void Missing() { In::Fail("Parquet metadata lacks a required field"); }

  static void ReadGroup(In& shared, const uint8_t* footer, const LeafPlan* plan, GroupList& out) {
    auto in = shared;
    const auto leaves = plan ? plan->leaves.size() : 0;
    const auto first = out.positions.size();
    const char* error = nullptr;
    int64_t rows = 0;
    bool has_columns = false, has_bytes = false, has_rows = false, fits = false, indexed = false, has_bloom = false;
    int16_t id = 0;
    for (auto type = in.Field(id); type != In::Stop; type = in.Field(id)) {
      if (id == 1 && type == In::List) {
        const auto chunks = in.Sequence();
        // Keep positions only for a column list that fits the schema. A
        // footer with many groups of the wrong width must not make this
        // allocate schema width times group count before it is rejected.
        fits = plan && chunks.count == leaves;
        // A repeated list replaces both the chunks and their schema checks.
        error = nullptr;
        indexed = false;
        has_bloom = false;
        out.positions.resize(first + (fits ? plan->slot_count : 0));
        Chunk unused;
        for (uint32_t i = 0; i < chunks.count; ++i) {
          const auto slot = fits ? plan->slots[i] : SIZE_MAX;
          if (slot != SIZE_MAX) out.positions[first + slot] = static_cast<uint32_t>(in.position() - footer);
          ChunkCheck check;
          ReadChunk<false>(in, unused, check, fits ? &plan->paths[i] : nullptr);
          if (!fits) continue;
          indexed |= slot != SIZE_MAX && plan->whole[i] && check.has_index_offset && check.has_index_length;
          has_bloom |= slot != SIZE_MAX && !check.encrypted && check.has_bloom;
          if (check.encrypted || error) continue;
          if (!check.has_meta_data) error = "missing Parquet column metadata";
          else if (check.type != plan->schema[plan->leaves[i]].type || !check.path_matches)
            error = "Parquet column disagrees with schema";
        }
        has_columns = true;
      } else if (id == 2 && type == In::I64) {
        in.SkipInteger();
        has_bytes = true;
      } else if (id == 3 && type == In::I64) {
        rows = in.Int64();
        has_rows = true;
      } else if (id == 4 && type == In::List) {
        in.SkipStructs();
      } else {
        in.SkipField(type);
      }
    }
    shared = in;
    if (!has_columns || !has_bytes || !has_rows) Missing();
    if (!plan) return;
    if (!fits) Invalid("Parquet column count disagrees with schema");
    if (error) Invalid(error);
    out.rows.push_back(rows);
    out.indexed.push_back(indexed);
    out.has_bloom |= has_bloom;
  }

  // Without Keep, `chunk` stays as it is. The fields are checked and passed
  // over the same way.
  template <bool Keep>
  [[gnu::always_inline]] static void ReadChunk(In& in, Chunk& chunk, ChunkCheck& check,
                                               const WirePath* path) {
    bool has_offset = false;
    int16_t id = 0;
    for (auto type = in.Field(id); type != In::Stop; type = in.Field(id)) {
      switch (type == Expected(kChunkTypes, id) ? id : 0) {
        case 1: { const bool external = !in.Bytes().empty(); if (Keep) chunk.external = external; break; }
        case 2: in.SkipInteger(); has_offset = true; break;
        case 3:
          ReadColumn<Keep>(in, chunk, check, path);
          check.has_meta_data = true;
          break;
        case 4: Integer<Keep>(in, chunk.offset_index_offset); check.has_index_offset = true; break;
        case 5: Integer<Keep>(in, chunk.offset_index_length); check.has_index_length = true; break;
        case 6: Integer<Keep>(in, chunk.column_index_offset); break;
        case 7: Integer<Keep>(in, chunk.column_index_length); break;
        case 8: case 9:
          in.SkipField(type);
          check.encrypted = true;
          if (Keep) chunk.encrypted = true;
          break;
        default: in.SkipField(type);
      }
    }
    if (!has_offset) Missing();
  }

  // For each type and encoding of pages, how many there are.
  static void ReadPageCounts(In& in, Chunk& chunk) {
    const auto elements = in.Sequence();
    for (uint32_t i = 0; i < elements.count; ++i) {
      int32_t page_type = -1, encoding = -1, count = 0;
      int16_t id = 0;
      for (auto type = in.Field(id); type != In::Stop; type = in.Field(id)) {
        if (type == In::I32 && id == 1) page_type = in.Int32();
        else if (type == In::I32 && id == 2) encoding = in.Int32();
        else if (type == In::I32 && id == 3) count = in.Int32();
        else in.SkipField(type);
      }
      if (count <= 0 || (page_type != format::PageType::DATA_PAGE && page_type != format::PageType::DATA_PAGE_V2)) continue;
      chunk.data_pages += count;
      if (encoding == format::Encoding::RLE_DICTIONARY || encoding == format::Encoding::PLAIN_DICTIONARY) chunk.coded_pages += count;
    }
  }

  template <bool Keep, class T>
  [[gnu::always_inline]] static void Integer(In& in, T& out) {
    if constexpr (!Keep) in.SkipInteger();
    else if constexpr (std::is_same_v<T, int32_t> || std::is_same_v<T, std::optional<int32_t>>) out = in.Int32();
    else out = in.Int64();
  }

  template <bool Keep>
  [[gnu::always_inline]] static void ReadColumn(In& in, Chunk& chunk, ChunkCheck& check,
                                                const WirePath* path) {
    unsigned required = 0;
    int32_t physical = check.type;
    // One bit for each encoding below 32, and the highest for any other.
    uint32_t encodings = 0;
    int16_t id = 0;
    for (auto type = in.Field(id); type != In::Stop; type = in.Field(id)) {
      switch (type == Expected(kColumnTypes, id) ? id : 0) {
        case 1: physical = in.Int32(); required |= 1; break;
        case 2: {
          const auto elements = in.Sequence();
          encodings = 0;
          for (uint32_t i = 0; i < elements.count; ++i) {
            if (!Keep) { in.SkipInteger(); continue; }
            const auto encoding = in.Int32();
            encodings |= uint32_t{1} << (encoding >= 0 && encoding < 31 ? encoding : 31);
          }
          required |= 2;
          break;
        }
        case 3: {
          const auto elements = in.Sequence();
          bool same = path && elements.count == path->size();
          for (uint32_t i = 0; i < elements.count; ++i) {
            const auto name = in.Bytes();
            if (same && name != (*path)[i]) same = false;
          }
          check.path_matches = same;
          required |= 4;
          break;
        }
        case 4: Integer<Keep>(in, chunk.codec); required |= 8; break;
        case 5: Integer<Keep>(in, chunk.num_values); required |= 16; break;
        case 6: Integer<Keep>(in, chunk.uncompressed_bytes); required |= 32; break;
        case 7: Integer<Keep>(in, chunk.compressed_bytes); required |= 64; break;
        case 8: in.SkipStructs(); break;
        case 13:
          if (Keep) ReadPageCounts(in, chunk);
          else in.SkipStructs();
          break;
        case 9: Integer<Keep>(in, chunk.data_page_offset); required |= 128; break;
        case 10: Integer<Keep>(in, chunk.index_page_offset); break;
        case 11: Integer<Keep>(in, chunk.dictionary_page_offset); break;
        case 12:
          if (!Keep) { in.SkipStruct(); break; }
          if (!chunk.statistics) chunk.statistics.emplace();
          ReadStatistics(in, *chunk.statistics);
          break;
        case 14: Integer<Keep>(in, chunk.bloom_filter_offset); check.has_bloom = true; break;
        case 15: Integer<Keep>(in, chunk.bloom_filter_length); break;
        case 16: ReadSizeStatistics<Keep>(in, chunk); break;
        default: in.SkipField(type);
      }
    }
    if (required != 255) Missing();
    check.type = physical;
    if (!Keep) return;
    chunk.type = physical;
    using E = format::Encoding;
    const auto only = [&](std::initializer_list<int> allowed) {
      uint32_t bits = 0;
      for (const int encoding : allowed) bits |= uint32_t{1} << encoding;
      return !(encodings & ~bits);
    };
    switch (physical) {
      case format::Type::BYTE_ARRAY:
        chunk.supported_encodings = only({E::PLAIN, E::RLE, E::BIT_PACKED, E::RLE_DICTIONARY, E::PLAIN_DICTIONARY,
                                          E::DELTA_LENGTH_BYTE_ARRAY, E::DELTA_BYTE_ARRAY});
        break;
      case format::Type::INT32: case format::Type::INT64:
        chunk.supported_encodings = only({E::PLAIN, E::RLE, E::BIT_PACKED, E::RLE_DICTIONARY, E::PLAIN_DICTIONARY,
                                          E::BYTE_STREAM_SPLIT, E::DELTA_BINARY_PACKED});
        break;
      case format::Type::FLOAT: case format::Type::DOUBLE:
        chunk.supported_encodings = only({E::PLAIN, E::RLE, E::BIT_PACKED, E::RLE_DICTIONARY, E::PLAIN_DICTIONARY,
                                          E::BYTE_STREAM_SPLIT});
        break;
      case format::Type::FIXED_LEN_BYTE_ARRAY:
        chunk.supported_encodings = only({E::PLAIN, E::RLE, E::BIT_PACKED, E::RLE_DICTIONARY, E::PLAIN_DICTIONARY,
                                          E::BYTE_STREAM_SPLIT, E::DELTA_BYTE_ARRAY});
        break;
      default:
        chunk.supported_encodings = only({E::PLAIN, E::RLE, E::BIT_PACKED, E::RLE_DICTIONARY, E::PLAIN_DICTIONARY});
    }
    const bool coded = encodings & (uint32_t{1} << E::RLE_DICTIONARY | uint32_t{1} << E::PLAIN_DICTIONARY);
    chunk.only_coded = coded && only({E::RLE, E::BIT_PACKED, E::RLE_DICTIONARY, E::PLAIN_DICTIONARY});
    chunk.plain_or_coded = coded && only({E::PLAIN, E::RLE, E::BIT_PACKED, E::RLE_DICTIONARY, E::PLAIN_DICTIONARY});
    // Literal and delta-length pages store every byte. Dictionary IDs and
    // delta prefixes can expand beyond the uncompressed page size.
    chunk.literal_strings = physical == format::Type::BYTE_ARRAY && encodings &&
        only({E::PLAIN, E::RLE, E::BIT_PACKED, E::DELTA_LENGTH_BYTE_ARRAY});
  }

  static void ReadStatistics(In& in, ChunkStatistics& stats) {
    int16_t id = 0;
    for (auto type = in.Field(id); type != In::Stop; type = in.Field(id)) {
      const bool flag = type == In::True || type == In::False;
      if (id == 1 && type == In::Binary) stats.max = in.Bytes();
      else if (id == 2 && type == In::Binary) stats.min = in.Bytes();
      else if (id == 3 && type == In::I64) stats.null_count = in.Int64();
      else if (id == 5 && type == In::Binary) stats.max_value = in.Bytes();
      else if (id == 6 && type == In::Binary) stats.min_value = in.Bytes();
      else if (id == 7 && flag) stats.max_exact = type == In::True;
      else if (id == 8 && flag) stats.min_exact = type == In::True;
      else if (id == 9 && type == In::I64) stats.nan_count = in.Int64();
      else in.SkipField(type);
    }
  }

  template <bool Keep>
  [[gnu::always_inline]] static void ReadSizeStatistics(In& in, Chunk& chunk) {
    int16_t id = 0;
    for (auto type = in.Field(id); type != In::Stop; type = in.Field(id)) {
      if (id == 1 && type == In::I64) {
        Integer<Keep>(in, chunk.string_bytes);
      } else if ((id == 2 || id == 3) && type == In::List) {
        const auto elements = in.Sequence();
        for (uint32_t i = 0; i < elements.count; ++i) in.SkipInteger();
      } else {
        in.SkipField(type);
      }
    }
  }

  // The wire type each field must have to be read; any other type is passed over.
  static constexpr uint8_t kChunkTypes[] = {0, In::Binary, In::I64, In::Struct, In::I64, In::I32, In::I64, In::I32,
                                            In::Struct, In::Binary};
  static constexpr uint8_t kColumnTypes[] = {0, In::I32, In::List, In::List, In::I32, In::I64, In::I64, In::I64,
                                             In::List, In::I64, In::I64, In::I64, In::Struct, In::List, In::I64, In::I32,
                                             In::Struct};
  template<size_t N>
  static uint8_t Expected(const uint8_t (&types)[N], int16_t id) {
    return id > 0 && static_cast<size_t>(id) < N ? types[id] : 0xff;
  }
};

// Reads a list of row groups in pieces, which several threads can take. Only who has read a
// row group knows where the next one begins. So every piece but the first begins at a guess:
// at bytes that look like the start of a row group. Finish accepts a piece only if the row
// groups before it end exactly where it begins. What the decoder finds depends on nothing
// but the position, so an accepted piece holds what a single pass would have read there.
// Finish reads the rest again. A wrong guess costs time and nothing else, and not much of it:
// no piece looks beyond the start of the next one, however far a wrong guess seems to go on.
class SplitList {
 public:
  // `in` starts at the header of the list, in the footer that begins at `footer`.
  SplitList(CompactReader in, const uint8_t* footer, const LeafPlan& plan, const Share& share)
      : footer_(footer), plan_(&plan), counts_(share.counts), count_(in.Sequence().count), end_(in.end()) {
    const auto* begin = in.position();
    const std::string_view bytes(reinterpret_cast<const char*>(begin), in.remaining());
    pieces_.push_back({begin, end_, {}, {}});
    const auto piece_bytes = std::max<size_t>(share.piece_bytes, 1);
    if (!share.run || !count_ || bytes.size() / 2 < piece_bytes) return;
    // What all row groups of a file begin with: the header of the column list, which holds
    // the number of columns, and the header of the first column's first field.
    int16_t id = 0;
    if (in.Field(id) != CompactReader::List || id != 1) return;
    in.Sequence();
    const auto start = bytes.substr(0, static_cast<size_t>(in.position() - begin) + 1);
    for (auto from = piece_bytes; bytes.size() - from > piece_bytes; from += piece_bytes) {
      const auto at = bytes.substr(from, piece_bytes).find(start);
      if (at == bytes.npos) continue;
      pieces_.back().stop = begin + from + at;
      pieces_.push_back({pieces_.back().stop, end_, {}, {}});
    }
  }
  size_t pieces() const { return pieces_.size(); }

  // Reads one piece, on any thread. `ends` counts the row groups that are whole. Finish
  // judges what cannot be read.
  void Read(size_t index) noexcept {
    auto& [begin, stop, groups, ends] = pieces_[index];
    CompactReader in(begin, stop);
    try {
      while (in.position() < stop && ends.size() < count_) {
        GroupDecoder::Read(in, footer_, *plan_, groups);
        ends.push_back(static_cast<uint32_t>(in.position() - footer_));
      }
    } catch (...) {
      in = {stop, stop};  // Nobody knows how far it got.
    }
    if (counts_) counts_->looked_at.fetch_add(static_cast<size_t>(in.position() - begin), std::memory_order_relaxed);
  }
  size_t bytes() const { return static_cast<size_t>(end_ - pieces_.front().begin); }

  // After every piece was read. Leaves `in` after the list, or fails as a single pass would.
  GroupList Finish(CompactReader& in) {
    GroupList out;
    auto left = count_;
    in = {pieces_.front().begin, end_};
    for (auto& [begin, stop, groups, ends] : pieces_) {
      if (begin == in.position() && left && !ends.empty()) {
        // A piece does not know where the list ends and can have read more.
        const auto take = std::min<size_t>(left, ends.size());
        in = {footer_ + ends[take - 1], end_};
        left -= take;
        out.rows.insert(out.rows.end(), groups.rows.begin(), groups.rows.begin() + take);
        out.indexed.insert(out.indexed.end(), groups.indexed.begin(), groups.indexed.begin() + take);
        out.positions.insert(out.positions.end(), groups.positions.begin(),
                             groups.positions.begin() + take * plan_->slot_count);
        out.has_bloom |= groups.has_bloom;
      }
      ReadAgain(in, stop, left, out);
    }
    ReadAgain(in, nullptr, left, out);
    pieces_ = {};
    return out;
  }

 private:
  struct Piece {
    const uint8_t *begin, *stop;
    GroupList groups;
    std::vector<uint32_t> ends;  // Where each row group ends, from the start of the footer.
  };
  // Up to `stop`, or to the end of the list.
  void ReadAgain(CompactReader& in, const uint8_t* stop, uint32_t& left, GroupList& out) {
    for (; left && (!stop || in.position() < stop); --left) {
      GroupDecoder::Read(in, footer_, *plan_, out);
      if (counts_) counts_->read_again.fetch_add(1, std::memory_order_relaxed);
    }
  }
  const uint8_t* footer_;
  const LeafPlan* plan_;
  Share::Counts* counts_;
  uint32_t count_;
  const uint8_t* end_;
  std::vector<Piece> pieces_;
};

void ReadPieces(std::span<SplitList> lists, const Share& share) {
  std::vector<std::pair<SplitList*, size_t>> tasks;
  size_t bytes = 0;
  for (auto& list : lists) {
    bytes += list.bytes();
    for (size_t i = 0; i < list.pieces(); ++i) tasks.emplace_back(&list, i);
  }
  std::atomic<size_t> next{0};
  const auto work = [&] {
    for (size_t i; (i = next.fetch_add(1, std::memory_order_relaxed)) < tasks.size();)
      tasks[i].first->Read(tasks[i].second);
  };
  // Waking a thread takes about as long as reading a small footer. More than a few save hardly any
  // time, even with a large footer. And the query often starts right after this. The kernel then
  // finds it harder to give each of its threads a core, the more of them were just awake.
  constexpr size_t most_helpers = 15;
  const auto helpers = std::min({tasks.size() - 1, bytes / std::max<size_t>(share.piece_bytes, 1), most_helpers});
  if (share.run && helpers) share.run(helpers, work);
  else work();
}

GroupList ReadList(CompactReader& in, const uint8_t* footer, const LeafPlan& plan, const Share& share) {
  SplitList list(in, footer, plan, share);
  ReadPieces({&list, 1}, share);
  return list.Finish(in);
}

format::FileMetaData ParseFileMetaData(const uint8_t* data, size_t size) {
  format::FileMetaData parsed;
  try {
    using Transport = thrift::transport::TMemoryBuffer;
    auto input = std::make_shared<Transport>(const_cast<uint8_t*>(data), static_cast<uint32_t>(size), Transport::OBSERVE);
    thrift::protocol::TCompactProtocolT<Transport> protocol(input);
    parsed.read(&protocol);
    if (input->available_read()) Invalid("trailing bytes in Parquet metadata");
  } catch (const thrift::TException& error) {
    Invalid(error.what());
  }
  return parsed;
}

void CheckVersion(const format::FileMetaData& parsed) {
  if (parsed.version != 1 && parsed.version != 2) Unsupported("unsupported Parquet metadata version");
}

// Within one projection, reuse a resolved schema only when the fields
// before the row count and after the row groups match byte for byte. This
// includes column orders and Arrow hints, which can change the logical type.
struct FooterSchema {
  std::unique_ptr<LeafPlan> plan;
  std::shared_ptr<const FooterColumns::Sources> sources;
  FileLayout layout{};
  // For each column, what is wrong with the field that a mapping by name has found, if anything is. That is an error
  // only for a file that has no value for the column. Empty if nothing is wrong.
  std::vector<std::exception_ptr> refused;
  std::vector<uint8_t> rest;
  size_t prefix = 0, suffix = 0;
  int64_t rows = 0;

  // The row groups of another file with this schema, if it has the same.
  std::optional<SplitList> Match(const Footer& footer, int64_t& file_rows, const Share& share) const {
    const auto *begin = footer.bytes.get(), *end = begin + footer.length;
    if (!prefix || footer.length < prefix + suffix || !std::equal(rest.begin(), rest.begin() + prefix, begin) ||
        !std::equal(rest.end() - suffix, rest.end(), end - suffix)) return {};
    CompactReader in(begin + prefix, end);
    try {
      file_rows = in.Int64();
      int16_t id = 3;
      if (in.Field(id) == CompactReader::List && id == 4) return SplitList(in, begin, *plan, share);
    } catch (const EngineError&) {}
    return {};
  }
};

// Whether each value of a file is one of the wider type of the table, without a decision about it. A date has no time
// of day, and an integer has no scale, so these are no timestamps and decimals. For numbers that take fewer bytes in
// the file than the eight in the table, `encoding` says so then. INT96 says neither the unit nor the zone of its timestamps,
// so there the table decides.
bool IsWider(const Type& want, const Type& type, ValueEncoding& encoding) {
  // The 16 bytes of a UUID are there for who asks for them.
  if (encoding.uuid && want == Type::Binary()) {
    encoding.uuid = false;
    return true;
  }
  if (encoding.stored == kInt96Bytes) return want.id() == TypeId::Timestamp;
  if (type.id() == TypeId::Decimal128) return want.id() == type.id() && want.scale() == type.scale() && want.precision() > type.precision();
  const bool integers = type.integer_bits() && want.integer_bits() > type.integer_bits() &&
                        type.is_unsigned_integer() == want.is_unsigned_integer();
  if (!integers && !(type == Type::Float32 && want == Type::Float64)) return false;
  if (!integers || want.integer_bits() == 64) encoding = {8, false, encoding.stored ? encoding.stored : uint8_t{4}};
  return true;
}

// For a type that CompareFiles() has found for this and other files: says in `encoding` how its numbers come from those of the file.
void ReadAs(const Type& want, const Type& type, ValueEncoding& encoding) {
  if (want == type || want.is_nested() || IsWider(want, type, encoding)) return;
  const auto same = [](const Type& a, const Type& b) { return a.integer_bits() == b.integer_bits() || std::max(a.integer_bits(), b.integer_bits()) <= 32; };
  // Texts and bytes with wider offsets and a time in another zone are the same in the file.
  if (TypeForBoth(want, type) == want || (type.integer_bits() && want.integer_bits() && same(type, want))) return;
  if (want.id() == TypeId::Decimal128 && (type.integer_bits() || type.id() == TypeId::Decimal128)) {
    const bool no_sign = type == Type::UInt32 || type == Type::UInt64;
    const auto zeros = want.scale() - (type.integer_bits() ? 0 : type.scale());
    // An integer with a sign has the same bytes as a decimal without digits behind the point.
    if (zeros || no_sign)
      encoding = {.bytes = uint8_t(want.precision() <= 18 ? sizeof(int64_t) : sizeof(Int128)), .big_endian = false, .stored = encoding.bytes, .no_sign = no_sign,
                  .decimals = true, .stored_big_endian = encoding.big_endian, .zeros = static_cast<uint8_t>(zeros)};
    return;
  }
  const auto time = [](const Type& t) { return t == Type::Date32 || t.id() == TypeId::Timestamp; };
  const bool known = type.integer_bits() ? want == Type::Float64 || (want == Type::Int64 && type.integer_bits() < 64) : (time(type) && want.id() == TypeId::Timestamp) || (type.is_time() && want.is_time()) || (type.is_duration() && want.is_duration());
  if (!known) throw EngineError(ErrorCode::Internal, "a Parquet column of type " + type.ToString() + " cannot be read as " + want.ToString());
  ValueEncoding numbers{.bytes = 8, .big_endian = false, .stored = encoding.bytes, .no_sign = type.is_unsigned_integer()};
  if (type.integer_bits()) {
    numbers.integers = want == Type::Float64;
  } else {
    numbers.days = type == Type::Date32;
    for (auto ticks = TicksPerSecond(want.unit()) / (numbers.days ? 1 : TicksPerSecond(type.unit())); ticks > 1; ticks /= 1000) ++numbers.thousandths;
  }
  if (numbers.factor() != 1 || type.integer_bits()) encoding = numbers;
}

// Fails unless a file holds a column as the table has it, or with a narrower type. A file can give the items of a
// list and the keys and values of a map any name, and it has no metadata for the fields inside a column.
class ColumnCheck {
 public:
  // `encodings` are those of the leaves. With `binary_as_string`, a text of the table can be unmarked bytes in the file.
  ColumnCheck(const ParquetColumn& column, const std::vector<int32_t>& ids, std::vector<ValueEncoding>& encodings, bool binary_as_string)
      : want_ids_(column.field_ids), ids_(ids), encodings_(encodings), binary_as_string_(binary_as_string) {}
  // The paths lead to the two fields. `next_` counts the fields depth first, as the lists of IDs do.
  void Compare(const Field& want, const Field& field, const std::string& path, const std::string& path_in_file) {
    CheckStack();
    const auto at = next_++;
    const auto fail = [&](const std::string& table, const std::string& file) {
      throw EngineError(ErrorCode::Invalid, std::string(at ? "the field" : "the column") + " '" + path + "' of the table " + table +
                                                ", and the field '" + path_in_file + "' " + file);
    };
    if (!want_ids_.empty() && ids_[at] != want_ids_[at])
      fail("has the field ID " + std::to_string(want_ids_[at]), ids_[at] < 0 ? "has none" : "has " + std::to_string(ids_[at]));
    // For a whole column, the scan takes what the files say. See ParquetScanOptions.
    if (at && want.nullable != field.nullable) fail(want.nullable ? "is nullable" : "is not nullable", want.nullable ? "is not" : "is");
    const auto wants = FieldsInside(want.type), has = FieldsInside(field.type);
    const auto name = [](const Field* child) { return std::string_view(child->name); };
    if (wants.empty() && has.empty()) {
      const bool text = binary_as_string_ && want.type.is_text() && encodings_[leaf_].unmarked;
      if (want.type != field.type && !text && !IsWider(want.type, field.type, encodings_[leaf_]))
        fail("is " + want.type.ToString(), "is " + field.type.ToString());
      ++leaf_;
      return;
    }
    if (want.type.id() != field.type.id() ||
        (want.type.id() == TypeId::kStruct && !std::ranges::equal(wants, has, {}, name, name)))
      fail("is " + want.type.ToString(), "is " + field.type.ToString());
    for (size_t i = 0; i < wants.size(); ++i)
      Compare(*wants[i], *has[i], path + "." + wants[i]->name, path_in_file + "." + has[i]->name);
  }

 private:
  const std::vector<int32_t>& want_ids_;
  const std::vector<int32_t>& ids_;
  std::vector<ValueEncoding>& encodings_;
  bool binary_as_string_;
  size_t next_ = 0, leaf_ = 0;
};

bool HasLength(const Type& type) {
  CheckStack();
  return type.is_duration() || std::ranges::any_of(FieldsInside(type), [](const Field* child) { return HasLength(child->type); });
}

// Lengths of time with the units that a file notes, wherever a table has some.
void TakeUnits(ArrowFieldHint& table, const ArrowFieldHint& file) {
  CheckStack();
  if (table.kind == TypeId::kDuration && file.kind == TypeId::kDuration) table.unit = file.unit;
  for (size_t i = 0; i < std::min(table.children.size(), file.children.size()); ++i) TakeUnits(table.children[i], file.children[i]);
}

GroupList DecodeFooter(const uint8_t* begin, const uint8_t* end,
    const std::optional<std::vector<std::string>>& columns, bool require_all, FooterSchema& schema,
    const Share& share, const TableColumns* table, const ParquetFieldIds* field_ids, const UnreadColumns* unread,
    bool binary_as_string, const std::vector<std::optional<std::string>>* names) {
  // Row groups are field 4 of FileMetaData and nearly all of a large footer.
  // The generated reader parses the footer with an empty row group list in
  // their place, and the row groups are decoded in place against the schema
  // that reader settles on.
  //
  // Writers emit fields in ascending order, so the schema is complete when the
  // walk reaches the row groups, and they are decoded on that one pass. Fields
  // may legally come in any order or repeat. Then the walk only records where
  // the row groups are, and they are decoded once the whole footer is parsed.
  std::unique_ptr<LeafPlan> plan;
  std::optional<GroupList> groups;
  const uint8_t* rows_begin = nullptr;
  const uint8_t* groups_begin = nullptr;
  const uint8_t* groups_end = nullptr;
  constexpr uint8_t empty_struct_list = 0x0c;
  auto walk = [&](bool eager) {
    CompactReader in(begin, end);
    bool ascending = true;
    unsigned seen = 0;  // Bit n is set once field n has been read.
    int16_t id = 0;
    for (;;) {
      const auto previous = id;
      const auto type = in.Field(id);
      if (type == CompactReader::Stop) break;
      const bool list = type == CompactReader::List;
      ascending &= id > previous;
      if (id == 3 && type == CompactReader::I64) rows_begin = in.position();
      if (id == 4 && list) {
        if (groups_begin) Invalid("Parquet metadata repeats its row groups");
        groups_begin = in.position();
        // Version, schema and row count: every field the generated reader requires.
        if (eager && ascending && (seen & 0b1110) == 0b1110) {
          std::vector<uint8_t> head(begin, groups_begin);
          head.push_back(empty_struct_list);
          head.push_back(CompactReader::Stop);
          auto parsed = ParseFileMetaData(head.data(), head.size());
          CheckVersion(parsed);
          plan = MakeLeafPlan(std::move(parsed.schema), columns, require_all, table, field_ids, unread, names);
          groups = ReadList(in, begin, *plan, share);
          groups_end = in.position();
          continue;
        }
      }
      // The schema, key-value metadata and column orders are lists of structs.
      if (id == 4 && list) GroupDecoder::Skip(in);
      else if (list && (id == 2 || id == 5 || id == 7)) in.SkipStructs();
      else in.Skip(type, true);
      if (id == 4 && list) groups_end = in.position();
      if (id >= 1 && id <= 3 && type == (id == 1 ? CompactReader::I32 : id == 2 ? CompactReader::List : CompactReader::I64))
        seen |= 1u << id;
    }
    if (in.remaining()) Invalid("trailing bytes in Parquet metadata");
    // A later field out of order may have replaced the schema the plan used.
    if (!ascending) {
      plan.reset();
      groups.reset();
    }
  };
  try {
    walk(true);
  } catch (const EngineError&) {
    // The schema read so far may not be the final one, so an error against it
    // proves nothing. Find the row groups again and judge them below against
    // the whole footer, which raises the same error if it was real.
    plan.reset();
    groups.reset();
    groups_begin = groups_end = nullptr;
    walk(false);
  }
  std::vector<uint8_t> rest;
  if (groups_begin) {
    rest.reserve((groups_begin - begin) + (end - groups_end) + 1);
    rest.assign(begin, groups_begin);
    rest.push_back(empty_struct_list);
    rest.insert(rest.end(), groups_end, end);
  } else {
    rest.assign(begin, end);  // The generated reader reports the missing row groups.
  }
  auto parsed = ParseFileMetaData(rest.data(), rest.size());
  CheckVersion(parsed);
  if (parsed.__isset.encryption_algorithm) Unsupported("encrypted Parquet is unsupported");
  const bool ascending = plan != nullptr;
  if (!plan) {
    plan = MakeLeafPlan(std::move(parsed.schema), columns, require_all, table, field_ids, unread, names);
    CompactReader in(groups_begin, groups_end);
    groups = ReadList(in, begin, *plan, share);
    if (in.remaining()) Invalid("invalid Parquet row group metadata");
  }
  auto& result = schema.layout;
  const auto& roots = plan->roots;
  const auto& leaves = plan->leaves;
  const auto& selected = plan->selected;
  std::vector<ArrowFieldHint> hints;
  const bool of_files = table && table->of_files(), of_table = table && !of_files;  // Of files, each says itself what it has.
  // A table says what its columns are, but not that the ticks in the file are of its unit.
  const bool lengths = of_table && std::ranges::any_of(table->columns(), [](const auto& column) { return HasLength(column.type); });
  if (!of_table || lengths) for (const auto& kv : parsed.key_value_metadata)
    if (kv.key == "ARROW:schema" && kv.__isset.value) hints = ReadArrowHints(kv.value);
  std::unordered_map<std::string_view, const ArrowFieldHint*> hints_by_name;
  for (const auto& hint : hints) hints_by_name.emplace(hint.name, &hint);
  UnreadColumns left_out;
  auto sources = std::make_shared<FooterColumns::Sources>();
  sources->reserve(selected.size());
  const auto add_missing = [&] {
    const auto& column = table->columns()[result.schema.fields.size()];
    sources->emplace_back(column.type);
    result.schema.fields.push_back({column.name, column.type});
    result.encodings.emplace_back();  // Each file can have another value.
    result.leaves.emplace_back();
  };
  for (auto index : selected) {
    if (index == absent) {
      add_missing();
      continue;
    }
    const auto hint = hints_by_name.find(roots[index].field.name);
    std::vector<ValueEncoding> encodings;
    std::vector<BloomType> bloom_types;
    FieldIds ids{plan->element_ids};
    const auto column = result.schema.fields.size();
    const auto* noted = hint == hints_by_name.end() ? nullptr : hint->second;
    ArrowFieldHint wanted_hint;
    if (of_table && noted) TakeUnits(wanted_hint = table->hint(column), *noted);
    Field field;
    try {
      field = ResolveField(roots[index], !of_table ? noted : noted ? &wanted_hint : &table->hint(column),
                           encodings, bloom_types, ids, binary_as_string && !of_table);
      if (of_files) {
        const auto& wanted = table->columns()[column];
        ReadAs(wanted.type, field.type, encodings.front());
        field.name = wanted.name;
        if (!field.type.is_nested()) field.type = wanted.type;
      } else if (table) {
        const auto& wanted = table->columns()[column];
        ColumnCheck(wanted, ids.found, encodings, binary_as_string).Compare({wanted.name, wanted.type}, field, wanted.name, field.name);
        field.type = wanted.type;
      }
    } catch (const EngineError& error) {
      if (!table && error.code() == ErrorCode::NotImplemented) {
        const auto& root = roots[index];
        const auto& name = root.field.name;
        auto why = "cannot read the Parquet column '" + name + "': " + error.what();
        if (columns) throw EngineError(error.code(), why);
        const bool map = IsMap(root.field), list = IsList(root.field) || root.field.repetition_type == format::FieldRepetitionType::REPEATED;
        const bool is_struct = !root.children.empty() && !list && !map;
        const bool nullable = root.field.repetition_type == format::FieldRepetitionType::OPTIONAL;
        left_out.push_back({.place = index, .name = name,
                            .type = list ? "list" : map ? "map" : is_struct ? "struct" : TypeInFile(root.field),
                            .why = std::move(why), .is_struct = is_struct, .nullable = nullable});
        continue;
      }
      if (!plan->ids_by_name) throw;
      schema.refused.resize(selected.size());
      schema.refused[column] = std::current_exception();
      add_missing();
      continue;
    }
    auto& source = sources->emplace_back(field.type);
    if (!field.type.is_nested()) source.encoding = encodings.front();
    result.schema.fields.push_back(field);
    result.encodings.push_back(encodings.front());
    auto& nested = result.leaves.emplace_back();
    if (field.type.is_nested()) {
      ParquetSchema layout(Schema{{field}}, ParquetSchema::Use::Read);
      for (size_t l = 0; l < layout.leaves.size(); ++l)
        nested.push_back({std::move(layout.leaves[l]), encodings[l]});
    }
    for (size_t l = 0; l < encodings.size(); ++l) {
      const auto leaf = roots[index].first_leaf + l;
      if (leaf >= leaves.size() || plan->slots[leaf] == SIZE_MAX)
        throw EngineError(ErrorCode::Internal, "Parquet field does not match its schema");
      // The bounds of INT96 are not used, because writers did not agree on their order.
      const bool type_order = parsed.column_orders.size() == leaves.size() && (encodings[l].decimals || encodings[l].stored != kInt96Bytes) &&
          parsed.column_orders[leaf].__isset.TYPE_ORDER &&
          !parsed.column_orders[leaf].__isset.IEEE_754_TOTAL_ORDER &&
          !parsed.column_orders[leaf].__isset.INT96_TIMESTAMP_ORDER;
      source.leaves.push_back({plan->slots[leaf], type_order, encodings[l].fixed_length(), bloom_types[l]});
    }
  }
  if (!left_out.empty()) {
    if (result.schema.fields.empty()) throw EngineError(ErrorCode::NotImplemented, left_out.front().why);
    result.unread = std::make_shared<const UnreadColumns>(std::move(left_out));
  }
  if (ascending) {
    schema.prefix = rows_begin - begin;
    schema.suffix = end - groups_end;
    schema.rest = std::move(rest);
  }
  schema.sources = std::move(sources);
  schema.rows = parsed.num_rows;
  schema.plan = std::move(plan);
  return std::move(*groups);
}

ColumnRange MakeRange(const Chunk& chunk) {
  auto offset = chunk.data_page_offset;
  if (chunk.dictionary_page_offset) offset = std::min(offset, *chunk.dictionary_page_offset);
  if (chunk.index_page_offset) offset = std::min(offset, *chunk.index_page_offset);
  ColumnRange range{offset, chunk.compressed_bytes, chunk.num_values,
      ReadCodec(static_cast<format::CompressionCodec::type>(chunk.codec)),
      chunk.external, chunk.encrypted, chunk.supported_encodings};
  range.wire_codec = chunk.codec;
  range.uncompressed_bytes = chunk.uncompressed_bytes;
  if (chunk.string_bytes) range.logical_string_bytes = *chunk.string_bytes;
  else if (chunk.literal_strings) range.logical_string_bytes = chunk.uncompressed_bytes;
  range.data_pages = chunk.data_pages;
  if (chunk.offset_index_offset && chunk.offset_index_length) range.offset_index = {*chunk.offset_index_offset, *chunk.offset_index_length};
  // Nobody has checked these numbers yet.
  if (const auto from = chunk.dictionary_page_offset.value_or(-1); from >= 0 && chunk.data_page_offset > from)
    range.dictionary_bytes = std::max<int64_t>(std::min(chunk.data_page_offset - from, chunk.compressed_bytes), 0);
  const bool begins = range.dictionary_bytes && chunk.dictionary_page_offset == offset;
  range.all_coded = begins && chunk.data_pages && chunk.coded_pages == chunk.data_pages;
  range.full_dictionary = range.all_coded || (begins && !chunk.data_pages && chunk.only_coded);
  range.plain_or_dictionary = begins && !chunk.data_pages && chunk.plain_or_coded && !chunk.only_coded;
  return range;
}

ColumnIndexes MakeIndexes(const Chunk& chunk, bool type_order) {
  ColumnIndexes indexes;
  if (!chunk.offset_index_offset || !chunk.offset_index_length) return indexes;
  indexes.data_offset = chunk.data_page_offset;
  indexes.offsets = {*chunk.offset_index_offset, *chunk.offset_index_length};
  if (type_order && chunk.column_index_offset && chunk.column_index_length)
    indexes.bounds = {*chunk.column_index_offset, *chunk.column_index_length};
  return indexes;
}

// `no_sign` says that the file has unsigned integers, also for a column of another type.
void ReadStatistics(const Chunk& chunk, int64_t rows, Type type, bool no_sign, bool type_order, ColumnRange& range) {
  if (chunk.encrypted || !chunk.statistics || chunk.num_values != rows) return;
  const auto& stats = *chunk.statistics;
  if (stats.null_count && *stats.null_count >= 0 && *stats.null_count <= rows)
    range.null_count = *stats.null_count;
  // Legacy signed order agrees with Boolean (0/1) and signed integer storage.
  const bool legacy = !no_sign &&
      (chunk.type == format::Type::BOOLEAN || chunk.type == format::Type::INT32 || chunk.type == format::Type::INT64);
  const bool floating = chunk.type == format::Type::FLOAT || chunk.type == format::Type::DOUBLE;
  if (type.is_floating() && stats.nan_count &&
      *stats.nan_count >= 0 && *stats.nan_count <= rows - std::max<int64_t>(range.null_count, 0))
    range.nan_count = *stats.nan_count;
  if (type_order && (stats.min_value || stats.max_value)) {
    range.lower = stats.min_value;
    range.upper = stats.max_value;
    range.exact_bounds = range.lower && range.upper &&
        stats.min_exact.value_or(false) && stats.max_exact.value_or(false);
    // Without a mark, a bound can lie outside the data. The old fields name the extremes of signed numbers.
    const auto extreme = [&](const auto& exact, const auto& old, const auto& bound) {
      return bound && (exact ? *exact : (legacy || floating) && old == bound);
    };
    range.extremes = extreme(stats.min_exact, stats.min, stats.min_value) && extreme(stats.max_exact, stats.max, stats.max_value);
  } else if (legacy) {
    range.lower = stats.min;
    range.upper = stats.max;
    range.extremes = range.lower && range.upper;
  }
  if (chunk.type == format::Type::BOOLEAN) {
    auto valid = [](const std::optional<std::string_view>& bound) {
      return !bound || (bound->size() == 1 && uint8_t(bound->front()) <= 1);
    };
    if (!valid(range.lower) || !valid(range.upper) ||
        (range.lower && range.upper && *range.lower > *range.upper)) {
      range.lower.reset();
      range.upper.reset();
    }
  }
}

// A column that no file has. Assemble() gives it a value.
void AddMadeUp(FooterSchema& schema, Field field) {
  auto sources = std::make_shared<FooterColumns::Sources>(*schema.sources);
  sources->emplace_back(field.type);
  schema.sources = std::move(sources);
  schema.layout.schema.fields.push_back(std::move(field));
  schema.layout.encodings.emplace_back();
  schema.layout.leaves.emplace_back();
}

FileMetadata Assemble(Footer footer, GroupList decoded, const FooterSchema& schema, int64_t file_rows,
                      const std::shared_ptr<MemoryLedger>& ledger, const TableColumns* table, const TableFile* file) {
  FileMetadata result{schema.layout, {}, footer.length};
  result.footer_start = footer.start;
  int64_t rows = 0;
  result.groups.reserve(decoded.rows.size());
  for (size_t g = 0; g < decoded.rows.size(); ++g) {
    const auto group_rows = decoded.rows[g];
    if (group_rows < 0 || group_rows > std::numeric_limits<int64_t>::max() - rows)
      Invalid("invalid Parquet row count");
    result.groups.push_back({group_rows, static_cast<uint64_t>(rows), nullptr, g, decoded.indexed[g]});
    rows += group_rows;
  }
  if (rows != file_rows) Invalid("Parquet row counts disagree");
  FooterColumns::MadeUpColumns made_up;
  if (table) {
    static const std::map<std::string, Value> none;
    const auto& values = file && file->values ? *file->values : none;
    for (size_t c = 0; c < schema.refused.size(); ++c)
      if (schema.refused[c] && !values.contains(table->columns()[c].name)) std::rethrow_exception(schema.refused[c]);
    // In a file without field IDs, the value of a partition comes before a field that has the right name.
    const auto has = [&](size_t c) {
      return !(*schema.sources)[c].leaves.empty() && !(schema.plan->ids_by_name && values.contains(table->columns()[c].name));
    };
    made_up = table->MadeUp(has, values, decoded.rows, file ? file->number : 0);
    for (size_t c = 0; c < made_up.size(); ++c) {
      if (!made_up[c]) continue;
      result.schema.fields[c].nullable = made_up[c]->null();
      result.encodings[c] = made_up[c]->encoding();
    }
  }
  if (file && file->behind) {
    made_up.resize(result.schema.fields.size());
    auto c = made_up.size() - file->behind->size();
    for (const auto& value : *file->behind) {
      made_up[c] = std::make_shared<const ConstantColumn>(value, ledger);
      result.schema.fields[c].nullable = value.is_null();
      result.encodings[c] = made_up[c]->encoding();
      ++c;
    }
  }
  result.columns = std::make_shared<const FooterColumns>(std::move(footer.bytes), footer.length, schema.sources,
      std::move(decoded.rows), std::move(decoded.positions), std::move(made_up), ledger, decoded.has_bloom);
  for (auto& group : result.groups) group.footer = result.columns.get();
  return result;
}
}  // namespace

// Room for `bytes`, in the block of the footers before it if that has some left.
uint8_t* FooterReader::Place(size_t bytes) {
  if (bytes > size_ - used_) {
    // The files of a data set mostly have footers of one size. Leave room for the next ones,
    // up to a few megabytes. The kernel provides only the pages that are used.
    constexpr size_t kMostAhead = 4 << 20;
    const auto footers = 1 + std::min(kMostAhead / bytes, std::max<size_t>(files_, 1) - 1);
    block_.reset(new uint8_t[footers * bytes]);  // not zeroed; GCC 11 has no make_shared_for_overwrite()
    size_ = footers * bytes;
    used_ = 0;
  }
  files_ -= files_ != 0;
  used_ += bytes;
  return block_.get() + used_ - bytes;
}

void RefuseFile(ErrorCode code, std::string_view why, std::string_view file) {
  std::string message(why);
  if (!file.empty()) message += " (Parquet file '" + std::string(file) + "')";
  throw EngineError(code, std::move(message));
}

// For a file that does not begin or end like Parquet. If its name says what it is instead, that explains more.
[[noreturn]] void RefuseOther(std::string_view why, std::string_view path) {
  const auto kind = OtherKindOfFile(path);
  if (kind.empty()) RefuseFile(ErrorCode::Invalid, why, path);
  throw EngineError(ErrorCode::Invalid, "'" + std::string(path) + "' is not a Parquet file, but " + std::string(kind) + " by its name. " +
                    (kind == "a Vortex file" ? "Read it with read_vortex() in SQL or scan_vortex()" : "Read it with a library such as PyArrow or Polars and register the table"));
}

Footer FooterReader::Read(const File& file) {
  const auto size = file.size();
  if (size < 12) RefuseOther("Parquet file is too short", file.path());
  std::array<std::byte, 4> header;
  std::array<std::byte, 8> trailer;
  std::vector<std::byte> end;
  if (file.IsSlow()) {
    // Has the whole footer of most files.
    end.resize(std::min<int64_t>(size, 64 << 10));
    file.Read(size - end.size(), end);
    // The start of a longer file would need a request of its own. Other readers do not look at it either.
    std::memcpy(header.data(), std::ssize(end) == size ? static_cast<const void*>(end.data()) : "PAR1", 4);
    std::memcpy(trailer.data(), end.data() + end.size() - 8, 8);
    end.resize(end.size() - 8);
  } else {
    file.Read(0, header);
    file.Read(size - 8, trailer);
  }
  if (!std::memcmp(trailer.data() + 4, "PARE", 4))
    RefuseFile(ErrorCode::NotImplemented, "encrypted Parquet is unsupported", file.path());
  if (std::memcmp(header.data(), "PAR1", 4) || std::memcmp(trailer.data() + 4, "PAR1", 4))
    RefuseOther("invalid Parquet magic", file.path());
  uint32_t length = 0;
  for (int i = 0; i < 4; ++i) length |= uint32_t(trailer[i]) << (8 * i);
  if (!length || length > size - 12)
    RefuseFile(ErrorCode::Invalid, "invalid Parquet footer length", file.path());
  if (length > SIZE_MAX - CompactReader::kPadding)
    RefuseFile(ErrorCode::ResourceLimit, "Parquet footer exceeds address space", file.path());
  auto* const begin = Place(size_t{length} + CompactReader::kPadding);
  const auto start = size - 8 - length;
  const auto known = std::min<size_t>(length, end.size());
  if (known) std::memcpy(begin + length - known, end.data() + end.size() - known, known);
  if (known < length) file.Read(start, std::as_writable_bytes(std::span(begin, length - known)));
  std::memset(begin + length, 0, CompactReader::kPadding);
  return {std::shared_ptr<const uint8_t[]>(block_, begin), length, start};
}

std::vector<FileMetadata> DecodeFooters(std::vector<Footer> footers, std::optional<std::vector<std::string>> columns,
                                        const std::shared_ptr<MemoryLedger>& ledger, const Share& share,
                                        const TableColumns* table, std::span<const TableFile> table_files, bool binary_as_string,
                                        bool each_whole, std::span<const Field> behind) {
  const bool require_all = !columns && !table;
  // Of the file that comes next.
  const auto file_of = [&](size_t f) { return f < table_files.size() ? &table_files[f] : nullptr; };
  const auto ids_of = [&](size_t f) { return f < table_files.size() ? table_files[f].field_ids : nullptr; };
  const auto names_of = [&](size_t f) { return f < table_files.size() ? table_files[f].names : nullptr; };
  const auto same_names = [&](size_t a, size_t b) {
    const auto *x = names_of(a), *y = names_of(b);
    return x == y || (x && y && *x == *y);
  };
  const auto named = [&](size_t f, const auto& decode) {
    try { return decode(); }
    catch (const EngineError& error) {
      const auto* file = file_of(f);
      // A budget that is too small is not the fault of this file.
      if (!file || error.code() == ErrorCode::ResourceLimit || error.code() == ErrorCode::Cancelled) throw;
      RefuseFile(error.code(), error.what(), file->name);
    }
  };
  std::vector<FileMetadata> files;
  files.reserve(footers.size());
  // The files of a data set have one schema, or a few if it is some years old or has several writers. These are the ones so far, the last one
  // used first. To resolve one takes many times as long as to recognize it.
  struct Known {
    FooterSchema schema;
    size_t file;  // that had it first
  };
  constexpr size_t kMostKnown = 16;  // Each holds a part of a footer.
  std::vector<std::unique_ptr<Known>> known;
  const auto match = [&](size_t f, int64_t& rows) -> std::pair<const FooterSchema*, std::optional<SplitList>> {
    for (auto place = known.begin(); place != known.end(); ++place) {
      const auto& [schema, first] = **place;
      if (ids_of(f) != ids_of(first) || !same_names(f, first)) continue;  // The same names can mean other columns.
      auto list = schema.Match(footers[f], rows, share);
      if (!list) continue;
      std::rotate(known.begin(), place, place + 1);
      return {&schema, std::move(list)};
    }
    return {};
  };
  auto most = footers.size();
  while (files.size() < footers.size()) {
    // Read the row groups of all that follow with a known schema together. If one turns out to have another, what was read of those
    // after it is lost. Then take only a few next time.
    std::vector<SplitList> lists;
    std::vector<std::pair<const FooterSchema*, int64_t>> of_lists;
    const auto together = files.size();
    for (size_t f = together; f < footers.size() && lists.size() < most; ++f) {
      int64_t rows = 0;
      auto [schema, list] = match(f, rows);
      if (!schema) break;
      lists.push_back(std::move(*list));
      of_lists.emplace_back(schema, rows);
    }
    if (!lists.empty()) {
      ReadPieces(lists, share);
      for (size_t i = 0; i < lists.size(); ++i) {
        auto& next = footers[files.size()];
        const auto& schema = *of_lists[i].first;
        const auto rows = of_lists[i].second;
        GroupList groups;
        CompactReader in(next.bytes.get(), next.bytes.get() + next.length);
        try {
          groups = lists[i].Finish(in);
        } catch (const EngineError&) { break; }
        // Fields between the row groups and the matching suffix may replace the schema.
        if (in.remaining() != schema.suffix) break;
        files.push_back(named(files.size(), [&] {
          return Assemble(std::move(next), std::move(groups), schema, rows, ledger, table, file_of(files.size()));
        }));
      }
      const auto read = files.size() - together;
      most = read < lists.size() ? 2 * read + 1 : std::max(most, 2 * read + 1);
      if (read == lists.size()) continue;
    }
    // The next one has a schema of its own.
    auto& footer = footers[files.size()];
    auto fresh = std::unique_ptr<Known>(new Known{{}, files.size()});
    files.push_back(named(files.size(), [&] {
      const auto* unread = files.empty() || each_whole ? nullptr : files.front().unread.get();
      auto decoded = DecodeFooter(footer.bytes.get(), footer.bytes.get() + footer.length, columns, require_all, fresh->schema, share, table,
                                  ids_of(files.size()), unread, binary_as_string, names_of(files.size()));
      for (const auto& field : behind) AddMadeUp(fresh->schema, field);
      return Assemble(std::move(footer), std::move(decoded), fresh->schema, fresh->schema.rows, ledger, table, file_of(files.size()));
    }));
    if (known.size() == kMostKnown) known.pop_back();
    known.insert(known.begin(), std::move(fresh));
    if (!columns && !table && !each_whole) {
      columns.emplace();
      const auto& fields = files.front().schema.fields;
      for (const auto& field : std::span(fields).first(fields.size() - behind.size())) columns->push_back(field.name);
    }
  }
  return files;
}

namespace {
size_t CountLeaves(const Type& type) {
  CheckStack();
  if (!type.is_nested()) return 1;
  size_t count = 0;
  for (const auto& field : type.fields()) count += CountLeaves(field.type);
  return count;
}

// `field` with nothing but the way to the field at `path`.
Field OnlyPath(const Field& field, std::span<const size_t> path) {
  CheckStack();
  if (path.empty()) return field;
  return {field.name, Type::Struct({OnlyPath(field.type.fields()[path.front()], path.subspan(1))}), field.nullable, field.metadata};
}
}  // namespace

Field ColumnOf(const FieldPath& wanted, const Schema& schema) {
  const auto& column = schema.fields[wanted.column];
  Field field = column;
  for (const auto child : wanted.path) {
    auto inner = field.type.fields()[child];
    field = {field.name + "." + inner.name, inner.type, field.nullable || inner.nullable};
  }
  return field.type.is_nested() ? OnlyPath(column, wanted.path) : field;
}

FileLayout WithFields(const FileLayout& file, std::span<const FieldPath> fields, const Schema& scan) {
  FileLayout result = file;
  FooterColumns::Sources sources;
  for (const auto& wanted : fields) {
    size_t first = 0;
    const auto* type = &file.schema.fields[wanted.column].type;
    for (const auto child : wanted.path) {
      const auto& inner = type->fields();
      for (size_t i = 0; i < child; ++i) first += CountLeaves(inner[i].type);
      type = &inner[child].type;
    }
    auto column = ColumnOf(wanted, file.schema);
    const auto& of_struct = file.leaves[wanted.column];
    const auto& places = file.columns->source(wanted.column).leaves;
    auto& leaves = result.leaves.emplace_back();
    auto& source = sources.emplace_back(column.type);
    if (column.type.is_nested()) {
      ParquetSchema layout(Schema{{column}}, ParquetSchema::Use::Read);
      for (size_t i = 0; i < layout.leaves.size(); ++i) {
        leaves.push_back({std::move(layout.leaves[i]), of_struct[first + i].encoding});
        source.leaves.push_back(places[first + i]);
      }
    } else {
      column.type = ColumnOf(wanted, scan).type;
      source.type = column.type;
      source.encoding = of_struct[first].encoding;
      leaves.push_back(of_struct[first]);
      source.leaves.push_back(places[first]);
    }
    result.encodings.push_back(leaves.front().encoding);
    result.schema.fields.push_back(std::move(column));
  }
  result.columns = std::make_shared<const FooterColumns>(file.columns, sources);
  return result;
}

namespace {
// Calls add(number) for the leaves of a type that are among these parts. `first` is the number of its first leaf.
template <class Add>
void ForLeaves(const Type& type, const Parts& parts, size_t first, const Add& add) {
  CheckStack();
  if (parts.all) {
    for (size_t leaf = 0; leaf < CountLeaves(type); ++leaf) add(first + leaf);
    return;
  }
  for (size_t place = 0, next = 0; place < type.fields().size(); ++place) {
    const auto& inner = type.fields()[place].type;
    if (next < parts.places.size() && parts.places[next] == place) ForLeaves(inner, parts.parts[next++], first, add);
    first += CountLeaves(inner);
  }
}
}  // namespace

FileLayout WithParts(const FileLayout& file, std::span<const Parts> parts) {
  FileLayout result = file;
  auto sources = std::make_shared<FooterColumns::Sources>();
  for (size_t c = 0; c < file.schema.fields.size(); ++c) {
    auto& source = sources->emplace_back(file.columns->source(c));
    if (parts[c].all) continue;
    auto& field = result.schema.fields[c];
    field.type = source.type = Narrowed(field.type, parts[c]);
    ParquetSchema layout(Schema{{field}}, ParquetSchema::Use::Read);
    result.leaves[c].clear();
    source.leaves.clear();
    ForLeaves(file.schema.fields[c].type, parts[c], 0, [&](size_t leaf) {
      result.leaves[c].push_back({std::move(layout.leaves[result.leaves[c].size()]), file.leaves[c][leaf].encoding});
      source.leaves.push_back(file.columns->source(c).leaves[leaf]);
    });
  }
  result.columns = std::make_shared<const FooterColumns>(file.columns, std::move(sources));
  return result;
}

FooterColumns::FooterColumns(const std::shared_ptr<const FooterColumns>& all, std::shared_ptr<const Sources> sources)
    : FooterColumns(all->footer_, all->footer_bytes_, std::move(sources), all->rows_, all->positions_, all->made_up_, all->ledger_,
                    all, all->has_bloom_, all->bloom_cache_) {}

FooterColumns::FooterColumns(const std::shared_ptr<const FooterColumns>& all, std::span<const Source> more)
    : FooterColumns(all->footer_, all->footer_bytes_, [&] {
        auto sources = std::make_shared<Sources>(*all->sources_);
        sources->insert(sources->end(), more.begin(), more.end());
        return sources;
      }(), all->rows_, all->positions_, [&] {
        auto made_up = all->made_up_;
        if (!made_up.empty()) made_up.resize(made_up.size() + more.size());
        return made_up;
      }(), all->ledger_, all, all->has_bloom_, all->bloom_cache_) {}

FooterColumns::FooterColumns(std::shared_ptr<const uint8_t[]> footer, size_t footer_bytes,
                             std::shared_ptr<const Sources> sources, std::vector<int64_t> rows,
                             std::vector<uint32_t> positions, MadeUpColumns made_up, std::shared_ptr<MemoryLedger> ledger,
                             std::shared_ptr<const FooterColumns> counted,
                             bool has_bloom, std::shared_ptr<BloomCache> bloom_cache)
    : counted_(std::move(counted)), footer_(std::move(footer)), footer_bytes_(footer_bytes), sources_(std::move(sources)),
      rows_(std::move(rows)), positions_(std::move(positions)), made_up_(std::move(made_up)),
      slots_(rows_.empty() ? 0 : positions_.size() / rows_.size()),
      ledger_(std::move(ledger)), columns_(std::make_unique<std::atomic<const Column*>[]>(sources_->size())),
      integers_(std::make_unique<std::atomic<const Integers*>[]>(sources_->size())),
      has_bloom_(has_bloom),
      bloom_cache_(bloom_cache ? std::move(bloom_cache) : (has_bloom ? std::make_shared<BloomCache>(ledger_) : nullptr)) {
  size_t bound_bytes = 0;
  for (size_t c = 0; c < sources_->size(); ++c) {
    const auto& source = (*sources_)[c];
    const auto [stored, converted] = SizesOfBound(source.type, source.encoding);
    if (!stored) continue;
    converted_bounds_.resize(sources_->size());
    auto& bounds = converted_bounds_[c];
    bounds.resize(2 * rows_.size() * converted);
    bound_bytes += bounds.capacity();
    for (size_t group = 0; group < rows_.size(); ++group) {
      const auto range = ReadStoredRange(source, group);
      auto* to = bounds.data() + 2 * group * converted;
      for (const auto& bound : {range.lower, range.upper}) {
        // One without a place here gets no size, see ReadRange().
        if (bound && bound->size() == stored) ConvertBound(source.type, source.encoding, *bound, to);
        to += converted;
      }
    }
  }
  if (ledger_) charge_.emplace(ledger_, (counted_ ? 0 : footer_bytes_) + rows_.capacity() * sizeof(int64_t) +
                                            positions_.capacity() * sizeof(uint32_t) +
                                            made_up_.capacity() * sizeof(made_up_[0]) +
                                            converted_bounds_.capacity() * sizeof(converted_bounds_[0]) + bound_bytes);
}

void FooterColumns::CountIn(std::shared_ptr<HeldBytes> held) const {
  auto bytes = charge_ ? charge_->bytes() : 0;
  for (size_t c = 0; c < sources_->size(); ++c) {
    if (const auto* kept = columns_[c].load(std::memory_order_acquire); kept && kept->charge) bytes += kept->charge->bytes();
    if (const auto* kept = integers_[c].load(std::memory_order_acquire); kept && kept->charge) bytes += kept->charge->bytes();
  }
  held->Add(bytes);
  if (bloom_cache_) bloom_cache_->CountIn(held);
  held_ = std::move(held);
}

bool FooterColumns::IsFooterOf(const File& file) const {
  // Behind it come its length and the magic number.
  std::array<uint8_t, 8> trailer{0, 0, 0, 0, 'P', 'A', 'R', '1'};
  for (int i = 0; i < 4; ++i) trailer[i] = static_cast<uint8_t>(footer_bytes_ >> (8 * i));
  const auto size = footer_bytes_ + trailer.size();
  if (static_cast<uint64_t>(file.size()) < size) return false;
  auto at = file.size() - static_cast<int64_t>(size);
  // In pieces, because a footer can be large and this memory has no budget.
  std::array<uint8_t, 16 << 10> piece;
  const auto follows = [&](std::span<const uint8_t> expected) {
    while (!expected.empty()) {
      const auto bytes = std::span(piece).first(std::min(piece.size(), expected.size()));
      file.Read(at, std::as_writable_bytes(bytes));
      if (std::memcmp(bytes.data(), expected.data(), bytes.size())) return false;
      at += static_cast<int64_t>(bytes.size());
      expected = expected.subspan(bytes.size());
    }
    return true;
  };
  return follows({footer_.get(), footer_bytes_}) && follows(trailer);
}

FooterColumns::~FooterColumns() {
  for (size_t c = 0; c < sources_->size(); ++c) {
    delete columns_[c].load(std::memory_order_relaxed);
    delete integers_[c].load(std::memory_order_relaxed);
  }
}

ColumnRange FooterColumns::ReadRange(size_t c, size_t group) const {
  if (const auto* made_up = MadeUp(c)) return made_up->Range(group, rows_[group]);
  const auto& source = (*sources_)[c];
  if (source.type.is_nested()) return {};
  auto range = ReadStoredRange(source, group);
  if (const auto [stored, converted] = SizesOfBound(source.type, source.encoding); stored) {
    const auto* from = converted_bounds_[c].data() + 2 * group * converted;
    // A bound of another size says nothing. It must not pass for one that was converted.
    for (auto* bound : {&range.lower, &range.upper}) {
      std::array<char, 64> again;
      if (*bound && (*bound)->size() == stored && ConvertBound(source.type, source.encoding, **bound, again.data())) *bound = std::string_view(from, converted);
      else bound->reset(), range.exact_bounds = range.extremes = false;
      from += converted;
    }
  }
  return range;
}

ColumnRange FooterColumns::ReadStoredRange(const Source& source, size_t group) const {
  const auto& leaf = source.leaves.front();
  const auto chunk = GroupDecoder::ReadChunk({Position(group, leaf), footer_.get() + footer_bytes_});
  auto range = MakeRange(chunk);
  ReadStatistics(chunk, rows_[group], source.type, source.type.is_unsigned_integer() || source.encoding.no_sign, leaf.type_order, range);
  if (source.encoding.integers) range.nan_count = 0;
  if (const int64_t each = source.encoding.fixed_length()) {
    const auto values = std::max<int64_t>(chunk.num_values - std::max<int64_t>(range.null_count, 0), 0);
    range.logical_string_bytes = values > INT64_MAX / each ? -1 : values * each;
  }
  return range;
}

ColumnIndexes FooterColumns::Indexes(size_t c, size_t group) const {
  const auto& source = (*sources_)[c];
  if (source.type.is_nested() || MadeUp(c)) return {};
  const auto& leaf = source.leaves.front();
  return MakeIndexes(GroupDecoder::ReadChunk({Position(group, leaf), footer_.get() + footer_bytes_}), leaf.type_order);
}

BloomDescriptor FooterColumns::Bloom(size_t c, size_t group) const {
  if (!has_bloom_ || MadeUp(c)) return {};
  const auto& source = (*sources_)[c];
  if (source.type.is_nested() || source.leaves.size() != 1 || source.leaves.front().bloom_type == BloomType::None) return {};
  const auto& leaf = source.leaves.front();
  const auto chunk = GroupDecoder::ReadChunk({Position(group, leaf), footer_.get() + footer_bytes_});
  if (chunk.encrypted || chunk.external || !chunk.bloom_filter_offset) return {};
  return {*chunk.bloom_filter_offset, chunk.bloom_filter_length.value_or(0), chunk.bloom_filter_length.has_value()};
}

std::vector<ColumnRange> FooterColumns::Nested(size_t c, size_t group) const {
  std::vector<ColumnRange> leaves;
  for (const auto& leaf : (*sources_)[c].leaves)
    leaves.push_back(MakeRange(GroupDecoder::ReadChunk({Position(group, leaf), footer_.get() + footer_bytes_})));
  return leaves;
}

FooterColumns::Extent FooterColumns::ExtentOf(size_t c, size_t group) const {
  // An entry of the offset index has two positions, a size and their field headers.
  constexpr double kIndexEntryBytes = 14, kUsualPageBytes = 1 << 20;
  const auto& type = (*sources_)[c].type;
  Extent extent;
  for (const auto& leaf : (*sources_)[c].leaves) {
    const auto chunk = GroupDecoder::ReadChunk({Position(group, leaf), footer_.get() + footer_bytes_});
    const auto plain = static_cast<double>(std::max<int64_t>(chunk.uncompressed_bytes, 0));
    const double pages = chunk.data_pages ? static_cast<double>(chunk.data_pages) :
        chunk.offset_index_length ? *chunk.offset_index_length / kIndexEntryBytes : plain / kUsualPageBytes;
    extent.compressed += static_cast<double>(std::max<int64_t>(chunk.compressed_bytes, 0));
    extent.plain += plain;
    // The encoded size says little about the decoded one: a dictionary has each value once.
    const auto values = static_cast<double>(std::max<int64_t>(chunk.num_values, 0));
    const bool text = type.is_nested() ? chunk.type == format::Type::BYTE_ARRAY || leaf.fixed_length : type.has_byte_offsets();
    double decoded = values * (text ? 9 : 1);  // A bit for NULL, and an offset.
    double most = 0, text_bytes = plain;
    if (!text) {
      decoded += values * (type.is_nested() ? sizeof(Int128) : (ValueBitWidth(type) + 7) / 8);
    } else if (leaf.fixed_length) {
      text_bytes = values * leaf.fixed_length;
    } else if (chunk.string_bytes) {
      text_bytes = static_cast<double>(std::max<int64_t>(*chunk.string_bytes, 0));
    } else if (!chunk.literal_strings) {
      // A guess, and what is certain: a text is at most as long as all that is encoded.
      decoded += std::max(0.0, values * 32 - plain);
      most = values * plain;
      extent.text_certain = false;
    }
    if (text) decoded += text_bytes, extent.text += text_bytes;
    extent.decoded += decoded;
    extent.most_decoded += std::max(decoded, most);
    extent.pages = std::max(extent.pages, std::min(pages, static_cast<double>(rows_[group])));
  }
  return extent;
}

// See FooterColumns::Together. The row groups without any value have nothing to say here.
static FooterColumns::Together Combine(const FooterColumns::Source& source, std::span<const ColumnRange> ranges, std::span<const int64_t> rows) {
  const auto less = [&](std::string_view a, std::string_view b) {
    if (source.type.has_byte_offsets()) return a < b;
    const auto x = DecodeBound(a, source.encoding.big_endian), y = DecodeBound(b, source.encoding.big_endian);
    if (source.type == Type::Float64) return std::bit_cast<double>(static_cast<int64_t>(x)) < std::bit_cast<double>(static_cast<int64_t>(y));
    if (source.type == Type::Float32) return std::bit_cast<float>(static_cast<int32_t>(x)) < std::bit_cast<float>(static_cast<int32_t>(y));
    return x < y;
  };
  const auto is_nan = [&](std::string_view bound) {
    const auto x = DecodeBound(bound, source.encoding.big_endian);
    if (source.type == Type::Float64) return std::isnan(std::bit_cast<double>(static_cast<int64_t>(x)));
    return source.type == Type::Float32 && std::isnan(std::bit_cast<float>(static_cast<int32_t>(x)));
  };
  // A NaN, or a bound of any other size, says nothing about a row group, and it is not worth a case of its own here.
  const auto fits = [&](const std::optional<std::string_view>& bound) {
    if (!bound || source.type.has_byte_offsets()) return true;
    return source.encoding.bytes && bound->size() == source.encoding.bytes && !is_nan(*bound);
  };
  FooterColumns::Together out;
  ColumnRange shared{};
  bool comparable = !source.type.is_nested() && !source.type.is_unsigned_integer() && source.type != Type::Boolean;
  bool any_without = false, any_unknown = false, any_without_nan = false;
  for (size_t g = 0; g < ranges.size(); ++g) {
    if (rows[g] <= 0) continue;
    const auto& range = ranges[g];
    out.nulls = range.null_count < 0 || out.nulls < 0 ? -1 : out.nulls + range.null_count;
    any_without |= range.null_count == 0;
    any_unknown |= range.null_count < 0;
    any_without_nan |= range.nan_count == 0;
    const bool only_nan = range.null_count >= 0 && range.nan_count == rows[g] - range.null_count;  // Or only NULLs.
    comparable = comparable && range.null_count != rows[g] && !only_nan && fits(range.lower) && fits(range.upper);
    if (!comparable) continue;
    if (range.lower && (!shared.lower || less(*shared.lower, *range.lower))) shared.lower = range.lower;
    if (range.upper && (!shared.upper || less(*range.upper, *shared.upper))) shared.upper = range.upper;
  }
  shared.null_count = any_without ? 0 : any_unknown ? -1 : 1;  // Of two rows.
  shared.nan_count = any_without_nan ? 0 : -1;
  if (comparable && !(shared.lower && shared.upper && less(*shared.upper, *shared.lower))) out.shared = shared;
  return out;
}

void FooterColumns::Keep(size_t c) const {
  if (columns_[c].load(std::memory_order_acquire) || MadeUp(c)) return;
  auto column = std::make_unique<Column>();
  column->ranges.reserve(rows_.size());
  size_t bytes = 0;
  for (size_t g = 0; g < rows_.size(); ++g) {
    const auto& range = column->ranges.emplace_back(ReadRange(c, g));
    bytes += (range.lower ? range.lower->size() : 0) + (range.upper ? range.upper->size() : 0);
  }
  column->bounds.reserve(bytes);
  for (auto& range : column->ranges)
    for (auto* bound : {&range.lower, &range.upper}) {
      if (!*bound) continue;
      const auto* at = column->bounds.data() + column->bounds.size();
      column->bounds.insert(column->bounds.end(), (*bound)->begin(), (*bound)->end());
      *bound = std::string_view(at, (*bound)->size());
    }
  column->together = Combine((*sources_)[c], column->ranges, rows_);
  if (ledger_)
    column->charge.emplace(ledger_, sizeof(Column) + column->ranges.capacity() * sizeof(ColumnRange) + bytes);
  // Another thread may have kept the column in the meantime. Then drop this copy.
  const Column* none = nullptr;
  if (!columns_[c].compare_exchange_strong(none, column.get(), std::memory_order_release, std::memory_order_relaxed)) return;
  const auto* kept = column.release();
  if (held_ && kept->charge) held_->Add(kept->charge->bytes());
}

const FooterColumns::Integers* FooterColumns::IntegersOf(size_t c, const Type& type, bool only_kept) const {
  if (const auto* kept = integers_[c].load(std::memory_order_acquire)) return kept->type == type ? kept : nullptr;
  const auto& source = (*sources_)[c];
  if (only_kept || MadeUp(c) || !HasIntegerBounds(source.type, source.encoding)) return nullptr;
  auto made = std::make_unique<Integers>();
  made->type = type;
  made->low.resize(rows_.size());
  made->high.resize(rows_.size());
  made->states.resize(rows_.size());
  for (size_t g = 0; g < rows_.size(); ++g) {
    const auto range = Range(c, g);
    if (rows_[g] <= 0 || range.null_count == rows_[g]) {
      made->states[g] = Integers::NoValue;
    } else if (const auto bounds = IntegerBounds(range, source.encoding, type)) {
      std::tie(made->low[g], made->high[g]) = *bounds;
      made->states[g] = Integers::Known;
      if (made->together == Integers::Unknown) continue;
      made->least = made->together == Integers::Known ? std::min(made->least, bounds->first) : bounds->first;
      made->greatest = made->together == Integers::Known ? std::max(made->greatest, bounds->second) : bounds->second;
      made->together = Integers::Known;
    } else {
      made->together = Integers::Unknown;
    }
  }
  if (ledger_) made->charge.emplace(ledger_, sizeof(Integers) + rows_.size() * (2 * sizeof(int64_t) + sizeof(Integers::State)));
  // Another thread may have been faster. Then take its bounds, which can be of another type.
  const Integers* none = nullptr;
  if (!integers_[c].compare_exchange_strong(none, made.get(), std::memory_order_acq_rel, std::memory_order_acquire))
    return none->type == type ? none : nullptr;
  const auto* kept = made.release();
  if (held_ && kept->charge) held_->Add(kept->charge->bytes());
  return kept;
}

FileMetadata ReadMetadata(const File& file, const std::optional<std::vector<std::string>>& columns,
                          const std::shared_ptr<MemoryLedger>& ledger, const Share& share, bool binary_as_string) {
  std::vector<Footer> footers;
  footers.push_back(FooterReader(1).Read(file));
  const TableFile named{file.path()};
  return std::move(DecodeFooters(std::move(footers), columns, ledger, share, nullptr, {&named, 1}, binary_as_string).front());
}
}  // namespace quixote::detail::parquet_scan
