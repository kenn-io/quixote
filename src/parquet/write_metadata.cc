// SPDX-License-Identifier: MIT
#include "integer.h"
#include "dremel.h"
#include "write_metadata.h"
#include "arrow_schema.h"
#include "decimal.h"
#include "stack_guard.h"
#include "quixote/error.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TVirtualTransport.h"
#include <limits>
#include <bit>
#include <unordered_set>

namespace quixote::detail::parquet_write {
namespace {
namespace format = parquet_format;
namespace thrift = quixote_thrift::thrift;
using namespace thrift::protocol;
class Output : public thrift::transport::TVirtualTransport<Output> {
 public:
  explicit Output(ByteBuffer& bytes) : bytes_(bytes) {}
  void write(const uint8_t* data, uint32_t size) {
    const auto* first = reinterpret_cast<const std::byte*>(data);
    bytes_.Append({first, size});
  }
 private:
  ByteBuffer& bytes_;
};
class Compact : public TCompactProtocolT<Output> {
 public:
  using TCompactProtocolT<Output>::TCompactProtocolT;
  void Bound(int16_t field, std::string_view value) {
    writeFieldBegin("", T_STRING, field);
    Binary(value);
  }
  void Binary(std::string_view value) {
    writeVarint32(static_cast<uint32_t>(value.size()));
    trans_->write(reinterpret_cast<const uint8_t*>(value.data()), value.size());
  }
};
void I32(Compact& p, int16_t id, int32_t value) { p.writeFieldBegin("", T_I32, id); p.writeI32(value); }
void I64(Compact& p, int16_t id, int64_t value) { p.writeFieldBegin("", T_I64, id); p.writeI64(value); }
void String(Compact& p, int16_t id, const std::string& value) { p.writeFieldBegin("", T_STRING, id); p.writeString(value); }
void End(Compact& p) { p.writeFieldStop(); p.writeStructEnd(); }
format::CompressionCodec::type WireCodec(ParquetCompression codec) {
  switch (codec) {
    case ParquetCompression::Uncompressed: return format::CompressionCodec::UNCOMPRESSED;
    case ParquetCompression::Snappy: return format::CompressionCodec::SNAPPY;
    case ParquetCompression::Lz4Raw: return format::CompressionCodec::LZ4_RAW;
    case ParquetCompression::Gzip: return format::CompressionCodec::GZIP;
    case ParquetCompression::Zstd: return format::CompressionCodec::ZSTD;
  }
  throw EngineError(ErrorCode::Invalid, "invalid Parquet compression codec");
}
format::Encoding::type WireEncoding(ValueEncoding encoding) {
  switch (encoding) {
    case Delta:
      return format::Encoding::DELTA_BINARY_PACKED;
    case Dictionary:
      return format::Encoding::RLE_DICTIONARY;
    case DeltaLength:
      return format::Encoding::DELTA_LENGTH_BYTE_ARRAY;
    case ByteStreamSplit:
      return format::Encoding::BYTE_STREAM_SPLIT;
    case DeltaBytes:
      return format::Encoding::DELTA_BYTE_ARRAY;
    case RunLength:
      return format::Encoding::RLE;
    default:
      return format::Encoding::PLAIN;
  }
}
// Parquet has no unit for seconds, so they are written as milliseconds.
format::TimeUnit WireUnit(TimeUnit unit) {
  format::TimeUnit out;
  if (unit == TimeUnit::Micro) out.__set_MICROS(format::MicroSeconds{});
  else if (unit == TimeUnit::Nano) out.__set_NANOS(format::NanoSeconds{});
  else out.__set_MILLIS(format::MilliSeconds{});
  return out;
}
format::Type::type PhysicalType(Type type) {
  if (type == Type::Boolean) return format::Type::BOOLEAN;
  if (type.has_byte_offsets()) return format::Type::BYTE_ARRAY;
  if (type == Type::Float32) return format::Type::FLOAT;
  if (type == Type::Float64) return format::Type::DOUBLE;
  if ((type.integer_bits() && type.integer_bits() <= 32) || type.is_date() || type.id() == TypeId::kTime32)
    return format::Type::INT32;
  if (type.id() == TypeId::Decimal128) {
    if (type.precision() <= 9) return format::Type::INT32;
    if (type.precision() > 18) return format::Type::FIXED_LEN_BYTE_ARRAY;
  }
  return format::Type::INT64;
}
}

void AppendDictionaryHeader(ByteBuffer& bytes, int32_t entries, int32_t raw, int32_t encoded) {
  format::DictionaryPageHeader dictionary;
  dictionary.__set_num_values(entries);
  dictionary.__set_encoding(format::Encoding::PLAIN);
  format::PageHeader header;
  header.__set_type(format::PageType::DICTIONARY_PAGE);
  header.__set_dictionary_page_header(dictionary);
  header.__set_compressed_page_size(encoded);
  header.__set_uncompressed_page_size(raw);
  Compact protocol(std::make_shared<Output>(bytes));
  header.write(&protocol);
}

void PageTooLarge() {
  throw EngineError(ErrorCode::ResourceLimit, "a Parquet page would have more than 2 GiB; use a smaller page_rows");
}
void AppendPageHeader(ByteBuffer& bytes, int32_t rows, int32_t nulls, int32_t levels,
                      int32_t raw_values, int32_t encoded_values, bool compressed, ValueEncoding encoding,
                      int32_t repetitions, int32_t row_count) {
  format::DataPageHeaderV2 data;
  data.__set_num_values(rows); data.__set_num_nulls(nulls); data.__set_num_rows(row_count < 0 ? rows : row_count);
  data.__set_encoding(WireEncoding(encoding));
  data.__set_definition_levels_byte_length(levels - repetitions); data.__set_repetition_levels_byte_length(repetitions);
  data.__set_is_compressed(compressed);
  format::PageHeader header;
  header.__set_type(format::PageType::DATA_PAGE_V2);
  if (raw_values > INT32_MAX - levels || encoded_values > INT32_MAX - levels)
    PageTooLarge();
  header.__set_uncompressed_page_size(levels + raw_values);
  header.__set_compressed_page_size(levels + encoded_values);
  header.__set_data_page_header_v2(data);
  Compact protocol(std::make_shared<Output>(bytes));
  header.write(&protocol);
}

// Bounds are already in their physical wire representation.
int CompareBounds(Type type, std::string_view a, std::string_view b) {
  if (type.has_byte_offsets()) return a.compare(b);
  const bool big = type.id() == TypeId::Decimal128 && type.precision() > 18;
  auto word = [&](std::string_view bytes) {
    __uint128_t bits = 0;
    for (size_t i = 0; i < bytes.size(); ++i)
      bits = bits << 8 | uint8_t(bytes[big ? i : bytes.size() - 1 - i]);
    return bits;
  };
  auto x = word(a), y = word(b);
  auto cmp = [](auto lhs, auto rhs) { return (lhs > rhs) - (lhs < rhs); };
  if (type == Type::Float32) return cmp(std::bit_cast<float>(uint32_t(x)), std::bit_cast<float>(uint32_t(y)));
  if (type == Type::Float64) return cmp(std::bit_cast<double>(uint64_t(x)), std::bit_cast<double>(uint64_t(y)));
  if (!type.is_unsigned_integer() && type != Type::Boolean) {
    const auto sign = __uint128_t{1} << (a.size() * 8 - 1);
    x ^= sign;
    y ^= sign;
  }
  return cmp(x, y);
}

namespace {
// Raises a cut prefix above every value that starts with it: the last byte
// that can grow does, and the bytes after it go. Text stays valid UTF-8,
// because a continuation byte below 0xBF or an ASCII byte below 0x7F can always
// grow by one. False if no byte can grow.
bool RaisePrefix(std::pmr::string& out, size_t start, bool text) {
  while (out.size() > start) {
    const auto last = uint8_t(out.back());
    if (last != 0xff && !(text && (last == 0x7f || last == 0xbf))) {
      out.back() = char(last + 1);
      return true;
    }
    // Drop the whole character, down to its lead byte.
    bool continues = false;
    do {
      continues = text && (uint8_t(out.back()) & 0xc0) == 0x80;
      out.pop_back();
    } while (continues && out.size() > start);
  }
  return false;
}
}

ChunkBounds AppendByteBounds(std::pmr::string& out, Type type, std::string_view low, std::string_view high) {
  constexpr size_t longest = 256;
  auto prefix = [&](std::string_view value) {
    if (value.size() <= longest) return value;
    auto size = longest;
    // Readers decode text bounds, so a cut must not split a character.
    if (type.is_text()) while (size && (uint8_t(value[size]) & 0xc0) == 0x80) --size;
    return value.substr(0, size);
  };
  ChunkBounds result;
  result.start = out.size();
  // A prefix never sorts after the value that it was cut from.
  out.append(prefix(low));
  result.lower_size = out.size() - result.start;
  result.has_lower = true;
  result.lower_exact = result.lower_size == low.size();
  const auto upper = out.size();
  out.append(prefix(high));
  result.upper_exact = out.size() - upper == high.size();
  result.has_upper = result.upper_exact || RaisePrefix(out, upper, type.is_text());
  result.upper_size = out.size() - upper;
  return result;
}

void AppendIndexes(ByteBuffer& bytes, Type type, std::span<const PageSummary> pages, std::string_view values, bool bounds,
                   ColumnSummary& c) {
  Compact p(std::make_shared<Output>(bytes));
  const auto begin = bytes.size();
  // Most locations use two or three varint bytes per field. Reserve their
  // usual wire size once to avoid holding two index buffers under small grants.
  bytes.Reserve(begin + (bounds ? values.size() : 0) + 24 * pages.size() + 32);
  if (bounds) {
    p.writeStructBegin("ColumnIndex");
    const auto count = pages.size();
    p.writeFieldBegin("", T_LIST, 1); p.writeListBegin(T_BOOL, count);
    for (const auto& page : pages) p.writeBool(page.all_null);
    p.writeListEnd();
    for (int id : {2, 3}) {
      p.writeFieldBegin("", T_LIST, id); p.writeListBegin(T_STRING, count);
      for (const auto& page : pages) p.Binary(id == 2 ? page.Lower(values) : page.Upper(values));
      p.writeListEnd();
    }
    bool ascending = true, descending = true;
    const PageSummary* prev = nullptr;
    for (const auto& page : pages) {
      if (page.all_null) continue;
      if (prev) {
        int lo = CompareBounds(type, prev->Lower(values), page.Lower(values));
        int hi = CompareBounds(type, prev->Upper(values), page.Upper(values));
        ascending &= lo <= 0 && hi <= 0;
        descending &= lo >= 0 && hi >= 0;
      }
      prev = &page;
    }
    I32(p, 4, ascending ? format::BoundaryOrder::ASCENDING :
              descending ? format::BoundaryOrder::DESCENDING : format::BoundaryOrder::UNORDERED);
    p.writeFieldBegin("", T_LIST, 5); p.writeListBegin(T_I64, count);
    for (const auto& page : pages) p.writeI64(page.nulls);
    p.writeListEnd(); End(p);
    if (bytes.size() - begin > INT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "Parquet column index too large");
    c.bounds_size = bytes.size() - begin;
  }
  {
    const auto start = bytes.size();
    p.writeStructBegin("OffsetIndex");
    p.writeFieldBegin("", T_LIST, 1); p.writeListBegin(T_STRUCT, pages.size());
    int64_t pos = c.offset + c.dictionary_bytes;
    for (const auto& page : pages) {
      p.writeStructBegin("PageLocation");
      I64(p, 1, pos); I32(p, 2, page.size); I64(p, 3, page.first_row);
      End(p);
      pos += page.size;
    }
    p.writeListEnd(); End(p);
    if (bytes.size() - start > INT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "Parquet offset index too large");
    c.locations_size = bytes.size() - start;
  }
}

namespace {
// Hands out the IDs of the options in the order of the nodes. The repeated groups inside a list or a map are only
// there in the file and have none.
class FieldIds {
 public:
  explicit FieldIds(std::span<const std::vector<int32_t>> ids) : ids_(ids) {}
  std::optional<int32_t> Next(const ParquetNode& node) {
    if (node.repeated || column_ == ids_.size()) return {};
    const auto id = ids_[column_][next_++];
    if (next_ == ids_[column_].size()) { ++column_; next_ = 0; }
    return id;
  }
 private:
  std::span<const std::vector<int32_t>> ids_;
  size_t column_ = 0, next_ = 0;
};

// Adds how many IDs a field has with those inside it. Types share their parts, so a short one can describe more fields
// than anybody can count. No file has as many as this allows.
void CountIds(const Field& field, size_t& count, size_t& total) {
  CheckStack();
  if (++total > ParquetSchemaLimits{}.nodes) throw EngineError(ErrorCode::ResourceLimit, "Parquet schema is too large");
  ++count;
  const auto& type = field.type;
  const auto parts = type.id() == TypeId::kMap ? type.fields().front().type.fields() : type.fields();
  for (const auto& part : parts) CountIds(part, count, total);
}

// A bound as the file stores it, in the type of the column.
Value BoundValue(const Type& type, std::string_view bytes) {
  if (type == Type::Utf8) return Value::Utf8(bytes);
  if (type == Type::LargeUtf8()) return Value::LargeUtf8(bytes);
  if (type == Type::Binary()) return Value::Binary(bytes);
  if (type == Type::LargeBinary()) return Value::LargeBinary(bytes);
  const bool big = type.id() == TypeId::Decimal128 && type.precision() > 18;
  UInt128 word = 0;
  for (size_t i = 0; i < bytes.size(); ++i) word = word << 8 | uint8_t(bytes[big ? i : bytes.size() - 1 - i]);
  if (type == Type::Boolean) return Value::Boolean(word != 0);
  if (type == Type::Float32) return Value::Float32(std::bit_cast<float>(static_cast<uint32_t>(word)));
  if (type == Type::Float64) return Value::Float64(std::bit_cast<double>(static_cast<uint64_t>(word)));
  if (type.is_unsigned_integer()) return Value::Integer(type, static_cast<uint64_t>(word));
  const auto shift = 128 - 8 * bytes.size();
  const auto number = static_cast<Int128>(word << shift) >> shift;
  if (type.id() == TypeId::Decimal128)
    return Value::Decimal(type, static_cast<int64_t>(number >> 64), static_cast<uint64_t>(number));
  if (type.integer_bits()) return Value::Integer(type, static_cast<int64_t>(number));
  // The file has days for both types of dates, and milliseconds in place of seconds. But a length of time is there as it is.
  if (type == Type::Date64()) return Value::Temporal(type, static_cast<int64_t>(number) * 86'400'000);
  const bool seconds = !type.is_date() && !type.is_duration() && type.unit() == TimeUnit::Second;
  return Value::Temporal(type, static_cast<int64_t>(number) / (seconds ? 1000 : 1));
}
}

void CheckFieldIds(const Schema& schema, std::span<const std::vector<int32_t>> field_ids) {
  if (field_ids.empty()) return;
  if (field_ids.size() != schema.fields.size())
    throw EngineError(ErrorCode::Invalid, "field_ids has " + std::to_string(field_ids.size()) + " lists for " +
                                              std::to_string(schema.fields.size()) + " columns");
  std::vector<size_t> counts(field_ids.size());
  size_t total = 0;
  for (size_t c = 0; c < field_ids.size(); ++c) CountIds(schema.fields[c], counts[c], total);
  std::unordered_set<int32_t> seen;
  for (size_t c = 0; c < field_ids.size(); ++c) {
    const auto& field = schema.fields[c];
    if (field_ids[c].size() != counts[c])
      throw EngineError(ErrorCode::Invalid, "field_ids of column " + field.name + " needs " + std::to_string(counts[c]) +
                                                " IDs and has " + std::to_string(field_ids[c].size()));
    for (const auto id : field_ids[c]) {
      if (id < 0) throw EngineError(ErrorCode::Invalid, "field_ids of column " + field.name + " has a negative ID");
      if (!seen.insert(id).second)
        throw EngineError(ErrorCode::Invalid, "field ID " + std::to_string(id) + " occurs twice");
    }
  }
}

std::vector<ParquetColumnInfo> DescribeColumns(const Schema& schema, std::span<const int64_t> rows,
    std::span<const ColumnSummary> columns, std::string_view bounds, std::span<const std::vector<int32_t>> field_ids) {
  ParquetSchema layout(schema);
  std::vector<ParquetColumnInfo> result(layout.leaves.size());
  FieldIds ids(field_ids);
  size_t leaf = 0;
  for (const auto& node : layout.nodes) {
    const auto id = ids.Next(node);
    if (!node.repeated && !node.field.type.is_nested()) result[leaf++].field_id = id;
  }
  for (size_t c = 0; c < result.size(); ++c) {
    auto& info = result[c];
    info.path = std::move(layout.leaves[c].path);
    info.type = layout.leaves[c].type;
    if (info.type.is_floating()) info.nans = 0;
    // The bounds of the whole file follow from those of the row groups. If one of these has values but no bound, there
    // is none for the file.
    struct Side { std::optional<std::string_view> bytes; bool known = true, exact = false; } low, high;
    const auto widen = [&](Side& side, bool has, std::string_view bytes, bool exact, int sign) {
      side.known &= has;
      if (!has) return;
      const int order = side.bytes ? sign * CompareBounds(info.type, bytes, *side.bytes) : 1;
      if (order > 0) side.bytes = bytes, side.exact = exact;
      else if (!order) side.exact |= exact;
    };
    for (size_t r = 0; r < rows.size(); ++r) {
      const auto& chunk = columns[r * result.size() + c];
      const auto values = chunk.level_count ? chunk.level_count : rows[r];
      info.values += values;
      info.nulls += chunk.null_count;
      info.bytes += chunk.compressed;
      if (info.nans) *info.nans += chunk.nan_count;
      if (chunk.null_count + chunk.nan_count == values) continue;
      widen(low, chunk.bounds.has_lower, chunk.bounds.Lower(bounds), chunk.bounds.lower_exact, -1);
      widen(high, chunk.bounds.has_upper, chunk.bounds.Upper(bounds), chunk.bounds.upper_exact, 1);
    }
    if (low.known && low.bytes) info.min = BoundValue(info.type, *low.bytes), info.min_exact = low.exact && !info.nans;
    if (high.known && high.bytes) info.max = BoundValue(info.type, *high.bytes), info.max_exact = high.exact && !info.nans;
  }
  return result;
}

// Stream the supported footer fields through the vendored protocol. The field
// layout follows the pinned generated types; summaries and bytes are PMR-owned.
void AppendFooter(ByteBuffer& bytes, const Schema& schema, ParquetCompression codec,
                  std::span<const int64_t> rows, std::span<const ColumnSummary> columns, std::string_view bounds,
                  int64_t index_offset, std::span<const std::vector<int32_t>> field_ids, int64_t bloom_offset) {
  if (rows.size() > INT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "too many Parquet row groups");
  const ParquetSchema layout(schema);
  const auto begin = bytes.size(), fields = layout.leaves.size();
  Compact p(std::make_shared<Output>(bytes));
  p.writeStructBegin("FileMetaData"); I32(p, 1, 2);
  p.writeFieldBegin("schema", T_LIST, 2); p.writeListBegin(T_STRUCT, layout.nodes.size() + 1);
  p.writeStructBegin("SchemaElement"); String(p, 4, "schema"); I32(p, 5, schema.fields.size()); End(p);
  FieldIds ids(field_ids);
  for (const auto& node : layout.nodes) {
    const auto& field = node.field;
    p.writeStructBegin("SchemaElement");
    auto id = ids.Next(node);
    // Behind the fields with smaller numbers, as other writers have it.
    const auto write_id = [&] { if (id) I32(p, 9, *std::exchange(id, std::nullopt)); };
    const auto begin_logical_type = [&] { write_id(); p.writeFieldBegin("logicalType", T_STRUCT, 10); };
    if (node.children) {
      I32(p, 3, node.repeated ? format::FieldRepetitionType::REPEATED :
                field.nullable ? format::FieldRepetitionType::OPTIONAL : format::FieldRepetitionType::REQUIRED);
      String(p, 4, field.name);
      I32(p, 5, node.children);
      if (field.type.has_list_offsets()) {
        const bool map = field.type.id() == TypeId::kMap;
        I32(p, 6, map ? format::ConvertedType::MAP : format::ConvertedType::LIST);
        format::LogicalType logical;
        if (map) logical.__set_MAP(format::MapType{});
        else logical.__set_LIST(format::ListType{});
        begin_logical_type();
        logical.write(&p);
      }
      write_id();
      End(p);
      continue;
    }
    I32(p, 1, PhysicalType(field.type));
    if (field.type.id() == TypeId::Decimal128 && field.type.precision() > 18) I32(p, 2, 16);
    I32(p, 3, field.nullable ? format::FieldRepetitionType::OPTIONAL : format::FieldRepetitionType::REQUIRED);
    String(p, 4, field.name);
    if (NeedsIntegerAnnotation(field.type)) {
      for (const auto& [type, converted] : parquet_integers)
        if (type == field.type) I32(p, 6, converted);
      format::IntType integer;
      integer.__set_bitWidth(field.type.integer_bits());
      integer.__set_isSigned(!field.type.is_unsigned_integer());
      format::LogicalType logical;
      logical.__set_INTEGER(integer);
      begin_logical_type();
      logical.write(&p);
    }
    if (field.type.is_text()) {
      I32(p, 6, format::ConvertedType::UTF8);
      begin_logical_type();
      format::LogicalType logical;
      logical.__set_STRING(format::StringType{});
      logical.write(&p);
    }
    if (field.type.id() == TypeId::Timestamp) {
      const auto unit = WireUnit(field.type.unit());
      // The old annotation has no nanoseconds. The format demands it without UTC too, although old readers take it for UTC.
      if (!unit.__isset.NANOS)
        I32(p, 6, unit.__isset.MILLIS ? format::ConvertedType::TIMESTAMP_MILLIS : format::ConvertedType::TIMESTAMP_MICROS);
      format::TimestampType stamp;
      stamp.__set_isAdjustedToUTC(!field.type.timezone().empty());
      stamp.__set_unit(unit);
      format::LogicalType logical;
      logical.__set_TIMESTAMP(stamp);
      begin_logical_type();
      logical.write(&p);
    }
    if (field.type.is_time()) {
      const auto unit = WireUnit(field.type.unit());
      if (!unit.__isset.NANOS)
        I32(p, 6, unit.__isset.MILLIS ? format::ConvertedType::TIME_MILLIS : format::ConvertedType::TIME_MICROS);
      format::TimeType time;
      time.__set_isAdjustedToUTC(false);
      time.__set_unit(unit);
      format::LogicalType logical;
      logical.__set_TIME(time);
      p.writeFieldBegin("logicalType", T_STRUCT, 10);
      logical.write(&p);
    }
    if (field.type.is_date() || field.type.id() == TypeId::Decimal128) {
      const bool decimal = field.type.id() == TypeId::Decimal128;
      I32(p, 6, decimal ? format::ConvertedType::DECIMAL : format::ConvertedType::DATE);
      if (decimal) { I32(p, 7, field.type.scale()); I32(p, 8, field.type.precision()); }
      begin_logical_type();
      format::LogicalType logical;
      if (decimal) {
        format::DecimalType value;
        value.__set_precision(field.type.precision()); value.__set_scale(field.type.scale());
        logical.__set_DECIMAL(value);
      } else logical.__set_DATE(format::DateType{});
      logical.write(&p);
    }
    write_id();
    End(p);
  }
  p.writeListEnd();
  int64_t total_rows = 0;
  for (auto count : rows) {
    if (count > INT64_MAX - total_rows) throw EngineError(ErrorCode::ResourceLimit, "too many Parquet rows");
    total_rows += count;
  }
  I64(p, 3, total_rows);
  // A reader that merges the bounds of all row groups can take a missing upper
  // bound for "no larger value" and then drop rows, as DataFusion 52 does. If one
  // chunk of a column has values but no upper bound, no chunk gets one.
  std::vector<bool> bounded(fields, true);
  for (std::size_t i = 0; i < columns.size(); ++i)
    if (columns[i].bounds.has_lower && !columns[i].bounds.has_upper) bounded[i % fields] = false;
  p.writeFieldBegin("row_groups", T_LIST, 4); p.writeListBegin(T_STRUCT, rows.size());
  for (std::size_t r = 0; r < rows.size(); ++r) {
    int64_t uncompressed = 0, compressed = 0;
    p.writeStructBegin("RowGroup");
    p.writeFieldBegin("columns", T_LIST, 1); p.writeListBegin(T_STRUCT, fields);
    for (std::size_t c = 0; c < fields; ++c) {
      const auto& column = columns[r * fields + c];
      uncompressed += column.uncompressed; compressed += column.compressed;
      p.writeStructBegin("ColumnChunk"); I64(p, 2, 0); // No out-of-footer ColumnMetaData.
      p.writeFieldBegin("meta_data", T_STRUCT, 3); p.writeStructBegin("ColumnMetaData");
      I32(p, 1, PhysicalType(layout.leaves[c].type));
      const unsigned encoding_count = std::popcount(column.encodings);
      p.writeFieldBegin("encodings", T_LIST, 2); p.writeListBegin(T_I32, encoding_count + (layout.leaves[c].definition != 0));
      for (auto encoding : {Plain, Delta, Dictionary, DeltaLength, DeltaBytes, ByteStreamSplit})
        if (column.encodings & encoding) p.writeI32(WireEncoding(encoding));
      if ((layout.leaves[c].definition != 0)) p.writeI32(format::Encoding::RLE);
      p.writeListEnd();
      p.writeFieldBegin("path_in_schema", T_LIST, 3); p.writeListBegin(T_STRING, layout.leaves[c].path.size());
      for (const auto& part : layout.leaves[c].path) p.writeString(part); p.writeListEnd();
      I32(p, 4, WireCodec(codec));
      I64(p, 5, column.level_count ? column.level_count : rows[r]); I64(p, 6, column.uncompressed); I64(p, 7, column.compressed);
      I64(p, 9, column.offset + column.dictionary_bytes);
      if (column.dictionary_bytes) I64(p, 11, column.offset);
      const auto type = layout.leaves[c].type;
      const auto& range = column.bounds;
      const bool has_upper = range.has_upper && bounded[c];
      p.writeFieldBegin("statistics", T_STRUCT, 12);
      p.writeStructBegin("Statistics");
      I64(p, 3, column.null_count);
      if (has_upper) p.Bound(5, range.Upper(bounds));
      if (range.has_lower) p.Bound(6, range.Lower(bounds));
      // The bounds of floats leave out NaN. A reader that does not know the count of these must not take them for the extremes.
      if (!column.nan_count) {
        if (has_upper) { p.writeFieldBegin("", T_BOOL, 7); p.writeBool(range.upper_exact); }
        if (range.has_lower) { p.writeFieldBegin("", T_BOOL, 8); p.writeBool(range.lower_exact); }
      }
      if (type.is_floating()) I64(p, 9, column.nan_count);
      End(p);
      // All pages use the dictionary. So it has every value of the column: a reader can look for one there, and sees about how many there
      // are. That of floats shows which zero the column has, because a bound of zero stands for both.
      if (column.coded_pages) {
        p.writeFieldBegin("encoding_stats", T_LIST, 13); p.writeListBegin(T_STRUCT, 2);
        const auto pages = [&](format::PageType::type kind, ValueEncoding encoding, int32_t count) {
          p.writeStructBegin("PageEncodingStats");
          I32(p, 1, kind); I32(p, 2, WireEncoding(encoding)); I32(p, 3, count);
          End(p);
        };
        pages(format::PageType::DICTIONARY_PAGE, Plain, 1);
        pages(format::PageType::DATA_PAGE_V2, Dictionary, column.coded_pages);
        p.writeListEnd();
      }
      if (column.bloom_length) {
        I64(p, 14, bloom_offset);
        I32(p, 15, column.bloom_length);
        bloom_offset += column.bloom_length;
      }
      if (type.has_byte_offsets()) {
        p.writeFieldBegin("size_statistics", T_STRUCT, 16);
        p.writeStructBegin("SizeStatistics");
        I64(p, 1, column.byte_array_data_bytes);
        End(p);
      }
      End(p);
      if (column.locations_size) {
        I64(p, 4, index_offset + column.bounds_size);
        I32(p, 5, column.locations_size);
      }
      if (column.bounds_size) {
        I64(p, 6, index_offset);
        I32(p, 7, column.bounds_size);
      }
      index_offset += int64_t(column.bounds_size) + column.locations_size;
      End(p);
    }
    p.writeListEnd(); I64(p, 2, uncompressed); I64(p, 3, rows[r]);
    I64(p, 5, columns[r * fields].offset); I64(p, 6, compressed); End(p);
  }
  p.writeListEnd();
  if (std::ranges::any_of(schema.fields, [](const Field& f) { return f.type.offset_width() == 8 || f.type.is_nested() || f.type.is_duration(); })) {
    p.writeFieldBegin("key_value_metadata", T_LIST, 5);
    p.writeListBegin(T_STRUCT, 1);
    p.writeStructBegin("KeyValue");
    String(p, 1, "ARROW:schema");
    String(p, 2, EncodeArrowSchema(schema));
    End(p);
    p.writeListEnd();
  }
  String(p, 6, "Quixote");
  {
    p.writeFieldBegin("column_orders", T_LIST, 7);
    p.writeListBegin(T_STRUCT, fields);
    format::ColumnOrder order;
    order.__set_TYPE_ORDER(format::TypeDefinedOrder{});
    for (size_t i = 0; i < fields; ++i) order.write(&p);
    p.writeListEnd();
  }
  End(p);
  const auto size = bytes.size() - begin;
  if (size > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "Parquet footer exceeds format size limit");
  for (int shift = 0; shift < 32; shift += 8) bytes.Push(std::byte((size >> shift) & 255));
  const auto* magic = reinterpret_cast<const std::byte*>("PAR1");
  bytes.Append({magic, 4});
}
}  // namespace quixote::detail::parquet_write
