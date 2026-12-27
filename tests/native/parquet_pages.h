// SPDX-License-Identifier: MIT
#pragma once
// Builds whole Parquet files, in layouts that other writers make and ours does not: each encoding of texts, both versions of
// pages, a dictionary that ends early, and numbers as byte arrays of any width.
#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "check.h"
#include "parquet/arrow_schema.h"
#include "parquet_files.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

namespace quixote::test {
namespace format = quixote::detail::parquet_format;

// How the pages of a column hold its values. With EndsEarly, the second half of the pages of each row group is PLAIN.
enum class Coding { Plain, Dictionary, EndsEarly, DeltaLength, DeltaBytes };

struct PageColumn {
  format::SchemaElement type;  // With its name. It allows nulls if it is OPTIONAL.
  std::vector<std::optional<std::string>> values;  // The bytes of each, and for a byte array without its length.
  Coding coding = Coding::Plain;
  size_t page_rows = 0;  // Instead of those of the layout, so that pages of two columns end at different rows.
  bool statistics = false;  // Whether the footer has the least and the greatest value of each row group.
};
struct PageLayout {
  size_t group_rows = SIZE_MAX, page_rows = SIZE_MAX;
  bool version_2 = false;
  bool text_sizes = false;  // Whether the footer says how many bytes the texts of each row group have.
  std::optional<Schema> arrow = {};  // What the footer says about the types, as Arrow writers do. It tells 64-bit offsets.
};

inline format::SchemaElement PageType(const std::string& name, format::Type::type type, bool nullable = false) {
  format::SchemaElement out;
  out.__set_name(name);
  out.__set_type(type);
  out.__set_repetition_type(nullable ? format::FieldRepetitionType::OPTIONAL : format::FieldRepetitionType::REQUIRED);
  return out;
}
inline PageColumn Texts(const std::string& name, std::vector<std::optional<std::string>> values, Coding coding, bool nullable = false) {
  auto type = PageType(name, format::Type::BYTE_ARRAY, nullable);
  type.__set_converted_type(format::ConvertedType::UTF8);
  return {std::move(type), std::move(values), coding};
}
inline PageColumn Integers(const std::string& name, const std::vector<int64_t>& values) {
  PageColumn out{PageType(name, format::Type::INT64), {}};
  for (const auto value : values) out.values.emplace_back(std::string(reinterpret_cast<const char*>(&value), 8));
  return out;
}

namespace pages {
inline void Varint(std::string& out, uint64_t value) {
  for (; value > 127; value >>= 7) out += static_cast<char>(value | 128);
  out += static_cast<char>(value);
}
inline void Little32(std::string& out, size_t value) {
  for (int i = 0; i < 4; ++i) out += static_cast<char>(value >> (8 * i));
}
// Values of `width` bits, one behind the other, from the lowest bit on. There is room for a multiple of `round` of them.
inline std::string Bits(const std::vector<uint64_t>& values, unsigned width, size_t round) {
  std::string out((values.size() + round - 1) / round * round * width / 8, '\0');
  for (size_t i = 0; i < values.size(); ++i)
    for (unsigned bit = 0; bit < width; ++bit)
      if (values[i] >> bit & 1) out[(i * width + bit) / 8] |= static_cast<char>(1 << ((i * width + bit) % 8));
  return out;
}
// The hybrid of runs and packed numbers, here as one packed run.
inline std::string Packed(const std::vector<uint64_t>& values, unsigned width) {
  std::string out;
  Varint(out, (values.size() + 7) / 8 << 1 | 1);
  return out + Bits(values, width, 8);
}
// DELTA_BINARY_PACKED: blocks of 128 differences in four parts, each with a width of its own.
inline std::string Deltas(const std::vector<int64_t>& values) {
  std::string out;
  for (const uint64_t start : {uint64_t{128}, uint64_t{4}, uint64_t{values.size()}}) Varint(out, start);
  const auto zigzag = [&](int64_t value) { Varint(out, static_cast<uint64_t>(value) << 1 ^ static_cast<uint64_t>(value >> 63)); };
  zigzag(values.empty() ? 0 : values[0]);
  for (size_t begin = 1; begin < values.size(); begin += 128) {
    const size_t end = std::min(values.size(), begin + 128);
    int64_t least = INT64_MAX;
    for (size_t i = begin; i < end; ++i) least = std::min(least, values[i] - values[i - 1]);
    zigzag(least);
    std::string widths, packed;
    for (size_t part = begin; part < begin + 128; part += 32) {
      std::vector<uint64_t> rest;
      uint64_t all = 0;
      for (size_t i = part; i < std::min(end, part + 32); ++i) all |= rest.emplace_back(static_cast<uint64_t>(values[i] - values[i - 1] - least));
      const auto width = static_cast<unsigned>(std::bit_width(all));
      widths += static_cast<char>(width);
      packed += Bits(rest, width, 32);
    }
    out += widths + packed;
  }
  return out;
}

inline std::string Encode(const std::vector<std::string>& values, Coding coding, format::Type::type type) {
  const bool byte_array = type == format::Type::BYTE_ARRAY;
  std::string out;
  if (type == format::Type::BOOLEAN) {
    std::vector<uint64_t> bits;
    for (const auto& value : values) bits.push_back(static_cast<uint64_t>(value[0]));
    return Bits(bits, 1, 8);
  }
  if (coding == Coding::Plain) {
    for (const auto& value : values) {
      if (byte_array) Little32(out, value.size());
      out += value;
    }
    return out;
  }
  CHECK(byte_array);
  std::vector<int64_t> prefixes, lengths;
  std::string rest;
  for (size_t i = 0; i < values.size(); ++i) {
    size_t same = 0;
    if (coding == Coding::DeltaBytes && i)
      same = static_cast<size_t>(std::mismatch(values[i].begin(), values[i].end(), values[i - 1].begin(), values[i - 1].end()).first - values[i].begin());
    prefixes.push_back(static_cast<int64_t>(same));
    lengths.push_back(static_cast<int64_t>(values[i].size() - same));
    rest += values[i].substr(same);
  }
  return (coding == Coding::DeltaBytes ? Deltas(prefixes) : "") + Deltas(lengths) + rest;
}

template <class T>
T As(const std::string& bytes) {
  T out;
  CHECK(bytes.size() == sizeof(out));
  std::memcpy(&out, bytes.data(), sizeof(out));
  return out;
}
inline bool IsNan(const format::SchemaElement& type, const std::string& value) {
  return type.type == format::Type::DOUBLE ? std::isnan(As<double>(value)) : type.type == format::Type::FLOAT && std::isnan(As<float>(value));
}
inline bool Before(const format::SchemaElement& type, const std::string& a, const std::string& b) {
  const bool unsigned_number = type.__isset.converted_type && type.converted_type >= format::ConvertedType::UINT_8 && type.converted_type <= format::ConvertedType::UINT_64;
  switch (type.type) {
    case format::Type::INT32: return unsigned_number ? As<uint32_t>(a) < As<uint32_t>(b) : As<int32_t>(a) < As<int32_t>(b);
    case format::Type::INT64: return unsigned_number ? As<uint64_t>(a) < As<uint64_t>(b) : As<int64_t>(a) < As<int64_t>(b);
    case format::Type::FLOAT: return As<float>(a) < As<float>(b);
    case format::Type::DOUBLE: return As<double>(a) < As<double>(b);
    // A number with the high byte first, whose first bit is the sign.
    case format::Type::FIXED_LEN_BYTE_ARRAY: return a[0] != b[0] ? static_cast<int8_t>(a[0]) < static_cast<int8_t>(b[0]) : a < b;
    default: return a < b;
  }
}

template <class Struct>
std::string Thrift(const Struct& value) {
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  const auto out = std::make_shared<Transport>();
  quixote_thrift::thrift::protocol::TCompactProtocolT<Transport> protocol(out);
  value.write(&protocol);
  return out->getBufferAsString();
}
inline format::PageHeader Header(format::PageType::type type, size_t bytes) {
  format::PageHeader header;
  header.__set_type(type);
  header.__set_uncompressed_page_size(static_cast<int32_t>(bytes));
  header.__set_compressed_page_size(static_cast<int32_t>(bytes));
  return header;
}
}  // namespace pages

// `columns` have the same number of rows.
inline std::shared_ptr<const Bytes> MakeFile(const std::vector<PageColumn>& columns, const PageLayout& layout = {}) {
  using namespace pages;
  std::string file = "PAR1";
  const size_t rows = columns.at(0).values.size();
  format::FileMetaData footer;
  footer.__set_version(1);
  footer.__set_num_rows(static_cast<int64_t>(rows));
  format::SchemaElement root;
  root.__set_name("schema");
  root.__set_num_children(static_cast<int32_t>(columns.size()));
  std::vector schema{root};
  for (const auto& column : columns) {
    CHECK(column.values.size() == rows);
    schema.push_back(column.type);
  }
  footer.__set_schema(schema);
  std::vector<format::RowGroup> groups;
  for (size_t begin = 0, end; begin < rows; begin = end) {
    end = rows - begin < layout.group_rows ? rows : begin + layout.group_rows;
    format::RowGroup group;
    group.__set_num_rows(static_cast<int64_t>(end - begin));
    const size_t start = file.size();
    std::vector<format::ColumnChunk> chunks;
    for (const auto& column : columns) {
      const auto& [type, values, coding, page_rows, statistics] = column;
      const bool nullable = type.repetition_type == format::FieldRepetitionType::OPTIONAL;
      const bool coded = coding == Coding::Dictionary || coding == Coding::EndsEarly;
      const size_t chunk_start = file.size(), step = std::min(page_rows ? page_rows : layout.page_rows, end - begin), pages = (end - begin + step - 1) / step;
      const size_t coded_end = coding == Coding::EndsEarly ? begin + (pages + 1) / 2 * step : coded ? end : begin;
      format::ColumnMetaData meta;
      std::map<std::string, uint64_t> entries;
      std::set<format::Encoding::type> encodings;
      if (nullable) encodings.insert(format::Encoding::RLE);
      unsigned width = 0;
      if (coded) {
        std::vector<std::string> texts;
        for (size_t i = begin; i < std::min(end, coded_end); ++i)
          if (values[i] && entries.emplace(*values[i], texts.size()).second) texts.push_back(*values[i]);
        width = std::max(1u, static_cast<unsigned>(std::bit_width(texts.size() - !texts.empty())));
        const auto body = Encode(texts, Coding::Plain, type.type);
        encodings.insert(format::Encoding::PLAIN);
        auto header = Header(format::PageType::DICTIONARY_PAGE, body.size());
        format::DictionaryPageHeader page;
        page.__set_num_values(static_cast<int32_t>(texts.size()));
        page.__set_encoding(format::Encoding::PLAIN);
        header.__set_dictionary_page_header(page);
        meta.__set_dictionary_page_offset(static_cast<int64_t>(file.size()));
        file += Thrift(header) + body;
      }
      meta.__set_data_page_offset(static_cast<int64_t>(file.size()));
      for (size_t row = begin; row < end; row += step) {
        const size_t stop = std::min(end, row + step);
        std::vector<uint64_t> levels, numbers;
        std::vector<std::string> texts;
        for (size_t i = row; i < stop; ++i) {
          CHECK(nullable || values[i]);
          levels.push_back(values[i].has_value());
          if (!values[i]) continue;
          if (row < coded_end) numbers.push_back(entries.at(*values[i]));
          else texts.push_back(*values[i]);
        }
        const auto encoding = row < coded_end ? format::Encoding::RLE_DICTIONARY : coding == Coding::DeltaLength ? format::Encoding::DELTA_LENGTH_BYTE_ARRAY
                            : coding == Coding::DeltaBytes ? format::Encoding::DELTA_BYTE_ARRAY : format::Encoding::PLAIN;
        const auto body = row < coded_end ? static_cast<char>(width) + Packed(numbers, width) : Encode(texts, coded ? Coding::Plain : coding, type.type);
        encodings.insert(encoding);
        const auto present = nullable ? Packed(levels, 1) : "";
        if (layout.version_2) {
          auto header = Header(format::PageType::DATA_PAGE_V2, present.size() + body.size());
          format::DataPageHeaderV2 page;
          page.__set_num_values(static_cast<int32_t>(stop - row));
          page.__set_num_rows(static_cast<int32_t>(stop - row));
          page.__set_num_nulls(static_cast<int32_t>(std::count(levels.begin(), levels.end(), 0)));
          page.__set_encoding(encoding);
          page.__set_definition_levels_byte_length(static_cast<int32_t>(present.size()));
          page.__set_repetition_levels_byte_length(0);
          page.__set_is_compressed(false);
          header.__set_data_page_header_v2(page);
          file += Thrift(header) + present + body;
        } else {
          std::string length;
          if (nullable) Little32(length, present.size());
          auto header = Header(format::PageType::DATA_PAGE, length.size() + present.size() + body.size());
          format::DataPageHeader page;
          page.__set_num_values(static_cast<int32_t>(stop - row));
          page.__set_encoding(encoding);
          page.__set_definition_level_encoding(format::Encoding::RLE);
          page.__set_repetition_level_encoding(format::Encoding::RLE);
          header.__set_data_page_header(page);
          file += Thrift(header) + length + present + body;
        }
      }
      meta.__set_type(type.type);
      meta.__set_encodings({encodings.begin(), encodings.end()});
      if (layout.text_sizes && type.type == format::Type::BYTE_ARRAY) {
        int64_t bytes = 0;
        for (size_t i = begin; i < end; ++i) bytes += static_cast<int64_t>(values[i] ? values[i]->size() : 0);
        format::SizeStatistics sizes;
        sizes.__set_unencoded_byte_array_data_bytes(bytes);
        meta.__set_size_statistics(sizes);
      }
      meta.__set_path_in_schema({type.name});
      meta.__set_codec(format::CompressionCodec::UNCOMPRESSED);
      meta.__set_num_values(static_cast<int64_t>(end - begin));
      meta.__set_total_uncompressed_size(static_cast<int64_t>(file.size() - chunk_start));
      meta.__set_total_compressed_size(static_cast<int64_t>(file.size() - chunk_start));
      if (statistics) {
        const std::string *least = nullptr, *greatest = nullptr;
        for (size_t i = begin; i < end; ++i) {
          if (!values[i] || IsNan(type, *values[i])) continue;
          if (!least || Before(type, *values[i], *least)) least = &*values[i];
          if (!greatest || Before(type, *greatest, *values[i])) greatest = &*values[i];
        }
        format::Statistics known;
        known.__set_null_count(std::count(values.begin() + static_cast<std::ptrdiff_t>(begin), values.begin() + static_cast<std::ptrdiff_t>(end), std::nullopt));
        if (least) known.__set_min_value(*least), known.__set_max_value(*greatest);
        meta.__set_statistics(known);
      }
      format::ColumnChunk chunk;
      chunk.__set_file_offset(0);
      chunk.__set_meta_data(meta);
      chunks.push_back(chunk);
    }
    group.__set_columns(chunks);
    group.__set_total_byte_size(static_cast<int64_t>(file.size() - start));
    groups.push_back(group);
  }
  footer.__set_row_groups(groups);
  format::ColumnOrder order;
  order.__set_TYPE_ORDER({});
  footer.__set_column_orders(std::vector(columns.size(), order));
  if (layout.arrow) {
    format::KeyValue arrow;
    arrow.__set_key("ARROW:schema");
    arrow.__set_value(quixote::detail::EncodeArrowSchema(*layout.arrow));
    footer.__set_key_value_metadata({arrow});
  }
  const auto text = Thrift(footer);
  file += text;
  Little32(file, text.size());
  file += "PAR1";
  const auto* bytes = reinterpret_cast<const std::byte*>(file.data());
  return std::make_shared<Bytes>(bytes, bytes + file.size());
}

// The columns of a table as pages. Decimals are byte arrays of the fewest bytes, or integers if up to 18 digits allow that.
struct PagesOptions {
  Coding coding = Coding::Plain;  // Of texts and numbers, but only a text has the last two.
  bool decimals_as_integers = false, statistics = false;
  std::vector<std::string> required = {};  // The others allow nulls, whether they have any or not.
};
inline std::vector<PageColumn> PagesOf(const Table& table, const PagesOptions& options = {}) {
  std::vector<PageColumn> out;
  for (size_t c = 0; c < table.schema().fields.size(); ++c) {
    const auto& [name, type, nullable, metadata] = table.schema().fields[c];
    using Physical = format::Type;
    using Converted = format::ConvertedType;
    const std::pair<Type, std::pair<Physical::type, std::optional<Converted::type>>> kinds[] = {
        {Type::Boolean, {Physical::BOOLEAN, {}}}, {Type::Int8, {Physical::INT32, Converted::INT_8}}, {Type::Int16, {Physical::INT32, Converted::INT_16}},
        {Type::Int32, {Physical::INT32, {}}}, {Type::Int64, {Physical::INT64, {}}}, {Type::UInt16, {Physical::INT32, Converted::UINT_16}},
        {Type::UInt64, {Physical::INT64, Converted::UINT_64}}, {Type::Float32, {Physical::FLOAT, {}}}, {Type::Float64, {Physical::DOUBLE, {}}},
        {Type::Date32, {Physical::INT32, Converted::DATE}}, {Type::Utf8, {Physical::BYTE_ARRAY, Converted::UTF8}}, {Type::LargeUtf8(), {Physical::BYTE_ARRAY, Converted::UTF8}}};
    const auto known = std::ranges::find(kinds, type, [](const auto& kind) { return kind.first; });
    const bool decimal = type.id() == TypeId::Decimal128, timestamp = type.id() == TypeId::Timestamp;
    CHECK(known != std::end(kinds) || decimal || timestamp);
    const auto physical = known != std::end(kinds) ? known->second.first : timestamp ? Physical::INT64
                        : !options.decimals_as_integers || type.precision() > 18 ? Physical::FIXED_LEN_BYTE_ARRAY : type.precision() > 9 ? Physical::INT64 : Physical::INT32;
    PageColumn column{PageType(name, physical, std::ranges::find(options.required, name) == options.required.end()), {}, options.coding, 0, options.statistics};
    if (type == Type::Boolean || ((options.coding == Coding::DeltaLength || options.coding == Coding::DeltaBytes) && !type.is_text())) column.coding = Coding::Plain;
    if (known != std::end(kinds) && known->second.second) column.type.__set_converted_type(*known->second.second);
    if (timestamp) {
      CHECK(type == Type::TimestampUs());
      format::TimestampType micros;
      micros.__set_isAdjustedToUTC(false);
      micros.unit.__set_MICROS({});
      column.type.logicalType.__set_TIMESTAMP(micros);
      column.type.__isset.logicalType = true;
    }
    size_t bytes = physical == Physical::INT32 || physical == Physical::FLOAT ? 4 : 8;
    if (decimal) {
      column.type.__set_converted_type(Converted::DECIMAL);
      column.type.__set_precision(type.precision());
      column.type.__set_scale(type.scale());
      if (physical == Physical::FIXED_LEN_BYTE_ARRAY) {
        detail::Int128 most = 1;
        for (int i = 0; i < type.precision(); ++i) most *= 10;
        for (bytes = 1; bytes < 16 && (detail::Int128{1} << (8 * bytes - 1)) < most;) ++bytes;
        column.type.__set_type_length(static_cast<int32_t>(bytes));
      }
    }
    for (const auto& batch : table.batches()) {
      const auto& from = detail::Columns(batch)[c];
      const auto bit = [](const detail::Buffer& bits, uint64_t at) { return std::to_integer<unsigned>(bits.data()[at / 8]) >> (at % 8) & 1; };
      for (uint64_t r = 0; r < batch.num_rows(); ++r) {
        const auto at = from.offset + r;
        auto& to = column.values.emplace_back();
        if (from.validity.size() && !bit(from.validity, at)) continue;
        if (type.is_text()) {
          to = std::string(*detail::StringAt(from, r));
          continue;
        }
        if (type == Type::Boolean) {
          to = std::string(1, static_cast<char>(bit(from.values, at)));
          continue;
        }
        // Little-endian and with the sign, as wide as any type here.
        const auto width = detail::ValueBitWidth(type) / 8;
        const auto* value = reinterpret_cast<const char*>(from.values.data()) + width * at;
        const bool negative = !type.is_unsigned_integer() && !type.is_floating() && value[width - 1] < 0;
        std::string wide(value, width);
        wide.resize(16, negative ? '\xff' : '\0');
        to = wide.substr(0, bytes);
        if (physical == Physical::FIXED_LEN_BYTE_ARRAY) std::ranges::reverse(*to);
      }
    }
    out.push_back(std::move(column));
  }
  return out;
}
}  // namespace quixote::test
