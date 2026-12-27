// SPDX-License-Identifier: MIT
#pragma once
// Builds whole Parquet files, in layouts that other writers make and ours does not: each encoding of texts, both versions of
// pages, a dictionary that ends early, and numbers as byte arrays of any width.
#include <algorithm>
#include <bit>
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

inline std::string Encode(const std::vector<std::string>& values, Coding coding, bool byte_array) {
  std::string out;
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

// `columns` have the same number of rows. The footer has no statistics.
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
    for (const auto& [type, values, coding] : columns) {
      const bool nullable = type.repetition_type == format::FieldRepetitionType::OPTIONAL, byte_array = type.type == format::Type::BYTE_ARRAY;
      const bool coded = coding == Coding::Dictionary || coding == Coding::EndsEarly;
      const size_t chunk_start = file.size(), step = std::min(layout.page_rows, end - begin), pages = (end - begin + step - 1) / step;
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
        const auto body = Encode(texts, Coding::Plain, byte_array);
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
        const auto body = row < coded_end ? static_cast<char>(width) + Packed(numbers, width) : Encode(texts, coded ? Coding::Plain : coding, byte_array);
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
      if (layout.text_sizes && byte_array) {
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
}  // namespace quixote::test
