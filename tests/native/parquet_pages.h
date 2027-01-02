// SPDX-License-Identifier: MIT
#pragma once
// Builds whole Parquet files, in layouts that other writers make and ours does not: every encoding and compression, both versions
// of pages, a dictionary that ends early, and numbers as byte arrays of any width.
#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <memory_resource>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <zstd.h>

#include "check.h"
#include "parquet/arrow_schema.h"
#include "parquet/block_codec.h"
#include "parquet/gzip_codec.h"
#include "parquet_files.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

namespace quixote::test {
namespace format = quixote::detail::parquet_format;

// How the pages of a column hold its values. With EndsEarly, the second half of the pages of each row group is PLAIN. The
// differences of integers have the width of the type and wrap around, as PyArrow writes them, or are WideDeltas of 64 bits, as
// DuckDB writes them. Split is BYTE_STREAM_SPLIT, and Runs is RLE, which only a BOOLEAN can have.
enum class Coding { Plain, Dictionary, EndsEarly, DeltaLength, DeltaBytes, Deltas, WideDeltas, Split, Runs };
using Codec = format::CompressionCodec::type;

struct PageColumn {
  format::SchemaElement type;  // With its name. It allows nulls if it is OPTIONAL.
  std::vector<std::optional<std::string>> values;  // The bytes of each, and for a byte array without its length.
  Coding coding = Coding::Plain;
  size_t page_rows = 0;  // Instead of those of the layout, so that pages of two columns end at different rows.
  bool statistics = false;  // Whether the footer has the least and the greatest value of each row group.
  std::vector<size_t> page_ends = {};  // Pages also end before these rows.
  std::vector<std::string> unused = {};  // Entries of each dictionary that no row has.
};
// What a data page holds. The levels are encoded, and a column that needs none has none. A test can say something wrong.
struct PageParts {
  std::optional<std::string> repetition = {}, definition = {};
  std::string values = {};
  format::Encoding::type encoding = format::Encoding::PLAIN;
  int32_t count = 0, rows = 0, nulls = 0;  // Version 1 does not say the last two.
  std::optional<int32_t> size = {};        // Instead of that of the page before its compression.
  bool packed_levels = false;              // In version 1: with the old encoding, which has no length before the levels.
  std::string greatest = {};               // The header has statistics with these bytes, if there are any.
  bool omits_nothing = false;              // In version 2: without a value, nothing stands for the values, not even what a codec makes of nothing.
};
struct PageLayout {
  size_t group_rows = SIZE_MAX, page_rows = SIZE_MAX;
  bool version_2 = false;
  bool text_sizes = false;  // Whether the footer says how many bytes the texts of each row group have.
  Codec codec = Codec::UNCOMPRESSED;
  bool runs = false;   // Levels and entries that repeat are a run, and not packed one by one.
  bool exact = false;  // Whether the footer says that the bounds in its statistics are values of the column.
  bool index = false;  // Whether the file says where its pages are, and for a column with statistics also what they hold.
  std::function<void(format::ColumnIndex&, format::OffsetIndex&)> wrong_index = {};  // Changes the index of each column.
  std::vector<size_t> group_ends = {};  // Row groups also end before these rows.
  bool page_counts = false;  // Whether the footer says how many pages of each column have which encoding.
  std::optional<Schema> arrow = {};  // What the footer says about the types, as Arrow writers do. It tells 64-bit offsets.
  std::function<void(PageParts&, size_t row)> page = {};  // Changes the page of each column that begins with this row.
  std::function<std::string(const PageParts&, size_t row)> after = {};  // What follows this page, before the next one.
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

// The encoding, or PLAIN if the format does not have it for the type or the scan does not read it.
inline Coding CodingFor(const format::SchemaElement& type, Coding coding) {
  using Physical = format::Type;
  const bool text = type.type == Physical::BYTE_ARRAY, flag = type.type == Physical::BOOLEAN;
  const bool number = (type.__isset.converted_type && type.converted_type == format::ConvertedType::DECIMAL) || type.logicalType.__isset.FLOAT16;
  bool possible = true;
  switch (coding) {
    case Coding::Plain: break;
    case Coding::Dictionary: case Coding::EndsEarly: possible = !flag; break;
    case Coding::DeltaLength: possible = text; break;
    case Coding::DeltaBytes: possible = text || (type.type == Physical::FIXED_LEN_BYTE_ARRAY && !number); break;
    case Coding::Deltas: case Coding::WideDeltas: possible = type.type == Physical::INT32 || type.type == Physical::INT64; break;
    case Coding::Split: possible = !flag && !text && type.type != Physical::INT96; break;
    case Coding::Runs: possible = flag; break;
  }
  return possible ? coding : Coding::Plain;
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
// The same hybrid with a run for eight equal values or more, and packed groups of eight between.
inline std::string Hybrid(const std::vector<uint64_t>& values, unsigned width) {
  std::string out;
  const auto repeats = [&](size_t at) { return static_cast<size_t>(std::find_if(values.begin() + static_cast<std::ptrdiff_t>(at), values.end(), [&](uint64_t v) { return v != values[at]; }) - values.begin()) - at; };
  for (size_t at = 0; at < values.size();) {
    if (const size_t count = repeats(at); count >= 8) {
      Varint(out, count << 1);
      for (unsigned bit = 0; bit < width; bit += 8) out += static_cast<char>(values[at] >> bit);
      at += count;
      continue;
    }
    size_t end = at;
    while (end < values.size() && repeats(end) < 8) end = std::min(values.size(), end + 8);
    out += Packed({values.begin() + static_cast<std::ptrdiff_t>(at), values.begin() + static_cast<std::ptrdiff_t>(end)}, width);
    at = end;
  }
  return out;
}
// DELTA_BINARY_PACKED: blocks of 128 differences in four parts, each with a width of its own. Differences wrap around, those of
// `Word` at its width.
template <class Word = int64_t>
std::string Deltas(const std::vector<int64_t>& values) {
  std::string out;
  for (const uint64_t start : {uint64_t{128}, uint64_t{4}, uint64_t{values.size()}}) Varint(out, start);
  const auto zigzag = [&](int64_t value) { Varint(out, static_cast<uint64_t>(value) << 1 ^ static_cast<uint64_t>(value >> 63)); };
  const auto minus = [](int64_t a, int64_t b) { return static_cast<Word>(static_cast<uint64_t>(a) - static_cast<uint64_t>(b)); };
  zigzag(values.empty() ? 0 : values[0]);
  for (size_t begin = 1; begin < values.size(); begin += 128) {
    const size_t end = std::min(values.size(), begin + 128);
    Word least = std::numeric_limits<Word>::max();
    for (size_t i = begin; i < end; ++i) least = std::min(least, minus(values[i], values[i - 1]));
    zigzag(least);
    std::string widths, packed;
    for (size_t part = begin; part < begin + 128; part += 32) {
      std::vector<uint64_t> rest;
      uint64_t all = 0;
      for (size_t i = part; i < std::min(end, part + 32); ++i)
        all |= rest.emplace_back(static_cast<std::make_unsigned_t<Word>>(minus(minus(values[i], values[i - 1]), least)));
      const auto width = static_cast<unsigned>(std::bit_width(all));
      widths += static_cast<char>(width);
      packed += Bits(rest, width, 32);
    }
    out += widths + packed;
  }
  return out;
}

template <class T>
T As(const std::string& bytes) {
  T out;
  CHECK(bytes.size() == sizeof(out));
  std::memcpy(&out, bytes.data(), sizeof(out));
  return out;
}

inline std::string Encode(const std::vector<std::string>& values, Coding coding, format::Type::type type) {
  const bool byte_array = type == format::Type::BYTE_ARRAY;
  std::string out;
  if (type == format::Type::BOOLEAN) {
    std::vector<uint64_t> bits;
    for (const auto& value : values) bits.push_back(static_cast<uint64_t>(value[0]));
    if (coding != Coding::Runs) return Bits(bits, 1, 8);
    const auto runs = Hybrid(bits, 1);
    Little32(out, runs.size());
    return out + runs;
  }
  if (coding == Coding::Split) {  // First the first byte of each value, then the second one of each.
    for (size_t i = 0; !values.empty() && i < values[0].size(); ++i)
      for (const auto& value : values) out += value[i];
    return out;
  }
  if (coding == Coding::Deltas || coding == Coding::WideDeltas) {
    const bool wide = type == format::Type::INT64;
    CHECK(wide || type == format::Type::INT32);
    std::vector<int64_t> numbers;
    for (const auto& value : values) numbers.push_back(wide ? As<int64_t>(value) : As<int32_t>(value));
    return wide || coding == Coding::WideDeltas ? Deltas(numbers) : Deltas<int32_t>(numbers);
  }
  if (coding == Coding::Plain) {
    for (const auto& value : values) {
      if (byte_array) Little32(out, value.size());
      out += value;
    }
    return out;
  }
  CHECK(byte_array || (coding == Coding::DeltaBytes && type == format::Type::FIXED_LEN_BYTE_ARRAY));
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

// The number that two bytes stand for: a sign, five bits of an exponent and ten of a fraction.
inline float Half(const std::string& bytes) {
  const auto bits = As<uint16_t>(bytes);
  const int exponent = bits >> 10 & 31, fraction = bits & 1023;
  // Infinity, or a NaN, which keeps its bits.
  if (exponent == 31) return std::bit_cast<float>(static_cast<uint32_t>(bits >> 15) << 31 | 0x7f800000u | static_cast<uint32_t>(fraction) << 13);
  const float size = exponent ? std::ldexp(static_cast<float>(1024 + fraction), exponent - 25) : std::ldexp(static_cast<float>(fraction), -24);
  return std::copysign(size, bits >> 15 ? -1.0f : 1.0f);
}
// The nanoseconds since 1970 of an INT96: those of its day, and then the number of the day.
inline detail::Int128 Nanoseconds(const std::string& bytes) {
  return (detail::Int128{As<int32_t>(bytes.substr(8))} - 2440588) * 86400 * 1000000000 + As<int64_t>(bytes.substr(0, 8));
}
inline bool IsNan(const format::SchemaElement& type, const std::string& value) {
  if (type.logicalType.__isset.FLOAT16) return std::isnan(Half(value));
  return type.type == format::Type::DOUBLE ? std::isnan(As<double>(value)) : type.type == format::Type::FLOAT && std::isnan(As<float>(value));
}
inline bool Before(const format::SchemaElement& type, const std::string& a, const std::string& b) {
  const bool unsigned_number = type.__isset.converted_type && type.converted_type >= format::ConvertedType::UINT_8 && type.converted_type <= format::ConvertedType::UINT_64;
  switch (type.type) {
    case format::Type::INT32: return unsigned_number ? As<uint32_t>(a) < As<uint32_t>(b) : As<int32_t>(a) < As<int32_t>(b);
    case format::Type::INT64: return unsigned_number ? As<uint64_t>(a) < As<uint64_t>(b) : As<int64_t>(a) < As<int64_t>(b);
    case format::Type::INT96: return Nanoseconds(a) < Nanoseconds(b);
    case format::Type::FLOAT: return As<float>(a) < As<float>(b);
    case format::Type::DOUBLE: return As<double>(a) < As<double>(b);
    case format::Type::FIXED_LEN_BYTE_ARRAY:
      if (type.logicalType.__isset.FLOAT16) return Half(a) < Half(b);
      // A decimal is a number with the high byte first, whose first bit is the sign.
      return type.__isset.converted_type && a[0] != b[0] ? static_cast<int8_t>(a[0]) < static_cast<int8_t>(b[0]) : a < b;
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
inline std::string Compress(Codec codec, const std::string& data) {
  if (codec == Codec::UNCOMPRESSED) return data;
  if (codec == Codec::ZSTD) {
    std::string out(ZSTD_compressBound(data.size()), '\0');
    const auto size = ZSTD_compress(out.data(), out.size(), data.data(), data.size(), 1);
    CHECK(!ZSTD_isError(size));
    out.resize(size);
    return out;
  }
  if (codec == Codec::BROTLI) {  // We have no encoder for it, so these blocks are stored as they are. The window has 64 KiB.
    constexpr size_t most = 1 << 16;
    std::string out;
    for (size_t at = 0; at < data.size(); at += most) {
      const auto block = data.substr(at, most);
      // Its size and that it is stored, behind the size of the window in one bit at the start.
      const auto head = ((block.size() - 1) << 3 | size_t{1} << 19) << (at == 0);
      for (int i = 0; i < 3; ++i) out += static_cast<char>(head >> (8 * i));
      out += block;
    }
    return out + static_cast<char>(data.empty() ? 6 : 3);
  }
  std::pmr::vector<uint32_t> table;
  std::pmr::vector<std::byte> out;
  const auto input = std::as_bytes(std::span(data));
  if (codec == Codec::GZIP) detail::parquet_gzip::Encode(input, table, out);
  else detail::parquet_block::Encode(codec == Codec::SNAPPY ? ParquetCompression::Snappy : ParquetCompression::Lz4Raw, input, table, out);
  CHECK(codec == Codec::GZIP || codec == Codec::SNAPPY || codec == Codec::LZ4_RAW);
  return std::string(reinterpret_cast<const char*>(out.data()), out.size());
}
inline format::PageHeader Header(format::PageType::type type, size_t bytes, size_t compressed) {
  format::PageHeader header;
  header.__set_type(type);
  header.__set_uncompressed_page_size(static_cast<int32_t>(bytes));
  header.__set_compressed_page_size(static_cast<int32_t>(compressed));
  return header;
}
}  // namespace pages

inline std::string DataPage(const PageParts& page, bool version_2 = false, Codec codec = Codec::UNCOMPRESSED, size_t* header_bytes = nullptr) {
  using namespace pages;
  if (version_2) {
    const auto repetition = page.repetition.value_or(""), definition = page.definition.value_or(""), levels = repetition + definition;
    const auto body = page.omits_nothing && page.values.empty() ? "" : Compress(codec, page.values);
    auto header = Header(format::PageType::DATA_PAGE_V2, page.size ? static_cast<size_t>(*page.size) : levels.size() + page.values.size(), levels.size() + body.size());
    format::DataPageHeaderV2 data;
    data.__set_num_values(page.count);
    data.__set_num_rows(page.rows);
    data.__set_num_nulls(page.nulls);
    data.__set_encoding(page.encoding);
    data.__set_definition_levels_byte_length(static_cast<int32_t>(definition.size()));
    data.__set_repetition_levels_byte_length(static_cast<int32_t>(repetition.size()));
    data.__set_is_compressed(codec != Codec::UNCOMPRESSED);
    if (!page.greatest.empty()) data.__isset.statistics = true, data.statistics.__set_max_value(page.greatest);
    header.__set_data_page_header_v2(data);
    const auto text = Thrift(header);
    if (header_bytes) *header_bytes = text.size() + levels.size();
    return text + levels + body;
  }
  std::string whole;
  for (const auto* levels : {&page.repetition, &page.definition}) {
    if (!*levels) continue;
    if (!page.packed_levels) Little32(whole, (*levels)->size());
    whole += **levels;
  }
  whole += page.values;
  const auto body = Compress(codec, whole);
  auto header = Header(format::PageType::DATA_PAGE, page.size ? static_cast<size_t>(*page.size) : whole.size(), body.size());
  format::DataPageHeader data;
  data.__set_num_values(page.count);
  data.__set_encoding(page.encoding);
  data.__set_definition_level_encoding(page.packed_levels ? format::Encoding::BIT_PACKED : format::Encoding::RLE);
  data.__set_repetition_level_encoding(page.packed_levels ? format::Encoding::BIT_PACKED : format::Encoding::RLE);
  if (!page.greatest.empty()) data.__isset.statistics = true, data.statistics.__set_max_value(page.greatest);
  header.__set_data_page_header(data);
  const auto text = Thrift(header);
  if (header_bytes) *header_bytes = text.size();
  return text + body;
}
// `entries` are PLAIN, and `count` says how many.
inline std::string DictionaryPage(const std::string& entries, int32_t count, Codec codec = Codec::UNCOMPRESSED) {
  const auto body = pages::Compress(codec, entries);
  auto header = pages::Header(format::PageType::DICTIONARY_PAGE, entries.size(), body.size());
  format::DictionaryPageHeader page;
  page.__set_num_values(count);
  page.__set_encoding(format::Encoding::PLAIN);
  header.__set_dictionary_page_header(page);
  return pages::Thrift(header) + body;
}
// The file whose pages are `file`, which begins with "PAR1", with a footer of these row groups. `leaves` counts the columns with
// values, and `schema` names them after its root.
inline std::shared_ptr<const Bytes> Finish(std::string file, std::vector<format::SchemaElement> schema, size_t leaves, std::vector<format::RowGroup> groups,
                                           const std::optional<Schema>& arrow = {}) {
  format::FileMetaData footer;
  footer.__set_version(1);
  int64_t rows = 0;
  for (const auto& group : groups) rows += group.num_rows;
  footer.__set_num_rows(rows);
  footer.__set_schema(std::move(schema));
  footer.__set_row_groups(std::move(groups));
  format::ColumnOrder order;
  order.__set_TYPE_ORDER({});
  footer.__set_column_orders(std::vector(leaves, order));
  if (arrow) {
    format::KeyValue text;
    text.__set_key("ARROW:schema");
    text.__set_value(quixote::detail::EncodeArrowSchema(*arrow));
    footer.__set_key_value_metadata({text});
  }
  const auto text = pages::Thrift(footer);
  file += text;
  pages::Little32(file, text.size());
  file += "PAR1";
  const auto* bytes = reinterpret_cast<const std::byte*>(file.data());
  return std::make_shared<Bytes>(bytes, bytes + file.size());
}

// A file with one column whose pages are `bytes`.
inline std::shared_ptr<const Bytes> OneColumn(const format::SchemaElement& type, int64_t rows, const std::string& bytes) {
  format::SchemaElement root;
  root.__set_name("schema");
  root.__set_num_children(1);
  format::ColumnMetaData meta;
  meta.__set_type(type.type);
  meta.__set_path_in_schema({type.name});
  meta.__set_codec(Codec::UNCOMPRESSED);
  meta.__set_num_values(rows);
  meta.__set_total_uncompressed_size(static_cast<int64_t>(bytes.size()));
  meta.__set_total_compressed_size(static_cast<int64_t>(bytes.size()));
  meta.__set_data_page_offset(4);
  format::ColumnChunk chunk;
  chunk.__set_file_offset(0);
  chunk.__set_meta_data(meta);
  format::RowGroup group;
  group.__set_num_rows(rows);
  group.columns.push_back(chunk);
  return Finish("PAR1" + bytes, {root, type}, 1, {group});
}

// Where a data page of MakeFile is, and its body behind the header. Its rows count from the first one of the file.
struct PagePlace {
  size_t group, column, first_row, rows, offset, bytes, body;
};

// `columns` have the same number of rows.
inline std::shared_ptr<const Bytes> MakeFile(const std::vector<PageColumn>& columns, const PageLayout& layout = {}, std::vector<PagePlace>* places = nullptr) {
  using namespace pages;
  std::string file = "PAR1";
  const size_t rows = columns.at(0).values.size();
  format::SchemaElement root;
  root.__set_name("schema");
  root.__set_num_children(static_cast<int32_t>(columns.size()));
  std::vector schema{root};
  for (const auto& column : columns) {
    CHECK(column.values.size() == rows);
    schema.push_back(column.type);
  }
  const auto encoded = [&](const std::vector<uint64_t>& numbers, unsigned width) { return layout.runs ? Hybrid(numbers, width) : Packed(numbers, width); };
  std::vector<PagePlace> all;
  std::vector<format::RowGroup> groups;
  // For rows from `begin` to `end`. Without a value but NaN, there is no least and no greatest one.
  const auto known = [](const PageColumn& column, size_t begin, size_t end) {
    const std::string *least = nullptr, *greatest = nullptr;
    format::Statistics out;
    out.__set_null_count(0);
    for (size_t i = begin; i < end; ++i) {
      const auto& value = column.values[i];
      out.null_count += !value;
      if (!value || IsNan(column.type, *value)) continue;
      if (!least || Before(column.type, *value, *least)) least = &*value;
      if (!greatest || Before(column.type, *greatest, *value)) greatest = &*value;
    }
    // Writers did not agree on the order of INT96, so its bounds can be any.
    if (least && column.type.type == format::Type::INT96) greatest = least;
    if (least) out.__set_min_value(*least), out.__set_max_value(*greatest);
    return out;
  };
  // The end of what begins at `row` and has no more than `most` rows.
  const auto end_of = [](size_t row, size_t most, size_t last, const std::vector<size_t>& ends) {
    const auto next = std::ranges::upper_bound(ends, row);
    if (next != ends.end()) last = std::min(last, *next);
    return last - row < most ? last : row + most;
  };
  for (size_t begin = 0, end; begin < rows; begin = end) {
    end = end_of(begin, layout.group_rows, rows, layout.group_ends);
    format::RowGroup group;
    group.__set_num_rows(static_cast<int64_t>(end - begin));
    const size_t start = file.size();
    std::vector<format::ColumnChunk> chunks;
    for (const auto& column : columns) {
      const auto& [type, values, coding, page_rows, statistics, page_ends, unused] = column;
      const bool nullable = type.repetition_type == format::FieldRepetitionType::OPTIONAL;
      const bool coded = coding == Coding::Dictionary || coding == Coding::EndsEarly;
      const size_t chunk_start = file.size(), step = std::min(page_rows ? page_rows : layout.page_rows, end - begin), pages = (end - begin + step - 1) / step;
      const size_t coded_end = coding == Coding::EndsEarly ? begin + (pages + 1) / 2 * step : coded ? end : begin;
      format::ColumnMetaData meta;
      std::map<std::string, uint64_t> entries;
      std::set<format::Encoding::type> encodings;
      std::map<format::Encoding::type, int32_t> page_counts;
      if (nullable) encodings.insert(format::Encoding::RLE);
      unsigned width = 0;
      if (coded) {
        std::vector<std::string> texts;
        for (size_t i = begin; i < std::min(end, coded_end); ++i)
          if (values[i] && entries.emplace(*values[i], texts.size()).second) texts.push_back(*values[i]);
        texts.insert(texts.end(), unused.begin(), unused.end());
        width = std::max(1u, static_cast<unsigned>(std::bit_width(texts.size() - !texts.empty())));
        encodings.insert(format::Encoding::PLAIN);
        meta.__set_dictionary_page_offset(static_cast<int64_t>(file.size()));
        file += DictionaryPage(Encode(texts, Coding::Plain, type.type), static_cast<int32_t>(texts.size()), layout.codec);
      }
      meta.__set_data_page_offset(static_cast<int64_t>(file.size()));
      int64_t whole = static_cast<int64_t>(file.size() - chunk_start);
      for (size_t row = begin, stop; row < end; row = stop) {
        stop = end_of(row, step, end, page_ends);
        std::vector<uint64_t> levels, numbers;
        std::vector<std::string> texts;
        for (size_t i = row; i < stop; ++i) {
          CHECK(nullable || values[i]);
          levels.push_back(values[i].has_value());
          if (!values[i]) continue;
          if (row < coded_end) numbers.push_back(entries.at(*values[i]));
          else texts.push_back(*values[i]);
        }
        PageParts page;
        page.count = page.rows = static_cast<int32_t>(stop - row);
        page.nulls = static_cast<int32_t>(std::count(levels.begin(), levels.end(), 0));
        if (nullable) page.definition = encoded(levels, 1);
        if (row < coded_end) {
          page.encoding = format::Encoding::RLE_DICTIONARY;
          page.values = static_cast<char>(width) + encoded(numbers, width);
        } else {
          page.encoding = coding == Coding::DeltaLength ? format::Encoding::DELTA_LENGTH_BYTE_ARRAY : coding == Coding::DeltaBytes ? format::Encoding::DELTA_BYTE_ARRAY
                        : coding == Coding::Deltas || coding == Coding::WideDeltas ? format::Encoding::DELTA_BINARY_PACKED
                        : coding == Coding::Split ? format::Encoding::BYTE_STREAM_SPLIT : coding == Coding::Runs ? format::Encoding::RLE : format::Encoding::PLAIN;
          page.values = Encode(texts, coded ? Coding::Plain : coding, type.type);
        }
        if (layout.page) layout.page(page, row);
        encodings.insert(page.encoding);
        ++page_counts[page.encoding];
        size_t header = 0;
        const auto bytes = DataPage(page, layout.version_2, layout.codec, &header);
        all.push_back({groups.size(), chunks.size(), row, stop - row, file.size(), bytes.size(), file.size() + header});
        whole += static_cast<int64_t>(page.values.size() + page.definition.value_or("").size());
        file += bytes;
        if (layout.after) file += layout.after(page, row);
      }
      meta.__set_type(type.type);
      meta.__set_encodings({encodings.begin(), encodings.end()});
      if (layout.page_counts) {
        std::vector<format::PageEncodingStats> counts;
        const auto add = [&](format::PageType::type kind, format::Encoding::type encoding, int32_t count) {
          format::PageEncodingStats& stats = counts.emplace_back();
          stats.__set_page_type(kind), stats.__set_encoding(encoding), stats.__set_count(count);
        };
        if (coded) add(format::PageType::DICTIONARY_PAGE, format::Encoding::PLAIN, 1);
        for (const auto& [encoding, count] : page_counts) add(layout.version_2 ? format::PageType::DATA_PAGE_V2 : format::PageType::DATA_PAGE, encoding, count);
        meta.__set_encoding_stats(counts);
      }
      if (layout.text_sizes && type.type == format::Type::BYTE_ARRAY) {
        int64_t bytes = 0;
        for (size_t i = begin; i < end; ++i) bytes += static_cast<int64_t>(values[i] ? values[i]->size() : 0);
        format::SizeStatistics sizes;
        sizes.__set_unencoded_byte_array_data_bytes(bytes);
        meta.__set_size_statistics(sizes);
      }
      meta.__set_path_in_schema({type.name});
      meta.__set_codec(layout.codec);
      meta.__set_num_values(static_cast<int64_t>(end - begin));
      const auto stored = static_cast<int64_t>(file.size() - chunk_start);
      meta.__set_total_uncompressed_size(layout.codec == Codec::UNCOMPRESSED ? stored : whole);
      meta.__set_total_compressed_size(stored);
      if (statistics) {
        auto bounds = known(column, begin, end);
        if (layout.exact && bounds.__isset.min_value) bounds.__set_is_min_value_exact(true), bounds.__set_is_max_value_exact(true);
        meta.__set_statistics(bounds);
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
  // The indexes are behind all pages. A page whose values are all NaN has no bounds, and then there is no index of the column.
  for (size_t at = 0; layout.index && at < all.size();) {
    auto& chunk = groups[all[at].group].columns[all[at].column];
    const auto& column = columns[all[at].column];
    format::ColumnIndex values;
    format::OffsetIndex offsets;
    values.__set_boundary_order(format::BoundaryOrder::UNORDERED);
    values.__isset.null_counts = true;
    bool usable = column.statistics;
    const auto [group, number, first_row, count, offset, size, body] = all[at];
    for (; at < all.size() && all[at].group == group && all[at].column == number; ++at) {
      const auto& page = all[at];
      const auto bounds = known(column, page.first_row, page.first_row + page.rows);
      const bool empty = bounds.null_count == static_cast<int64_t>(page.rows);
      usable &= empty || bounds.__isset.min_value;
      values.null_pages.push_back(empty);
      values.min_values.push_back(bounds.min_value);
      values.max_values.push_back(bounds.max_value);
      values.null_counts.push_back(bounds.null_count);
      format::PageLocation location;
      location.__set_offset(static_cast<int64_t>(page.offset));
      location.__set_compressed_page_size(static_cast<int32_t>(page.bytes));
      location.__set_first_row_index(static_cast<int64_t>(page.first_row - first_row));
      offsets.page_locations.push_back(location);
    }
    const auto add = [&](const std::string& bytes) {
      const auto place = static_cast<int64_t>(file.size());
      file += bytes;
      return std::pair(place, static_cast<int32_t>(bytes.size()));
    };
    if (layout.wrong_index) layout.wrong_index(values, offsets);
    if (usable) {
      const auto [place, bytes] = add(Thrift(values));
      chunk.__set_column_index_offset(place), chunk.__set_column_index_length(bytes);
    }
    const auto [place, bytes] = add(Thrift(offsets));
    chunk.__set_offset_index_offset(place), chunk.__set_offset_index_length(bytes);
  }
  if (places) *places = std::move(all);
  return Finish(std::move(file), std::move(schema), columns.size(), std::move(groups), layout.arrow);
}

// The columns of a table as pages. Decimals are byte arrays of the fewest bytes, or integers if up to 18 digits allow that.
struct PagesOptions {
  Coding coding = Coding::Plain;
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
    column.coding = CodingFor(column.type, options.coding);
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
        const bool negative = !type.is_unsigned_integer() && !type.is_floating() && static_cast<signed char>(value[width - 1]) < 0;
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
