// SPDX-License-Identifier: MIT
#pragma once
// Puts values of any Parquet type into a file, also of those that our writer does not make.
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>

#include "check.h"
#include "parquet_field_ids.h"
#include "parquet_files.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

namespace quixote::test {
// The same file of one row group with another last column: of this type, without nulls, in one PLAIN page. The footer
// says that all values lie between `low` and `high`, whether that is true or not.
inline std::shared_ptr<const Bytes> WithLastColumn(const Bytes& file, const quixote::detail::parquet_format::SchemaElement& type,
                                                   const std::string& values, const std::string& low, const std::string& high) {
  namespace format = quixote::detail::parquet_format;
  int64_t rows = 0;
  (void)WithFooter(file, [&](auto& footer) { rows = footer.num_rows; });
  format::PageHeader header;
  header.__set_type(format::PageType::DATA_PAGE);
  header.__set_uncompressed_page_size(static_cast<int32_t>(values.size()));
  header.__set_compressed_page_size(static_cast<int32_t>(values.size()));
  format::DataPageHeader page;
  page.__set_num_values(static_cast<int32_t>(rows));
  page.__set_encoding(format::Encoding::PLAIN);
  page.__set_definition_level_encoding(format::Encoding::RLE);
  page.__set_repetition_level_encoding(format::Encoding::RLE);
  header.__set_data_page_header(page);
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  const auto out = std::make_shared<Transport>();
  quixote_thrift::thrift::protocol::TCompactProtocolT<Transport> protocol(out);
  header.write(&protocol);
  const auto bytes = out->getBufferAsString() + values;
  uint32_t length;
  std::memcpy(&length, file.data() + file.size() - 8, 4);
  const auto start = file.size() - 8 - length;
  // The page goes between the others and the footer.
  auto longer = file;
  const auto* from = reinterpret_cast<const std::byte*>(bytes.data());
  longer.insert(longer.begin() + static_cast<std::ptrdiff_t>(start), from, from + bytes.size());
  return WithFooter(longer, [&](auto& footer) {
    CHECK(footer.row_groups.size() == 1 && !footer.column_orders.empty());
    const auto name = footer.schema.back().name;
    footer.schema.back() = type;
    footer.schema.back().__set_name(name);
    footer.schema.back().__set_repetition_type(format::FieldRepetitionType::REQUIRED);
    format::ColumnMetaData column;
    column.__set_type(type.type);
    column.__set_encodings({format::Encoding::PLAIN});
    column.__set_path_in_schema({name});
    column.__set_codec(format::CompressionCodec::UNCOMPRESSED);
    column.__set_num_values(rows);
    column.__set_total_uncompressed_size(static_cast<int64_t>(bytes.size()));
    column.__set_total_compressed_size(static_cast<int64_t>(bytes.size()));
    column.__set_data_page_offset(static_cast<int64_t>(start));
    format::Statistics stats;
    stats.__set_min_value(low);
    stats.__set_max_value(high);
    column.__set_statistics(stats);
    auto& chunk = footer.row_groups.front().columns.back();
    chunk = {};
    chunk.__set_file_offset(0);
    chunk.__set_meta_data(column);
  });
}
}  // namespace quixote::test
