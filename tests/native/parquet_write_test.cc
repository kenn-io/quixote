// SPDX-License-Identifier: MIT
#include "quixote/parquet.h"
#include "quixote/error.h"
#include "quixote/interchange.h"
#include "array_fixture.h"
#include "chosen_order.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "parquet/write.h"
#include "parquet/write_metadata.h"
#include "parquet/write_delta.h"
#include "parquet/file.h"
#include "runtime.h"
#include "utf8.h"
#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/writer.h>
#include <parquet/file_reader.h>
#include <parquet/size_statistics.h>
#include <parquet/page_index.h>
#include <parquet/encoding.h>
#include <parquet/column_page.h>
#include <parquet/column_reader.h>
#include <algorithm>
#include <bit>
#include <array>
#include <filesystem>
#include <fstream>
#include <latch>
#include <thread>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::detail::parquet_write;
using namespace std::chrono_literals;
template<class T> T Take(arrow::Result<T> result) {
  if (!result.ok()) throw std::runtime_error(result.status().ToString());
  return std::move(result).ValueUnsafe();
}
void EncodedByteOwnership() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 128);
  BudgetResource resource(budget);
  {
    ByteBuffer bytes(&resource);
    const std::byte magic[]{std::byte{'P'}, std::byte{'A'}, std::byte{'R'}, std::byte{'1'}};
    bytes.Append(magic);
    const std::array<std::byte, 128> oversized{};
    bool exhausted = false;
    try { bytes.Append(oversized); }
    catch (const EngineError& e) { exhausted = e.code() == ErrorCode::ResourceLimit; }
    CHECK(exhausted && bytes.size() == 4 && std::memcmp(bytes.view().data(), "PAR1", 4) == 0);
    {
      ByteBuffer published(std::move(bytes));
      bytes.Append(std::as_bytes(std::span("next", 4)));
      CHECK(bytes.size() == 4 && std::memcmp(bytes.view().data(), "next", 4) == 0);
      CHECK(published.size() == 4 && std::memcmp(published.view().data(), "PAR1", 4) == 0);
    }
    CHECK(ledger->stats().working_live_bytes > 0);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}
void WriteSegments(const std::filesystem::path& dir) {
  const auto path = dir / "segments";
  auto file = OpenWriteFile(path.string(), false);
  std::pmr::vector<ByteBuffer> parts;
  for (char c : std::string_view("first group followed by another")) {
    auto& part = parts.emplace_back(parts.get_allocator().resource());
    part.Push(std::byte(c));
  }
  file->WriteMany(parts);
  CHECK(!std::filesystem::exists(path));
  file->Finish();
  std::ifstream input(path);
  std::string contents;
  std::getline(input, contents);
  CHECK(contents == "first group followed by another");
  input.close();
  std::filesystem::remove(path);
}
void DeltaEncoding() {
  Bytes encoded;
  const int32_t progression[]{1, 2, 3, 4, 5};
  EncodeDelta(std::as_bytes(std::span(progression)), 32, encoded);
  const uint8_t golden[]{128, 1, 4, 5, 2, 2, 0, 0, 0, 0};
  CHECK(encoded.size() == sizeof(golden) && std::memcmp(encoded.data(), golden, sizeof(golden)) == 0);
  // Literal 0,3,4 has residuals2,0 at width2; all remaining padding is zero.
  const int32_t short_tail[]{0, 3, 4};
  EncodeDelta(std::as_bytes(std::span(short_tail)), 32, encoded);
  const uint8_t padded[]{128, 1, 4, 3, 0, 2, 2, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0};
  CHECK(encoded.size() == sizeof(padded) && std::memcmp(encoded.data(), padded, sizeof(padded)) == 0);
  auto check = [&]<class DType>() {
    using Word = typename DType::c_type;
    using Unsigned = std::make_unsigned_t<Word>;
    constexpr unsigned bits = sizeof(Word) * 8;
    for (unsigned width = 0; width <= bits; ++width) {
      const Unsigned mask = width == bits ? Unsigned(-1) : Unsigned((uint64_t{1} << width) - 1);
      for (std::size_t n : {0, 1, 2, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 257, 258, 513, 514}) {
        std::vector<Word> expected;
        Unsigned value = Unsigned{1} << (bits - 1);
        for (std::size_t i = 0; i < n; ++i) {
          const Unsigned residual = (i % 3 == 0 ? 0 : i % 3 == 1 ? mask : Unsigned(i * 2654435761ULL) & mask);
          value += (Unsigned{1} << (bits - 1)) + residual;
          expected.push_back(std::bit_cast<Word>(value));
        }
        for (std::size_t offset = 0; offset < 16; ++offset) {
          std::vector<std::byte> storage(offset + n * sizeof(Word));
          if (n) std::memcpy(storage.data() + offset, expected.data(), n * sizeof(Word));
          EncodeDelta(std::span(storage).subspan(offset), bits, encoded);
          auto decoder = parquet::MakeTypedDecoder<DType>(parquet::Encoding::DELTA_BINARY_PACKED);
          decoder->SetData(n, reinterpret_cast<const uint8_t*>(encoded.data()), encoded.size());
          std::vector<Word> actual(n);
          CHECK(decoder->Decode(actual.data(), n) == int(n) && actual == expected);
          Bytes selected;
          const auto contiguous_accepted = TryEncodeDelta(std::span(storage).subspan(offset), bits, selected);
          if (contiguous_accepted) {
            CHECK(selected.size() < n * sizeof(Word));
            decoder->SetData(n, reinterpret_cast<const uint8_t*>(selected.data()), selected.size());
            CHECK(decoder->Decode(actual.data(), n) == int(n) && actual == expected);
          }
          struct Cursor { std::span<const std::byte> bytes; } cursor{std::span(storage).subspan(offset)};
          auto read = +[](void* opaque, std::span<std::byte> output) {
            auto& cursor = *static_cast<Cursor*>(opaque);
            CHECK(output.size() <= cursor.bytes.size());
            std::memcpy(output.data(), cursor.bytes.data(), output.size());
            cursor.bytes = cursor.bytes.subspan(output.size());
          };
          Bytes streamed;
          const auto accepted = TryEncodeDelta(n, bits, &cursor, read, streamed);
          CHECK(accepted == contiguous_accepted);
          if (accepted) {
            CHECK(cursor.bytes.empty());
            decoder->SetData(n, reinterpret_cast<const uint8_t*>(streamed.data()), streamed.size());
            CHECK(decoder->Decode(actual.data(), n) == int(n) && actual == expected);
          }
        }
      }
    }
  };
  check.template operator()<parquet::Int32Type>();
  check.template operator()<parquet::Int64Type>();
  auto late_rejection = []<class Word>() {
    constexpr unsigned width = sizeof(Word) * 8, block = width == 32 ? 128 : 256;
    std::array<Word, 2 * block + 1> input;
    Word value = Word{1} << (width - 1);
    input[0] = value;
    for (unsigned i = 1; i <= block; ++i) {
      value += i % 2 ? Word{1} << (width - 1) : Word(-1);
      input[i] = value;
    }
    uint64_t noise = 1;
    for (unsigned i = block + 1; i < input.size(); ++i) {
      noise ^= noise << 13; noise ^= noise >> 7; noise ^= noise << 17;
      input[i] = Word(noise);
    }
    Bytes output;
    CHECK(TryEncodeDelta(std::as_bytes(std::span(input).first(block + 1)), width, output));
    CHECK(!TryEncodeDelta(std::as_bytes(std::span(input)), width, output));
  };
  late_rejection.template operator()<uint32_t>();
  late_rejection.template operator()<uint64_t>();
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 256);
  BudgetResource resource(budget);
  std::array<int64_t, 513> values;
  uint64_t noise = 1;
  for (auto& value : values) {
    noise ^= noise << 13; noise ^= noise >> 7; noise ^= noise << 17;
    value = std::bit_cast<int64_t>(noise);
  }
  {
    Bytes output(&resource);
    bool exhausted = false;
    try { EncodeDelta(std::as_bytes(std::span(values)), 64, output); }
    catch (const EngineError& e) { exhausted = e.code() == ErrorCode::ResourceLimit; }
    CHECK(exhausted && ledger->stats().working_live_bytes > 0);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
  // Noisy first blocks must fall back to PLAIN even with no scratch budget.
  auto tiny_budget = std::make_shared<QueryBudget>(ledger, 1);
  BudgetResource tiny_resource(tiny_budget);
  Bytes rejected(&tiny_resource);
  for (unsigned width : {32, 64}) {
    CHECK(!TryEncodeDelta(std::as_bytes(std::span(values)), width, rejected));
    CHECK(rejected.capacity() == 0 && ledger->stats().working_live_bytes == 0);
  }
}
void FloatPageEncoding(const std::filesystem::path& dir) {
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 8 << 20);
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  std::vector<Cell> values;
  for (int i = 0; i < 4096; ++i) values.push_back(i % 17 ? Cell(i) : Cell{});
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})}));
  const auto path = dir / "floats.parquet";
  for (auto type : {Type::Float32, Type::Float64}) {
    for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
      WriteParquet(query.Select({Col("x").Cast(type)}), path.string(),
                   {.compression=codec, .page_rows=1024, .overwrite=true});
      auto file = parquet::ParquetFileReader::OpenFile(path.string());
      auto pages = file->RowGroup(0)->GetColumnPageReader(0);
      for (int i = 0; i < 4; ++i) {
        auto page = pages->NextPage();
        CHECK(page && page->type() == parquet::PageType::DATA_PAGE_V2);
        CHECK(static_cast<const parquet::DataPageV2&>(*page).encoding() ==
              (codec == ParquetCompression::Zstd ? parquet::Encoding::BYTE_STREAM_SPLIT : parquet::Encoding::PLAIN));
      }
      CHECK(!pages->NextPage());
    }
  }
  std::filesystem::remove(path);
}
void AdaptiveEncoding(const std::filesystem::path& dir) {
  for (auto type : {Type::Int64, Type::Date32}) {
    const Schema schema{{{"x", type, true, {}}}, {}};
    std::vector<Cell> expected;
    for (int64_t i = 0; i < 513; ++i) expected.push_back(i - 256);
    uint64_t noise = 1;
    for (int i = 0; i < 513; ++i) {
      noise ^= noise << 13; noise ^= noise >> 7; noise ^= noise << 17;
      expected.push_back(type == Type::Int64 ? std::bit_cast<int64_t>(noise) :
                                             int64_t(std::bit_cast<int32_t>(uint32_t(noise))));
    }
    expected.resize(1539);
    auto runtime = MakeTestRuntime({1, 1, 32 << 20});
    Session session(runtime, 8 << 20);
    auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {expected}, 7, true)}));
    for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
      const auto path = dir / "adaptive.parquet";
      WriteParquet(query, path.string(), {.compression=codec, .row_group_rows=1539, .page_rows=513});
      auto file = parquet::ParquetFileReader::OpenFile(path.string());
      auto pages = file->RowGroup(0)->GetColumnPageReader(0);
      for (auto encoding : {parquet::Encoding::DELTA_BINARY_PACKED, parquet::Encoding::PLAIN,
                            parquet::Encoding::PLAIN}) {
        auto page = pages->NextPage();
        CHECK(page && page->type() == parquet::PageType::DATA_PAGE_V2);
        CHECK(static_cast<const parquet::DataPageV2&>(*page).encoding() == encoding);
      }
      CHECK(!pages->NextPage());
      auto encodings = file->metadata()->RowGroup(0)->ColumnChunk(0)->encodings();
      std::sort(encodings.begin(), encodings.end());
      CHECK((encodings == std::vector<parquet::Encoding::type>{parquet::Encoding::PLAIN,
          parquet::Encoding::RLE, parquet::Encoding::DELTA_BINARY_PACKED}));
      auto reader = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(path.string())), arrow::default_memory_pool()));
      auto array = Take(Take(reader->ReadTable())->CombineChunks())->column(0)->chunk(0);
      for (int64_t i = 0; i < 1539; ++i) {
        CHECK(array->IsNull(i) == !expected[i]);
        if (expected[i]) CHECK((type == Type::Int64 ? static_cast<const arrow::Int64Array&>(*array).Value(i) :
          int64_t(static_cast<const arrow::Date32Array&>(*array).Value(i))) == *expected[i]);
      }
      CHECK(Values(ScanParquet(session, path.string()).Collect(), 0) == expected);
      CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
      std::filesystem::remove(path);
    }
  }
}
void DictionaryFallback(const std::filesystem::path& dir) {
  const Schema schema{{{"x", Type::UInt16, false, {}}}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  // Three pages, with the other value in the second one. Because it comes after the first page, a dictionary has to save two
  // thirds of what a reader could copy, and with fewer rows it does not.
  uint16_t keys[24];
  std::ranges::fill(keys, uint16_t{7});
  keys[14] = 65535;
  auto data = MutableBuffer::Allocate(budget, sizeof(keys));
  std::memcpy(data.data(), keys, sizeof(keys));
  const std::array<Column, 1> columns{Column(std::move(data).Freeze())};
  auto table = Table::FromBatches(schema, {MakeBatch(budget, schema, std::size(keys), columns)});
  auto runtime = MakeTestRuntime({2, 1, 8 << 20});
  Session session(runtime, 2 << 20);
  const auto path = dir / "fallback.parquet";
  const auto flat = session.FromTable(table);
  using parquet::Encoding;
  // The dictionary of a flat column has the values of the whole row group. Inside a struct it has those of the first page:
  // a single one, with IDs of zero bits. A page with another value must still be noticed, and the next page can use the
  // dictionary again.
  const std::pair<Query, Encoding::type> cases[]{{flat, Encoding::RLE_DICTIONARY},
                                                {flat.Select({StructPack({{"x", Col("x")}}).Alias("s")}), Encoding::PLAIN}};
  for (const auto& [query, second] : cases) {
    WriteParquet(query, path.string(), {.compression=ParquetCompression::Uncompressed, .page_rows=8});
    {
      auto file = parquet::ParquetFileReader::OpenFile(path.string());
      auto pages = file->RowGroup(0)->GetColumnPageReader(0);
      CHECK(pages->NextPage()->type() == parquet::PageType::DICTIONARY_PAGE);
      for (auto expected : {Encoding::RLE_DICTIONARY, second, Encoding::RLE_DICTIONARY}) {
        auto page = pages->NextPage();
        CHECK(page && page->type() == parquet::PageType::DATA_PAGE_V2);
        CHECK(static_cast<const parquet::DataPageV2&>(*page).encoding() == expected);
      }
      CHECK(!pages->NextPage());
    }
    std::filesystem::remove(path);
  }
}
void ByteArraySizeStatistics(const std::filesystem::path& dir) {
  const Schema schema{{{"text", Type::Utf8}, {"raw", Type::Binary()}, {"number", Type::Int64}}};
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  const std::string wide(160, 'x'), other(160, 'y'), raw("\xff\0", 2);
  constexpr size_t group_rows = 256, rows = 3 * group_rows + 1;
  std::array<std::string, group_rows> labels, bytes;
  for (size_t i = 0; i < group_rows; ++i) {
    labels[i] = "étiquette " + std::to_string(1000 + i);
    bytes[i] = {static_cast<char>(i), '\0'};
  }
  const auto text = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue {
    if (i < group_rows) return i % 4 == 0 ? StringValue{} : StringValue(i % 2 ? wide : other);
    if (i < 2 * group_rows) return labels[i - group_rows];
    return i == rows - 1 ? StringValue("end") : StringValue{};
  });
  const auto binary = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue {
    if (i < group_rows) return i % 2 ? StringValue(raw) : StringValue{};
    if (i < 2 * group_rows) return bytes[i - group_rows];
    return i == rows - 1 ? StringValue(raw) : StringValue("");
  });
  auto numbers = FixtureBatch(Schema{{schema.fields[2]}}, {std::vector<Cell>(rows, 42)});
  const std::array<Column, 3> columns{text, binary, Columns(numbers)[0]};
  auto table = Table::FromBatches(schema, {MakeBatch(budget, schema, rows, columns)});
  auto runtime = MakeTestRuntime({4, 2, 128 << 20});
  Session session(runtime, 64 << 20);
  const ScanProjection projection{.outputs = {0, 1, 2}};
  constexpr int64_t expected[][2] = {{192 * 160, 128 * 2}, {256 * 15, 256 * 2}, {0, 0}, {3, 2}};
  for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Snappy,
                     ParquetCompression::Lz4Raw, ParquetCompression::Gzip, ParquetCompression::Zstd}) {
    const auto path = (dir / "byte-array.parquet").string();
    WriteParquet(session.FromTable(table), path,
                 {.compression=codec, .row_group_rows=group_rows, .page_rows=64});
    auto file = parquet::ParquetFileReader::OpenFile(path);
    auto metadata = file->metadata();
    CHECK(metadata->num_row_groups() == 4);
    for (int r = 0; r < 4; ++r) {
      auto group = metadata->RowGroup(r);
      auto indexes = file->GetPageIndexReader()->RowGroup(r);
      for (int c = 0; c < 3; ++c) {
        auto locations = indexes->GetOffsetIndex(c);
        auto bounds = indexes->GetColumnIndex(c);
        CHECK(locations && bounds && bounds->has_null_counts());
        const auto& pages = locations->page_locations();
        CHECK(pages.size() == (r == 3 ? 1 : 4) && bounds->null_pages().size() == pages.size());
        for (size_t i = 0; i < pages.size(); ++i) {
          CHECK(pages[i].first_row_index == int64_t(i * 64));
          CHECK(bounds->null_pages()[i] == (r == 2 && c == 0));
          if (r == 1 && c == 1) {
            CHECK(bounds->encoded_min_values()[i] == bytes[i * 64]);
            CHECK(bounds->encoded_max_values()[i] == bytes[i * 64 + 63]);
          }
        }
      }
      for (int c = 0; c < 2; ++c) {
        auto stats = group->ColumnChunk(c)->size_statistics();
        CHECK(stats && stats->unencoded_byte_array_data_bytes == expected[r][c]);
      }
      auto number_stats = group->ColumnChunk(2)->size_statistics();
      CHECK(!number_stats || !number_stats->unencoded_byte_array_data_bytes);
    }
    if (codec == ParquetCompression::Uncompressed) {
      const auto encoding = [&](int group, int column) {
        auto pages = file->RowGroup(group)->GetColumnPageReader(column);
        auto page = pages->NextPage();
        if (page->type() == parquet::PageType::DICTIONARY_PAGE) page = pages->NextPage();
        return static_cast<const parquet::DataPageV2&>(*page).encoding();
      };
      CHECK(encoding(0, 0) == parquet::Encoding::RLE_DICTIONARY);
      CHECK(encoding(1, 0) == parquet::Encoding::DELTA_BYTE_ARRAY);
      CHECK(encoding(1, 1) == parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY);
      CHECK(encoding(3, 1) == parquet::Encoding::PLAIN);
    }
    auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path), std::make_shared<MemoryLedger>());
    auto bound = plan->SinkBound(projection, 4, 2 * group_rows, 64 << 20);
    CHECK(bound && bound->variable_bytes == 35333 && bound->rows == rows);
    CHECK(!plan->SinkBound(projection, 4, 2 * group_rows, 32768));
    std::filesystem::remove(path);
  }
}

void RequiredPagesWithinBudget(const std::filesystem::path& dir) {
  if constexpr (std::endian::native != std::endian::little) return;
  for (auto type : {Type::Int64, Type::Date32}) {
    const Schema schema{{{"x", type, false, {}}}, {}};
    std::vector<Cell> expected;
    for (int64_t i = 0; i < 32771; ++i) expected.push_back(i - 16385);
    auto input = FixtureBatch(schema, {expected}, 5, true);
    auto runtime = MakeTestRuntime({1, 1, 16 << 20});
    Session writer(runtime, 128 << 10), reader(runtime, 2 << 20);
    auto query = writer.FromTable(Table::FromBatches(schema, {input}));
    for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
      const auto path = dir / "required-budget.parquet";
      // A page's decoded values exceed the working budget; its delta output
      // fits. The immutable input lease must suffice without a full-page copy.
      WriteParquet(query, path.string(), {.compression=codec, .row_group_rows=32771, .page_rows=32768});
      auto external = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(path.string())), arrow::default_memory_pool()));
      auto table = Take(Take(external->ReadTable())->CombineChunks());
      const auto& array = *table->column(0)->chunk(0);
      CHECK(table->num_rows() == 32771 && !table->field(0)->nullable());
      for (int64_t i = 0; i < 32771; ++i) {
        CHECK(!array.IsNull(i));
        CHECK((type == Type::Int64 ? static_cast<const arrow::Int64Array&>(array).Value(i) :
          int64_t(static_cast<const arrow::Date32Array&>(array).Value(i))) == *expected[i]);
      }
      CHECK(Values(ScanParquet(reader, path.string()).Collect()) == expected);
      CHECK(Values(Table::FromBatches(schema, {input})) == expected);
      CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
      std::filesystem::remove(path);
    }
  }
}
void NullablePagesWithinBudget(const std::filesystem::path& dir) {
  for (auto type : {Type::Int64, Type::Date32}) {
    const Schema schema{{{"x", type, true, {}}}, {}};
    std::vector<Cell> expected;
    for (int64_t i = 0; i < 32771; ++i)
      expected.push_back(i % 11 == 0 ? Cell{} : Cell{i - 16385});
    for (bool fragmented : {false, true}) {
      std::vector<Batch> batches;
      if (fragmented) {
        batches.push_back(FixtureBatch(schema, {std::vector<Cell>(expected.begin(), expected.begin() + 193)}, 5, true));
        batches.push_back(FixtureBatch(schema, {std::vector<Cell>(expected.begin() + 193, expected.end())}, 3, true));
      } else {
        batches.push_back(FixtureBatch(schema, {expected}, 5, true));
      }
      auto runtime = MakeTestRuntime({1, 1, 16 << 20});
      Session writer(runtime, 128 << 10), reader(runtime, 2 << 20);
      auto query = writer.FromTable(Table::FromBatches(schema, batches));
      for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
        const auto path = dir / "nullable-budget.parquet";
        try {
          WriteParquet(query, path.string(), {.compression=codec, .row_group_rows=32771, .page_rows=32768},
                       {.memory_limit=codec == ParquetCompression::Zstd ? 256U << 10 : 128U << 10});
        } catch (...) {
          std::fprintf(stderr, "nullable budget case: width=%d fragmented=%d codec=%d\n",
                       type == Type::Int64 ? 64 : 32, fragmented, int(codec));
          throw;
        }
        auto external = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(path.string())), arrow::default_memory_pool()));
        auto table = Take(Take(external->ReadTable())->CombineChunks());
        const auto& array = *table->column(0)->chunk(0);
        CHECK(table->num_rows() == 32771 && table->field(0)->nullable());
        for (int64_t i = 0; i < 32771; ++i) {
          CHECK(array.IsNull(i) == !expected[i]);
          if (expected[i]) CHECK((type == Type::Int64 ? static_cast<const arrow::Int64Array&>(array).Value(i) :
            int64_t(static_cast<const arrow::Date32Array&>(array).Value(i))) == *expected[i]);
        }
        CHECK(Values(ScanParquet(reader, path.string()).Collect()) == expected);
        CHECK(Values(Table::FromBatches(schema, batches)) == expected);
        CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
        std::filesystem::remove(path);
      }
    }
  }
}
void StreamedLateFallback(const std::filesystem::path& dir) {
  for (auto type : {Type::Int64, Type::Date32}) {
    const Schema schema{{{"x", type, true, {}}}, {}};
    const unsigned width = type == Type::Int64 ? 64 : 32;
    const unsigned block = width == 64 ? 256 : 128;
    const uint64_t mask = width == 64 ? UINT64_MAX : UINT32_MAX;
    uint64_t value = uint64_t{1} << (width - 1), noise = 1;
    std::vector<Cell> expected;
    for (unsigned i = 0; i <= 2 * block; ++i) {
      if (i && i <= block) value = (value + (i % 2 ? uint64_t{1} << (width - 1) : mask)) & mask;
      if (i > block) { noise ^= noise << 13; noise ^= noise >> 7; noise ^= noise << 17; value = noise & mask; }
      if (i % 7 == 0) expected.push_back({});
      expected.push_back(width == 64 ? std::bit_cast<int64_t>(value) :
                                      int64_t(std::bit_cast<int32_t>(uint32_t(value))));
    }
    std::vector<Batch> batches{
      FixtureBatch(schema, {std::vector<Cell>(expected.begin(), expected.begin() + 173)}, 7, true),
      FixtureBatch(schema, {std::vector<Cell>(expected.begin() + 173, expected.end())}, 3, true)};
    auto runtime = MakeTestRuntime({1, 1, 16 << 20});
    Session session(runtime, 4 << 20);
    for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
      const auto path = dir / "streamed-late-fallback.parquet";
      WriteParquet(session.FromTable(Table::FromBatches(schema, batches)), path.string(),
                   {.compression=codec, .row_group_rows=static_cast<uint32_t>(expected.size()),
                    .page_rows=static_cast<uint32_t>(expected.size())});
      auto file = parquet::ParquetFileReader::OpenFile(path.string());
      auto page = file->RowGroup(0)->GetColumnPageReader(0)->NextPage();
      CHECK(page && static_cast<const parquet::DataPageV2&>(*page).encoding() == parquet::Encoding::PLAIN);
      auto external = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(path.string())), arrow::default_memory_pool()));
      auto array = Take(Take(external->ReadTable())->CombineChunks())->column(0)->chunk(0);
      for (std::size_t i = 0; i < expected.size(); ++i) {
        CHECK(array->IsNull(i) == !expected[i]);
        if (expected[i]) CHECK((type == Type::Int64 ? static_cast<const arrow::Int64Array&>(*array).Value(i) :
          int64_t(static_cast<const arrow::Date32Array&>(*array).Value(i))) == *expected[i]);
      }
      CHECK(Values(ScanParquet(session, path.string()).Collect()) == expected);
      CHECK(Values(Table::FromBatches(schema, batches)) == expected);
      CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
      std::filesystem::remove(path);
    }
  }
}
Executor* observed_cpu = nullptr;
std::unique_ptr<Executor> ObserveCpu(std::size_t count) {
  auto pool = MakeTestExecutor(count); observed_cpu = pool.get(); return pool;
}
struct WriteObservation {
  std::latch entered{1}, release{1};
  std::thread::id caller = std::this_thread::get_id();
  std::atomic<int> writes{0}, finishes{0}, cancels{0};
  int fail = 0;
};
// Only the filesystem boundary is controlled; encoding, scheduling and the
// temporary-file protocol run unchanged.
class ControlledFile : public WriteFile {
 public:
  ControlledFile(std::shared_ptr<WriteFile> file, WriteObservation& observed)
      : file_(std::move(file)), observed_(observed) {}
  void Write(std::span<const std::byte> bytes) override {
    CHECK(!observed_cpu->IsWorker() && std::this_thread::get_id() != observed_.caller);
    file_->Write(bytes);
    if (++observed_.writes == 2) {
      observed_.entered.count_down(); observed_.release.wait();
      if (observed_.fail == 1) throw EngineError(ErrorCode::IO, "controlled write failure");
    }
  }
  void Finish() override {
    CHECK(!observed_cpu->IsWorker() && std::this_thread::get_id() != observed_.caller);
    ++observed_.finishes;
    if (observed_.fail == 2) throw EngineError(ErrorCode::IO, "controlled close failure");
    file_->Finish();
  }
  void RequestCancel() noexcept override { ++observed_.cancels; file_->RequestCancel(); }
 private:
  std::shared_ptr<WriteFile> file_;
  WriteObservation& observed_;
};
void SlowAndFailedWrites(const std::filesystem::path& dir, std::size_t workers) {
  auto runtime = RuntimeAccess::Make({workers, 1, 8 << 20}, ObserveCpu);
  Session session(runtime, 2 << 20);
  const Schema schema{{{"x", Type::Int64, false, {}}, {"nulls", Type::Int64, true, {}}, {"y", Type::Int64, false, {}}}, {}};
  auto batch = FixtureBatch(schema, {std::vector<Cell>(32768, 17), std::vector<Cell>(32768), std::vector<Cell>(32768, -29)});
  auto query = session.FromTable(Table::FromBatches(schema, std::vector<Batch>(16, batch)));
  auto short_query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{7}, {Cell{}}, {9}})}));
  for (int mode = 0; mode < 4; ++mode) {
    const auto path = dir / "controlled.parquet";
    WriteObservation observed; observed.fail = mode == 2 ? 1 : mode == 3 ? 2 : 0;
    auto operation = StartWrite(query,
        std::make_shared<ControlledFile>(OpenWriteFile(path.string(), false), observed),
        {.compression=ParquetCompression::Uncompressed, .row_group_rows=8192, .page_rows=1024},
        {.max_contexts=workers});
    observed.entered.wait();
    observed_cpu->Drain(); // A blocked write must leave the CPU pool idle.
    CHECK(observed.writes == 2 && !operation.WaitFor(0ms));
    CHECK(!std::filesystem::exists(path));
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes > 0 && stats.working_live_bytes < (2 << 20) && stats.held_bytes == 0);
    CHECK(Values(short_query.Collect()) == (std::vector<Cell>{7}));
    if (mode == 1) { session.Cancel(); CHECK(!operation.WaitFor(0ms)); }
    observed.release.count_down();
    bool failed = false;
    try { operation.Finish(); }
    catch (const EngineError& e) {
      CHECK(e.code() == (mode == 1 ? ErrorCode::Cancelled : ErrorCode::IO));
      if (mode >= 2) CHECK(std::string(e.what()) == (mode == 2 ? "controlled write failure" : "controlled close failure"));
      failed = true;
    }
    CHECK(failed == (mode != 0));
    CHECK(observed.finishes == (mode == 0 || mode == 3 ? 1 : 0));
    CHECK(observed.cancels == (mode != 0 ? 1 : 0));
    if (!mode) {
      CHECK(parquet::ParquetFileReader::OpenFile(path.string())->metadata()->num_rows() == 524288);
      std::filesystem::remove(path);
    } else CHECK(!std::filesystem::exists(path));
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    CHECK(std::filesystem::is_empty(dir));
  }
}
// An invalid value in group two must be found before ordered I/O completes
// group one. A Table is a finite producer with known projection storage.
void EncodeAcrossBlockedWrite(const std::filesystem::path& dir) {
  const Schema schema{{{"amount", Type::Decimal128(9, 0), false, {}},
                       {"x", Type::Int64, false, {}}}, {}};
  WriteObservation observed;
  auto input = Table::FromBatches(schema, {FixtureBatch(schema, {{3, 4}, {1, 2}}),
                                           FixtureBatch(schema, {{7, 1000000000}, {5, 6}})});
  auto runtime = RuntimeAccess::Make({4, 2, 128 << 20}, ObserveCpu);
  Session session(runtime, 64 << 20);
  const auto path = dir / "overlap.parquet";
  std::ofstream(path) << "original";
  auto operation = StartWrite(session.FromTable(input),
      std::make_shared<ControlledFile>(OpenWriteFile(path.string(), true), observed),
      {.row_group_rows=2, .page_rows=2}, {.max_contexts=4});
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (!observed.cancels && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(1ms);
  const bool encoded_while_blocked = observed.cancels.load() != 0;
  observed.release.count_down();
  bool rejected = false;
  try { operation.Finish(); }
  catch (const EngineError& error) {
    rejected = error.code() == ErrorCode::Invalid;
  }
  CHECK(rejected && encoded_while_blocked && observed.finishes == 0);
  std::string contents;
  std::ifstream(path) >> contents;
  CHECK(contents == "original" && std::filesystem::remove(path) && std::filesystem::is_empty(dir));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}
// While the file takes nothing, a write goes on with its source, but not without end: small rows wait in as many row groups as the
// writer has places for, and large ones only as long as there is memory for them. All steps run on this thread, and the writes to the
// file are kept back, so there is an exact moment at which nothing else can go on.
void ABlockedFileStopsTheSource(const std::filesystem::path& dir) {
  constexpr size_t kGroup = 256, kBatch = 16, kBatches = 400;
  class Source final : public BatchSource {
   public:
    explicit Source(size_t width) {
      auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
      auto batch = [&](size_t predicate_width) {
        const std::string predicate(predicate_width, 'A'), value(width, 'a');
        std::array<Column, 2> columns{
            MakeStrings(budget, kBatch, 4, [&](size_t) { return StringValue(predicate); }),
            MakeStrings(budget, kBatch, 4, [&](size_t) { return StringValue(value); })};
        return MakeBatch(budget, schema_, kBatch, columns);
      };
      batches_.assign(kBatches, batch(2));
      // The filter reads 16 MiB of this one. The writer never sees them, as it gets only the two short texts.
      batches_[10] = batch(1 << 20);
    }
    const Schema& schema() const override { return schema_; }
    std::optional<Batch> Next() override {
      if (taken == batches_.size()) return {};
      return batches_[taken++];
    }
    void RequestCancel() noexcept override {}
    size_t taken = 0;
   private:
    Schema schema_{{{"predicate", Type::Utf8}, {"value", Type::Utf8}}};
    std::vector<Batch> batches_;
  };
  constexpr uint64_t kLimit = 17 << 20;
  constexpr size_t kWorkers = 4;
  // For four encoders and two columns the writer has ten places. A group of the large rows has 1.5 MiB in both columns, and a second
  // one begins only if six times the bytes of both are free.
  struct Case { size_t width, groups; };
  for (const auto [width, groups] : {Case{1, 10}, Case{3000, 1}}) {
    for (uint64_t seed = 0; seed < 10; ++seed) {
      auto [runtime, order] = ChosenOrder::Make({kWorkers, 1, 64 << 20}, ChosenOrder::Calls::AreSteps);
      Session session(runtime, kLimit);
      order->Seed(seed);
      order->LetSomeWait(seed % 2 ? 8 : 1);
      order->HoldIo();
      auto source = std::make_shared<Source>(width);
      auto query = session.FromSource(source)
          .Filter(Col("predicate").Lower().ByteLength().Greater(Lit(int64_t(0))))
          .Select({Col("value").Upper().Alias("a"), Col("value").Upper().Alias("b")});
      const auto path = dir / "blocked-file.parquet";
      auto operation = StartWrite(query, OpenWriteFile(path.string(), false),
          {.compression=ParquetCompression::Uncompressed, .row_group_rows=kGroup, .page_rows=32}, {});
      order->RunAll();
      // The write that the file does not take has the groups that were ready when it began, so at most as many again. And each worker
      // can have one more batch.
      const auto waiting = groups * kGroup / kBatch;
      CHECK(source->taken >= waiting && source->taken <= 2 * waiting + kWorkers);
      CHECK(order->LetIoGo() > 0);
      do order->RunAll(); while (order->LetIoGo());
      operation.Finish();
      CHECK(source->taken == kBatches && runtime->stats().peak_working_bytes <= kLimit);
      CHECK(parquet::ParquetFileReader::OpenFile(path.string())->metadata()->num_rows() == int64_t(kBatches * kBatch));
      std::filesystem::remove(path);
    }
  }
}
void WideColumns(const std::filesystem::path& dir) {
  Schema schema;
  std::vector<std::vector<Cell>> expected(9);
  for (int c = 0; c < 9; ++c) {
    schema.fields.push_back({"c" + std::to_string(c), Type::Int64, c % 3 != 0, {}});
    for (uint64_t r = 0; r < 65539; ++r) {
      if (c == 8 || (c % 3 && r % (c + 2) == 0)) expected[c].push_back({});
      else if (c == 3) expected[c].push_back(42);
      else if (c == 6) expected[c].push_back(r % 2 ? INT64_MAX : INT64_MIN);
      else expected[c].push_back(static_cast<int64_t>((r * 0x9e3779b97f4a7c15ULL) ^ c));
    }
  }
  std::vector<Batch> batches;
  for (std::size_t first = 0; first < 65539; first += 2047) {
    std::vector<std::vector<Cell>> values;
    for (const auto& column : expected)
      values.emplace_back(column.begin() + first, column.begin() + std::min<std::size_t>(first + 2047, 65539));
    batches.push_back(FixtureBatch(schema, values, 5, true));
  }
  auto runtime = MakeTestRuntime({4, 1, 32 << 20});
  Session session(runtime, 8 << 20);
  const auto path = dir / "wide.parquet";
  WriteParquet(session.FromTable(Table::FromBatches(schema, batches)), path.string(),
      {.row_group_rows=8191, .page_rows=257}, {.max_contexts=3});
  auto reader = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(path.string())), arrow::default_memory_pool()));
  auto table = Take(Take(reader->ReadTable())->CombineChunks());
  CHECK(table->num_rows() == 65539 && table->num_columns() == 9);
  auto ours = ScanParquet(session, path.string()).Collect();
  for (int c = 0; c < 9; ++c) {
    const auto& column = static_cast<const arrow::Int64Array&>(*table->column(c)->chunk(0));
    CHECK(table->field(c)->name() == schema.fields[c].name && table->field(c)->nullable() == schema.fields[c].nullable);
    for (int64_t r = 0; r < 65539; ++r) {
      CHECK(column.IsNull(r) == !expected[c][r].has_value());
      if (expected[c][r]) CHECK(column.Value(r) == *expected[c][r]);
    }
    CHECK(Values(ours, c) == expected[c]);
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  std::filesystem::remove(path);
}
void BudgetedCodecAndFooter(const std::filesystem::path& dir) {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 128 << 10);
  std::vector<Cell> values;
  uint64_t noise = 1;
  for (int i = 0; i < 2048; ++i) {
    noise ^= noise << 13; noise ^= noise >> 7; noise ^= noise << 17;
    values.push_back(std::bit_cast<int64_t>(noise));
  }
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})}));
  const auto path = dir / "budgeted.parquet";
  WriteParquet(query, path.string(), {.compression=ParquetCompression::Uncompressed, .row_group_rows=2048, .page_rows=2048});
  CHECK(parquet::ParquetFileReader::OpenFile(path.string())->metadata()->num_rows() == 2048);
  std::filesystem::remove(path);
  // Identical input/page sizes fit without the codec; its real custom allocator
  // must report the query budget error through the noexcept C callback.
  bool exhausted = false;
  try { WriteParquet(query, path.string(), {.row_group_rows=2048, .page_rows=2048}); }
  catch (const EngineError& e) { exhausted = e.code() == ErrorCode::ResourceLimit; }
  CHECK(exhausted && std::filesystem::is_empty(dir));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);

  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4096);
  BudgetResource resource(budget);
  {
    ByteBuffer footer(&resource);
    const std::vector<int64_t> rows(1000, 1);
    const std::vector<ColumnSummary> columns(1000, {4, 32, 32});
    exhausted = false;
    try { AppendFooter(footer, schema, ParquetCompression::Uncompressed, rows, columns); }
    catch (const EngineError& e) { exhausted = e.code() == ErrorCode::ResourceLimit; }
    CHECK(exhausted && ledger->stats().working_live_bytes > 0);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}
void ValidityGroups(const std::filesystem::path& dir) {
  const Schema schema{{{"integer", Type::Int64, true, {}}, {"day", Type::Date32, true, {}},
                       {"decimal", Type::Decimal128(18, 2), true, {}}, {"all", Type::Int64, true, {}}}, {}};
  std::vector<Cell> expected;
  for (unsigned mask = 0; mask < 256; ++mask)
    for (unsigned lane = 0; lane < 8; ++lane)
      expected.push_back(mask & (1U << lane) ? Cell(int64_t(mask) * 8 + lane - 1024) : Cell{});
  expected.insert(expected.end(), {Cell(-11), Cell{}, Cell(23)});
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  auto runtime = MakeTestRuntime({4, 1, 32 << 20});
  Session session(runtime, 8 << 20);
  for (std::size_t offset = 0; offset < 8; ++offset) {
    std::vector<Batch> batches;
    // Different source/page boundaries exercise partial destination bytes and
    // exact-size input bitmaps, including a nullable column without a bitmap.
    for (std::size_t first = 0; first < expected.size(); first += 131) {
      const auto end = std::min(first + 131, expected.size());
      std::vector<Cell> values(expected.begin() + first, expected.begin() + end);
      auto batch = FixtureBatch(schema, {values, values, values, std::vector<Cell>(end - first, -31)}, offset, true);
      std::vector<Column> columns(Columns(batch).begin(), Columns(batch).end());
      columns[3].validity = {};
      batches.push_back(MakeBatch(budget, schema, end - first, columns));
    }
    auto query = session.FromTable(Table::FromBatches(schema, batches));
    for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
      for (uint32_t page_rows : {uint32_t{8}, uint32_t{17}, uint32_t{257}}) {
        const auto path = dir / "validity.parquet";
        WriteParquet(query, path.string(), {.compression=codec, .row_group_rows=1003, .page_rows=page_rows},
                     {.max_contexts=3});
        auto reader = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(path.string())),
                                                  arrow::default_memory_pool()));
        auto table = Take(Take(reader->ReadTable())->CombineChunks());
        CHECK(table->num_rows() == 2051 && table->num_columns() == 4);
        for (int column = 0; column < 4; ++column) {
          const auto& array = *table->column(column)->chunk(0);
          for (int64_t row = 0; row < table->num_rows(); ++row) {
            const auto value = column == 3 ? Cell(-31) : expected[row];
            CHECK(array.IsNull(row) == !value.has_value());
            if (!value) continue;
            if (column == 1) CHECK(static_cast<const arrow::Date32Array&>(array).Value(row) == *value);
            else if (column == 2) {
              const auto* bytes = static_cast<const arrow::Decimal128Array&>(array).GetValue(row);
              CHECK(arrow::Decimal128(bytes) == arrow::Decimal128(*value));
            } else CHECK(static_cast<const arrow::Int64Array&>(array).Value(row) == *value);
          }
        }
        std::filesystem::remove(path);
        CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
      }
    }
  }
}
void CompactDecimalTranscode(const std::filesystem::path& dir) {
  arrow::Decimal128Builder builder(arrow::decimal128(9, 2));
  for (int64_t row = 0; row < 65539; ++row) {
    const auto status = builder.Append(arrow::Decimal128(row - 32769));
    CHECK(status.ok());
  }
  auto values = Take(builder.Finish());
  auto source = arrow::Table::Make(arrow::schema({arrow::field("x", values->type(), false)}), {values});
  const auto input = dir / "narrow-input.parquet", output = dir / "narrow-output.parquet";
  auto file = Take(arrow::io::FileOutputStream::Open(input.string()));
  auto properties = parquet::WriterProperties::Builder().disable_dictionary()->disable_statistics()
      ->enable_store_decimal_as_integer()->max_rows_per_page(8192)->data_pagesize(32768)->build();
  CHECK(parquet::arrow::WriteTable(*source, arrow::default_memory_pool(), file, 32768, properties).ok());
  CHECK(file->Close().ok());
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 384 << 10);
  bool fits = false;
  try {
    WriteParquet(ScanParquet(session, input.string()), output.string(),
                 {.compression=ParquetCompression::Uncompressed, .row_group_rows=32768, .page_rows=8192},
                 {.max_contexts=1});
    fits = true;
  } catch (const EngineError& error) { if (error.code() != ErrorCode::ResourceLimit) throw; }
  CHECK(fits);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  auto reader = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(output.string())),
                                             arrow::default_memory_pool()));
  CHECK(Take(reader->ReadTable())->Equals(*source));
  std::filesystem::remove(input); std::filesystem::remove(output);
}
void SelectedDecimalTranscode(const std::filesystem::path& dir) {
  for (int precision : {9, 18, 19}) {
    const auto type = arrow::decimal128(precision, 2);
    for (bool nullable : {false, true}) {
      arrow::Decimal128Builder amounts(type);
      arrow::Int64Builder keys;
      std::vector<Cell> expected;
      for (int64_t row = 0; row < 1033; ++row) {
        const bool valid = !nullable || (row % 7 && (row < 257 || row >= 514));
        CHECK(keys.Append(row - 516).ok());
        if (valid) CHECK(amounts.Append(arrow::Decimal128(row - 516)).ok());
        else CHECK(amounts.AppendNull().ok());
        expected.push_back(valid ? Cell(row - 516) : Cell{});
      }
      auto source = arrow::Table::Make(arrow::schema({arrow::field("x", type, nullable),
          arrow::field("key", arrow::int64(), false)}), {Take(amounts.Finish()), Take(keys.Finish())});
      const auto input = dir / "selected-decimal-input.parquet";
      const auto output = dir / "selected-decimal-output.parquet";
      for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
        auto file = Take(arrow::io::FileOutputStream::Open(input.string()));
        auto properties = parquet::WriterProperties::Builder().disable_dictionary()->disable_statistics()
            ->enable_store_decimal_as_integer()->max_rows_per_page(257)->write_batch_size(257)
            ->compression(codec == ParquetCompression::Zstd ? parquet::Compression::ZSTD :
                                                             parquet::Compression::UNCOMPRESSED)->build();
        CHECK(parquet::arrow::WriteTable(*source, arrow::default_memory_pool(), file, 519, properties).ok());
        CHECK(file->Close().ok());
        for (std::size_t workers : {1, 4}) {
          auto runtime = MakeTestRuntime({workers, 1, 32 << 20});
          Session session(runtime, 8 << 20);
          for (int mode = 0; mode < 3; ++mode) {
            auto query = ScanParquet(session, input.string());
            // Exercise both a predicate column gathered by Hydrate and an output-only column.
            query = query.Filter(mode == 0 ? Col("x").Less(LitDecimal("0.00")) :
                                            Col("key").Less(Lit(int64_t{0})));
            query = query.Select({mode == 2 ? Col("x").Add(LitDecimal("0.01")).Alias("amount") :
                                             Col("x").Alias("amount")});
            std::vector<Cell> selected;
            for (std::size_t row = 0; row < 516; ++row) {
              if (mode == 0 && !expected[row]) continue;
              selected.push_back(expected[row] ? Cell(*expected[row] + (mode == 2)) : Cell{});
            }
            WriteParquet(query, output.string(),
                         {.compression=codec, .row_group_rows=263, .page_rows=67}, {.max_contexts=workers});
            auto reader = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(output.string())),
                                                       arrow::default_memory_pool()));
            auto external = Take(Take(reader->ReadTable())->CombineChunks());
            CHECK(external->num_rows() == static_cast<int64_t>(selected.size()));
            CHECK(external->field(0)->name() == "amount");
            const auto& array = static_cast<const arrow::Decimal128Array&>(*external->column(0)->chunk(0));
            for (std::size_t row = 0; row < selected.size(); ++row) {
              CHECK(array.IsNull(row) == !selected[row]);
              if (selected[row]) CHECK(arrow::Decimal128(array.GetValue(row)) == arrow::Decimal128(*selected[row]));
            }
            CHECK(Values(query.Collect({.max_contexts=workers})) == selected);
            auto stream = query.Stream({.max_contexts=workers});
            std::vector<Batch> retained;
            std::size_t seen = 0;
            while (auto batch = stream.Next()) {
              ArrowSchema schema{}; ArrowArray values{};
              ExportArray(*batch, &schema, &values);
              CHECK(values.n_children == 1);
              const auto& column = Columns(*batch)[0];
              CHECK(column.value_width == 0);
              // Read through the public Arrow C Data pointer using its required 16-byte stride.
              const auto* child = values.children[0];
              for (int64_t row = 0; row < child->length; ++row) {
                const auto index = child->offset + row;
                const auto* valid = static_cast<const uint8_t*>(child->buffers[0]);
                const bool present = !valid || (valid[index / 8] & (1 << (index % 8)));
                CHECK(seen < selected.size() && present == selected[seen].has_value());
                if (present) {
                  __int128_t value;
                  std::memcpy(&value, static_cast<const std::byte*>(child->buffers[1]) + 16 * index, 16);
                  CHECK(value == *selected[seen]);
                }
                ++seen;
              }
              schema.release(&schema); values.release(&values);
              retained.push_back(std::move(*batch));
            }
            CHECK(Values(Table::FromBatches(stream.schema(), retained)) == selected);
            std::filesystem::remove(output);
          }
          CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
        }
        std::filesystem::remove(input);
      }
    }
  }
}
void CompactDecimalRejection(const std::filesystem::path& dir) {
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 4 << 20);
  for (int precision : {9, 18}) {
    const auto limit = precision == 9 ? int64_t{1000000000} : int64_t{1000000000000000000};
    for (bool nullable : {false, true}) {
      const Schema schema{{{"amount", Type::Decimal128(precision, 2), nullable, {}}}, {}};
      for (int64_t invalid : {limit, -limit, INT64_MAX, INT64_MIN}) {
        auto input = FixtureBatch(schema, {{7, invalid}}, 5, true);
        const auto path = dir / "invalid-decimal.parquet";
        bool rejected = false;
        try { WriteParquet(session.FromTable(Table::FromBatches(schema, {input})), path.string()); }
        catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
        CHECK(rejected && !std::filesystem::exists(path));
        CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
      }
    }
  }
}
void CompactDecimalPages(const std::filesystem::path& dir) {
  struct Case { int precision; int64_t maximum; parquet::Type::type physical; };
  const Case cases[]{
      {1, 9, parquet::Type::INT32}, {9, 999999999, parquet::Type::INT32},
      {10, 9999999999, parquet::Type::INT64}, {18, 999999999999999999, parquet::Type::INT64},
      {19, INT64_MAX, parquet::Type::FIXED_LEN_BYTE_ARRAY},
      {38, INT64_MAX, parquet::Type::FIXED_LEN_BYTE_ARRAY}};
  for (std::size_t workers : {1, 4}) {
    auto runtime = MakeTestRuntime({workers, 1, 32 << 20});
    Session session(runtime, 8 << 20);
    for (const auto& item : cases) {
      const auto type = Type::Decimal128(item.precision, std::min(2, item.precision));
      for (bool nullable : {false, true}) {
        const Schema schema{{{"amount", type, nullable, {}}}, {}};
        std::vector<Cell> expected;
        const int64_t values[]{-item.maximum, item.maximum, 0, -1, 1};
        for (int row = 0; row < 1033; ++row)
          expected.push_back(nullable && (row % 7 == 0 || (row >= 514 && row < 771))
                                 ? Cell{} : Cell(values[row % 5]));
        std::vector<Batch> batches;
        for (std::size_t first = 0; first < expected.size(); first += 131) {
          const auto end = std::min(first + 131, expected.size());
          batches.push_back(FixtureBatch(schema, {{expected.begin() + first, expected.begin() + end}},
                                         first % 8, true));
        }
        auto query = session.FromTable(Table::FromBatches(schema, batches));
        for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
          const auto path = dir / "compact-decimal.parquet";
          WriteParquet(query, path.string(), {.compression=codec, .row_group_rows=1031, .page_rows=257},
                       {.max_contexts=workers});
          auto file = parquet::ParquetFileReader::OpenFile(path.string());
          const auto* column = file->metadata()->schema()->Column(0);
          CHECK(column->physical_type() == item.physical);
          CHECK(column->type_precision() == item.precision && column->type_scale() == type.scale());
          CHECK(column->max_definition_level() == nullable);
          if (item.precision > 18) CHECK(column->type_length() == 16);
          for (int group = 0; group < 2; ++group)
            CHECK(file->metadata()->RowGroup(group)->ColumnChunk(0)->type() == item.physical);
          auto reader = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(path.string())),
                                                     arrow::default_memory_pool()));
          auto table = Take(Take(reader->ReadTable())->CombineChunks());
          CHECK(table->num_rows() == 1033);
          CHECK(table->schema()->field(0)->type()->Equals(arrow::decimal128(item.precision, type.scale())));
          const auto& array = static_cast<const arrow::Decimal128Array&>(*table->column(0)->chunk(0));
          for (int row = 0; row < 1033; ++row) {
            CHECK(array.IsNull(row) == !expected[row]);
            if (expected[row]) CHECK(arrow::Decimal128(array.GetValue(row)) == arrow::Decimal128(*expected[row]));
          }
          CHECK(Values(ScanParquet(session, path.string()).Collect()) == expected);
          const auto copy = dir / "compact-decimal-copy.parquet";
          WriteParquet(ScanParquet(session, path.string()), copy.string(),
                       {.compression=codec, .row_group_rows=1031, .page_rows=257}, {.max_contexts=workers});
          CHECK(Values(ScanParquet(session, copy.string()).Collect()) == expected);
          CHECK(Values(Table::FromBatches(schema, batches)) == expected);
          std::filesystem::remove(path); std::filesystem::remove(copy);
          CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
        }
      }
    }
  }
}
void RowGroupOrder(const std::filesystem::path& dir) {
  const Schema schema{{{"amount", Type::Decimal128(18, 2), true, {}}, {"day", Type::Date32, false, {}}}, {}};
  std::vector<Cell> amounts, days;
  for (int64_t row = 0; row < 40003; ++row) {
    amounts.push_back(row % 13 && (row < 4093 || row >= 8186) ? Cell(-row * 12345) : Cell{});
    days.push_back(row - 20000);
  }
  std::vector<Batch> batches;
  for (std::size_t first = 0; first < amounts.size(); first += 3333) {
    const auto end = std::min(first + 3333, amounts.size());
    batches.push_back(FixtureBatch(schema, {{amounts.begin()+first, amounts.begin()+end},
                                           {days.begin()+first, days.begin()+end}}, first % 8, true));
  }
  auto runtime = MakeTestRuntime({4, 1, 32 << 20});
  Session session(runtime, 8 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, batches));
  for (int columns : {1, 2}) {
    auto output = columns == 1 ? query.Select({Col("amount")}) : query;
    for (std::size_t contexts : {1, 2, 3, 4}) {
      for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
        const auto path = dir / "row-groups.parquet";
        WriteParquet(output, path.string(), {.compression=codec, .row_group_rows=4093, .page_rows=257},
                     {.max_contexts=contexts});
        auto reader = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(path.string())),
                                                  arrow::default_memory_pool()));
        auto table = Take(Take(reader->ReadTable())->CombineChunks());
        CHECK(table->num_rows() == 40003 && table->num_columns() == columns);
        const auto& amount = static_cast<const arrow::Decimal128Array&>(*table->column(0)->chunk(0));
        for (int64_t row = 0; row < table->num_rows(); ++row) {
          CHECK(amount.IsNull(row) == !amounts[row].has_value());
          if (amounts[row]) CHECK(arrow::Decimal128(amount.GetValue(row)) == arrow::Decimal128(*amounts[row]));
          if (columns == 2) {
            const auto& day = static_cast<const arrow::Date32Array&>(*table->column(1)->chunk(0));
            CHECK(!day.IsNull(row) && day.Value(row) == *days[row]);
          }
        }
        CHECK(parquet::ParquetFileReader::OpenFile(path.string())->metadata()->num_row_groups() == 10);
        std::filesystem::remove(path);
        CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
      }
    }
  }
}
int main() {
  RUN(EncodedByteOwnership());
  RUN(DeltaEncoding());
  char pattern[] = "quixote-parquet-write-XXXXXX"; CHECK(mkdtemp(pattern));
  const std::filesystem::path dir(pattern);
  struct Cleanup { std::filesystem::path p; ~Cleanup() { std::filesystem::remove_all(p); } } cleanup{dir};
  RUN(WriteSegments(dir));
  RUN(DictionaryFallback(dir));
  RUN(ByteArraySizeStatistics(dir));
  RUN(ABlockedFileStopsTheSource(dir));
  RUN(EncodeAcrossBlockedWrite(dir));
  RUN(CompactDecimalTranscode(dir));
  RUN(SelectedDecimalTranscode(dir));
  RUN(FloatPageEncoding(dir));
  RUN(AdaptiveEncoding(dir));
  RUN(RequiredPagesWithinBudget(dir));
  RUN(NullablePagesWithinBudget(dir));
  RUN(StreamedLateFallback(dir));
  RUN(SlowAndFailedWrites(dir, 1));
  RUN(SlowAndFailedWrites(dir, 4));
  RUN(WideColumns(dir));
  RUN(BudgetedCodecAndFooter(dir));
  RUN(ValidityGroups(dir));
  RUN(CompactDecimalRejection(dir));
  RUN(CompactDecimalPages(dir));
  RUN(RowGroupOrder(dir));
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, true, {}},
                        {"nulls", Type::Int64, true, {}}}, {}};
  std::vector<Cell> k, v, nulls;
  for (int64_t row = 0; row < 40003; ++row) {
    k.push_back(row); v.push_back(row % 7 ? Cell(-row) : Cell{}); nulls.push_back({});
  }
  std::vector<Batch> batches;
  for (std::size_t begin = 0; begin < k.size(); begin += 3333) {
    auto end = std::min(begin + 3333, k.size());
    batches.push_back(FixtureBatch(schema,
        {{k.begin()+begin,k.begin()+end},{v.begin()+begin,v.begin()+end},{nulls.begin()+begin,nulls.begin()+end}}, 5, true));
  }
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, batches));
  for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
    const auto path = dir / (codec == ParquetCompression::Zstd ? "zstd.parquet" : "plain.parquet");
    WriteParquet(query, path.string(), {.compression=codec, .row_group_rows=8191, .page_rows=257}, {.max_contexts=1});
    auto reader = Take(parquet::arrow::OpenFile(Take(arrow::io::ReadableFile::Open(path.string())), arrow::default_memory_pool()));
    auto table = Take(reader->ReadTable());
    CHECK(table->num_rows() == 40003 && table->schema()->field(0)->nullable() == false);
    table = Take(table->CombineChunks());
    for (int col = 0; col < 3; ++col) {
      const auto& array = static_cast<const arrow::Int64Array&>(*table->column(col)->chunk(0));
      const auto& expected = col == 0 ? k : col == 1 ? v : nulls;
      for (int64_t row = 0; row < table->num_rows(); ++row) {
        CHECK(array.IsNull(row) == !expected[row].has_value());
        if (expected[row]) CHECK(array.Value(row) == *expected[row]);
      }
    }
    auto file = parquet::ParquetFileReader::OpenFile(path.string());
    CHECK(file->metadata()->num_row_groups() == 5);
    for (int group = 0; group < 5; ++group) {
      CHECK(file->metadata()->RowGroup(group)->num_rows() <= 8191);
      CHECK(file->metadata()->RowGroup(group)->ColumnChunk(0)->compression() ==
          (codec == ParquetCompression::Zstd ? parquet::Compression::ZSTD : parquet::Compression::UNCOMPRESSED));
    }
    auto ours = ScanParquet(session, path.string()).Collect();
    CHECK(Values(ours,0)==k && Values(ours,1)==v && Values(ours,2)==nulls);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  const auto empty_path = dir / "empty.parquet";
  WriteParquet(query.Filter(Lit(false)), empty_path.string());
  auto empty = parquet::ParquetFileReader::OpenFile(empty_path.string());
  CHECK(empty->metadata()->num_rows() == 0 && empty->metadata()->num_row_groups() == 0);
  const auto failed_path = dir / "budget.parquet";
  bool exhausted = false;
  try { WriteParquet(query, failed_path.string(), {}, {.memory_limit=16384,.max_contexts=1}); }
  catch (const EngineError& e) { exhausted = e.code() == ErrorCode::ResourceLimit; }
  CHECK(exhausted && !std::filesystem::exists(failed_path));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  CHECK(std::distance(std::filesystem::directory_iterator(dir), {}) == 3);
}
