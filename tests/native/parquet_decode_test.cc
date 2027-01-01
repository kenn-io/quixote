// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>
#include "check.h"
#include "run_test.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"
#include "parquet/arrow_schema.h"
#include "parquet/rle.h"
#include "parquet/block_codec.h"
#include "parquet/gzip_codec.h"
#include "parquet/column.h"
#include "parquet/dremel.h"
#include "parquet/delta.h"
#include <zstd.h>
#include "quixote/error.h"

using namespace quixote;
using quixote::detail::parquet_scan::RleDecoder;

// Types share their children by reference. Here every struct has the same child twice, so eight of them, one in
// the other, have 256 leaves. A writer refuses a schema that grows past its limits before it is built.
void SharedTypesCannotGrowASchemaWithoutLimit() {
  using namespace quixote::detail;
  using Use = ParquetSchema::Use;
  const auto refused = [](const Type& type, Use use, ParquetSchemaLimits limits) {
    try { ParquetSchema(Schema{{{"c", type, false, {}}}}, use, limits); }
    catch (const EngineError& error) { return error.code() == ErrorCode::ResourceLimit; }
    return false;
  };
  Type shared = Type::Int64;
  for (int i = 0; i < 8; ++i) shared = Type::Struct({{"a", shared, false, {}}, {"b", shared, false, {}}});
  // 256 leaves and the 255 structs above them, with one letter each. Every leaf has a path of nine names.
  constexpr size_t kNodes = 511, kNames = 256 * 9 * (sizeof(std::string) + 1) + kNodes;
  const ParquetSchema schema(Schema{{{"c", shared, false, {}}}});
  CHECK(schema.leaves.size() == 256 && schema.leaves[1].path.size() == 9 && schema.nodes.size() == kNodes);
  CHECK(!refused(shared, Use::Write, {.nodes = kNodes, .name_bytes = kNames}));
  CHECK(refused(shared, Use::Write, {.nodes = kNodes - 1}));
  CHECK(refused(shared, Use::Write, {.name_bytes = kNames - 1}));
  CHECK(!refused(shared, Use::Read, {.nodes = 0, .name_bytes = 0}));
  // The items of a list have a name of their own in the file, but the Arrow schema beside it keeps the long one.
  // Metadata is not written, so it is not kept either.
  const auto list = Type::List({std::string(1000, 'n'), Type::Int64, false, {{"note", std::string(1000, 'm')}}});
  CHECK(refused(list, Use::Write, {.name_bytes = 1000}) && !refused(list, Use::Write, {.name_bytes = 1200}));
  for (const auto& node : ParquetSchema(Schema{{{"c", list, false, {}}}}).nodes) CHECK(node.field.metadata.empty());
}

void DeltaInputs() {
  using quixote::detail::parquet_scan::DeltaDecoder;
  // Literal 1,2,3,4,5. Only the first zero-width miniblock is used; unused
  // width entries may be arbitrary, including larger than the physical width.
  const uint8_t progression[]{128, 1, 4, 5, 2, 2, 0, 255, 127, 65};
  DeltaDecoder decoder;
  decoder.Reset(progression, 64, 5);
  std::array<int64_t, 3> values{};
  decoder.Read(std::span(values).first(1)); CHECK(values[0] == 1);
  decoder.Skip(1);
  decoder.Read(values); CHECK((values == std::array<int64_t, 3>{3, 4, 5}));
  CHECK(decoder.remaining() == 0);
  // Literal 0,3,4: min delta1, packed deltas2,0 at width2. Remaining bits
  // in the full 32-value miniblock are arbitrary padding and must be ignored.
  const uint8_t padded[]{128, 1, 4, 3, 0, 2, 2, 255, 255, 255,
                         0xf2, 255, 255, 255, 255, 255, 255, 255};
  decoder.Reset(padded, 64, 3); decoder.Read(values);
  CHECK((values == std::array<int64_t, 3>{0, 3, 4}));
  auto append_varint = [](std::vector<uint8_t>& bytes, uint64_t value) {
    while (value > 127) { bytes.push_back((value & 127) | 128); value >>= 7; }
    bytes.push_back(value);
  };
  auto widths = [&]<class Word>() {
    using Unsigned = std::make_unsigned_t<Word>;
    constexpr unsigned bits = sizeof(Word) * 8;
    const Unsigned minimum = Unsigned{1} << (bits - 1);
    for (unsigned width = 0; width <= bits; ++width) {
      std::vector<uint8_t> wire{128, 1, 4, 129, 1, 0};  // 128 deltas, first0.
      append_varint(wire, uint64_t(minimum - 1) * 2 + 1);  // Signed minimum.
      for (int i = 0; i < 4; ++i) wire.push_back(width);
      const auto prefix = wire.size(); wire.resize(prefix + 16 * width);
      const uint64_t mask = width == 64 ? UINT64_MAX : (uint64_t{1} << width) - 1;
      std::vector<Word> expected{0};
      Unsigned current = 0;
      for (std::size_t i = 0; i < 128; ++i) {
        const auto packed = (i % 4 == 0 ? 0 : i % 4 == 1 ? mask : i * 2654435761ULL) & mask;
        // Independent bit-at-a-time fixture; the decoder uses bounded word loads.
        for (unsigned bit = 0; bit < width; ++bit)
          wire[prefix + (i * width + bit) / 8] |= ((packed >> bit) & 1) << ((i * width + bit) % 8);
        current += minimum + static_cast<Unsigned>(packed);
        expected.push_back(std::bit_cast<Word>(current));
      }
      for (std::size_t offset = 0; offset < 16; ++offset) {
        auto bytes = std::make_unique<uint8_t[]>(offset + wire.size());
        std::memcpy(bytes.get() + offset, wire.data(), wire.size());
        for (std::size_t chunk : {1, 7, 31, 32, 33, 129}) {
          decoder.Reset({bytes.get() + offset, wire.size()}, bits, expected.size());
          std::vector<Word> actual(expected.size());
          for (std::size_t i = 0; i < actual.size();) {
            const auto n = std::min(chunk, actual.size() - i);
            decoder.Read(std::span(actual).subspan(i, n)); i += n;
          }
          CHECK(actual == expected && decoder.remaining() == 0);
        }
        decoder.Reset({bytes.get() + offset, wire.size()}, bits, expected.size());
        decoder.Skip(31); std::array<Word, 33> middle; decoder.Read(middle);
        CHECK(std::equal(middle.begin(), middle.end(), expected.begin() + 31));
        decoder.Skip(65); CHECK(decoder.remaining() == 0);
      }
    }
  };
  widths.template operator()<int32_t>(); widths.template operator()<int64_t>();
  for (auto [block, minis] : {std::pair{128U, 1U}, {128U, 4U}, {256U, 2U}, {256U, 8U}, {1024U, 16U}}) {
    std::vector<uint8_t> wire;
    append_varint(wire, block); append_varint(wire, minis); append_varint(wire, 513); append_varint(wire, 0);
    for (unsigned i = 0; i < 512; i += block) {
      wire.push_back(2);  // Min delta1, every used width0.
      for (unsigned m = 0; m < minis; ++m) wire.push_back(m * (block / minis) < 512 - i ? 0 : 255);
    }
    decoder.Reset(wire, 64, 513);
    std::array<int64_t, 513> actual; decoder.Read(actual);
    for (std::size_t i = 0; i < actual.size(); ++i) CHECK(actual[i] == static_cast<int64_t>(i));
  }
  std::vector<std::vector<uint8_t>> bad{
      {0, 4, 1, 0}, {128, 1, 0, 1, 0}, {64, 4, 1, 0}, {128, 1, 3, 1, 0},
      {128, 1, 8, 1, 0}, {128, 1, 4, 6, 0, 2, 0, 0, 0, 0},
      {128, 1, 4, 2, 0, 0, 1, 0, 0, 0, 0, 0, 0},
      {255, 255, 255, 255, 16}, {128, 128, 128, 128, 128},
      {128, 1, 4, 1, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2}};
  // A complete body isolates the illegal width from a truncation rejection.
  std::vector<uint8_t> too_wide{128, 1, 4, 2, 0, 0, 65, 0, 0, 0};
  too_wide.resize(270, 0); bad.push_back(too_wide);
  for (std::size_t size = 0; size < sizeof(progression); ++size)
    bad.emplace_back(progression, progression + size);
  for (const auto& wire : bad) {
    bool rejected = false;
    try {
      decoder.Reset(wire, 64, 5); std::array<int64_t, 8> out;
      decoder.Read(std::span(out).first(std::max(1U, decoder.remaining())));
    }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
    CHECK(rejected);
  }
  // DuckDB 2.0 subtracts INT32 values in 64 bits. Literal INT32_MIN,
  // INT32_MAX, INT32_MIN: min delta -(2^32-1), packed deltas 2^33-2 and 0.
  std::vector<uint8_t> unwrapped{128, 1, 4, 3, 255, 255, 255, 255, 15, 253, 255, 255, 255, 31,
                                 33, 0, 0, 0, 254, 255, 255, 255, 1};
  unwrapped.resize(18 + 33 * 32 / 8, 0);
  std::array<int32_t, 3> wrapped;
  decoder.Reset(unwrapped, 32, 3); decoder.Read(wrapped);
  CHECK((wrapped == std::array{INT32_MIN, INT32_MAX, INT32_MIN}));
  decoder.Reset(unwrapped, 32, 3); decoder.Skip(2); decoder.Read(std::span(wrapped).first(1));
  CHECK(wrapped[0] == INT32_MIN && decoder.remaining() == 0);
  // It also writes a first UINT32 value above 2^31 without wrapping it.
  const uint8_t unsigned_first[]{128, 1, 4, 1, 254, 255, 255, 255, 31};
  decoder.Reset(unsigned_first, 32, 1); decoder.Read(std::span(wrapped).first(1));
  CHECK(std::bit_cast<uint32_t>(wrapped[0]) == UINT32_MAX);
  // No difference of two 32-bit values needs a 34th bit.
  for (std::vector<uint8_t> wire : {
       std::vector<uint8_t>{128, 1, 4, 1, 255, 255, 255, 255, 32},
       {128, 1, 4, 2, 0, 255, 255, 255, 255, 32, 0, 0, 0, 0},
       {128, 1, 4, 2, 0, 0, 34, 0, 0, 0}}) {
    if (wire.size() == 10) wire.resize(146, 0);
    bool rejected = false;
    try { decoder.Reset(wire, 32, 2); std::array<int32_t, 2> out; decoder.Read(std::span(out).first(decoder.remaining())); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
    CHECK(rejected);
  }
}

void AttachOffsetsAfterReadingAPage() {
  using namespace quixote::detail;
  using namespace quixote::detail::parquet_scan;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16384);
  const PageLocation pages[]{{4, 0, 30, 5}, {34, 5, 40, 6}};
  for (int64_t consumed : {4, 5}) {
    PageInput input(budget, 34, 40);
    input.UseRemainingLocations(pages, consumed);
    if (consumed == 5) {
      CHECK(input.Prepare(6) && input.Take().skipped);
    } else {
      CHECK(!input.Prepare(6) && input.pending());
    }
  }
}

void PageReuseChecksTheSecondRead() {
  using namespace quixote::detail;
  using namespace quixote::detail::parquet_scan;
  auto ledger = std::make_shared<MemoryLedger>();
  {
    auto budget = std::make_shared<QueryBudget>(ledger, 64 << 10);
    DecodedPages pages(budget);
    std::array<std::byte, 32> bytes{};
    auto decoded = Buffer::Copy(budget, bytes);
    Page page{.data = Buffer::Copy(budget, bytes), .uncompressed_size = 32};
    pages.Save(120, page, decoded);
    CHECK(!pages.Take(119, page).size());
    CHECK(pages.Take(120, page).data() == decoded.data());
    CHECK(!pages.Take(120, page).size());

    auto changed = page;
    bytes.back() = std::byte{1};
    changed.data = Buffer::Copy(budget, bytes);
    pages.Save(120, page, decoded);
    CHECK(!pages.Take(120, changed).size());
    changed = page;
    changed.definition_bytes = 1;
    pages.Save(120, page, decoded);
    CHECK(!pages.Take(120, changed).size());

    auto large = std::move(MutableBuffer::Allocate(budget, 16 << 10)).Freeze();
    page.uncompressed_size = large.size();
    pages.Save(120, page, large);
    CHECK(!pages.Take(120, page).size());
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

// The names in the Arrow schema of a footer count as often as they are read. Several fields can refer to one name
// in the buffer, so its own size says little about what it takes.
void NamesInAnArrowSchemaAreLimited() {
  using namespace quixote::detail;
  const auto encoded = EncodeArrowSchema(Schema{{
      {"id", Type::Int64, false, {}}, {"tags", Type::LargeList({"item", Type::LargeUtf8(), true, {}}), true, {}}}, {}});
  const auto hints = ReadArrowHints(encoded);
  CHECK(hints.size() == 2 && hints[1].kind == TypeId::kLargeList && hints[1].children.size() == 1);
  CHECK(hints[1].Child(0)->name == "item" && hints[1].Child(0)->kind == TypeId::kLargeUtf8);
  constexpr size_t kNames = 2 + 4 + 4;
  CHECK(ReadArrowHints(encoded, kNames).size() == 2);
  bool refused = false;
  try { ReadArrowHints(encoded, kNames - 1); }
  catch (const EngineError& error) { refused = error.code() == ErrorCode::Invalid; }
  CHECK(refused);
}

void SparseDictionaryRead() {
  using namespace quixote::detail;
  using namespace quixote::detail::parquet_scan;
  for (bool corrupt : {false, true}) {
    uint8_t bytes[]{
        // Uncompressed INT32 dictionary with entries 7, 13 and 29.
        0x15, 4, 0x15, 24, 0x15, 24, 0x4c, 0x15, 6, 0x15, 0, 0, 0,
        7, 0, 0, 0, 13, 0, 0, 0, 29, 0, 0, 0,
        // 2,051 rows. Repeat ID 1 2,048 times, then pack 2, 0, 1 and padding.
        0x15, 0, 0x15, 14, 0x15, 14, 0x2c, 0x15, 0x86, 0x20, 0x15, 16, 0x15, 6, 0x15, 6, 0, 0,
        2, 0x80, 0x20, 1, 3, 0xd2, 0xff};
    if (corrupt) bytes[sizeof(bytes) - 2] |= 0x30;  // The unselected last ID becomes 3.
    auto ledger = std::make_shared<MemoryLedger>();
    bool rejected = false;
    try {
      // The wire data and selected values fit, but a full array of IDs does not.
      auto budget = std::make_shared<QueryBudget>(ledger, 5 << 10);
      BudgetResource resource(budget);
      std::pmr::vector<int16_t> levels(&resource);
      std::pmr::vector<uint32_t> indices(&resource);
      ZstdDecoder decoder(budget);
      ColumnReader reader(budget, decoder, Type::Int32, false, 2051, Codec::Uncompressed, {4, false});
      PageInput input(budget, 0, sizeof(bytes));
      size_t quantum = SIZE_MAX;
      while (!reader.Prepare(input, quantum)) {
        auto dest = input.read_buffer();
        std::memcpy(dest.data(), bytes + input.read_offset(), dest.size());
        input.CompleteRead();
      }
      const uint32_t selection[]{0, 1023, 1024, 2048, 2049};
      // A malformed tail still matters when its entire block was rejected.
      auto keep = std::span(selection).first(corrupt ? 3 : 5);
      auto result = reader.ReadSelected(2051, keep, levels, indices);
      const int32_t expected[]{13, 13, 13, 29, 7};
      CHECK(result.values.size() == sizeof(expected));
      CHECK(std::memcmp(result.values.data(), expected, sizeof(expected)) == 0);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::Invalid) throw;
      rejected = true;
    }
    CHECK(rejected == corrupt);
    CHECK(ledger->stats().working_live_bytes == 0);
  }
}

void BlockCodecs() {
  using namespace quixote::detail;
  using enum ParquetCompression;
  auto decode = [](ParquetCompression codec, std::span<const std::byte> wire, size_t size, size_t step = 1) {
    std::string output(size, '?');
    parquet_block::Decoder decoder;
    decoder.Begin(codec, wire, std::as_writable_bytes(std::span(output)));
    size_t quantum = 0;
    while (!decoder.Advance(quantum)) quantum = step;
    return output;
  };
  // All three Snappy copy tags, including overlapping copies.
  const std::vector<uint8_t> snappy{13, 0, 'a', 1, 1, 14, 1, 0, 15, 1, 0, 0, 0};
  const std::vector<uint8_t> lz4{0x13, 'a', 1, 0, 0x50, '1', '2', '3', '4', '5'};
  for (size_t step : {1, 3, 13}) {
    CHECK(decode(Snappy, std::as_bytes(std::span(snappy)), 13, step) == "aaaaaaaaaaaaa");
    CHECK(decode(Lz4Raw, std::as_bytes(std::span(lz4)), 13, step) == "aaaaaaaa12345");
  }
  // A four-byte Snappy offset may refer farther back than an LZ4 match.
  std::vector<uint8_t> distant{0x82, 0x80, 0x04, 0xf8, 0, 0, 1};  // 65538 out, 65537 literals.
  distant.push_back('z');
  distant.resize(distant.size() + 65536, 'a');
  distant.insert(distant.end(), {3, 1, 0, 1, 0});  // Copy one byte from 65537 bytes back.
  CHECK(decode(Snappy, std::as_bytes(std::span(distant)), 65538) == "z" + std::string(65536, 'a') + "z");
  for (auto codec : {Snappy, Lz4Raw}) {
    const std::array<std::byte, 1> empty_block{};
    CHECK(decode(codec, empty_block, 0).empty());
    std::pmr::vector<uint32_t> positions;
    std::pmr::vector<std::byte> encoded;
    uint32_t noise = 1;
    for (size_t size : {0, 1, 14, 15, 60, 61, 255, 256, 65537}) {
      std::string payload(size, 'x');
      parquet_block::Encode(codec, std::as_bytes(std::span(payload)), positions, encoded);
      CHECK(decode(codec, encoded, size) == payload);
      if (size > 256) CHECK(encoded.size() < size / 2);
      for (auto& byte : payload) {
        noise ^= noise << 13;
        noise ^= noise >> 17;
        noise ^= noise << 5;
        byte = static_cast<char>(noise);
      }
      parquet_block::Encode(codec, std::as_bytes(std::span(payload)), positions, encoded);
      CHECK(decode(codec, encoded, size) == payload);
    }
    const auto& good = codec == Snappy ? snappy : lz4;
    std::vector<std::vector<uint8_t>> invalid;
    for (size_t n = 0; n < good.size(); ++n)
      invalid.emplace_back(good.begin(), good.begin() + n);
    invalid.push_back(good);
    invalid.back().push_back(0);
    invalid.push_back(good);
    invalid.back()[codec == Snappy ? 4 : 2] = 0;  // Zero offset.
    if (codec == Snappy) {
      invalid.push_back({0xff, 0xff, 0xff, 0xff, 0x10});
      invalid.push_back({13, 0xfc, 0xff, 0xff, 0xff, 0xff});
    } else {
      invalid.push_back({0xf0, 0xff});
      invalid.push_back({0x1f, 'a', 1, 0, 0xff});
      invalid.push_back({0x18, 'a', 1, 0, 0});  // No final literals.
    }
    for (const auto& wire : invalid) {
      bool rejected = false;
      try { decode(codec, std::as_bytes(std::span(wire)), 13); }
      catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
      CHECK(rejected);
    }
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 256);
    BudgetResource resource(budget);
    std::array<std::byte, 32768> input{};
    bool exhausted = false;
    try {
      std::pmr::vector<uint32_t> table(&resource);
      std::pmr::vector<std::byte> output(&resource);
      parquet_block::Encode(codec, input, table, output);
    } catch (const EngineError& error) { exhausted = error.code() == ErrorCode::ResourceLimit; }
    CHECK(exhausted && ledger->stats().working_live_bytes == 0);
  }
}

// Encodes the text in both formats, decodes it again and returns the sizes. All buffers end where their memory ends, so
// ASan sees each step too far.
std::array<size_t, 2> EncodeAndCheck(std::string_view text) {
  using namespace quixote::detail;
  const auto input = std::make_unique<std::byte[]>(text.size());
  if (!text.empty()) std::memcpy(input.get(), text.data(), text.size());
  std::array<size_t, 2> sizes{};
  for (int i = 0; i < 2; ++i) {
    const auto codec = i ? ParquetCompression::Lz4Raw : ParquetCompression::Snappy;
    std::pmr::vector<uint32_t> table;
    std::pmr::vector<std::byte> encoded;
    parquet_block::Encode(codec, {input.get(), text.size()}, table, encoded);
    sizes[i] = encoded.size();
    const auto wire = std::make_unique<std::byte[]>(encoded.size());
    std::memcpy(wire.get(), encoded.data(), encoded.size());
    std::string output(text.size(), '?');
    parquet_block::Decoder decoder;
    decoder.Begin(codec, {wire.get(), encoded.size()}, std::as_writable_bytes(std::span(output)));
    size_t quantum = SIZE_MAX / 2;
    CHECK(decoder.Advance(quantum) && output == text);
  }
  return sizes;
}

void EncodedBlocks() {
  uint32_t state = 1;
  const auto random = [&] {
    state ^= state << 13;
    state ^= state >> 17;
    return state ^= state << 5;
  };
  const auto noise = [&](size_t size) {
    std::string bytes(size, 0);
    for (auto& byte : bytes) byte = static_cast<char>(random());
    return bytes;
  };
  // All small sizes, and those from which on the length of a run needs one more byte.
  std::vector<size_t> sizes{65535, 65536, 65537, 65538, 65551, (1 << 24) - 1, 1 << 24, (1 << 24) + 1};
  for (size_t size = 0; size <= 600; ++size) sizes.push_back(size);
  for (const auto size : sizes) {
    for (const auto encoded : EncodeAndCheck(noise(size))) CHECK(encoded <= size + size / 60 + 16);
    for (const auto encoded : EncodeAndCheck(std::string(size, 'x'))) CHECK(encoded <= 32 + size / 20);
  }
  // Matches of all lengths, from all kinds of distances, with few and with many bytes around them.
  for (const size_t distance : {1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 100, 2046, 2047, 2048, 2049}) {
    const auto before = noise(distance);
    for (size_t length = 1; length <= 300; length += length < 80 || length > 260 ? 1 : 13) {
      auto text = before;
      while (text.size() < distance + length) text.push_back(text[text.size() - distance]);
      EncodeAndCheck(text);
      EncodeAndCheck(text + noise(length % 40));
    }
  }
  // Two bytes reach 65535 back. What stands before that has to be written once more.
  const auto marker = noise(100);
  const auto encoded = [&](size_t distance) { return EncodeAndCheck(marker + std::string(distance - marker.size(), 'a') + marker + noise(30)); };
  for (int i = 0; i < 2; ++i) {
    CHECK(encoded(65534)[i] + 80 < encoded(65536)[i] && encoded(65535)[i] + 80 < encoded(65536)[i]);
    CHECK(encoded(65536)[i] <= encoded(65537)[i] + 2);
  }
  // Bytes that repeat now and then, as in real pages.
  for (int round = 0; round < 2000; ++round) {
    std::string text;
    while (text.size() < 1 + random() % 4000) {
      const auto length = 1 + random() % (round % 7 ? 30 : 400);
      if (text.empty() || random() % 3 == 0) text += noise(length);
      else for (size_t from = random() % text.size(), i = 0; i < length; ++i) text.push_back(text[from + i]);
    }
    EncodeAndCheck(text);
  }
}

// Snappy blocks, and what they decode to, worked out one byte at a time.
struct SnappyBlock {
  std::vector<uint8_t> tags;
  std::string text;
  void Literal(size_t length) {
    if (length <= 60) {
      tags.push_back(static_cast<uint8_t>((length - 1) << 2));
    } else {
      tags.push_back(61 << 2);  // The length takes two bytes.
      tags.push_back(static_cast<uint8_t>(length - 1));
      tags.push_back(static_cast<uint8_t>((length - 1) >> 8));
    }
    for (; length; --length) {
      text.push_back(static_cast<char>(text.size() * 7 + text.size() / 251));
      tags.push_back(static_cast<uint8_t>(text.back()));
    }
  }
  // The tag has 1, 2 or 4 bytes for the distance.
  void Copy(size_t length, size_t distance, int bytes) {
    if (bytes == 1) tags.push_back(static_cast<uint8_t>(1 | (length - 4) << 2 | (distance >> 8) << 5));
    else tags.push_back(static_cast<uint8_t>((bytes == 2 ? 2 : 3) | (length - 1) << 2));
    for (int i = 0; i < bytes; ++i) tags.push_back(static_cast<uint8_t>(distance >> (8 * i)));
    for (; length; --length) text.push_back(text[text.size() - distance]);
  }
  std::vector<uint8_t> Wire() const {
    std::vector<uint8_t> wire;
    auto size = text.size();
    for (; size >= 128; size >>= 7) wire.push_back(static_cast<uint8_t>(size | 128));
    wire.push_back(static_cast<uint8_t>(size));
    wire.insert(wire.end(), tags.begin(), tags.end());
    return wire;
  }
};

// The text, or the error behind a mark. Both buffers end where their memory ends, so ASan sees each step too far.
std::string DecodeBlock(ParquetCompression codec, std::span<const uint8_t> wire, size_t size, size_t step) {
  const auto input = std::make_unique<std::byte[]>(wire.size());
  if (!wire.empty()) std::memcpy(input.get(), wire.data(), wire.size());
  const auto output = std::make_unique<std::byte[]>(size);
  quixote::detail::parquet_block::Decoder decoder;
  try {
    decoder.Begin(codec, {input.get(), wire.size()}, {output.get(), size});
    for (bool done = false; !done;) {
      auto quantum = step;
      done = decoder.Advance(quantum);
      CHECK(quantum <= step && (done || !quantum));  // No more than it was asked for, and no less.
    }
  } catch (const EngineError& error) { return std::string("error: ") + error.what(); }
  return {reinterpret_cast<const char*>(output.get()), size};
}

// Every cut, every byte changed, and every output that is too small. The error and the text are those of single
// steps.
void DamagedBlocksGiveTheSameError(ParquetCompression codec, const std::vector<uint8_t>& wire, const std::string& text) {
  const auto decode = [&](std::span<const uint8_t> damaged, size_t size) {
    const auto expected = DecodeBlock(codec, damaged, size, 63);  // Too little to decode many at once.
    for (const size_t step : {size_t{64}, size_t{65}, size_t{200}, size_t{1} << 20})
      CHECK(DecodeBlock(codec, damaged, size, step) == expected);
    return expected;
  };
  const auto same = [&](std::span<const uint8_t> damaged) { return decode(damaged, text.size()); };
  CHECK(same(wire) == text);
  for (size_t size = 0; size < text.size(); ++size) CHECK(decode(wire, size).starts_with("error: "));
  for (size_t n = 0; n < wire.size(); ++n) CHECK(same(std::span(wire).first(n)).starts_with("error: "));
  size_t refused = 0;
  for (size_t n = 0; n < wire.size(); ++n)
    for (const int change : {0x01, 0x02, 0x04, 0x20, 0x80, 0xff}) {
      auto damaged = wire;
      damaged[n] ^= static_cast<uint8_t>(change);
      refused += same(damaged).starts_with("error: ");
    }
  CHECK(refused > 100);
}

// Many tags are decoded at once while there is much room, and one by one near the end or in small steps.
void SnappyTagsAtOnceAndOneByOne() {
  constexpr size_t whole = 1 << 20;
  size_t blocks = 0;
  const auto check = [&](const SnappyBlock& block) {
    const auto wire = block.Wire();
    CHECK(DecodeBlock(ParquetCompression::Snappy, wire, block.text.size(), whole) == block.text);
    CHECK(DecodeBlock(ParquetCompression::Snappy, wire, block.text.size(), 1 + blocks++ % 200) == block.text);
  };
  // Every length and tag of a copy, from 1 to 62 bytes back and from the very beginning. What follows decides
  // how near the end the copy is.
  for (size_t length = 1; length <= 64; ++length)
    for (const int bytes : {1, 2, 4}) {
      if (bytes == 1 && (length < 4 || length > 11)) continue;
      for (size_t distance = 1; distance <= 66; distance += distance < 34 ? 1 : 4)
        for (const size_t rest : {0, 1, 40, 63, 64, 65, 95, 96, 97, 130}) {
          SnappyBlock block;
          block.Literal(62 + length % 5);
          block.Copy(length, distance < 66 ? distance : 62 + length % 5, bytes);
          if (rest) block.Literal(rest);
          check(block);
        }
    }
  for (size_t length = 1; length <= 70; ++length)
    for (size_t after = 0; after <= 70; ++after) {
      SnappyBlock block;
      block.Literal(length);
      if (after) block.Literal(after);
      check(block);
    }
  // The output ends soon, but the input does not: many tags that make a single byte each. A pattern is written in whole
  // steps, which must not go past the end.
  for (const size_t distance : {1, 3, 7, 9, 15, 16, 17, 24, 30, 31})
    for (size_t length = 33; length <= 64; ++length)
      for (const size_t after : {21, 22, 25, 28, 32, 40}) {
        SnappyBlock block;
        block.Literal(33);
        block.Copy(length, distance, 2);
        for (size_t i = 0; i < after; ++i) block.Copy(1, 5, 2);
        check(block);
      }
  for (size_t length = 33; length <= 50; ++length)
    for (size_t room = 60; room <= 70; ++room) {
      SnappyBlock block;
      block.Literal(40);
      block.Copy(length, 33, 2);
      while (block.text.size() < 40 + room) block.Copy(1, 40, 4);
      check(block);
    }

  // Damage to a block with every kind of tag.
  SnappyBlock block;
  for (size_t round = 0; round < 4; ++round) {
    block.Literal(3 + 20 * round);
    block.Copy(5, 3, 1);
    block.Copy(64, 1 + 6 * round, 2);
    block.Literal(61 + round);
    block.Copy(11, 200 * round + 60, 1);
    block.Copy(17, block.text.size(), 4);
  }
  DamagedBlocksGiveTheSameError(ParquetCompression::Snappy, block.Wire(), block.text);
}

// The same for LZ4, where literals and a match come together, and a block ends with literals.
struct Lz4Block {
  std::vector<uint8_t> wire;
  std::string text;
  // Without a match if `length` is 0, for the end.
  void Sequence(size_t literals, size_t length, size_t distance) {
    const auto more = [&](size_t rest) {
      for (; rest >= 255; rest -= 255) wire.push_back(255);
      wire.push_back(static_cast<uint8_t>(rest));
    };
    const size_t match = length ? length - 4 : 0;
    wire.push_back(static_cast<uint8_t>(std::min<size_t>(literals, 15) << 4 | std::min<size_t>(match, 15)));
    if (literals >= 15) more(literals - 15);
    for (; literals; --literals) {
      text.push_back(static_cast<char>(text.size() * 7 + text.size() / 251));
      wire.push_back(static_cast<uint8_t>(text.back()));
    }
    if (!length) return;
    wire.push_back(static_cast<uint8_t>(distance));
    wire.push_back(static_cast<uint8_t>(distance >> 8));
    if (match >= 15) more(match - 15);
    for (; length; --length) text.push_back(text[text.size() - distance]);
  }
};

void Lz4SequencesAtOnceAndOneByOne() {
  size_t blocks = 0;
  const auto check = [&](const Lz4Block& block) {
    CHECK(DecodeBlock(ParquetCompression::Lz4Raw, block.wire, block.text.size(), 1 << 20) == block.text);
    CHECK(DecodeBlock(ParquetCompression::Lz4Raw, block.wire, block.text.size(), 1 + blocks++ % 200) == block.text);
  };
  // Lengths of a match with and without bytes behind the token, from near and far. The last literals decide how
  // near the end it is. At least 5 must follow a match, and it begins at least 12 bytes before the end.
  for (const size_t length : {4, 5, 7, 8, 9, 16, 17, 18, 19, 20, 32, 33, 34, 48, 49, 63, 64, 65, 272, 273, 274, 275, 600})
    for (size_t distance = 1; distance <= 66; distance += distance < 34 ? 1 : 4)
      for (const size_t rest : {12, 40, 62, 63, 64, 65, 66, 80, 94, 95, 96, 97, 98, 130}) {
        Lz4Block block;
        block.Sequence(62 + length % 5, 4, 9);
        block.Sequence(length % 3, length, distance < 66 ? distance : block.text.size() + length % 3);
        block.Sequence(rest, 0, 0);
        check(block);
      }
  for (const size_t literals : {1, 13, 14, 15, 16, 17, 31, 32, 33, 63, 64, 65, 268, 269, 270, 271, 600})
    for (const size_t before : {1, 14, 20})
      for (size_t rest = 5; rest <= 140; rest += rest < 20 ? 1 : 3) {
        Lz4Block block;
        block.Sequence(before, 12, 1);
        block.Sequence(literals, 7, 1 + literals % 13);
        block.Sequence(rest, 0, 0);
        check(block);
      }

  // A distance of 256 has a low byte of 0. Whoever reads the length of the literals wrong takes it for a valid one.
  for (const size_t literals : {270, 271, 300, 525, 600}) {
    Lz4Block block;
    block.Sequence(literals, 7, 256);
    block.Sequence(100, 0, 0);
    check(block);
  }
  // From one byte before the text.
  for (size_t literals = 1; literals <= 40; ++literals) {
    Lz4Block block;
    block.Sequence(literals, 4, 1);
    const auto distance = block.wire.size() - 2;
    block.Sequence(100, 0, 0);
    block.wire[distance] = static_cast<uint8_t>(literals + 1);
    for (const size_t step : {size_t{63}, size_t{1} << 20})
      CHECK(DecodeBlock(ParquetCompression::Lz4Raw, block.wire, block.text.size(), step) == "error: invalid Parquet compression match");
  }

  Lz4Block block;
  for (size_t round = 0; round < 4; ++round) {
    block.Sequence(3 + 6 * round, 5, 3);
    block.Sequence(round, 18, 1 + 6 * round);
    block.Sequence(14, 19 + 30 * round, block.text.size());
    block.Sequence(0, 12, 40 + round);
  }
  // One short step after the other, so that an output that is too small ends among them.
  for (size_t i = 0; i < 8; ++i) block.Sequence(i, 4 + 2 * i, 40);
  block.Sequence(70, 0, 0);
  DamagedBlocksGiveTheSameError(ParquetCompression::Lz4Raw, block.wire, block.text);
}

void GzipPages() {
  using namespace quixote::detail;
  auto decode = [](std::span<const uint8_t> wire, size_t size) {
    std::string output(size, '?');
    parquet_gzip::Decoder decoder;
    decoder.Begin(std::as_bytes(wire), std::as_writable_bytes(std::span(output)));
    size_t quantum = 0;
    while (!decoder.Advance(quantum)) quantum = 1;
    return output;
  };
  // All optional headers, their CRC16, a stored block "abc" and its CRC32/ISIZE.
  std::vector<uint8_t> member{31,139,8,30,0,0,0,0,0,255,2,0,202,254,'n',0,'c',0,0x36,0x90,
                              1,3,0,252,255,'a','b','c',0xc2,0x41,0x24,0x35,3,0,0,0};
  CHECK(decode(member, 3) == "abc");
  auto joined = member;
  joined.insert(joined.end(), member.begin(), member.end());
  CHECK(decode(joined, 6) == "abcabc");
  auto reject = [&](std::span<const uint8_t> wire, size_t size) {
    try { decode(wire, size); }
    catch (const EngineError& e) { CHECK(e.code() == ErrorCode::Invalid); return; }
    CHECK(false);
  };
  reject(member, 2);
  reject(member, 4);
  for (size_t n = 0; n < member.size(); ++n) reject(std::span(member).first(n), 3);
  for (size_t index : {0, 1, 2, 3, 10, 15, 17, 18, 23, 28, 32}) {
    auto corrupt = member;
    corrupt[index] ^= 0x80;
    reject(corrupt, 3);
  }
  // A literal tree consisting only of EOB and an empty distance alphabet.
  const std::vector<uint8_t> empty{31,139,8,0,0,0,0,0,0,255,
      0x05,0xc0,0x81,0x08,0,0,0,0,0x20,0x7f,0xeb,0x03, 0,0,0,0,0,0,0,0};
  CHECK(decode(empty, 0).empty());
  for (std::vector<uint8_t> block : {
      std::vector<uint8_t>{7},    // Reserved block type.
      {5,0,0x92,4},               // Oversubscribed code-length alphabet.
      {5,0,4,0}}) {               // Incomplete code-length alphabet.
    auto wire = empty;
    wire.erase(wire.begin() + 10, wire.end() - 8);
    wire.insert(wire.begin() + 10, block.begin(), block.end());
    reject(wire, 0);
  }
  // A fixed length-3, distance-3 copy could produce "abc" and pass both
  // trailer checks if the second member inherited the first one's history.
  auto cross_member = member;
  cross_member.insert(cross_member.end(), member.begin(), member.begin() + 20);
  cross_member.insert(cross_member.end(), {3, 0x22, 0});
  cross_member.insert(cross_member.end(), member.end() - 8, member.end());
  reject(cross_member, 6);
  std::pmr::vector<uint32_t> table;
  std::pmr::vector<std::byte> encoded;
  std::string payload(70000, 'x');
  auto roundtrip = [&] {
    parquet_gzip::Encode(std::as_bytes(std::span(payload)), table, encoded);
    CHECK(decode({reinterpret_cast<const uint8_t*>(encoded.data()), encoded.size()}, payload.size()) == payload);
  };
  roundtrip();
  CHECK(encoded.size() < payload.size() / 10);
  uint32_t noise = 1;
  for (auto& c : payload) {
    noise ^= noise << 13;
    noise ^= noise >> 17;
    noise ^= noise << 5;
    c = static_cast<char>(noise);
  }
  roundtrip();
  CHECK((uint8_t(encoded[10]) & 6) == 0);  // Stored, crossing the 65535-byte block limit.
  payload.clear();
  roundtrip();

  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 512);
  BudgetResource resource(budget);
  std::array<std::byte, 4096> input{};
  bool exhausted = false;
  try {
    std::pmr::vector<uint32_t> scratch(&resource);
    std::pmr::vector<std::byte> out(&resource);
    parquet_gzip::Encode(input, scratch, out);
  } catch (const EngineError& e) { exhausted = e.code() == ErrorCode::ResourceLimit; }
  CHECK(exhausted && ledger->stats().working_live_bytes == 0);
}

// Split a page after five rows. Gathering its endpoints must also consume
// the intervening values and validate the end of the stream.
void BooleanPages() {
  using namespace quixote::detail;
  using namespace quixote::detail::parquet_scan;
  namespace format = parquet_format;
  namespace thrift = quixote_thrift::thrift;
  auto decode = [](bool v2, format::Encoding::type encoding, std::vector<uint8_t> values,
                   int rows = 13, size_t limit = 16384, int nulls = -1) {
    const bool nullable = nulls >= 0;
    if (nullable) {
      // A packed definition run with row 5 null. V1 prefixes its byte length.
      values.insert(values.begin(), {5, 0xdf, 0x1f});
      if (!v2) values.insert(values.begin(), {3, 0, 0, 0});
    }
    format::PageHeader header;
    if (v2) {
      format::DataPageHeaderV2 data;
      data.__set_num_values(rows);
      data.__set_num_rows(rows);
      data.__set_num_nulls(std::max(0, nulls));
      data.__set_definition_levels_byte_length(nullable ? 3 : 0);
      data.__set_encoding(encoding);
      header.__set_type(format::PageType::DATA_PAGE_V2);
      header.__set_data_page_header_v2(data);
    } else {
      format::DataPageHeader data;
      data.__set_num_values(rows);
      data.__set_encoding(encoding);
      data.__set_definition_level_encoding(format::Encoding::RLE);
      data.__set_repetition_level_encoding(format::Encoding::RLE);
      header.__set_type(format::PageType::DATA_PAGE);
      header.__set_data_page_header(data);
    }
    header.__set_uncompressed_page_size(values.size());
    header.__set_compressed_page_size(values.size());
    using Transport = thrift::transport::TMemoryBuffer;
    auto wire = std::make_shared<Transport>();
    thrift::protocol::TCompactProtocolT<Transport> protocol(wire);
    header.write(&protocol);
    wire->write(values.data(), values.size());
    uint8_t* bytes;
    uint32_t size;
    wire->getBuffer(&bytes, &size);
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit);
    BudgetResource resource(budget);
    std::pmr::vector<int16_t> levels(&resource);
    std::pmr::vector<uint32_t> indices(&resource);
    ZstdDecoder decoder(budget);
    ColumnReader reader(budget, decoder, Type::Boolean, nullable, rows, Codec::Uncompressed, {1, false});
    PageInput input(budget, 0, size);
    size_t quantum = SIZE_MAX;
    while (!reader.Prepare(input, quantum)) {
      auto dest = input.read_buffer();
      std::memcpy(dest.data(), bytes + input.read_offset(), dest.size());
      input.CompleteRead();
    }
    if (rows != 13) {
      (void)reader.Read(rows, levels);
      return;
    }
    auto first = reader.Read(5, levels);
    auto last = reader.ReadSelected(8, std::array<uint32_t, 2>{0, 7}, levels, indices);
    CHECK((uint8_t(first.values.data()[0]) & 31) == 31);
    CHECK((uint8_t(last.values.data()[0]) & 3) == 2);
    if (nullable) CHECK((uint8_t(last.validity.data()[0]) & 3) == 2);
  };
  using enum format::Encoding::type;
  for (bool v2 : {false, true}) {
    decode(v2, PLAIN, {31, 16});
    decode(v2, RLE, {4, 0, 0, 0, 10, 1, 3, 128});  // five true, then one packed group
    decode(v2, PLAIN, {31, 8}, 13, 16384, 1);
    decode(v2, RLE, {4, 0, 0, 0, 10, 1, 3, 64}, 13, 16384, 1);
    for (auto [encoding, bytes] : std::vector<std::pair<format::Encoding::type, std::vector<uint8_t>>>{
             {PLAIN, {31}}, {PLAIN, {31, 16, 0}}, {RLE, {2, 0, 0}}, {RLE, {3, 0, 0, 0, 26, 1}},
             {RLE, {1, 0, 0, 0, 5}}, {RLE, {2, 0, 0, 0, 26, 2}}, {RLE, {2, 0, 0, 0, 28, 1}},
             {RLE, {4, 0, 0, 0, 26, 1, 2, 0}}, {RLE, {4, 0, 0, 0, 7, 31, 16, 0}}}) {
      bool rejected = false;
      try { decode(v2, encoding, bytes); }
      catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
      CHECK(rejected);
    }
    if (v2) {
      bool rejected = false;
      try { decode(true, PLAIN, {31, 8}, 13, 16384, 2); }
      catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
      CHECK(rejected);
    }
    bool exhausted = false;
    try { decode(v2, RLE, {4, 0, 0, 0, 128, 128, 4, 1}, 32768, 2048); }
    catch (const EngineError& e) { exhausted = e.code() == ErrorCode::ResourceLimit; }
    CHECK(exhausted);
  }
}

// A data page whose own encoding sets no dictionary indices must not read
// through the run left by an earlier dictionary page. A compressed one-value
// PLAIN page that declares uncompressed_page_size 0 skips the decoder, so its
// decoded buffer is empty and its value pointer is null; before the fix the
// reader fell back to the stale index stream and read the previous page's
// dictionary, returning a row that the page never held (and reading out of
// bounds once an earlier page had narrowed that dictionary).
void ZeroSizePageDoesNotReuseDictionaryIndices() {
  using namespace quixote::detail;
  using namespace quixote::detail::parquet_scan;
  auto zigzag = [](int32_t v) { return (uint32_t(v) << 1) ^ uint32_t(v >> 31); };
  auto i32 = [&](std::vector<uint8_t>& out, uint8_t header, int32_t value) {
    out.push_back(header);
    for (auto v = zigzag(value); ; v >>= 7) {
      out.push_back((v & 127) | (v > 127 ? 128 : 0));
      if (v <= 127) break;
    }
  };
  // Every page body is Zstd-compressed, as the codec declares.
  auto zstd = [](std::span<const uint8_t> raw) {
    std::vector<uint8_t> out(ZSTD_compressBound(raw.size()));
    out.resize(ZSTD_compress(out.data(), out.size(), raw.data(), raw.size(), 1));
    return out;
  };
  auto page = [&](std::vector<uint8_t>& bytes, bool dictionary, int num_values, int encoding,
                  int uncompressed, std::span<const uint8_t> body) {
    const auto compressed = zstd(body);
    i32(bytes, 0x15, dictionary ? 2 : 0);                 // type
    i32(bytes, 0x15, uncompressed);                        // uncompressed_page_size
    i32(bytes, 0x15, int32_t(compressed.size()));          // compressed_page_size
    bytes.push_back(dictionary ? 0x4c : 0x2c);             // field 7 or 5
    i32(bytes, 0x15, num_values);
    i32(bytes, 0x15, encoding);
    if (!dictionary) { i32(bytes, 0x15, 3); i32(bytes, 0x15, 3); }  // level encodings = RLE
    bytes.push_back(0x00);
    bytes.push_back(0x00);
    bytes.insert(bytes.end(), compressed.begin(), compressed.end());
  };
  std::vector<uint8_t> bytes;
  std::vector<uint8_t> dict;
  for (int32_t v : {100, 200}) for (int b = 0; b < 4; ++b) dict.push_back(v >> (8 * b));
  page(bytes, true, 2, 0, 8, dict);  // dictionary: INT32 entries 100, 200
  // Data page 1: one RLE_DICTIONARY value, but the run declares 2048 of index 1,
  // so a stale run is left behind after the single value is read.
  const uint8_t indices[]{1, 0x80, 0x20, 1};  // bit width 1, run of 2048 x index 1
  page(bytes, false, 1, 8, sizeof(indices), indices);
  // Data page 2: one PLAIN value, but uncompressed_page_size is 0, so the body
  // decodes to nothing and the value pointer is null.
  const uint8_t none[]{0};
  page(bytes, false, 1, 0, 0, none);

  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 8 << 20);
  BudgetResource resource(budget);
  std::pmr::vector<int16_t> levels(&resource);
  ZstdDecoder decoder(budget);
  ColumnReader reader(budget, decoder, Type::Int32, false, 2, Codec::Zstd, {4, false});
  PageInput input(budget, 0, int64_t(bytes.size()));
  auto load = [&] {
    std::size_t quantum = SIZE_MAX;
    while (!reader.Prepare(input, quantum)) {
      if (reader.decoding()) { quantum = SIZE_MAX; continue; }
      auto dest = input.read_buffer();
      std::memcpy(dest.data(), bytes.data() + input.read_offset(), dest.size());
      input.CompleteRead();
    }
  };
  load();
  auto first = reader.Read(1, levels);
  const int32_t expected = 200;
  CHECK(first.values.size() == 4 && std::memcmp(first.values.data(), &expected, 4) == 0);
  load();
  bool rejected = false;
  try {
    reader.Read(1, levels);
  } catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
  CHECK(rejected);
}

// The last packed run of a stream can lack the bytes that no value needs. Each value that is there is read, at the end of an
// allocation, and the first one that is not there is an error.
void ShortLastRuns() {
  RleDecoder decoder;
  const auto rejects = [](const auto& read) {
    try { read(); } catch (const EngineError& error) { return error.code() == ErrorCode::Invalid; }
    return false;
  };
  for (unsigned width = 1; width <= 32; ++width) {
    const uint32_t mask = width == 32 ? UINT32_MAX : (uint32_t{1} << width) - 1;
    const auto value = [mask](size_t i) { return i % 3 ? mask : static_cast<uint32_t>(i * 2654435761U) & mask; };
    for (const size_t count : {1, 2, 7, 8, 9, 15, 25, 31, 32, 33, 63, 70}) {
      const size_t payload = (count * width + 7) / 8, there = payload * 8 / width;
      for (const size_t groups : {(count + 7) / 8, size_t{60}}) {
        const auto size = 1 + payload;
        auto bytes = std::make_unique<uint8_t[]>(size);
        bytes[0] = static_cast<uint8_t>(groups * 2 + 1);
        for (size_t i = 0; i < count; ++i)
          for (unsigned bit = 0; bit < width; ++bit)
            bytes[1 + (i * width + bit) / 8] |= static_cast<uint8_t>(((value(i) >> bit) & 1U) << ((i * width + bit) % 8));
        for (const size_t chunk : {size_t{1}, size_t{5}, size_t{8}, count}) {
          for (const size_t skip : {size_t{0}, size_t{1}, size_t{8}, count - 1}) {
            if (skip >= count) continue;
            decoder.Reset({bytes.get(), size}, width);
            decoder.Skip(static_cast<uint32_t>(skip));
            auto out = std::make_unique<uint32_t[]>(count - skip);
            for (size_t at = skip; at < count; at += std::min(chunk, count - at)) decoder.Read({out.get() + (at - skip), std::min(chunk, count - at)});
            for (size_t i = skip; i < count; ++i) CHECK(out[i - skip] == value(i));
          }
        }
        // All groups are there if the run promises no more of them.
        if (payload == groups * width) continue;
        decoder.Reset({bytes.get(), size}, width);
        std::vector<uint32_t> all(there + 1);
        decoder.Read(std::span(all).first(there));
        CHECK(decoder.finished());
        CHECK(rejects([&] { decoder.Read(std::span(all).first(1)); }));
        decoder.Reset({bytes.get(), size}, width);
        CHECK(rejects([&] { decoder.Skip(static_cast<uint32_t>(there + 1)); }));
      }
    }
  }
}

int main() {
  RUN(SharedTypesCannotGrowASchemaWithoutLimit());
  RUN(BooleanPages());
  RUN(BlockCodecs());
  RUN(EncodedBlocks());
  RUN(SnappyTagsAtOnceAndOneByOne());
  RUN(Lz4SequencesAtOnceAndOneByOne());
  RUN(NamesInAnArrowSchemaAreLimited());
  RUN(GzipPages());
  RUN(AttachOffsetsAfterReadingAPage());
  RUN(PageReuseChecksTheSecondRead());
  RUN(SparseDictionaryRead());
  RUN(ZeroSizePageDoesNotReuseDictionaryIndices());
  RUN(DeltaInputs());
  RUN(ShortLastRuns());
  // Published Parquet example: 0..7 at width 3, then three repeated fives.
  const uint8_t wire[] = {3, 0x88, 0xc6, 0xfa, 6, 5};
  RleDecoder decoder;
  decoder.Reset(wire, 3);
  std::array<uint32_t, 11> actual;
  actual.fill(0xfeedbeef);
  decoder.Read(std::span(actual).first(3));
  CHECK(actual[3] == 0xfeedbeef);
  decoder.Read(std::span(actual).subspan(3));
  CHECK((actual == std::array<uint32_t, 11>{0, 1, 2, 3, 4, 5, 6, 7, 5, 5, 5}));

  // Cross packed groups and repeated runs from every partial-group position.
  const uint8_t mixed[]{5, 0x88, 0xc6, 0xfa, 0x88, 0xc6, 0xfa, 6, 5, 3, 0x88, 0xc6, 0xfa};
  for (unsigned start = 0; start < 8; ++start) {
    for (unsigned end = start; end < 27; ++end) {
      decoder.Reset(mixed, 3);
      decoder.Read(std::span(actual).first(start));
      decoder.Skip(end - start);
      decoder.Read(std::span(actual).first(1));
      CHECK(actual[0] == (end < 16 ? end % 8 : end < 19 ? 5 : end - 19));
    }
  }

  const uint8_t zero[] = {16};
  decoder.Reset(zero, 0);
  std::array<int16_t, 8> levels;
  decoder.Read(levels);
  CHECK((levels == std::array<int16_t, 8>{}));
  const uint8_t single[]{2, 7};
  decoder.Reset(single, 3);
  decoder.Read(std::span(actual).first(1));
  CHECK(actual[0] == 7 && decoder.finished());
  const uint8_t nullable[] = {3, 0x95};
  decoder.Reset(nullable, 1);
  decoder.Read(std::span(levels).first(3));
  decoder.Read(std::span(levels).subspan(3));
  CHECK((levels == std::array<int16_t, 8>{1, 0, 1, 0, 1, 0, 0, 1}));

  const uint8_t mixed_runs[] = {12, 1, 4, 0, 3, 0x95};
  decoder.Reset(mixed_runs, 1);
  CHECK(!decoder.ConsumeRepeated(0, 2));
  CHECK(decoder.ConsumeRepeated(1, 4));
  CHECK(!decoder.ConsumeRepeated(1, 3));
  decoder.Read(std::span(levels).first(4));
  CHECK((std::array<int16_t, 4>{levels[0], levels[1], levels[2], levels[3]} ==
         std::array<int16_t, 4>{1, 1, 0, 0}));
  CHECK(!decoder.ConsumeRepeated(1, 1));
  decoder.Read(levels);
  CHECK((levels == std::array<int16_t, 8>{1, 0, 1, 0, 1, 0, 0, 1}));

  // A bit-at-a-time fixture packs one literal run, independently of block decoding.
  for (unsigned width = 0; width <= 32; ++width) {
    std::vector<uint32_t> expected(1051), values(expected.size());
    std::vector<uint8_t> encoded(2 + 132 * width);
    encoded[0] = 0x89; encoded[1] = 2;  // 132 groups, 1056 values.
    const uint32_t mask = width == 32 ? UINT32_MAX : (uint32_t{1} << width) - 1;
    for (std::size_t i = 0; i < expected.size(); ++i) {
      expected[i] = (i < 170 || i >= 800) ? mask : (i * 2654435761U) & mask;
      for (unsigned bit = 0; bit < width; ++bit) {
        const auto offset = i * width + bit;
        encoded[2 + offset / 8] |= ((expected[i] >> bit) & 1U) << (offset % 8);
      }
    }
    decoder.Reset(encoded, width);
    decoder.Read(std::span(values).first(1));
    decoder.Read(std::span(values).subspan(1, 176));
    decoder.Read(std::span(values).subspan(177, 3));
    decoder.Read(std::span(values).subspan(180));
    CHECK(values == expected);

    // End each packed run at the allocation boundary. Short runs exercise
    // bounded loads even when the first group is also the last one.
    constexpr unsigned first = 200;  // Eight-aligned and in the non-constant part of the fixture.
    for (unsigned groups = 1; groups <= 16; ++groups) {
      const auto size = 1 + groups * width;
      auto bytes = std::make_unique<uint8_t[]>(size);
      bytes[0] = 2 * groups + 1;
      std::memcpy(bytes.get() + 1, encoded.data() + 2 + (first / 8) * width, size - 1);
      for (unsigned skip = 0; skip < 8; ++skip) {
        decoder.Reset({bytes.get(), size}, width);
        decoder.Skip(skip);
        const auto count = groups * 8 - skip;
        auto out = std::make_unique<uint32_t[]>(count + 1);
        out[0] = 0xfeedbeef;
        decoder.Read({out.get() + 1, count});
        CHECK(out[0] == 0xfeedbeef && decoder.finished());
        CHECK(std::equal(out.get() + 1, out.get() + 1 + count, expected.begin() + first + skip));
      }
      decoder.Reset({bytes.get(), size - 1}, width);
      bool truncated = false;
      try { decoder.Read(std::span(values).first(groups * 8)); }
      catch (const EngineError& e) { truncated = e.code() == ErrorCode::Invalid; }
      CHECK(truncated);
    }
  }

  // Byte-aligned dictionary widths: exact allocation ends, deliberately offset
  // input and output, and pulls that split a packed group. An independent
  // byte writer supplies unsigned extrema; ASan detects any full-vector overread.
  for (unsigned width : {8U, 16U}) {
    for (std::size_t count : {8, 24, 32, 40, 1032}) {
      for (std::size_t offset = 0; offset < 16; ++offset) {
        const auto groups = count / 8;
        const std::size_t header_bytes = groups < 64 ? 1 : 2;
        const auto size = header_bytes + count * (width / 8);
        auto bytes = std::make_unique<uint8_t[]>(offset + size);
        auto* encoded = bytes.get() + offset;
        const auto header = groups * 2 + 1;
        encoded[0] = header_bytes == 1 ? header : (header & 127) | 128;
        if (header_bytes == 2) encoded[1] = header >> 7;
        constexpr std::array<uint32_t, 8> pattern{0, 1, 127, 128, 255, 256, 32768, 65535};
        const auto mask = width == 8 ? 255U : 65535U;
        for (std::size_t i = 0; i < count; ++i) {
          const auto value = pattern[i % pattern.size()] & mask;
          encoded[header_bytes + i * (width / 8)] = value & 255;
          if (width == 16) encoded[header_bytes + i * 2 + 1] = value >> 8;
        }
        for (std::size_t chunk : {1, 7, 8, 9, 31, 1024}) {
          auto values = std::make_unique<uint32_t[]>(count + 1);
          values[0] = 0xfeedbeef;
          decoder.Reset({encoded, size}, width);
          for (std::size_t begin = 0; begin < count;) {
            const auto n = std::min(chunk, count - begin);
            decoder.Read({values.get() + 1 + begin, n});
            begin += n;
          }
          CHECK(values[0] == 0xfeedbeef);
          for (std::size_t i = 0; i < count; ++i)
            CHECK(values[i + 1] == (pattern[i % pattern.size()] & mask));
        }
      }
    }
  }

  // Zero-length/overflowed headers, incomplete varints, missing run payloads.
  for (const std::vector<uint8_t> bad : {
       std::vector<uint8_t>{}, {0}, {1}, {0x80}, {0xff, 0xff, 0xff, 0xff, 0xff},
       {0x81, 0x80, 0x80, 0x80, 2}, {3}, {2}}) {
    bool rejected = false;
    try {
      decoder.Reset(bad, 3);
      decoder.Read(std::span(actual).first(1));
    } catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
    CHECK(rejected);
  }
  bool rejected = false;
  try { decoder.Reset(wire, 33); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
  CHECK(rejected);
}
