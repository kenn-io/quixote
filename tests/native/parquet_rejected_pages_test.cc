// SPDX-License-Identifier: MIT
// A column chunk whose dictionary holds no match, followed by pages in other
// encodings that do. Writers rarely mix them, so the pages are built here.
#include "check.h"
#include "expression.h"
#include "kernels.h"
#include "parquet/column.h"
#include "quixote/error.h"
#include <cstring>
#include <optional>
#include <string>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::detail::parquet_scan;

namespace {
using Bytes = std::vector<uint8_t>;
enum Encoding { Plain = 0, DeltaInteger = 5, DeltaLength = 6, DeltaBytes = 7, Dictionary = 8 };

void Varint(Bytes& out, uint64_t value) {
  while (value > 127) { out.push_back((value & 127) | 128); value >>= 7; }
  out.push_back(value);
}
void Append(Bytes& out, const Bytes& more) { out.insert(out.end(), more.begin(), more.end()); }

Bytes MakePage(int type, uint32_t rows, int encoding, const Bytes& body) {
  Bytes page{0x15, static_cast<uint8_t>(type * 2), 0x15};
  Varint(page, body.size() * 2); page.push_back(0x15);
  Varint(page, body.size() * 2); page.insert(page.end(), {uint8_t(type == 2 ? 0x4c : 0x2c), 0x15});
  Varint(page, rows * 2); page.insert(page.end(), {0x15, static_cast<uint8_t>(encoding * 2)});
  if (type == 0) page.insert(page.end(), {0x15, 6, 0x15, 6});
  page.insert(page.end(), {0, 0});
  Append(page, body);
  return page;
}
// Up to eight rows. A set bit of valid marks a row that has a value.
Bytes Levels(std::optional<uint8_t> valid) { return valid ? Bytes{2, 0, 0, 0, 3, *valid} : Bytes{}; }

Bytes PlainInts(const std::vector<int32_t>& values) {
  Bytes out(values.size() * 4);
  std::memcpy(out.data(), values.data(), out.size());
  return out;
}
Bytes DeltaInts(const std::vector<int32_t>& values) {
  Bytes out{128, 1, 4};
  Varint(out, values.size());
  Varint(out, (uint32_t(values[0]) << 1) ^ uint32_t(values[0] >> 31));
  if (values.size() < 2) return out;
  out.insert(out.end(), {0, 32, 0, 0, 0});  // Minimum 0, one used miniblock of 32 bits.
  Bytes packed(32 * 4);
  for (size_t i = 1; i < values.size(); ++i) {
    const uint32_t difference = uint32_t(values[i]) - uint32_t(values[i - 1]);
    std::memcpy(packed.data() + (i - 1) * 4, &difference, 4);
  }
  Append(out, packed);
  return out;
}
Bytes PlainStrings(const std::vector<std::string>& values) {
  Bytes out;
  for (const auto& v : values) {
    Append(out, PlainInts({static_cast<int32_t>(v.size())}));
    out.insert(out.end(), v.begin(), v.end());
  }
  return out;
}
Bytes DeltaStrings(const std::vector<std::string>& values, bool prefixes) {
  std::vector<int32_t> lengths;
  for (const auto& v : values) lengths.push_back(static_cast<int32_t>(v.size()));
  Bytes out = prefixes ? DeltaInts(std::vector<int32_t>(values.size())) : Bytes{};
  Append(out, DeltaInts(lengths));
  for (const auto& v : values) out.insert(out.end(), v.begin(), v.end());
  return out;
}
// IDs below four, in one run of eight.
Bytes Ids(const std::vector<int>& ids) {
  Bytes out{2, 3, 0, 0};
  for (size_t i = 0; i < ids.size(); ++i) out[2 + i / 4] |= ids[i] << (2 * (i % 4));
  return out;
}

// What the reader yields for each page: "skip N", or its values.
std::string Read(const Bytes& chunk, Type type, uint32_t rows, bool nullable, int32_t wanted) {
  auto ledger = std::make_shared<MemoryLedger>();
  std::string seen;
  try {
    auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
    BudgetResource resource(budget);
    std::pmr::vector<int16_t> levels(&resource);
    std::pmr::vector<uint32_t> indices(&resource);
    ZstdDecoder zstd(budget);
    const bool text = type.has_byte_offsets();
    ColumnReader reader(budget, zstd, type, nullable, rows, Codec::Uncompressed, {uint8_t(text ? 0 : 4), false});
    BoundPlan filter;
    auto column = std::make_shared<BoundExpr>(BoundExpr{Op::Column, type, nullable});
    auto literal = std::make_shared<BoundExpr>(BoundExpr{Op::Literal, type, false});
    literal->value = wanted;
    auto equal = std::make_shared<BoundExpr>(BoundExpr{Op::Equal, Type::Boolean, nullable});
    equal->left = column;
    equal->right = literal;
    filter.predicates.push_back(equal);
    const StringPredicate empty = [] { StringPredicate p; p.require_empty = true; return p; }();
    if (text) reader.SetStringFilter({&empty, 1}, true);
    reader.SkipRejectedPages(&filter, rows);
    PageInput input(budget, 0, chunk.size());
    size_t quantum = SIZE_MAX;
    for (uint32_t row = 0; row < rows;) {
      while (!reader.Prepare(input, quantum)) {
        auto target = input.read_buffer();
        std::memcpy(target.data(), chunk.data() + input.read_offset(), target.size());
        input.CompleteRead();
      }
      if (!seen.empty()) seen += "; ";
      const auto rejected = reader.RejectedRows();
      const auto count = rejected ? rejected : reader.BatchSize();
      row += count;
      if (rejected) {
        reader.Skip(count, levels, indices);
        seen += "skip " + std::to_string(count);
        continue;
      }
      if (text && reader.CanFilterStrings()) {
        std::vector<uint64_t> matches{(uint64_t{1} << count) - 1};
        reader.FilterStrings(count, levels, matches);
        seen += "matches " + std::to_string(matches[0]);
        continue;
      }
      const auto values = reader.Read(count, levels);
      for (uint32_t i = 0; i < count; ++i) {
        if (i) seen += ' ';
        const auto* valid = reinterpret_cast<const uint8_t*>(values.validity.data());
        int32_t value = 0;
        if (text) {
          const auto* ends = reinterpret_cast<const int32_t*>(values.offsets.data());
          value = ends[i + 1] - ends[i];
        } else std::memcpy(&value, values.values.data() + 4 * i, 4);
        seen += valid && !(valid[i / 8] >> (i % 8) & 1) ? "null" : std::to_string(value);
      }
    }
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::Invalid);
    seen = "invalid";
  }
  CHECK(ledger->stats().working_live_bytes == 0);
  return seen;
}
Bytes Chunk(std::initializer_list<Bytes> pages) {
  Bytes out;
  for (const auto& page : pages) Append(out, page);
  return out;
}
Bytes WithNulls(uint8_t valid, const Bytes& values) {
  Bytes out = Levels(valid);
  Append(out, values);
  return out;
}
}

int main() {
  // 40 is in no entry, but in both pages that follow the dictionary's.
  const auto entries = MakePage(2, 2, Plain, PlainInts({7, 9}));
  const auto coded = MakePage(0, 4, Dictionary, Ids({0, 1, 0, 1}));
  const auto ints = Chunk({entries, coded, MakePage(0, 4, DeltaInteger, DeltaInts({41, 40, 42, 40})), MakePage(0, 3, Plain, PlainInts({1, 40, 2})), coded});
  CHECK(Read(ints, Type::Int32, 15, false, 40) == "skip 4; 41 40 42 40; 1 40 2; skip 4");
  CHECK(Read(ints, Type::Int32, 15, false, 9) == "7 9 7 9; 41 40 42 40; 1 40 2; 7 9 7 9");

  // The filter keeps no null, so rows without a value go with the page. In a
  // page that is read, they stay in place.
  const auto nulls = Chunk({entries, MakePage(0, 4, Dictionary, WithNulls(0b1010, Ids({0, 1}))),
                            MakePage(0, 4, DeltaInteger, WithNulls(0b0110, DeltaInts({40, 41})))});
  CHECK(Read(nulls, Type::Int32, 8, true, 40) == "skip 4; null 40 41 null");
  CHECK(Read(nulls, Type::Int32, 8, true, 7) == "null 7 null 9; null 40 41 null");

  // Impala 1.2 leaves out the last bytes of a page if no value needs them, although its run promises whole groups of eight.
  // Five numbers of five bits take four bytes. Three hold only four numbers.
  const auto short_run = [&](Bytes bits) {
    Bytes body{5, 3};
    Append(body, bits);
    return Chunk({entries, MakePage(0, 5, Dictionary, body)});
  };
  CHECK(Read(short_run({0x01, 0x84, 0x00, 0x00, 0x00}), Type::Int32, 5, false, 9) == "9 7 9 9 7");
  CHECK(Read(short_run({0x01, 0x84, 0x00, 0x00}), Type::Int32, 5, false, 9) == "9 7 9 9 7");
  CHECK(Read(short_run({0x01, 0x84, 0x00}), Type::Int32, 5, false, 9) == "invalid");

  // The same for text and the filter s = ''. Delta-length and PLAIN pages are
  // filtered in place, and the last encoding is decoded first.
  const std::vector<std::string> some{"a", "", "bc", ""};
  const auto text_entries = MakePage(2, 2, Plain, PlainStrings({"x", "yz"}));
  for (auto type : {Type::Utf8, Type::LargeUtf8()}) {
    const auto text = Chunk({text_entries, coded, MakePage(0, 4, DeltaLength, DeltaStrings(some, false)), MakePage(0, 4, Plain, PlainStrings(some)), coded});
    CHECK(Read(text, type, 16, false, 0) == "skip 4; matches 10; matches 10; skip 4");
  }
  const auto prefixed = Chunk({text_entries, coded, MakePage(0, 4, DeltaBytes, DeltaStrings(some, true))});
  CHECK(Read(prefixed, Type::Utf8, 8, false, 0) == "skip 4; 1 0 2 0");

  // A dictionary that is missing, empty or shorter than its page rejects nothing.
  CHECK(Read(coded, Type::Int32, 4, false, 40) == "invalid");
  CHECK(Read(Chunk({MakePage(2, 0, Plain, {}), coded}), Type::Int32, 4, false, 40) == "invalid");
  CHECK(Read(Chunk({MakePage(2, 1, Plain, PlainInts({7, 40})), coded}), Type::Int32, 4, false, 40) == "invalid");
  CHECK(Read(Chunk({MakePage(2, 0, Plain, {}), coded}), Type::Utf8, 4, false, 0) == "invalid");
}
