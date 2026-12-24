// SPDX-License-Identifier: MIT
// A reader that begins in the middle of a column chunk leaves a large dictionary
// alone until a page needs it. The pages are built here to choose which ones do.
#include "check.h"
#include "expression.h"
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
enum Encoding { Plain = 0, BitPacked = 4, Dictionary = 8 };
enum PageKind { Data = 0, Entries = 2 };
constexpr uint32_t kRows = 4;  // of every data page
// The first read brings the header of the dictionary, but not all of its entries.
constexpr uint32_t kFirstRead = 64;
constexpr int32_t kEntries = 40;
static_assert(kEntries * 4 > kFirstRead);

void Varint(Bytes& out, uint64_t value) {
  while (value > 127) { out.push_back((value & 127) | 128); value >>= 7; }
  out.push_back(value);
}
void Append(Bytes& out, const Bytes& more) { out.insert(out.end(), more.begin(), more.end()); }
Bytes MakePage(int kind, int32_t values, int encoding, const Bytes& body) {
  Bytes page{0x15, uint8_t(kind * 2), 0x15};
  Varint(page, body.size() * 2); page.push_back(0x15);
  Varint(page, body.size() * 2); page.insert(page.end(), {uint8_t(kind == Entries ? 0x4c : 0x2c), 0x15});
  Varint(page, (uint32_t(values) << 1) ^ uint32_t(values >> 31));
  page.insert(page.end(), {0x15, uint8_t(encoding * 2)});
  if (kind == Data) page.insert(page.end(), {0x15, 6, 0x15, 6});
  page.insert(page.end(), {0, 0});
  Append(page, body);
  return page;
}
Bytes Ints(const std::vector<int32_t>& values) {
  Bytes out(values.size() * 4);
  std::memcpy(out.data(), values.data(), out.size());
  return out;
}
// Entry i is 100 + i.
Bytes DictionaryPage(int32_t entries, int encoding = Plain) {
  std::vector<int32_t> values;
  for (int32_t i = 0; i < entries; ++i) values.push_back(100 + i);
  return MakePage(Entries, entries, encoding, Ints(values));
}
// One group of eight IDs of two bits, of which the page declares four.
Bytes Coded(int a, int b, int c, int d) {
  return MakePage(Data, kRows, Dictionary, {2, 3, uint8_t(a | b << 2 | c << 4 | d << 6), 0});
}
Bytes Values(int32_t first) { return MakePage(Data, kRows, Plain, Ints({first, first + 1, first + 2, first + 3})); }
Bytes Chunk(std::initializer_list<Bytes> pages) {
  Bytes out;
  for (const auto& page : pages) Append(out, page);
  return out;
}

struct Options {
  bool put_off = true;
  size_t step = SIZE_MAX;      // Bytes that one read returns.
  std::optional<int32_t> wanted;  // Skip pages whose entries all differ from it.
  std::vector<PageLocation> index;
  Codec codec = Codec::Uncompressed;
  Type type = Type::Int32;
};
struct Result {
  std::string values;
  uint64_t bytes = 0;  // read from the chunk
};

// The values of rows [begin, rows), page by page, or the error.
Result Read(const Bytes& chunk, uint32_t rows, uint32_t begin, const Options& options = {}) {
  auto ledger = std::make_shared<MemoryLedger>();
  Result result;
  try {
    auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
    BudgetResource resource(budget);
    std::pmr::vector<int16_t> levels(&resource);
    std::pmr::vector<uint32_t> indices(&resource);
    ZstdDecoder zstd(budget);
    const bool boolean = options.type == Type::Boolean;
    ColumnReader reader(budget, zstd, options.type, false, rows, options.codec, {uint8_t(boolean ? 1 : 4), false});
    BoundPlan filter;
    if (options.wanted) {
      auto equal = std::make_shared<BoundExpr>(BoundExpr{Op::Equal, Type::Boolean, false});
      equal->left = std::make_shared<BoundExpr>(BoundExpr{Op::Column, options.type, false});
      auto literal = std::make_shared<BoundExpr>(BoundExpr{Op::Literal, options.type, false});
      literal->value = *options.wanted;
      equal->right = literal;
      filter.predicates.push_back(equal);
      reader.SkipRejectedPages(&filter, kEntries);
    }
    PageInput input(budget, 0, chunk.size(), kFirstRead);
    reader.StartAt(begin, options.index.empty() ? 0 : input.UseRange(options.index, begin, rows));
    if (options.put_off) input.PutOffDictionary();
    size_t quantum = SIZE_MAX;
    for (uint32_t row = begin; row < rows;) {
      do {
        while (!reader.Prepare(input, quantum)) {
          while (input.pending()) {
            const auto target = input.read_buffer().first(std::min(options.step, input.read_size()));
            std::memcpy(target.data(), chunk.data() + input.read_offset(), target.size());
            result.bytes += target.size();
            input.AdvanceRead(target.size());
          }
        }
      } while (!reader.SkipPrefix(levels, indices));
      if (!result.values.empty()) result.values += "; ";
      const auto rejected = reader.RejectedRows();
      const auto count = rejected ? rejected : reader.BatchSize();
      row += count;
      if (rejected) {
        reader.Skip(count, levels, indices);
        result.values += "skip " + std::to_string(count);
        continue;
      }
      const auto values = reader.Read(count, levels);
      for (uint32_t i = 0; i < count; ++i) {
        int32_t value;
        std::memcpy(&value, values.values.data() + 4 * (values.offset + i), 4);
        result.values += (i ? " " : "") + std::to_string(value);
      }
    }
  } catch (const EngineError& error) {
    result.values = error.code() == ErrorCode::Invalid ? "invalid: " : "not implemented: ";
    result.values += error.what();
  }
  CHECK(ledger->stats().working_live_bytes == 0);
  return result;
}

// The place of every data page, as an offset index has it.
std::vector<PageLocation> Index(const Bytes& dictionary, const std::vector<Bytes>& pages) {
  std::vector<PageLocation> index;
  auto offset = int64_t(dictionary.size());
  for (const auto& page : pages) {
    PageLocation location{};
    location.offset = offset;
    location.size = page.size();
    location.first_row = index.size() * kRows;
    location.rows = kRows;
    index.push_back(location);
    offset += page.size();
  }
  return index;
}

void ReadsOnFirstUse() {
  const auto large = DictionaryPage(kEntries);
  const std::vector<Bytes> pages{Coded(0, 1, 2, 3), Values(10), Coded(3, 2, 1, 0), Values(20), Coded(1, 1, 2, 2)};
  auto chunk = large;
  for (const auto& page : pages) Append(chunk, page);
  const std::string all = "100 101 102 103; 10 11 12 13; 103 102 101 100; 20 21 22 23; 101 101 102 102";
  for (size_t step : {size_t(1), size_t(50), SIZE_MAX}) {
    for (bool indexed : {false, true}) {
      Options now{.put_off = false, .step = step}, late{.step = step};
      if (indexed) now.index = late.index = Index(large, pages);
      CHECK(Read(chunk, 20, 0, now).values == all);
      CHECK(Read(chunk, 20, 0, late).values == all);
      // From inside a page with indices, from a PLAIN page before one, and from the last page.
      CHECK(Read(chunk, 20, 2, late).values == "102 103" + all.substr(15));
      CHECK(Read(chunk, 20, 5, late).values == "11 12 13" + all.substr(28));
      CHECK(Read(chunk, 20, 18, late).values == "102 102");
      // The first read brings the header of the dictionary and a part of it. No other byte is read twice.
      CHECK(Read(chunk, 20, 2, late).bytes <= kFirstRead + chunk.size());
      // No page of these rows needs the dictionary.
      const auto last = Chunk({large, pages[0], pages[1], pages[3]});
      if (indexed) now.index = late.index = Index(large, {pages[0], pages[1], pages[3]});
      const auto skipped = Read(last, 12, 5, late), read = Read(last, 12, 5, now);
      CHECK(skipped.values == "11 12 13; 20 21 22 23" && read.values == skipped.values);
      CHECK(read.bytes >= large.size());
      CHECK(skipped.bytes <= kFirstRead + last.size() - large.size());
    }
  }
  // A small dictionary comes with its header, and is there before any page asks.
  const auto small = Chunk({DictionaryPage(4), pages[0], pages[1], pages[2]});
  const auto found = Read(small, 12, 5);
  CHECK(found.values == "11 12 13; 103 102 101 100" && found.bytes == small.size());
}

// The scan makes the first read of a column larger when reads are slow. That
// must not bring the dictionary that the reader puts off.
void WidensNoReadOfADictionary() {
  constexpr int64_t length = 5 * PageInput::kLookahead;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  for (bool put_off : {false, true}) {
    PageInput input(budget, 0, length);
    if (put_off) input.PutOffDictionary();
    CHECK(!input.Prepare());
    input.WidenProbe(length);
    CHECK(input.read_size() == (put_off ? PageInput::kLookahead : length));
  }
}

void SkipsRejectedPages() {
  const auto large = DictionaryPage(kEntries);
  const std::vector<Bytes> pages{Coded(0, 1, 2, 3), Values(10), Coded(3, 2, 1, 0), Values(20), Coded(1, 1, 2, 2)};
  auto chunk = large;
  for (const auto& page : pages) Append(chunk, page);
  // 12 is no entry, so the pages with indices hold no match. The dictionary says so
  // only once it is read, for the first of them.
  for (const auto& index : {std::vector<PageLocation>{}, Index(large, pages)}) {
    CHECK(Read(chunk, 20, 5, {.wanted = 12, .index = index}).values == "11 12 13; skip 4; 20 21 22 23; skip 4");
    CHECK(Read(chunk, 20, 5, {.wanted = 101, .index = index}).values == "11 12 13; 103 102 101 100; 20 21 22 23; 101 101 102 102");
  }
}

// A page that needs a damaged dictionary fails as it does without waiting.
void DamagedDictionaries() {
  const auto good = DictionaryPage(kEntries), coded = Coded(0, 1, 2, 3), plain = Values(10);
  const auto body = Ints(std::vector<int32_t>(kEntries, 7));
  const auto missing_values = MakePage(Entries, kEntries + 1, Plain, body);
  const auto packed = DictionaryPage(kEntries, BitPacked);
  const auto negative = MakePage(Entries, -1, Plain, body);
  const auto empty = MakePage(Entries, 0, Plain, body);
  struct Case { Bytes chunk; std::string error; Options options = {}; };
  const Case cases[]{
      {Chunk({coded, plain, coded}), "invalid: Parquet dictionary indices precede dictionary"},
      {Chunk({missing_values, coded, plain, coded}), "invalid: truncated Parquet dictionary"},
      {Chunk({packed, coded, plain, coded}), "invalid: invalid Parquet dictionary encoding"},
      {Chunk({negative, coded, plain, coded}), "invalid: Parquet page exceeds its declared row count"},
      {Chunk({empty, coded, plain, coded}), "invalid: Parquet dictionary index out of bounds"},
      {Chunk({good, good, coded, plain, coded}), "invalid: invalid Parquet dictionary page order"},
      {Chunk({good, coded, good, plain, coded}), "invalid: invalid Parquet dictionary page order"},
      {Chunk({coded, good, plain, coded}), "invalid: invalid Parquet dictionary page order"},
      {Chunk({good, coded, plain, coded}), "invalid: ", {.codec = Codec::Zstd}},
      {Chunk({good, coded, plain, coded}), "not implemented: unsupported Parquet Boolean dictionary", {.type = Type::Boolean}},
  };
  for (const auto& test : cases) {
    // Begin in the PLAIN page, but for the codec, which could not read that page either.
    const uint32_t begin = test.options.codec == Codec::Zstd ? 8 : 5;
    auto now = test.options;
    now.put_off = false;
    const auto expected = Read(test.chunk, 12, begin, now).values, found = Read(test.chunk, 12, begin, test.options).values;
    CHECK(expected.starts_with(test.error));
    CHECK(found == expected);
  }
  // Nor may a dictionary follow the last page.
  {
    const auto chunk = Chunk({plain, good});
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    PageInput input(budget, 0, chunk.size(), kFirstRead);
    input.PutOffDictionary();
    auto read = [&] {
      std::memcpy(input.read_buffer().data(), chunk.data() + input.read_offset(), input.read_size());
      input.CompleteRead();
    };
    while (!input.Prepare()) read();
    input.Take();
    std::string error;
    try {
      while (!input.FinishChunk()) read();
    } catch (const EngineError& e) { error = e.what(); }
    CHECK(error == "extra pages after declared Parquet leaf count");
  }
  // The header is checked in any case. Values that no page uses are not.
  CHECK(Read(Chunk({packed, coded, plain}), 8, 5).values == "invalid: invalid Parquet dictionary encoding");
  CHECK(Read(Chunk({missing_values, coded, plain}), 8, 5).values == "11 12 13");
}
}

int main() {
  ReadsOnFirstUse();
  WidensNoReadOfADictionary();
  SkipsRejectedPages();
  DamagedDictionaries();
}
