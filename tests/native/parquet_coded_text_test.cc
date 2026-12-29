// SPDX-License-Identifier: MIT
// Text columns that a reader hands over as numbers of dictionary entries, or with them beside the text for a stored table,
// against the text of the same pages. The pages are built here, so that numbers can also be wrong and two entries can have
// the same text.
#include "check.h"
#include "parquet/column.h"
#include "quixote/error.h"
#include "string_ops_view.h"
#include <cstring>
#include <iostream>
#include <optional>
#include <random>
#include <string>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::detail::parquet_scan;

namespace {
using Bytes = std::vector<uint8_t>;
enum Encoding { Plain = 0, Rle = 3, Numbers = 8 };
enum PageKind { Data = 0, Entries = 2 };

void Varint(Bytes& out, uint64_t value) {
  while (value > 127) { out.push_back((value & 127) | 128); value >>= 7; }
  out.push_back(uint8_t(value));
}
void Little32(Bytes& out, uint32_t value) { for (int i = 0; i < 4; ++i) out.push_back(uint8_t(value >> (8 * i))); }

Bytes Page(PageKind kind, uint32_t values, Encoding encoding, const Bytes& body) {
  Bytes page{0x15, uint8_t(kind * 2), 0x15};
  Varint(page, body.size() * 2); page.push_back(0x15);
  Varint(page, body.size() * 2); page.insert(page.end(), {uint8_t(kind == Entries ? 0x4c : 0x2c), 0x15});
  Varint(page, values * 2); page.insert(page.end(), {0x15, uint8_t(encoding * 2)});
  if (kind == Data) page.insert(page.end(), {0x15, Rle * 2, 0x15, Rle * 2});
  page.insert(page.end(), {0, 0});
  page.insert(page.end(), body.begin(), body.end());
  return page;
}
// One bit-packed run.
Bytes Packed(const std::vector<uint32_t>& values, unsigned width) {
  Bytes out;
  const size_t groups = (values.size() + 7) / 8, start = [&] { Varint(out, groups << 1 | 1); return out.size(); }();
  out.resize(start + groups * width);
  for (size_t i = 0; i < values.size(); ++i)
    for (unsigned bit = 0; bit < width; ++bit) out[start + (i * width + bit) / 8] |= ((values[i] >> bit) & 1) << ((i * width + bit) % 8);
  return out;
}
Bytes Texts(const std::vector<std::string>& texts) {
  Bytes out;
  for (const auto& text : texts) { Little32(out, uint32_t(text.size())); out.insert(out.end(), text.begin(), text.end()); }
  return out;
}
// The rows of a nullable column, as numbers of entries or as text.
Bytes DataPage(const std::vector<std::optional<uint32_t>>& rows, unsigned width, const std::vector<std::string>* plain) {
  std::vector<uint32_t> levels, numbers;
  std::vector<std::string> texts;
  for (const auto& row : rows) {
    levels.push_back(row.has_value());
    if (row) { numbers.push_back(*row); if (plain) texts.push_back((*plain)[*row]); }
  }
  const auto packed = Packed(levels, 1);
  Bytes body;
  Little32(body, uint32_t(packed.size()));
  body.insert(body.end(), packed.begin(), packed.end());
  const auto values = plain ? Texts(texts) : Packed(numbers, width);
  if (!plain) body.push_back(uint8_t(width));
  body.insert(body.end(), values.begin(), values.end());
  return Page(Data, uint32_t(rows.size()), plain ? Plain : Numbers, body);
}

struct Reading {
  explicit Reading(const Bytes& chunk, int64_t rows, int64_t part_rows, int64_t stored_rows = 0)
      : chunk(chunk), budget(std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 24)), resource(budget),
        levels(&resource), indices(&resource), zstd(budget),
        reader(budget, zstd, Type::Utf8, true, rows, Codec::Uncompressed, {0, false}), input(budget, 0, chunk.size()) {
    reader.AllowCoded(part_rows);
    reader.KeepEntries(stored_rows);
  }
  void Prepare() {
    size_t quantum = SIZE_MAX;
    while (!reader.Prepare(input, quantum)) {
      quantum = SIZE_MAX;
      while (input.pending()) {
        const auto target = input.read_buffer().first(input.read_size());
        std::memcpy(target.data(), chunk.data() + input.read_offset(), target.size());
        input.AdvanceRead(target.size());
      }
    }
  }
  const Bytes& chunk;
  std::shared_ptr<QueryBudget> budget;
  BudgetResource resource;
  std::pmr::vector<int16_t> levels;
  std::pmr::vector<uint32_t> indices;
  ZstdDecoder zstd;
  ColumnReader reader;
  PageInput input;
};

std::string Show(const Column& column, size_t rows) {
  const StringColumnView view(column);
  std::string out;
  for (size_t i = 0; i < rows; ++i) { const auto text = view.Get(i); out += text ? '"' + std::string(*text) + "\" " : "null "; }
  return out;
}

// Whether the number of each row is that of an entry with its text.
bool EntriesFit(const Column& column, size_t rows) {
  const auto& entries = *TextEntriesOf(column);
  for (size_t i = 0; i < rows; ++i) {
    const auto text = StringAt(column, i);
    const auto number = entries.Number(column.offset + i);
    if (text && (number >= entries.dictionary->length || StringAt(entries.dictionary->columns.front(), number) != text)) return false;
  }
  return true;
}

void SameTextInBothForms() {
  size_t coded_batches = 0, text_batches = 0, stored_batches = 0;
  for (uint32_t seed = 0; seed < 300; ++seed) {
    std::mt19937 random(seed);
    const auto pick = [&](int low, int high) { return std::uniform_int_distribution<int>(low, high)(random); };
    std::vector<std::string> entries;
    for (int i = pick(1, 30); i; --i) entries.push_back(std::string(size_t(pick(0, 3)), char('a' + pick(0, 2))));
    const int nulls = pick(0, 2) * 4;
    auto chunk = Page(Entries, uint32_t(entries.size()), Plain, Texts(entries));
    int64_t total = 0;
    for (int page = 0, pages = pick(1, 4); page < pages; ++page) {
      std::vector<std::optional<uint32_t>> rows;
      for (int i = pick(1, 700); i; --i)
        rows.push_back(pick(0, 9) < nulls ? std::nullopt : std::optional(uint32_t(pick(0, int(entries.size()) - 1))));
      // A writer that gives up the dictionary goes on with plain pages.
      const auto more = DataPage(rows, 5, page == 3 ? &entries : nullptr);
      chunk.insert(chunk.end(), more.begin(), more.end());
      total += int64_t(rows.size());
    }
    Reading coded(chunk, total, total), text(chunk, total, 0), stored(chunk, total, 0, total);
    const NestedColumns *dictionary = nullptr, *stored_dictionary = nullptr;
    for (int64_t row = 0; row < total;) {
      coded.Prepare();
      text.Prepare();
      stored.Prepare();
      const auto count = uint32_t(pick(1, int(coded.reader.BatchSize())));
      std::vector<uint32_t> some;
      for (uint32_t i = 0; i < count; ++i) if (pick(0, 3)) some.push_back(i);
      const bool all = some.empty() || pick(0, 1);
      const auto selection = all ? std::optional<std::span<const uint32_t>>{} : std::optional(std::span<const uint32_t>(some));
      const auto expected = all ? text.reader.Read(count, text.levels) : text.reader.ReadSelected(count, some, text.levels, text.indices);
      const auto kept = all ? stored.reader.Read(count, stored.levels) : stored.reader.ReadSelected(count, some, stored.levels, stored.indices);
      CHECK(!Dictionary(kept) && !TextEntriesOf(expected) && Show(kept, all ? count : some.size()) == Show(expected, all ? count : some.size()));
      if (const auto* entries = TextEntriesOf(kept)) {
        CHECK(EntriesFit(kept, all ? count : some.size()) && (!stored_dictionary || stored_dictionary == entries->dictionary.get()));
        stored_dictionary = entries->dictionary.get();
        ++stored_batches;
      }
      auto found = coded.reader.ReadCoded(count, selection, coded.levels, coded.indices);
      if (found) {
        // All batches of a chunk refer to one dictionary.
        CHECK(Dictionary(*found) && (!dictionary || dictionary == found->children.get()));
        dictionary = found->children.get();
        ++coded_batches;
      } else {
        // Nothing was read, so the text is still there.
        found = all ? coded.reader.Read(count, coded.levels) : coded.reader.ReadSelected(count, some, coded.levels, coded.indices);
        ++text_batches;
      }
      CHECK(Show(*found, all ? count : some.size()) == Show(expected, all ? count : some.size()));
      row += count;
    }
  }
  CHECK(coded_batches > 1000 && text_batches > 50 && stored_batches > 1000);
}

void NumbersOutsideOfTheDictionaryAreRefused() {
  auto chunk = Page(Entries, 3, Plain, Texts({"a", "b", "c"}));
  std::vector<std::optional<uint32_t>> rows(64, 1);
  rows[40] = 3;
  const auto page = DataPage(rows, 2, nullptr);
  chunk.insert(chunk.end(), page.begin(), page.end());
  Reading reading(chunk, 64, 64);
  reading.Prepare();
  CHECK(Show(*reading.reader.ReadCoded(32, {}, reading.levels, reading.indices), 32).starts_with("\"b\" \"b\""));
  bool refused = false;
  try { reading.reader.ReadCoded(32, {}, reading.levels, reading.indices); }
  catch (const EngineError& error) { refused = error.code() == ErrorCode::Invalid; }
  CHECK(refused);
}

// Numbers pay if two rows share an entry, by an estimate from the batch for the whole part.
void TextWhereEntriesDoNotRepeat() {
  std::vector<std::string> entries;
  std::vector<std::optional<uint32_t>> rows;
  for (uint32_t i = 0; i < 100; ++i) entries.push_back("entry " + std::to_string(i));
  for (uint32_t i = 0; i < 200; ++i) rows.push_back(i % 100);
  auto chunk = Page(Entries, 100, Plain, Texts(entries));
  const auto page = DataPage(rows, 7, nullptr);
  chunk.insert(chunk.end(), page.begin(), page.end());
  const auto coded = [&](int64_t part_rows, size_t selected) {
    Reading reading(chunk, 200, part_rows);
    reading.Prepare();
    std::vector<uint32_t> some;
    for (uint32_t i = 0; i < selected; ++i) some.push_back(i);
    return reading.reader.ReadCoded(200, std::span<const uint32_t>(some), reading.levels, reading.indices).has_value();
  };
  CHECK(coded(200, 200) && !coded(199, 200) && !coded(200, 199) && coded(400, 100) && !coded(400, 0) && !coded(0, 200));
  // A stored table keeps the dictionary beside the texts. That has 790 bytes and 101 offsets, and each number one byte.
  const auto stored = [&](int64_t part_rows, size_t selected) {
    Reading reading(chunk, 200, 0, part_rows);
    reading.Prepare();
    std::vector<uint32_t> some;
    for (uint32_t i = 0; i < selected; ++i) some.push_back(i);
    return TextEntriesOf(reading.reader.ReadSelected(200, some, reading.levels, reading.indices)) != nullptr;
  };
  CHECK(stored(1194, 200) && !stored(1193, 200) && stored(2388, 100) && !stored(2387, 100) && !stored(2388, 0) && !stored(0, 200));
}

// Parts of a row group refer to the dictionary that one of them has handed on, but only if theirs has the same texts.
void PartsShareTheirDictionary() {
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  CommonDictionaries all(&resource);
  const auto make = [&](std::vector<std::string> texts) {
    return NestedColumns::MakeDictionary(budget, Type::Utf8, texts.size(), MakeStrings(budget, texts.size(), 4, [&](size_t i) -> StringValue { return texts[i]; }));
  };
  auto first = all.Common(3, 1, make({"a", "bc"}));
  CHECK(all.Common(3, 1, make({"a", "bc"})) == first);
  for (const auto& texts : std::vector<std::vector<std::string>>{{"a", "bd"}, {"ab", "c"}, {"a", "bc", ""}}) {
    const auto other = make(texts);
    CHECK(all.Common(3, 1, other) == other);
    CHECK(all.Common(3, 1, first) == first);
  }
  const auto of_another_group = make({"a", "bc"}), of_another_column = make({"a", "bc"});
  CHECK(all.Common(4, 1, of_another_group) == of_another_group && all.Common(3, 2, of_another_column) == of_another_column);
  // It keeps no dictionary that nothing else refers to.
  const std::weak_ptr<const NestedColumns> gone = first;
  first.reset();
  CHECK(gone.expired());
  const auto next = make({"a", "bc"});
  CHECK(all.Common(3, 1, next) == next);
}
}  // namespace

int main() {
  try {
    SameTextInBothForms();
    NumbersOutsideOfTheDictionaryAreRefused();
    TextWhereEntriesDoNotRepeat();
    PartsShareTheirDictionary();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
