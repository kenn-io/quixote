// SPDX-License-Identifier: MIT
// DELTA_LENGTH_BYTE_ARRAY pages from untrusted files, read through every path
// that decodes their lengths.
#include "check.h"
#include "parquet/column.h"
#include "quixote/error.h"
#include <cstring>
#include <string>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::detail::parquet_scan;

namespace {
void Varint(std::vector<uint8_t>& out, uint64_t value) {
  while (value > 127) { out.push_back((value & 127) | 128); value >>= 7; }
  out.push_back(value);
}

// One uncompressed V1 page of required strings. Lengths are packed in 32 bits.
std::vector<uint8_t> StringPage(uint32_t rows, const std::vector<uint32_t>& lengths, std::string_view payload) {
  std::vector<uint8_t> body{128, 1, 4};
  Varint(body, lengths.size());
  Varint(body, (uint64_t(lengths[0]) << 1) & UINT32_MAX);
  if (lengths.size() > 1) {
    body.insert(body.end(), {0, 32, 0, 0, 0});  // Minimum 0, one used miniblock.
    const auto start = body.size();
    body.resize(start + 32 * 4);
    for (size_t i = 1; i < lengths.size(); ++i) {
      const uint32_t difference = lengths[i] - lengths[i - 1];
      std::memcpy(body.data() + start + (i - 1) * 4, &difference, 4);
    }
  }
  body.insert(body.end(), payload.begin(), payload.end());
  std::vector<uint8_t> page{0x15, 0, 0x15};
  Varint(page, body.size() * 2); page.push_back(0x15);
  Varint(page, body.size() * 2); page.insert(page.end(), {0x2c, 0x15});
  Varint(page, rows * 2); page.insert(page.end(), {0x15, 12, 0x15, 6, 0x15, 6, 0, 0});
  page.insert(page.end(), body.begin(), body.end());
  return page;
}

enum class Path { Read, Select, SelectNothing, Filter, FilterProject };

// The strings each path yields, joined by '|', or "invalid".
std::string Decode(const std::vector<uint8_t>& bytes, uint32_t rows, Path path) {
  auto ledger = std::make_shared<MemoryLedger>();
  std::string joined;
  try {
    auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
    BudgetResource resource(budget);
    std::pmr::vector<int16_t> levels(&resource);
    std::pmr::vector<uint32_t> indices(&resource);
    ZstdDecoder zstd(budget);
    ColumnReader reader(budget, zstd, Type::Utf8, false, rows, Codec::Uncompressed, {0, false});
    const StringPredicate nonempty = [] { StringPredicate p; p.require_empty = false; return p; }();
    if (path >= Path::Filter) reader.SetStringFilter({&nonempty, 1}, path == Path::FilterProject);
    PageInput input(budget, 0, bytes.size());
    size_t quantum = SIZE_MAX;
    while (!reader.Prepare(input, quantum)) {
      auto target = input.read_buffer();
      std::memcpy(target.data(), bytes.data() + input.read_offset(), target.size());
      input.CompleteRead();
    }
    std::vector<uint32_t> selection;
    for (uint32_t row = path == Path::SelectNothing ? rows : 1; row < rows; ++row) selection.push_back(row);
    Column column;
    if (path == Path::Read) column = reader.Read(rows, levels);
    else if (path < Path::Filter) column = reader.ReadSelected(rows, selection, levels, indices);
    else {
      std::vector<uint64_t> matches{(uint64_t{1} << rows) - 1};
      const auto positions = reader.FilterStrings(rows, levels, matches);
      if (path == Path::Filter) return std::to_string(matches[0]);
      selection.clear();
      for (uint32_t row = 0; row < rows; ++row) if ((matches[0] >> row) & 1) selection.push_back(row);
      column = reader.GatherStrings(positions, selection);
    }
    const auto count = path == Path::Read ? rows : uint32_t(selection.size());
    const auto* ends = reinterpret_cast<const int32_t*>(column.offsets.data());
    for (uint32_t i = 0; i < count; ++i) {
      if (i) joined += '|';
      joined.append(reinterpret_cast<const char*>(column.values.data()) + ends[i], ends[i + 1] - ends[i]);
    }
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::Invalid);
    joined = "invalid";
  }
  CHECK(ledger->stats().working_live_bytes == 0);
  return joined;
}
}

int main() {
  const auto good = StringPage(4, {2, 0, 3, 1}, "abcdef");
  CHECK(Decode(good, 4, Path::Read) == "ab||cde|f");
  CHECK(Decode(good, 4, Path::Select) == "|cde|f");
  CHECK(Decode(good, 4, Path::SelectNothing).empty());
  CHECK(Decode(good, 4, Path::Filter) == "13");
  CHECK(Decode(good, 4, Path::FilterProject) == "ab|cde|f");

  const std::vector<std::vector<uint8_t>> damaged{
      StringPage(4, {2, 0, 3, 1}, "abcde"),       // One byte missing.
      StringPage(4, {2, 0, 3, 1}, "abcdefg"),     // One byte extra.
      StringPage(4, {2, UINT32_MAX, 4, 1}, "abcdef"),  // Negative, with the right sum.
      StringPage(4, {0x40000000, 0x40000000, 0x40000000, 0x40000006}, "abcdef"),  // The right sum modulo 2^32.
      StringPage(4, {2, 0, 4}, "abcdef"),         // Fewer lengths than rows.
      StringPage(3, {2, 0, 3, 1}, "abcdef"),      // More lengths than rows.
  };
  for (const auto& page : damaged)
    for (auto path : {Path::Read, Path::Select, Path::SelectNothing, Path::Filter, Path::FilterProject})
      CHECK(Decode(page, &page == &damaged.back() ? 3 : 4, path) == "invalid");
}
