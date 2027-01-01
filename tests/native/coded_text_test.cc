// SPDX-License-Identifier: MIT
// A scan can hand over text keys as numbers of dictionary entries. Every grouping must do the same with them as
// with the text of each row.
#include "array_fixture.h"
#include "check.h"
#include "expression.h"
#include "grouping.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "string_ops_view.h"
#include "utf8.h"
#include <iostream>
#include <optional>
#include <random>
#include <string>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Memory {
  explicit Memory(uint64_t limit = uint64_t{1} << 28)
      : budget(std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit)), resource(budget) {}
  std::shared_ptr<QueryBudget> budget;
  BudgetResource resource;
};
using Texts = std::vector<std::string>;
using Rows = std::vector<std::optional<uint32_t>>;  // Numbers of entries, or null.

std::shared_ptr<const NestedColumns> MakeEntries(const Memory& memory, const Texts& texts) {
  return NestedColumns::MakeDictionary(memory.budget, Type::Utf8, texts.size(), MakeStrings(memory.budget, texts.size(), 4,
      [&](size_t i) { return StringValue(texts[i]); }));
}
// Begins with two rows that the offset of the column leaves out.
Column Coded(const Memory& memory, const std::shared_ptr<const NestedColumns>& entries, const Rows& rows) {
  auto numbers = MutableBuffer::Allocate(memory.budget, (rows.size() + 2) * 4);
  auto validity = MutableBuffer::Allocate(memory.budget, (rows.size() + 9) / 8);
  std::memset(numbers.data(), 0xff, numbers.size());
  std::memset(validity.data(), 0, validity.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    if (!rows[i]) continue;  // Leaves a number that no entry has.
    std::memcpy(numbers.data() + (i + 2) * 4, &*rows[i], 4);
    validity.data()[(i + 2) / 8] |= std::byte(1u << ((i + 2) % 8));
  }
  Column column(std::move(numbers).Freeze(), std::move(validity).Freeze(), 2);
  column.children = entries;
  return column;
}
Column Text(const Memory& memory, const Texts& texts, const Rows& rows) {
  return MakeStrings(memory.budget, rows.size(), 4, [&](size_t i) { return rows[i] ? StringValue(texts[*rows[i]]) : std::nullopt; });
}

const Schema kSchema{{{"s", Type::Utf8}, {"u", Type::Utf8}, {"n", Type::Int64}, {"v", Type::Int64}}};

std::string Show(Memory& memory, const BoundPlan& plan, GroupState& groups) {
  const auto batch = ReduceGroups(memory.budget, &memory.resource, plan, groups, 0, groups.size());
  std::string out;
  for (size_t r = 0; r < batch.num_rows(); ++r)
    for (size_t c = 0; c < plan.schema.fields.size(); ++c) {
      const auto& type = plan.schema.fields[c].type;
      const auto& column = Columns(batch)[c];
      const auto v = ColumnVector(type, column, 0);
      if (type.has_byte_offsets()) {
        const auto text = StringAt(column, r);
        out += text ? '"' + std::string(*text) + '"' : "null";
      } else out += IsValid(v, r) ? std::to_string(static_cast<int64_t>(ReadLane(v, r))) : "null";
      out += c + 1 < plan.schema.fields.size() ? ' ' : '\n';
    }
  return out;
}

// The groups come out in the same order too, as the first row of each group is the same.
void SameGroupsAsText() {
  const std::vector<std::vector<Expr>> keys{{Col("s")}, {Col("s"), Col("n")}, {Col("s"), Col("u")}, {Col("n"), Col("u"), Col("s")}, {Col("s"), Col("v"), Col("u"), Col("n")}};
  size_t repeated = 0;
  for (uint32_t seed = 0; seed < 400; ++seed) {
    std::mt19937 random(seed);
    const auto pick = [&](int low, int high) { return std::uniform_int_distribution<int>(low, high)(random); };
    const auto plan = BindGroupBy(BindInput(kSchema), keys[seed % keys.size()], {CountRows(), Col("v").Sum()});
    Memory memory;
    KernelScratch a(&memory.resource), b(&memory.resource);
    GroupState coded(&memory.resource, plan, &memory.resource), text(&memory.resource, plan, &memory.resource);
    if (pick(0, 3) == 0) {
      coded.AllowAppending();
      text.AllowAppending();
    }
    std::shared_ptr<const NestedColumns> entries[2];
    Texts texts[2];
    // Keys with few values have a shortcut, see SmallKeys. Two dictionaries with hundreds of entries each have too many for it.
    const int most_entries = pick(0, 1) ? 40 : 400;
    for (int batch = pick(2, 8); batch; --batch) {
      const int rows = pick(1, 300);
      std::vector<Column> with, without;
      for (int c = 0; c < 2; ++c) {
        // Another part of a file has a dictionary of its own, maybe at the address of the last one.
        if (!entries[c] || pick(0, 1)) {
          entries[c].reset();
          texts[c].clear();
          // Two entries can have the same text, and one can be empty.
          for (int i = pick(most_entries / 40, most_entries); i; --i)
            texts[c].push_back(std::string(size_t(pick(0, 2)), 'x') + std::to_string(pick(0, most_entries * 3 / 4)).substr(size_t(pick(0, 1))));
          entries[c] = MakeEntries(memory, texts[c]);
        }
        Rows numbers;
        for (int i = 0; i < rows; ++i)
          numbers.push_back(pick(0, 9) ? std::optional(uint32_t(pick(0, int(texts[c].size()) - 1))) : std::nullopt);
        // Each batch can also come as text, as after the pages with a dictionary.
        with.push_back(pick(0, 3) ? Coded(memory, entries[c], numbers) : Text(memory, texts[c], numbers));
        without.push_back(Text(memory, texts[c], numbers));
      }
      std::vector<std::vector<Cell>> cells(2);
      for (int i = 0; i < rows; ++i) {
        cells[0].push_back(pick(0, 5) ? Cell{int64_t{pick(0, 3)}} : Cell{});
        cells[1].push_back(int64_t{pick(-9, 9)});
      }
      const auto numbers = FixtureBatch(Schema{{kSchema.fields[2], kSchema.fields[3]}}, cells);
      for (auto* columns : {&with, &without}) columns->insert(columns->end(), Columns(numbers).begin(), Columns(numbers).end());
      const uint64_t begin = pick(0, 1) ? pick(0, rows / 2) : 0;
      std::vector<uint32_t> some;
      for (uint32_t i = 0; i < rows - begin; ++i) if (pick(0, 2)) some.push_back(i);
      const auto selection = pick(0, 1) ? Selection(some) : Selection{};
      AccumulateGroups(a, plan, with, begin, rows - begin, selection, coded);
      AccumulateGroups(b, plan, without, begin, rows - begin, selection, text);
      if (pick(0, 9) == 0) {
        // The strings of an emptied state have new places.
        CHECK(Show(memory, plan, coded) == Show(memory, plan, text));
        coded.Reset();
        text.Reset();
      }
      repeated += rows;
    }
    CHECK(Show(memory, plan, coded) == Show(memory, plan, text));
  }
  CHECK(repeated > 100000);
}

void ViewReadsBothForms() {
  Memory memory;
  const Texts texts{"a", "", "long enough", "a"};
  const Rows rows{2, std::nullopt, 0, 1, 3};
  const auto column = Coded(memory, MakeEntries(memory, texts), rows);
  const StringColumnView view(column);
  for (size_t i = 0; i < rows.size(); ++i) CHECK(view.Get(i) == (rows[i] ? StringValue(texts[*rows[i]]) : std::nullopt));
  CHECK(Dictionary(column) && !Dictionary(Text(memory, texts, rows)));
}

// The table from entries to strings is only a shortcut. Without memory for it, a grouping reads row by row.
// Each text fits 32-bit offsets, but the sum of their lengths has to as well. The check comes before the memory for the
// texts, which this budget does not have.
void TextsThatAreTooLongTogether() {
  constexpr size_t mebibyte = 1 << 20, rows = 2048;
  const std::string text(mebibyte, 'a');
  const auto fails = [&](uint8_t width, size_t last) {
    Memory memory(64 << 10);
    try {
      (void)MakeStrings(memory.budget, rows, width, [&](size_t i) { return StringValue(std::string_view(text).substr(0, i + 1 < rows ? mebibyte : last)); });
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      return std::string(error.what());
    }
    return std::string();
  };
  const std::string offsets = "32-bit offsets";
  CHECK(fails(4, mebibyte).find(offsets) != std::string::npos);
  // One byte less fits, and so does everything with 64-bit offsets. Then only the memory is missing.
  for (const auto& message : {fails(4, mebibyte - 1), fails(8, mebibyte)}) CHECK(!message.empty() && message.find(offsets) == std::string::npos);
}

void GroupsWithoutMemoryForTheTable() {
  Memory source;
  const Texts texts{"x", "y", "x"};
  // As if a million entries followed.
  const auto entries = NestedColumns::MakeDictionary(source.budget, Type::Utf8, 1 << 20, MakeStrings(source.budget, 3, 4,
      [&](size_t i) { return StringValue(texts[i]); }));
  const auto small = MakeEntries(source, {"y", "z", "z"});
  const auto coded = Coded(source, entries, {0, 1, 2, std::nullopt, 0});
  const Column columns[]{coded, coded, coded};
  const Schema schema{{{"s", Type::Utf8}, {"t", Type::Utf8}, {"u", Type::Utf8}}};
  for (const auto& [keys, wanted] : std::vector<std::pair<std::vector<Expr>, std::string>>{
           {{Col("s")}, "\"z\" 2\n\"y\" 3\n\"x\" 6\nnull 2\n"},
           {{Col("s"), Col("t"), Col("u")}, "\"z\" \"z\" \"z\" 2\n\"y\" \"y\" \"y\" 3\n\"x\" \"x\" \"x\" 6\nnull null null 2\n"}}) {
    Memory memory(64 << 10);
    const auto plan = BindGroupBy(BindInput(schema), keys, {CountRows()});
    KernelScratch scratch(&memory.resource);
    GroupState groups(&memory.resource, plan, &memory.resource);
    // A small dictionary before it has a table, which is not for these entries.
    const auto before = Coded(source, small, {2, 1, 0});
    AccumulateGroups(scratch, plan, std::vector<Column>(3, before), 0, 3, {}, groups);
    for (int i = 0; i < 2; ++i) AccumulateGroups(scratch, plan, columns, 0, 5, {}, groups);
    CHECK(Show(memory, plan, groups) == wanted);
  }
}
}  // namespace

int main() {
  try {
    ViewReadsBothForms();
    TextsThatAreTooLongTogether();
    SameGroupsAsText();
    GroupsWithoutMemoryForTheTable();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
