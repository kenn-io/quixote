// SPDX-License-Identifier: MIT
// A sort gives the texts of dictionaries their ranks and compares those. The rows have to come in the same order as by the texts. Whole
// queries are in dictionary_rows_test.cc.
#include "text_ranks.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "check.h"
#include "run_test.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
using Texts = std::vector<std::string>;
using TextRows = std::vector<std::optional<std::string>>;

struct Memory {
  std::shared_ptr<QueryBudget> budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{64} << 20);
  BudgetResource resource{budget};
};

std::shared_ptr<const NestedColumns> Entries(const Memory& memory, const Texts& texts) {
  return NestedColumns::MakeDictionary(memory.budget, Type::Utf8, texts.size(),
                                       MakeStrings(memory.budget, texts.size(), 4, [&](size_t i) { return StringValue(texts[i]); }));
}
// Rows of numbers. One that is null has a number that is no entry.
Column Coded(const Memory& memory, std::shared_ptr<const NestedColumns> entries, const std::vector<std::optional<uint32_t>>& rows) {
  auto numbers = MutableBuffer::Allocate(memory.budget, rows.size() * sizeof(uint32_t));
  auto validity = MutableBuffer::Allocate(memory.budget, rows.size() / 8 + 1);
  std::memset(validity.data(), 0, validity.size());
  bool nulls = false;
  for (size_t row = 0; row < rows.size(); ++row) {
    const uint32_t number = rows[row].value_or(UINT32_MAX);
    std::memcpy(numbers.data() + row * sizeof(number), &number, sizeof(number));
    if (rows[row]) validity.data()[row / 8] |= std::byte(1 << row % 8);
    else nulls = true;
  }
  Column column(std::move(numbers).Freeze(), nulls ? std::move(validity).Freeze() : Buffer{});
  column.children = std::move(entries);
  return column;
}
Column Plain(const Memory& memory, const TextRows& rows) {
  return MakeStrings(memory.budget, rows.size(), 4, [&](size_t i) { return rows[i] ? StringValue(*rows[i]) : StringValue(); });
}
Column Whole(const Memory& memory, const std::vector<int64_t>& rows) {
  auto values = MutableBuffer::Allocate(memory.budget, rows.size() * sizeof(int64_t));
  if (!rows.empty()) std::memcpy(values.data(), rows.data(), values.size());
  return Column(std::move(values).Freeze());
}

const Schema kSchema{{{"s", Type::Utf8, true, {}}, {"t", Type::Utf8, true, {}}, {"i", Type::Int64, false, {}}, {"u", Type::Int64, false, {}}}, {}};
// Texts in no order. Some are there twice, some begin alike for more than one word of the sort, and no row has the last two.
const Texts kFirst{"pear", "", "a text of the same beginning, B", "apple", "pear", "a text of the same beginning, A", "a", "not there", "zz"};
const Texts kSecond{"b", "apple", "a text of the same beginning", "pear", std::string("a\0", 2), "0 not there", "a text that no row has"};

// Batches in which `s` has one of two dictionaries, and `t` a third one. `i` has few values, and `u` hardly one twice.
struct Input {
  explicit Input(const Memory& memory) {
    const auto first = Entries(memory, kFirst), second = Entries(memory, kSecond), third = Entries(memory, {"y", "x", "pear"});
    uint64_t state = 88172645463325252ULL;
    const auto next = [&] { state ^= state << 13; state ^= state >> 7; state ^= state << 17; return state; };
    for (const size_t count : {230, 0, 1, 170, 90}) {
      const bool is_second = batches.size() % 2;
      const auto& texts = is_second ? kSecond : kFirst;
      std::vector<std::optional<uint32_t>> s, t;
      std::vector<int64_t> i, u;
      for (size_t row = 0; row < count; ++row) {
        // The first two batches have no nulls.
        s.push_back(next() % 9 == 0 && batches.size() > 2 ? std::nullopt : std::optional(uint32_t(next() % (texts.size() - 2))));
        t.push_back(next() % 5 == 0 ? std::nullopt : std::optional(uint32_t(next() % 3)));
        i.push_back(int64_t(next() % 5) - 2);
        u.push_back(int64_t(next() % 1000));
      }
      const Column columns[]{Coded(memory, is_second ? second : first, s), Coded(memory, third, t), Whole(memory, i), Whole(memory, u)};
      batches.push_back(MakeUncheckedBatch(memory.budget, kSchema, count, columns));
      numbers.push_back(numbers.size());
    }
    const TextRows none(20);
    const Column columns[]{Plain(memory, none), Plain(memory, none), Whole(memory, std::vector<int64_t>(20, 1)), Whole(memory, std::vector<int64_t>(20, 7))};
    batches.push_back(MakeUncheckedBatch(memory.budget, kSchema, 20, columns));
    numbers.push_back(numbers.size());
  }
  uint64_t rows() const {
    uint64_t rows = 0;
    for (const auto& batch : batches) rows += batch.num_rows();
    return rows;
  }
  std::vector<Batch> batches;
  std::vector<uint64_t> numbers;
};

// Runs a sort to its end. Slices run in reverse.
template <class Sort, class Order>
void Finish(Sort&& step, const Order& order) {
  for (KeyOrder::Status status; (status = step()) != KeyOrder::Status::Sorted;) {
    CHECK(status != KeyOrder::Status::TooLarge);
    if (status == KeyOrder::Status::Parallel)
      for (size_t i = order().slices(); i-- > 0;) while (!order().RunSlice(i)) {}
  }
}

// One to three keys in each order, direction and place of the nulls.
void TheOrderIsThatOfTheTexts() {
  const Memory memory;
  const Input input(memory);
  const auto has_room = [](uint64_t) { return true; };
  for (const auto& columns : std::vector<std::vector<size_t>>{{0}, {1}, {0, 2}, {1, 2}, {2, 0}, {0, 1}, {1, 2, 0}, {3, 0}, {3, 0, 1}})
    for (unsigned flags = 0; flags < 1U << 2 * columns.size(); ++flags) {
      std::vector<KeyOrder::Key> keys;
      for (size_t k = 0; k < columns.size(); ++k)
        keys.push_back({columns[k], kSchema.fields[columns[k]].type, (flags >> 2 * k & 1) != 0, (flags >> 2 * k & 2) != 0});
      std::vector<std::pair<uint32_t, uint32_t>> expected;
      for (uint32_t b = 0; b < input.batches.size(); ++b) for (uint32_t row = 0; row < input.batches[b].num_rows(); ++row) expected.emplace_back(b, row);
      std::ranges::stable_sort(expected, [&](const auto& x, const auto& y) {
        for (const auto& key : keys) {
          const auto& a = Columns(input.batches[x.first])[key.column];
          const auto& b = Columns(input.batches[y.first])[key.column];
          if (!key.type.has_byte_offsets()) {
            int64_t left, right;
            std::memcpy(&left, a.values.data() + x.second * sizeof(left), sizeof(left));
            std::memcpy(&right, b.values.data() + y.second * sizeof(right), sizeof(right));
            if (left != right) return key.descending ? left > right : left < right;
            continue;
          }
          const auto text = [](const Column& column, uint32_t row) {
            if (!Dictionary(column)) return StringValue();  // Such a batch has no text.
            uint32_t number;
            std::memcpy(&number, column.values.data() + row * sizeof(number), sizeof(number));
            return number == UINT32_MAX ? StringValue() : StringAt(*Dictionary(column), number);
          };
          const auto left = text(a, x.second), right = text(b, y.second);
          if (left.has_value() != right.has_value()) return key.nulls_first ? !left : !right;
          if (left != right) return key.descending ? *left > *right : *left < *right;
        }
        return false;
      });
      for (const auto& [quantum, parallel] : {std::pair{size_t{7}, false}, {size_t{7}, true}, {size_t{65536}, false}}) {
        const auto ranks = TextRanks::For(memory.budget, keys, input.batches, input.rows(), quantum, has_room);
        CHECK(ranks && !ranks->done());
        Finish([&, parallel = parallel] { return ranks->Step(parallel); }, [&]() -> KeyOrder& { return ranks->order(); });
        CHECK(ranks->done());
        for (size_t k = 0; k < keys.size(); ++k) CHECK(ranks->keys()[k].ranks.empty() != keys[k].type.has_byte_offsets());
        KeyOrder order(&const_cast<Memory&>(memory).resource, ranks->keys(), input.batches, input.numbers, quantum);
        std::pmr::vector<SortRow> none;
        Finish([&, parallel = parallel] { return order.Step(none, parallel); }, [&]() -> KeyOrder& { return order; });
        CHECK(order.size() == expected.size());
        for (size_t i = 0; i < expected.size(); ++i) CHECK(order[i].batch == expected[i].first && order[i].row == expected[i].second);
      }
    }
}

void OnlyWhereItPays() {
  const Memory memory;
  const Input input(memory);
  const std::vector<KeyOrder::Key> keys{{0, Type::Utf8, false, false}, {1, Type::Utf8, false, false}};
  const auto ranks = [&](std::span<const Batch> batches, uint64_t rows, uint64_t room = UINT64_MAX) {
    const auto made = TextRanks::For(memory.budget, keys, batches, rows, 100, [&](uint64_t bytes) { return bytes <= room; });
    return std::pair(made && !made->keys()[0].ranks.empty(), made && !made->keys()[1].ranks.empty());
  };
  const uint64_t s = kFirst.size() + kSecond.size();
  CHECK(ranks(input.batches, input.rows()) == std::pair(true, true));
  // For each entry there have to be 16 rows. If one key has too many entries, another can still have ranks.
  CHECK(ranks(input.batches, 16 * (s + 3)) == std::pair(true, true));
  CHECK(ranks(input.batches, 16 * (s + 3) - 1) == std::pair(true, false));
  CHECK(ranks(input.batches, 16 * s - 1) == std::pair(false, true));
  CHECK(ranks(input.batches, 16 * 3 - 1) == std::pair(false, false));
  CHECK(ranks(input.batches, input.rows(), 100) == std::pair(false, false));
  // One batch has its texts.
  auto batches = input.batches;
  const Column mixed[]{Plain(memory, {"pear", std::nullopt}), Columns(batches[2])[1], Whole(memory, {1, 2}), Whole(memory, {1, 2})};
  batches.push_back(MakeUncheckedBatch(memory.budget, kSchema, 2, mixed));
  CHECK(ranks(batches, 1000).first == false);
  // Without any text it does not matter that there is no dictionary.
  const Column empty[]{Plain(memory, {std::nullopt, std::nullopt}), Columns(batches[2])[1], Whole(memory, {1, 2}), Whole(memory, {1, 2})};
  batches.back() = MakeUncheckedBatch(memory.budget, kSchema, 2, empty);
  CHECK(ranks(batches, 1000) == std::pair(true, true));
  // One text among nulls counts, wherever it is. The rows outside of the batch do not.
  for (const size_t rows : {3, 8, 9, 30}) for (size_t at = 0; at < 40; ++at) {
    TextRows few(40);
    few[at] = "pear";
    for (const size_t begin : {0, 1, 7, 10}) {
      Column column = Plain(memory, few);
      column.offset = begin;
      const Column columns[]{column, column, Whole(memory, std::vector<int64_t>(rows)), Whole(memory, std::vector<int64_t>(rows))};
      batches.back() = MakeUncheckedBatch(memory.budget, kSchema, rows, columns);
      CHECK(ranks(batches, 1000).first == (at < begin || at >= begin + rows));
    }
  }
}

// Nobody has looked at the entries of a dictionary of the application that no row has. They can lead out of its texts.
void NoEntryIsReadOutsideOfTheTexts() {
  const Memory memory;
  for (const int32_t third : {4, 1 << 30, -5, 3}) {
    const std::vector<int32_t> offsets{0, 2, third, 6};
    auto starts = MutableBuffer::Allocate(memory.budget, offsets.size() * sizeof(int32_t)), bytes = MutableBuffer::Allocate(memory.budget, 6);
    std::memcpy(starts.data(), offsets.data(), starts.size());
    std::memcpy(bytes.data(), "bbaacc", 6);
    const auto entries = NestedColumns::MakeDictionary(memory.budget, Type::Utf8, 3, Column(std::move(bytes).Freeze(), {}, 0, 0, std::move(starts).Freeze(), sizeof(int32_t)));
    const auto column = Coded(memory, entries, std::vector<std::optional<uint32_t>>(60, 0));
    const Schema schema{{{"s", Type::Utf8, true, {}}}, {}};
    const std::vector<Batch> batches{MakeUncheckedBatch(memory.budget, schema, 60, std::span(&column, 1))};
    const std::vector<KeyOrder::Key> keys{{0, Type::Utf8, false, false}};
    CHECK((TextRanks::For(memory.budget, keys, batches, 60, 100, [](uint64_t) { return true; }) != nullptr) == (third == 4 || third == 3));
  }
}

}  // namespace

int main() {
  RUN(TheOrderIsThatOfTheTexts());
  RUN(OnlyWhereItPays());
  RUN(NoEntryIsReadOutsideOfTheTexts());
}
