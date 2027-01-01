// SPDX-License-Identifier: MIT
// Groupings remember short texts in a small table. They still have to keep all different texts apart, and may not read behind the
// last text of a buffer. The answers are compared with a model of a few lines.
#include <algorithm>
#include <array>
#include <cstring>
#include <iostream>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "check.h"
#include "expression.h"
#include "grouping.h"
#include "kernels_ext.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "short_texts.h"
#include "show_row.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Random {
  explicit Random(uint32_t seed) : numbers(seed) {}
  int Pick(int low, int high) { return std::uniform_int_distribution<int>(low, high)(numbers); }
  // Few letters, so that many texts begin alike. One of them is a zero byte.
  std::string Text(int shortest, int longest) {
    std::string text(size_t(Pick(shortest, longest)), ' ');
    uint32_t bits = 0;
    for (size_t i = 0; i < text.size(); ++i, bits >>= 2) text[i] = "ab\0c"[(bits = i % 16 ? bits : numbers()) & 3];
    return text;
  }
  std::mt19937 numbers;
};

struct Memory {
  explicit Memory(uint64_t limit = uint64_t{1} << 28)
      : budget(std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit)), resource(budget) {}
  std::shared_ptr<QueryBudget> budget;
  BudgetResource resource;
};

// Different texts, numbered from one. Zero is NULL.
struct Texts {
  Texts(int count, int shortest, int longest) {
    Random random(uint32_t(longest) * 100 + uint32_t(shortest));
    for (int i = 0; i < count; ++i) numbers.emplace(random.Text(shortest, longest), int(numbers.size()) + 1);
    texts.resize(numbers.size() + 1);
    for (const auto& [text, number] : numbers) texts[size_t(number)] = text;
  }
  std::unordered_map<std::string, int> numbers;
  std::vector<std::string_view> texts;
};

// Memory of exactly these bytes. So the address sanitizer sees whoever reads behind them.
Buffer Exactly(const void* bytes, size_t size) {
  std::shared_ptr<std::byte[]> owner(new std::byte[size]);
  if (size) std::memcpy(owner.get(), bytes, size);
  return Buffer::Import(std::make_shared<MemoryLedger>(), owner, {owner.get(), size});
}

// The offset of the column leaves out the first rows. There are texts under its NULLs, too.
template <class Offset>
Column TextColumn(const Texts& from, std::span<const int> rows, Random& random) {
  const size_t before = size_t(random.Pick(0, 9));
  const auto other = random.Text(0, 20);
  std::string bytes;
  std::vector<Offset> offsets{0};
  std::vector<uint8_t> validity((before + rows.size() + 7) / 8);
  for (size_t i = 0; i < before + rows.size(); ++i) {
    const auto number = i < before ? 0 : size_t(rows[i - before]);
    bytes += number ? from.texts[number] : other;
    offsets.push_back(static_cast<Offset>(bytes.size()));
    validity[i / 8] |= uint8_t((number != 0) << (i % 8));
  }
  return Column(Exactly(bytes.data(), bytes.size()), std::ranges::count(rows, 0) ? Exactly(validity.data(), validity.size()) : Buffer(), before, 0,
                Exactly(offsets.data(), offsets.size() * sizeof(Offset)), sizeof(Offset));
}

// What the rows of a key have: one text, or up to thousands. Most keys have short ones only, some have both or long ones.
struct Key {
  explicit Key(Random& random) : nulls(random.Pick(0, 1)), runs(random.Pick(0, 4) == 0) {
    static const std::array kinds{Texts(9000, 0, 16), Texts(9000, 0, 5), Texts(9000, 0, 20), Texts(9000, 17, 40)};
    from = &kinds[size_t(std::array{0, 0, 1, 2, 3}[size_t(random.Pick(0, 4))])];
    last = std::min(std::array{1, 6, 100, 3000, 9000}[size_t(random.Pick(0, 4))], int(from->numbers.size()));
  }
  std::vector<int> Rows(size_t count, Random& random) const {
    std::vector<int> rows;
    while (rows.size() < count)
      rows.push_back(runs && !rows.empty() && random.Pick(0, 7) ? rows.back() : nulls && !random.Pick(0, 9) ? 0 : random.Pick(1, last));
    return rows;
  }
  const Texts* from;
  int last;
  bool nulls, runs;
};

void RemembersOnlyEqualTexts() {
  Memory memory;
  Random random(1);
  for (const size_t places : {ShortTexts::kPlaces, ShortTexts::kMostPlaces}) {
    ShortTexts known(&memory.resource);
    known.Make(places);
    std::unordered_map<std::string, uint32_t> numbers;
    size_t found = 0;
    for (int i = 0; i < 30000; ++i) {
      // Other bytes follow the text, which do not count. Many texts differ in their first or in their last eight bytes only.
      auto bytes = random.Text(32, 32);
      if (i % 3 == 2) std::memset(bytes.data() + (i % 2) * 8, 'a', 8);
      const auto text = bytes.substr(0, size_t(std::array{random.Pick(0, 5), random.Pick(0, 16), 16}[i % 3]));
      const auto words = ShortText::Read(text), same = ShortText::ReadAll(bytes.data(), text.size());
      CHECK(words.low == same.low && words.high == same.high);
      const auto id = known.Find(words, text.size());
      const auto number = numbers.emplace(text, uint32_t(numbers.size()));
      if (id) CHECK(!number.second && id == number.first->second + 1);
      else known.Add(words, text.size(), number.first->second);
      found += id != 0;
      CHECK(known.Find(words, text.size()) == number.first->second + 1);
    }
    CHECK(found > 5000 && numbers.size() > 2 * ShortTexts::kPlaces);
  }
}

const char* const kNames[]{"a", "b", "c", "d", "e"};
Schema KeySchema(size_t keys, bool wide) {
  Schema schema;
  for (size_t k = 0; k < keys; ++k) schema.fields.push_back({kNames[k], (k + wide) % 2 ? Type::LargeUtf8() : Type::Utf8});
  return schema;
}

using Group = std::array<int, 5>;  // The numbers of its texts.
using Counts = std::map<Group, int64_t>;

// The columns of a batch, and in `groups` the keys of each row.
std::vector<Column> KeyColumns(const std::vector<Key>& keys, bool wide, size_t count, Random& random, std::vector<Group>& groups) {
  groups.assign(count, {});
  std::vector<Column> columns;
  for (size_t k = 0; k < keys.size(); ++k) {
    const auto rows = keys[k].Rows(count, random);
    columns.push_back((k + wide) % 2 ? TextColumn<int64_t>(*keys[k].from, rows, random) : TextColumn<int32_t>(*keys[k].from, rows, random));
    for (size_t i = 0; i < count; ++i) groups[i][k] = rows[i];
  }
  return columns;
}

// The last column is the count, and the others are the first keys.
void CheckGroups(std::span<const Batch> batches, const std::vector<Key>& keys, Counts counts) {
  for (const auto& batch : batches) {
    const auto columns = Columns(batch);
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      Group group{};
      for (size_t k = 0; k + 1 < columns.size(); ++k)
        if (const auto text = StringAt(columns[k], row)) group[k] = keys[k].from->numbers.at(std::string(*text));
      const auto found = counts.extract(group);
      CHECK(!found.empty() && std::to_string(found.mapped()) == Show(columns.back(), batch.schema().fields.back().type, row));
    }
  }
  CHECK(counts.empty());
}

// One state of groups, as each thread has it.
struct Grouping {
  Grouping(uint64_t limit, size_t keys, bool wide)
      : memory(limit), plan(BindGroupBy(BindInput(KeySchema(keys, wide)), std::vector<Expr>(Names().begin(), Names().begin() + std::ptrdiff_t(keys)), {CountRows()})),
        scratch(&memory.resource), groups(&memory.resource, plan, &memory.resource) {}
  static const std::vector<Expr>& Names() {
    static const std::vector<Expr> names{Col("a"), Col("b"), Col("c"), Col("d"), Col("e")};
    return names;
  }
  void Add(std::span<const Column> columns, uint64_t begin, uint64_t count, Selection selection = {}) {
    AccumulateGroups(scratch, plan, columns, begin, count, selection, groups);
  }
  void Check(const std::vector<Key>& keys, const Counts& counts) {
    const std::array batches{ReduceGroups(memory.budget, &memory.resource, plan, groups, 0, groups.size())};
    CheckGroups(batches, keys, counts);
  }
  Memory memory;
  BoundPlan plan;
  KernelScratch scratch;
  GroupState groups;
};

// With parts of batches and lists of rows.
void GroupsByShortTexts() {
  for (uint32_t seed = 0; seed < 60; ++seed) {
    Random random(seed);
    const size_t count = 1 + seed % 5;
    const bool wide = random.Pick(0, 1);
    std::vector<Key> keys;
    for (size_t k = 0; k < count; ++k) keys.emplace_back(random);
    Grouping grouping(uint64_t{1} << 28, count, wide);
    Counts counts;
    for (int batch = random.Pick(1, 6); batch; --batch) {
      const int rows = random.Pick(0, 3) ? random.Pick(1000, 2000) : random.Pick(1, 1100);
      std::vector<Group> groups;
      const auto columns = KeyColumns(keys, wide, size_t(rows), random, groups);
      const uint64_t begin = random.Pick(0, 1) ? uint64_t(random.Pick(0, rows / 4)) : 0;
      std::vector<uint32_t> some;
      const bool chosen = random.Pick(0, 1);
      for (uint32_t i = 0; i < rows - begin; ++i) {
        if (chosen && !random.Pick(0, 5)) continue;
        some.push_back(i);
        ++counts[groups[begin + i]];
      }
      grouping.Add(columns, begin, rows - begin, chosen ? Selection(some) : Selection{});
      // An emptied state gives its texts other numbers.
      if (batch > 1 && random.Pick(0, 5) == 0) {
        grouping.Check(keys, counts);
        counts.clear();
        grouping.groups.Reset();
      }
    }
    grouping.Check(keys, counts);
  }
}

// What is known of short texts is only a shortcut. Here the query does not have the memory for the small table, or for the large one.
void GroupsWithoutMemoryForTheTable() {
  Random random(3);
  Key key(random);
  while (key.from->texts[1].size() > ShortText::kMost || key.from->texts[2].size() > ShortText::kMost || key.last < 3000) key = Key(random);
  // In turn, because equal rows one after another are looked up as one.
  std::vector<int> rows;
  while (rows.size() < 600) rows.push_back(1 + int(rows.size() % 2));
  for (size_t count = 1; count <= 4; ++count) {
    Grouping grouping(ShortTexts::Bytes(ShortTexts::kPlaces), count, true);
    std::vector<Column> columns;
    Group ones{}, twos{};
    for (size_t k = 0; k < count; ++k) {
      columns.push_back(k % 2 ? TextColumn<int32_t>(*key.from, rows, random) : TextColumn<int64_t>(*key.from, rows, random));
      ones[k] = 1;
      twos[k] = 2;
    }
    for (int i = 0; i < 3; ++i) grouping.Add(columns, 0, rows.size());
    grouping.Check(std::vector<Key>(count, key), {{ones, 900}, {twos, 900}});
  }
  // Short texts of which so many come again that the large table would pay.
  std::vector<int> many;
  Counts counts;
  while (many.size() < 4000) {
    many.push_back(random.Pick(1, 2000));
    ++counts[{many.back()}];
  }
  Grouping grouping(ShortTexts::Bytes(ShortTexts::kMostPlaces), 1, false);
  grouping.Add(std::array{TextColumn<int32_t>(*key.from, many, random)}, 0, many.size());
  grouping.Check({key}, counts);
}

// Whole queries. A count of different texts for each group first makes tuples of both, which is a way of its own for up to four.
void CountsDifferentTexts(size_t threads) {
  auto runtime = MakeTestRuntime({threads, 1, uint64_t{1} << 28});
  for (uint32_t seed = 0; seed < 16; ++seed) {
    Random random(seed);
    const size_t count = 1 + seed % 4;
    const bool wide = random.Pick(0, 1);
    std::vector<Key> keys;
    for (size_t k = 0; k < count; ++k) keys.emplace_back(random);
    const auto schema = KeySchema(count, wide);
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 28);
    std::vector<Batch> batches;
    std::set<Group> tuples;
    for (int batch = 0; batch < 3; ++batch) {
      std::vector<Group> groups;
      const auto rows = size_t(random.Pick(1000, 2000));
      batches.push_back(MakeBatch(budget, schema, rows, KeyColumns(keys, wide, rows, random, groups)));
      tuples.insert(groups.begin(), groups.end());
    }
    // The last key is counted for each group of the others. A count leaves out NULL.
    Counts counts;
    for (auto group : tuples) {
      const bool present = std::exchange(group[count - 1], 0);
      counts[group] += present;
    }
    std::string names;
    for (size_t k = 0; k + 1 < count; ++k) names += std::string(kNames[k]) + ", ";
    Session session(runtime, uint64_t{1} << 27);
    session.RegisterTable("t", Table::FromBatches(schema, batches));
    const auto result = session.Sql("SELECT " + names + "count(DISTINCT " + kNames[count - 1] + ") FROM t" +
                                    (count == 1 ? "" : " GROUP BY " + names.substr(0, names.size() - 2))).Collect();
    CheckGroups(result.batches(), keys, counts);
  }
}
}  // namespace

int main() {
  try {
    RUN(RemembersOnlyEqualTexts());
    RUN(GroupsByShortTexts());
    RUN(GroupsWithoutMemoryForTheTable());
    RUN(CountsDifferentTexts(1));
    RUN(CountsDifferentTexts(4));
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
