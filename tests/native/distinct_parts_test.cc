// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "distinct_parts.h"
#include "text_hash.h"
#include <algorithm>
#include <functional>
#include <iostream>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
using Kind = DistinctParts::Kind;

// Counts what is allocated, and fails at one allocation, as a query at its memory limit does.
class Counted final : public std::pmr::memory_resource {
 public:
  std::atomic<size_t> allocations{0}, live{0};
  size_t fail_at = SIZE_MAX, largest = SIZE_MAX;

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (++allocations == fail_at || bytes > largest) throw EngineError(ErrorCode::ResourceLimit, "memory limit exceeded");
    auto* const out = std::pmr::new_delete_resource()->allocate(bytes, alignment);
    live += bytes;
    return out;
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override {
    live -= bytes;
    std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

std::shared_ptr<QueryBudget> Budget(uint64_t limit = 1 << 30) { return std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit); }

// A row of any kind: a number, a pair, a pair without a key, or a text with its hash.
struct Row {
  std::optional<int64_t> key;
  int64_t value = 0;
  std::string text;
  uint64_t hash = 0;
  auto operator<=>(const Row&) const = default;
};
using Made = std::function<Row(size_t)>;

struct Input {
  const char* name;
  Kind kind;
  size_t rows;
  Made row;
  size_t block_rows = 64, partitions = 8, contexts = 3, batch = 1000;
};

std::string LongText(size_t i) { return std::string(i % 3 ? 20 : 3'000, 'x') + std::to_string(i); }

// Most have more rows than start the passes, which are 4096 in a partition.
std::vector<Input> Inputs() {
  const auto text = [](std::string bytes) { return Row{{}, 0, bytes, HashText(bytes)}; };
  return {
      {"all different", Kind::Number, 80'000, [](size_t i) { return Row{{}, static_cast<int64_t>(i) - 1000}; }},
      {"repeats from the start", Kind::Number, 80'000, [](size_t i) { return Row{{}, static_cast<int64_t>(i * 7919 % 9973)}; }},
      // No pass is worth it before all rows begin to repeat.
      {"late repeats", Kind::Number, 120'000, [](size_t i) { return Row{{}, static_cast<int64_t>(i % 40'000) << 40}; }},
      {"few numbers", Kind::Number, 40'000, [](size_t i) { return Row{{}, std::array<int64_t, 4>{0, -1, INT64_MIN, INT64_MAX}[i % 4]}; }},
      {"pairs", Kind::Pair, 100'000, [](size_t i) { return Row{static_cast<int64_t>(i % 7), static_cast<int64_t>(i * 31 % 20'021)}; }},
      {"pairs of zeros", Kind::Pair, 50'000, [](size_t i) { return Row{static_cast<int64_t>(i % 3 == 0 ? i : 0), static_cast<int64_t>(i % 3 == 1 ? i : 0)}; }},
      {"most without a key", Kind::Pair, 80'000, [](size_t i) { return i % 4 ? Row{{}, static_cast<int64_t>(i % 20'001)} : Row{0, static_cast<int64_t>(i % 5'003)}; }},
      {"texts", Kind::Text, 80'000, [=](size_t i) { return text(i % 20'011 ? std::to_string(i % 20'011) : std::string()); }},
      {"long texts", Kind::Text, 6'000, [=](size_t i) { return text(LongText(i % 4'001)); }, 16},
      {"one very long text", Kind::Text, 2'000, [=](size_t i) { return text(i == 1'000 ? std::string(3 << 20, 'y') : std::to_string(i)); }},
      // Many texts have the same hash, so that only their bytes tell them apart.
      {"texts with equal hashes", Kind::Text, 40'000, [](size_t i) { return Row{{}, 0, std::to_string(i % 15'013), (i % 15'013) % 5'003 * 0x9e3779b97f4a7c15}; }},
  };
}

void Add(DistinctParts& parts, Kind kind, size_t context, const std::vector<Row>& rows) {
  std::vector<int64_t> keys, values, without_key;
  std::vector<std::string_view> texts;
  std::vector<uint64_t> hashes;
  for (const auto& row : rows) {
    if (kind == Kind::Text) texts.push_back(row.text), hashes.push_back(row.hash);
    else if (kind == Kind::Number || row.key) keys.push_back(row.key.value_or(0)), values.push_back(row.value);
    else without_key.push_back(row.value);
  }
  if (kind == Kind::Number) parts.AddNumbers(context, values);
  if (kind == Kind::Pair) parts.AddPairs(context, keys, values), parts.AddWithoutKey(context, without_key);
  if (kind == Kind::Text) parts.AddTexts(context, texts, hashes);
}

std::vector<Row> Batch(const Input& input, size_t begin) {
  std::vector<Row> rows;
  for (size_t i = begin; i < std::min(begin + input.batch, input.rows); ++i) rows.push_back(input.row(i));
  return rows;
}

Row At(Kind kind, const DistinctParts::Rows& rows, size_t i) {
  if (kind == Kind::Number) return {{}, rows.words[i]};
  if (kind == Kind::Text) return {{}, 0, std::string(rows.texts()[i].View()), rows.texts()[i].hash};
  return {rows.without_key ? std::nullopt : std::optional(rows.words[2 * i]), rows.words[2 * i + 1]};
}

std::set<Row> Expected(const Input& input) {
  std::set<Row> all;
  for (size_t i = 0; i < input.rows; ++i) all.insert(input.row(i));
  return all;
}

DistinctParts Make(const Input& input, std::pmr::memory_resource& memory, std::shared_ptr<QueryBudget> budget) {
  return DistinctParts(&memory, std::move(budget), input.kind, input.kind == Kind::Pair, input.contexts, input.partitions, input.block_rows);
}

// Every row must come once. Neighbors of `together` partitions share a task, as far as they have no rows from a pass.
void Finish(const Input& input, DistinctParts& parts, size_t together = 1) {
  std::set<Row> found;
  size_t context = 0, rows = 0;
  for (size_t p = 0, count; p < parts.partitions(); p += count) {
    for (count = 1; count < together && p + count < parts.partitions() && p + count != parts.partitions_with_key() && !parts.KeptRows(p + count);) ++count;
    DistinctParts::Progress at;
    while (!parts.Finish(context, at, p, count, 500, [&](const DistinctParts::Rows& some) {
      for (size_t i = 0; i < some.count; ++i) found.insert(At(input.kind, some, i));
      rows += some.count;
    })) {}
    context = (context + 1) % input.contexts;
  }
  CHECK(rows == found.size());
  CHECK(found == Expected(input));
}

void FindsEachRowOnce() {
  for (const auto& input : Inputs())
    for (const bool threads : {false, true}) {
      Counted memory;
      {
        auto parts = Make(input, memory, Budget());
        if (threads) {
          std::atomic<size_t> next{0};
          std::vector<std::jthread> all;
          for (size_t c = 0; c < input.contexts; ++c)
            all.emplace_back([&, c] {
              for (size_t begin; (begin = next.fetch_add(input.batch)) < input.rows;) Add(parts, input.kind, c, Batch(input, begin));
              parts.Flush(c);
            });
        } else {
          for (size_t begin = 0; begin < input.rows; begin += input.batch) Add(parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
          for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
        }
        Finish(input, parts, threads ? 1 : 3);
      }
      CHECK(memory.live == 0);
    }
}

// Rows that repeat must not pile up. At most about as many wait as there are different ones, and those that start a pass.
void RepeatsDoNotPileUp() {
  for (const auto& input : Inputs()) {
    Counted memory;
    auto parts = Make(input, memory, Budget());
    std::set<Row> different;
    size_t passes = 0, kept_before = 0;
    for (size_t begin = 0; begin < input.rows; begin += input.batch) {
      const auto rows = Batch(input, begin);
      Add(parts, input.kind, begin / input.batch % input.contexts, rows);
      different.insert(rows.begin(), rows.end());
      if (input.name == std::string("all different")) CHECK(parts.RowCount() == different.size());
      CHECK(parts.RowCount() <= different.size() * 9 / 4 + parts.partitions() * 4 * 4096 + input.batch);
      size_t kept = 0;
      for (size_t p = input.partitions / 2; p < parts.partitions(); ++p) kept += parts.KeptRows(p);
      passes += kept != std::exchange(kept_before, kept);
    }
    // If all rows differ there is nothing to save, and only the first partitions look.
    if (input.name == std::string("all different")) CHECK(!passes);
    if (input.name == std::string("late repeats")) CHECK(passes);
  }
}

// All rows go to disk, also those that no lookup has seen because there is no memory for one. Then some can come twice.
void SpillsAllRows() {
  for (const auto& input : Inputs())
    for (const bool room : {true, false}) {
      Counted memory;
      {
        auto parts = Make(input, memory, Budget(room ? 1 << 30 : 1 << 10));
        for (size_t begin = 0; begin < input.rows; begin += input.batch) Add(parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
        for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
        std::set<Row> found;
        size_t rows = 0;
        if (!room) memory.largest = 8 << 10;  // For the lists of blocks.
        while (const auto some = parts.NextToSpill()) {
          CHECK(some->count);
          for (size_t i = 0; i < some->count; ++i) found.insert(At(input.kind, *some, i));
          rows += some->count;
        }
        CHECK(found == Expected(input));
        CHECK(!room || rows == found.size());
      }
      CHECK(memory.live == 0);
    }
}

// A partition that gets no room for its lookup keeps its rows, and they are all there in the end.
void WithoutRoomRowsWait() {
  for (const auto& input : Inputs()) {
    if (input.rows < 40'000) continue;  // There is no pass.
    Counted memory;
    const auto budget = Budget(64 << 20);
    auto parts = Make(input, memory, budget);
    GrowthRoom room(64 << 20);  // All memory has to stay free.
    parts.AskForRoom(&room);
    for (size_t begin = 0; begin < input.rows; begin += input.batch) Add(parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
    for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
    for (size_t p = 0; p < parts.partitions(); ++p) CHECK(!parts.KeptRows(p));
    CHECK(parts.RowCount() >= Expected(input).size());
    CHECK(room.Refused() == (input.name != std::string("few numbers")));  // A context leaves out what it has just sent.
    parts.AskForRoom(nullptr);
    Finish(input, parts);
  }
}

// Wherever the memory ends, all of it is free afterwards. Other contexts go on until they hear of the error.
void FreesAllAfterAnError() {
  for (const auto& input : Inputs()) {
    if (input.rows > 80'000) continue;
    size_t failures = 0;
    for (size_t fail_at = 1;; fail_at = 2 * fail_at + 1) {
      Counted memory;
      memory.fail_at = fail_at;
      bool failed = false;
      {
        std::optional<DistinctParts> parts;
        try {
          parts.emplace(&memory, Budget(), input.kind, input.kind == Kind::Pair, input.contexts, input.partitions, input.block_rows);
          for (size_t begin = 0; begin < input.rows; begin += input.batch) {
            try {
              Add(*parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
            } catch (const EngineError&) {
              // The context that failed does nothing more.
              for (size_t next = begin + input.batch; next < std::min(input.rows, begin + 20 * input.batch); next += input.batch)
                if (next / input.batch % input.contexts != begin / input.batch % input.contexts) Add(*parts, input.kind, next / input.batch % input.contexts, Batch(input, next));
              throw;
            }
          }
          for (size_t c = 0; c < input.contexts; ++c) parts->Flush(c);
          Finish(input, *parts);
        } catch (const EngineError& error) {
          CHECK(error.code() == ErrorCode::ResourceLimit);
          failed = true;
          ++failures;
        }
      }
      CHECK(memory.live == 0);
      if (!failed) break;
    }
    CHECK(failures > 3);
  }
}

// What a context takes with its next rows is at most what it says. The rows here are too few for a pass.
void SaysWhatItTakes() {
  for (auto input : Inputs()) {
    if (input.kind == Kind::Text) continue;
    input.block_rows = 256;
    Counted memory;
    auto parts = Make(input, memory, Budget());
    for (size_t begin = 0; begin < 12 * input.batch; begin += input.batch) {
      const size_t context = begin / input.batch % input.contexts;
      const auto rows = Batch(input, begin);
      const uint64_t said = parts.GrowthBytes(context, rows.size()), before = memory.live;
      Add(parts, input.kind, context, rows);
      const size_t once = begin < input.contexts * input.batch ? 20 << 10 : 1 << 10;  // For the rows it has seen, and the list of its blocks.
      CHECK(memory.live <= before + said + once);
    }
  }
}
}  // namespace

int main() {
  try {
    struct Test {
      const char* name;
      void (*run)();
    };
    for (const auto& [name, run] : {Test{"each row once", FindsEachRowOnce}, Test{"repeats do not pile up", RepeatsDoNotPileUp}, Test{"to disk", SpillsAllRows},
                                    Test{"without room", WithoutRoomRowsWait}, Test{"after an error", FreesAllAfterAnError}, Test{"growth", SaysWhatItTakes}}) {
      std::cerr << name << "\n";
      run();
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
  }
}
