// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "distinct_parts.h"
#include "text_hash.h"
#include <algorithm>
#include <functional>
#include <iostream>
#include <optional>
#include <random>
#include <semaphore>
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
  size_t block_rows = 32, partitions = 8, contexts = 3, batch = 100;
};

// So many rows that wait in a partition are worth a pass here. Most inputs have more than that.
constexpr size_t kPassRows = 256;
std::vector<Input> Inputs() {
  const auto text = [](std::string bytes) { return Row{{}, 0, bytes, HashText(bytes)}; };
  return {
      {"all different", Kind::Number, 8'000, [](size_t i) { return Row{{}, static_cast<int64_t>(i) - 1000}; }},
      {"repeats from the start", Kind::Number, 8'000, [](size_t i) { return Row{{}, static_cast<int64_t>(i * 7919 % 997)}; }},
      // No pass is worth it before all rows begin to repeat.
      {"late repeats", Kind::Number, 12'000, [](size_t i) { return Row{{}, static_cast<int64_t>(i % 4'000) << 40}; }},
      // First few different rows, and then only new ones, more than a lookup has room for at first. And the other way round.
      {"few and then many", Kind::Number, 40'000, [](size_t i) { return Row{{}, static_cast<int64_t>(i < 6'000 ? i % 100 : i)}; }},
      {"many and then few", Kind::Number, 12'000, [](size_t i) { return Row{{}, static_cast<int64_t>(i < 6'000 ? i : i % 100)}; }},
      {"few texts and then many", Kind::Text, 30'000, [=](size_t i) { return text("text " + std::to_string(i < 5'000 ? i % 100 : i)); }},
      {"few numbers", Kind::Number, 4'000, [](size_t i) { return Row{{}, std::array<int64_t, 4>{0, -1, INT64_MIN, INT64_MAX}[i % 4]}; }},
      {"pairs", Kind::Pair, 10'000, [](size_t i) { return Row{static_cast<int64_t>(i % 7), static_cast<int64_t>(i * 31 % 2'003)}; }},
      {"pairs of zeros", Kind::Pair, 5'000, [](size_t i) { return Row{static_cast<int64_t>(i % 3 == 0 ? i : 0), static_cast<int64_t>(i % 3 == 1 ? i : 0)}; }},
      {"most without a key", Kind::Pair, 8'000, [](size_t i) { return i % 4 ? Row{{}, static_cast<int64_t>(i % 2'003)} : Row{0, static_cast<int64_t>(i % 503)}; }},
      {"texts", Kind::Text, 8'000, [=](size_t i) { return text(i % 2'003 ? std::to_string(i % 2'003) : std::string()); }},
      // A context needs several blocks for these, and each partition makes several passes.
      {"long texts", Kind::Text, 12'000, [=](size_t i) { return text(std::string(i % 3 ? 200 : 2'000, 'x') + std::to_string(i % 5 ? i : i % 999)); }, 16},
      {"one very long text", Kind::Text, 2'000, [=](size_t i) { return text(i == 1'000 ? std::string(3 << 20, 'y') : std::to_string(i)); }},
      // Many texts have the same hash, so that only their bytes tell them apart.
      {"texts with equal hashes", Kind::Text, 6'000, [](size_t i) { return Row{{}, 0, std::to_string(i % 2'503), (i % 2'503) % 503 * 0x9e3779b97f4a7c15}; }},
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
  return DistinctParts(&memory, std::move(budget), input.kind, input.kind == Kind::Pair, input.contexts, input.partitions, input.block_rows, kPassRows);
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

// Of these rows a third repeats. For short texts a pass would save little memory, and the end looks at all rows in any case. So they all wait, except in
// the partition that tells how many repeat. Long texts take more, so they do not wait, and short ones do not if each comes four times.
void FewShortRepeatsWaitForTheEnd() {
  struct Case { size_t length, different; bool wait; };
  for (const auto& [length, different, wait] : {Case{20, 20'000, true}, Case{600, 20'000, false}, Case{20, 7'500, false}}) {
    const Input input{"repeats", Kind::Text, 30'000, [&](size_t i) {
                        const auto bytes = std::string(length, 'x') + std::to_string(i * 7919 % different);
                        return Row{{}, 0, bytes, HashText(bytes)};
                      }};
    Counted memory;
    auto parts = Make(input, memory, Budget());
    for (size_t begin = 0; begin < input.rows; begin += input.batch) Add(parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
    CHECK(wait ? parts.RowCount() > input.rows / 20 * 19 : parts.RowCount() < input.rows / 10 * 9);
    for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
    Finish(input, parts);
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
      CHECK(parts.RowCount() <= different.size() * 9 / 4 + parts.partitions() * 4 * kPassRows + input.batch);
      size_t kept = 0;
      for (size_t p = input.partitions / 2; p < parts.partitions(); ++p) kept += parts.KeptRows(p);
      passes += kept != std::exchange(kept_before, kept);
    }
    // If all rows differ there is nothing to save, and only the first partitions look.
    if (input.name == std::string("all different")) CHECK(!passes);
    if (input.name == std::string("late repeats")) CHECK(passes);
  }
  FewShortRepeatsWaitForTheEnd();
}

// The system can stop a thread in the middle of a pass. The others go on, and what comes for its partition must not hold the texts of all partitions.
// Here the first context stops at the first memory that its pass asks for. The second one brings the other rows, among them 2,000 texts that the first
// one did not have. An eighth of them are for that partition, or all.
struct StoppedPass {
  size_t rows, first;  // So many are from the first context.
  size_t length = 200;
  bool one_partition = false;
  uint64_t limit = 16 << 20;
  size_t left = SIZE_MAX;     // So many times the second context gets memory.
  size_t largest = SIZE_MAX;  // And no more than that at once.
};
// Returns the most that was taken, or nothing if the second context got too little.
std::optional<size_t> TakenBeside(const StoppedPass& test) {
  const Input input{"repeats", Kind::Text, test.rows, [&](size_t i) {
    const auto bytes = std::string(test.length, 'x') + std::to_string(i < test.first ? i % 1'000 : 1'000 + i * 7919 % 2'000);
    return Row{{}, 0, bytes, HashText(bytes) >> (test.one_partition ? 3 : 0)};
  }, 32, 8, 2};
  class Stops final : public std::pmr::memory_resource {
   public:
    Counted counted;
    const DistinctParts* parts = nullptr;  // Of these, the first pass stops.
    std::binary_semaphore stopped{0}, goes_on{0};

   private:
    void* do_allocate(size_t bytes, size_t alignment) override {
      if (parts && parts->AnyIsBusy()) {
        parts = nullptr;
        stopped.release();
        goes_on.acquire();
      }
      return counted.allocate(bytes, alignment);
    }
    void do_deallocate(void* p, size_t bytes, size_t alignment) override { counted.deallocate(p, bytes, alignment); }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  };
  Stops memory;
  std::optional<size_t> most = 0;
  {
    DistinctParts parts(&memory, Budget(test.limit), input.kind, false, input.contexts, input.partitions, input.block_rows, kPassRows);
    memory.parts = &parts;
    std::thread first([&] {
      for (size_t begin = 0; begin < test.first; begin += input.batch) Add(parts, input.kind, 0, Batch(input, begin));
      memory.stopped.release();  // If no pass asked for memory, nobody waits for that.
    });
    memory.stopped.acquire();
    const bool stopped = !memory.parts;
    memory.counted.fail_at = test.left == SIZE_MAX ? SIZE_MAX : memory.counted.allocations + test.left;
    memory.counted.largest = test.largest;
    try {
      for (size_t begin = test.first; begin < input.rows; begin += input.batch) {
        Add(parts, input.kind, 1, Batch(input, begin));
        most = std::max<size_t>(*most, memory.counted.live);
      }
    } catch (const EngineError&) {
      most.reset();
    }
    memory.counted.fail_at = memory.counted.largest = SIZE_MAX;
    memory.goes_on.release();
    first.join();
    CHECK(stopped);
    if (most) {
      for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
      Finish(input, parts);
    }
  }
  CHECK(memory.counted.live == 0);
  return most;
}

// Texts take more than their rows. So few rows may wait once their texts take a quarter of what is free: here one of 4 MiB. The 4,000 different
// texts take almost one. With plenty of memory 32,000 rows can wait for a pass, and take more than twice that.
void TextsDoNotPileUp() {
  const Input input{"repeats", Kind::Text, 80'000, [](size_t i) { const auto bytes = std::string(200, 'x') + std::to_string(i * 7919 % 4'000); return Row{{}, 0, bytes, HashText(bytes)}; }, 32, 8, 1};
  constexpr uint64_t limit = 4 << 20;
  for (const bool little : {true, false}) {
    Counted memory;
    DistinctParts parts(&memory, Budget(little ? limit : 1 << 30), input.kind, false, input.contexts, input.partitions, input.block_rows, 4'096);
    size_t most = 0;
    for (size_t begin = 0; begin < input.rows; begin += input.batch) {
      Add(parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
      most = std::max<size_t>(most, memory.live);
    }
    CHECK(little ? most < limit : most > 2 * limit);
    for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
    Finish(input, parts);
  }
  // Beside a pass that is stopped, the texts of all rows are 12 MiB here, and the different ones a bit more than half a MiB.
  CHECK(TakenBeside({.rows = 64'000, .first = 4'000}).value() < 6 << 20);
  size_t failures = 0;
  while (!TakenBeside({.rows = 12'000, .first = 4'000, .limit = 2 << 20, .left = failures + 1})) ++failures;
  CHECK(failures > 30);
  // Long texts stay in the common blocks, which have 1 MiB each. A copy for 32 rows would take more.
  CHECK(TakenBeside({.rows = 1'200, .first = 600, .length = 40'000, .one_partition = true, .largest = 9 << 17}));
}

// The same for a long input with few different numbers. Far more rows come than may wait, so this needs one pass after the other.
void FewNumbersOfManyRows() {
  for (const size_t pass_rows : {1, 64}) {
    const Input input{"500 numbers", Kind::Number, 60'000, [](size_t i) { return Row{{}, static_cast<int64_t>(i * 7919 % 500) - 1}; }};
    Counted memory;
    DistinctParts parts(&memory, Budget(), input.kind, false, input.contexts, input.partitions, 8, pass_rows);
    for (size_t begin = 0; begin < input.rows; begin += input.batch) {
      Add(parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
      // In each partition those that wait for a pass, and a block of each context.
      CHECK(parts.RowCount() <= 3 * 500 + input.partitions * (4 * pass_rows + 8 * input.contexts) + input.batch);
    }
    for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
    Finish(input, parts);
  }
}

// Each row is worth a pass here. The texts are all in the first partition, which looks the most often. When a pass is over and nothing
// waits, there must not be another one.
void EachTextIsWorthAPass() {
  const Input input{"3 texts", Kind::Text, 3'000, [](size_t i) { return Row{{}, 0, std::to_string(i % 3), i % 3}; }};
  Counted memory;
  DistinctParts parts(&memory, Budget(), input.kind, false, input.contexts, input.partitions, 8, 1);
  for (size_t begin = 0; begin < input.rows; begin += input.batch) Add(parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
  for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
  Finish(input, parts);
}

// 40 MB of texts, of which 2 MB differ. A block of them is free once no row that waits has its text there.
void TextsThatRepeatAreFreed() {
  const Input input{"texts of 2 MB", Kind::Text, 20'000, [](size_t i) {
                      const auto bytes = std::string(2'000, 'x') + std::to_string(i * 7919 % 997);
                      return Row{{}, 0, bytes, HashText(bytes)};
                    }};
  Counted memory;
  auto parts = Make(input, memory, Budget());
  size_t most = 0;
  for (size_t begin = 0; begin < input.rows; begin += input.batch) {
    Add(parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
    most = std::max<size_t>(most, memory.live);
  }
  CHECK(most < 14 << 20);
  for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
  Finish(input, parts);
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
    if (input.rows < 4'000) continue;  // There is no pass.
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

// The same if there is room for the lookup, but not for the texts that a partition copies.
void WithoutRoomTextsStay() {
  for (const auto& input : Inputs()) {
    if (input.name != std::string("long texts")) continue;
    for (const bool to_disk : {false, true}) {
      Counted memory;
      {
        auto parts = Make(input, memory, Budget(64 << 20));
        GrowthRoom room((64 << 20) - (48 << 10));
        parts.AskForRoom(&room);
        for (size_t begin = 0; begin < input.rows; begin += input.batch) Add(parts, input.kind, begin / input.batch % input.contexts, Batch(input, begin));
        for (size_t c = 0; c < input.contexts; ++c) parts.Flush(c);
        size_t kept = 0;
        for (size_t p = 0; p < parts.partitions(); ++p) kept += parts.KeptRows(p);
        CHECK(room.Refused() && kept);
        parts.AskForRoom(nullptr);
        if (!to_disk) Finish(input, parts);
        std::set<Row> found;
        while (const auto some = to_disk ? parts.NextToSpill() : std::nullopt)
          for (size_t i = 0; i < some->count; ++i) found.insert(At(input.kind, *some, i));
        CHECK(!to_disk || found == Expected(input));
      }
      CHECK(memory.live == 0);
    }
  }
}

// Wherever the memory ends, all of it is free afterwards. Other contexts go on until they hear of the error.
void FreesAllAfterAnError() {
  for (const auto& input : Inputs()) {
    size_t failures = 0;
    for (size_t fail_at = 1;; fail_at = 2 * fail_at + 1) {
      Counted memory;
      memory.fail_at = fail_at;
      bool failed = false;
      {
        std::optional<DistinctParts> parts;
        try {
          parts.emplace(&memory, Budget(), input.kind, input.kind == Kind::Pair, input.contexts, input.partitions, input.block_rows, kPassRows);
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

// The block that a context begins next for its texts is as large as it says: small ones at first.
void SaysHowLargeTheNextBlockIs() {
  Counted memory;
  DistinctParts parts(&memory, Budget(), Kind::Text, false, 1, 8, kDistinctBlockRows, 1 << 20);
  const std::vector<Row> text{{{}, 0, std::string(40'000, 'x'), 0}};  // All go to the first partition, whose rows fit in one block.
  CHECK(parts.NextTextBlockBytes(0) == 64 << 10);
  Add(parts, Kind::Text, 0, text);
  size_t blocks = 0, last = 0;
  for (size_t i = 1; i < kDistinctBlockRows; ++i) {
    const size_t said = parts.NextTextBlockBytes(0), before = memory.live;
    Add(parts, Kind::Text, 0, text);
    if (memory.live == before) continue;
    CHECK(memory.live == before + said);
    last = said;
    ++blocks;
  }
  CHECK(blocks > 16 && last == 1 << 20);
}

// The same for texts of which only one or a few fit into a block. What stays empty there can be as much as the texts.
void SaysWhatLongTextsTake() {
  for (const size_t length : {60'000, 200'000, 600'000}) {
    Counted memory;
    DistinctParts parts(&memory, Budget(), Kind::Text, false, 1, 8, 64, 4'096);
    uint64_t said = 0, took = 0, bytes = 0;
    for (size_t i = 0; bytes < 30 << 20; ++i) {
      std::vector<Row> rows;
      for (size_t j = 0; j < (4 << 20) / length; ++j) rows.push_back({{}, 0, std::string(length - 50 * (j % 7), 'x') + std::to_string(i * 1000 + j), HashNumber(i * 1000 + j)});
      uint64_t text_bytes = 0;
      for (const auto& row : rows) text_bytes += row.text.size();
      const uint64_t says = parts.GrowthBytes(0, rows.size(), text_bytes), before = memory.live;
      Add(parts, Kind::Text, 0, rows);
      if (i) CHECK(memory.live <= before + says + (1 << 10));  // Before the first texts nobody knows how long they are.
      if (i) said += says, took += memory.live - before;
      bytes += text_bytes;
    }
    CHECK(said < 3 * took);
  }
}

// What a context takes with its next rows is at most what it says. The rows here are too few for a pass.
void SaysWhatItTakes() {
  for (auto input : Inputs()) {
    input.block_rows = 256;
    Counted memory;
    auto parts = Make(input, memory, Budget());
    input.batch = 50;
    for (size_t begin = 0; begin < 12 * input.batch; begin += input.batch) {
      const size_t context = begin / input.batch % input.contexts;
      const auto rows = Batch(input, begin);
      uint64_t text_bytes = 0;
      for (const auto& row : rows) text_bytes += row.text.size();
      const uint64_t said = parts.GrowthBytes(context, rows.size(), text_bytes), before = memory.live;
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
    for (const auto& [name, run] : {Test{"each row once", FindsEachRowOnce}, Test{"repeats do not pile up", RepeatsDoNotPileUp}, Test{"few numbers of many rows", FewNumbersOfManyRows}, Test{"texts do not pile up", TextsDoNotPileUp}, Test{"each text is worth a pass", EachTextIsWorthAPass}, Test{"texts are freed", TextsThatRepeatAreFreed}, Test{"to disk", SpillsAllRows},
                                    Test{"without room", WithoutRoomRowsWait}, Test{"without room for texts", WithoutRoomTextsStay}, Test{"after an error", FreesAllAfterAnError}, Test{"growth", SaysWhatItTakes}, Test{"the next block of texts", SaysHowLargeTheNextBlockIs}, Test{"growth of long texts", SaysWhatLongTextsTake}}) {
      std::cerr << name << "\n";
      run();
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
  }
}
