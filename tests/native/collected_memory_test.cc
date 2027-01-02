// SPDX-License-Identifier: MIT
// Medians and lists of numbers keep all values of a group. They go to disk only if the memory does not last.
#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "collected.h"
#include "failing_resource.h"
#include "grouping.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory_resource>
#include <new>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
namespace {
constexpr int64_t kRows = 64 << 10, kBatchRows = 1024;
constexpr uint64_t kValueBytes = kRows * sizeof(int64_t);

struct Outcome {
  uint64_t spilled;
  bool right;
};

const std::string kMedian = "SELECT k, quantile_disc(x, 0.5) AS m FROM t GROUP BY k";
// The same by way of a list, which has a condition and a sort key with each value.
const std::string kList = "SELECT k, l[(len(l) + 1) // 2] AS m FROM (SELECT k, array_agg(x ORDER BY x) AS l FROM t GROUP BY k) AS q";

int64_t Key(int64_t row, int64_t groups) { return row * 7919 % groups; }
int64_t Number(int64_t row) { return row * 104'729 % 1'000'003; }

Table Rows(int64_t groups, int64_t rows = kRows) {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"x", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t row = 0; row < rows;) {
    std::vector<Cell> keys, numbers;
    for (const auto end = row + kBatchRows; row < end; ++row) keys.push_back(Key(row, groups)), numbers.push_back(Number(row));
    batches.push_back(FixtureBatch(schema, {std::move(keys), std::move(numbers)}));
  }
  return Table::FromBatches(schema, std::move(batches));
}

// The median of each group. `limit`: times the size of all values.
Outcome Medians(size_t threads, int64_t groups, double limit, const std::string& sql = kMedian) {
  std::map<int64_t, std::vector<int64_t>> values;
  for (int64_t row = 0; row < kRows; ++row) values[Key(row, groups)].push_back(Number(row));
  const auto directory = MakeTestDirectory("quixote-collected-values");
  Outcome outcome{};
  {
    const auto bytes = static_cast<uint64_t>(limit * double(kValueBytes));
    const auto runtime = MakeTestRuntime({threads, 1, 4 * bytes, directory, 64 << 20});
    Session session(runtime, bytes);
    session.RegisterTable("t", Rows(groups));
    const auto result = session.Sql(sql).Collect();
    const auto keys = Values(result, 0), medians = Values(result, 1);
    outcome.right = keys.size() == values.size();
    for (size_t i = 0; i < keys.size(); ++i) {
      auto& group = values.at(*keys[i]);
      std::ranges::sort(group);
      outcome.right &= *medians[i] == group[(group.size() - 1) / 2];
    }
    outcome.spilled = runtime->stats().total_spilled_bytes;
  }
  CHECK(std::filesystem::remove(directory));
  return outcome;
}

// A context asks how much its strings can grow with the next batch, and the merge how much the values take. Going by a share of the
// memory alone, all of these would go to disk.
void ValuesStayWhileTheyFit() {
  for (const auto& [threads, groups, enough] : {std::tuple{size_t{1}, 12, 4.}, std::tuple{size_t{1}, 200, 8.}, std::tuple{size_t{4}, 12, 7.}, std::tuple{size_t{4}, 200, 10.}}) {
    const auto fits = Medians(threads, groups, enough);
    CHECK(fits.right && !fits.spilled);
    const auto tight = Medians(threads, groups, 1.5);
    CHECK(tight.right && tight.spilled);
  }
}

// Each value of such a list takes 24 bytes.
void ListsOfNumbersStayToo() {
  for (const auto& [threads, enough] : {std::pair{size_t{1}, 12.}, std::pair{size_t{4}, 20.}}) {
    const auto fits = Medians(threads, 12, enough, kList);
    CHECK(fits.right && !fits.spilled);
    const auto tight = Medians(threads, 12, 5, kList);
    CHECK(tight.right && tight.spilled);
  }
}

// One thread collects the first batches and is held, and the others do the rest meanwhile. They have to judge how much it can add. If
// all its strings have just doubled, it holds most of the memory and has not looked at them yet.
void OthersJudgeAThreadThatIsHeld() {
  constexpr int64_t rows = 16 * kBatchRows, groups = 12;
  constexpr uint64_t limit = 20 * rows * sizeof(int64_t);
  const auto directory = MakeTestDirectory("quixote-held-thread");
  const auto table = Rows(groups, rows);
  for (int64_t held_after = 1; held_after <= rows / kBatchRows; ++held_after) {
    auto [runtime, order] = ChosenOrder::Make({4, 1, 4 * limit, directory, 64 << 20});
    Session session(runtime, limit);
    session.RegisterTable("t", table);
    order->LetSomeWait(1 << 30);  // So one thread goes on alone until then.
    int64_t collected = 0;
    AfterCollecting() = [&, order = order] { if (++collected == held_after) order->RunOthers(); };
    auto stream = session.Sql(kList).Stream({.max_contexts = 4});
    CHECK(order->TakeAll(stream) == uint64_t(groups));
    AfterCollecting() = nullptr;
    CHECK(collected >= held_after && !runtime->stats().total_spilled_bytes);
  }
  CHECK(std::filesystem::remove(directory));
}

// Has room for so many bytes at once.
struct Limited : std::pmr::memory_resource {
  size_t room;
  explicit Limited(size_t room) : room(room) {}
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (bytes > room) throw EngineError(ErrorCode::ResourceLimit, "no room");
    room -= bytes;
    return std::pmr::new_delete_resource()->allocate(bytes, alignment);
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override {
    room += bytes;
    std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

// A list or a map of numbers can have any length, so there is no such bound for it.
void OnlyRecordsOfNumbersHaveABound() {
  const Field number{"x", Type::Int64, true, {}}, other{"y", Type::Int64, true, {}};
  CHECK(MostCollected(Type::Struct({number, other})) == sizeof(uint32_t) + 2 * (1 + sizeof(int64_t)));
  CHECK(!MostCollected(Type::List(number)) && !MostCollected(Type::Struct({number, {"l", Type::List(number), true, {}}})));
}

// A large string that cannot double grows by less, and keeps what is in it. If there is no room at all, it stays as it was.
void ALargeStringGrowsByWhatThereIs() {
  // A library can take a few bytes more than asked for.
  constexpr size_t kBytes = 100'000, kMore = 1'000, kFew = 64;
  for (const auto& [room, least, most] : {std::tuple{4 * kBytes, 2 * kBytes, 2 * kBytes + 100}, std::tuple{kBytes * 7 / 4, kBytes * 3 / 2, kBytes * 3 / 2 + 100},
                                          std::tuple{kBytes * 5 / 4, kBytes * 9 / 8, kBytes * 5 / 4}, std::tuple{kBytes + 2 * kMore, kBytes + kMore, kBytes + 2 * kMore}}) {
    Limited memory(kBytes + kFew);
    std::pmr::string values(&memory);
    values.reserve(kBytes);
    for (size_t i = 0; i < kBytes; ++i) values.push_back(char('a' + i % 26));
    const auto before = values;
    memory.room += room;
    MakeRoom(values, kMore);
    CHECK(values == before && values.capacity() >= least && values.capacity() <= most);
    CHECK(memory.room <= room);
  }
  Limited memory(kBytes + kFew);
  std::pmr::string values(kBytes, 'x', &memory);
  bool refused = false;
  try {
    MakeRoom(values, values.capacity() - values.size() + 1);
  } catch (const EngineError& error) {
    refused = error.code() == ErrorCode::ResourceLimit;
  }
  CHECK(refused && values == std::pmr::string(kBytes, 'x'));
  // Values that are not stored as they come take another way: booleans, and the rows of a list.
  const auto flags = FixtureBatch(Schema{{{"b", Type::Boolean, false, {}}}, {}}, {{1, 0, 1}});
  Limited tight(kBytes + kFew);
  std::pmr::string collected(kBytes, '\0', &tight);
  collected.resize(collected.capacity());
  tight.room += kBytes * 5 / 4;
  const auto before = collected.size();
  CollectValue(Type::Boolean, ColumnVector(Type::Boolean, Columns(flags)[0]), 0, collected);
  CHECK(collected.size() == before + 1 && collected.back() == 1 && collected.capacity() < kBytes * 5 / 4);
}

// Small strings share blocks. The next one is never large beside what there is, and all go back.
void SmallBlocksGrowInSmallSteps() {
  FailingResource memory;
  {
    GroupKeyStorage storage(&memory);
    std::vector<std::pair<char*, size_t>> strings;
    for (size_t i = 0; i < 20'000; ++i) {
      const size_t bytes = 1 + i * 37 % 300, before = memory.live_bytes, next = storage.NextBlock();
      CHECK(next <= std::max<size_t>(1024, before / 16));
      auto* const at = static_cast<char*>(storage.allocate(bytes, 1 + i % 2 * 7));
      CHECK(reinterpret_cast<uintptr_t>(at) % (1 + i % 2 * 7) == 0 && (memory.live_bytes == before || memory.live_bytes == before + next));
      std::fill_n(at, bytes, char(i));
      strings.emplace_back(at, bytes);
    }
    for (size_t i = 0; i < strings.size(); ++i) CHECK(std::ranges::all_of(std::string_view(strings[i].first, strings[i].second), [&](char c) { return c == char(i); }));
    // A large one has memory of its own and gives it back.
    const size_t before = memory.live_bytes;
    void* const large = storage.allocate(GroupKeyStorage::kLarge);
    CHECK(memory.live_bytes == before + GroupKeyStorage::kLarge);
    storage.deallocate(large, GroupKeyStorage::kLarge);
    CHECK(memory.live_bytes == before);
    // If there is no memory for a block, the next request can have it.
    memory.fail_next = true;
    size_t failed = 0;
    for (size_t i = 0; i < 2'000; ++i) {
      try {
        std::fill_n(static_cast<char*>(storage.allocate(200)), 200, 'y');
      } catch (const std::bad_alloc&) {
        ++failed;
      }
    }
    CHECK(failed == 1);
  }
  CHECK(!memory.live_bytes);
}
}  // namespace

int main() try {
  RUN(ValuesStayWhileTheyFit());
  RUN(ListsOfNumbersStayToo());
  RUN(OnlyRecordsOfNumbersHaveABound());
  RUN(OthersJudgeAThreadThatIsHeld());
  RUN(ALargeStringGrowsByWhatThereIs());
  RUN(SmallBlocksGrowInSmallSteps());
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
