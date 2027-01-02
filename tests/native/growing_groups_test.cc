// SPDX-License-Identifier: MIT
// Groups stay in memory as long as their tables can grow. If they cannot, there is still room to write them to disk.
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <bit>
#include <cstring>
#include <deque>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory_resource>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#ifndef _WIN32
#include <sys/resource.h>
#endif

#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "distinct_group.h"
#include "grouping.h"
#include "growth_room.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "string_ops_view.h"
#include "swiss_table.h"
#include "test_platform.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-growing-groups");
};

void TablesThatAskTogetherDoNotGetTheSameBytes() {
  constexpr uint64_t limit = 16 << 20, part = limit / 16;
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit);
  auto& state = *budget->state();
  {
    // Both see 16 free parts, of which two have to stay free. The first one has not allocated its eight parts yet.
    GrowthRoom room(2 * part);
    auto first = room.Take(state, 8 * part);
    CHECK(first && !room.Refused());
    CHECK(!room.Take(state, 7 * part) && room.Refused());
    CHECK(room.Take(state, 6 * part));  // Given back at once.
    // Until it gives back what it took, the bytes that it has allocated count twice.
    auto table = MutableBuffer::Allocate(budget, 8 * part);
    CHECK(!room.Take(state, 1));
    first.reset();
    CHECK(room.Take(state, 5 * part) && !room.Take(state, 7 * part));
  }
  // The same with threads that ask at the same moment, for a quarter each. Three fit beside what stays free.
  for (int round = 0; round < 200; ++round) {
    GrowthRoom room(2 * part);
    constexpr size_t threads = 8;
    std::barrier together(threads);
    std::atomic<size_t> taken{0};
    std::vector<std::thread> tables;
    for (size_t i = 0; i < threads; ++i) tables.emplace_back([&] {
      together.arrive_and_wait();
      const auto got = room.Take(state, 4 * part);
      taken += got.has_value();
      together.arrive_and_wait();
    });
    for (auto& table : tables) table.join();
    CHECK(taken >= 1 && taken <= 3 && room.Refused());
    CHECK(room.Take(state, 14 * part));
  }
}

// One changes what it has all the time, and nobody gets any of it meanwhile.
void ChangedRoomIsNeverFree() {
  constexpr uint64_t part = 1 << 20;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 * part);
  auto& state = *budget->state();
  GrowthRoom room(2 * part);
  GrowthRoom::Taken held(room, 0);
  CHECK(room.Change(state, held, 10 * part));
  std::atomic<bool> ends{false};
  std::atomic<size_t> asked{0}, got{0};
  std::thread other([&] {
    while (!ends) got += room.Take(state, 5 * part).has_value(), ++asked;
  });
  // What the other one asks for counts for a moment, so a change can be refused. That does not matter here.
  for (int i = 0; i < 200'000 || asked < 1000; ++i) (void)room.Change(state, held, (10 + i % 2) * part);
  ends = true;
  other.join();
  CHECK(!got && room.Refused());
  // It has the bytes also if they do not fit.
  CHECK(!room.Change(state, held, 15 * part) && !room.Take(state, 1));
  CHECK(room.Change(state, held, 0) && room.Take(state, 14 * part));
}

// Knows the most memory that was in use since the last Mark.
class Measured final : public std::pmr::memory_resource {
 public:
  void Mark() { most_ = live_; }
  size_t live() const { return live_; }
  size_t most() const { return most_; }
 private:
  void* do_allocate(size_t n, size_t alignment) override {
    most_ = std::max(most_, live_ += n);
    return std::pmr::new_delete_resource()->allocate(n, alignment);
  }
  void do_deallocate(void* p, size_t n, size_t alignment) override {
    live_ -= n;
    std::pmr::new_delete_resource()->deallocate(p, n, alignment);
  }
  bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }
  size_t live_ = 0, most_ = 0;
};

// A table never takes more than it asks for, whatever it groups.
void TablesAskForEnough() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"t", Type::Utf8, false, {}}, {"v", Type::Int64, false, {}},
                       {"f", Type::Float64, false, {}}, {"d", Type::Decimal128(30, 2), false, {}}}, {}};
  constexpr int64_t rows = 100'000;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 512 << 20);
  std::vector<Cell> k, v, f, d;
  std::vector<std::string> texts;
  for (int64_t i = 0; i < rows; ++i) {
    k.push_back(i * 7919 % 90'000 * 1'000'003);
    v.push_back(i);
    f.push_back(std::bit_cast<int64_t>(i / 4.0));
    texts.push_back(std::string(i % 5000 == 77 ? 40'000 : i % 40, 'x') + std::to_string(i * 7919 % 90'000));
  }
  const auto numbers = FixtureBatch({{schema.fields[0], schema.fields[2], schema.fields[3]}, {}}, {k, v, f});
  auto wide = MutableBuffer::Allocate(budget, rows * sizeof(Int128));
  for (int64_t i = 0; i < rows; ++i) {
    const Int128 value = i;
    std::memcpy(wide.data() + i * sizeof(value), &value, sizeof(value));
  }
  const std::vector<Column> columns{Columns(numbers)[0], MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue { return texts[i]; }),
                                    Columns(numbers)[1], Columns(numbers)[2], {std::move(wide).Freeze(), {}}};
  struct Case { const char* name; std::vector<Expr> keys, values; };
  const std::vector<Case> cases{
      {"no aggregate", {Col("k")}, {}},
      {"a number", {Col("k")}, {CountRows(), Col("v").Sum().Alias("s")}},
      {"three keys", {Col("k"), Col("v"), Col("f")}, {Col("v").Max().Alias("m")}},
      {"a text", {Col("t")}, {CountRows()}},
      {"a number and a text", {Col("k"), Col("t")}, {CountRows()}},
      {"a kept text", {Col("k")}, {Col("t").Min().Alias("a"), Col("t").Max().Alias("b")}},
      {"moments", {Col("k")}, {Col("v").StddevSamp().Alias("s"), Col("v").Avg().Alias("a"), Col("f").VarSamp().Alias("b"), Col("k").VarPop().Alias("c"),
                                Col("f").StddevPop().Alias("d")}},
      {"wide sums", {Col("k")}, {Col("d").Sum().Alias("s"), CountRows()}}};
  for (const auto& test : cases)
    for (const bool tight : {false, true}) {
      const auto plan = BindGroupBy(BindInput(schema), test.keys, test.values);
      const auto check = [&](const char* what, uint64_t asked, uint64_t before, uint64_t took, uint64_t spare) {
        if (took > asked + spare)
          throw std::runtime_error(std::string(test.name) + what + (tight ? ", tight" : "") + ": asked for " + std::to_string(asked) + " bytes beside " +
                                   std::to_string(before) + ", and took " + std::to_string(took));
      };
      // The table of a thread, which takes rows as they come. The first case has enough groups for the lookup of a partition to
      // take a page while nothing else grows.
      std::pmr::unsynchronized_pool_resource pool;
      Measured source_memory;
      GroupState source(&source_memory, plan, &source_memory);
      KernelScratch scratch(&pool);
      for (int64_t begin = 0; begin < (&test == cases.data() ? rows : rows / 4); begin += 5'000) {
        const auto grows = source.size() ? source.GrowthBytes(5'000) : std::nullopt;
        const auto before = source_memory.live();
        source_memory.Mark();
        AccumulateGroups(scratch, plan, columns, begin, 5'000, {}, source);
        size_t text = 0;
        for (int64_t i = begin; i < begin + 5'000; ++i) text += 2 * texts[i].size() + 64;  // As the smallest and the largest one.
        // Its scratch has a few numbers for each row of a batch.
        if (grows) check(", own table", *grows + text, before, source_memory.most() - before, 5'000 * 64);
      }
      // Apart from each other, so that one that asks for too much does not hide another one that takes more than it asked for.
      Measured memory, lookup_memory;
      GroupState table(&memory, plan, &memory);
      SwissTable lookup(&lookup_memory);
      swiss_util::TempVectorStack stack(&memory, 8 * SwissTable::kMiniBatchLength);
      const bool only_text = plan.keys.size() == 1 && plan.keys[0]->type.has_byte_offsets();
      uint32_t null_group = UINT32_MAX;
      std::vector<uint32_t> ids;
      for (size_t begin = 0, step = 0; begin < source.size(); begin += ids.size(), ++step) {
        ids.clear();
        for (size_t id = begin; id < std::min(source.size(), begin + (step % 3 ? 256 : 2000)); ++id) ids.push_back(static_cast<uint32_t>(id));
        const auto partials = source.EncodeSelectedPartials(budget, GroupState::SpillSchema(plan), ids);
        // With much memory a lookup takes two steps at once.
        lookup.share(tight ? 0 : 1 << 30, 16);
        const auto arrays = table.GrowthOfPartition(ids.size(), tight);
        const uint64_t asked = arrays.more + arrays.moved + Columns(partials)[0].values.size(), lookup_asked = lookup.GrowthBytes(ids.size());
        const uint64_t before = memory.live(), lookup_before = lookup_memory.live();
        memory.Mark();
        lookup_memory.Mark();
        if (tight) table.ReserveMore(ids.size());
        if (only_text) table.MergePartialsTextKey(partials, null_group);
        else table.MergePartialsWithSwiss(partials, lookup, stack);
        // To decode what came takes a little, and the list of blocks and pages grows.
        check("", asked, before, memory.most() - before, (16 << 10) + before / 256);
        check(", lookup", lookup_asked, lookup_before, lookup_memory.most() - lookup_before, 1024);
      }
      CHECK(table.size() == source.size());
    }
}

// The same for the sets of distinct aggregates: a number, a number in each group or in two, and keys that can be missing.
void SetsAskForEnough() {
  for (const auto& [width, missing] : {std::pair{1, false}, {2, false}, {2, true}, {3, true}})
    for (const bool tight : {false, true}) {
      Measured memory;
      const std::vector<Type> types(width, Type::Int64);
      DistinctTable set(&memory, types, width - 1);
      size_t tuples = 0, most = 0;
      for (size_t step = 0; tuples < 100'000; ++step) {
        const size_t rows = step % 3 ? 256 : 1500;
        std::vector<int64_t> keys;
        std::vector<uint8_t> valid;
        std::vector<uint32_t> hashes;
        for (size_t i = tuples; i < tuples + rows; ++i) {
          for (int c = 0; c < width; ++c) {
            keys.push_back(static_cast<int64_t>(c + 1 == width ? i : i % 100));
            // The first missing key comes when the set is large.
            valid.push_back(!(missing && !c && i > 50'000 && i % 3 == 0));
          }
          hashes.push_back(static_cast<uint32_t>(i * 0x9e3779b97f4a7c15 >> 32));
        }
        const uint64_t asked = set.GrowthBytes(rows, tight), before = memory.live();
        memory.Mark();
        if (tight) set.ReserveMore(rows);
        set.InsertBatch(keys, valid, hashes);
        // The first rows make the lookup.
        if (const auto took = memory.most() - before; step && took > asked + (16 << 10) + before / 256)
          throw std::runtime_error("a set of " + std::to_string(width) + (tight ? ", tight" : "") + ": asked for " + std::to_string(asked) + " bytes beside " +
                                   std::to_string(before) + ", and took " + std::to_string(took));
        tuples += rows;
        most = std::max(most, memory.most());
        if (!tight && most > DistinctTable::BytesFor(tuples, width) + (16 << 10))
          throw std::runtime_error("a new set of " + std::to_string(width) + " took " + std::to_string(most) + " bytes for " + std::to_string(tuples) + " tuples");
      }
      CHECK(set.size() == tuples);
    }
}

// Each thread numbers the texts and wide decimals of its own table as they come. The count must see the values: equal ones
// once, and different ones apart.
void GroupsOfSeveralThreadsAreCounted() {
  struct NoRoom final : std::pmr::memory_resource {
    void* do_allocate(size_t, size_t) override { throw EngineError(ErrorCode::ResourceLimit, "no room"); }
    void do_deallocate(void*, size_t, size_t) override {}
    bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }
  } no_room;
  auto* const memory = std::pmr::new_delete_resource();
  Session session(MakeTestRuntime({1, 1, uint64_t{2} << 30}), uint64_t{1} << 30);
  for (const std::string keys : {"v AS a", "'group ' || v AS a", "encode('group ' || v) AS a", "v::DECIMAL(9, 2) AS a", "v::DECIMAL(30, 2) AS a", "v / 8.0 AS a", "v % 2 = 0 AS a, v AS b",
                                 "DATE '2000-01-01' + v::INTEGER AS a", "TIMESTAMP '2000-01-01' + v * INTERVAL '1' MINUTE AS a", "v % 100 AS a, v::DECIMAL(38, 0) AS b",
                                 "'x' || v % 300 AS a, NULLIF(v % 7, 3) AS b, v AS c"})
    // Four tables have `shared` groups in another order each, and each has `apart` groups for itself.
    for (const auto [shared, apart] : {std::pair{12'000, 0}, {0, 5'000}, {8'000, 4'000}}) {
      std::deque<BoundPlan> plans;
      std::deque<GroupState> tables;
      std::vector<const GroupState*> states;
      for (int table = 0; table < 4; ++table) {
        const auto rows = std::to_string(shared + apart);
        const auto input = session.Sql("SELECT " + keys + " FROM (SELECT CASE WHEN i < " + std::to_string(shared) + " THEN i ELSE i + " + std::to_string(table * apart) +
                                       " END AS v FROM (SELECT (range * 7919 + " + std::to_string(table * 1013) + ") % " + rows + " AS i FROM range(" + rows + ")))").Collect();
        std::vector<Expr> columns;
        for (const auto& field : input.schema().fields) columns.push_back(Col(field.name));
        plans.push_back(BindGroupBy(BindInput(input.schema()), columns, {CountRows()}));
        tables.emplace_back(memory, plans.back(), memory);
        std::pmr::unsynchronized_pool_resource pool;
        KernelScratch scratch(&pool);
        for (const auto& batch : input.batches()) AccumulateGroups(scratch, plans.back(), Columns(batch), 0, batch.num_rows(), {}, tables.back());
        states.push_back(&tables.back());
      }
      const uint64_t all = shared + 4 * apart, sum = 4 * (shared + apart);
      const auto count = [&](uint64_t room, std::pmr::memory_resource* resource = std::pmr::new_delete_resource(), bool stop = false) {
        return DifferentGroups(states, room, resource, [=] { return stop; });
      };
      const auto check = [&](const char* what, uint64_t got, uint64_t least, uint64_t most) {
        if (got < least || got > most)
          throw std::runtime_error(keys + ", " + std::to_string(shared) + " shared and " + std::to_string(apart) + " apart, " + what + ": " + std::to_string(got) + " and not " + std::to_string(all));
      };
      check("all keys", count(1 << 20), all, all);
      check("a sample", count(32 << 10), all, std::min(sum, all * 3 / 2));  // Of about 400 keys.
      check("little room", count(8 << 10), sum, sum);
      check("no memory", count(1 << 20, &no_room), sum, sum);
      check("cancelled", count(1 << 20, memory, true), sum, sum);
    }
}

// The summary of a set has the numbers of each of its groups.
void SummariesTakeWhatIsExpected() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"j", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  struct Case { std::vector<Expr> keys, values; };
  for (const auto& [keys, values] : std::vector<Case>{{{Col("k")}, {Col("v").CountDistinct(), CountRows()}},
                                                      {{Col("k"), Col("j")}, {ExprAccess::SumDistinct(Col("v")), ExprAccess::AvgDistinct(Col("v")).Alias("a"), CountRows()}}}) {
    std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), keys, values));
    while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
    CHECK(plan);
    const auto storage = DistinctStoragePlan(plan);
    const auto operands = DistinctOperands(*plan, *storage);
    const auto key_count = plan->keys.size();
    for (const int64_t groups : {10'000, 45'000, 100'000}) {
      Measured memory;
      DistinctTable set(&memory, std::vector<Type>(key_count + 1, Type::Int64), key_count);
      std::vector<int64_t> tuples;
      std::vector<uint32_t> hashes;
      for (int64_t i = 0; i < 100'000; ++i) {
        for (size_t c = 0; c < key_count; ++c) tuples.push_back(i % groups);
        tuples.push_back(i);
        hashes.push_back(static_cast<uint32_t>(i * 0x9e3779b97f4a7c15 >> 32));
      }
      set.InsertBatch(tuples, std::vector<uint8_t>(tuples.size(), 1), hashes);
      set.DropLookup();
      const auto before = memory.live();
      memory.Mark();
      DistinctReducer reducer;
      while (!reducer.Step(&memory, set, operands[0].reductions, {}, {}, 8192)) {}
      CHECK(reducer.summary->size() == size_t(groups));
      const auto expected = groups * GroupDistinctSummary::BytesPerGroup(key_count, operands[0].reductions) + (64 << 10);
      if (const auto took = memory.most() - before; took > expected)
        throw std::runtime_error("a summary of " + std::to_string(groups) + " groups with " + std::to_string(key_count) + " keys took " +
                                 std::to_string(took) + " bytes and not " + std::to_string(expected));
    }
  }
}

// A context says what it takes with its next batch: first for a set of its own, and then for the chunks of rows that wait for
// a partition. Here the sets of the partitions get no room, so nothing else takes any.
void ContextsSayWhatTheyTakeNext() {
  const std::vector<Expr> none, by_key{Col("k")};
  const Session values(MakeTestRuntime({1, 1, uint64_t{1} << 30}), uint64_t{1} << 28);
  for (const auto& [keys, texts] : {std::pair(none, false), std::pair(by_key, false), std::pair(none, true)}) {
    const Schema schema{{{"k", Type::Int64, false, {}}, {"v", texts ? Type::Utf8 : Type::Int64, false, {}}}, {}};
    std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), keys, {Col("v").CountDistinct(), CountRows()}));
    while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
    CHECK(plan);
    const auto storage = DistinctStoragePlan(plan);
    const auto operands = DistinctOperands(*plan, *storage);
    constexpr uint64_t limit = 64 << 20;
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), limit);
    Measured memory;
    std::pmr::unsynchronized_pool_resource pool;
    DistinctState state(&memory, budget, *plan, operands, 2);
    state.KeepFree(limit);
    KernelScratch scratch(&pool);
    size_t alone = 0, divided = 0;
    uint64_t asked_then = 0, live_then = 0;  // Since there are partitions.
    for (int64_t step = 0; step < 40; ++step) {
      constexpr int64_t rows = 1500;
      const auto table = values.Sql("SELECT i % 100 AS k, " + std::string(texts ? "repeat('x', 90) || (1000000000 + i * 7919)" : "i * 7919") + " AS v FROM range(" + std::to_string(step * rows) + ", " + std::to_string((step + 1) * rows) + ") t(i)").Collect();
      const auto& batch = table.batches().front();
      CHECK(batch.num_rows() == rows);
      const auto partitions = state.NumPartitions(0);
      const uint64_t asked = state.OwnGrowthBytes(0, rows, texts ? rows * 100 : 0), before = memory.live();
      memory.Mark();
      state.IngestBatch(0, scratch, Columns(batch), 0, rows, {});
      const auto took = memory.most() - before;
      // Nobody knows anything before the first batch, and who makes the partitions looks for room itself.
      if (!step) continue;
      if (partitions != state.NumPartitions(0)) {
        live_then = memory.live();
        continue;
      }
      ++(partitions ? divided : alone);
      // One batch can fill many chunks at once, but all of them together only as many as they have rows for.
      if (partitions) asked_then += asked;
      if (partitions ? memory.live() > live_then + asked_then + (8 << 10) : took > asked + (8 << 10))
        throw std::runtime_error("batch " + std::to_string(step) + " with " + std::to_string(keys.size()) + " keys and " + std::to_string(partitions) +
                                 " partitions: asked for " + std::to_string(asked) + " bytes and took " + std::to_string(took));
    }
    CHECK(alone > 3 && divided > 10);
  }
}

// The same for several columns of texts. They share the bytes of a batch, but each can begin a larger block for its part, and leave the end of the last
// one empty. Here also with partitions from the second batch on.
void ColumnsOfTextsSayWhatTheyTakeNext() {
  const Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}), uint64_t{1} << 29);
  DistinctState::SmallSetRows() = 10;
  for (const bool divided : {false, true}) {
    DistinctState::OwnTextBytes() = divided ? 0 : 1 << 30;
    for (const size_t columns : {2, 5})
      for (const auto& [text, rows, few] : {std::tuple<std::string, size_t, size_t>{"repeat('x', 90)", 900, 4}, {"repeat('x', 900)", 290, 4}, {"repeat('x', 900)", 580, 4},
                                            {"repeat('x', 21900)", 150, 20}, {"repeat('x', CASE WHEN i % 2 = 0 THEN 33000 ELSE 1 END)", 60, 20},
                                            {"repeat('x', CASE WHEN i < 4 THEN 0 ELSE 900 END)", 580, 4}}) {
        Schema schema;
        std::vector<Expr> counts;
        std::string select;
        for (size_t c = 0; c < columns; ++c) {
          const auto name = "c" + std::to_string(c);
          schema.fields.push_back({name, Type::Utf8, false, {}});
          counts.push_back(Col(name).CountDistinct());
          select += (c ? ", " : "") + text + " || (1000000000 + i * 7919) AS " + name;
        }
        std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {}, counts));
        while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
        CHECK(plan);
        const auto storage = DistinctStoragePlan(plan);
        const auto operands = DistinctOperands(*plan, *storage);
        const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 30);
        Measured memory;
        std::pmr::unsynchronized_pool_resource pool;
        DistinctState state(&memory, budget, *plan, operands, 2);
        state.KeepFree(uint64_t{1} << 30);
        KernelScratch scratch(&pool);
        size_t steps = 0;
        bool begun = false;
        for (size_t from = 0; from < 50 * rows && memory.live() < columns * (6 << 20);) {
          // First a few rows: later the room to move them to partitions would be as much as the others take.
          const auto to = from + (from ? rows : few);
          const auto table = session.Sql("SELECT " + select + " FROM range(" + std::to_string(std::exchange(from, to)) + ", " + std::to_string(to) + ") t(i)").Collect();
          for (const auto& batch : table.batches()) {
            uint64_t bytes = 0;
            for (const auto& column : Columns(batch))
              for (size_t row = 0; row < batch.num_rows(); ++row) bytes += StringColumnView(column).Get(row)->size();
            const auto partitions = state.NumPartitions(0);
            const uint64_t asked = state.OwnGrowthBytes(0, batch.num_rows(), bytes), before = memory.live();
            memory.Mark();
            state.IngestBatch(0, scratch, Columns(batch), 0, batch.num_rows(), {});
            if (!std::exchange(begun, true) || partitions != state.NumPartitions(0)) continue;  // As above.
            CHECK(divided == (partitions > 0));
            const auto took = memory.most() - before;
            // One batch can begin some chunks of rows more than its share. With some MiB of text, the last block of each column can be larger than it
            // says. And after the first few rows it does not ask for far too much.
            if (took > asked + (64 << 10) + (bytes > 2 << 20 ? bytes / 6 : 0) || (!steps++ && asked > 4 * bytes + columns * (1 << 20)))
              throw std::runtime_error(std::to_string(columns) + " columns of " + text + (divided ? " with" : " without") + " partitions: asked for " + std::to_string(asked) + " bytes and took " + std::to_string(took));
          }
        }
        CHECK(steps);
      }
  }
  // The order of the columns does not matter. Here one has blocks of 1 MiB so far, and the other one small ones.
  const auto texts = session.Sql("SELECT repeat('x', 900) || (1000000000 + i) AS u, 'w' || i AS w FROM range(6000) t(i)").Collect();
  std::vector<uint64_t> asked;
  DistinctState::OwnTextBytes() = 0;
  for (const auto& [first, second] : {std::pair{0, 1}, std::pair{1, 0}}) {
    const Schema schema{{{"a", Type::Utf8, false, {}}, {"b", Type::Utf8, false, {}}}, {}};
    std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {}, {Col("a").CountDistinct(), Col("b").CountDistinct()}));
    while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
    const auto storage = DistinctStoragePlan(plan);
    const auto operands = DistinctOperands(*plan, *storage);
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 30);
    std::pmr::unsynchronized_pool_resource pool;
    DistinctState state(&pool, budget, *plan, operands, 2);
    KernelScratch scratch(&pool);
    for (const auto& batch : texts.batches()) {
      const std::array<Column, 2> columns{Columns(batch)[first], Columns(batch)[second]};
      state.IngestBatch(0, scratch, columns, 0, batch.num_rows(), {});
    }
    CHECK(state.NumPartitions(0) && state.NumPartitions(1));
    asked.push_back(state.OwnGrowthBytes(0, 500, 500'000));
  }
  CHECK(asked[0] == asked[1]);
  DistinctState::SmallSetRows() = 8192;
  DistinctState::OwnTextBytes() = 16 << 20;
}

// A lookup that grows several times with one batch, by one step or by two.
void LookupsAskForEverySize() {
  for (const uint64_t memory : {0, 1 << 20, 1 << 30})
    for (const size_t first : {1, 40, 700, 5000, 20'000})
      for (const size_t more : {1, 64, 256, 1000, 9000, 40'000}) {
        Measured resource;
        std::pmr::unsynchronized_pool_resource pool;
        SwissTable lookup(&resource);
        swiss_util::TempVectorStack stack(&pool, 8 * SwissTable::kMiniBatchLength);
        lookup.share(memory, 16);
        const SwissTable::EqualImpl equal = [](int count, const uint16_t* selected, const uint32_t*, uint32_t* mismatches, uint16_t* output, void*) {
          for (int i = 0; i < count; ++i) output[i] = selected ? selected[i] : static_cast<uint16_t>(i);
          *mismatches = count;
        };
        const SwissTable::AppendImpl append = [](int, const uint16_t*, void*) {};
        uint32_t next = 0;
        const auto add = [&](size_t groups) {
          while (groups) {
            const auto count = std::min<size_t>(groups, 256);
            std::array<uint32_t, 256> hashes, ids;
            for (size_t i = 0; i < count; ++i) hashes[i] = ++next * 0x9e3779b9;
            lookup.map(static_cast<int>(count), hashes.data(), ids.data(), &stack, equal, append, nullptr);
            groups -= count;
          }
        };
        add(first);
        const uint64_t asked = lookup.GrowthBytes(more), before = resource.live();
        resource.Mark();
        add(more);
        CHECK(lookup.num_inserted() == first + more);
        // The list of the pages with hashes grows as well.
        if (const auto took = resource.most() - before; took > asked + 1024)
          throw std::runtime_error("a lookup of " + std::to_string(first) + " and " + std::to_string(more) + " groups asked for " + std::to_string(asked) +
                                   " bytes and took " + std::to_string(took));
      }
}

// The same for rows that wait. The keys can all go to one partition, or fill all of them at the same time.
void WaitingRowsAskForEnough() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").Sum().Alias("s")});
  std::vector<Cell> k, v;
  for (int64_t i = 0; i < 40'000; ++i) {
    k.push_back(i < 20'000 ? i * 1'000'003 : 7);
    v.push_back(i);
  }
  const auto input = FixtureBatch(schema, {k, v});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  NumericPartitions rows(&resource, budget, plan, 16);
  for (uint64_t begin = 0; begin < 40'000;) {
    const auto count = std::min<uint64_t>(40'000 - begin, begin % 3 ? 777 : 5000);
    const uint64_t asked = rows.GrowthBytes(count), before = budget->state()->Used();
    rows.Append(Columns(input), begin, count, {});
    CHECK(budget->state()->Used() - before <= asked + 4096);
    begin += count;
  }
}


// The numbers `v` from zero on, and `u`, which is another one in each row and in no order.
struct Rows {
  Rows(size_t threads, bool source, size_t rows = 200'000) : threads(threads), source(source), runtime(MakeTestRuntime({threads, 1, uint64_t{2} << 30, directory.path})),
                                      session(runtime, uint64_t{1} << 30) {
    (void)session.Execute("CREATE TABLE stored AS SELECT range AS v, range * 7046029 % 1000000007 AS u FROM range(" + std::to_string(rows) + ")");
    stored = session.Sql("SELECT v, u FROM stored").Collect();
  }
  // Groups them with this limit, checks how many rows and groups there are and what they add up to, and returns the bytes
  // that went to disk. A source does not say how many rows it has.
  uint64_t Written(const std::string& key, uint64_t limit, const std::string& where = "true") {
    return WrittenBy("SELECT sum(n), count(*), sum(s) FROM (SELECT count(*) AS n, sum(v) AS s FROM t WHERE " + where + " GROUP BY " + key + ")", limit);
  }
  // The same for a query that gives three numbers.
  uint64_t WrittenBy(const std::string& sql, uint64_t limit) {
    const auto answer = [&](uint64_t memory) {
      session.RegisterQuery("t", source ? session.FromSource(std::make_shared<BatchesSource>(*stored)) : session.FromTable(*stored));
      const auto got = session.Sql(sql).Collect({.memory_limit = memory, .max_contexts = threads});
      return std::array{Values(got, 0), Values(got, 1), Values(got, 2)};
    };
    const auto before = runtime->stats().total_spilled_bytes;
    auto& expected = answers[sql];
    if (!expected) expected = answer(uint64_t{1} << 30);
    CHECK(runtime->stats().total_spilled_bytes == before);
    const auto fail = [&](const std::string& what) { throw std::runtime_error(sql + " with " + std::to_string(limit >> 20) + " MiB: " + what); };
    try {
      if (answer(limit) != *expected) fail("a wrong answer");
    } catch (const EngineError& error) { fail(error.what()); }
    CHECK(!runtime->stats().spilled_bytes);
    return runtime->stats().total_spilled_bytes - before;
  }
  const size_t threads;
  const bool source;
  const Directory directory;
  const std::shared_ptr<Runtime> runtime;
  Session session;
  std::optional<Table> stored;
  std::map<std::string, std::optional<std::array<std::vector<Cell>, 3>>> answers;  // With enough memory.
};

void GroupsThatFitStayInMemory() {
  Rows rows(4, false);
  // The tables take about half of the limit. How much depends on the steps in which the vectors of a library grow.
  CHECK(!rows.Written("u", 34 << 20) && !rows.Written("u, v % 1000", 40 << 20));
  // These have a text. How long it can be is known only if there is enough memory for each thread.
  Rows two(2, false);
  PartitionedGroupingActivationGroups() = 4096;
  const auto written = two.Written("repeat('x', 400) || v", 256 << 20);
  PartitionedGroupingActivationGroups() = 0;
  CHECK(!written);
}

// Per-context tables over a text key column stay in memory well below 128 MiB per thread
// when all contexts' worst-case next morsels and serial merge fit, while tighter limits,
// high cardinality, and late oversized keys still flush to disk without running out of memory.
void TextGroupsFitBelowPerContextThreshold() {
  const Directory directory;
  const auto prep_runtime = MakeTestRuntime({4, 1, uint64_t{1} << 30});
  Session prep(prep_runtime, uint64_t{512} << 20);
  const auto stored = prep.Sql(
      "SELECT lpad((range % 1000)::VARCHAR, 4, '0') || repeat('x', (range % 1000) * 397 % 400) AS d, "
      "       range AS v FROM range(200000)").Collect();
  const std::string sql =
      "SELECT count(*), sum(n), sum(s) FROM (SELECT d, count(*) AS n, sum(v) AS s FROM t GROUP BY d)";
  auto [runtime, order] = ChosenOrder::Make({16, 1, uint64_t{1} << 30, directory.path});
  order->RunByItself(*runtime);
  Session session(runtime, uint64_t{512} << 20);
  auto run = [&](const Table& table, bool source, uint64_t limit, const std::array<std::vector<Cell>, 3>& expected) {
    order->Seed(0);
    session.RegisterQuery("t", source ? session.FromSource(std::make_shared<BatchesSource>(table))
                                      : session.FromTable(table));
    const auto before = runtime->stats().total_spilled_bytes;
    const auto got = session.Sql(sql).Collect({.memory_limit = limit, .max_contexts = 16});
    order->Rest();
    CHECK((std::array{Values(got, 0), Values(got, 1), Values(got, 2)}) == expected);
    CHECK(!runtime->stats().spilled_bytes);
    return runtime->stats().total_spilled_bytes - before;
  };
  prep.RegisterQuery("t", prep.FromTable(stored));
  const auto base = prep.Sql(sql).Collect({.memory_limit = uint64_t{256} << 20, .max_contexts = 4});
  const std::array expected{Values(base, 0), Values(base, 1), Values(base, 2)};
  // 16 contexts x 1,000 ~200 B texts take ~6 MiB; fits in 16 MiB and 24 MiB without spilling.
  CHECK(!run(stored, false, 16 << 20, expected));
  CHECK(!run(stored, false, 24 << 20, expected));
  CHECK(!run(stored, true, 16 << 20, expected));
  // Tighter limits still finish cleanly (exact rows, no leftover spill files).
  (void)run(stored, false, 6 << 20, expected);
  // Many distinct texts spill cleanly across tight limits; 4 MiB cannot hold even one context's table.
  const auto many = prep.Sql(
      "SELECT lpad((range % 15000)::VARCHAR, 5, '0') || repeat('y', 195) AS d, "
      "       range AS v FROM range(60000)").Collect();
  prep.RegisterQuery("t", prep.FromTable(many));
  const auto many_base = prep.Sql(sql).Collect({.memory_limit = uint64_t{256} << 20, .max_contexts = 4});
  const std::array many_expected{Values(many_base, 0), Values(many_base, 1), Values(many_base, 2)};
  CHECK(run(many, false, uint64_t{4} << 20, many_expected) > 0);
  for (const uint64_t limit : {uint64_t{8} << 20, uint64_t{12} << 20})
    (void)run(many, false, limit, many_expected);
  // A late 3 MiB text arriving after per-context tables cross the conservative share finishes
  // without exceeding the memory limit.
  const auto giant = prep.Sql(
      "SELECT lpad((range % 1000)::VARCHAR, 4, '0') || repeat('x', 200) AS d, range AS v FROM range(200000) "
      "UNION ALL SELECT 'G' || repeat('z', 3145728) AS d, 200000 AS v").Collect();
  prep.RegisterQuery("t", prep.FromTable(giant));
  const auto giant_base = prep.Sql(sql).Collect({.memory_limit = uint64_t{256} << 20, .max_contexts = 4});
  const std::array giant_expected{Values(giant_base, 0), Values(giant_base, 1), Values(giant_base, 2)};
  (void)run(giant, false, 10 << 20, giant_expected);
  (void)run(giant, false, 12 << 20, giant_expected);
  // Expressions that build unreserved temporary strings (such as repeat()) stay on the
  // conservative share and spill on refusal so a late expanding row still finishes.
  const auto expanding = prep.Sql(
      "SELECT lpad((range % 1000)::VARCHAR, 4, '0') || repeat('x', 200) AS d, 1::BIGINT AS c FROM range(320000) "
      "UNION ALL SELECT '0000' || repeat('x', 200) AS d, 60000::BIGINT AS c").Collect();
  session.RegisterQuery("t", session.FromTable(expanding));
  for (const uint64_t limit : {uint64_t{16} << 20, uint64_t{18} << 20}) {
    order->Seed(0);
    const auto got_rep = session.Sql(
        "SELECT count(*), max(m) FROM (SELECT d, max(length(repeat(d, c))) AS m FROM t GROUP BY d)")
        .Collect({.memory_limit = limit, .max_contexts = 16});
    order->Rest();
    CHECK(Values(got_rep, 0) == std::vector<Cell>{int64_t{1000}});
    CHECK(Values(got_rep, 1) == std::vector<Cell>{int64_t{12240000}});
    CHECK(!runtime->stats().spilled_bytes);
  }
}

// With a deterministic context order, an oversized row that arrives after per-context tables
// cross the conservative share sets phase = Flush while another context is still accumulating
// its batch: the flush waits until that active context finishes, wakes the sleeping contexts,
// runs once, and loses neither the in-flight batch nor the oversized row.
void OversizedFlushWaitsForActiveBatch() {
  const Directory directory;
  constexpr uint64_t kLimit = uint64_t{5} << 20;  // limit / 4 = 1.25 MiB, input_bytes = 80 KiB (4 contexts)
  constexpr int64_t kWarmRows = 350;  // 350 * 204 B = 71.4 KiB < 80 KiB per batch
  const auto maker = MakeTestRuntime({1, 1, uint64_t{64} << 20});
  Session prep(maker, uint64_t{32} << 20);
  const auto warm = InBatchesOf(kWarmRows, prep.Sql(
      "SELECT lpad((range % 1000)::VARCHAR, 4, '0') || repeat('x', 200) AS d, range + 1 AS v FROM range(7000)").Collect());
  const auto in_flight = prep.Sql(
      "SELECT 'in_flight_' || range::VARCHAR AS d, 1000000 + range AS v FROM range(100)").Collect();
  const auto giant = prep.Sql(
      "SELECT 'GIANT_' || repeat('z', 262144) AS d, 9999999::BIGINT AS v").Collect();
  const auto after = prep.Sql(
      "SELECT 'after_' || range::VARCHAR AS d, 2000000 + range AS v FROM range(100)").Collect();
  const int64_t warm_batches = static_cast<int64_t>(warm.batches().size());
  CHECK(warm_batches >= 20 && in_flight.batches().size() == 1 && giant.batches().size() == 1 && after.batches().size() == 1);
  std::vector<Batch> batches;
  for (const auto* part : {&warm, &in_flight, &giant, &after})
    batches.insert(batches.end(), part->batches().begin(), part->batches().end());
  const Table table = Table::FromBatches(warm.schema(), std::move(batches));
  constexpr int64_t kExpectedGroups = 1000 + 100 + 1 + 100;
  constexpr int64_t expected_rows = 7000 + 100 + 1 + 100;
  constexpr int64_t expected_sum =
      7000LL * 7001 / 2 + (100LL * 1'000'000 + 4950) + 9'999'999 + (100LL * 2'000'000 + 4950);
  const std::string sql =
      "SELECT count(*), sum(n), sum(s) FROM (SELECT d, count(*) AS n, sum(v) AS s FROM t GROUP BY d)";
  const std::string inner_sql = "SELECT d, count(*) AS n, sum(v) AS s FROM t GROUP BY d";

  struct HookGuard {
    ~HookGuard() { AfterCollecting() = nullptr; }
  };

  for (const bool hold_active : {true, false}) {
    for (uint64_t seed = 0; seed < 4; ++seed) {
      const HookGuard clear_hook;
      auto [runtime, order] = ChosenOrder::Make({4, 1, 4 * kLimit, directory.path});
      Session session(runtime, kLimit);
      session.RegisterTable("t", table);
      order->Seed(seed);
      int64_t collected = 0;
      uint64_t spilled_at_giant = 0;
      bool held = false;
      AfterCollecting() = [&, order = order, hold_active] {
        ++collected;
        if (collected < warm_batches + 1) {
          CHECK(!runtime->stats().total_spilled_bytes);
        } else if (collected == warm_batches + 1 && hold_active) {
          // Hold this context in the middle of the in-flight batch while active_ == 1 and run every other context.
          CHECK(!runtime->stats().total_spilled_bytes);
          const auto stepped = order->RunOthers();
          CHECK(stepped > 0);
          // Another context saw the oversized batch and set phase = Flush, but cannot flush until we finish.
          CHECK(!runtime->stats().total_spilled_bytes);
          CHECK(order->waiting() == 0);
          held = true;
        } else if (collected == warm_batches + 2) {
          // The oversized row ran after the single flush completed.
          spilled_at_giant = runtime->stats().total_spilled_bytes;
          CHECK(spilled_at_giant > 0);
        } else if (collected == warm_batches + 3) {
          // The trailing batch ran without triggering a second input flush.
          CHECK(runtime->stats().total_spilled_bytes == spilled_at_giant);
        }
      };
      // Check exact grouped totals with ChosenOrder (throws if any context stalls).
      auto stream = session.Sql(sql).Stream({.max_contexts = 4});
      std::vector<Batch> out;
      for (;;) {
        order->RunAll();
        CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
        auto batch = stream.Next();
        if (!batch) {
          order->RunAll();
          break;
        }
        out.push_back(std::move(*batch));
      }
      AfterCollecting() = nullptr;
      const Table got = Table::FromBatches(stream.schema(), std::move(out));
      CHECK(Values(got, 0) == std::vector<Cell>{kExpectedGroups});
      CHECK(Values(got, 1) == std::vector<Cell>{expected_rows});
      CHECK(Values(got, 2) == std::vector<Cell>{expected_sum});
      CHECK(!hold_active || held);
      CHECK(spilled_at_giant > 0);
      CHECK(!runtime->stats().spilled_bytes);

      // RunForASlowCaller checks OneMoreWake() whenever all contexts sleep, catching any lost wake.
      order->Seed(seed);
      const uint64_t before = runtime->stats().total_spilled_bytes;
      collected = 0;
      spilled_at_giant = 0;
      held = false;
      AfterCollecting() = [&, order = order, hold_active, before] {
        ++collected;
        if (collected == warm_batches + 1 && hold_active) {
          CHECK(runtime->stats().total_spilled_bytes == before);
          CHECK(order->RunOthers() > 0);
          CHECK(runtime->stats().total_spilled_bytes == before);
          CHECK(order->waiting() == 0);
          held = true;
        } else if (collected == warm_batches + 2) {
          spilled_at_giant = runtime->stats().total_spilled_bytes - before;
          CHECK(spilled_at_giant > 0);
        } else if (collected == warm_batches + 3) {
          CHECK(runtime->stats().total_spilled_bytes - before == spilled_at_giant);
        }
      };
      CHECK(order->RunForASlowCaller(session, session.Sql(inner_sql), kLimit) == static_cast<uint64_t>(kExpectedGroups));
      AfterCollecting() = nullptr;
      CHECK(!hold_active || held);
      CHECK(spilled_at_giant > 0);
      CHECK(!runtime->stats().spilled_bytes);
    }
  }
}

// With a spill directory, a memory refusal while emitting or growing text groups spills the
// remaining groups to disk and finishes instead of failing the query.
void RefusalSpillsGroupsInsteadOfFailing() {
  const Directory directory;
  const auto prep_runtime = MakeTestRuntime({1, 1, uint64_t{256} << 20});
  Session prep(prep_runtime, uint64_t{128} << 20);

  // Case 1: LIMIT 500 OFFSET 9 over 2,003 4 KB texts (6,009 rows in batches of 100), 2 contexts, 5 MiB.
  // Before the spill-on-refusal rule, seed=68 with LetSomeWait(32) failed with ResourceLimit while
  // keeping text groups in memory and emitting retained output batches.
  {
    const auto table = InBatchesOf(100, prep.Sql(
        "SELECT range AS i, range * 7919 % 2003 AS k, (range * 7919 % 2003) || repeat('x', 4000) AS s, "
        "       range % 11 AS v FROM range(6009)").Collect());
    auto [runtime, order] = ChosenOrder::Make({2, 1, uint64_t{1} << 30, directory.path});
    order->RunByItself(*runtime);
    order->LetSomeWait(32);
    Session session(runtime, uint64_t{5} << 20);
    session.RegisterTable("t", table);
    for (const std::string& sql : {
             "SELECT s, count(*) AS c, sum(v) AS total FROM t GROUP BY s LIMIT 500 OFFSET 9",
             "SELECT k, s, count(*) AS c, sum(v) AS total FROM t GROUP BY k, s LIMIT 500 OFFSET 9"}) {
      for (const uint64_t seed : {uint64_t{68}, uint64_t{0}, uint64_t{1}}) {
        order->Seed(seed);
        const auto got = session.Sql(sql).Collect({.max_contexts = 2});
        order->Rest();
        CHECK(got.num_rows() == 500);
        const size_t count_col = got.schema().fields.size() - 2;
        for (const auto& cell : Values(got, count_col)) CHECK(cell == Cell{int64_t{3}});
        CHECK(!runtime->stats().spilled_bytes);
      }
    }
  }

  // Case 2: plain GROUP BY without LIMIT with Collect() holding emitted batches on the same 5 MiB
  // budget. 700 distinct 4 KB strings (~2.8 MiB) stay in memory until emission runs short of room,
  // then spill the remaining groups to disk and finish with exact totals.
  {
    const auto table = InBatchesOf(70, prep.Sql(
        "SELECT range || repeat('x', 4000) AS s, range % 11 AS v FROM range(700)").Collect());
    auto [runtime, order] = ChosenOrder::Make({2, 1, uint64_t{1} << 30, directory.path});
    order->RunByItself(*runtime);
    order->LetSomeWait(32);
    Session session(runtime, uint64_t{5} << 20);
    session.RegisterTable("t", table);
    constexpr int64_t kExpectedSum = 63 * 55 + 21;  // sum(range % 11 for range in 0..699) = 3486
    for (const uint64_t seed : {uint64_t{0}, uint64_t{1}, uint64_t{2}}) {
      order->Seed(seed);
      const auto before = runtime->stats().total_spilled_bytes;
      const auto got = session.Sql("SELECT s, count(*) AS c, sum(v) AS total FROM t GROUP BY s")
                           .Collect({.max_contexts = 2});
      order->Rest();
      CHECK(got.num_rows() == 700);
      CHECK(runtime->stats().total_spilled_bytes > before);
      CHECK(!runtime->stats().spilled_bytes);
      int64_t sum_c = 0, sum_v = 0;
      for (const auto& cell : Values(got, 1)) {
        CHECK(cell.has_value());
        sum_c += *cell;
      }
      for (const auto& cell : Values(got, 2)) {
        CHECK(cell.has_value());
        sum_v += *cell;
      }
      CHECK(sum_c == 700 && sum_v == kExpectedSum);
    }

    // Without a spill directory, the same tight budget still rejects with ResourceLimit.
    auto [no_spill_rt, no_spill_order] = ChosenOrder::Make({2, 1, uint64_t{1} << 30});
    no_spill_order->RunByItself(*no_spill_rt);
    no_spill_order->LetSomeWait(32);
    no_spill_order->Seed(0);
    Session no_spill(no_spill_rt, uint64_t{5} << 20);
    no_spill.RegisterTable("t", table);
    bool refused = false;
    try {
      (void)no_spill.Sql("SELECT s, count(*) AS c, sum(v) AS total FROM t GROUP BY s")
          .Collect({.max_contexts = 2});
    } catch (const EngineError& error) {
      refused = error.code() == ErrorCode::ResourceLimit;
    }
    no_spill_order->Rest();
    CHECK(refused);
  }

  // Case 3: downstream ORDER BY sharing the 5 MiB budget across 700 distinct 4 KB strings (4,000 rows).
  {
    const auto table = InBatchesOf(100, prep.Sql(
        "SELECT (range % 700) || repeat('x', 4000) AS s, range % 11 AS v FROM range(4000)").Collect());
    auto [runtime, order] = ChosenOrder::Make({2, 1, uint64_t{1} << 30, directory.path});
    order->RunByItself(*runtime);
    order->LetSomeWait(1);
    order->Seed(0);
    Session session(runtime, uint64_t{5} << 20);
    session.RegisterTable("t", table);
    const auto got = session.Sql("SELECT s, count(*) AS c, sum(v) AS total FROM t GROUP BY s ORDER BY total DESC")
                         .Collect({.max_contexts = 2});
    order->Rest();
    CHECK(got.num_rows() == 700);
    CHECK(!runtime->stats().spilled_bytes);
    int64_t sum_c = 0, sum_v = 0;
    for (const auto& cell : Values(got, 1)) {
      CHECK(cell.has_value());
      sum_c += *cell;
    }
    for (const auto& cell : Values(got, 2)) {
      CHECK(cell.has_value());
      sum_v += *cell;
    }
    constexpr int64_t kExpectedSum = 363 * 55 + 21;  // 4000 = 363 * 11 + 7
    CHECK(sum_c == 4000 && sum_v == kExpectedSum);
  }
}

struct FewRowsWait {
  FewRowsWait() {
    NumericPartitionHooks().headroom_per_context = 1;
    NumericPartitionHooks().max_rows = 256;
    NumericPartitionHooks().numeric_activations = 0;
  }
  ~FewRowsWait() {
    NumericPartitionHooks().headroom_per_context = 0;
    NumericPartitionHooks().max_rows = 0;
  }
};

// At any limit, a grouping either fits or gets to the disk in time.
void TheDiskIsInReachAtAnyLimit(size_t threads, bool source) {
  Rows rows(threads, source, 100'000);
  size_t in_memory = 0, on_disk = 0;
  for (uint64_t limit = 3 << 20; limit < 36 << 20; limit += limit / 2) ++(rows.Written("u", limit) ? on_disk : in_memory);
  CHECK(in_memory && on_disk);
}

// The tables leave an eighth of the memory free, because writing them needs some. So a query that goes to disk never comes near
// its limit. Without that it would only fail now and then.
void AnEighthStaysFree() {
  Rows rows(2, false);
  rows.session.RegisterQuery("t", rows.session.FromTable(*rows.stored));
  const auto query = rows.session.Sql("SELECT u, count(*) AS n, sum(v) AS s FROM t GROUP BY u ORDER BY n DESC, u LIMIT 3");
  for (const uint64_t limit : {uint64_t{8} << 20, (uint64_t{32} << 20) / 3})
    for (int run = 0; run < 6; ++run) {
      const auto before = rows.runtime->stats().total_spilled_bytes;
      const auto peak = query.Collect({.memory_limit = limit, .max_contexts = 2, .profile = true}).profile()->peak_working_bytes;
      CHECK(rows.runtime->stats().total_spilled_bytes > before);
      if (peak > limit / 16 * 15) throw std::runtime_error("a grouping on disk took " + std::to_string(peak) + " of " + std::to_string(limit) + " bytes");
    }
}

void WaitingRowsReachTheDisk() {
  const FewRowsWait wait;
  Rows rows(2, true, 400'000);
  CHECK(rows.Written("u", 8 << 20));
  rows.Written("u", 12 << 20);
  rows.Written("u", 15 << 20);
  CHECK(!rows.Written("u", 26 << 20) && NumericPartitionHooks().numeric_activations > 0);
}

const std::string kDistinct = "SELECT count(DISTINCT u), count(*), sum(v) FROM t";
const std::string kDistinctBy = "SELECT sum(a), count(*), max(a) FROM (SELECT v % 1000 AS k, count(DISTINCT u) AS a FROM t GROUP BY k)";

void SetsThatFitStayInMemory() {
  Rows rows(4, false, 400'000);
  CHECK(!rows.WrittenBy(kDistinct, 20 << 20) && !rows.WrittenBy(kDistinctBy, 32 << 20));
  // The second set is so small that each context keeps its own.
  CHECK(!rows.WrittenBy("SELECT count(DISTINCT u), count(DISTINCT v % 100), count(*) FROM t", 20 << 20));
  // All contexts have the same 40,000 groups. If each of them counted, the sums would not fit.
  CHECK(!rows.WrittenBy("SELECT sum(a), count(*), max(n) FROM (SELECT v % 40000 AS k, count(DISTINCT u) AS a, count(*) AS n FROM t GROUP BY k)", 72 << 20));
}

// The next rows have so many bytes of texts in all columns together. So two columns do not take twice as much. And in the end one context
// gets the texts of all others.
void TextsOfTwoColumnsCountOnce() {
  const Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}), uint64_t{1} << 28);
  const auto table = session.Sql("SELECT repeat('x', 90) || (1000000000 + i) AS u, repeat('y', 90) || (1000000000 + i) AS w FROM range(40000) t(i)").Collect();
  const Schema schema{{{"u", Type::Utf8, false, {}}, {"w", Type::Utf8, false, {}}}, {}};
  std::shared_ptr<const BoundPlan> plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {}, {Col("u").CountDistinct(), Col("w").CountDistinct()}));
  while (plan && !DistinctState::HasDistinct(*plan)) plan = plan->upstream;
  CHECK(plan);
  const auto storage = DistinctStoragePlan(plan);
  const auto operands = DistinctOperands(*plan, *storage);
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 30);
  std::pmr::unsynchronized_pool_resource pool;
  DistinctState state(&pool, budget, *plan, operands, 3);
  KernelScratch scratch(&pool);
  const auto& first = table.batches().front();
  CHECK(first.num_rows() >= 8000);
  state.IngestBatch(0, scratch, Columns(first), 0, 3000, {});
  state.IngestBatch(1, scratch, Columns(first), 3000, 3000, {});
  // Only the texts of the second context move: 2,000 more rows of the first one add nothing but their places, and 1,000 long ones of the second one
  // add all of their bytes.
  const auto last_merge = [&] { return state.WorkToFinish().tasks.front().bytes; };
  const auto before = last_merge();
  state.IngestBatch(0, scratch, Columns(first), 6000, 2000, {});
  CHECK(before >= 3000 * 100 && last_merge() < before + 2000 * 50);
  const auto long_texts = session.Sql("SELECT repeat('x', 2000) || i AS u, repeat('y', 2000) || i AS w FROM range(1000) t(i)").Collect();
  const auto with_own = last_merge();
  state.IngestBatch(1, scratch, Columns(long_texts.batches().front()), 0, 1000, {});
  CHECK(last_merge() >= with_own + 1000 * 2000 && last_merge() < with_own + 1000 * 2400);
  // Two texts of 22,000 bytes leave a third of their block empty.
  const auto larger_texts = session.Sql("SELECT repeat('x', 22000) || i AS u, repeat('y', 22000) || i AS w FROM range(50) t(i)").Collect();
  const auto with_long = last_merge();
  state.IngestBatch(1, scratch, Columns(larger_texts.batches().front()), 0, 50, {});
  CHECK(last_merge() >= with_long + 50 * 30'000);
  // Until there are partitions, short texts take hardly more than their bytes.
  CHECK(!state.NumPartitions(0) && state.OwnGrowthBytes(0, 1000, 8 << 20) < state.OwnGrowthBytes(0, 1000) + (9 << 20));
  for (const auto& batch : table.batches()) state.IngestBatch(0, scratch, Columns(batch), 0, batch.num_rows(), {});
  CHECK(state.NumPartitions(0) && state.NumPartitions(1));
  const auto without = state.OwnGrowthBytes(0, 1000), with = state.OwnGrowthBytes(0, 1000, 8 << 20);
  CHECK(with >= without + (7 << 20) && with < without + (12 << 20));
  // The third context has none yet. Of 100,000 bytes it begins two blocks of 64 KiB for one column, and then one for the other.
  const auto few = state.OwnGrowthBytes(2, 1000, 100'000) - state.OwnGrowthBytes(2, 1000);
  CHECK(few >= 128 << 10 && few < 1 << 20);
}

// The texts of a column, too. Here are 45,000 of 300 bytes in 100,000 rows, for two threads with 48 MiB. They need more than the quarter of it that
// sets may have which do not say what they take. But all rows would fit as they come, 34 MiB. So it does not matter when a thread looks for repeats,
// or whether the system stops it in the middle of that.
void TextsThatFitStayInMemory() {
  Rows rows(2, false, 100'000);
  const std::string count = "SELECT count(DISTINCT u), count(*), sum(v) FROM t";
  const auto hold = [&](const std::string& text, const std::string& where = "true") {
    rows.answers.clear();
    rows.stored = rows.session.Sql("SELECT v, " + text + " AS u FROM stored WHERE " + where + " ORDER BY v").Collect();
  };
  hold("repeat('x', 291) || (100000000 + v * 7919 % 45007)");
  CHECK(!rows.WrittenBy(count, 48 << 20));
  CHECK(rows.WrittenBy(count, 31 << 20));  // With less than 16 MiB for each thread a few long texts are too much.
  CHECK(!rows.WrittenBy("SELECT count(DISTINCT u), count(DISTINCT v % 100), count(*) FROM t", 48 << 20));
  CHECK(rows.WrittenBy("SELECT count(DISTINCT u || 'x'), count(*), sum(v) FROM t", 48 << 20));  // Nobody knows how long a computed text is.
  // The same with two columns, each of which has 20,000 texts of 250 bytes in 45,000 rows.
  rows.answers.clear();
  rows.stored = rows.session.Sql("SELECT v, repeat('x', 241) || (100000000 + v * 7919 % 20011) AS u, repeat('y', 241) || (100000000 + v * 104729 % 20011) AS w FROM stored WHERE v < 45000 ORDER BY v").Collect();
  CHECK(!rows.WrittenBy("SELECT count(DISTINCT u), count(DISTINCT w), count(*) FROM t", 56 << 20));
  // What does not fit goes to disk. If one comes at the end that is very long, the others have to go there before it. It exists twice while it is
  // written itself.
  hold("repeat('x', 291) || (100000000 + v)");
  CHECK(rows.WrittenBy(count, 32 << 20));
  hold("CASE WHEN v < 60000 THEN repeat('x', 291) || (100000000 + v) ELSE repeat('y', 12000000) END", "v <= 60000");
  CHECK(rows.WrittenBy(count, 32 << 20));
}

// A text that is longer than a slice of rows may be waits until the sets are on disk, if they have more than a quarter of the memory. But what stays
// after that can be more as well: here are 40 counts of short texts, and for each of them both threads keep a table of 384 KiB. Then nothing waits.
// If it did, the query would write nothing again and again.
void ALongTextWaitsOnlyForSetsWithRows() {
#ifndef _WIN32
  // Each count has files of its own, 16 or more. A process on macOS may open only 256 at first.
  rlimit files{};
  CHECK(!getrlimit(RLIMIT_NOFILE, &files));
  if (files.rlim_cur < 2048) {
    files.rlim_cur = std::min<rlim_t>(2048, files.rlim_max);
    CHECK(!setrlimit(RLIMIT_NOFILE, &files));
  }
#endif
  Rows rows(2, false, 60'000);
  std::string columns, counts;
  for (int c = 0; c < 40; ++c) {
    columns += ", 'w' || (v * v + " + std::to_string(c) + ") % 65521 * 31 % 2503 AS c" + std::to_string(c);
    counts += "count(DISTINCT c" + std::to_string(c) + ") + ";
  }
  rows.stored = rows.session.Sql("SELECT v" + columns + ", CASE WHEN v > 59990 THEN repeat('y', 4000000) ELSE 'short' END AS z FROM stored ORDER BY v").Collect();
  auto& writes = NumericPartitionHooks().set_writes;
  writes = 0;
  std::atomic<bool> done{false};
  std::thread ends_it([&] {
    while (!done && writes < 1000) std::this_thread::yield();
    if (!done) rows.session.Cancel();
  });
  std::string error;
  try {
    (void)rows.WrittenBy("SELECT " + counts + "count(DISTINCT z), count(*), max(v) FROM t", 100 << 20);
  } catch (const std::exception& e) { error = e.what(); }
  done = true;
  ends_it.join();
  CHECK(writes > 1 && writes < 60);  // There are not many more slices.
  if (!error.empty()) throw std::runtime_error(error);
}

void SetsReachTheDisk(size_t threads, bool source) {
  Rows rows(threads, source, 100'000);
  size_t in_memory = 0, on_disk = 0;
  // With the two in the middle, all rows have come before it shows that their sum does not fit: with two threads and four.
  for (const uint64_t limit : {2 << 20, 13 << 19, 31 << 18, 12 << 20}) {
    for (const auto& sql : {kDistinct, kDistinctBy}) ++(rows.WrittenBy(sql, limit) ? on_disk : in_memory);
    // Two sets, many groups, and values that begin to differ late.
    rows.WrittenBy("SELECT count(DISTINCT u), count(DISTINCT v // 3), sum(DISTINCT v % 5000) FROM t", limit);
    rows.WrittenBy("SELECT sum(a), count(*), sum(s) FROM (SELECT v // 4 AS k, count(DISTINCT u) AS a, sum(v) AS s FROM t GROUP BY k)", limit);
    rows.WrittenBy("SELECT count(DISTINCT CASE WHEN v < 50000 THEN v // 1000 ELSE u END), count(*), max(v) FROM t", limit);
  }
  CHECK(in_memory && on_disk);
}

// A sort sees that the memory in use is that of the waiting rows, and does not begin to write its own few rows to disk.
// There are so many files that each set fits into memory when it comes back. A file that does not fit is divided and written
// once more. A number takes 13 bytes on disk, and a pair 18 and up to 9 for the groups beside it.
void SetsAreWrittenOnce() {
  constexpr size_t count = 400'000;
  Rows rows(4, false, count);
  // With another aggregate beside it, there is one set of pairs and not a grouping by both first.
  const std::string by = "SELECT sum(a), count(*), max(n) FROM (SELECT v % 1000 AS k, count(DISTINCT u) AS a, count(*) AS n FROM t GROUP BY k)";
  for (const uint64_t limit : {2 << 20, 3 << 20, 4 << 20})
    for (const auto& sql : {kDistinct, by}) {
      const auto written = rows.WrittenBy(sql, limit);
      if (!written || written > (sql == kDistinct ? 18 : 33) * count) throw std::runtime_error(sql + " wrote " + std::to_string(written) + " bytes with " + std::to_string(limit));
    }
}

// At the end each context can get most groups of the others into its own table. That can take far more than the sets, which are
// small here.
void SetsAreAddedUpAtAnyLimit() {
  Rows rows(16, false);
  for (uint64_t limit = 12 << 20; limit < 80 << 20; limit += limit / 4)
    rows.WrittenBy("SELECT sum(a), count(*), sum(b) FROM (SELECT v // 20 AS k, sum(DISTINCT u) AS a, sum(DISTINCT v) AS b FROM t GROUP BY k)", limit);
}

// Once values repeat, most of them are known, and new ones do not go on to come as often as at first. More files than they need make each piece
// that is written small. So 16 files are enough unless something has many different values, or long ones.
void SetsThatRepeatNeedFewFiles() {
  Rows many(4, false, 400'000), fewer(4, false, 100'000);
  const auto files_of = [](Rows& rows, const std::string& sql, uint64_t limit) {
    auto &first = NumericPartitionHooks().first_set_files, &last = NumericPartitionHooks().last_set_files;
    first = last = 0;
    CHECK(rows.WrittenBy(sql, limit));
    return std::pair(first.load(), last.load());
  };
  const auto two_sets = [&](Rows& rows, const std::string& first, const std::string& second) {
    return files_of(rows, "SELECT count(DISTINCT " + first + "), count(DISTINCT " + second + "), max(v) FROM t", 2 << 20);
  };
  // A value under a missing key is another pair than the same one under zero. So nothing repeats here.
  CHECK(files_of(many, "SELECT sum(a), count(*), max(n) FROM (SELECT CASE WHEN v % 2 = 1 THEN 0 END AS k, count(DISTINCT v // 2) AS a, count(*) AS n FROM t GROUP BY k)", 3 << 20).first > 16);
  // Each of two sets has the files that it needs. A missing value is no repeat.
  const auto large_first = two_sets(many, "u", "v % 3"), large_last = two_sets(many, "v % 3", "CASE WHEN v % 4 > 0 THEN u END");
  CHECK(large_first.first > 16 && large_first.second == 16 && large_last.first == 16 && large_last.second > 16);
  // Here are 5,000 texts of 200 bytes, in no order and 20 times each.
  CHECK(files_of(fewer, "SELECT count(DISTINCT repeat('x', 200) || u * u % 1000003 % 5000), count(*), max(v) FROM t", 2 << 20).first == 16);
  // Long texts need more files, but they do not make the numbers in the other set any larger.
  const auto texts_first = two_sets(fewer, "CASE WHEN v % 16 = 0 THEN repeat('x', 3000) || v END", "u");
  if (texts_first.first <= 16 || texts_first.second != 16) throw std::runtime_error(std::to_string(texts_first.first) + " files for the long texts, and " + std::to_string(texts_first.second) + " for the numbers");
}

// Values that come in turn do not repeat before the first write, so they get many files, and what is written at once has a small piece for each. Each
// task that reads them back takes many of these, because its way to an I/O thread and back takes longer than the piece.
void ATaskReadsManyPiecesOfASet() {
  Rows rows(4, false, 200'000);
  auto& hooks = NumericPartitionHooks();
  for (const std::string value : {"repeat('x', 100) || v % 20000", "v * 7919 % 150001"}) {
    hooks.first_set_files = hooks.set_reads = 0;
    constexpr uint64_t limit = 2 << 20;
    const auto written = rows.WrittenBy("SELECT count(DISTINCT " + value + "), count(*), max(v) FROM t", limit);
    const size_t files = hooks.first_set_files, reads = hooks.set_reads, full = written / (limit / 64);
    CHECK(files >= 16 && reads >= full && reads <= full + 3 * files);  // At the end of a file there is less to read.
  }
}

// The same where nobody reads the number of rows. Then the set is all that knows the groups until the input ends.
void GroupsThatOnlyTheSetKnowsAreAddedUpAtAnyLimit() {
  Rows rows(16, false);
  size_t in_memory = 0, on_disk = 0;
  for (uint64_t limit = 12 << 20; limit < 80 << 20; limit += limit / 4)
    ++(rows.WrittenBy("SELECT sum(a), count(*), sum(b) + count(c) FROM (SELECT v // 5 AS k, count(DISTINCT u) AS a, sum(DISTINCT u) AS b, avg(DISTINCT u) AS c, count(*) AS n FROM t GROUP BY k)", limit) ? on_disk : in_memory);
  CHECK(in_memory && on_disk);
}

// Each context that adds up sets can get most groups. So with little memory, only some of them do it at the same time: here
// `most_contexts` is about one and a half times what there is room for.
void FewContextsAddUpWithLittleMemory(size_t threads, uint64_t limit, int most_contexts) {
  Rows rows(threads, false, threads * 12'500);
  rows.session.RegisterQuery("t", rows.session.FromTable(*rows.stored));
  const auto query = rows.session.Sql("SELECT sum(a), count(*), sum(b) FROM (SELECT v // 20 AS k, sum(DISTINCT u) AS a, sum(DISTINCT v) AS b FROM t GROUP BY k)");
  for (int run = 0; run < 8; ++run) {
    const auto profile = query.Collect({.memory_limit = limit, .max_contexts = threads, .profile = true}).profile();
    std::vector<std::pair<uint64_t, int>> changes;
    for (const auto& span : profile->spans)
      if (span.name == "Distinct.Drain") changes.emplace_back(span.start_ns, 1), changes.emplace_back(span.end_ns, -1);
    std::ranges::sort(changes);
    int now = 0, most = 0;
    for (const auto& change : changes) most = std::max(most, now += change.second);
    CHECK(!rows.runtime->stats().total_spilled_bytes && most <= most_contexts);
  }
}

void ASortLeavesWaitingRowsAlone() {
  const FewRowsWait wait;
  Rows rows(2, false, 400'000);
  (void)rows.session.Execute("CREATE VIEW t AS SELECT * FROM stored");
  // All counts are equal, so every group reaches the sort. It keeps one row, and with it the batch that has this row. Ten rows
  // can keep ten batches, and those are so much that it may write.
  const auto result = rows.session.Sql("SELECT u, count(*) AS n, sum(v) AS s FROM t GROUP BY u ORDER BY n DESC, u LIMIT 1")
                          .Collect({.memory_limit = 26 << 20, .max_contexts = 2, .profile = true});
  CHECK(result.num_rows() == 1);
  CHECK(NumericPartitionHooks().numeric_activations > 0);
  CHECK(!rows.runtime->stats().total_spilled_bytes);
  const auto profile = result.profile();
  for (const auto& span : profile->spans) CHECK(span.name != "Sort.SpillRun");
}

// If a part of the waiting rows does not fit alone, it goes to disk after all. Then the grouping no longer holds its memory.
void PartsThatGoToDiskAreNotHeld() {
  const FewRowsWait wait;
  PartitionedGroupingActivationGroups() = 1;
  NumericPartitionHooks().replay_budget_cap = 20'000;  // Enough for the usual parts of two threads.
  NumericPartitionHooks().buffered_disk_fallbacks = 0;
  const Directory directory;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), {Col("k")}, {CountRows(), Col("v").Sum().Alias("s")}));
  // One key has 400 rows. Which part that is depends on the key, and the last one is not looked at again.
  for (int64_t often = 0; often < 40; ++often) {
    std::vector<Batch> batches;
    for (int64_t first = 0; first < 1200; first += 100) {
      std::vector<Cell> k, v;
      for (int64_t i = first; i < first + 100; ++i) {
        k.push_back(i < 800 ? i : often);
        v.push_back(i);
      }
      batches.push_back(FixtureBatch(schema, {k, v}));
    }
    const auto runtime = MakeTestRuntime({2, 1, 64 << 20, directory.path});
    Session session(runtime, 32 << 20);
    const auto binding = RuntimeAccess::Bind(session);
    const auto output = std::make_shared<OutputState>();
    const auto source = std::make_shared<BatchesSource>(Table::FromBatches(schema, std::move(batches)));
    auto pipeline = MakePipeline(std::make_shared<Input>(source), plan, output, true, 2, 32 << 20);
    RuntimeAccess::Start(binding, [&, invoke = std::move(pipeline.invoke)](QueryState& state, size_t index) {
      const auto result = invoke(state, index);
      const std::lock_guard lock(output->mutex);
      return output->table ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, 2)->Wait();
    CHECK(output->table && output->table->num_rows() == 800);
    CHECK(output->holds && !output->held_batches);
  }
  CHECK(NumericPartitionHooks().buffered_disk_fallbacks >= 40);
  NumericPartitionHooks().replay_budget_cap = 0;
  PartitionedGroupingActivationGroups() = 0;
}

// Threads that find a partition busy group its rows in a table of their own, which cannot put any back.
void ThreadsWithTablesOfTheirOwn() {
  PartitionHooks().queue_bytes = 1;  // So a queue is always too long.
  PartitionedGroupingActivationGroups() = 1024;
  Rows rows(8, true);
  for (uint64_t limit = 12 << 20; limit < 40 << 20; limit += limit / 5) rows.Written("u", limit);
  PartitionedGroupingActivationGroups() = 0;
  PartitionHooks().queue_bytes = 0;
}

// The same where the first rows promise too much.
void LaterRowsTakeMore(size_t threads, bool source) {
  Rows rows(threads, source, 100'000);
  for (uint64_t limit = 7 << 20; limit < 24 << 20; limit += limit / 2) {
    // The first half has 50 groups, and then each row starts one.
    rows.Written("CASE WHEN v < 50000 THEN v // 1000 ELSE u END", limit);
    // Of the first half, one row in 50 passes, and then all.
    rows.Written("u", limit, "v % 50 = 0 OR v >= 50000");
    // Texts that get longer.
    rows.Written("repeat('x', v // 1000) || v", limit);
  }
}
}  // namespace

int main() {
  quixote::detail::PrepareMergeHooks().all_begin = true;  // These tests say which context gets which rows, or count on tables in all of them.
  try {
    RUN(TablesThatAskTogetherDoNotGetTheSameBytes());
    RUN(ChangedRoomIsNeverFree());
    RUN(TablesAskForEnough());
    RUN(SetsAskForEnough());
    RUN(GroupsOfSeveralThreadsAreCounted());
    RUN(SummariesTakeWhatIsExpected());
    RUN(ContextsSayWhatTheyTakeNext());
    RUN(ColumnsOfTextsSayWhatTheyTakeNext());
    RUN(LookupsAskForEverySize());
    RUN(WaitingRowsAskForEnough());
    RUN(GroupsThatFitStayInMemory());
    RUN(TextGroupsFitBelowPerContextThreshold());
    RUN(OversizedFlushWaitsForActiveBatch());
    RUN(RefusalSpillsGroupsInsteadOfFailing());
    RUN(AnEighthStaysFree());
    RUN(WaitingRowsReachTheDisk());
    RUN(ASortLeavesWaitingRowsAlone());
    RUN(PartsThatGoToDiskAreNotHeld());
    RUN(TheDiskIsInReachAtAnyLimit(2, false));
    RUN(TheDiskIsInReachAtAnyLimit(4, true));
    RUN(SetsThatFitStayInMemory());
    RUN(TextsOfTwoColumnsCountOnce());
    RUN(TextsThatFitStayInMemory());
    RUN(ALongTextWaitsOnlyForSetsWithRows());
    RUN(SetsReachTheDisk(2, false));
    RUN(SetsReachTheDisk(4, true));
    RUN(SetsAreWrittenOnce());
    RUN(SetsThatRepeatNeedFewFiles());
    RUN(ATaskReadsManyPiecesOfASet());
    RUN(SetsAreAddedUpAtAnyLimit());
    RUN(GroupsThatOnlyTheSetKnowsAreAddedUpAtAnyLimit());
    RUN(FewContextsAddUpWithLittleMemory(8, 16 << 20, 7));
    RUN(FewContextsAddUpWithLittleMemory(32, 60 << 20, 12));
    RUN(ThreadsWithTablesOfTheirOwn());
    RUN(LaterRowsTakeMore(2, true));
    RUN(LaterRowsTakeMore(4, false));
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
