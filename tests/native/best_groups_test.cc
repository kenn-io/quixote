// SPDX-License-Identifier: MIT
// Groupings that keep the groups with the most rows: only the rows of hashes that have enough rows become groups.
#include "array_fixture.h"
#include "check.h"
#include "grouping.h"
#include "kernels.h"
#include "number_counts.h"
#include "plans.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "utf8.h"
#include <algorithm>
#include <array>
#include <iostream>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <tuple>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
namespace {
constexpr size_t kPartitions = 4, kChunkRows = 64, kBatchRows = 2048, kBatches = 6;

void AHashCountsItsRows() {
  std::pmr::monotonic_buffer_resource memory;
  HashCounts counts(&memory, 1);
  for (uint32_t hash = 0; hash < 5000; ++hash) counts.Expect(1), counts.Add(hash * 0x9E3779B9, 1 + hash % 3);
  counts.Add(0, 7);
  counts.Add(1, UINT64_MAX / 2);  // More than a slot can hold.
  HashCounts::ByCount by_count{};
  size_t at = 0;
  while (counts.CountHashes(at, 1000, by_count)) {}
  CHECK(by_count[1] == 1666 && by_count[2] == 1667 && by_count[3] == 1666 && by_count[8] == 1 && by_count.back() == 1);
  at = 0;
  while (counts.Mark(at, 1000, [](uint32_t, uint32_t count) { return count > 3; })) {}
  CHECK(counts.Marked(0) && counts.Marked(1) && !counts.Marked(0x9E3779B9) && !counts.Marked(12345));
}

struct Row {
  std::optional<int64_t> n;
  std::optional<std::string> a, b;
  int64_t v;
};
enum class Keys { Numbers, TextAndNumber, Text, TwoTexts, WideNumber };
struct Outcome {
  uint64_t chosen, second_rounds;
};

// Refuses one request for memory, counted from the time when `left` is set.
struct RefusesOne : std::pmr::memory_resource {
  explicit RefusesOne(std::pmr::memory_resource* upstream) : upstream(upstream) {}
  std::pmr::memory_resource* upstream;
  size_t left = 0;  // How many requests until then, and that one. Zero refuses none.
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (left && !--left) throw EngineError(ErrorCode::ResourceLimit, "refused");
    return upstream->allocate(bytes, alignment);
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override { upstream->deallocate(p, bytes, alignment); }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

// Groups the rows, keeps the best as a query does, and checks them. The first batches are grouped by a context and handed over.
// `refuse`: which request for memory is refused after the input. It is zero in the end if there were so many.
// `totals`: as in the second step of a count of distinct values, which adds up totals of the first one. These have 128 bits, but the
// result has 64.
Outcome Best(Keys keys, const std::vector<Row>& rows, GroupTopK limit, size_t memory = 64 << 20, std::optional<size_t> free = {},
             size_t* refuse = nullptr, bool totals = false) {
  const Schema schema{{{"n", Type::Int64, true, {}}, {"v", totals ? Type::Decimal128(38, 0) : Type::Int64, false, {}}, {"a", Type::Utf8, true, {}}, {"b", Type::Utf8, true, {}}}, {}};
  const std::map<Keys, std::vector<const char*>> names{{Keys::Numbers, {"n", "v"}}, {Keys::TextAndNumber, {"a", "n"}}, {Keys::Text, {"a"}}, {Keys::TwoTexts, {"b", "n", "a"}}, {Keys::WideNumber, {"n", "a"}}};
  std::vector<Expr> exprs;
  const bool wide = keys == Keys::WideNumber;
  for (const auto* name : names.at(keys)) exprs.push_back(Col(name));
  if (wide) exprs[0] = exprs[0].Cast(Type::Decimal128(38, 0));  // Its groups keep it like a text.
  std::vector<Expr> values{Col("v").Sum(), CountRows()};
  if (keys != Keys::Numbers) values.push_back(Col("a").Max());
  if (wide) for (int i = 0; i < 4; ++i) values.push_back(Col("n").Max().Alias("m" + std::to_string(i)));
  auto plan = BindGroupBy(BindInput(schema), exprs, values);
  if (totals) {
    auto sum = *plan.values[0];
    sum.type = Type::Int64;
    sum.exact_sum = true;
    plan.values[0] = std::make_shared<const BoundExpr>(std::move(sum));
    plan.schema.fields[exprs.size()].type = Type::Int64;
  }
  limit.column = static_cast<uint32_t>(exprs.size() + 1);
  using Key = std::tuple<std::optional<int64_t>, int64_t, std::optional<std::string>, std::optional<std::string>>;
  const auto key_of = [&](const Row& row) {
    const bool n = keys != Keys::Text, v = keys == Keys::Numbers, a = keys != Keys::Numbers, b = keys == Keys::TwoTexts;
    return Key{n ? row.n : std::nullopt, v ? row.v : 0, a ? row.a : std::nullopt, b ? row.b : std::nullopt};
  };
  struct Group { uint64_t rows = 0; int64_t sum = 0; std::optional<std::string> last; };
  std::map<Key, Group> expected;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), memory);
  const auto source = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 256 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  RefusesOne refusing(&resource);
  RadixGroupState radix(&refusing, &refusing, budget, plan, 2, kPartitions, kChunkRows, 64 << 10);
  radix.Defer(rows.size(), UINT64_MAX);
  auto& hooks = PartitionHooks();
  hooks.chosen_rows = hooks.second_rounds = 0;
  const size_t batch_rows = std::min(kBatchRows, rows.size() / 3);
  CHECK(rows.size() % batch_rows == 0);
  for (size_t first = 0; first < rows.size(); first += batch_rows) {
    std::vector<Cell> n, v;
    for (size_t r = first; r < first + batch_rows; ++r) {
      const auto& row = rows[r];
      n.push_back(row.n), v.push_back(row.v);
      auto& group = expected[key_of(row)];
      ++group.rows;
      if (__builtin_add_overflow(group.sum, row.v, &group.sum)) group.sum = 0;  // Then the query has to fail.
      if (row.a && keys != Keys::Numbers) group.last = std::max(group.last, row.a);
    }
    const auto text = [&](std::optional<std::string> Row::*field) {
      return MakeStrings(source, batch_rows, 4, [&](size_t r) -> StringValue { const auto& t = rows[first + r].*field; if (!t) return {}; return *t; });
    };
    const auto fixed = FixtureBatch(Schema{{schema.fields[0], schema.fields[1]}, {}}, {n, v});
    const std::array columns{Columns(fixed)[0], Columns(fixed)[1], text(&Row::a), text(&Row::b)};
    if (first < 2 * batch_rows) {
      GroupContext own;
      own.Init(&resource, plan);
      AccumulateGroups(scratch, plan, columns, 0, batch_rows, {}, *own.state);
      CHECK(radix.FlushLocalGroupState(first / batch_rows, own));
    } else {
      // With texts the sample may not group anything, so that it does not end the waiting.
      const size_t drain_rows = keys == Keys::Numbers ? 4 * batch_rows : 0;
      CHECK(radix.ScatterBatch(first / batch_rows % 2, scratch, columns, 0, batch_rows, {}, drain_rows).empty());
    }
  }
  CHECK(radix.Deferring());
  for (size_t worker = 0; worker < 2; ++worker) radix.FinishWorkerFlush(worker);
  std::pmr::vector<std::byte> held(&resource);
  if (free) held.reserve(budget->state()->Room() - *free);
  if (refuse) refusing.left = *refuse;
  std::map<Key, Group> kept;
  for (size_t p = 0; p < kPartitions; ++p) {
    while (!radix.DrainPartitionFinal(p, 100, &limit)) {}
    auto& state = *radix.targets()[p].state;
    while (!state.KeepTopK(limit)) {}
    const auto& columns = names.at(keys);
    for (size_t id = 0; id < state.size(); ++id) {
      Row row{};
      for (size_t c = 0; c < columns.size(); ++c) {
        const auto lane = state.Key(id)[c];
        const std::string name = columns[c];
        if (!state.Valid(id)[c]) continue;
        if (name == "n" && wide) {
          const auto bytes = state.KeyText(c, lane);
          Int128 number;
          CHECK(bytes.size() == sizeof(number));
          std::memcpy(&number, bytes.data(), sizeof(number));
          row.n = static_cast<int64_t>(number);
        } else if (name == "n") row.n = lane;
        else if (name == "v") row.v = lane;
        else (name == "a" ? row.a : row.b) = std::string(state.KeyText(c, lane));
      }
      const auto* states = state.accumulators().data() + id * values.size();
      Group group{states[1].count, int64_t(states[0].sum), std::nullopt};
      if (values.size() > 2 && states[2].count) group.last = state.aggregate_storage.strings[states[2].sum];
      CHECK(kept.emplace(key_of(row), group).second);
    }
  }
  if (refuse) *refuse = refusing.left;
  // Each group that is left has all its rows, and the best are among them.
  std::vector<uint64_t> best, found;
  for (const auto& [key, group] : expected) best.push_back(group.rows);
  for (const auto& [key, group] : kept) {
    const auto& want = expected.at(key);
    CHECK(group.rows == want.rows && group.sum == want.sum && group.last == want.last);
    found.push_back(group.rows);
  }
  for (auto* counts : {&best, &found}) std::ranges::sort(*counts, std::greater{});
  size_t wanted = std::min<size_t>(limit.rows, best.size());
  if (limit.keep_ties) while (wanted < best.size() && best[wanted] == best[wanted - 1]) ++wanted;
  CHECK(found.size() >= wanted && std::ranges::equal(std::span(found).first(wanted), std::span(best).first(wanted)));
  return {hooks.chosen_rows, hooks.second_rounds};
}

std::vector<Row> Rows(uint64_t seed, int64_t groups, int frequent, size_t batches = kBatches) {
  std::mt19937_64 random(seed);
  std::vector<Row> rows;
  for (size_t r = 0; r < kBatchRows * batches; ++r) {
    // One row of `frequent` has one of 80 keys, and the others one of `groups`.
    const auto kind = random();  // First, whatever the compiler does, so that all have the same rows.
    const auto key = int64_t(random() % (kind % frequent ? groups : 80));
    Row row{key * 1'000'003, "text " + std::to_string(key), std::string(key % 50, 'x'), key % 5};
    if (key % 11 == 3) row.n.reset();
    if (key % 13 == 5) row.a.reset();
    if (key % 7 == 1) row.a = "";
    rows.push_back(std::move(row));
  }
  return rows;
}

void TheBestGroupsAreFound() {
  const std::array kinds{Rows(1, 300, 1000), Rows(2, 20'000, 3), Rows(3, 1'000'000'000, 10)};
  constexpr std::array<uint16_t, 3> kWanted{10, 1, 128};
  size_t turn = 0;
  for (const auto keys : {Keys::Numbers, Keys::TextAndNumber, Keys::Text, Keys::TwoTexts, Keys::WideNumber})
    for (const bool keep_ties : {false, true})
      // With fewer bits many keys share a hash.
      for (const uint32_t mask : {UINT32_MAX, 0xFFF00000u, 0xF8000000u, 0u}) {
        PartitionHooks().choice_mask = mask;
        const auto limit = [&](uint16_t rows) { return GroupTopK{.column = 0, .rows = rows, .descending = true, .nulls_first = false, .keep_ties = keep_ties}; };
        Best(keys, kinds[turn % 3], limit(kWanted[turn / 3 % 3]));
        ++turn;
        // 80 frequent keys have a tenth of these rows, so each partition has more than ten of them. Of the other ones nearly each has
        // a key of its own.
        const auto& rows = kinds[2];
        if (mask == UINT32_MAX) {
          const auto outcome = Best(keys, rows, limit(10));
          CHECK(outcome.chosen > 0 && outcome.chosen < rows.size() / 2 && !outcome.second_rounds);
        } else if (mask == 0xFFF00000u) {
          // More groups are wanted than there are frequent keys in a partition, and of the other keys several share a hash. So these
          // look as if they had more rows than they have. With ties each of them could belong to the best.
          const auto outcome = Best(keys, rows, limit(30));
          CHECK(outcome.second_rounds > 0 || !keep_ties);
        }
      }
  PartitionHooks().choice_mask = UINT32_MAX;
}

// If all keys have as many rows, and each could belong to the best because there is a second sort key, the counts are of no use. Then
// all rows become groups at once, and not in two rounds.
void EqualCountsAreGroupedAtOnce() {
  for (const int64_t each : {1, 2}) {
    std::vector<Row> rows;
    for (int64_t r = 0; r < int64_t(kBatchRows * kBatches); ++r) rows.push_back({r / each * 1'000'003, "text " + std::to_string(r / each), "", 1});
    for (const bool keep_ties : {false, true}) {
      const auto outcome = Best(Keys::TextAndNumber, rows, {.column = 0, .rows = 10, .descending = true, .nulls_first = false, .keep_ties = keep_ties});
      CHECK(!outcome.second_rounds && (keep_ties ? !outcome.chosen : outcome.chosen > 0 && outcome.chosen < rows.size() / 4));
    }
  }
}

// Each row could have a hash of its own, so the counts ask for that much room. Without it all rows of a partition become groups,
// here few. The next partition can have the memory of the last one.
void WithoutMemoryForTheCounts() {
  const auto rows = Rows(1, 300, 1000, 4 * kBatches);
  const GroupTopK limit{.column = 0, .rows = 10, .descending = true, .nulls_first = false};
  const auto with_room = Best(Keys::Numbers, rows, limit, 64 << 20, 8 << 20).chosen;
  uint64_t least = with_room;
  for (const size_t free : {64 << 10, 128 << 10, 256 << 10}) least = std::min(least, Best(Keys::Numbers, rows, limit, 64 << 20, free).chosen);
  CHECK(least < with_room);
}

// A query fails if the sum of any group does not fit, also of one that is not among the best. So such a group may not be left out.
void SumsThatDoNotFitAreFound() {
  const GroupTopK limit{.column = 0, .rows = 10, .descending = true, .nulls_first = false};
  for (const auto& [keys, totals] : {std::pair{Keys::TextAndNumber, false}, std::pair{Keys::Text, false}, std::pair{Keys::Text, true}}) {
    auto rows = Rows(4, 1'000'000'000, 3);
    for (auto& row : rows) row.v = row.v % 2 ? int64_t{1} << 50 : -(int64_t{1} << 50);
    const auto fits = Best(keys, rows, limit, 64 << 20, {}, nullptr, totals);
    CHECK(fits.chosen > 0 && fits.chosen < rows.size() / 2);
    // Two rows of a key that no other row has. First both wait, and then a context has grouped the first one before.
    for (const size_t first : {3 * kBatchRows, size_t{5}})
      for (const auto& [v, last] : {std::pair{INT64_MAX - 5, int64_t{6}}, std::pair{INT64_MIN + 5, int64_t{-6}}}) {
        auto with = rows;
        with[first] = {77, "text of two rows", "", v};
        with[rows.size() - 9] = {77, "text of two rows", "", last};
        bool failed = false;
        try {
          Best(keys, with, limit, 64 << 20, {}, nullptr, totals);
        } catch (const EngineError& error) {
          CHECK(error.code() == ErrorCode::Invalid);
          failed = true;
        }
        CHECK(failed);
      }
  }
}

// The same with whole queries, and with sums of decimals, which have 38 digits. The key with the large values has the fewest rows.
void AQueryFailsWithTheChoiceToo() {
  auto& hooks = PartitionHooks();
  PartitionedGroupingActivationGroups() = 300;
  for (const bool decimal : {false, true})
    for (const bool large : {false, true}) {
      Session session(MakeTestRuntime({2, 1, uint64_t{1} << 30}), 512 << 20);
      const std::string type = decimal ? "DECIMAL(38, 0)" : "BIGINT", value = !large ? "1000000" : decimal ? "5" + std::string(37, '0') : "4611686018427387904";
      session.Execute("CREATE TABLE t AS SELECT range * 7919 % 20000 * 1000003 AS k, (range % 7)::" + type + " AS v FROM range(80000) "
                  "UNION ALL SELECT -5, " + value + "::" + type + " FROM range(3)");
      hooks.chosen_rows = 0;
      bool failed = false;
      try {
        CHECK(session.Sql("SELECT k, count(*) AS n, sum(v) AS s FROM t GROUP BY k ORDER BY n DESC LIMIT 10").Collect().num_rows() == 10);
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::Invalid);
        failed = true;
      }
      CHECK(failed == large);
      CHECK(large || decimal || hooks.chosen_rows);
    }
  PartitionedGroupingActivationGroups() = 0;
}

// Each request for memory after the input can be the one that is refused. Then the query ends with that, or it goes on without the
// counts and finds the right groups.
void ARefusalLeavesNothingHalfMade() {
  auto rows = Rows(3, 1'000'000'000, 3, 1);
  rows.resize(600);  // Each request takes a run of its own.
  const GroupTopK limit{.column = 0, .rows = 10, .descending = true, .nulls_first = false};
  for (const auto keys : {Keys::Numbers, Keys::TextAndNumber}) {
    size_t ended = 0, went_on = 0;
    for (size_t n = 1;; ++n) {
      size_t left = n;
      try {
        Best(keys, rows, limit, 64 << 20, {}, &left);
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
        ++ended;
        continue;
      }
      if (left) break;  // There were not so many requests.
      ++went_on;
    }
    CHECK(ended && went_on);
  }
}

// If all rows become groups after all, they do with the counts beside them. So with any amount of memory that is enough without the
// choice, the query may not fail with it.
void TheChoiceNeedsNoMoreMemory() {
  const auto rows = Rows(3, 1'000'000'000, 10, 3);
  auto& hooks = PartitionHooks();
  for (const auto keys : {Keys::Numbers, Keys::Text}) {
    // Each partition has about 20 frequent keys. Beside these, those that share a hash look frequent.
    const GroupTopK limit{.column = 0, .rows = 30, .descending = true, .nulls_first = false, .keep_ties = true};
    hooks.choice_mask = 0xFFF00000u;
    const auto fits = [&](size_t free) {
      try {
        Best(keys, rows, limit, 64 << 20, free);
        return true;
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
        return false;
      }
    };
    // With enough memory there are two rounds. Best() sets both numbers back each time.
    CHECK(fits(16 << 20) && hooks.chosen_rows && hooks.second_rounds);
    hooks.group_all = true;
    size_t least = 48 << 10;
    while (!fits(least)) least += least / 8;
    hooks.group_all = false;
    // From the least memory to twice as much as the counts need to begin. How far that is apart depends on how the arrays of a
    // library grow.
    for (size_t free = least, begin = 16 << 20; free < 2 * begin; free += free / (free < 2 * least ? 24 : 4)) {
      CHECK(fits(free));
      if (hooks.second_rounds) begin = std::min(begin, free);
    }
  }
  hooks.choice_mask = UINT32_MAX;
}
}  // namespace

int main() try {
  RUN(AHashCountsItsRows());
  RUN(TheBestGroupsAreFound());
  RUN(EqualCountsAreGroupedAtOnce());
  RUN(WithoutMemoryForTheCounts());
  RUN(SumsThatDoNotFitAreFound());
  RUN(AQueryFailsWithTheChoiceToo());
  RUN(ARefusalLeavesNothingHalfMade());
  RUN(TheChoiceNeedsNoMoreMemory());
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
