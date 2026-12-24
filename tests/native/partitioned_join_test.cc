// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "join.h"
#include "query.h"
#include "runtime_factory.h"
#include "utf8.h"
#include <array>
#include <numeric>
#include <string>
#include <thread>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int kRows = 240;
struct Tables {
  Tables(size_t workers, uint64_t limit = 64 << 20)
      : runtime(MakeTestRuntime({workers, 1, 256 << 20})), session(runtime, limit),
        left(Make("l", 7, 41)), right(Make("r", 5, 60)) {}
  // A text that some rows share and that is null in every ninth, a number that depends on the text, and the row.
  Query Make(const std::string& name, int step, int distinct) {
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
    const Schema schema{{{name + "_text", Type::Utf8, true}, {name + "_number", Type::Int64, false}, {name + "_row", Type::Int64, false}}};
    std::vector<Batch> batches;
    for (int first = 0; first < kRows; first += 30) {
      std::array<int64_t, 30> numbers, rows;
      std::array<std::string, 30> texts;
      for (int i = 0; i < 30; ++i) {
        const int key = (first + i) * step % distinct;
        texts[i] = std::string(key % 20, 'x') + std::to_string(key);
        numbers[i] = key / 2;
        rows[i] = first + i;
      }
      batches.push_back(MakeBatch(budget, schema, 30, std::vector<Column>{
          MakeStrings(budget, 30, 4, [&](size_t i) { return (first + i) % 9 ? StringValue(texts[i]) : StringValue(); }),
          Column{Buffer::Copy(budget, std::as_bytes(std::span(numbers)))}, Column{Buffer::Copy(budget, std::as_bytes(std::span(rows)))}}));
    }
    return session.FromTable(Table::FromBatches(schema, batches));
  }
  Query Join(JoinType type, bool two_keys, bool condition = false) const {
    std::vector<std::string> l{"l_text"}, r{"r_text"};
    if (two_keys) l.push_back("l_number"), r.push_back("r_number");
    std::optional<Expr> filter;
    if (condition) filter = Col("l_row").Less(Col("r_row"));
    const auto joined = left.Join(right, l, r, type, filter);
    if (type == JoinType::LeftSemi || type == JoinType::LeftAnti) return joined.Select({Col("l_row"), Col("l_number").Alias("r_row")});
    if (type == JoinType::RightSemi || type == JoinType::RightAnti) return joined.Select({Col("r_number").Alias("l_row"), Col("r_row")});
    return joined.Select({Col("l_row"), Col("r_row")});
  }
  std::shared_ptr<Runtime> runtime;
  Session session;
  Query left, right;
};
using Rows = std::vector<std::pair<Cell, Cell>>;
Rows Read(const Table& table) {
  const auto a = Values(table, 0), b = Values(table, 1);
  Rows rows;
  for (size_t i = 0; i < a.size(); ++i) rows.emplace_back(a[i], b[i]);
  return rows;
}
// What each kind of join has to give, found by comparing each row with all others.
Rows Expected(JoinType type, bool two_keys, bool condition) {
  const auto text = [](int row, int step, int distinct) { return row % 9 ? row * step % distinct : -1; };
  Rows rows;
  std::vector<bool> right_matched(kRows);
  const bool left_side = type == JoinType::LeftSemi || type == JoinType::LeftAnti, right_side = type == JoinType::RightSemi || type == JoinType::RightAnti;
  for (int l = 0; l < kRows; ++l) {
    const int key = text(l, 7, 41);
    bool matched = false;
    for (int r = 0; r < kRows; ++r) {
      // The number depends on the text, so that the second key changes nothing.
      if (key < 0 || text(r, 5, 60) != key || (condition && l >= r)) continue;
      matched = right_matched[r] = true;
      if (!left_side && !right_side) rows.emplace_back(l, r);
    }
    if (left_side && matched == (type == JoinType::LeftSemi)) rows.emplace_back(l, l * 7 % 41 / 2);
    if (!matched && (type == JoinType::Left || type == JoinType::Full)) rows.emplace_back(l, Cell{});
  }
  for (int r = 0; r < kRows; ++r) {
    if (right_side && right_matched[r] == (type == JoinType::RightSemi)) rows.emplace_back(r * 5 % 60 / 2, r);
    if (!right_matched[r] && (type == JoinType::Right || type == JoinType::Full)) rows.emplace_back(Cell{}, r);
  }
  return rows;
}
constexpr std::array kTypes{JoinType::Inner, JoinType::Left, JoinType::Right, JoinType::Full, JoinType::LeftSemi,
                            JoinType::LeftAnti, JoinType::RightSemi, JoinType::RightAnti};

void AllKindsOfJoins() {
  for (const size_t workers : {1, 2, 5}) {
    const Tables tables(workers);
    for (const auto type : kTypes)
      for (const bool two_keys : {false, true})
        for (const bool condition : {false, true})
          CHECK(Read(tables.Join(type, two_keys, condition).Collect()) == Expected(type, two_keys, condition));
  }
}

// The keys of both sides are computed, so that they are not copied, and all differ.
struct UniqueKeys {
  static constexpr int64_t kNumbers = 3000;
  UniqueKeys() {
    for (int64_t first = 0; first < kNumbers; first += 500) {
      std::vector<Cell> values(500);
      std::iota(values.begin(), values.end(), first);
      batches.push_back(FixtureBatch(schema, {values}));
    }
    for (int64_t row = 0; row < kNumbers; ++row) expected.emplace_back(row, row);
  }
  Rows Join(const Session& session) const {
    const auto side = [&](const std::string& name) {
      return session.FromTable(Table::FromBatches(schema, batches))
          .Select({Col("row").Cast(Type::Utf8).Alias(name + "_key"), Col("row").Alias(name)});
    };
    return Read(side("l").Join(side("r"), {"l_key"}, {"r_key"}, JoinType::Inner).Select({Col("l"), Col("r")}).Collect());
  }
  const Schema schema{{{"row", Type::Int64, false}}};
  std::vector<Batch> batches;
  Rows expected;
};

// One task of the parallel build after the other runs out of memory, although there is plenty for what follows.
// Then a single thread has to make the table, and the join gives all rows.
void OneThreadGoesOnAfterAFailure() {
  const UniqueKeys keys;
  auto runtime = MakeTestRuntime({4, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  auto& failing = PartLimits().failing_task;
  uint32_t tasks = 0;
  for (failing = 1; ; failing = ++tasks + 1) {
    CHECK(keys.Join(session) == keys.expected);
    CHECK(runtime->stats().working_live_bytes == 0);
    if (failing.exchange(0)) break;  // The build had fewer tasks.
  }
  // It is prepared, sorts the rows, builds 16 parts, prepares the merge, and merges them.
  CHECK(tasks > 34);
}

// With each limit the join either has enough memory and gives all rows, or it fails with that error. Nothing checks
// before whether there is enough for the parallel build.
void LittleMemoryIsAnErrorOrEnough() {
  const auto usual = PartLimits().bytes_per_row.exchange(0);
  const UniqueKeys keys;
  int failed = 0, passed = 0;
  for (uint64_t limit = 100 << 10; limit < 2 << 20; limit += limit / 100) {
    auto runtime = MakeTestRuntime({4, 1, 64 << 20});
    Session session(runtime, limit);
    try {
      CHECK(keys.Join(session) == keys.expected);
      ++passed;
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      ++failed;
    }
    CHECK(runtime->stats().working_live_bytes == 0);
  }
  CHECK(failed && passed);
  PartLimits().bytes_per_row = usual;
}

void CancelledAtAnyTime() {
  Tables tables(4);
  const auto query = tables.Join(JoinType::Full, true);
  for (int wait = 0; wait < 300; ++wait) {
    auto stream = query.Stream();
    for (volatile int i = 0; i < wait * 300; ++i) {}
    tables.session.Cancel();
  }
  CHECK(tables.runtime->stats().working_live_bytes == 0);
  CHECK(Read(query.Collect()) == Expected(JoinType::Full, true, false));
}
}  // namespace

int main() {
  AllKindsOfJoins();
  OneThreadGoesOnAfterAFailure();
  LittleMemoryIsAnErrorOrEnough();
  CancelledAtAnyTime();
}
