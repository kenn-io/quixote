// SPDX-License-Identifier: MIT
// With a disk, a join keeps its build side in memory if that fits with its index and leaves enough for the others. It decides when
// it has all rows, because after that nothing of it can go to disk.
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <functional>
#include <iostream>
#include <memory>
#include <numeric>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "join.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-join-memory");
};

constexpr int64_t kBatchRows = 1000;
constexpr uint64_t kRowBytes = 2 * sizeof(int64_t);

// The key of a build row. Close ones have a slot each, and far ones need a table. With SomeMissing each row with a 7 at its end
// has none.
enum class Keys { Close, CloseTwice, Far, FarTwice, SomeMissing };
int64_t Key(Keys keys, int64_t i) {
  switch (keys) {
    case Keys::Close: return i;
    case Keys::CloseTwice: return i / 2;
    case Keys::FarTwice: return i / 2 * 1'000'003;
    default: return i * 1'000'003;
  }
}

// One query with one or more joins that the test drives step by step, each with this many build rows and a few probe rows.
struct Driver {
  std::filesystem::path disk;
  uint64_t limit = 4 << 20;
  int64_t rows = 27'000;
  Keys keys = Keys::Far;
  JoinType type = JoinType::Inner;
  size_t joins = 1, contexts = 1;
  int64_t probes = 1;  // batches of probe rows
  bool few_probes = false;  // whether the join knows that there are few. Then its tables get no more room than they need.
  size_t turns = 1;    // of each context, one after the other
  // Before each step, with the query's budget and the build side of the first join.
  std::function<void(const std::shared_ptr<QueryBudget>&, OutputState&)> before_step = [](const auto&, OutputState&) {};

  int64_t given = 0;            // batches of each build side
  bool built = false;           // whether the first join has its index
  uint64_t claimed = 0;         // what it claimed when it had all rows
  uint64_t claimed_after = 0;   // and once the index was there
  uint64_t peak = 0;            // of the whole query
  uint64_t left = 0;            // the least memory that is free from then on
  uint64_t between = 0;         // the most that is taken between two batches of probe rows
  int64_t given_then = 0;       // batches when the first bytes were on disk

  int64_t batches() const { return (rows + kBatchRows - 1) / kBatchRows; }
  int64_t probe_rows() const { return rows ? std::min<int64_t>(500, rows / 10) : 500; }

  uint64_t Run() {
    left = limit;
    const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}}, {}};
    const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30, disk});
    {
      Session session(runtime, limit);
      const auto empty = session.FromTable(Table::FromBatches(schema, {}));
      const auto one_row = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{Cell{1}}, {Cell{1}}})}));
      const auto plan = QueryAccess::Data((few_probes ? one_row : empty).Join(empty, {"k"}, {"k"}, type)).input->join;
      std::vector<int64_t> order(batches());
      std::iota(order.begin(), order.end(), 0);
      std::ranges::shuffle(order, std::mt19937(7));  // So the keys are not in order.
      struct One {
        std::shared_ptr<OutputState> left = std::make_shared<OutputState>(), right = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
        std::shared_ptr<std::atomic<bool>> built = std::make_shared<std::atomic<bool>>(false);
        Invocation invoke;
        int64_t probed = 0, got = 0;
      };
      std::vector<One> all(joins);
      for (auto& one : all) one.invoke = MakeJoinPipeline(plan, one.left, one.right, one.output, one.built, contexts, nullptr);
      const auto batch = [&](const std::shared_ptr<QueryBudget>& budget, int64_t first, int64_t count, const auto& row) {
        std::vector<Column> columns;
        for (const bool key : {true, false}) {
          auto values = MutableBuffer::Allocate(budget, count * sizeof(int64_t));
          for (int64_t i = 0; i < count; ++i) reinterpret_cast<int64_t*>(values.data())[i] = key ? Key(keys, row(first + i)) : row(first + i);
          columns.push_back({std::move(values).Freeze(), {}});
          if (!key || keys != Keys::SomeMissing) continue;
          auto validity = MutableBuffer::Allocate(budget, (count + 7) / 8);
          std::fill_n(validity.data(), validity.size(), std::byte{});
          for (int64_t i = 0; i < count; ++i)
            if (row(first + i) % 10 != 7) validity.data()[i / 8] |= std::byte{1} << (i % 8);
          columns.back().validity = std::move(validity).Freeze();
        }
        return MakeSinkBatch(budget, schema, count, columns);
      };
      const auto query = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
        const auto& budget = query.budget();
        before_step(budget, *all[0].right);
        if (!given_then && runtime->stats().total_spilled_bytes) given_then = given;
        if (std::ranges::none_of(all, [](const One& one) { return one.right->batch.has_value(); }) && !all[0].right->finished) {
          // The last rows of all joins come at the same moment.
          if (given == batches()) for (auto& one : all) one.right->finished = true;
          else {
            const auto first = order[given++] * kBatchRows;
            for (auto& one : all) {
              one.right->PushBatch(batch(budget, first, std::min(kBatchRows, rows - first), [](int64_t i) { return i; }), first);
              one.right->has_batch = true;
            }
          }
        }
        bool finished = true;
        for (auto& one : all) {
          for (size_t context = 0; context < contexts; ++context) {
            if (*one.built && one.probed < probes && !one.left->batch) {
              // Each tenth row finds its partners.
              one.left->PushBatch(batch(budget, 0, probe_rows(), [](int64_t i) { return i * 10; }), 0);
              one.left->has_batch = true;
              one.left->finished = ++one.probed == probes;
            }
            for (size_t turn = 0; turn < turns; ++turn) one.invoke(query, context);
            if (const auto out = one.output->TakeBatch()) one.got += out->num_rows();
            if (*one.built) left = std::min(left, limit - budget->state()->Used());
            if (one.probed > int64_t(contexts)) between = std::max(between, budget->state()->Used());
          }
          if (one.right->finished && !*one.built && &one == &all[0]) claimed = std::max<uint64_t>(claimed, budget->state()->will_need.load());
          finished &= one.output->finished && !one.output->batch;
        }
        if (all[0].built->load() && !built) built = true;
        else if (built) claimed_after = std::max<uint64_t>(claimed_after, budget->state()->will_need.load());
        return finished ? InvokeResult::Finished : InvokeResult::Ready;
      });
      query->Wait();
      // Of the probe rows, which are each tenth one, none has a 7 at its end.
      const bool twice = type == JoinType::Inner && (keys == Keys::CloseTwice || keys == Keys::FarTwice);
      // A full join gives out each build row once.
      const auto expected = type == JoinType::Full || !rows ? rows : probes * probe_rows() * (twice ? 2 : 1);
      for (const auto& one : all) CHECK(one.got == expected);
      before_step = {};  // With all that it holds.
      for (auto& one : all) one = {};
    }
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && (disk.empty() || std::filesystem::is_empty(disk)));
    peak = stats.peak_working_bytes;
    return stats.total_spilled_bytes;
  }
};

// What stays in memory, and what goes to disk.
void DecidesByWhatIsFree(const std::filesystem::path& disk) {
  Driver fits{.disk = disk}, large{.disk = disk, .rows = 60'000};
  CHECK(!fits.Run() && large.Run() >= 60'000 * kRowBytes);
  // It says what the index will take until that is there, and not after that.
  CHECK(fits.claimed > 27'000 * 20 && !fits.claimed_after && !large.claimed_after);
  // It is clear long before the last row that these do not fit. So the join does not wait for that to begin to write.
  for (const auto keys : {Keys::SomeMissing, Keys::Far, Keys::FarTwice}) {
    Driver early{.disk = disk, .limit = 16 << 20, .rows = 200'000, .keys = keys};
    CHECK(early.Run() && early.given_then < early.batches() * 4 / 5);
  }
  // As many keys that lie close together need far less.
  for (const auto keys : {Keys::Close, Keys::CloseTwice}) {
    Driver close{.disk = disk, .rows = 60'000, .keys = keys};
    CHECK(!close.Run());
  }
}

// Much of the memory belongs to somebody else in the query, for example a sort below the build side.
struct Holder {
  uint64_t bytes = 5 << 19;  // Of 4 MiB: more than half.
  bool says_so = true;       // that it lets go of that with its last row,
  bool lets_go = true;       // and does it.
  std::shared_ptr<BudgetResource> resource{};
  void* taken = nullptr;
  void operator()(const Driver& driver, const std::shared_ptr<QueryBudget>& budget, OutputState& right) {
    if (!driver.given && !taken && !driver.built) {
      resource = std::make_shared<BudgetResource>(budget);
      taken = resource->allocate(bytes, 64);
      if (says_so) right.Hold(resource);
    } else if (taken && (lets_go ? driver.given == driver.batches() : driver.built)) {
      resource->deallocate(std::exchange(taken, nullptr), bytes, 64);
    }
  }
};
uint64_t WrittenBeside(const std::filesystem::path& disk, Holder holder, int64_t rows = 27'000, Keys keys = Keys::Far) {
  Driver driver{.disk = disk, .rows = rows, .keys = keys};
  driver.before_step = [&driver, holder = std::make_shared<Holder>(std::move(holder))](const auto& budget, OutputState& right) { (*holder)(driver, budget, right); };
  return driver.Run();
}
void WhatIsReleasedDoesNotCount(const std::filesystem::path& disk) {
  CHECK(!WrittenBeside(disk, {}));
  // Nobody knows that it will be free. Or it is not, so that there is no room for the index after all.
  CHECK(WrittenBeside(disk, {.says_so = false}));
  CHECK(WrittenBeside(disk, {.lets_go = false}));
  // This index is so small that it would fit into what is left. But the others have more than half already.
  CHECK(WrittenBeside(disk, {.bytes = 9 << 18, .says_so = false, .lets_go = false}, 10'000, Keys::Close));
  CHECK(!WrittenBeside(disk, {.bytes = 7 << 18, .says_so = false, .lets_go = false}, 10'000, Keys::Close));
  // So little is left that the rows go to disk while they still can.
  CHECK(WrittenBeside(disk, {.bytes = 15 << 18}));
  // No rows need no room.
  CHECK(!WrittenBeside(disk, {.says_so = false, .lets_go = false}, 0));
}

// Another stage has said that it will need memory, as a sort does for the order of its rows. That is not free for the index, and
// it does not matter when the other one says so, as long as the join has not decided.
void WhatOthersNeedIsNotFree(const std::filesystem::path& disk) {
  for (const int64_t when : {0, 26, 27}) {
    Driver driver{.disk = disk};
    driver.before_step = [&, claimed = false](const std::shared_ptr<QueryBudget>& budget, OutputState&) mutable {
      if (driver.given < when || claimed || driver.built) return;
      claimed = true;
      budget->state()->will_need += 2 << 20;
    };
    CHECK(driver.Run() >= driver.rows * kRowBytes);
  }
}

// Some joins get their last rows at the same moment. Each of them would fit without the claims of the others, and all together
// do not. So one of them goes to disk, and that is enough.
void SomeDecideAtTheSameMoment(const std::filesystem::path& disk) {
  constexpr uint64_t limit = 25 << 18;
  Driver two{.disk = disk, .limit = limit, .joins = 2}, three{.disk = disk, .limit = limit, .joins = 3}, room{.disk = disk, .limit = 35 << 18, .joins = 3};
  CHECK(!two.Run() && !room.Run());
  const auto written = three.Run(), rows = three.rows * kRowBytes;
  CHECK(written >= rows && written < 2 * rows);
}

// Each thread that looks up probe rows needs memory for itself. Those of a join take half of what is free, all together, and leave
// the other half to the readers of the probe rows.
void ManyThreadsLeaveHalf(const std::filesystem::path& disk) {
  for (const auto& path : {disk, std::filesystem::path{}})
    for (const uint64_t limit : {2 << 20, 3 << 20, 4 << 20}) {
      Driver driver{.disk = path, .limit = limit, .rows = 5'000, .contexts = 64, .probes = 640, .turns = 3};
      CHECK(!driver.Run());
      if (driver.left < limit * 2 / 5) throw std::runtime_error("of " + std::to_string(limit) + " bytes " + std::to_string(driver.left) + " stay free");
    }
}

// With very little memory, not even one thread keeps its own between two batches. A step above the join, such as a sort, can need it
// by then.
void NobodyKeepsTheLastMemory(const std::filesystem::path& disk) {
  for (const uint64_t kib : {256, 288, 320, 352}) {
    Driver driver{.disk = disk, .limit = kib << 10, .rows = 100, .contexts = 4, .probes = 64, .turns = 3};
    CHECK(!driver.Run());
    if (driver.between > (64 << 10)) throw std::runtime_error("of " + std::to_string(kib) + " KiB " + std::to_string(driver.between) + " bytes stay taken");
  }
}

// The index of single integers never takes more than the join says before.
void TheIndexTakesWhatWasSaid(const std::filesystem::path& disk) {
  for (const auto type : {JoinType::Inner, JoinType::LeftSemi, JoinType::Full})
    for (const auto keys : {Keys::Far, Keys::FarTwice, Keys::SomeMissing})
      for (const size_t contexts : {1, 4})
        // Just before and after the arrays of one table or of four double.
        for (const int64_t rows : {60'000, 131'000, 133'000, 200'000, 260'000, 266'000}) {
          Driver driver{.disk = disk, .limit = 256 << 20, .rows = rows, .keys = keys, .type = type, .contexts = contexts, .few_probes = true};
          CHECK(!driver.Run());
          const uint64_t taken = driver.peak - rows * kRowBytes, scratch = contexts * (256 << 10);
          CHECK(driver.claimed <= uint64_t(rows) * 56);
          if (taken > driver.claimed + scratch)
            throw std::runtime_error("join " + std::to_string(static_cast<int>(type)) + ", keys " + std::to_string(static_cast<int>(keys)) + ", " + std::to_string(rows) + " rows, " + std::to_string(contexts) + " contexts: said " +
                                     std::to_string(driver.claimed) + " bytes and took " + std::to_string(taken));
        }
}

// 200,000 keys use three quarters of a table. The next size takes 2 MiB, which is not a sixteenth of what the others leave.
void RoomOfOthersIsNotForTables(const std::filesystem::path& disk) {
  const auto taken = [&](uint64_t others) {
    Driver driver{.disk = disk, .limit = 64 << 20, .rows = 200'000};
    driver.before_step = [&, told = false](const std::shared_ptr<QueryBudget>& budget, OutputState&) mutable {
      if (!std::exchange(told, true)) budget->state()->will_need += others;
    };
    CHECK(!driver.Run());
    return driver.peak;
  };
  const auto alone = taken(0), beside_others = taken(28 << 20);
  if (alone < beside_others + (1 << 20)) throw std::runtime_error(std::to_string(alone) + " bytes alone and " + std::to_string(beside_others) + " beside others");
}

// In KiB: a limit that is enough with the disk, and one from which on nothing is written.
struct Case { std::string sql; uint64_t least, fits; };
const std::string first = "(SELECT k, x, i FROM (SELECT k, x, i, row_number() OVER (PARTITION BY k ORDER BY x) AS n FROM t) AS s WHERE n = 1)";
const std::string join = " a.i, a.x, b.k AS bk, b.x AS bx FROM t AS a JOIN t AS b ON a.x = b.x";
const std::vector<Case> cases{
    {"SELECT" + join, 600, 5000},
    {"SELECT" + join + " JOIN t AS c ON a.i = c.i", 1000, 6500},
    // Both sides of a join are joins, and their build sides are complete at about the same time.
    {"SELECT p.x, q.k FROM (SELECT" + join + ") AS p JOIN (SELECT a.i, b.k FROM t AS a JOIN t AS b ON a.i = b.i) AS q ON p.i = q.i", 1500, 9000},
    // A sort below the build side, one beside it, and one above.
    {"SELECT a.i, b.x FROM t AS a JOIN " + first + " AS b ON a.k = b.k", 600, 3500},
    {"SELECT a.i, a.k, b.i AS bi FROM " + first + " AS a LEFT JOIN t AS b ON a.x = b.x", 800, 7000},
    {"SELECT" + join + " ORDER BY a.x, a.i", 900, 9000},
    // A grouping below, and one above.
    {"SELECT a.i, b.s FROM t AS a JOIN (SELECT x, sum(i) AS s FROM t GROUP BY x) AS b ON a.x = b.x", 1000, 8000},
    {"SELECT b.x, sum(a.i) AS s FROM t AS a JOIN t AS b ON a.x = b.x GROUP BY b.x", 1000, 9000}};

void MoreMemoryNeverFails(const std::filesystem::path& disk) {
  Session main(Runtime::Make({1, 1, 256 << 20}), 64 << 20);
  const auto table = main.Sql("SELECT i, i * 7919 % 3001 AS k, i * 104729 % 60013 AS x FROM range(20000) AS q(i) ORDER BY i").Collect();
  const auto run = [&](const std::string& sql, size_t contexts, uint64_t limit) {
    const auto [runtime, order] = ChosenOrder::Make({contexts, 1, 256 << 20, disk});
    order->Seed(limit);
    RowSums rows;
    {
      Session session(runtime, limit);
      session.RegisterTable("t", table);
      auto stream = session.Sql(sql).Stream();
      for (;;) {
        order->RunAll();
        CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
        const auto batch = stream.Next();
        if (!batch) break;
        rows.Add(*batch);
      }
    }
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && std::filesystem::is_empty(disk));
    return std::pair(rows, stats.total_spilled_bytes);
  };
  for (const auto& [sql, least, fits] : cases) {
    const auto [expected, nothing] = run(sql, 1, 64 << 20);
    CHECK(!nothing);
    for (const size_t contexts : {1, 4}) {
      size_t on_disk = 0;
      for (auto kib = fits * 3 / 2; kib >= least * (contexts == 1 ? 1 : 2); kib = kib * 5 / 6) {
        const auto fail = [&](const std::string& what) { throw std::runtime_error(sql + "\n" + std::to_string(contexts) + " contexts, " + std::to_string(kib) + " KiB: " + what); };
        try {
          const auto [rows, written] = run(sql, contexts, kib << 10);
          if (!rows.SameRows(expected)) fail("other rows");
          if (kib >= fits && written) fail(std::to_string(written) + " bytes were written");
          on_disk += written > 0;
        } catch (const EngineError& error) { fail(error.what()); }
      }
      CHECK(on_disk);
    }
  }
}

// The memory of a query that says no to one large request, and until the step ends to all others that are not smaller, or to this one only.
struct Refusing final : BudgetState {
  using BudgetState::BudgetState;
  std::optional<uint64_t> Reserve(uint64_t bytes, bool optional) override {
    const bool now = bytes >= least && bytes <= most && ++asked == refused;
    if (now && !once) too_much = bytes;
    if (now || bytes >= too_much) {
      if (++times > 100) throw std::logic_error("the step asks for as much again and again");
      if (optional) return {};
      throw EngineError(ErrorCode::ResourceLimit, "refused by the test");
    }
    return BudgetState::Reserve(bytes, optional);
  }
  size_t asked = 0, refused = 0, times = 0;
  uint64_t least = 20'000, most = UINT64_MAX, too_much = UINT64_MAX;
  bool once = false;
};

// What a query over tables "a" and "b" gives, in a chosen order of its steps, if its memory says no to large request number `refused`.
using MakeQuery = std::function<Query(Session&)>;
struct Refusals {
  Table a, b;
  uint64_t limit = 64 << 20, least = 20'000, most = UINT64_MAX;  // From how many bytes on a request is large, and up to how many.
  bool once = false;
  std::filesystem::path disk = {};
  size_t contexts = 3;
  uint64_t seed = 0;
  struct Result {
    std::vector<std::string> rows = {};
    size_t asked = 0;
    bool failed = false;
  };
  Result Run(const std::string& sql, size_t refused = 0) const { return Run([&](Session& session) { return session.Sql(sql); }, refused); }
  Result Run(const MakeQuery& make, size_t refused = 0) const {
    Result out;
    const auto [runtime, order] = ChosenOrder::Make({contexts, 1, 256 << 20, disk});
    order->Seed(seed);
    {
      Session session(runtime, 64 << 20);
      session.RegisterTable("a", a);
      session.RegisterTable("b", b);
      const auto output = std::make_shared<OutputState>();
      auto invoke = PrepareQuery(QueryAccess::Data(make(session)), output, true, contexts, limit).invoke;
      std::shared_ptr<Refusing> state;
      const auto query = RuntimeAccess::Start(session, [&, invoke = std::move(invoke)](QueryState& query, size_t index) mutable {
        if (output->table) return InvokeResult::Finished;
        if (!state) {
          auto& own = const_cast<std::shared_ptr<BudgetState>&>(query.budget()->state());
          state = std::make_shared<Refusing>(own->ledger, limit, own->reservation.load());
          state->refused = refused, state->least = least, state->most = most, state->once = once;
          own = state;
        }
        const auto result = invoke(query, index);
        state->too_much = UINT64_MAX;
        if (!output->table) return result;
        query.Wake();
        return InvokeResult::Finished;
      }, limit, [output] { output->Fail(); }, contexts);
      order->RunAll();
      try { query->Wait(); } catch (const EngineError& error) { out.failed = error.code() == ErrorCode::ResourceLimit; CHECK(out.failed); }
      out.asked = state->asked;
      if (output->table) for (const auto& batch : output->table->batches()) for (uint64_t row = 0; row < batch.num_rows(); ++row) out.rows.push_back(ShowRow(batch, row));
      output->table.reset();
    }
    CHECK(runtime->stats().working_live_bytes == 0);
    std::ranges::sort(out.rows);
    return out;
  }
};

// A join plans how many rows its next batch has by what is free when it begins with a range. Another stage can take that before the
// rows are copied. Then the batch gets fewer rows, and the query goes on.
void FewerRowsIfMemoryIsRefused() {
  Session tables(MakeTestRuntime({1, 1, 256 << 20}), 64 << 20);
  const auto left = tables.Sql("SELECT range AS i, range % 500 AS k, repeat('left ', 20) || range AS t FROM range(6000)").Collect();
  const auto right = tables.Sql("SELECT range AS k, range * 3 AS n, repeat('right ', 10) || range AS u FROM range(500)").Collect();
  const Refusals join{left, right};
  // The condition needs columns of both sides, so the join copies them for each pair, and again for its result.
  const std::string sql = "SELECT a.i, a.t, b.u FROM a LEFT JOIN b ON a.k = b.k AND a.i > b.n";
  const auto usual = join.Run(sql);
  CHECK(!usual.failed && usual.rows.size() == 6000 && usual.asked > 6);
  size_t failures = 0;
  for (size_t refused = 1; refused <= usual.asked; ++refused) {
    const auto got = join.Run(sql, refused);
    CHECK(got.failed || got.rows == usual.rows);
    failures += got.failed;
  }
  CHECK(failures <= usual.asked / 3);  // The index of the build side, for example, is needed as a whole.
}

// With little memory, a join writes its rows to disk in many small pieces. It reads as many of them at once as make a batch of a useful
// size, and not each one with a read that is much larger than the piece.
void ReadsManySmallPieces(const std::filesystem::path& disk) {
  Session tables(MakeTestRuntime({1, 1, 256 << 20}), 64 << 20);
  const std::string text = " CASE WHEN range % 11 > 0 THEN 'text ' || range % 977 END AS ";
  const Refusals join{.a = tables.Sql("SELECT range AS i, CASE WHEN range % 13 > 0 THEN range * 7919 % 5003 END AS k," + text + "t FROM range(30000)").Collect(),
                      .b = tables.Sql("SELECT range * 3 AS k," + text + "u FROM range(12000)").Collect(), .limit = 800 << 10, .least = 1000, .once = true, .disk = disk};
  const auto runtime = MakeTestRuntime({1, 1, 256 << 20, disk});
  Session session(runtime, join.limit);
  session.RegisterTable("a", join.a);
  session.RegisterTable("b", join.b);
  // The rows would take memory of their own.
  const auto sums = [](const std::string& type) {
    return "SELECT count(*), sum(i), count(t), sum(length(t)), count(u), sum(length(u)), sum(i * length(u)) FROM (SELECT a.i, a.t, b.u FROM a " + type + " b ON a.k = b.k) AS j";
  };
  for (const std::string type : {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
    const auto result = session.Sql(sums(type)).Collect({.memory_limit = join.limit, .profile = true});
    const auto in_memory = session.Sql(sums(type)).Collect({.memory_limit = 64 << 20});
    CHECK(ShowRow(result.batches()[0], 0) == ShowRow(in_memory.batches()[0], 0));
    uint64_t written = 0, read = 0;
    const auto profile = *result.profile();
    for (const auto& step : profile.operators) written += step.spill_bytes_written, read += step.spill_bytes_read;
    std::cout << "  " << type << ": " << written << " bytes written, " << read << " read" << std::endl;
    // One by one, it would be 15 times as much as it has written. The pieces of the build side still are read like that.
    CHECK(written > 300'000 && read < 5 * written);
  }
}
// If the build side does not fit, a join reads its left rows several times, and keeps notes of those that have a partner. With a limit it
// stops behind the last row that anybody wants. If there is no memory to join the pieces that a read has found, it goes back and takes only
// one. So it can stop in another place each time.
void StopsInAnotherPlace(const std::filesystem::path& disk) {
  Session tables(MakeTestRuntime({1, 1, 256 << 20}), 64 << 20);
  // With so few keys, the build side cannot be divided.
  const auto left = tables.Sql("SELECT range AS i, range % 3 AS k, 'text ' || range % 977 AS t FROM range(1500)").Collect();
  const auto right = tables.Sql("SELECT range % 3 AS k, CASE WHEN range % 50 = 0 THEN range * 7919 % 1511 ELSE 100000 END AS n, 'text ' || range AS u FROM range(18000)").Collect();
  static std::minstd_rand random;
  struct Steps {
    Steps() { join_replay_steps.refuses = [] { return random() % 3 == 0; }; }
    ~Steps() { join_replay_steps.refuses = nullptr; }
  } const steps;
  for (const auto type : {JoinType::Left, JoinType::LeftSemi, JoinType::LeftAnti}) {
    const MakeQuery make = [&](Session& session) {
      const auto same = Col("n").Subtract(Col("i")).Modulo(Lit(int64_t{64})).Equal(Lit(int64_t{0}));
      return QueryAccess::KeepOrder(session.FromTable(left).Join(session.FromTable(right), {"k"}, {"k"}, type, same)).Limit(100);
    };
    const auto expected = Refusals{.a = left, .b = right}.Run(make).rows;
    CHECK(expected.size() == 100);
    for (int turn = 0; turn < 2; ++turn) {
      random.seed(unsigned(turn + 1));
      const auto got = Refusals{.a = left, .b = right, .limit = 420 << 10, .disk = disk}.Run(make);
      CHECK(!got.failed && got.rows == expected);
    }
  }
}
// To read many pieces at once may not take memory that the join needs. So it works with about as little as if each were read alone.
void JoinedPiecesNeedNoMoreMemory(const std::filesystem::path& disk) {
  Session tables(MakeTestRuntime({1, 1, 256 << 20}), 64 << 20);
  std::string wide;
  for (int c = 0; c < 24; ++c) wide += ", range AS w" + std::to_string(c);
  const struct { const char* name; std::string left, right; } cases[]{
      // Most rows have no key, and each of them gets an empty value for each of the wide columns.
      {"no key", "SELECT CASE WHEN range % 50 = 0 THEN range % 7 END::INTEGER AS k FROM range(60000)", "SELECT (range + 7)::INTEGER AS k" + wide + " FROM range(3000)"},
      // Eight rows have a byte on disk, and each row two bytes for the notes of whether it has a partner.
      {"Booleans", "SELECT range % 5000 > 0 AS k FROM range(200000)", "SELECT range < 0 AS k, repeat('text ', 20) || range AS u FROM range(6000)"}};
  for (const auto& [name, left, right] : cases) {
    const auto a = tables.Sql(left).Collect(), b = tables.Sql(right).Collect();
    const auto least = [&, &left = a, &right = b](bool alone) {
      const MakeQuery make = [&](Session& session) {
        // Nobody fills a column that is not read.
        std::vector<Expr> reads{CountRows()};
        for (const auto& field : right.schema().fields)
          if (field.name != "k") reads.push_back(Col(field.name).Count().Alias(field.name));
        return session.FromTable(left).Join(session.FromTable(right), {"k"}, {"k"}, JoinType::Left).GroupBy({Lit(int64_t{1}).Alias("one")}, reads);
      };
      join_replay_steps.always = true, join_replay_steps.refuses = alone ? +[] { return true; } : nullptr;
      uint64_t less = 64 << 10, enough = 16 << 20;
      while (enough - less > enough / 50) {
        const auto middle = (less + enough) / 2;
        (Refusals{.a = left, .b = right, .limit = middle, .disk = disk}.Run(make).failed ? less : enough) = middle;
      }
      join_replay_steps.always = false, join_replay_steps.refuses = nullptr;
      return enough;
    };
    const auto one = least(true), many = least(false);
    std::cout << "  " << name << ": " << one << " bytes with one piece at a time, " << many << " with many" << std::endl;
    CHECK(many < one + one / 10);
  }
}
// Each context that helps with a join takes 64 KiB for itself, and many of them can want more than the query may have. Those that get
// nothing leave the work to the others. What one of them does not use is for the next.
void FewerContextsIfMemoryIsShort(const std::filesystem::path& disk) {
  Session tables(MakeTestRuntime({1, 1, 256 << 20}), 64 << 20);
  const auto a = tables.Sql("SELECT range AS i, range * 7919 % 1000000 AS v FROM range(300)").Collect();
  const auto b = tables.Sql("SELECT range AS i, range * 104729 % 1000000 AS v FROM range(300)").Collect();
  const std::string sql = "SELECT count(*) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v >= a.v)";
  const auto expected = Refusals{.a = a, .b = b}.Run(sql).rows;
  for (const auto& [contexts, limit] : {std::pair{4, 400}, {16, 420}})
    for (uint64_t seed = 0; seed < 10; ++seed) {
      const auto got = Refusals{.a = a, .b = b, .limit = uint64_t(limit) << 10, .disk = disk, .contexts = size_t(contexts), .seed = seed}.Run(sql);
      CHECK(!got.failed && got.rows == expected);
    }
}
// The same if there is enough, but one of these requests is refused. Only the first context cannot do without.
void OthersGoOnAfterARefusal() {
  Session tables(MakeTestRuntime({1, 1, 256 << 20}), 64 << 20);
  Refusals join{.a = tables.Sql("SELECT (range * 7919 % 50000)::VARCHAR AS k FROM range(50000)").Collect(),
                .b = tables.Sql("SELECT (range * 104729 % 50000)::VARCHAR AS k FROM range(25000)").Collect(), .least = 65'537, .most = 66'500, .once = true};
  const std::string sql = "SELECT count(*) FROM a JOIN b ON a.k = b.k";
  for (; join.seed < 10; ++join.seed) {
    const auto usual = join.Run(sql);
    CHECK(usual.asked > 1);
    for (size_t refused = 2; refused <= usual.asked; ++refused) {
      const auto got = join.Run(sql, refused);
      CHECK(!got.failed && got.rows == usual.rows);
    }
  }
}
}  // namespace

int main() {
  try {
    const Directory directory;
    const auto& disk = directory.path;
    RUN(DecidesByWhatIsFree(disk));
    RUN(WhatIsReleasedDoesNotCount(disk));
    RUN(WhatOthersNeedIsNotFree(disk));
    RUN(SomeDecideAtTheSameMoment(disk));
    RUN(ManyThreadsLeaveHalf(disk));
    RUN(NobodyKeepsTheLastMemory(disk));
    RUN(TheIndexTakesWhatWasSaid(disk));
    RUN(RoomOfOthersIsNotForTables(disk));
    RUN(MoreMemoryNeverFails(disk));
    RUN(ReadsManySmallPieces(disk));
    RUN(StopsInAnotherPlace(disk));
    RUN(JoinedPiecesNeedNoMoreMemory(disk));
    RUN(FewerContextsIfMemoryIsShort(disk));
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
  RUN(FewerRowsIfMemoryIsRefused());
  RUN(OthersGoOnAfterARefusal());
}
