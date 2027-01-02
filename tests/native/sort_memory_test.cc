// SPDX-License-Identifier: MIT
// With a disk, a sort stays in memory as long as its rows fit. It can still go to disk while it gives them out. So a query that
// works with less memory works with more, and from some limit on it writes nothing.
#include <algorithm>
#include <filesystem>
#include <functional>
#include <iostream>
#include <numeric>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "expression.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "sort.h"
#include "test_platform.h"
#include "topk_cutoff.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-sort-memory");
};

// What each context leaves free. The usual 16 MiB are more than these queries have, and then a sort uses a third at most.
struct Free {
  explicit Free(size_t bytes) { sort_step_rows.free = bytes; }
  ~Free() { sort_step_rows = {}; }
};

class Queries {
 public:
  Queries() {
    sort_step_rows.output = 500;  // So the tables have batches of this size.
    main_.RegisterTable("t", main_.Sql("SELECT i, i * 7919 % 3001 AS k, i * 104729 % 60013 AS x, i % 11 AS y FROM range(20000) AS q(i) ORDER BY i").Collect());
    sort_step_rows.output = 1 << 20;
    main_.RegisterTable("one", main_.Sql("SELECT i, i * 7919 % 3001 AS k, i * 104729 % 60013 AS x FROM range(20000) AS q(i) ORDER BY i").Collect());
    sort_step_rows.output = 3;
    main_.RegisterTable("w", main_.Sql("SELECT i, i * 37 % 60 AS k, repeat(chr(CAST(97 + i % 26 AS INTEGER)), CAST(200 + i % 6 * 30000 AS INTEGER)) AS p FROM range(60) AS q(i) ORDER BY i").Collect());
    sort_step_rows = {};
  }
  void Register(Session& session) {
    for (const auto* name : {"t", "one", "w"}) session.RegisterTable(name, main_.Sql(std::string("FROM ") + name).Collect());
  }
  struct Outcome { RowSums rows; uint64_t written; };
  Outcome Run(const std::string& sql, size_t contexts, uint64_t limit, const std::filesystem::path& disk) {
    const auto [runtime, order] = ChosenOrder::Make({contexts, 1, 256 << 20, disk});
    order->Seed(limit);
    Outcome out{};
    {
      Session session(runtime, limit);
      Register(session);
      auto stream = session.Sql(sql).Stream();
      for (;;) {
        order->RunAll();
        CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
        const auto batch = stream.Next();
        if (!batch) break;
        out.rows.Add(*batch);
      }
    }
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && std::filesystem::is_empty(disk));
    out.written = stats.total_spilled_bytes;
    return out;
  }
 private:
  Session main_{Runtime::Make({1, 1, 256 << 20}), 64 << 20};
};

// In KiB: a limit that is enough with the disk, one that is enough without it, and one at which a sort with a third of the
// memory writes to disk. Up to 2441 that goes by the number of rows. Above, it goes by the memory they take, and that is less
// with a library that lets vectors grow by half.
struct Case { std::string sql; uint64_t least, fits, thirds; };

// The columns are computed, so they count against the limit. Those of a table do not, only the index for its rows does.
const std::string made = "(SELECT i + 0 AS i, k + 0 AS k, x + 0 AS x, y + 0 AS y FROM t)";
const std::vector<Case> cases{
    {"SELECT k, x, i, y FROM " + made + " AS a ORDER BY k, x", 200, 1600, 2400},
    {"SELECT k, x, i, y FROM t ORDER BY k, x", 200, 900, 2300},
    {"SELECT k, x, i FROM one ORDER BY k, x", 200, 900, 2300},  // in one batch, which is longer than some runs
    // Few values for each key, which the sort numbers.
    {"SELECT y, k, i FROM (SELECT y + 0 AS y, k % 5 AS k, i + 0 AS i FROM t) AS a ORDER BY k, y", 200, 1500, 2400},
    {"SELECT i, row_number() OVER (PARTITION BY k ORDER BY x) AS n FROM " + made + " AS a", 250, 1500, 2200},
    // The window keeps all rows, while the sort before it still has them.
    {"SELECT i, x, max(x) OVER () AS m, lag(k) OVER (ORDER BY x, i) AS n FROM " + made + " AS a", 200, 1500, 2200},
    // Two sorts, one above the other and side by side.
    {"SELECT row_number() OVER (ORDER BY x, i) AS a, row_number() OVER (ORDER BY k, i) AS b, i FROM " + made + " AS a", 250, 3050, 3300},
    {"SELECT i, row_number() OVER (ORDER BY x, i) AS a FROM " + made + " AS a UNION ALL SELECT i, row_number() OVER (ORDER BY k, i) FROM " + made + " AS b", 250, 1300, 2300},
    // A sort above a grouping, and a grouping above a sort.
    {"SELECT x, s FROM (SELECT x, sum(i) AS s FROM t GROUP BY x) AS a ORDER BY s, x", 200, 4500, 0},
    {"SELECT x, max(n) AS m FROM (SELECT x, row_number() OVER (PARTITION BY k ORDER BY i) AS n FROM " + made + " AS a) AS b GROUP BY x", 300, 6000, 0},
    // Texts of up to 150 KB, 4.4 MB in all. In the second one the window keeps half of them.
    {"SELECT k, i, p FROM (SELECT k + 0 AS k, i + 0 AS i, p || i AS p FROM w) AS a ORDER BY k", 900, 7000, 12000},
    {"SELECT k, i, max(p) OVER (PARTITION BY i % 2) AS m FROM (SELECT k + 0 AS k, i + 0 AS i, p || i AS p FROM w) AS a", 3600, 15000, 0},
};

void MoreMemoryNeverFails(Queries& queries, const std::filesystem::path& disk) {
  for (const auto& [sql, least, fits, thirds] : cases) {
    const auto expected = queries.Run(sql, 1, 64 << 20, disk);
    CHECK(!expected.written);
    // With the usual 16 MiB for each context these limits are too small for more than a third.
    CHECK(!thirds || (thirds > fits && queries.Run(sql, 1, thirds << 10, disk).written));
    for (const size_t contexts : {1, 4}) {
      const Free free(contexts == 1 ? 4 << 10 : 32 << 10);
      for (auto kib = fits * 2; kib >= least; kib = kib * 9 / 10) {
        try {
          const auto got = queries.Run(sql, contexts, kib << 10, disk);
          if (!got.rows.SameRows(expected.rows) || (sql.find("OVER") == sql.npos && got.rows.ordered != expected.rows.ordered) || (kib >= fits && got.written)) {
            std::cerr << sql << "\n" << contexts << " contexts, " << kib << " KiB: " << got.written << " bytes written\n";
            CHECK(false);
          }
        } catch (const EngineError& error) {
          std::cerr << sql << "\n" << contexts << " contexts, " << kib << " KiB: " << error.what() << "\n";
          CHECK(false);
        }
      }
    }
  }
}
// A sort that the test drives step by step, with a limit of 1 MiB. Its rows take 288 KiB, and as much and a third more to order them.
constexpr int64_t kBatches = 24, kBatchRows = 500, kRows = kBatches * kBatchRows;
struct Driver {
  std::filesystem::path disk;
  bool ordered = true;       // Batches in another order say where their rows belong. Then the runs hold the places.
  int64_t long_texts = 0;    // Then a batch has two rows with texts of this many bytes.
  int64_t caller_texts = 0;  // Then the texts belong to the caller. Two of them, next to each other in the output, have this many bytes.
  int64_t other_texts = 1;   // The bytes of the others.
  size_t fields = 0;         // Then a batch has two rows with a record of so many fields.
  uint64_t limit = 1 << 20;
  int64_t batches = kBatches;
  int64_t batch_rows = kBatchRows;  // without long texts or fields
  uint64_t page = 0;         // Then each column of a batch is a small part of so many bytes.
  bool one_page = false;     // The keys of all batches are in the same page.
  std::mt19937 random{};
  std::function<void(QueryBudget&)> before_step = [](QueryBudget&) {};
  size_t contexts = 1;
  int64_t keys = 50;         // different ones
  int64_t wanted = INT64_MAX;  // Of a sort with a limit, which tells the source what cannot win any more.
  int64_t given = 0, got = 0;  // batches in, rows out
  int64_t before_bound = 0;    // How many of the rows that it took come before the last bound or are the bound. Zero without one.
  uint64_t most_held = 0;      // what the stage said that it holds
  bool failed = false;         // whether the memory was not enough for a sort without rows

  uint64_t Run() {
    std::vector<Field> record_fields;
    for (size_t f = 0; f < fields; ++f) record_fields.push_back({"f" + std::to_string(f), Type::Int64, false, {}});
    const auto third = fields ? Type::Struct(record_fields) : long_texts || caller_texts ? Type::Utf8 : Type::Int64;
    const auto caller = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 << 20);
    const Schema schema{{{"k", Type::Int64, false, {}}, {"i", Type::Int64, false, {}}, {"v", third, false, {}}}, {}};
    const int64_t rows = long_texts || fields ? 2 : batch_rows, all = batches * rows;
    const auto key = [&](int64_t i) { return (long_texts ? i / 2 : i) * 7919 % (long_texts ? 5 : keys); };  // Two long rows of a batch are equal.
    const auto runtime = MakeTestRuntime({1, 1, 16 << 20, disk});
    Session session(runtime, limit);
    const auto channel = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
    channel->ordered_output = ordered;
    std::vector<int64_t> order(batches);
    std::iota(order.begin(), order.end(), 0);
    if (!ordered) std::ranges::shuffle(order, random);
    const auto plan = std::make_shared<BoundPlan>(BindSort(BindInput(schema), {{"k"}}));
    std::vector<int64_t> sorted(all);  // The places of the rows in the output.
    std::iota(sorted.begin(), sorted.end(), 0);
    std::ranges::stable_sort(sorted, {}, key);
    TopKCutoff::View bound;
    if (wanted < all) {
      plan->row_limit = wanted;
      channel->cutoff = std::make_shared<TopKCutoff>(0, Type::Int64, plan->order.front(), true);
    }
    auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), plan, output, false, contexts);
    Buffer keys_page;
    const auto batch = [&](const std::shared_ptr<QueryBudget>& budget, int64_t first) {
      std::vector<Column> columns;
      if (one_page && !keys_page.size()) {
        auto values = MutableBuffer::Allocate(budget, all * sizeof(int64_t));
        for (int64_t i = 0; i < all; ++i) reinterpret_cast<int64_t*>(values.data())[i] = key(i);
        keys_page = std::move(values).Freeze();
      }
      const auto numbers = [&](const auto& number) {
        auto values = MutableBuffer::Allocate(budget, std::max(page, rows * sizeof(int64_t)));
        for (int64_t row = 0; row < rows; ++row) reinterpret_cast<int64_t*>(values.data())[row] = number(first + row);
        columns.push_back({std::move(values).Freeze().Slice(0, rows * sizeof(int64_t)), {}});
      };
      if (one_page) columns.push_back({keys_page.Slice(first * sizeof(int64_t), rows * sizeof(int64_t)), {}});
      else numbers(key);
      numbers([](int64_t i) { return i; });
      const std::string text(long_texts, 'x');
      if (caller_texts) {
        const std::string large(caller_texts, 'x');
        columns.push_back(MakeStrings(caller, rows, 4, [&](size_t row) {
          const auto i = first + int64_t(row);
          return StringValue(std::string_view(large).substr(0, i == all - 1 || i == all - 51 ? caller_texts : other_texts));
        }));
      } else if (fields) {
        numbers([](int64_t i) { return i * 3; });
        Column record;
        record.children = NestedColumns::Make(budget, third, rows, [&](size_t) { return columns.back(); });
        columns.back() = std::move(record);
      } else if (long_texts) columns.push_back(MakeStrings(budget, rows, 4, [&](size_t) { return StringValue(text); }));
      else numbers([](int64_t i) { return i * 3; });
      return MakeSinkBatch(budget, schema, rows, columns);
    };
    const auto query = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
      const auto& budget = query.budget();
      before_step(*budget);
      if (!channel->batch && !channel->finished && Room(*budget) > uint64_t(32 << 10) + 4 * long_texts) {
        if (given == batches) channel->finished = true, keys_page = {};
        else {
          const auto first = order[given++] * rows;
          channel->PushBatch(batch(budget, first), first);
          channel->has_batch = true;
        }
      }
      const auto result = invoke(query, index);
      most_held = std::max(most_held, output->Held());
      if (const auto last = bound.version; wanted < all) {
        channel->cutoff->Refresh(bound);
        if (bound.version != last) {
          before_bound = 0;
          for (int64_t b = 0; b < given - (channel->batch ? 1 : 0); ++b)
            for (int64_t i = order[b] * rows; i < (order[b] + 1) * rows; ++i) {
              // A copy of some rows of a batch has other places, so the bound can name an earlier row of its batch. That does no harm,
              // because the sort has all rows of the batch.
              const bool same_batch = uint64_t(i) / rows == bound.bound.ordinal / rows;
              before_bound += TopKCutoff::Bound{channel->cutoff->Rank(key(i)), same_batch ? bound.bound.ordinal : uint64_t(i)} <= bound.bound;
            }
          CHECK(before_bound >= wanted);  // Else it would drop a row that can win.
        }
      }
      if (const auto out = output->TakeBatch()) {
        const auto number = [&](size_t c, uint64_t row) { return reinterpret_cast<const int64_t*>(Columns(*out)[c].values.data())[Columns(*out)[c].offset + row]; };
        for (uint64_t row = 0; row < out->num_rows(); ++row, ++got) {
          const auto i = number(1, row);
          CHECK(got < all && i == sorted[got] && number(0, row) == key(i));  // Equal keys in the order of the input.
        }
      }
      return result == InvokeResult::Finished ? result : InvokeResult::Ready;
    }, {}, {}, contexts);
    try {
      query->Wait();
    } catch (const EngineError& error) {
      if (all || error.code() != ErrorCode::ResourceLimit) throw;
      failed = true;
    }
    CHECK(got == std::min(all, wanted));
    invoke = nullptr;
    before_step = {};  // With all that it holds.
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && std::filesystem::is_empty(disk));
    return stats.total_spilled_bytes;
  }
  static uint64_t Room(const QueryBudget& budget) { return budget.state()->Room(); }
};
constexpr uint64_t kRowBytes = uint64_t{kRows} * 24;

// Between two steps of the sort, somebody else in the query takes most of the free memory for a while. That can be at any
// moment: after the sort has decided to stay in memory, or while it gives out its rows.
void OthersTakeMemoryAtAnyMoment(const std::filesystem::path& disk) {
  const Free free(4 << 10);
  size_t nothing = 0, some = 0, all = 0;
  for (unsigned seed = 0; seed < 400; ++seed) {
    Driver sort{.disk = disk, .ordered = seed % 2 != 0, .random = std::mt19937(seed)};
    sort.before_step = [&, taken = std::make_shared<MutableBuffer>(), held_for = size_t{0}, tight = false](QueryBudget& budget) mutable {
      const bool early = sort.given < kBatches / 2;
      if (held_for && (!--held_for || (tight && !early))) *taken = {}, held_for = 0;
      if (held_for || sort.random() % 24) return;
      // What is left is enough for one batch and its index, and later for a merge of a few runs.
      const uint64_t left = early ? 40 << 10 : 220 << 10, room = Driver::Room(budget);
      if (room > left) *taken = MutableBuffer::Allocate(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), &budget), room - left), held_for = 1 + sort.random() % 30, tight = early;
    };
    const auto written = sort.Run();
    ++(!written ? nothing : written < kRowBytes ? some : all);
  }
  CHECK(nothing && some && all);
}

// A scan below the sort reads because there was room for all that it needs. It takes the last of that later, while the sort merges the first runs
// on disk and rows still come. So such a merge has to leave some room, and takes fewer runs for that.
void AnEarlyMergeLeavesRoomForTheInput(const std::filesystem::path& disk) {
  const Free free(4 << 10);
  for (const uint64_t held : {700, 740, 780}) {
    Driver sort{.disk = disk, .batches = 60};
    sort.before_step = [&, taken = std::make_shared<MutableBuffer>()](QueryBudget& budget) {
      const std::shared_ptr<QueryBudget> own(std::shared_ptr<void>(), &budget);
      if (!taken->size()) *taken = MutableBuffer::Allocate(own, held << 10);
      if (sort.given < sort.batches) CHECK(MutableBuffer::Allocate(own, 100 << 10).size());
    };
    CHECK(sort.Run() > uint64_t{60} * kBatchRows * 24);  // Some rows went to disk twice.
  }
}

// What a sort learns from the rest of the query.
void ASortHeedsTheOthers(const std::filesystem::path& disk) {
  const Free free(4 << 10);
  Driver alone{.disk = disk};
  CHECK(!alone.Run() && alone.most_held >= kRowBytes);  // A sort above it hears that these rows are not its own.
  // Another sort needs half of the memory soon. While rows come in, that is a reason to write what there is, and after the
  // first rows are out, to write the others.
  Driver input{.disk = disk};
  input.before_step = [&](QueryBudget& budget) { budget.state()->will_need = input.given < kBatches - 1 ? 512 << 10 : 0; };
  CHECK(input.Run() >= kRowBytes / 2);
  Driver output{.disk = disk};
  output.before_step = [&](QueryBudget& budget) { if (output.got) budget.state()->will_need = 512 << 10; };
  const auto rest = output.Run();
  CHECK(rest && rest < kRowBytes);
  // The stages below took a third of the memory once and can do so again.
  Driver below{.disk = disk};
  below.before_step = [&, taken = std::make_shared<MutableBuffer>()](QueryBudget& budget) {
    if (below.given == 2 && !taken->size()) *taken = MutableBuffer::Allocate(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), &budget), 340 << 10);
    if (below.given == 4) *taken = {};
  };
  CHECK(below.Run() >= kRowBytes);
  // Somebody takes the memory for the order after the last batch. Then all rows go to disk after all.
  Driver late{.disk = disk};
  late.before_step = [&, taken = std::make_shared<MutableBuffer>(), steps = 0](QueryBudget& budget) mutable {
    if (late.given < kBatches) return;
    if (!steps++) *taken = MutableBuffer::Allocate(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), &budget), Driver::Room(budget) - (60 << 10));
    if (steps == 30) *taken = {};
  };
  CHECK(late.Run() >= kRowBytes);
  // Once any stage has written, a sort makes do with a third.
  Driver after{.disk = disk, .before_step = [](QueryBudget& budget) { budget.state()->on_disk = true; }};
  CHECK(after.Run() >= kRowBytes);
  // If others have more than that, each batch makes a run. When many sorts merge at the same time, each has room for two runs
  // only, and writes its rows more often.
  const auto written = [&](uint64_t sorts) {
    Driver merges{.disk = disk};
    merges.before_step = [sorts, taken = std::make_shared<MutableBuffer>()](QueryBudget& budget) {
      if (!taken->size()) *taken = MutableBuffer::Allocate(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), &budget), 360 << 10);
      budget.state()->sorts_on_disk = sorts;
    };
    return merges.Run();
  };
  CHECK(written(64) > written(1) * 3 / 2);
  // The memory stays short from the first batch on. So a run has one batch, and one context orders it.
  sort_step_rows.order = 10;
  Driver one{.disk = disk, .before_step = [](QueryBudget& budget) { budget.state()->will_need = 900 << 10; }, .contexts = 2};
  CHECK(one.Run() >= kRowBytes);
}

// A sort with a limit needs several times as many rows as that to find a bound among them. Here others have most of the memory, so it
// writes runs before it has as many. The marks of the runs give a bound nevertheless. It is the closer the more marks there is room for.
void ShortRunsFindABound(const std::filesystem::path& disk) {
  for (const size_t heap : {0, 16384})  // All rows of a run, or only the best ones.
    for (const int64_t keys : {7, 50, 11987})
      for (const uint64_t limit : {1 << 20, 8 << 20}) {
        const Free free(4 << 10);
        sort_step_rows.spill_heap = sort_step_rows.heap = heap;
        Driver sort{.disk = disk, .ordered = false, .limit = limit, .keys = keys, .wanted = 2000};
        sort.before_step = [limit, taken = std::make_shared<MutableBuffer>()](QueryBudget& budget) {
          if (!taken->size()) *taken = MutableBuffer::Allocate(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), &budget), limit - (664 << 10));
        };
        // The driver checks after each step that the bound drops no row that can win.
        CHECK(sort.Run() && sort.before_bound && (limit == 1 << 20 || sort.before_bound < sort.wanted * 3 / 2));
      }
}

// A heap looks at 2,048 rows in one step, and can write what it has before it has seen the rest of a batch. Then it copies the best of that
// rest. Those still come after equal rows of the batch that are on disk.
void AHeapWritesInTheMiddleOfABatch(const std::filesystem::path& disk) {
  const Free free(4 << 10);
  sort_step_rows.spill_heap = sort_step_rows.heap = 16384;
  for (const int64_t keys : {2, 7}) {
    Driver sort{.disk = disk, .ordered = false, .batches = 8, .batch_rows = 12000, .keys = keys, .wanted = 1000};
    CHECK(sort.Run());
  }
}

// The 100 best rows are in many batches, and each of these is a small part of large pages. All pages together do not fit, but the rows do. So
// the heap has to go by what the pages take, and not by the rows of the batches. Some columns can stay in a page when others begin one.
void AHeapLetsGoOfLargePages(const std::filesystem::path& disk) {
  const Free free(4 << 10);
  sort_step_rows.spill_heap = sort_step_rows.heap = 16384;
  sort_step_rows.piece = 32 << 10;
  for (const bool one_page : {false, true}) {
    Driver sort{.disk = disk, .ordered = false, .limit = 6 << 20, .batches = 200, .batch_rows = 20, .page = 160 << 10, .one_page = one_page, .keys = 11987, .wanted = 100};
    CHECK(!sort.Run());
  }
}

// Others have half of the memory. To write the few rows of a small limit would give next to nothing back, so they stay. But a
// few rows can keep large pages in memory. Then the sort has to let go of these. A heap copies its rows out of them, and needs no disk.
void FewRowsStayInMemory(const std::filesystem::path& disk) {
  constexpr uint64_t kLimit = 12 << 20, kFree = 6 << 20;
  for (const size_t heap : {0, 16384})  // With batches, or with a heap.
    for (const int64_t keys : {7, 11987})
      for (const uint64_t page : {0, 20 << 10, 64 << 10, 200 << 10}) {
        const Free free(4 << 10);
        sort_step_rows.spill_heap = sort_step_rows.heap = heap;
        sort_step_rows.piece = 32 << 10;
        Driver sort{.disk = disk, .ordered = false, .limit = kLimit, .page = page, .keys = keys, .wanted = 100};
        auto least = std::make_shared<uint64_t>(kFree);
        sort.before_step = [least, taken = std::make_shared<MutableBuffer>()](QueryBudget& budget) {
          if (!taken->size()) *taken = MutableBuffer::Allocate(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), &budget), kLimit - kFree);
          *least = std::min(*least, Driver::Room(budget));
        };
        const auto written = sort.Run();
        CHECK(!page || heap ? !written : page < 200 << 10 || written);
        // What the sort keeps, a batch that waits for it, one that it takes, and the block that it writes.
        CHECK(*least >= kFree * 7 / 8 - 6 * page - (64 << 10));
      }
}

// Records with many fields: what describes their columns takes more than the two rows of a batch. And texts of the caller take no memory
// at first. Then the sort copies the best ones, before the others take theirs.
void AllThatTheRowsKeepCounts(const std::filesystem::path& disk) {
  constexpr uint64_t kLimit = 12 << 20, kFree = 6 << 20;
  for (const size_t heap : {0, 16384})
    for (const bool records : {true, false}) {
      if (heap && !records) continue;  // A heap copies no texts.
      const Free free(4 << 10);
      sort_step_rows.spill_heap = sort_step_rows.heap = heap;
      sort_step_rows.piece = 32 << 10;
      Driver sort{.disk = disk, .ordered = false, .caller_texts = records ? 0 : 4000, .other_texts = 4000, .fields = records ? size_t{60} : 0, .limit = kLimit, .batches = records ? 800 : kBatches, .keys = 11987, .wanted = 400};
      auto least = std::make_shared<uint64_t>(kFree);
      sort.before_step = [&sort, records, least, taken = std::make_shared<MutableBuffer>()](QueryBudget& budget) {
        if (!records && sort.given < kBatches / 2) return;
        if (!taken->size()) *taken = MutableBuffer::Allocate(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), &budget), kLimit - kFree);
        *least = std::min(*least, Driver::Room(budget));
      };
      CHECK(sort.Run());
      CHECK(!records || *least >= kFree * 3 / 4);
    }
}

// Without rows there is nothing to write that would give memory back.
void NoRowsAndNoMemory(const std::filesystem::path& disk) {
  Driver sort{.disk = disk, .batches = 0};
  sort.before_step = [taken = std::make_shared<MutableBuffer>(), steps = 0](QueryBudget& budget) mutable {
    if (steps++ == 1) *taken = MutableBuffer::Allocate(std::shared_ptr<QueryBudget>(std::shared_ptr<void>(), &budget), Driver::Room(budget) / 64 * 64);
  };
  CHECK(!sort.Run() && sort.failed);
}

// Texts of the caller take memory only in the output, and from disk twice: as read and as a copy.
void LongTextsOfTheCaller(const std::filesystem::path& disk) {
  const Free free(4 << 10);
  // There is room for one after the other, but not for both, and not for one of them twice.
  Driver alone{.disk = disk, .caller_texts = 520 << 10};
  CHECK(!alone.Run());
  // The rows hold so much of the memory that there is no room for one, but without them there is for two.
  Driver beside{.disk = disk, .caller_texts = 280 << 10, .limit = 640 << 10};
  const auto rest = beside.Run();
  CHECK(rest >= 560 << 10 && rest < (560 << 10) + kRowBytes / 2);  // Many rows were out before.
}

// Rows that are longer than a block of a run go to disk one by one, each with its place in the input.
void LongRowsKeepTheirPlaces(const std::filesystem::path& disk) {
  const Free free(4 << 10);
  for (unsigned seed = 0; seed < 20; ++seed) {
    Driver sort{.disk = disk, .ordered = false, .long_texts = 40'000, .random = std::mt19937(seed)};
    CHECK(sort.Run() > 48 * 40'000);
  }
}
// With so many columns, the lists of them take more than the rows. A sort does not merge fewer runs at a time for that, or it would
// write the rows many times.
void ManyColumnsAreNotWrittenOften(const std::filesystem::path& disk) {
  const auto runtime = MakeTestRuntime({1, 1, 64 << 20, disk});
  Session session(runtime, 32 << 20);
  sort_step_rows.output = 25;
  session.RegisterTable("few", session.Sql("SELECT i FROM range(600) AS r(i) ORDER BY i * 7919 % 601").Collect());
  sort_step_rows = {};
  std::string sql = "SELECT i";
  for (int c = 0; c < 300; ++c) sql += ", i + " + std::to_string(c) + " AS d" + std::to_string(c);
  auto stream = session.Sql(sql + " FROM few ORDER BY i").Stream({.memory_limit = 600 << 10});
  uint64_t count = 0;
  while (const auto batch = stream.Next()) count += batch->num_rows();
  const auto written = runtime->stats().total_spilled_bytes, once = count * 301 * sizeof(int64_t);
  std::cout << "  " << written << " bytes written for " << once << std::endl;
  CHECK(count == 600 && written > once && written < 4 * once);
}

// A sorted table stands beside the rows that it is made of. The sort knows how large it will be.
// A sort that just misses its memory has nearly as many rows as fit. One context alone must not order them all, so the sort takes
// fewer of them at once. A context that orders alone does that in many steps. The others share out larger parts.
void AllContextsOrderARun(Queries& queries, const std::filesystem::path& disk) {
  const Free free(1 << 10);
  sort_step_rows.order = 100;
  size_t alone = 0, shared = 0, on_disk = 0;
  for (uint64_t limit = 2 << 20; limit > 500'000; limit -= limit / 50) {
    Session session(MakeTestRuntime({4, 1, 64 << 20, disk}), limit);
    queries.Register(session);
    const auto profile = *session.Sql("SELECT sum(n * y) AS s FROM (SELECT y, row_number() OVER (ORDER BY k, x) AS n FROM t) AS q").Collect({.profile = true}).profile();
    if (std::ranges::none_of(profile.operators, [](const auto& step) { return step.spill_bytes_written > 0; })) continue;
    ++on_disk;
    alone += std::ranges::count(profile.spans, "Sort.Order", &TraceSpan::name);
    shared += std::ranges::count(profile.spans, "Sort.Radix", &TraceSpan::name);
  }
  std::cout << "  " << on_disk << " sorts on disk, " << alone << " steps of one context, " << shared << " shared ones" << std::endl;
  CHECK(on_disk > 10 && alone < shared);
}

void ATableOfTheRows(Queries& queries, const std::filesystem::path& disk) {
  const std::string sql = "SELECT k, x, i, y FROM " + made + " AS a ORDER BY k, x";
  const auto expected = queries.Run(sql, 1, 64 << 20, disk);
  for (const size_t contexts : {1, 4}) {
    const Free free(contexts == 1 ? 4 << 10 : 32 << 10);
    bool wrote = false;
    for (uint64_t kib = 4000; kib >= 1100; kib = kib * 19 / 20) {
      const auto runtime = MakeTestRuntime({contexts, 1, 256 << 20, disk});
      Session session(runtime, kib << 10);
      queries.Register(session);
      RowSums got;
      {
        const auto table = session.Sql(sql).Collect();
        for (const auto& batch : table.batches()) got.Add(batch);
      }
      CHECK(got.SameRows(expected.rows) && got.ordered == expected.rows.ordered);
      const auto written = runtime->stats().total_spilled_bytes;
      CHECK(kib < 2400 || !written);
      wrote |= written != 0;
    }
    CHECK(wrote);
  }
}
}  // namespace

int main(int argc, char** argv) {
  const Directory disk;
  Queries queries;
  if (argc > 3) {
    const Free free(32 << 10);
    std::cout << queries.Run(cases[std::stoul(argv[1])].sql, std::stoul(argv[2]), std::stoul(argv[3]) << 10, disk.path).written << std::endl;
    return 0;
  }
  if (argc > 1) {
    size_t at = 0;
    for (const auto& [sql, least, fits, thirds] : cases) {
      for (const size_t contexts : {1, 4}) {
        std::cout << at << " " << contexts << ":";
        uint64_t from = 0, works = 0;
        for (uint64_t kib = 20000; kib >= 100; kib = kib * 19 / 20) {
          int fails[2]{}; uint64_t written[2]{};
          for (const int side : {0, 1}) {
            const Free some(side ? size_t{32} << 10 : size_t{1} << 30);
            for (int i = 0; i < 3; ++i) try { written[side] = queries.Run(sql, contexts, (kib << 10) + i, disk.path).written >> 10; } catch (const EngineError&) { ++fails[side]; }
          }
          if (!from && written[1]) from = kib;
          if (!works && fails[0]) works = kib;
          if (fails[1] > fails[0]) std::cout << " " << kib << "(F" << fails[1] << " " << fails[0] << ")";
          else if (written[1] > written[0] + written[0] / 10 + 1 && !fails[0]) std::cout << " " << kib << "[" << written[0] << ">" << written[1] << "]";
        }
        std::cout << "  writes from " << from << ", old fails from " << works << std::endl;
      }
      ++at;
    }
    return 0;
  }
  RUN(ASortHeedsTheOthers(disk.path));
  RUN(OthersTakeMemoryAtAnyMoment(disk.path));
  RUN(AnEarlyMergeLeavesRoomForTheInput(disk.path));
  RUN(ShortRunsFindABound(disk.path));
  RUN(AHeapWritesInTheMiddleOfABatch(disk.path));
  RUN(AHeapLetsGoOfLargePages(disk.path));
  RUN(FewRowsStayInMemory(disk.path));
  RUN(AllThatTheRowsKeepCounts(disk.path));
  RUN(NoRowsAndNoMemory(disk.path));
  RUN(LongTextsOfTheCaller(disk.path));
  RUN(LongRowsKeepTheirPlaces(disk.path));
  RUN(ManyColumnsAreNotWrittenOften(disk.path));
  RUN(AllContextsOrderARun(queries, disk.path));
  RUN(ATableOfTheRows(queries, disk.path));
  RUN(MoreMemoryNeverFails(queries, disk.path));
}
