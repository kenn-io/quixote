// SPDX-License-Identifier: MIT
// When a join reads its build side in the order of the file. That depends on the size of the row
// groups and, if the build side holds a join itself, on the keys.
#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "join.h"
#include "memory.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "scan.h"
#include "shared_subplan.h"
#include "test_platform.h"
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

using namespace quixote;

namespace {
constexpr int64_t kRows = 1024, kPage = 16;

// `id` is sorted, and `other` holds the same numbers scattered. The filter of a build side keeps one row
// of each page.
void Write(const Session& session, const std::string& path, uint32_t group_rows) {
  Schema schema;
  std::vector<std::vector<Cell>> columns(5);
  for (const char* name : {"id", "other", "zero", "kept", "part"}) schema.fields.push_back({name, Type::Int64, false, {}});
  for (int64_t i = 0; i < kRows; ++i) {
    int c = 0;
    for (const int64_t value : {i, i * 7 % kRows, int64_t{0}, int64_t{i % kPage == 5}, i % 4}) columns[c++].push_back(value);
  }
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns)})), path,
               {.row_group_rows = group_rows, .page_rows = kPage});
}

enum class Build { Scan, Join, RightSemiJoin };

// Joins all rows of the file to those that the filter keeps.
Query Joined(const Session& session, const std::string& path, Build shape, std::vector<std::string> keys = {"id"},
             JoinType type = JoinType::Inner) {
  const Schema numbers{{{"p", Type::Int64, false, {}}}, {}};
  const auto parts = session.FromTable(Table::FromBatches(numbers, {FixtureBatch(numbers, {{0, 1, 2, 3}})}));
  auto build = ScanParquet(session, path).Filter(Col("kept").Equal(Lit(int64_t{1})))
      .Select({Col("id"), Col("other"), Col("zero"), Col("zero").Cast(Type::Float64).Alias("real"), Col("part")});
  if (shape == Build::Join) build = build.Join(parts, {"part"}, {"p"});
  if (shape == Build::RightSemiJoin) build = parts.Join(build, {"p"}, {"part"}, JoinType::RightSemi);
  auto probe = ScanParquet(session, path).Select({Col("id").Alias("a"), Col("zero").Alias("b")});
  std::vector<std::string> left{"a", "b"};
  left.resize(keys.size());
  if (keys.back() == "real") probe = probe.Select({Col("a"), Col("b").Cast(Type::Float64).Alias("b")});
  return probe.Join(build, left, std::move(keys), type);
}

bool InOrder(const Query& join) { return detail::KeepsBuildOrder(*detail::QueryAccess::Data(join).input->join); }

void KeepsTheOrderWhereItPays(const Session& session, const std::string& small, const std::string& large) {
  for (const auto shape : {Build::Scan, Build::Join, Build::RightSemiJoin}) {
    CHECK(InOrder(Joined(session, small, shape)));
    CHECK(InOrder(Joined(session, small, shape, {"id", "zero"})));
    // One context would read a large row group for long, and those with later ones would wait.
    CHECK(!InOrder(Joined(session, large, shape)));
    // The contexts also wait for each other at a join on the build side. That pays only for a sorted
    // first key, and only if all keys are integers, because no others have an index without a hash table.
    const bool scan = shape == Build::Scan;
    CHECK(InOrder(Joined(session, small, shape, {"other"})) == scan);
    CHECK(InOrder(Joined(session, small, shape, {"other", "zero"})) == scan);
    CHECK(InOrder(Joined(session, small, shape, {"id", "real"})) == scan);
  }
}

// However the build side is read, the result has the rows that it should. They come in the order of the
// file. Those of a right semi join are rows of the build side.
void ReturnsTheRowsInOrder(const Session& session, const std::string& path) {
  std::vector<Cell> expected;
  int64_t sum = 0;
  for (int64_t i = 5; i < kRows; i += kPage) {
    expected.push_back(i);
    sum += i;
  }
  for (const auto shape : {Build::Scan, Build::Join, Build::RightSemiJoin}) {
    CHECK(Values(Joined(session, path, shape).Select({Col("a")}).Collect({.max_contexts = 4})) == expected);
    const auto semi = Joined(session, path, shape, {"id"}, JoinType::RightSemi);
    CHECK(Values(semi.Select({Col("id")}).Collect({.max_contexts = 4})) == expected);
    // Nobody sees the order below an aggregate, so here the rule decides how the build side is read.
    const auto sums = semi.Select({CountRows(), Col("id").Sum()}).Collect({.max_contexts = 4});
    CHECK(Values(sums) == (std::vector<Cell>{kRows / kPage}) && Values(sums, 1) == (std::vector<Cell>{sum}));
  }
}

// What a join promises where somebody sees the order: probe rows first, each with its build rows in the order of the file, and
// then build rows without a match. That holds for any number of threads. Every key is there twice, next to each other in `beside`
// and 9 row groups apart in `apart`. The build side holds a join itself. Each read of a page takes two changes of thread, and on a
// crowded machine each of these waits, so there are only as many pages as the order needs: more row groups than threads.
void TheVisibleOrderHoldsWithAnyThreads(const std::filesystem::path& dir) {
  constexpr int64_t kFacts = 900, kKeys = 360;  // The last 90 of the 450 keys have no probe row.
  const auto facts = (dir / "facts.parquet").string(), probes = (dir / "probes.parquet").string(), sizes = (dir / "parts.parquet").string();
  const auto key_of = [](bool beside, int64_t row) { return beside ? row / 2 : row * 7 % (kFacts / 2); };
  for (const size_t threads : {1, 4, 8}) {
    Session session(MakeTestRuntime({threads, 2, 512 << 20}), 256 << 20);
    WriteParquet(session.Sql("SELECT range AS row, range // 2 AS beside, range * 7 % 450 AS apart, range % 50 AS part, range % 10 AS kept FROM range(900)"), facts,
                 {.row_group_rows = 50, .page_rows = 50, .overwrite = true});
    WriteParquet(session.Sql("SELECT range AS p, range % 4 AS size FROM range(50)"), sizes, {.overwrite = true});
    WriteParquet(session.Sql("SELECT range AS u, range % 360 AS key FROM range(900)"), probes, {.row_group_rows = 100, .page_rows = 100, .overwrite = true});
    for (const bool beside : {true, false}) {
      for (const auto type : {JoinType::Inner, JoinType::Full, JoinType::RightSemi, JoinType::RightAnti}) {
        const bool right = type == JoinType::RightSemi || type == JoinType::RightAnti;
        std::vector<std::vector<Cell>> rows;  // u, row, size
        std::vector<int64_t> built;
        for (int64_t row = 0; row < kFacts; ++row) if (row % 10 < 2) built.push_back(row);
        for (int64_t u = 0; u < kFacts && !right; ++u) {
          const auto before = rows.size();
          for (const auto row : built) if (key_of(beside, row) == u % kKeys) rows.push_back({u, row, row % 50 % 4});
          if (rows.size() == before && type == JoinType::Full) rows.push_back({u, {}, {}});
        }
        for (const auto row : built)
          if (type != JoinType::Inner && (key_of(beside, row) < kKeys) == (type == JoinType::RightSemi)) rows.push_back({{}, row, row % 50 % 4});
        const auto check = [&](const Query& query, const std::vector<std::vector<Cell>>& expected) {
          const auto table = query.Collect();
          for (size_t column = right; column < 3; ++column) {
            std::vector<Cell> values;
            for (const auto& row : expected) values.push_back(row[column]);
            CHECK(Values(table, column - right) == values);
          }
        };
        const auto build = ScanParquet(session, facts).Filter(Col("kept").Less(Lit(int64_t{2}))).Join(ScanParquet(session, sizes), {"part"}, {"p"});
        auto query = ScanParquet(session, probes).Join(build, {"key"}, {beside ? "beside" : "apart"}, type);
        query = right ? query.Select({Col("row"), Col("size")}) : query.Select({Col("u"), Col("row"), Col("size")});
        check(query, rows);
        check(query.Limit(30), {rows.begin(), rows.begin() + 30});
        std::ranges::stable_sort(rows, {}, [](const auto& row) { return row[2].value_or(INT64_MAX); });
        check(query.Sort({{"size"}}), rows);
      }
    }
  }
}
// Custom ScanPlan that hands out prebuilt chunks (including skipped chunks and optional IO errors)
// in explicit per-context sequences so tests can deterministically deliver out-of-order ordinals
// and non-contiguous jumps to exercise placed build scans and Gathered ordinal tracking.
struct PlacedChunksScan final : detail::ScanPlan {
  struct Chunk {
    uint64_t ordinal = 0;
    uint64_t rows = 0;
    bool skipped = false;
    bool fail_io = false;
    std::optional<Batch> batch;
  };
  Schema fields;
  std::vector<std::vector<Chunk>> per_context;
  uint64_t total_rows = 0;

  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return total_rows; }

  struct State final : detail::ScanState {
    const PlacedChunksScan& plan;
    detail::ScanProjection proj;
    std::vector<size_t> pos;
    std::vector<std::optional<Batch>> held;
    std::vector<std::vector<detail::Column>> cols;
    std::vector<std::vector<detail::Column>> hydrated;

    State(const PlacedChunksScan& p, detail::ScanProjection pr, size_t contexts)
        : plan(p), proj(std::move(pr)), pos(contexts, 0), held(contexts), cols(contexts), hydrated(contexts) {}

    detail::ScanResult Next(detail::QueryState&, size_t ctx, uint64_t, detail::ScanWork&) override {
      if (ctx >= plan.per_context.size() || pos[ctx] >= plan.per_context[ctx].size())
        return {detail::ScanStatus::Finished, {}, 0};
      const auto& chunk = plan.per_context[ctx][pos[ctx]++];
      if (chunk.fail_io) throw EngineError(ErrorCode::IO, "injected placed build IO error");
      if (chunk.skipped) {
        detail::ScanResult r{detail::ScanStatus::Skipped, {}, chunk.rows};
        r.ordinal = chunk.ordinal;
        return r;
      }
      held[ctx].emplace(*chunk.batch);
      const auto all = detail::Columns(*held[ctx]);
      const auto& wanted = proj.filtering ? proj.filters : proj.outputs;
      cols[ctx].clear();
      if (wanted.empty()) cols[ctx].assign(all.begin(), all.end());
      else for (size_t idx : wanted) cols[ctx].push_back(all[idx]);
      detail::ScanResult r{detail::ScanStatus::Ready, cols[ctx], chunk.rows};
      r.ordinal = chunk.ordinal;
      return r;
    }

    std::optional<std::span<const detail::Column>> BorrowOutput(size_t, uint32_t) override { return std::nullopt; }

    detail::ScanOutput Hydrate(size_t ctx, uint32_t, std::span<const uint32_t>) override {
      const auto all = detail::Columns(*held[ctx]);
      hydrated[ctx].clear();
      if (proj.outputs.empty()) hydrated[ctx].assign(all.begin(), all.end());
      else for (size_t idx : proj.outputs) hydrated[ctx].push_back(all[idx]);
      return {hydrated[ctx], false};
    }
  };

  std::unique_ptr<detail::ScanState> Open(std::shared_ptr<detail::QueryBudget>, const detail::ScanProjection& proj,
                                          size_t contexts, std::span<const detail::ScanKeyFilter>) const override {
    return std::make_unique<State>(*this, proj, contexts);
  }
};

void PlacedBuildScanRestoresOrderAndWakes(const std::filesystem::path& dir) {
  const Schema build_schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}, {"keep", Type::Int64, false, {}}}, {}};
  const Schema probe_schema{{{"pk", Type::Int64, false, {}}}, {}};
  const auto make_build_batch = [&](int64_t start, int64_t count, bool dup_keys) {
    std::vector<Cell> ks, vs, keeps;
    for (int64_t i = 0; i < count; ++i) {
      const int64_t row = start + i;
      ks.push_back(dup_keys ? row / 2 : 100 + row);
      vs.push_back(row);
      keeps.push_back(int64_t{1});
    }
    return FixtureBatch(build_schema, {std::move(ks), std::move(vs), std::move(keeps)});
  };

  // 1. Out-of-order placed build batches restore exact visible build order for duplicate keys
  //    across INNER, FULL, RIGHT SEMI, and RIGHT ANTI joins.
  {
    auto scan = std::make_shared<PlacedChunksScan>();
    scan->fields = build_schema;
    scan->total_rows = 128;
    scan->per_context.resize(4);
    // Deliver chunks in reverse ordinal order across the 4 contexts (context 0 gets 96..127, context 3 gets 0..31).
    for (size_t c = 0; c < 4; ++c) {
      const uint64_t ord = static_cast<uint64_t>(3 - c) * 32;
      scan->per_context[c].push_back({ord, 32, false, false, make_build_batch(static_cast<int64_t>(ord), 32, true)});
    }
    auto runtime = MakeTestRuntime({4, 1, 512 << 20});
    Session session(runtime, 256 << 20);
    std::vector<Cell> pks;
    for (int64_t k = 0; k < 48; ++k) pks.push_back(k);  // Keys 48..63 unmatched on build side.
    const auto probe = session.FromTable(Table::FromBatches(probe_schema, {FixtureBatch(probe_schema, {pks})}));
    const auto build = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan));

    // INNER: probe keys 0..47, each matches 2 build rows in ascending `v` order: 0, 1, ..., 95.
    std::vector<Cell> expected_inner, expected_full, expected_rsemi, expected_ranti;
    for (int64_t i = 0; i < 96; ++i) {
      expected_inner.push_back(i);
      expected_full.push_back(i);
      expected_rsemi.push_back(i);
    }
    for (int64_t i = 96; i < 128; ++i) {
      expected_full.push_back(i);
      expected_ranti.push_back(i);
    }
    CHECK(Values(probe.Join(build, {"pk"}, {"k"}, JoinType::Inner).Select({Col("v")}).Collect({.max_contexts = 4})) == expected_inner);
    CHECK(Values(probe.Join(build, {"pk"}, {"k"}, JoinType::Full).Select({Col("v")}).Collect({.max_contexts = 4})) == expected_full);
    CHECK(Values(probe.Join(build, {"pk"}, {"k"}, JoinType::RightSemi).Select({Col("v")}).Collect({.max_contexts = 4})) == expected_rsemi);
    CHECK(Values(probe.Join(build, {"pk"}, {"k"}, JoinType::RightAnti).Select({Col("v")}).Collect({.max_contexts = 4})) == expected_ranti);
  }

  // 2. Consecutive integer keys (with no validity bitmap) arriving in reverse ordinal order
  //    exercise JoinState::UsePlacedSequence (without spill dir) and
  //    GraceJoin::SortStagedByOrdinal + UseStagedSequence (with spill dir).
  for (const bool with_spill : {false, true}) {
    auto ledger = std::make_shared<detail::MemoryLedger>();
    auto tmp_budget = std::make_shared<detail::QueryBudget>(ledger, 4 << 20);
    const auto make_non_null_seq_batch = [&](int64_t start, int64_t count) {
      std::vector<detail::Column> cols;
      for (int c = 0; c < 3; ++c) {
        auto buf = detail::MutableBuffer::Allocate(tmp_budget, static_cast<size_t>(count) * sizeof(int64_t));
        auto* out = reinterpret_cast<int64_t*>(buf.data());
        for (int64_t i = 0; i < count; ++i) {
          const int64_t row = start + i;
          out[i] = (c == 0) ? (100 + row) : (c == 1) ? (row * 10 + 3) : 1;
        }
        cols.push_back({std::move(buf).Freeze(), {}});
      }
      auto batch = detail::MakeBatch(tmp_budget, build_schema, static_cast<uint64_t>(count), cols);
      CHECK(detail::Columns(batch)[0].validity.size() == 0);
      return batch;
    };
    auto scan = std::make_shared<PlacedChunksScan>();
    scan->fields = build_schema;
    scan->total_rows = 128;
    scan->per_context.resize(4);
    for (size_t c = 0; c < 4; ++c) {
      const uint64_t ord = static_cast<uint64_t>(3 - c) * 32;
      scan->per_context[c].push_back({ord, 32, false, false, make_non_null_seq_batch(static_cast<int64_t>(ord), 32)});
    }
    RuntimeOptions opts{4, 1, 512 << 20};
    if (with_spill) opts.spill_directory = (dir / "spill-seq").string();
    auto runtime = MakeTestRuntime(opts);
    Session session(runtime, 256 << 20);
    // Probe a sparse subset spanning all four reversed chunks plus two unmatched keys.
    const std::vector<Cell> pks{99, 101, 131, 133, 165, 196, 227, 228};
    const auto probe = session.FromTable(Table::FromBatches(probe_schema, {FixtureBatch(probe_schema, {pks})}));
    const auto build = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan));
    // Group by pk so output is unordered (enabling placed build scans even with a spill dir)
    // and check exact per-key values and consecutive-sequence selection so any missing sort fails.
    const uint64_t seq_before = detail::PartLimits().consecutive_sequences.load(std::memory_order_relaxed);
    const auto grouped = probe.Join(build, {"pk"}, {"k"}, JoinType::Inner)
                             .GroupBy({Col("pk")}, {Col("v").Sum().Alias("sv")})
                             .Sort({{"pk"}})
                             .Collect({.max_contexts = 4});
    CHECK(detail::PartLimits().consecutive_sequences.load(std::memory_order_relaxed) == seq_before + 1);
    CHECK(Values(grouped, 0) == (std::vector<Cell>{101, 131, 133, 165, 196, 227}));
    CHECK(Values(grouped, 1) == (std::vector<Cell>{13, 313, 333, 653, 963, 1273}));
  }

  // 3. Filtered small batches in InvokeDirectUnordered: Gathered combines contiguous chunks
  //    (including across a skipped chunk) and flushes on a non-contiguous ordinal jump so an
  //    intervening chunk from another context is never overtaken.
  {
    auto scan = std::make_shared<PlacedChunksScan>();
    scan->fields = build_schema;
    scan->total_rows = 68;
    scan->per_context.resize(4);
    // Context 0 gets contiguous 0..4, 4..8, skipped 8..12, contiguous 12..16, then jumps to 64..68.
    // All rows share key 0 so output order exposes any mis-combined batch immediately.
    const auto make_same_key = [&](int64_t start, int64_t count) {
      std::vector<Cell> ks, vs, keeps;
      for (int64_t i = 0; i < count; ++i) {
        ks.push_back(int64_t{0});
        vs.push_back(start + i);
        keeps.push_back(int64_t{1});
      }
      return FixtureBatch(build_schema, {std::move(ks), std::move(vs), std::move(keeps)});
    };
    scan->per_context[0].push_back({0, 4, false, false, make_same_key(0, 4)});
    scan->per_context[0].push_back({4, 4, false, false, make_same_key(4, 4)});
    scan->per_context[0].push_back({8, 4, true, false, std::nullopt});
    scan->per_context[0].push_back({12, 4, false, false, make_same_key(12, 4)});
    // At this point gathered->wanted == 4, so 16..20 stays buffered in gathered when 64..68 arrives.
    scan->per_context[0].push_back({16, 4, false, false, make_same_key(16, 4)});
    scan->per_context[0].push_back({64, 4, false, false, make_same_key(64, 4)});
    // Context 1 gets 32..36, which lies between 16..20 and 64..68.
    scan->per_context[1].push_back({32, 4, false, false, make_same_key(32, 4)});

    auto runtime = MakeTestRuntime({4, 1, 512 << 20});
    Session session(runtime, 512 << 20);
    const auto probe = session.FromTable(Table::FromBatches(probe_schema, {FixtureBatch(probe_schema, {{int64_t{0}}})}));
    const auto build = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan))
                           .Filter(Col("keep").Equal(Lit(int64_t{1})))
                           .Select({Col("k"), Col("v")});
    const auto out = probe.Join(build, {"pk"}, {"k"}, JoinType::Inner).Select({Col("v")}).Collect({.max_contexts = 4});
    std::vector<Cell> expected{0, 1, 2, 3, 4, 5, 6, 7, 12, 13, 14, 15, 16, 17, 18, 19, 32, 33, 34, 35, 64, 65, 66, 67};
    CHECK(Values(out) == expected);
  }

  // 4. Unfiltered LeftSemi/LeftAnti joins run their build scan unordered without places,
  //    so each build batch is noted and released before build EOF.
  for (const auto type : {JoinType::LeftSemi, JoinType::LeftAnti}) {
    const Schema key_only{{{"k", Type::Int64, false, {}}}, {}};
    constexpr int64_t kChunks = 16, kPerChunk = 512;
    struct BudgetedKeysScan final : detail::ScanPlan {
      Schema fields;
      mutable std::atomic<int64_t> next_chunk{0};
      mutable std::atomic<bool> released_before_eof{false};
      const Schema& schema() const override { return fields; }
      std::optional<uint64_t> EstimatedRows() const override { return kChunks * kPerChunk; }
      struct State final : detail::ScanState {
        const BudgetedKeysScan& plan;
        std::shared_ptr<detail::QueryBudget> budget;
        std::vector<std::optional<Batch>> held;
        std::vector<std::vector<detail::Column>> cols;
        std::optional<detail::Buffer> first_chunk_buf;
        State(const BudgetedKeysScan& p, std::shared_ptr<detail::QueryBudget> b, size_t contexts)
            : plan(p), budget(std::move(b)), held(contexts), cols(contexts) {}
        detail::ScanResult Next(detail::QueryState&, size_t ctx, uint64_t, detail::ScanWork&) override {
          held[ctx].reset();  // Release previous chunk so only the join retains it.
          const int64_t idx = plan.next_chunk.fetch_add(1, std::memory_order_relaxed);
          if (idx >= kChunks) return {detail::ScanStatus::Finished, {}, 0};
          if (first_chunk_buf && !first_chunk_buf->shared())
            plan.released_before_eof.store(true, std::memory_order_release);
          const int64_t start = (kChunks - 1 - idx) * kPerChunk;
          auto buf = detail::MutableBuffer::Allocate(budget, static_cast<size_t>(kPerChunk) * sizeof(int64_t));
          auto* out = reinterpret_cast<int64_t*>(buf.data());
          for (int64_t j = 0; j < kPerChunk; ++j) out[j] = start + j;
          auto frozen = std::move(buf).Freeze();
          if (idx == 0) first_chunk_buf = frozen;
          detail::Column col{std::move(frozen), {}};
          held[ctx].emplace(detail::MakeBatch(budget, plan.fields, kPerChunk, {&col, 1}));
          cols[ctx].assign(detail::Columns(*held[ctx]).begin(), detail::Columns(*held[ctx]).end());
          detail::ScanResult r{detail::ScanStatus::Ready, cols[ctx], kPerChunk};
          r.ordinal = static_cast<uint64_t>(start);
          return r;
        }
        std::optional<std::span<const detail::Column>> BorrowOutput(size_t, uint32_t) override { return std::nullopt; }
        detail::ScanOutput Hydrate(size_t ctx, uint32_t, std::span<const uint32_t>) override { return {cols[ctx], false}; }
      };
      std::unique_ptr<detail::ScanState> Open(std::shared_ptr<detail::QueryBudget> budget, const detail::ScanProjection&,
                                              size_t contexts, std::span<const detail::ScanKeyFilter>) const override {
        return std::make_unique<State>(*this, std::move(budget), contexts);
      }
    };
    auto scan = std::make_shared<BudgetedKeysScan>();
    scan->fields = key_only;
    auto [runtime, order] = ChosenOrder::Make({4, 1, 64 << 20});
    order->Seed(11);
    Session session(runtime, 16 << 20);
    std::vector<Cell> pks;
    for (int64_t k = 0; k < 200; ++k) pks.push_back(k * 40);
    pks.push_back(kChunks * kPerChunk + 10);  // Unmatched probe key.
    const auto probe = session.FromTable(Table::FromBatches(probe_schema, {FixtureBatch(probe_schema, {pks})}));
    const auto build = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan));
    const auto query = probe.Join(build, {"pk"}, {"k"}, type).Select({CountRows()});
    auto stream = query.Stream({.max_contexts = 4});
    std::vector<Batch> batches;
    for (;;) {
      order->RunAll();
      CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
      auto batch = stream.Next();
      if (!batch) break;
      batches.push_back(std::move(*batch));
    }
    order->RunAll();
    const auto table = Table::FromBatches(stream.schema(), std::move(batches));
    CHECK(scan->released_before_eof.load(std::memory_order_acquire));
    CHECK(Values(table) == (std::vector<Cell>{int64_t{type == JoinType::LeftSemi ? 200 : 1}}));
  }

  // 5. Wake discipline with ChosenOrder + OneMoreWake on filtered Parquet build scan,
  //    both in-memory (JoinState) and spill-enabled (GraceJoin burst ingest).
  {
    const auto build_path = (dir / "wake_build.parquet").string();
    const auto probe_path = (dir / "wake_probe.parquet").string();
    {
      auto setup_rt = MakeTestRuntime({2, 1, 256 << 20});
      Session setup(setup_rt, 128 << 20);
      WriteParquet(setup.Sql("SELECT range AS k, range % 7 AS keep, range * 2 AS v FROM range(1200)"), build_path,
                   {.row_group_rows = 100, .page_rows = 50, .overwrite = true});
      WriteParquet(setup.Sql("SELECT range % 1200 AS pk FROM range(600)"), probe_path,
                   {.row_group_rows = 150, .page_rows = 50, .overwrite = true});
    }
    for (const bool with_spill : {false, true}) {
      RuntimeOptions opts{4, 1, 512 << 20};
      if (with_spill) opts.spill_directory = (dir / "spill-wake").string();
      auto [runtime, order] = ChosenOrder::Make(opts);
      Session session(runtime, 256 << 20);
      const auto build = ScanParquet(session, build_path).Filter(Col("keep").Less(Lit(int64_t{3}))).Select({Col("k"), Col("v")});
      const auto query = ScanParquet(session, probe_path)
                             .Join(build, {"pk"}, {"k"}, JoinType::Inner)
                             .Select({CountRows(), Col("v").Sum()});
      for (uint64_t seed = 0; seed < 10; ++seed) {
        order->Seed(seed);
        CHECK(order->RunForASlowCaller(session, query, 256 << 20) == 1);
      }
    }
  }

  // 6. Build-side IO error mid-scan propagates cleanly and leaves zero working memory live.
  {
    auto scan = std::make_shared<PlacedChunksScan>();
    scan->fields = build_schema;
    scan->total_rows = 128;
    scan->per_context.resize(4);
    scan->per_context[0].push_back({96, 32, false, false, make_build_batch(96, 32, false)});
    scan->per_context[1].push_back({64, 32, false, true, std::nullopt});
    scan->per_context[2].push_back({32, 32, false, false, make_build_batch(32, 32, false)});
    scan->per_context[3].push_back({0, 32, false, false, make_build_batch(0, 32, false)});
    auto runtime = MakeTestRuntime({4, 1, 256 << 20});
    Session session(runtime, 128 << 20);
    const auto probe = session.FromTable(Table::FromBatches(probe_schema, {FixtureBatch(probe_schema, {{int64_t{100}}})}));
    const auto build = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan));
    bool saw_io = false;
    try {
      (void)probe.Join(build, {"pk"}, {"k"}, JoinType::Inner).Select({Col("v")}).Collect({.max_contexts = 4});
    } catch (const EngineError& e) {
      saw_io = (e.code() == ErrorCode::IO);
    }
    CHECK(saw_io);
    CHECK(runtime->stats().working_live_bytes == 0);
  }
}
}

int main() {
  const auto dir = MakeTestDirectory("quixote-build-order");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 512 << 20);
  const auto small = (dir / "small.parquet").string(), large = (dir / "large.parquet").string();
  Write(session, small, 32);
  Write(session, large, 128);
  const uint64_t limit = detail::OrderedBuildGroupRows().exchange(64);
  KeepsTheOrderWhereItPays(session, small, large);
  for (const auto& path : {small, large}) ReturnsTheRowsInOrder(session, path);
  detail::OrderedBuildGroupRows() = limit;
  TheVisibleOrderHoldsWithAnyThreads(dir);
  PlacedBuildScanRestoresOrderAndWakes(dir);
  // PyArrow puts 1,048,576 rows in a row group unless told otherwise, and DuckDB 122,880.
  CHECK(limit < 1 << 20 && limit > 130'000);
}
