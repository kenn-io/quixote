// SPDX-License-Identifier: MIT
// ScanVortex through the real pipeline: ordered output across granules and
// files, column selection, filters, repeatability, cancellation and budgets.
#include "quixote/vortex.h"
#include "vortex/scan_plan.h"
#include "vortex/file_sink.h"
#include "query.h"
#include "pipeline.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "vortex_fixture.h"
#include <iostream>
#include <thread>

namespace {
using namespace quixote;
using namespace vortex_test;
namespace vx = quixote::detail::vortex;

void Write(const Query& query, const std::string& path) {
  const auto shared = vx::SharedSession({});
  const auto& session = *shared;
  vx::FileSink sink(session, path, query.schema());
  const auto table = query.Collect();
  for (const auto& batch : table.batches()) sink.Push(batch);
  sink.Close();
}

// A scan with an explicit granule size, built like ScanVortex.
Query Scan(const Session& session, std::vector<std::string> paths, uint64_t granule_rows,
           std::optional<std::vector<std::string>> columns = std::nullopt) {
  auto plan = vx::MakeVortexScan(std::move(paths), std::move(columns), granule_rows);
  return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(std::move(plan)));
}

std::vector<Cell> Range(int64_t begin, int64_t end) {
  std::vector<Cell> out;
  for (int64_t i = begin; i < end; ++i) out.push_back(i);
  return out;
}

void ForContexts(const std::function<void(ExecutionOptions)>& body) {
  for (std::size_t contexts : {std::size_t{1}, std::size_t{4}}) body({.max_contexts = contexts});
}

void OrderedEqualsSource(const Session& s, const TempDir& dir) {
  const auto path = dir.File("ordered.vortex");
  Write(Ids(s, 20000).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("text")}), path);
  ForContexts([&](ExecutionOptions options) {
    const auto table = Scan(s, {path}, 1000).Collect(options);
    CHECK(Int64s(table, 0) == Range(0, 20000));
    const auto text = Strings(table, 1);
    CHECK(text[0] == std::optional<std::string>{"0"} && text[19999] == std::optional<std::string>{"19999"});
  });
}

void GranuleBoundaries(const Session& s, const TempDir& dir) {
  const auto path = dir.File("granules.vortex");
  Write(Ids(s, 10001), path);
  for (uint64_t granule : {uint64_t{1}, uint64_t{7}, uint64_t{4096}, uint64_t{1000000}}) {
    if (granule == 1) {  // One row per granule; keep the file small.
      const auto small = dir.File("granules-small.vortex");
      Write(Ids(s, 37), small);
      ForContexts([&](ExecutionOptions options) {
        CHECK(Int64s(Scan(s, {small}, granule).Collect(options), 0) == Range(0, 37));
      });
      continue;
    }
    ForContexts([&](ExecutionOptions options) {
      CHECK(Int64s(Scan(s, {path}, granule).Collect(options), 0) == Range(0, 10001));
    });
  }
}

void BatchesLargerThanMaxRows(const Session& s, const TempDir& dir) {
  // The pipeline asks for at most 32768 rows per call; one granule holds more.
  const auto path = dir.File("large-batches.vortex");
  Write(Ids(s, 100000), path);
  ForContexts([&](ExecutionOptions options) {
    CHECK(Int64s(Scan(s, {path}, 100000).Collect(options), 0) == Range(0, 100000));
  });
}

void EmptyFilesInList(const Session& s, const TempDir& dir) {
  std::vector<std::string> paths;
  int64_t next = 0;
  for (int64_t rows : {0, 5, 0, 3, 0}) {
    paths.push_back(dir.File("part" + std::to_string(paths.size()) + ".vortex"));
    Write(Ids(s, rows, next), paths.back());
    next += rows;
  }
  ForContexts([&](ExecutionOptions options) {
    CHECK(Int64s(ScanVortex(s, paths).Collect(options), 0) == Range(0, 8));
    auto stream = Scan(s, paths, 2).Stream(options);
    std::vector<Cell> streamed;
    while (auto batch = stream.Next()) {
      auto part = Int64s(Table::FromBatches(batch->schema(), {*batch}), 0);
      streamed.insert(streamed.end(), part.begin(), part.end());
    }
    CHECK(streamed == Range(0, 8));
  });
}

void MultiFileTypeMismatch(const Session& s, const TempDir& dir) {
  const auto a = dir.File("mismatch-a.vortex"), b = dir.File("mismatch-b.vortex");
  Write(Ids(s, 3).Select({Col("id").Alias("x")}), a);
  Write(Ids(s, 3).Select({Col("id").Cast(Type::Float64).Alias("x")}), b);
  ExpectThrows([&] { (void)ScanVortex(s, std::vector<std::string>{a, b}); }, ErrorCode::Invalid,
               "incompatible Vortex type for column x in '" + b + "'");
}

void AllColumnsRequireTheSameColumnSet(const Session& s, const TempDir& dir) {
  const auto a = dir.File("set-a.vortex"), ab = dir.File("set-ab.vortex");
  Write(Ids(s, 2).Select({Col("id").Alias("a")}), a);
  Write(Ids(s, 2).Select({Col("id").Alias("a"), Col("id").Alias("b")}), ab);
  ExpectThrows([&] { (void)ScanVortex(s, std::vector<std::string>{a, ab}); }, ErrorCode::Invalid,
               "unexpected Vortex column: b");
  const auto selected = ScanVortex(s, std::vector<std::string>{a, ab}, std::vector<std::string>{"a"});
  CHECK(Int64s(selected.Collect(), 0) == (std::vector<Cell>{0, 1, 0, 1}));
}

void MissingColumnAndFile(const Session& s, const TempDir& dir) {
  const auto path = dir.File("columns.vortex");
  Write(Ids(s, 3), path);
  ExpectThrows([&] { (void)ScanVortex(s, path, std::vector<std::string>{"nope"}); }, ErrorCode::Invalid,
               "unknown Vortex column: nope");
  ExpectThrows([&] { (void)ScanVortex(s, path, std::vector<std::string>{"id", "id"}); }, ErrorCode::Invalid,
               "duplicate Vortex column: id");
  ExpectThrows([&] { (void)ScanVortex(s, dir.File("absent.vortex")); }, ErrorCode::IO, "absent.vortex");
  ExpectThrows([&] { (void)ScanVortex(s, std::vector<std::string>{}); }, ErrorCode::Invalid,
               "ScanVortex requires at least one path");
}

void PathsAreLiteral(const Session& s, const TempDir& dir) {
  std::filesystem::create_directories(dir.path() / "sub");
  const auto path = dir.File("literal.vortex");
  Write(Ids(s, 3), path);
  // Vortex treats paths as glob patterns; Quixote passes a normalized path.
  const auto dotted = (dir.path() / "sub" / ".." / "literal.vortex").string();
  CHECK(Int64s(ScanVortex(s, dotted).Collect(), 0) == Range(0, 3));
  ExpectThrows([&] { (void)ScanVortex(s, dir.File("lit*.vortex")); }, ErrorCode::NotImplemented,
               "glob characters");

  // ".." after a symlink resolves from the link's target, as the OS does.
  std::filesystem::create_directories(dir.path() / "target" / "inner");
  Write(Ids(s, 1, 100), dir.File("target/data.vortex"));
  Write(Ids(s, 1, 200), dir.File("data.vortex"));
  std::filesystem::create_directory_symlink(dir.path() / "target" / "inner", dir.path() / "shortcut");
  CHECK(Int64s(ScanVortex(s, dir.File("shortcut/../data.vortex")).Collect(), 0) == (std::vector<Cell>{100}));

  // A relative path inside a directory whose name is a glob must not match a sibling.
  std::filesystem::create_directories(dir.path() / "group[12]");
  std::filesystem::create_directories(dir.path() / "group1");
  Write(Ids(s, 1, 300), dir.File("group[12]/some.vortex"));
  Write(Ids(s, 1, 400), dir.File("group1/some.vortex"));
  const auto previous = std::filesystem::current_path();
  std::filesystem::current_path(dir.path() / "group[12]");
  struct Restore { std::filesystem::path path; ~Restore() { std::filesystem::current_path(path); } } restore{previous};
  ExpectThrows([&] { (void)ScanVortex(s, "some.vortex"); }, ErrorCode::NotImplemented, "glob characters");
}

void CountRowsWithoutColumns(const Session& s, const TempDir& dir) {
  const auto path = dir.File("count.vortex");
  Write(Ids(s, 12345), path);
  const auto query = ScanVortex(s, path, std::vector<std::string>{});
  CHECK(query.schema().fields.empty());
  ForContexts([&](ExecutionOptions options) {
    const auto table = query.Select({quixote::CountRows().Alias("n")}).Collect(options);
    CHECK(Int64s(table, 0) == (std::vector<Cell>{12345}));
  });
}

void FilterAndProject(const Session& s, const TempDir& dir) {
  const auto path = dir.File("filter.vortex");
  Write(Ids(s, 2000).Select({Col("id"), Col("id").Multiply(Lit(int64_t{3})).Alias("y")}), path);
  ForContexts([&](ExecutionOptions options) {
    const auto table = Scan(s, {path}, 300, std::vector<std::string>{"y", "id"})
                           .Filter(Col("id").Less(Lit(int64_t{512})))
                           .Select({Col("y")})
                           .Collect(options);
    std::vector<Cell> expected;
    for (int64_t i = 0; i < 512; ++i) expected.push_back(3 * i);
    CHECK(Int64s(table, 0) == expected);
  });
}

void Repeatable(const Session& s, const TempDir& dir) {
  const auto path = dir.File("repeat.vortex");
  Write(Ids(s, 5000), path);
  const auto query = Scan(s, {path}, 700);
  CHECK(Int64s(query.Collect({.max_contexts = 4}), 0) == Range(0, 5000));
  CHECK(Int64s(query.Collect({.max_contexts = 4}), 0) == Range(0, 5000));
}

void CancelDuringPull(const TempDir& dir) {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  const auto path = dir.File("cancel.vortex");
  {
    Session writer(runtime, 32 << 20);
    Write(Ids(writer, 200000), path);
  }
  Session session(runtime, 32 << 20);
  auto stream = Scan(session, {path}, 4096).Stream({.max_contexts = 2});
  CHECK(stream.Next().has_value());
  session.Cancel();
  bool cancelled = false;
  try {
    while (stream.Next()) {}
  } catch (const EngineError& e) {
    cancelled = e.code() == ErrorCode::Cancelled;
  }
  CHECK(cancelled);
  stream.Close();
  // Accepted pulls drained and every scan allocation was returned.
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

void SmallBudgetFailsCleanly(const TempDir& dir) {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session writer(runtime, 32 << 20);
  const auto path = dir.File("budget.vortex");
  Write(Ids(writer, 100000).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("text")}), path);
  Session tight(runtime, 64 << 10);
  ExpectThrows([&] { (void)Scan(tight, {path}, 100000).Collect(); }, ErrorCode::ResourceLimit);
  // A filter reads Vortex's buffers without copying them; they count against
  // the budget while held, even when no row passes. Eight columns of 65,536
  // rows hold 4 MiB; the filter itself needs far less than the 1 MiB budget.
  const auto wide = dir.File("budget_wide.vortex");
  std::vector<Expr> columns{Col("id")};
  for (int i = 1; i < 8; ++i) columns.push_back(Col("id").Alias("c" + std::to_string(i)));
  Write(Ids(writer, 65536).Select(columns), wide);
  Session filtered(runtime, 1 << 20);
  ExpectThrows([&] { (void)Scan(filtered, {wide}, 65536).Filter(Col("id").Less(Lit(int64_t{-1}))).Collect(); },
               ErrorCode::ResourceLimit);
  CHECK(runtime->stats().working_live_bytes == 0);
}

void RetainedBatchDoesNotBlock(const TempDir& dir) {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 8 << 20);
  const auto path = dir.File("retain.vortex");
  Write(Ids(session, 60000), path);
  auto stream = Scan(session, {path}, 8192).Stream({.max_contexts = 1});
  auto first = stream.Next();
  CHECK(first.has_value());
  uint64_t rows = first->num_rows();
  while (auto batch = stream.Next()) rows += batch->num_rows();
  CHECK(rows == 60000);
}

// When a filter discards every row of batch 1, State::Next must release the
// previous filter and output column views before copying batch 2 so a budget
// that fits one batch (plus temporary work) but not two still succeeds.
void FilteredEmptyBatchesReleasePreviousViews(const TempDir& dir) {
  auto setup_rt = MakeTestRuntime({2, 1, 64 << 20});
  Session setup(setup_rt, 32 << 20);
  const auto path = dir.File("empty_filter.vortex");
  // 2 granules of 65,536 rows of Int64 = ~512 KiB per granule; 2 simultaneous
  // granules (~1 MiB) + overhead would exceed a 900 KiB budget.
  Write(Ids(setup, 131072), path);
  auto tight_rt = MakeTestRuntime({1, 1, 64 << 20});
  Session tight(tight_rt, 900 << 10);
  auto result = Scan(tight, {path}, 65536).Filter(Col("id").Less(Lit(int64_t{-1}))).Collect({.max_contexts = 1});
  CHECK(result.num_rows() == 0);
  CHECK(tight_rt->stats().working_live_bytes == 0);
}

void FetchPositionsDirectAndMultiFile(const Session& session, const TempDir& dir) {
  const auto f0 = dir.File("fetch_0.vortex");
  const auto f_empty = dir.File("fetch_empty.vortex");
  const auto f2 = dir.File("fetch_2.vortex");
  Write(Ids(session, 500, 0).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("txt")}), f0);
  Write(Ids(session, 0, 0).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("txt")}), f_empty);
  Write(Ids(session, 500, 500).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("txt")}), f2);

  auto plan = detail::vortex::MakeVortexScan({f0, f_empty, f2}, std::nullopt, 200);
  CHECK(plan->CanFetchPositions());
  CHECK(!plan->IsPositionFetch());
  CHECK(plan->EstimatedRows() == std::optional<uint64_t>{1000});

  auto make_pos = [](std::initializer_list<uint64_t> vals) {
    auto v = std::make_shared<std::pmr::vector<uint64_t>>(vals.begin(), vals.end());
    return std::shared_ptr<const std::pmr::vector<uint64_t>>(std::move(v));
  };

  // Validation errors: null, duplicate, decreasing, out of range.
  ExpectThrows([&] { (void)plan->FetchPositions({}); }, ErrorCode::Invalid);
  ExpectThrows([&] { (void)plan->FetchPositions(make_pos({5, 5})); }, ErrorCode::Invalid);
  ExpectThrows([&] { (void)plan->FetchPositions(make_pos({10, 9})); }, ErrorCode::Invalid);
  ExpectThrows([&] { (void)plan->FetchPositions(make_pos({1000})); }, ErrorCode::Invalid);

  // Empty position list delivers 0 rows cleanly.
  {
    auto empty_fetch = plan->FetchPositions(make_pos({}));
    CHECK(empty_fetch && empty_fetch->IsPositionFetch() && !empty_fetch->CanFetchPositions());
    CHECK(empty_fetch->EstimatedRows() == std::optional<uint64_t>{0});
    auto tbl = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(empty_fetch)).Collect();
    CHECK(tbl.num_rows() == 0);
  }

  // Span file 0, skip empty middle file, span file 2; test 1 and 4 contexts.
  {
    auto requested = make_pos({0, 1, 499, 500, 750, 999});
    auto fetch = plan->FetchPositions(requested);
    CHECK(fetch && fetch->IsPositionFetch() && !fetch->CanFetchPositions());
    CHECK(fetch->EstimatedRows() == std::optional<uint64_t>{6});
    for (std::size_t ctx : {std::size_t{1}, std::size_t{4}}) {
      auto tbl = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(fetch))
                     .Collect({.max_contexts = ctx});
      CHECK(Int64s(tbl, 0) == (std::vector<Cell>{0, 1, 499, 500, 750, 999}));
    }
  }

  // Positions hitting only file 2 (file 0 skipped completely) and count-only projection.
  {
    auto requested = make_pos({500, 600, 999});
    auto fetch = plan->FetchPositions(requested);
    auto tbl = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(fetch)).Collect();
    CHECK(Int64s(tbl, 0) == (std::vector<Cell>{500, 600, 999}));
    auto cnt = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(fetch))
                   .Select({CountRows().Alias("n")})
                   .Collect();
    CHECK(Int64s(cnt, 0) == (std::vector<Cell>{3}));
  }
}

void LateMaterializedTopK(const Session& session, const TempDir& dir) {
  // 3 files totaling 12,000 rows so K = 10..50 satisfies K <= total / 64 (187).
  // Key `k` has heavy ties spanning all 3 files and periodic NULLs.
  const auto f0 = dir.File("late_0.vortex");
  const auto f1 = dir.File("late_1.vortex");
  const auto f2 = dir.File("late_2.vortex");
  auto make_part = [&](uint64_t rows, int64_t offset) {
    return Ids(session, rows, offset).Select({
        NullEveryTenth(Col("id").Modulo(Lit(int64_t{17})), Type::Int64).Alias("k"),
        NullEveryTenth(Col("id").Modulo(Lit(int64_t{5})), Type::Int64).Alias("k2"),
        Col("id"),
        Col("id").Cast(Type::Utf8).Alias("payload"),
        Col("id").Cast(Type::Decimal128(12, 2)).Alias("amt"),
    });
  };
  Write(make_part(4000, 0), f0);
  Write(make_part(4000, 4000), f1);
  Write(make_part(4000, 8000), f2);

  const std::vector<std::string> files{f0, f1, f2};
  const Table eager_table = ScanVortex(session, files).Collect();

  auto has_ops = [](const std::optional<QueryProfile>& prof, bool want_late) {
    CHECK(prof.has_value());
    bool has_fetch = false, has_gather = false;
    for (const auto& op : prof->operators) {
      if (op.name == "Fetch") has_fetch = true;
      if (op.name == "RankGather") has_gather = true;
    }
    CHECK(has_fetch == want_late);
    CHECK(has_gather == want_late);
  };

  auto check_case = [&](std::vector<SortKey> order, uint64_t limit, uint64_t offset,
                        std::optional<Expr> filter, bool expect_late) {
    auto eager_q = session.FromTable(eager_table);
    auto vx_q = ScanVortex(session, files);
    if (filter) {
      eager_q = eager_q.Filter(*filter);
      vx_q = vx_q.Filter(*filter);
    }
    const Table expected = eager_q.Sort(order).Limit(limit, offset).Collect();
    // `id` is unique, so its order is the result's row order.
    const std::size_t id_col = 2;
    CHECK(expected.schema().fields[id_col].name == "id");
    const auto expected_ids = Int64s(expected, id_col);
    for (std::size_t ctx : {std::size_t{1}, std::size_t{4}}) {
      auto collected = vx_q.Sort(order).Limit(limit, offset).Collect({.max_contexts = ctx, .profile = true});
      has_ops(collected.profile(), expect_late);
      CHECK(SameRows(session.FromTable(collected), session.FromTable(expected)));
      CHECK(Int64s(collected, id_col) == expected_ids);

      auto stream = vx_q.Sort(order).Limit(limit, offset).Stream({.max_contexts = ctx, .profile = true});
      std::vector<Batch> batches;
      while (auto b = stream.Next()) batches.push_back(std::move(*b));
      has_ops(stream.profile(), expect_late);
      auto streamed = Table::FromBatches(expected.schema(), std::move(batches));
      CHECK(SameRows(session.FromTable(streamed), session.FromTable(expected)));
      CHECK(Int64s(streamed, id_col) == expected_ids);
    }
  };

  // Single-key DESC/ASC, nulls last/first, multi-key ties across files, OFFSET, filter.
  check_case({{"k", true, false}}, 20, 0, std::nullopt, true);
  check_case({{"k", false, true}}, 25, 7, std::nullopt, true);
  check_case({{"k", true, false}, {"k2", false, true}}, 30, 5, std::nullopt, true);
  // Rank order opposite to source order within each tied `k`.
  check_case({{"k", true, false}, {"id", true}}, 40, 0, std::nullopt, true);
  check_case({{"k", true, false}}, 15, 0, Col("id").Greater(Lit(int64_t{3500})), true);
  // Filter removing all rows: still rewrites and returns 0 rows cleanly.
  check_case({{"k", true, false}}, 10, 0, Col("id").Less(Lit(int64_t{0})), true);
  // Declined: K > total / 64 (12000 / 64 = 187).
  check_case({{"k", true, false}}, 250, 0, std::nullopt, false);
  // Declined: no saved column when all physical columns are sort keys.
  {
    auto q = ScanVortex(session, files, std::vector<std::string>{"k", "id"}).Sort({{"k", true}, {"id"}}).Limit(10);
    auto tbl = q.Collect({.profile = true});
    has_ops(tbl.profile(), false);
  }
}
}  // namespace

int main() {
  auto runtime = MakeTestRuntime({4, 2, 512 << 20});
  Session session(runtime, 256 << 20);
  TempDir dir;
  OrderedEqualsSource(session, dir);
  GranuleBoundaries(session, dir);
  BatchesLargerThanMaxRows(session, dir);
  EmptyFilesInList(session, dir);
  MultiFileTypeMismatch(session, dir);
  AllColumnsRequireTheSameColumnSet(session, dir);
  MissingColumnAndFile(session, dir);
  PathsAreLiteral(session, dir);
  CountRowsWithoutColumns(session, dir);
  FilterAndProject(session, dir);
  Repeatable(session, dir);
  CancelDuringPull(dir);
  SmallBudgetFailsCleanly(dir);
  RetainedBatchDoesNotBlock(dir);
  FilteredEmptyBatchesReleasePreviousViews(dir);
  FetchPositionsDirectAndMultiFile(session, dir);
  LateMaterializedTopK(session, dir);
  std::cout << "vortex scan tests passed\n";
}
