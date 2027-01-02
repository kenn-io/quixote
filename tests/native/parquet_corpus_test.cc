// SPDX-License-Identifier: MIT
#include "quixote/parquet.h"
#include "quixote/error.h"
#include "array_fixture.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "parquet/file.h"
#include "parquet/file_metadata.h"
#include "parquet/page.h"
#include "parquet/column.h"
#include <atomic>
#include <random>
#include <thread>
#include "utf8.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"
#include "pipeline.h"
#include "query.h"
#include "grouping.h"
#include <filesystem>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdlib.h>
#include "test_platform.h"

namespace {
std::vector<quixote::detail::parquet_scan::ColumnRange> Chunks(
    const quixote::detail::parquet_scan::FileMetadata& file, size_t group) {
  std::vector<quixote::detail::parquet_scan::ColumnRange> chunks;
  for (size_t c = 0; c < file.schema.fields.size(); ++c) chunks.push_back(file.groups.at(group).Column(c));
  return chunks;
}

// Cancellation arrives after the first blocking read or available cached prefix.
class CancelAfterReadFile final : public quixote::detail::parquet_scan::File {
 public:
  CancelAfterReadFile(const std::string& path, quixote::Session& session, bool cached)
      : file_(quixote::detail::parquet_scan::OpenFile(path)), session_(session) {
    if (cached) {
      cached_.resize(file_->size());
      file_->Read(0, cached_);
    }
  }
  int64_t size() const override { return file_->size(); }
  bool CanReadAvailable() const noexcept override { return !cached_.empty(); }
  std::size_t ReadAvailable(int64_t offset, std::span<std::byte> bytes) const override {
    if (cached_.empty()) return 0;
    CHECK(offset >= 0 && offset <= cached_.size() && bytes.size() <= cached_.size() - offset);
    std::memcpy(bytes.data(), cached_.data() + offset, bytes.size());
    if (armed && ++reads == 1) session_.Cancel();
    return bytes.size();
  }
  void Read(int64_t offset, std::span<std::byte> bytes) const override {
    file_->Read(offset, bytes);
    if (armed && ++reads == 1) session_.Cancel();
  }
  bool armed = false;
  mutable std::atomic<int> reads{0};
 private:
  std::shared_ptr<quixote::detail::parquet_scan::File> file_;
  quixote::Session& session_;
  std::vector<std::byte> cached_;
};

void CancelBetweenColumnReads(const std::string& path,
                             const std::vector<std::vector<Cell>>& expected) {
  using namespace quixote;
  using namespace quixote::detail;
  for (bool cached : {false, true}) for (bool streaming : {false, true}) {
    auto runtime = MakeTestRuntime({1, 1, 8 << 20});
    Session session(runtime, 2 << 20);
    auto file = std::make_shared<CancelAfterReadFile>(path, session, cached);
    auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
    auto query = QueryAccess::Make(session, std::make_shared<Input>(plan));
    file->armed = true;
    bool cancelled = false;
    try {
      if (streaming) { auto stream = query.Stream({{}, 1}); (void)stream.Next(); }
      else (void)query.Collect({{}, 1});
    } catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
    CHECK(cancelled);
    CHECK(file->reads == 1);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    file->armed = false;
    auto retry = query.Collect({{}, 1});
    for (std::size_t c = 0; c < expected.size(); ++c) CHECK(Values(retry, c) == expected[c]);
  }
}

using namespace quixote;
using namespace quixote::detail;
using namespace parquet_scan;

struct CountingFile : VectoredFile {
  std::shared_ptr<File> source;
  mutable std::vector<std::pair<int64_t, size_t>> reads;
  mutable size_t pairs = 0;
  int64_t size() const override { return source->size(); }
  bool partial = false;
  std::function<void(int64_t)> on_pair;
  bool CanReadAvailable() const noexcept override { return partial; }
  size_t ReadAvailable(int64_t pos, std::span<std::byte> bytes) const override {
    if (bytes.size() <= PageInput::kLookahead) return 0;
    // Linux can satisfy the rest of the cached filesystem page before
    // the outstanding body read moves to an I/O worker.
    source->Read(pos, bytes.first(1024));
    return 1024;
  }
  void Read(int64_t pos, std::span<std::byte> bytes) const override {
    reads.emplace_back(pos, bytes.size());
    source->Read(pos, bytes);
    std::this_thread::sleep_for(std::chrono::microseconds(100));
  }
  void ReadPair(int64_t pos, std::span<std::byte> a, size_t gap,
                std::span<std::byte> b) const override {
    ++pairs;
    if (on_pair) on_pair(pos + static_cast<int64_t>(a.size() + gap));
    reads.emplace_back(pos, a.size() + gap + b.size());
    dynamic_cast<const VectoredFile&>(*source).ReadPair(pos, a, gap, b);
  }
};

void DictionaryPayloadFilterProfile(const std::filesystem::path& path) {
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 2 << 20);
  auto input = ScanParquet(session, path.string());
  auto result = input.Filter(Col("p").Less(Lit(int64_t{2})))
      .Select({Col("a").Add(Col("b")).Sum()}).Collect({.profile = true});
  CHECK(Values(result) == (std::vector<Cell>{40}));
  const auto profile = result.profile();
  auto filter = std::ranges::find(profile->operators, "Filter", &OperatorProfile::name);
  CHECK(filter != profile->operators.end() && filter->rows_in == 4 && filter->rows_out == 2);
  CHECK(filter->wall_ns > 0 && filter->cpu_ns > 0);
  // Decoding the dictionary payload requires a selection vector for the survivors.
  CHECK(filter->peak_working_bytes > 0);
  CHECK(filter->parent_id);
  const auto& sum = profile->operators.at(*filter->parent_id);
  CHECK(sum.name == "GroupBy" && sum.rows_in == 2 && sum.rows_out == 1);

  // The predicate column has no statistics. Finding no match scans its values
  // without decoding either payload or materializing a selection vector.
  auto empty = input.Filter(Col("p").Less(Lit(int64_t{0})))
      .Select({Col("a").Add(Col("b")).Sum()}).Collect({.profile = true});
  CHECK(Values(empty) == (std::vector<Cell>{std::nullopt}));
  auto miss = empty.profile();
  auto skipped = std::ranges::find(miss->operators, "Filter", &OperatorProfile::name);
  CHECK(skipped != miss->operators.end() && skipped->rows_in == 4 && skipped->rows_out == 0);
  CHECK(skipped->wall_ns > 0 && skipped->cpu_ns > 0);
}

void FusedDecimalProfile() {
  char dir[] = "quixote-fused-decimal-XXXXXX";
  CHECK(mkdtemp(dir));
  struct Cleanup { const char* dir; ~Cleanup() { std::filesystem::remove_all(dir); } } cleanup{dir};
  const auto path = (std::filesystem::path(dir) / "input.parquet").string();
  const Schema schema{{{"day", Type::Date32, false, {}}, {"p", Type::Int64, false, {}},
                       {"d", Type::Decimal128(12, 2), false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  WriteParquet(session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {{2, 0, 1}, {0, 3, 1}, {5, 7, 11}})})), path);
  auto input = ScanParquet(session, path);
  auto result = input.Filter(Col("day").Less(Lit(std::chrono::sys_days{std::chrono::days{2}})))
      .Select({Col("d").Multiply(Col("d")).Sum()}).Collect({.profile = true});
  CHECK(Values(result) == (std::vector<Cell>{170}));
  auto profile = result.profile();
  auto fused = std::ranges::find(profile->operators, "FilterAggregate", &OperatorProfile::name);
  CHECK(fused != profile->operators.end() && fused->rows_in == 3 && fused->rows_out == 2);
  CHECK(fused->cpu_ns && fused->wall_ns && fused->parent_id);
  CHECK(profile->operators.at(*fused->parent_id).rows_out == 1);
  CHECK(std::ranges::any_of(profile->spans, [&](const TraceSpan& span) {
    return span.operator_id == fused->id && span.name == "FilterAggregate.PartialSum" && span.rows == 2;
  }));

  // The first row passes the scan's probe. Int64 predicates require a separate
  // selection vector before the same plain decimal payload can be aggregated.
  auto fallback = input.Filter(Col("p").Less(Lit(int64_t{2})))
      .Select({Col("d").Multiply(Col("d")).Sum()}).Collect({.profile = true});
  CHECK(Values(fallback) == (std::vector<Cell>{146}));
  auto fallback_profile = fallback.profile();
  CHECK(fallback_profile);
  auto filter = std::ranges::find(fallback_profile->operators, "Filter", &OperatorProfile::name);
  CHECK(filter != fallback_profile->operators.end() && filter->rows_in == 3 && filter->rows_out == 2);
  CHECK(filter->wall_ns && filter->cpu_ns && filter->parent_id);
  CHECK(filter->peak_working_bytes >= 3 * sizeof(uint32_t));
  const auto& aggregate = fallback_profile->operators.at(*filter->parent_id);
  CHECK(aggregate.name == "GroupBy" && aggregate.rows_in == 2 && aggregate.rows_out == 1);
  CHECK(aggregate.wall_ns && aggregate.cpu_ns);
}

void SparseIntegerJoinPayloads() {
  char directory[] = "quixote-sparse-join-XXXXXX";
  CHECK(mkdtemp(directory));
  struct Cleanup { const char* path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
  const auto path = (std::filesystem::path(directory) / "probe.parquet").string();
  const Schema probe{{{"k", Type::Int64, true, {}}}, {}};
  const Schema build{{{"id", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}}, {}};
  constexpr int64_t low = INT64_MIN + 64;
  constexpr int n = 65536;
  std::vector<Cell> keys, payload;
  for (int i = 0; i < n; ++i) {
    keys.push_back(low + 8 * i);
    payload.push_back(i);
  }
  auto runtime = MakeTestRuntime({2, 1, 512 << 20});
  Session session(runtime, 512 << 20);
  WriteParquet(session.FromTable(Table::FromBatches(probe, {FixtureBatch(probe,
      {{low + 8, low + 9, {}, low, INT64_MAX, low + 8 * (n - 1), low + 8}})})), path);
  auto dimension = session.FromTable(Table::FromBatches(build, {FixtureBatch(build, {keys, payload}),
      FixtureBatch(build, {{{}, low + 8}, {-1, -2}}, 3)}));
  auto joined = ScanParquet(session, path).Join(dimension, {"k"}, {"id"}, JoinType::Inner);
  CHECK(Values(joined.Collect(), 2) == (std::vector<Cell>{1, -2, 0, n - 1, 1, -2}));
  CHECK(Values(joined.Select({Col("k")}).Collect()) ==
        (std::vector<Cell>{low + 8, low + 8, low, low + 8 * (n - 1), low + 8, low + 8}));
}

void SparseBuildPrunesInteriorPages() {
  char directory[] = "quixote-sparse-ranges-XXXXXX";
  CHECK(mkdtemp(directory));
  struct Cleanup { const char* p; ~Cleanup() { std::filesystem::remove_all(p); } } cleanup{directory};
  auto path = (std::filesystem::path(directory) / "ranges.parquet").string();
  const Schema schema{{{"k", Type::Int64, true, {}}}, {}};
  std::vector<Cell> keys;
  for (int64_t start : {INT64_MIN, int64_t{-3000}, int64_t{1000}, INT64_MAX - 15})
    for (int lane = 0; lane < 16; ++lane) keys.push_back(start + lane);
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  auto build = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{INT64_MAX, INT64_MIN, INT64_MIN}})}));
  // One row group for each run of keys lets the footer rule out the two in the
  // middle. In a single group only the page index can.
  for (const uint32_t group_rows : {16, 64}) {
    WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys})})),
                 path, {.row_group_rows=group_rows, .page_rows=8, .overwrite=true});
    auto result = ScanParquet(session, path).Join(build, {"k"}, {"k"}).Collect({.profile = true});
    CHECK(Values(result) == (std::vector<Cell>{INT64_MIN, INT64_MIN, INT64_MAX}));
    auto profile = result.profile();
    const auto scan = std::ranges::find(profile->operators, "ParquetScan", &OperatorProfile::name);
    CHECK(scan != profile->operators.end());
    if (group_rows == 16) CHECK(scan->row_groups_total == 4 && scan->row_groups_pruned == 2);
    else CHECK(scan->row_groups_pruned == 0 && scan->pages_total == 8 && scan->pages_pruned == 6);
  }
}

// Threads share a row group in ranges. Where the statistics prove a filter for the whole of it, its column is not read,
// and every range has to start at the right row all the same.
void SettledRowRanges(const std::filesystem::path& root) {
  // Three row groups with x from 0 to 4096, and y with NULLs. The filters leave out the last one, which has one row.
  auto runtime = MakeTestRuntime({4, 2, 128 << 20});
  Session session(runtime, 64 << 20);
  for (const auto name : {"duckdb-uncompressed.parquet", "polars-uncompressed.parquet"}) {  // The second has a page index.
    const auto plan = MakeScan(OpenFile((root / name).string()), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 512);
    const auto run = [&](const Expr& filter, auto passes) {
      const auto result = QueryAccess::Make(session, std::make_shared<Input>(plan)).Filter(filter)
          .Select({CountRows().Alias("n"), Col("y").Sum().Alias("s")}).Collect({.max_contexts = 4, .profile = true});
      int64_t rows = 0, sum = 0;
      for (int64_t x = 0; x < 4096; ++x) if (passes(x)) { ++rows; sum += x % 7 ? x % 11 - 5 : 0; }
      CHECK(Values(result) == std::vector{Cell(rows)} && Values(result, 1) == std::vector{Cell(sum)});
      const auto profile = result.profile();
      CHECK(std::ranges::count(profile->spans, "ParquetScan.RowRange", &TraceSpan::name) >= 4);  // At least two for each.
      return std::ranges::find(profile->operators, "ParquetScan", &OperatorProfile::name)->pages_total;
    };
    const auto x = Col("x"), below = x.Less(Lit(int64_t{4096}));
    const auto none = run(below, [](int64_t) { return true; });
    const auto first = run(below.And(x.GreaterEqual(Lit(int64_t{500}))), [](int64_t v) { return v >= 500; });
    const auto second = run(below.And(x.Less(Lit(int64_t{3000}))), [](int64_t v) { return v < 3000; });
    const auto all = run(below.And(x.GreaterEqual(Lit(int64_t{500}))).And(x.Less(Lit(int64_t{3000}))),
                         [](int64_t v) { return v >= 500 && v < 3000; });
    // The pages of x in the row groups that a filter cuts, and no others.
    CHECK(first > none && second > none && all == first + second - none);
  }
}

// A condition on a column with long runs of equal values leaves rows in one place. Then a row group is divided into more parts than there
// are threads for it, because most parts have nothing to do. Else more parts would only repeat work.
void RowsInOnePlace() {
  constexpr int64_t kRows = 200'000, kThreads = 4;
  Session session(MakeTestRuntime({kThreads, 2, 256 << 20}), 128 << 20);
  const auto directory = MakeTestDirectory("quixote-rows-in-one-place"), path = directory / "t.parquet";
  WriteParquet(session.Sql("SELECT range // 20000 AS zone, range * range % 100003 % 10 AS mixed, range AS v FROM range(200000)"), path.string(),
               {.row_group_rows = kRows, .page_rows = 5'000});
  const auto plan = MakeScan(OpenFile(path.string()), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 1000);
  const auto run = [&](const Query& query, auto passes) {
    const auto result = query.Select({CountRows().Alias("n"), Col("v").Sum().Alias("s")}).Collect({.max_contexts = kThreads, .profile = true});
    int64_t rows = 0, sum = 0;
    for (int64_t v = 0; v < kRows; ++v) if (passes(v / 20'000, v * v % 100'003 % 10)) { ++rows; sum += v; }
    CHECK(Values(result) == std::vector{Cell(rows)} && Values(result, 1) == std::vector{Cell(sum)});
    return std::ranges::count(result.profile()->spans, "ParquetScan.RowRange", &TraceSpan::name);
  };
  const auto scan = QueryAccess::Make(session, std::make_shared<Input>(plan));
  const auto number = [](int64_t value) { return Lit(value); };
  CHECK(run(scan.Filter(Col("zone").Equal(number(3))), [](auto zone, auto) { return zone == 3; }) > kThreads);
  CHECK(run(scan.Filter(Col("v").GreaterEqual(number(0))).Filter(Col("zone").Less(number(2))), [](auto zone, auto) { return zone < 2; }) > kThreads);
  CHECK(run(scan.Filter(Col("mixed").Equal(number(3))), [](auto, auto mixed) { return mixed == 3; }) == kThreads);
  // All rows pass the condition on the column with the runs.
  CHECK(run(scan.Filter(Col("zone").Less(number(10))), [](auto, auto) { return true; }) == kThreads);
  CHECK(run(scan.Filter(Col("zone").Less(number(10))).Filter(Col("mixed").Less(number(5))), [](auto, auto mixed) { return mixed < 5; }) == kThreads);
  CHECK(run(scan, [](auto, auto) { return true; }) == kThreads);
  // Two threads have nothing to gain from more parts.
  const auto with_two = scan.Filter(Col("zone").Equal(number(3))).Select({Col("v").Sum().Alias("s")}).Collect({.max_contexts = 2, .profile = true});
  CHECK(std::ranges::count(with_two.profile()->spans, "ParquetScan.RowRange", &TraceSpan::name) == 2);
  // Two row groups with the zones 0 to 9 and 10 to 19. The keys of a join rule out the second one, and in the first they take all rows
  // or those of one zone.
  const auto two_groups = (directory / "two.parquet").string();
  WriteParquet(session.Sql("SELECT range // 20000 AS zone, range AS v FROM range(400000)"), two_groups, {.row_group_rows = kRows, .page_rows = 5'000});
  session.RegisterQuery("two", QueryAccess::Make(session, std::make_shared<Input>(MakeScan(
      OpenFile(two_groups), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 1000))));
  for (const auto& [name, keys] : {std::pair<const char*, std::vector<Cell>>{"ten", {0, 1, 2, 3, 4, 5, 6, 7, 8, 9}}, {"one", {3}}}) {
    const Schema schema{{{"z", Type::Int64, false, {}}}, {}};
    session.RegisterTable(name, Table::FromBatches(schema, {FixtureBatch(schema, {keys})}));
    const auto result = session.Sql(std::string("SELECT CAST(sum(v) AS BIGINT) AS s FROM two JOIN ") + name + " ON zone = z").Collect({.max_contexts = kThreads, .profile = true});
    const int64_t first = keys.size() == 1 ? 60'000 : 0, last = keys.size() == 1 ? 80'000 : kRows;
    CHECK(Values(result) == std::vector{Cell((first + last - 1) * (last - first) / 2)});
    const auto parts = std::ranges::count(result.profile()->spans, "ParquetScan.RowRange", &TraceSpan::name);
    CHECK(keys.size() == 1 ? parts > kThreads : parts == kThreads);
  }
  std::filesystem::remove_all(directory);
}

void ParallelRowRanges(const std::filesystem::path& root) {
  auto runtime = MakeTestRuntime({4, 2, 128 << 20});
  Session session(runtime, 64 << 20);
  auto scan = [&](const std::filesystem::path& path) {
    // Small ranges deliberately cut through the three-row pages.
    auto plan = MakeScan(OpenFile(path.string()), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 2);
    return QueryAccess::Make(session, std::make_shared<Input>(plan));
  };
  const auto dir = MakeTestDirectory("quixote-row-ranges");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = dir / "ranges.parquet";
  Schema schema{{{"id", Type::Int64}, {"flag", Type::Boolean}}, {}};
  const std::vector<Cell> ids{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
  const std::vector<Cell> flags{0, 1, {}, 1, 1, 0, {}, 1, 0, 1};
  const auto numbers = FixtureBatch(schema, {ids, flags});
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const StringValue words[]{"x", "hit", {}, "hit", "hit", "", "hit", "hit", "x", "hit"};
  const StringValue bytes[]{"a", "b", "c", "d", {}, "f", "g", "h", "i", "j"};
  schema.fields.push_back({"word", Type::Utf8});
  schema.fields.push_back({"payload", Type::Binary()});
  std::array columns{Columns(numbers)[0], Columns(numbers)[1],
      MakeStrings(budget, ids.size(), 4, [&](size_t i) { return words[i]; }),
      MakeStrings(budget, ids.size(), 4, [&](size_t i) { return bytes[i]; })};
  auto input = session.FromTable(Table::FromBatches(schema, {MakeBatch(budget, schema, ids.size(), columns)}));
  WriteParquet(input, path.string(), {.row_group_rows=10, .page_rows=3});
  auto query = scan(path);
  auto result = query.Collect({.profile=true});
  CHECK(Values(result) == ids && Values(result, 1) == flags);
  const auto profile = result.profile();
  size_t ranges = 0, rows = 0;
  for (const auto& span : profile->spans) if (span.name == "ParquetScan.RowRange") {
    ++ranges;
    rows += span.rows;
  }
  CHECK(ranges > 1 && rows == ids.size());
  auto filtered = query.Filter(Col("id").Greater(Lit(int64_t{2})).And(Col("word").Contains("hit")))
      .Select({Col("id"), Col("payload")});
  auto selected = filtered.Collect({.profile=true});
  CHECK(Values(selected) == (std::vector<Cell>{3, 4, 6, 7, 9}));
  std::vector<StringValue> payload;
  for (const auto& batch : selected.batches())
    for (size_t i = 0; i < batch.num_rows(); ++i) payload.push_back(StringAt(Columns(batch)[1], i));
  CHECK(payload == (std::vector<StringValue>{"d", {}, "g", "h", "j"}));
  auto pruned = query.Filter(Col("id").Greater(Lit(int64_t{5}))).Select({Col("id")}).Collect({.profile=true});
  CHECK(Values(pruned) == (std::vector<Cell>{6, 7, 8, 9}));
  const auto stats = pruned.profile();
  const auto op = std::ranges::find(stats->operators, "ParquetScan", &OperatorProfile::name);
  CHECK(op != stats->operators.end() && op->row_groups_total == 1 && op->pages_pruned == 2);
  CHECK(Values(filtered.Limit(3, 1).Collect()) == (std::vector<Cell>{4, 6, 7}));
  auto build = session.FromTable(Table::FromBatches(numbers.schema(), {FixtureBatch(numbers.schema(),
      {{1, 9}, {1, 1}})}));
  CHECK(Values(query.Join(build, {"id"}, {"id"}, JoinType::LeftSemi).Collect()) == (std::vector<Cell>{1, 9}));

  // The limit crosses from one split group to the next.
  const auto few_path = dir / "few.parquet";
  WriteParquet(input, few_path.string(), {.row_group_rows=5, .page_rows=2});
  auto few = scan(few_path).Filter(Col("id").GreaterEqual(Lit(int64_t{3})))
      .Filter(Col("id").Less(Lit(int64_t{9})));
  auto middle_groups = few.Collect({.profile=true});
  CHECK(Values(middle_groups) == (std::vector<Cell>{3, 4, 5, 6, 7, 8}));
  const auto few_stats = middle_groups.profile();
  CHECK(std::ranges::count(few_stats->spans, "ParquetScan.RowRange", &TraceSpan::name) == 4);
  CHECK(Values(few.Limit(3, 1).Collect()) == (std::vector<Cell>{4, 5, 6}));
  std::filesystem::resize_file(few_path, 4);
  bool truncated = false;
  try { few.Collect(); }
  catch (const EngineError& e) { truncated = e.code() == ErrorCode::IO; }
  CHECK(truncated && runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);

  // The middle group survives, with no offset index. Cross a range
  // boundary after switching from dictionary IDs to PLAIN values.
  for (const auto name : {"arrow-v1-plain-fallback.parquet", "arrow-v2-zstd.parquet"}) {
    auto middle = scan(root / name).Filter(Col("x").GreaterEqual(Lit(int64_t{3070})))
        .Filter(Col("x").Less(Lit(int64_t{3076}))).Collect({.profile=true});
    CHECK(Values(middle) == (std::vector<Cell>{3070, 3071, 3072, 3073, 3074, 3075}));
    CHECK(Values(middle, 1) == (std::vector<Cell>{-4, -3, -2, {}, 0, 1}));
    const auto trace = middle.profile();
    CHECK(std::ranges::count(trace->spans, "ParquetScan.RowRange", &TraceSpan::name) > 1);
    const auto reader = std::ranges::find(trace->operators, "ParquetScan", &OperatorProfile::name);
    CHECK(reader != trace->operators.end() && reader->row_groups_pruned == 2);
  }
  auto delta = scan(root / "duckdb-v2-delta.parquet");
  CHECK(Values(delta.Limit(4, 48).Collect()) == (std::vector<Cell>{48, 49, 50, 51}));
  auto file = std::make_shared<CancelAfterReadFile>(path.string(), session, false);
  auto plan = MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 2);
  auto interrupted = QueryAccess::Make(session, std::make_shared<Input>(plan));
  file->armed = true;
  bool cancelled = false;
  try { interrupted.Collect(); }
  catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && file->reads > 0);
  bool limited = false;
  try { query.Collect({.memory_limit=1024}); }
  catch (const EngineError& e) { limited = e.code() == ErrorCode::ResourceLimit; }
  CHECK(limited && runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  CHECK(Values(query.Collect()) == ids);
}

void IndexedPageReads() {
  namespace format = parquet_format;
  namespace thrift = quixote_thrift::thrift;
  using Transport = thrift::transport::TMemoryBuffer;
  using Protocol = thrift::protocol::TCompactProtocolT<Transport>;
  char dir[] = "quixote-page-index-XXXXXX";
  CHECK(mkdtemp(dir));
  struct Cleanup { const char* dir; ~Cleanup() { std::filesystem::remove_all(dir); } } cleanup{dir};
  const auto path = (std::filesystem::path(dir) / "index.parquet").string();
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}}, {}};
  std::vector<Cell> keys, values;
  for (int i = 0; i < 160; ++i) {
    keys.emplace_back(i >= 32 && i < 48 ? Cell{} : Cell{i});
    values.emplace_back(1000 - i);
  }
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys, values})})),
               path, {.row_group_rows=160, .page_rows=16});
  auto file = std::make_shared<CountingFile>();
  file->source = OpenFile(path);
  const auto metadata = ReadMetadata(*file->source, {});
  const auto columns = Chunks(metadata, 0);
  auto read = [&](auto& value, int64_t offset, size_t size) {
    std::vector<uint8_t> buffer(size);
    file->source->Read(offset, std::as_writable_bytes(std::span(buffer)));
    auto input = std::make_shared<Transport>(buffer.data(), size, Transport::OBSERVE);
    Protocol p(input);
    value.read(&p);
    CHECK(!input->available_read());
  };
  std::vector<format::OffsetIndex> offsets(2);
  for (size_t c = 0; c < 2; ++c) {
    const auto& col = columns[c];
    const auto& indexes = metadata.groups.front().Indexes(c);
    format::ColumnIndex bounds;
    CHECK(indexes.bounds.offset >= columns.back().offset + columns.back().length);
    read(bounds, indexes.bounds.offset, indexes.bounds.length);
    read(offsets[c], indexes.offsets.offset, indexes.offsets.length);
    CHECK(bounds.boundary_order == (c ? format::BoundaryOrder::DESCENDING : format::BoundaryOrder::ASCENDING));
    CHECK(bounds.null_pages.size() == 10 && offsets[c].page_locations.size() == 10);
    auto pos = indexes.data_offset;
    for (size_t i = 0; i < 10; ++i) {
      const auto& loc = offsets[c].page_locations[i];
      CHECK(loc.first_row_index == i * 16 && loc.offset == pos && loc.compressed_page_size > 0);
      pos += loc.compressed_page_size;
      CHECK(bounds.null_counts[i] == (!c && i == 2 ? 16 : 0));
      CHECK(bounds.null_pages[i] == (!c && i == 2));
      if (bounds.null_pages[i]) {
        CHECK(bounds.min_values[i].empty() && bounds.max_values[i].empty());
      } else {
        CHECK(bounds.min_values[i].size() == 8 && bounds.max_values[i].size() == 8);
        auto unpack = [](const std::string& bytes) {
          uint64_t n = 0;
          for (int j = 7; j >= 0; --j) n = (n << 8) | uint8_t(bytes[j]);
          return n;
        };
        CHECK(unpack(bounds.min_values[i]) == (c ? 985 - i*16 : i*16));
        CHECK(unpack(bounds.max_values[i]) == (c ? 1000 - i*16 : i*16 + 15));
      }
    }
    CHECK(pos == col.offset + col.length);
  }
  auto scan = [&] {
    auto plan = MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
    return QueryAccess::Make(session, std::make_shared<Input>(plan));
  };
  auto query = scan();
  file->reads.clear();
  CHECK(Values(query.Collect(), 1) == values);
  for (auto [pos, size] : file->reads)
    CHECK(pos + static_cast<int64_t>(size) <= columns.back().offset + columns.back().length);
  file->reads.clear();
  auto filter = [](const Query& q) { return q.Filter(Col("k").Equal(Lit(int64_t{85}))).Select({Col("v")}); };
  CHECK(Values(filter(query).Collect()) == std::vector<Cell>{915});
  for (const auto& index : offsets) {
    for (size_t i = 0; i < 10; ++i) {
      const auto& loc = index.page_locations[i];
      bool touched = std::ranges::any_of(file->reads, [&](const auto& r) {
        return r.first < loc.offset + loc.compressed_page_size && loc.offset < r.first + int64_t(r.second);
      });
      CHECK(touched == (i == 5));
    }
  }
  const Schema rhs{{{"key", Type::Int64, false, {}}}, {}};
  auto build = session.FromTable(Table::FromBatches(rhs, {FixtureBatch(rhs, {{85}})}));
  file->reads.clear();
  CHECK(Values(query.Join(build, {"k"}, {"key"}, JoinType::LeftSemi).Select({Col("v")}).Collect()) ==
        std::vector<Cell>{915});
  for (const auto& idx : offsets)
    for (const auto& page : idx.page_locations)
      if (page.first_row_index != 80)
        for (auto [off, len] : file->reads)
          CHECK(off >= page.offset + page.compressed_page_size || off + int64_t(len) <= page.offset);
  CHECK(Values(query.Filter(Col("k").IsNull()).Select({Col("v")}).Collect()) ==
        std::vector<Cell>(values.begin() + 32, values.begin() + 48));

  format::FileMetaData footer;
  read(footer, metadata.footer_start, metadata.footer_bytes);
  for (int mode = 0; mode < 6; ++mode) {
    auto altered = footer;
    auto& field = altered.row_groups.front().columns.front();
    if (mode == 0) field.offset_index_offset = INT64_MAX;
    if (mode == 1) field.column_index_length = -1;
    if (mode == 2) --field.column_index_length;
    if (mode >= 3) {
      auto bad = offsets.front();
      if (mode == 3) bad.page_locations.back().first_row_index = 0;
      if (mode == 4) bad.page_locations.front().compressed_page_size = INT32_MAX;
      if (mode == 5) bad.__set_unencoded_byte_array_data_bytes({0});
      auto encoded = std::make_shared<Transport>();
      Protocol p(encoded);
      bad.write(&p);
      field.offset_index_offset = metadata.footer_start;
      field.offset_index_length = encoded->available_read();
      std::ofstream out(path, std::ios::in | std::ios::binary);
      out.seekp(metadata.footer_start);
      out << encoded->getBufferAsString();
    }
    auto encoded = std::make_shared<Transport>();
    Protocol p(encoded);
    altered.write(&p);
    const int64_t start = mode >= 3 ? field.offset_index_offset + field.offset_index_length : metadata.footer_start;
    std::filesystem::resize_file(path, start);
    std::ofstream out(path, std::ios::binary | std::ios::app);
    out << encoded->getBufferAsString();
    for (unsigned shift = 0; shift < 32; shift += 8) out.put(char(encoded->available_read() >> shift));
    out << "PAR1";
    out.close();
    file->source = OpenFile(path);
    file->reads.clear();
    CHECK(Values(filter(scan()).Collect()) == std::vector<Cell>{915});
    const auto& first = offsets.front().page_locations.front();
    CHECK(std::ranges::any_of(file->reads, [&](const auto& r) {
      return r.first < first.offset + first.compressed_page_size && first.offset < r.first + int64_t(r.second);
    }));
  }
}

void ColdChunkReads(const char* dir, Session& session, const std::vector<Cell>& values) {
  // A partly compressible column separates the two filter chunks. A match
  // on the second row of every group requires a fresh payload read.
  const Schema spaced{{{"x", Type::Int64, false, {}}, {"gap", Type::Int64, false, {}},
                       {"z", Type::Int64, false, {}}, {"payload", Type::Int64, false, {}}}, {}};
  const auto spaced_path = (std::filesystem::path(dir) / "spaced.parquet").string();
  std::vector<Cell> gap(values.size(), 7), z = values, matching;
  for (size_t i = 0; i < values.size(); ++i) {
    if (i % 3 == 0) gap[i] = values[i];
    if (i % 4096 == 0) z[i] = INT64_MAX;
    else matching.push_back(values[i]);
  }
  auto batch = FixtureBatch(spaced, {values, gap, z, values});
  WriteParquet(session.FromTable(Table::FromBatches(spaced, {batch})), spaced_path,
               {.row_group_rows=4096, .page_rows=1024});
  auto file = std::make_shared<CountingFile>();
  file->source = OpenFile(spaced_path);

  const auto layout = ReadMetadata(*file->source, {});
  CHECK(layout.groups.size() == 4);
  for (bool tight : {false, true}) for (bool match : {false, true}) {
    auto read_runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session read_session(read_runtime, tight ? 2 << 20 : 32 << 20);
    auto plan = MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(read_session)));
    auto scan = QueryAccess::Make(read_session, std::make_shared<Input>(plan));
    file->reads.clear();
    auto pred = match ? Col("z").Equal(Col("x")) : Col("z").Less(Col("x"));
    auto result = scan.Filter(pred).Select({Col("payload")}).Collect({{}, 1});
    if (match) CHECK(Values(result) == matching);
    else CHECK(!result.num_rows());
    for (size_t g = 1; g < layout.groups.size(); ++g) {
      const auto chunks = Chunks(layout, g);
      CHECK(chunks[1].length > chunks[0].length / 4);
      size_t calls = 0;
      for (auto [offset, bytes] : file->reads) {
        if (offset < chunks.front().offset || offset >= chunks.back().offset + chunks.back().length) continue;
        ++calls;
        if (!match) CHECK(offset + static_cast<int64_t>(bytes) <= chunks.back().offset);
        if (!tight && offset != chunks.back().offset) {
          CHECK(offset == chunks.front().offset);
          CHECK(offset + static_cast<int64_t>(bytes) == chunks[2].offset + chunks[2].length);
        }
      }
      CHECK(tight ? calls > (match ? 2u : 1u) : calls == (match ? 2u : 1u));
    }
    CHECK(read_runtime->stats().working_live_bytes == 0);
  }
  auto read_runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session read_session(read_runtime, 32 << 20);
  auto plan = MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(read_session)));
  auto scan = QueryAccess::Make(read_session, std::make_shared<Input>(plan));
  auto rejected = scan.Filter(Col("z").Less(Col("x")));
  file->reads.clear();
  CHECK(!rejected.Select({Col("gap")}).Collect({{}, 1}).num_rows());
  for (const auto& group : layout.groups) {
    const auto& gap = group.Column(1);
    for (auto [offset, bytes] : file->reads)
      CHECK(offset + static_cast<int64_t>(bytes) <= gap.offset || offset >= gap.offset + gap.length);
  }
  file->on_pair = [&](int64_t) { read_session.Cancel(); };
  bool cancelled = false;
  try { (void)rejected.Select({Col("payload")}).Collect({{}, 1}); }
  catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && read_runtime->stats().working_live_bytes == 0);

  // The real preadv now fills the first destination and one byte of the
  // second. Its scalar continuation must report EOF and drain the query.
  file->on_pair = [&](int64_t second) { std::filesystem::resize_file(spaced_path, second + 1); };
  bool truncated = false;
  try { (void)rejected.Select({Col("payload")}).Collect({{}, 1}); }
  catch (const EngineError& e) { truncated = e.code() == ErrorCode::IO; }
  CHECK(truncated && read_runtime->stats().working_live_bytes == 0);
}

// One context makes the two initial probes predictably slow. Exercise the
// normal filtered scan and check the exact file intervals it consumes.
void FilteredReadPairs() {
  char dir[] = "quixote-read-pairs-XXXXXX";
  CHECK(mkdtemp(dir));
  struct Cleanup {
    const char* dir;
    ~Cleanup() { std::filesystem::remove_all(dir); }
  } cleanup{dir};
  const auto path = (std::filesystem::path(dir) / "columns.parquet").string();
  const Schema schema{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}},
                       {"z", Type::Int64, false, {}}}, {}};
  std::vector<Cell> values;
  std::mt19937_64 rng(123);
  for (int i = 0; i < 16384; ++i) values.emplace_back(int64_t(rng() >> 1));
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values, values, values})})),
               path, {.page_rows=16384});
  auto file = std::make_shared<CountingFile>();
  file->source = OpenFile(path);
  const auto metadata = ReadMetadata(*file->source, {});
  const auto columns = Chunks(metadata, 0);
  uint64_t scalar_peak = 0;
  for (bool partial : {false, true}) for (bool adjacent : {false, true}) {
    file->partial = partial;
    auto read_runtime = MakeTestRuntime({1, 1, 4 << 20});
    Session read_session(read_runtime, 2 << 20);
    auto plan = MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(read_session)));
    auto scan = QueryAccess::Make(read_session, std::make_shared<Input>(plan));
    file->reads.clear();
    file->pairs = 0;
    auto result = scan.Filter(Col(adjacent ? "y" : "z").Less(Col("x")))
                      .Select({Col(adjacent ? "z" : "y")}).Collect({{}, 1});
    CHECK(!result.num_rows());
    CHECK(file->pairs == (adjacent ? 1 : 0));
    CHECK(file->reads.size() == (adjacent ? 3 : 4));
    const auto& skipped = columns[adjacent ? 2 : 1];
    for (auto [pos, size] : file->reads) {
      const int64_t end = pos + static_cast<int64_t>(size);
      CHECK(pos >= 4 && end <= metadata.footer_start);
      CHECK(end <= skipped.offset || pos >= skipped.offset + skipped.length);
    }
    const auto stats = read_runtime->stats();
    CHECK(stats.working_live_bytes == 0);
    if (adjacent) {
      CHECK(stats.peak_working_bytes <= scalar_peak);
      auto matching = scan.Filter(Col("y").Equal(Col("x"))).Select({Col("z")}).Collect({{}, 1});
      CHECK(Values(matching) == values);
    } else {
      scalar_peak = stats.peak_working_bytes;
    }
  }
  ColdChunkReads(dir, session, values);
}

// Two present INT32 words, 127 and -2, around a null. Exercise exact
// stream lengths even when the error is a whole word rather than one byte.
// One context groups 12 MiB of texts with a limit of 32 MiB. It may keep them in memory if what
// the scan can hold fits beside them. The pages of a number column in a later file do not.
void LargeTextGroupingLeavesRoomForPages() {
  const auto directory = MakeTestDirectory("quixote-large-text-pages"), spill = directory / "spill";
  std::filesystem::create_directory(spill);
  struct Cleanup { std::filesystem::path name; ~Cleanup() { std::filesystem::remove_all(name); } } cleanup{directory};
  constexpr size_t limit = 32 << 20, texts = 800, text_bytes = 15'000, repeats = 120'000;
  const Schema schema{{{"k", Type::Utf8, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  // Scattered values, which no encoding makes smaller.
  const auto number = [](size_t i) { return static_cast<int64_t>((i * 0x9E3779B97F4A7C15u) >> 1); };
  int64_t low[2]{INT64_MAX, INT64_MAX};
  for (size_t i = 0; i < repeats; ++i) low[i % 3 == 0] = std::min(low[i % 3 == 0], number(i));
  const auto paths = std::vector{(directory / "a.parquet").string(), (directory / "b.parquet").string()};
  {
    auto runtime = MakeTestRuntime({1, 1, 256 << 20});
    Session session(runtime, 128 << 20);
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 128 << 20);
    const auto write = [&](const std::string& path, size_t rows, uint32_t group, auto key) {
      std::vector<std::string> keys;
      std::vector<Cell> values;
      for (size_t i = 0; i < rows; ++i) { keys.push_back(key(i)); values.push_back(number(i)); }
      const auto text = MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue { return keys[i]; });
      const auto numbers = FixtureBatch(Schema{{schema.fields[1]}, {}}, {values});
      const auto batch = MakeBatch(budget, schema, rows, std::array{text, Columns(numbers)[0]});
      WriteParquet(session.FromTable(Table::FromBatches(schema, {batch})), path, {.row_group_rows = group, .page_rows = std::min(group, uint32_t{100'000})});
    };
    write(paths[0], texts, 16, [](size_t i) { auto key = std::to_string(1'000'000 + i); key.resize(text_bytes, 'x'); return key; });
    write(paths[1], repeats, uint32_t{repeats}, [](size_t i) { return std::string(i % 3 ? "a" : "b"); });
  }
  const auto previous = LargestTextBatch().exchange(3 << 20);
  for (const bool numbers : {false, true}) {
    auto runtime = Runtime::Make({1, 1, 2 * limit, spill, 1 << 30});
    {
      Session session(runtime, limit);
      std::vector<Expr> values{CountRows().Alias("n")};
      if (numbers) values.push_back(Col("v").Min().Alias("low"));
      const auto top = ScanParquet(session, paths).GroupBy({Col("k")}, values).Sort({{"n", true}}).Limit(2)
                           .Collect({.max_contexts = 1});
      CHECK(Values(top, 1) == (std::vector<Cell>{80'000, 40'000}));
      if (numbers) CHECK(Values(top, 2) == (std::vector<Cell>{low[0], low[1]}));
    }
    const auto stats = runtime->stats();
    CHECK((stats.total_spilled_bytes > 0) == numbers);
    CHECK(stats.peak_working_bytes <= limit && stats.working_live_bytes == 0 && stats.spilled_bytes == 0);
  }
  LargestTextBatch().store(previous);
}

void SplitPageLengths() {
  namespace format = parquet_format;
  namespace thrift = quixote_thrift::thrift;
  using Transport = thrift::transport::TMemoryBuffer;
  for (bool v2 : {false, true}) for (int extra : {-4, -1, 0, 1, 4}) {
    std::vector<uint8_t> body;
    if (!v2) body = {2, 0, 0, 0};
    body.insert(body.end(), {3, 5, 127, 254, 0, 255, 0, 255, 0, 255});
    body.resize(body.size() + extra);
    format::PageHeader header;
    header.__set_compressed_page_size(body.size());
    header.__set_uncompressed_page_size(body.size());
    if (v2) {
      header.__set_type(format::PageType::DATA_PAGE_V2);
      format::DataPageHeaderV2 page;
      page.__set_num_rows(3);
      page.__set_num_values(3);
      page.__set_num_nulls(1);
      page.__set_encoding(format::Encoding::BYTE_STREAM_SPLIT);
      page.__set_definition_levels_byte_length(2);
      header.__set_data_page_header_v2(page);
    } else {
      header.__set_type(format::PageType::DATA_PAGE);
      format::DataPageHeader page;
      page.__set_num_values(3);
      page.__set_encoding(format::Encoding::BYTE_STREAM_SPLIT);
      page.__set_definition_level_encoding(format::Encoding::RLE);
      page.__set_repetition_level_encoding(format::Encoding::RLE);
      header.__set_data_page_header(page);
    }
    auto wire = std::make_shared<Transport>();
    thrift::protocol::TCompactProtocolT<Transport> protocol(wire);
    // A zero-row page must advance to the next page without reading a stream.
    auto empty = header;
    if (v2) {
      empty.data_page_header_v2.num_rows = empty.data_page_header_v2.num_values =
          empty.data_page_header_v2.num_nulls = empty.data_page_header_v2.definition_levels_byte_length = 0;
    } else empty.data_page_header.num_values = 0;
    empty.compressed_page_size = empty.uncompressed_page_size = v2 ? 0 : 4;
    empty.write(&protocol);
    const uint8_t zero_length[4]{};
    if (!v2) wire->write(zero_length, sizeof(zero_length));
    header.write(&protocol);
    wire->write(body.data(), body.size());
    uint8_t* data;
    uint32_t size;
    wire->getBuffer(&data, &size);
    for (auto type : {Type::Int8, Type::UInt8}) {
      auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
      PageInput input(budget, 0, size);
      ZstdDecoder decoder(budget);
      ColumnReader reader(budget, decoder, type, true, 3, Codec::Uncompressed, {4, false});
      size_t quantum = SIZE_MAX;
      try {
        while (!reader.Prepare(input, quantum)) {
          auto range = input.read_buffer();
          std::memcpy(range.data(), data + input.read_offset(), range.size());
          input.CompleteRead();
        }
        std::pmr::vector<int16_t> levels;
        auto column = reader.Read(3, levels);
        CHECK(extra == 0 && type == Type::Int8);
        CHECK(column.values.size() == 3 && column.validity.data()[0] == std::byte{5});
        CHECK(column.values.data()[0] == std::byte{127} && column.values.data()[2] == std::byte{254});
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::Invalid && (extra != 0 || type == Type::UInt8));
      }
    }
  }
}

void BlockCodecRoundtrip() {
  using namespace quixote;
  using namespace quixote::detail;
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 8 << 20);
  const Schema input{{{"x", Type::Int64, true, {}}}, {}};
  std::vector<Cell> values;
  for (int i = 0; i < 2049; ++i) values.push_back(i % 9 ? Cell(i - 1024) : Cell{});
  auto query = session.FromTable(Table::FromBatches(input, {FixtureBatch(input, {values})}));
  auto x = Col("x");
  auto mixed = query.Select({x, x.Cast(Type::Int32).Alias("i"), x.Cast(Type::Float64).Alias("f"),
      x.Cast(Type::Decimal128(24, 0)).Alias("d"), Lit(std::chrono::sys_days{}).Alias("day"),
      IfElse(x.IsNull(), LitUtf8(""), LitUtf8("repeated text")).Alias("s"),
      x.Less(Lit(int64_t{0})).Alias("flag")});

  char pattern[] = "quixote-block-codecs-XXXXXX";
  CHECK(mkdtemp(pattern));
  struct Cleanup {
    std::filesystem::path dir;
    ~Cleanup() { std::filesystem::remove_all(dir); }
  } cleanup{pattern};
  const auto path = (cleanup.dir / "roundtrip.parquet").string();
  std::vector<Cell> flags;
  for (auto value : values) flags.push_back(value ? Cell(*value < 0) : Cell{});
  for (auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Zstd,
                     ParquetCompression::Snappy, ParquetCompression::Lz4Raw, ParquetCompression::Gzip}) {
    WriteParquet(mixed, path, {.compression=codec, .row_group_rows=1024, .page_rows=257, .overwrite=true});
    auto result = ScanParquet(session, path).Collect();
    CHECK(Values(result, 6) == flags);
    auto scan = ScanParquet(session, path);
    for (auto [predicate, value] : {std::pair{Col("flag"), Cell(1)},
         std::pair{Col("flag").Not(), Cell(0)}, std::pair{Col("flag").IsNull(), Cell{}}}) {
      std::vector<Cell> expected;
      for (size_t i = 0; i < flags.size(); ++i) if (flags[i] == value) expected.push_back(values[i]);
      CHECK(Values(scan.Filter(predicate).Select({Col("x")}).Collect()) == expected);
    }
    CHECK(result.num_rows() == values.size());
    CHECK(Values(result, 0) == values && Values(result, 3) == values);
    CHECK(Values(result, 4) == std::vector<Cell>(values.size(), 0));
    size_t index = 0;
    for (const auto& batch : result.batches()) {
      const auto columns = Columns(batch);
      for (size_t row = 0; row < batch.num_rows(); ++row, ++index) {
        auto expected = values[index];
        CHECK(StringAt(columns[5], row) == (expected ? "repeated text" : ""));
        for (size_t c : {1, 2}) {
          const auto& col = columns[c];
          const size_t pos = col.offset + row;
          bool valid = !col.validity.size() || (uint8_t(col.validity.data()[pos/8]) & (1u << (pos%8)));
          CHECK(valid == expected.has_value());
          if (!valid) continue;
          if (c == 1) {
            int32_t actual;
            std::memcpy(&actual, col.values.data() + pos * sizeof(actual), sizeof(actual));
            CHECK(actual == *expected);
          } else {
            double actual;
            std::memcpy(&actual, col.values.data() + pos * sizeof(actual), sizeof(actual));
            CHECK(actual == *expected);
          }
        }
      }
    }
  }
}

// Legacy bare REPEATED INT32, split in the middle of the second list:
// [], [10, 20, 30], [40]. A V1 page need not begin at a row boundary.
void RepeatedLeafAcrossPages() {
  namespace fmt = parquet_format;
  namespace thrift = quixote_thrift::thrift;
  using Transport = thrift::transport::TMemoryBuffer;
  using Protocol = thrift::protocol::TCompactProtocolT<Transport>;
  char dir[] = "quixote-repeated-XXXXXX";
  CHECK(mkdtemp(dir));
  struct Cleanup { const char* dir; ~Cleanup() { std::filesystem::remove_all(dir); } } cleanup{dir};
  auto path = (std::filesystem::path(dir) / "lists.parquet").string();
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  enum class Pages { Normal, TrailingIndex, LeadingIndex, InterleavedIndex, BadRepetition,
                     ExtraData, EmptyData, LateDictionary, ShortHeader, ShortBody };
  for (bool annotated : {false, true}) for (auto pages : {
      Pages::Normal, Pages::TrailingIndex, Pages::LeadingIndex, Pages::InterleavedIndex,
      Pages::BadRepetition, Pages::ExtraData, Pages::EmptyData, Pages::LateDictionary, Pages::ShortHeader, Pages::ShortBody}) {
    auto wire = std::make_shared<Transport>();
    Protocol protocol(wire);
    const uint8_t magic[] = {'P','A','R','1'};
    wire->write(magic, 4);
    auto page = [&](uint8_t count, uint8_t rep_bits, uint8_t def_bits, std::initializer_list<uint8_t> values) {
      std::vector<uint8_t> body(8, 0);  // Two zero-length level streams for an empty V1 page.
      if (count) body = {2,0,0,0,3,rep_bits,2,0,0,0,3,def_bits};
      for (auto v : values) body.insert(body.end(), {v,0,0,0});
      fmt::DataPageHeader data;
      data.__set_num_values(count);
      data.__set_encoding(fmt::Encoding::PLAIN);
      data.__set_definition_level_encoding(fmt::Encoding::RLE);
      data.__set_repetition_level_encoding(fmt::Encoding::RLE);
      fmt::PageHeader header;
      header.__set_type(fmt::PageType::DATA_PAGE);
      header.__set_uncompressed_page_size(body.size());
      header.__set_compressed_page_size(body.size());
      header.__set_data_page_header(data);
      header.write(&protocol);
      wire->write(body.data(), body.size());
    };
    uint8_t* bytes;
    uint32_t first_offset, second_offset, footer_offset;
    auto index_page = [&](int32_t size, int32_t stored) {
      fmt::PageHeader header;
      header.__set_type(fmt::PageType::INDEX_PAGE);
      header.__set_index_page_header({});
      header.__set_compressed_page_size(size);
      header.__set_uncompressed_page_size(size);
      header.write(&protocol);
      std::vector<uint8_t> body(stored, 0);
      if (stored) wire->write(body.data(), stored);
    };
    auto dictionary_page = [&] {
      fmt::DictionaryPageHeader dictionary;
      dictionary.__set_num_values(1);
      dictionary.__set_encoding(fmt::Encoding::PLAIN);
      fmt::PageHeader header;
      header.__set_type(fmt::PageType::DICTIONARY_PAGE);
      header.__set_dictionary_page_header(dictionary);
      header.__set_compressed_page_size(4);
      header.__set_uncompressed_page_size(4);
      header.write(&protocol);
      const uint8_t value[] = {10, 0, 0, 0};
      wire->write(value, sizeof(value));
    };
    if (pages == Pages::LateDictionary) dictionary_page();
    if (pages == Pages::LeadingIndex) index_page(3, 3);
    wire->getBuffer(&bytes, &first_offset);
    page(3, pages == Pages::BadRepetition ? 6 : 4, 6, {10,20});
    if (pages == Pages::InterleavedIndex) index_page(13, 13);
    wire->getBuffer(&bytes, &second_offset);
    page(2, 1, 3, {30,40});
    if (pages == Pages::TrailingIndex) {
      index_page(40000, 40000);  // Spans the reader's initial I/O window.
      index_page(0, 0);
    } else if (pages == Pages::ExtraData) {
      page(1, 0, 1, {50});
    } else if (pages == Pages::EmptyData) {
      page(0, 0, 0, {});
    } else if (pages == Pages::LateDictionary) {
      dictionary_page();
    } else if (pages == Pages::ShortBody) {
      index_page(8, 7);
    } else if (pages == Pages::ShortHeader) {
      const uint8_t partial[] = {0x15};
      wire->write(partial, sizeof(partial));
    }
    wire->getBuffer(&bytes, &footer_offset);
    if (!annotated && pages == Pages::LeadingIndex) {
      auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
      PageInput input(budget, 4, footer_offset - 4);
      const PageLocation first{first_offset, 0, static_cast<int32_t>(second_offset - first_offset), 3};
      input.UseLocations({&first, 1});
      for (auto expected : {fmt::PageType::INDEX_PAGE, fmt::PageType::DATA_PAGE}) {
        while (!input.Prepare()) {
          auto dest = input.read_buffer();
          std::memcpy(dest.data(), bytes + input.read_offset(), dest.size());
          input.CompleteRead();
        }
        CHECK(input.Take().type == expected);
      }
    }
    if (!annotated && pages == Pages::Normal) {
      auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
      BudgetResource resource(budget);
      ZstdDecoder decoder(budget);
      ParquetLeaf layout{0, {}, {}, Type::Int32, 1, 1};
      PageLevels levels(&resource, layout);
      ColumnReader reader(budget, decoder, Type::Int32, true, 2, Codec::Uncompressed, {4, false});
      reader.SetPageLevels(levels);
      PageInput input(budget, second_offset, footer_offset - second_offset);
      size_t quantum = SIZE_MAX;
      const std::byte* payload = nullptr;
      while (!reader.Prepare(input, quantum)) {
        auto dest = input.read_buffer();
        std::memcpy(dest.data(), bytes + input.read_offset(), dest.size());
        if (input.read_offset() + dest.size() == footer_offset)
          payload = dest.data() + dest.size() - 8;
        input.CompleteRead();
      }
      std::pmr::vector<int16_t> scratch(&resource);
      CHECK(reader.Read(2, scratch).values.data() == payload);
    }
    fmt::SchemaElement root, list, leaf;
    root.__set_name("schema"); root.__set_num_children(1);
    list.__set_name("xs"); list.__set_num_children(1);
    list.__set_repetition_type(fmt::FieldRepetitionType::REQUIRED);
    list.__set_converted_type(fmt::ConvertedType::LIST);
    leaf.__set_name(annotated ? "element" : "xs");
    leaf.__set_repetition_type(fmt::FieldRepetitionType::REPEATED);
    leaf.__set_type(fmt::Type::INT32);
    fmt::ColumnMetaData meta;
    meta.__set_type(fmt::Type::INT32);
    meta.__set_path_in_schema(annotated ? std::vector<std::string>{"xs","element"} : std::vector<std::string>{"xs"});
    meta.__set_num_values(5);
    meta.__set_encodings({fmt::Encoding::RLE, fmt::Encoding::PLAIN});
    meta.__set_codec(fmt::CompressionCodec::UNCOMPRESSED);
    meta.__set_data_page_offset(first_offset);
    if (pages == Pages::LeadingIndex) meta.__set_index_page_offset(4);
    if (pages == Pages::LateDictionary) meta.__set_dictionary_page_offset(4);
    meta.__set_total_compressed_size(footer_offset - 4);
    meta.__set_total_uncompressed_size(footer_offset - 4);
    fmt::ColumnChunk chunk; chunk.__set_meta_data(meta);
    fmt::RowGroup group; group.__set_num_rows(3); group.__set_columns({chunk});
    fmt::FileMetaData footer;
    footer.__set_version(1);
    footer.schema = {root};
    if (annotated) footer.schema.push_back(list);
    footer.schema.push_back(leaf);
    footer.__set_num_rows(3); footer.__set_row_groups({group});
    footer.write(&protocol);
    uint32_t length;
    wire->getBuffer(&bytes, &length);
    {
      std::ofstream out(path, std::ios::binary);
      out.write(reinterpret_cast<const char*>(bytes), length);
      uint32_t footer_bytes = length - footer_offset;
      for (unsigned i = 0; i < 4; ++i) out.put(static_cast<char>(footer_bytes >> (8*i)));
      out.write("PAR1", 4);
    }
    auto scan = ScanParquet(session, path);
    if (pages == Pages::BadRepetition || pages == Pages::ExtraData || pages == Pages::EmptyData ||
        pages == Pages::LateDictionary || pages == Pages::ShortHeader || pages == Pages::ShortBody) {
      bool rejected = false;
      try { (void)scan.Collect(); }
      catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
      CHECK(rejected);
    } else {
      auto xs = Col("xs");
      auto got = scan.Select({xs.ListLength(), xs.ListElement(-1).Cast(Type::Int64),
                              xs.ListElement(0).Cast(Type::Int64).Alias("first")}).Collect();
      CHECK(Values(got) == (std::vector<Cell>{0, 3, 1}));
      CHECK(Values(got, 1) == (std::vector<Cell>{{}, 30, 40}));
      CHECK(Values(got, 2) == (std::vector<Cell>{{}, 10, 40}));
      auto destination = (std::filesystem::path(dir) / "rewrite.parquet").string();
      auto packed = StructPack({{"xs", xs}, {"n", xs.ListLength()}}).Alias("s");
      WriteParquet(scan.Select({packed}), destination, {.row_group_rows=2, .page_rows=1, .overwrite=true});
      auto back = ScanParquet(session, destination);
      CHECK(Values(back.Select({Col("s").StructField("xs").ListElement(1).Cast(Type::Int64)}).Collect()) ==
            (std::vector<Cell>{{}, 20, {}}));
    }
  }
}

// Replace just the footer of a real file. A successful fetch with data reads
// distinguishes a conservative fallback from a metadata-only rejection.
void CheckStatisticsOrdering(const std::filesystem::path& path) {
  using namespace quixote;
  using namespace quixote::detail;
  namespace thrift = quixote_thrift::thrift;
  using Transport = thrift::transport::TMemoryBuffer;
  using Protocol = thrift::protocol::TCompactProtocolT<Transport>;
  class File final : public parquet_scan::File {
   public:
    std::vector<std::byte> bytes;
    mutable std::atomic<unsigned> reads{0};
    int64_t size() const override { return bytes.size(); }
    bool CanReadAvailable() const noexcept override { return false; }
    size_t ReadAvailable(int64_t, std::span<std::byte>) const override { return 0; }
    void Read(int64_t offset, std::span<std::byte> out) const override {
      CHECK(offset >= 0 && uint64_t(offset) + out.size() <= bytes.size());
      ++reads;
      std::memcpy(out.data(), bytes.data() + offset, out.size());
    }
  };
  auto base = parquet_scan::OpenFile(path.string());
  auto file = std::make_shared<File>();
  file->bytes.resize(base->size());
  base->Read(0, file->bytes);
  uint32_t length = 0;
  for (int i = 0; i < 4; ++i) length |= uint32_t(file->bytes[base->size()-8+i]) << (8*i);
  size_t start = file->bytes.size() - 8 - length;
  auto transport = std::make_shared<Transport>(reinterpret_cast<uint8_t*>(file->bytes.data()) + start,
                                               length, Transport::OBSERVE);
  Protocol decoder(transport);
  parquet_format::FileMetaData original;
  original.read(&decoder);
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  auto replace_footer = [&](const parquet_format::FileMetaData& footer) {
    auto encoded = std::make_shared<Transport>();
    Protocol encoder(encoded);
    footer.write(&encoder);
    uint8_t* data;
    encoded->getBuffer(&data, &length);
    file->bytes.resize(start + length + 8);
    std::memcpy(file->bytes.data() + start, data, length);
    for (int i = 0; i < 4; ++i) file->bytes[start + length + i] = std::byte(length >> (8*i));
    std::memcpy(file->bytes.data() + start + length + 4, "PAR1", 4);
  };
  for (int scenario = 0; scenario < 5; ++scenario) {
    auto footer = original;
    const bool numeric = scenario == 0;
    std::string name = numeric ? "l_orderkey" : "l_returnflag";
    for (auto& group : footer.row_groups) for (auto& chunk : group.columns) {
      auto& meta = chunk.meta_data;
      if (meta.path_in_schema.front() != name) continue;
      parquet_format::Statistics stats;
      if (numeric) {
        // Legacy signed INT64 maximum. The filter asks for a larger key.
        stats.__set_max(std::string(1, char(10)) + std::string(7, char(0)));
      } else if (scenario == 1) {
        // A signed byte bound must never exclude UTF-8 matches.
        stats.__set_min("z");
      } else if (scenario == 2) {
        // Modern bounds have undefined ordering without column_orders.
        stats.__set_min_value("z");
        footer.__isset.column_orders = false;
      } else if (scenario == 3) {
        // One usable modern bound, with no opposite bound or null count.
        stats.__set_min_value("R");
        footer.column_orders.resize(footer.schema.size() - 1);
        for (auto& order : footer.column_orders) order.__set_TYPE_ORDER({});
        footer.__isset.column_orders = true;
      }
      meta.__set_statistics(stats);
    }
    replace_footer(footer);
    auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {{name}});
    auto query = QueryAccess::Make(session, std::make_shared<Input>(plan));
    file->reads = 0;
    auto predicate = numeric ? Lit(int64_t{10}).Less(Col(name)) :
        scenario == 3 ? Col(name).Less(LitUtf8("R")) : Col(name).Equal(LitUtf8("R"));
    auto result = query.Filter(predicate).Select({CountRows()}).Collect();
    bool empty = numeric || scenario == 3;
    CHECK(Values(result) == std::vector<Cell>{empty ? 0 : 11});
    CHECK((file->reads == 0) == empty);
  }
  // Reinterpret the existing positive keys using the legacy UInt64 annotation.
  // Legacy signed bounds and unordered modern bounds cannot exclude a match.
  for (bool ordered : {false, true}) {
    auto footer = original;
    for (auto& field : footer.schema) {
      if (field.name != "l_orderkey") continue;
      field.__isset.logicalType = false;
      field.__set_converted_type(parquet_format::ConvertedType::UINT_64);
    }
    footer.column_orders.resize(footer.schema.size() - 1);
    for (auto& order : footer.column_orders) order.__set_TYPE_ORDER({});
    footer.__isset.column_orders = ordered;
    for (auto& group : footer.row_groups) for (auto& chunk : group.columns) {
      if (chunk.meta_data.path_in_schema.front() != "l_orderkey") continue;
      parquet_format::Statistics stats;
      stats.__set_min(std::string(8, char(0xff)));
      if (!ordered) stats.__set_min_value(std::string(8, char(0xff)));
      chunk.meta_data.__set_statistics(stats);
    }
    replace_footer(footer);
    auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {{"l_orderkey"}});
    auto q = QueryAccess::Make(session, std::make_shared<Input>(plan));
    CHECK(q.schema().fields[0].type == Type::UInt64);
    file->reads = 0;
    CHECK(Values(q.Filter(Col("l_orderkey").Less(LitUInt64(UINT64_MAX))).Select({CountRows()}).Collect())
          == std::vector<Cell>{original.num_rows});
    CHECK(file->reads > 0);
  }
  auto narrow = original;
  for (auto& field : narrow.schema) {
    if (field.name != "l_shipdate") continue;
    field.__isset.logicalType = false;
    field.__set_converted_type(parquet_format::ConvertedType::INT_8);
  }
  replace_footer(narrow);
  auto narrow_plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {{"l_shipdate"}});
  auto dates = QueryAccess::Make(session, std::make_shared<Input>(narrow_plan));
  CHECK(dates.schema().fields[0].type == Type::Int8);
  try { (void)dates.Collect(); CHECK(false); }
  catch (const EngineError& e) { CHECK(e.code() == ErrorCode::Invalid); }
  auto legacy = original;
  for (auto& field : legacy.schema) {
    if (field.name != "l_orderkey") continue;
    field.__isset.logicalType = false;
    field.__set_converted_type(parquet_format::ConvertedType::TIMESTAMP_MICROS);
  }
  replace_footer(legacy);
  auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {{"l_orderkey"}});
  auto timestamps = QueryAccess::Make(session, std::make_shared<Input>(plan));
  auto micros = timestamps.Select({Col("l_orderkey").Cast(Type::Int64)}).Collect();
  CHECK(timestamps.schema().fields[0].type == Type::TimestampUtc());
  CHECK(Values(micros) == Values(ScanParquet(session, path.string(), {{"l_orderkey"}}).Collect()));
}
}  // namespace

int main(int argc, char** argv) {
  using namespace quixote;
  CHECK(argc == 2);
  const std::filesystem::path root(argv[1]);
  {
    auto runtime = MakeTestRuntime({1, 1, 16 << 20});
    Session session(runtime, 8 << 20);
    auto scan = ScanParquet(session, (root.parent_path() / "tpch_q6.parquet").string());
    const auto path = (root.parent_path() / "tpch_q6.parquet").string();
    auto twice = ScanParquet(session, std::vector<std::string>{path, path}, {{"l_orderkey"}});
    auto expected = Values(scan.Select({Col("l_orderkey")}).Collect());
    auto repeated = expected;
    repeated.insert(repeated.end(), expected.begin(), expected.end());
    CHECK(Values(twice.Collect()) == repeated);
    bool empty_rejected = false;
    try { ScanParquet(session, std::vector<std::string>{}); }
    catch (const EngineError& e) { empty_rejected = e.code() == ErrorCode::Invalid; }
    CHECK(empty_rejected);
    auto comment = LitUtf8("synthetic Q6 boundary fixture");
    auto selected = scan.Filter(Col("l_comment").Equal(comment));
    auto record = StructPack({{"text", Col("l_comment")}});
    CHECK(Values(selected.Filter(record.StructField("text").Equal(comment))
        .Select({Col("l_orderkey")}).Collect()) == expected);
    auto result = selected
                      .GroupBy({Col("l_returnflag"), Col("l_linestatus")}, {CountRows()}).Collect();
    CHECK(Values(result, 2) == (std::vector<Cell>{11}));
  }
  RUN(DictionaryPayloadFilterProfile(root / "arrow-required-dictionary-payload.parquet"));
  RUN(FusedDecimalProfile());
  RUN(SparseIntegerJoinPayloads());
  RUN(SparseBuildPrunesInteriorPages());
  RUN(ParallelRowRanges(root));
  RUN(SettledRowRanges(root));
  RUN(RowsInOnePlace());
  RUN(IndexedPageReads());
  RUN(FilteredReadPairs());
  RUN(RepeatedLeafAcrossPages());
  RUN(LargeTextGroupingLeavesRoomForPages());
  RUN(SplitPageLengths());
  RUN(BlockCodecRoundtrip());
  RUN(CheckStatisticsOrdering(root.parent_path() / "tpch_q6.parquet"));
  std::ifstream cases(root / "cases.txt");
  CHECK(cases.good());
  std::string name, outcome;
  while (cases >> name >> outcome) {
    std::cout << name << std::endl;
    std::vector<std::vector<Cell>> expected;
    std::optional<Table> retained;
    {
      auto runtime = MakeTestRuntime({1, 1, 8 << 20});
      Session session(runtime, 2 << 20);
      const auto path = (root / (name + ".parquet")).string();
      if (outcome != "values") {
        for (bool streaming : {false, true}) {
          bool rejected = false;
          try {
            auto query = ScanParquet(session, path);
            if (streaming) {
              auto stream = query.Stream({{}, 1});
              while (stream.Next()) {}
            } else query.Collect({{}, 1});
          } catch (const EngineError& e) {
            CHECK(e.code() == (outcome == "invalid" ? ErrorCode::Invalid : ErrorCode::NotImplemented));
            rejected = true;
          }
          CHECK(rejected);
        }
      } else {
        std::ifstream csv(root / (name + ".csv"));
        CHECK(csv.good());
        std::string row, cell;
        std::getline(csv, row);
        std::istringstream header(row);
        std::vector<std::string> names;
        while (std::getline(header, cell, ',')) names.push_back(cell);
        expected.resize(names.size());
        while (std::getline(csv, row)) {
          std::istringstream fields(row);
          for (auto& column : expected) {
            CHECK(bool(std::getline(fields, cell, ',')));
            column.push_back(cell == "null" ? Cell{} : Cell{std::stoll(cell)});
          }
        }
        if (name == "arrow-v2-zstd") RUN(CancelBetweenColumnReads(path, expected));
        auto query = ScanParquet(session, path);
        auto collected = query.Collect({{}, 1});
        for (std::size_t c = 0; c < names.size(); ++c) CHECK(Values(collected, c) == expected[c]);
        auto stream = query.Stream({{}, 3});
        std::vector<Batch> batches;
        while (auto batch = stream.Next()) batches.push_back(*batch);
        retained = Table::FromBatches(stream.schema(), std::move(batches));
        auto filtered = query.Filter(Col(names[0]).Less(Lit(int64_t{5}))).Collect({{}, 3});
        for (std::size_t c = 0; c < names.size(); ++c) {
          std::vector<Cell> selected;
          for (std::size_t r = 0; r < expected[0].size(); ++r)
            if (expected[0][r] && *expected[0][r] < 5) selected.push_back(expected[c][r]);
          CHECK(Values(filtered, c) == selected);
        }
      }
      CHECK(runtime->stats().working_live_bytes == 0);
      CHECK(runtime->stats().active_reserved_bytes == 0);
    }
    if (retained)
      for (std::size_t c = 0; c < expected.size(); ++c) CHECK(Values(*retained, c) == expected[c]);
  }
}
