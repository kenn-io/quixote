// SPDX-License-Identifier: MIT
// An ordered scan splits row groups that are too large for one context to read ahead, but only while no other
// query works. Where whole row groups would leave contexts without work, it splits them as well.
#include "array_fixture.h"
#include "check.h"
#include "parquet/file.h"
#include "parquet/file_metadata.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "runtime_filter.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kGroups = 6, kGroupRows = 100;
constexpr uint64_t kGroupBytes = kGroupRows * 8;
constexpr uint64_t kLimit = 64 << 20;

struct Outcome {
  std::vector<Cell> values;
  int64_t parts;  // The profile lists the parts of split row groups only.
};

// What another query does during the read.
enum class Other {
  None,
  Waits,        // It always has work that waits for a thread.
  HoldsThread,  // It keeps one thread, and nothing of it waits.
};

// Reads the file in order with contexts that may each read `ahead` bytes ahead, all of it or batch by batch.
Outcome Read(const std::string& path, uint64_t ahead, unsigned threads, Other kind, size_t contexts, uint32_t range_rows = 10,
             bool stream = false) {
  ReadAheadSettings().ahead_bytes = ahead;
  std::atomic<bool> started{false}, done{false};  // Outlive the session, which waits for the other query.
  auto runtime = MakeTestRuntime({threads, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  std::shared_ptr<QueryState> other;
  struct Release {
    std::atomic<bool>& done;
    ~Release() { done = true; done.notify_all(); }
  };
  std::optional<Release> release(std::in_place, done);  // Also if the read fails.
  if (kind == Other::Waits) other = RuntimeAccess::Start(session, [&](QueryState&, size_t) {
    return done ? InvokeResult::Finished : InvokeResult::Ready;
  }, 1 << 20, {}, 3);
  if (kind == Other::HoldsThread) {
    other = RuntimeAccess::Start(session, [&](QueryState&, size_t) {
      started = true;
      started.notify_one();
      done.wait(false);
      return InvokeResult::Finished;
    }, 1 << 20, {}, 1);
    started.wait(false);
  }
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path),
      RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, range_rows);
  const auto query = QueryAccess::Make(session, std::make_shared<Input>(plan));
  const ExecutionOptions options{.max_contexts = contexts, .profile = true};
  std::vector<Cell> values;
  std::optional<QueryProfile> profile;
  if (stream) {
    auto batches = query.Stream(options);
    while (const auto batch = batches.Next()) std::ranges::copy(Values(Table::FromBatches(batches.schema(), {*batch})), std::back_inserter(values));
    profile = batches.profile();
  } else {
    const auto result = query.Collect(options);
    values = Values(result);
    profile = *result.profile();
  }
  release.reset();
  if (other) other->Wait();
  return {std::move(values), std::ranges::count(profile->spans, "ParquetScan.RowRange", &TraceSpan::name)};
}

// How many parts a UNION ALL of the file with itself has, if each context may read `ahead` bytes ahead.
int64_t PartsOfUnion(const std::string& path, uint64_t ahead, bool stream, const std::function<Query(Query)>& above) {
  ReadAheadSettings().ahead_bytes = ahead;
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10);
  const auto one = QueryAccess::Make(session, std::make_shared<Input>(plan));
  const auto query = above(one.UnionAll(one));
  const ExecutionOptions options{.max_contexts = 4, .profile = true};
  std::optional<QueryProfile> profile;
  if (stream) {
    auto batches = query.Stream(options);
    while (batches.Next()) {}
    profile = batches.profile();
  } else {
    profile = query.Collect(options).profile();
  }
  return std::ranges::count(profile->spans, "ParquetScan.RowRange", &TraceSpan::name);
}

// The rows that a stream over the file gives with these stages above the scan, and how many parts it had.
Outcome Stages(const std::string& path, uint64_t ahead, const std::function<Query(Query)>& above, size_t contexts = 4) {
  ReadAheadSettings().ahead_bytes = ahead;
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10);
  auto batches = above(QueryAccess::Make(session, std::make_shared<Input>(plan))).Stream({.max_contexts = contexts, .profile = true});
  std::vector<Cell> values;
  while (const auto batch = batches.Next()) std::ranges::copy(Values(Table::FromBatches(batches.schema(), {*batch})), std::back_inserter(values));
  return {std::move(values), std::ranges::count(batches.profile()->spans, "ParquetScan.RowRange", &TraceSpan::name)};
}

// A scan with a filter divides its row groups as if all rows passed.
void PartsWithAFilter(const std::string& path, const std::vector<Cell>& values, const std::string& small, const std::string& large) {
  const auto at_most = [](int64_t most) { return [=](Query query) { return query.Filter(Col("x").LessEqual(Lit(most))); }; };
  const auto passing = [&](int64_t most) {
    std::vector<Cell> some;
    std::ranges::copy_if(values, std::back_inserter(some), [&](const Cell& cell) { return *cell <= most; });
    return some;
  };
  for (const int64_t most : {100'003, 50'000}) {
    const auto [read, parts] = Stages(path, kGroupBytes / 5, at_most(most));
    CHECK(read == passing(most) && parts == 5 * kGroups);
  }
  // Here the page index rules out nearly all rows. After the first parts have shown that, one context takes the rest of a row
  // group at once.
  const auto few = Stages(path, kGroupBytes / 5, at_most(200));
  CHECK(few.values == passing(200) && few.parts < 3 * kGroups);
  // One context can hold a row group.
  CHECK(Stages(path, kGroupBytes, at_most(100'003), 3).parts == 0);
  // Also behind twelve of these, a larger one is divided. Some rows of each page pass, so the page index rules out nothing.
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  const auto both = parquet_scan::MakeScan(std::vector<parquet_scan::ScanFile>{{.path = small}, {.path = small}, {.path = large}},
      RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10);
  ReadAheadSettings().ahead_bytes = kGroupBytes;
  auto batches = at_most(95'000)(QueryAccess::Make(session, std::make_shared<Input>(both))).Stream({.max_contexts = 4, .profile = true});
  size_t rows = 0;
  while (const auto batch = batches.Next()) rows += batch->num_rows();
  CHECK(rows == 3 * passing(95'000).size() && std::ranges::count(batches.profile()->spans, "ParquetScan.RowRange", &TraceSpan::name) == kGroups);
  // The statistics rule out all row groups, so none is divided.
  const auto none = Stages(path, kGroupBytes / 5, at_most(-1));
  CHECK(none.values.empty() && none.parts == 0);
  // More readers would read more that nobody needs behind a limit.
  const auto first = Stages(path, kGroupBytes / 5, [&](Query query) { return at_most(50'000)(query).Limit(7); });
  const auto some = passing(50'000);
  CHECK(first.values == std::vector<Cell>(some.begin(), some.begin() + 7) && first.parts == 0);
}

// One query asks the scan for ranges, and where the next one would begin. All of it runs on one thread, so the
// second query waits whenever it has work.
void EachRangeAsksAnew(const std::string& path) {
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  enum { Quiet, Busy, Over, Gone } state = Quiet;
  auto other = RuntimeAccess::Start(session, [&](QueryState&, size_t) {
    if (state == Quiet) return InvokeResult::Waiting;
    if (state == Busy) return InvokeResult::Ready;
    state = Gone;
    return InvokeResult::Finished;
  }, 1 << 20);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path),
      RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10);
  std::unique_ptr<ScanState> scan;
  std::vector<uint64_t> next, rows(3);
  size_t turn = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& self, size_t index) {
    if (!scan) scan = plan->Open(self.budget(), {.outputs = {0}, .part_bytes = kGroupBytes / 5}, 4, {});
    if (index != turn) return InvokeResult::Ready;
    if (index == 2 && state != Gone) return InvokeResult::Ready;
    if (index < 3) {
      do {
        ScanWork work;
        const auto result = scan->Next(self, index, kGroupRows, work);
        if (next.size() == index) next.push_back(*scan->NextOrdinal(3));  // where the range of this context ends
        if (result.status == ScanStatus::Waiting) return InvokeResult::Waiting;
        rows[index] += result.rows;
      } while (*scan->NextOrdinal(index) < next[index]);
      if (index < 2) {
        state = index ? Over : Busy;
        other->Wake();
      }
    } else {
      scan.reset();
    }
    ++turn;
    return InvokeResult::Finished;
  }, kLimit / 2, {}, 4);
  query->Wait();
  other->Wait();
  // A part of 20 rows, then the rest of that row group, then a part of the second one.
  CHECK(next == (std::vector<uint64_t>{20, 100, 120}));
  CHECK(rows == (std::vector<uint64_t>{20, 80, 20}));
}

// Counts the reads of a file, those of the page index apart. The index lies behind all pages.
class CountedFile final : public parquet_scan::File {
 public:
  explicit CountedFile(std::shared_ptr<File> file) : file_(std::move(file)) {
    const auto metadata = parquet_scan::ReadMetadata(*file_, {}, nullptr, {});
    for (const auto& group : metadata.groups) index_ = std::max(index_, group.Column(0).offset + group.Column(0).length);
  }
  int64_t size() const override { return file_->size(); }
  std::string_view path() const override { return file_->path(); }
  bool CanReadAvailable() const noexcept override { return false; }
  std::size_t ReadAvailable(int64_t, std::span<std::byte>) const override { return 0; }
  void Read(int64_t offset, std::span<std::byte> to) const override {
    ++(offset < index_ ? page_reads : index_reads);
    file_->Read(offset, to);
  }
  mutable std::atomic<int64_t> page_reads{0}, index_reads{0};

 private:
  std::shared_ptr<File> file_;
  int64_t index_ = 0;
};

// One context reads all parts of all row groups. It knows the pages of a row group after its first part, and
// small pages that follow each other come in one read.
void PartsShareReads(const std::string& path, int64_t groups) {
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  const auto file = std::make_shared<CountedFile>(parquet_scan::OpenFile(path));
  const auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10);
  file->page_reads = file->index_reads = 0;  // Those of the footer.
  std::unique_ptr<ScanState> scan;
  uint64_t rows = 0;
  int64_t parts = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& self, size_t index) {
    if (!scan) scan = plan->Open(self.budget(), {.outputs = {0}, .part_bytes = kGroupBytes / 5}, 4, {});
    ScanWork work;
    const auto before = *scan->NextOrdinal(index);
    const auto result = scan->Next(self, index, kGroupRows, work);
    if (result.status == ScanStatus::Waiting) return InvokeResult::Waiting;
    rows += result.rows;
    parts += before % 20 == 0 && result.rows > 0;
    if (result.status != ScanStatus::Finished) return InvokeResult::Ready;
    scan.reset();
    return InvokeResult::Finished;
  }, kLimit / 2, {}, 1);
  query->Wait();
  CHECK(rows == kGroups * kGroupRows && parts == 5 * kGroups);
  CHECK(file->index_reads == groups);
  CHECK(file->page_reads == 5 * kGroups);
}

// The filter of a join can come when the contexts share a row group already. Each then leaves out the rows of its part.
void ALateFilterLeavesOutEachPart(const std::string& path) {
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path),
      RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10);
  const RuntimeFilter larger(200'000, 200'001, 2, 64, std::pmr::get_default_resource(), true);
  const ScanKeyFilter key{0, &larger};
  std::unique_ptr<ScanState> scan;
  std::vector<uint64_t> starts, rows;
  auto query = RuntimeAccess::Start(session, [&](QueryState& self, size_t index) {
    if (!scan) scan = plan->Open(self.budget(), {.outputs = {0}}, 4, {});
    ScanWork work{.runtime_filters = {&key, 1}};
    const auto result = scan->Next(self, index, kGroupRows, work);
    if (result.status == ScanStatus::Waiting) return InvokeResult::Waiting;
    if (result.status == ScanStatus::Skipped) starts.push_back(result.ordinal), rows.push_back(result.rows);
    if (result.status != ScanStatus::Finished) return InvokeResult::Ready;
    scan.reset();
    return InvokeResult::Finished;
  }, kLimit / 2, {}, 1);
  query->Wait();
  CHECK(starts == (std::vector<uint64_t>{0, 150, 300, 450}));
  CHECK(rows == (std::vector<uint64_t>{150, 150, 150, 150}));
}

// Contexts that looked for their next rows at the same moment all go on to take some. None may get rows
// that begin behind the last one that a limit takes.
void NobodyTakesRowsBehindALimit(const std::string& path) {
  auto runtime = MakeTestRuntime({1, 1, kLimit});
  Session session(runtime, kLimit);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path),
      RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 100);
  std::unique_ptr<ScanState> scan;
  uint64_t rows = 0;
  size_t finished = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (!scan) scan = plan->Open(state.budget(), {.outputs = {0}, .end_row = 2 * kGroupRows + 1}, 5, {});
    ScanWork work;
    const auto result = scan->Next(state, index, kGroupRows, work);
    if (result.status == ScanStatus::Waiting) return InvokeResult::Waiting;
    if (result.status == ScanStatus::Ready) rows += result.rows;
    if (result.status != ScanStatus::Finished) return InvokeResult::Ready;
    if (++finished == 5) scan.reset();
    return InvokeResult::Finished;
  }, 1 << 20, {}, 5);
  query->Wait();
  CHECK(rows == 3 * kGroupRows);
}

// Six row groups are two rounds for four contexts, and in the second one two of them would have no work. With two parts of each, all have
// three. Each part repeats the page at its boundary and the dictionaries, so only as many are made as pay for that.
void ContextsEndTogether(const std::string& path, const std::vector<Cell>& values, const std::string& one_page, const std::string& five,
                         const std::vector<Cell>& five_values, const std::string& three, const std::string& short_end, const std::string& two_groups) {
  constexpr uint64_t ahead = kGroups * kGroupBytes;  // No context has to read less for its memory.
  for (const auto& [contexts, parts] : {std::pair<size_t, int64_t>{2, 0}, {3, 0}, {4, 2 * kGroups}, {5, 5 * kGroups}, {6, 0}, {8, 4 * kGroups}}) {
    const auto [read, found] = Read(path, ahead, 1, Other::None, contexts);
    CHECK(read == values && found == parts);
  }
  CHECK(Read(one_page, ahead, 1, Other::None, 4).parts == 0);
  const auto dictionaries = Read(five, ahead, 1, Other::None, 4);
  CHECK(dictionaries.values == five_values && dictionaries.parts == 0);
  // While another query has work, each context takes a whole row group. And a part has no fewer rows than `range_rows`.
  CHECK(Read(path, ahead, 1, Other::Waits, 4).parts == 0);
  CHECK(Read(path, ahead, 1, Other::None, 4, kGroupRows).parts == 0);
  // Three row groups have two parts each for eight contexts, and then two of these would have no work. Another query leaves it at two.
  const auto [shared, more] = Read(three, ahead, 1, Other::None, 8);
  CHECK(shared == values && more == 3 * 8);
  CHECK(Read(three, ahead, 1, Other::Waits, 8).parts == 3 * 2);
  // Two row groups have two parts each for five contexts, and now five. These do not make two halves, and still there are only two readers of
  // each beside another query.
  CHECK(Read(two_groups, ahead, 1, Other::None, 5).parts == 2 * 5 && Read(two_groups, ahead, 1, Other::Waits, 5).parts == 2 * 2);
  // Four parts of each would be three rounds for four contexts. If a part must have so many rows that there are only two, that gains nothing.
  CHECK(Read(three, ahead, 1, Other::None, 4).parts == 3 * 4 && Read(three, ahead, 1, Other::None, 4, 110).parts == 0);
  // A limit behind a join can stop at any row, and each further part would have read a page and the dictionaries for nothing.
  const auto joined = [](bool limit) {
    return [=](Query query) {
      const auto pairs = query.Join(query.Limit(5).Select({Col("x").Alias("y")}), {"x"}, {"y"}, JoinType::Left);
      return limit ? pairs.Limit(1) : pairs;
    };
  };
  CHECK(Stages(three, ahead, joined(false)).parts == 3 * 4 && Stages(three, ahead, joined(true)).parts == 0);
  // Four large row groups and the short one that ends most files. Who is done first takes that as well, so more parts would only add work.
  // For eight contexts there are too few row groups, and the short one stays whole.
  CHECK(Read(short_end, ahead, 1, Other::None, 4).parts == 0);
  const auto [all, divided] = Read(short_end, ahead, 1, Other::None, 8);
  CHECK(all == values && divided == 4 * 7);
}
// Row groups of the same size from two writers, one with few pages. They are divided only where that pays, whichever file comes first.
void EachFileByItself(const std::string& many_pages, const std::string& few_pages) {
  ReadAheadSettings().ahead_bytes = kGroups * kGroupBytes;
  for (const bool first : {false, true}) {
    auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
    Session session(runtime, kLimit);
    std::vector<parquet_scan::ScanFile> files{{.path = many_pages}, {.path = many_pages}};
    files.insert(first ? files.begin() : files.end(), {.path = few_pages});
    const auto plan = parquet_scan::MakeScan(files, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10);
    const auto result = QueryAccess::Make(session, std::make_shared<Input>(plan)).Collect({.max_contexts = 8, .profile = true});
    CHECK(result.num_rows() == 3 * kGroups * kGroupRows);
    CHECK(std::ranges::count(result.profile()->spans, "ParquetScan.RowRange", &TraceSpan::name) == 2 * kGroups * 2);
  }
}
// One of the files does not have the column. It has no pages to read, so it says nothing about what a part costs.
void AFileWithoutTheColumn(const std::string& path, const std::string& other) {
  ReadAheadSettings().ahead_bytes = kGroups * kGroupBytes;
  for (const bool first : {false, true}) {
    auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
    Session session(runtime, kLimit);
    std::vector<parquet_scan::ScanFile> files{{.path = path}};
    files.insert(first ? files.begin() : files.end(), {.path = other});
    const auto plan = parquet_scan::MakeScan(files, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 10, {}, nullptr, {.union_by_name = true});
    const auto result = QueryAccess::Make(session, std::make_shared<Input>(plan)).Select({Col("x")}).Collect({.max_contexts = 5, .profile = true});
    CHECK(result.num_rows() == (kGroups + 1) * kGroupRows && std::ranges::count(Values(result), Cell{}) == kGroupRows);
    CHECK(std::ranges::count(result.profile()->spans, "ParquetScan.RowRange", &TraceSpan::name) >= 2 * kGroups);
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-row-group-parts");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "data.parquet").string(), one_page = (dir / "one_page.parquet").string(),
             one_group = (dir / "one_group.parquet").string(), one_group_and_page = (dir / "one_group_and_page.parquet").string(),
             one_group_of_two = (dir / "one_group_of_two.parquet").string(),
             one_group_of_ten = (dir / "one_group_of_ten.parquet").string(), two = (dir / "two.parquet").string(),
             three = (dir / "three.parquet").string(), short_end = (dir / "short_end.parquet").string(), two_groups = (dir / "two_groups.parquet").string(), other = (dir / "other.parquet").string(), eights = (dir / "eights.parquet").string(), five = (dir / "five.parquet").string(), small = (dir / "small.parquet").string(), large = (dir / "large.parquet").string();
  std::vector<Cell> values, two_values, five_values;
  for (int64_t i = 0; i < kGroups * kGroupRows; ++i) {
    values.push_back(i * 7919 % 100'003);
    two_values.push_back(i % 2 * 7'919'000'000'007);
    five_values.push_back(i % 5 * 7'919'000'000'007);
  }
  const std::vector<Cell> first_two(two_values.begin(), two_values.begin() + kGroupRows);
  std::vector<Cell> first_ten;
  for (int64_t i = 0; i < kGroupRows; ++i) first_ten.push_back(i % 10 * 7'919'000'000'007);
  {
    auto runtime = MakeTestRuntime({1, 1, kLimit});
    Session session(runtime, kLimit);
    // The writer makes dictionaries for doubles, but not for integers of 64 bits.
    struct File { std::string path; uint32_t group_rows, page_rows; const std::vector<Cell>& values; Type type = Type::Int64; };
    for (const auto& [name, group_rows, page_rows, column, type] :
         {File{path, kGroupRows, 1, values}, File{three, 2 * kGroupRows, 1, values}, File{eights, kGroupRows, 8, values}, File{short_end, 145, 1, values}, File{two_groups, 3 * kGroupRows, 1, values}, File{small, kGroupRows, 14, values}, File{large, kGroups * kGroupRows, 14, values}, File{one_page, kGroupRows, kGroupRows, values}, File{one_group, kGroups * kGroupRows, 1, values},
          File{one_group_and_page, kGroups * kGroupRows, kGroups * kGroupRows, values}, File{one_group_of_two, kGroupRows, 5, first_two, Type::Float64},
          File{one_group_of_ten, kGroupRows, 14, first_ten, Type::Float64},
          File{two, kGroupRows, 14, two_values, Type::Float64}, File{five, kGroupRows, 14, five_values, Type::Float64}}) {
      const Schema schema{{{"x", type, false, {}}}, {}};
      WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {column})})), name,
                   {.compression = ParquetCompression::Uncompressed, .row_group_rows = group_rows, .page_rows = page_rows});
    }
    WriteParquet(session.Sql("SELECT range AS y FROM range(" + std::to_string(kGroupRows) + ")"), other);
  }
  ReadAheadSettings().query_bytes = 1 << 20;
  struct Case { uint64_t ahead; unsigned threads; Other other; int64_t parts; std::string file; size_t contexts = 4; };
  for (const auto& [ahead, threads, other, parts, file, contexts] : {
           // Each part decodes the dictionary again. That of five values takes too long for a hundred rows.
           // One of two values has eight pages in each row group, and a part needs three of them.
           Case{kGroupBytes / 5, 1, Other::None, 3 * kGroups, two},
           Case{kGroupBytes / 5, 1, Other::None, 0, five},
           Case{kGroupBytes, 1, Other::None, 0, path, 3},  // One context can hold a row group.
           Case{kGroupBytes - 1, 1, Other::None, 2 * kGroups, path},
           Case{kGroupBytes / 5, 1, Other::None, 5 * kGroups, path},
           Case{1, 1, Other::None, 10 * kGroups, path},  // Not below 10 rows.
           Case{1, 1, Other::None, 0, one_page},         // Each part would read all of it.
           Case{kGroupBytes / 5, 1, Other::None, 5 * kGroups, path, 3},
           Case{kGroupBytes / 5, 1, Other::None, 0, path, 2},  // The caller needs the core of the second one.
           Case{kGroupBytes / 5, 1, Other::Waits, 0, path},
           Case{kGroupBytes / 5, 2, Other::HoldsThread, 0, path},
           // The four contexts share a single row group in any case. Else three of them would have no work.
           Case{kGroups * kGroupBytes, 1, Other::None, 4, one_group},
           Case{kGroups * kGroupBytes, 1, Other::Waits, 4, one_group}}) {
    const auto [read, found] = Read(file, ahead, threads, other, contexts);
    CHECK(read == (file == two ? two_values : file == five ? five_values : values));
    CHECK(found == parts);
  }
  // Four contexts share one row group in parts of `rows`. There are more if the data is worth it, but not if each of
  // them would have to read all of it or a large dictionary, or if there is little memory for the pages that each holds.
  // While another query works, one reader takes small parts together, up to the size that they have without the bytes.
  struct Shared { uint32_t rows; uint64_t bytes, memory; int64_t parts; std::string file; Other other = Other::None; };
  for (const auto& [rows, bytes, memory, parts, file, other] : {
           Shared{300, 1 << 20, 1 << 20, 2, one_group},
           Shared{300, 1, 1 << 20, 4, one_group},
           Shared{300, 1, 1 << 20, 2, one_group, Other::Waits},
           Shared{200, 1, 1 << 20, 4, one_group, Other::Waits},  // 150 rows are nearer to 200 than 300 are.
           Shared{10, 1, 1 << 20, 4, one_group, Other::Waits},
           Shared{600, 1, 1 << 20, 4, one_group},
           Shared{300, 1, 1 << 20, 2, one_group_and_page},
           Shared{50, 1, 1 << 20, 4, one_group_of_two},
           Shared{50, 1, 1 << 20, 2, one_group_of_ten},
           Shared{300, 1, kLimit / 4 + 1, 2, one_group}}) {
    const auto part_bytes = ReadAheadSettings().part_bytes.exchange(bytes);
    const auto query_bytes = ReadAheadSettings().query_bytes.exchange(memory);
    const auto [read, found] = Read(file, kGroups * kGroupBytes, 1, other, 4, rows);
    ReadAheadSettings().part_bytes = part_bytes;
    ReadAheadSettings().query_bytes = query_bytes;
    CHECK(read == (file == one_group_of_two ? first_two : file == one_group_of_ten ? first_ten : values));
    CHECK(found == parts);
  }
  // A context can keep all that it has of a table until its turn comes. In a stream it can only keep `ahead` bytes, so there the
  // parts are not larger than that. But there are always enough for all contexts.
  for (const auto& [stream, ahead, parts] : {std::tuple{false, kGroupBytes, 4}, {true, kGroupBytes, 6}, {true, kGroupBytes / 5, 30}, {true, kGroups * kGroupBytes, 4}}) {
    const auto [read, found] = Read(one_group, ahead, 1, Other::None, 4, 10, stream);
    CHECK(read == values && found == parts);
  }
  // The same with a UNION ALL that is collected, but only if nothing is made of its rows on the way.
  const auto same = [](Query query) { return query; };
  CHECK(PartsOfUnion(one_group, kGroupBytes, false, same) == 2 * 4);
  CHECK(PartsOfUnion(one_group, kGroupBytes, true, same) == 2 * 6);
  CHECK(PartsOfUnion(one_group, kGroupBytes, false, [](Query query) { return query.Select({Col("x").Add(Lit(int64_t{1})).Alias("y")}); }) == 2 * 6);
  // One UNION ALL in another one, with other names between them.
  const auto nested = [](Query query) { return query.Select({Col("x").Alias("y")}).UnionAll(query.Select({Col("x").Alias("y")})); };
  CHECK(PartsOfUnion(one_group, kGroupBytes, false, nested) == 4 * 4);
  CHECK(PartsOfUnion(one_group, kGroupBytes, true, nested) == 4 * 6);
  PartsWithAFilter(path, values, small, large);
  ContextsEndTogether(path, values, one_page, five, five_values, three, short_end, two_groups);
  EachFileByItself(path, eights);
  AFileWithoutTheColumn(path, other);
  PartsShareReads(path, kGroups);
  PartsShareReads(one_group, 1);
  ALateFilterLeavesOutEachPart(one_group);
  EachRangeAsksAnew(path);
  NobodyTakesRowsBehindALimit(path);
}
